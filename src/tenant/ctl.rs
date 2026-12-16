//! Control-socket verbs that manage tenants
//!
//! With the config registry each tenant is one operator-visible fragment,
//! `<config>.d/60-tenant-<id>.toml`, holding its `[tenant.<id>]` table.
//! With the SQL registry the rows of `<schema>.tenant` in the source's admin
//! database are the record, mirrored into `<config>.d/70-registry.toml` so
//! every reload path reads one merged config. Either way a change is
//! validated against the whole merged config before it lands, then
//! reloaded, and the session reconciles its tenant set
//!
//! Verbs (TOML bodies):
//! - `tenants`: every declared tenant with its live phase and lag
//! - `tenant-put`: `[tenant.<id>]` fragment, creating or replacing it
//! - `tenant-remove`: `id = "…"`
//! - `tenant-state`: `id = "…"`, `state = "active" | "detached"`

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use toml::{Table, Value};

use crate::control::{Reloader, SharedCtx, ok, ok_toml};
use crate::metrics::MetricsRegistry;
use crate::tenant::registry::{self, Change};
use crate::tenant::{Registry, TenantDecl, TenantsConfig, format_utc_secs, validate_id};

/// Fragment the config registry keeps for tenant `id`
pub fn tenant_fragment_path(config: &Path, id: &str) -> PathBuf {
    config
        .with_extension("d")
        .join(format!("60-tenant-{id}.toml"))
}

/// Mirror of the SQL registry
pub fn registry_mirror_path(config: &Path) -> PathBuf {
    config.with_extension("d").join(registry::MIRROR)
}

async fn merged(ctx: &SharedCtx) -> Result<Table> {
    Ok(crate::emitter_config::load_effective(&ctx.ch_config, ctx.cli_base.clone()).await?)
}

/// The verbs as methods: `ops::control` dispatches to them without naming
/// this file, which builds on its context and replies
impl SharedCtx {
    pub async fn tenants(&self) -> Result<String> {
        list(self).await
    }

    pub async fn tenant_show(&self, body: &Table) -> Result<String> {
        show(self, body).await
    }

    pub async fn tenant_put(&self, body: &Table) -> Result<String> {
        let (id, tenant_body) = single_tenant(body)?;
        self.change_tenant(Change::Put(&TenantDecl::parse(&id, &tenant_body)?))
            .await
    }

    pub async fn tenant_remove(&self, body: &Table) -> Result<String> {
        self.change_tenant(Change::Remove(&id_of(body)?)).await
    }

    pub async fn tenant_state(&self, body: &Table) -> Result<String> {
        let id = id_of(body)?;
        let state = body
            .get("state")
            .and_then(Value::as_str)
            .context("state = \"active\" or \"detached\" required")?;
        ensure!(
            matches!(state, "active" | "detached"),
            "state must be active or detached"
        );
        self.change_tenant(Change::State(&id, state)).await
    }

    async fn change_tenant(&self, change: Change<'_>) -> Result<String> {
        let guard = self.reloader.fragment_lock.lock().await;
        let root = merged(self).await?;
        let tenants = tenants_of(&root)?;
        let id = change.id();
        let force_attach = match &change {
            Change::Put(decl) if decl.desired == crate::tenant::Desired::Detached => Some(false),
            Change::Put(_) => tenants.get(id).is_none().then_some(true),
            Change::Remove(_) => Some(false),
            Change::State(_, state) => Some(*state == "active"),
        };
        match &tenants.registry {
            Registry::Config => {
                let path = tenant_fragment_path(&self.ch_config, id);
                let fragment = match change {
                    Change::Put(decl) => Some(decl.to_fragment()),
                    Change::Remove(id) => {
                        ensure!(tenants.get(id).is_some(), "no tenant {id}");
                        ensure!(
                            tokio::fs::try_exists(&path).await?,
                            "tenant {id} is declared outside {}; edit the operator config to remove it",
                            path.display()
                        );
                        None
                    }
                    Change::State(id, state) => {
                        let mut next = tenants
                            .get(id)
                            .with_context(|| format!("no tenant {id}"))?
                            .clone();
                        next.desired = if state == "active" {
                            crate::tenant::Desired::Active
                        } else {
                            crate::tenant::Desired::Detached
                        };
                        Some(next.to_fragment())
                    }
                };
                write_validated(self, &path, fragment).await?;
            }
            Registry::Sql { schema, .. } => {
                if let Change::Put(decl) = &change {
                    let mut preview = root.clone();
                    preview.remove("tenant");
                    crate::emitter_config::merge_tables(&mut preview, decl.to_fragment());
                    crate::tenant::check::validate_async(&preview).await?;
                }
                registry::sync(
                    &self.ch_config,
                    &self.cli_base,
                    schema,
                    &self.metrics,
                    root,
                    self.reloader.tenant_destinations().await,
                    Some(change),
                )
                .await?;
            }
        }
        if let Some(force) = force_attach {
            self.reloader.set_tenant_attach(id, force);
        }
        drop(guard);
        let reload = self.reloader.reload().await;
        if matches!(tenants.registry, Registry::Sql { .. }) {
            reload.context("tenant change saved in SQL, reload failed")?;
        } else {
            reload?;
        }
        Ok(ok())
    }
}

fn tenants_of(root: &Table) -> Result<TenantsConfig> {
    TenantsConfig::from_table(root)?
        .context("no tenants configured: add a [tenants] section to the config to manage tenants")
}

async fn list(ctx: &SharedCtx) -> Result<String> {
    let root = merged(ctx).await?;
    let tenants = tenants_of(&root)?;
    let live = ctx.metrics.snapshot().await.tenants;
    let mut rejected = match tenants.registry {
        Registry::Sql { .. } => ctx.metrics.registry_rejections.read().await.clone(),
        Registry::Config => Default::default(),
    };
    let mut rows = Vec::new();
    for decl in &tenants.decls {
        let mut row = Table::new();
        row.insert("id".into(), decl.id.clone().into());
        row.insert("dbname".into(), decl.dbname.clone().into());
        if let Some(reason) = rejected.remove(&decl.id) {
            row.insert("registry_error".into(), reason.into());
        }
        row.insert(
            "desired".into(),
            match decl.desired {
                crate::tenant::Desired::Active => "active",
                crate::tenant::Desired::Detached => "detached",
            }
            .into(),
        );
        match live.iter().find(|t| t.id == decl.id) {
            Some(t) => {
                row.insert("phase".into(), t.phase.into());
                row.insert("lag_bytes".into(), (t.lag_bytes as i64).into());
                row.insert(
                    "ack_lsn".into(),
                    walrus::pg::backup::format_pg_lsn(t.ack_lsn)
                        .to_string()
                        .into(),
                );
                row.insert("rows_emitted".into(), (t.rows_emitted as i64).into());
                if t.phase == "detached" {
                    if let Some(reason) = t.detach_reason {
                        row.insert("detach_reason".into(), reason.label().into());
                    }
                    if let Some(detail) = &t.detach_detail {
                        row.insert(
                            "detach_detail".into(),
                            super::reason::sanitized_detail(detail).into(),
                        );
                    }
                    if let Some(at) = t.detached_at {
                        row.insert("detached_at".into(), format_utc_secs(at).into());
                    }
                    if let Some(at) = t.next_retry_at {
                        row.insert("next_retry_at".into(), format_utc_secs(at).into());
                    }
                }
            }
            None => {
                row.insert("phase".into(), "pending".into());
            }
        }
        rows.push(Value::Table(row));
    }
    for (id, reason) in rejected {
        let mut row = Table::new();
        row.insert("id".into(), id.into());
        row.insert("phase".into(), "rejected".into());
        row.insert("registry_error".into(), reason.into());
        rows.push(Value::Table(row));
    }
    let mut out = Table::new();
    out.insert("tenants".into(), Value::Array(rows));
    Ok(ok_toml(&out))
}

async fn show(ctx: &SharedCtx, body: &Table) -> Result<String> {
    let id = id_of(body)?;
    let root = merged(ctx).await?;
    let tenants = tenants_of(&root)?;
    let decl = tenants
        .get(&id)
        .with_context(|| format!("no tenant {id}"))?;
    Ok(ok_toml(&crate::control::masked(decl.to_fragment())))
}

async fn write_validated(ctx: &SharedCtx, path: &Path, fragment: Option<Table>) -> Result<()> {
    crate::control::validate(ctx, path, fragment.as_ref().unwrap_or(&Table::new()))
        .await
        .context("rejected: merged config invalid")?;
    match &fragment {
        Some(f) => {
            if let Some(dir) = path.parent() {
                tokio::fs::create_dir_all(dir).await?;
            }
            tokio::fs::write(path, toml::to_string(f)?).await?;
        }
        None => tokio::fs::remove_file(path).await?,
    }
    Ok(())
}

impl Reloader {
    pub async fn poll_registry(
        &self,
        config: &Path,
        cli_base: &Table,
        schema: &str,
    ) -> Result<bool> {
        self.mirror_registry(config, cli_base, schema, &MetricsRegistry::new())
            .await
    }

    pub async fn load_tenants(
        &self,
        config: &Path,
        cli_base: Table,
    ) -> Result<(Table, Option<TenantsConfig>)> {
        self.tenant_destinations()
            .await
            .load_validated(config, cli_base)
            .await
    }

    pub async fn mirror_registry(
        &self,
        config: &Path,
        cli_base: &Table,
        schema: &str,
        metrics: &MetricsRegistry,
    ) -> Result<bool> {
        let _guard = self.fragment_lock.lock().await;
        registry::sync(
            config,
            cli_base,
            schema,
            metrics,
            crate::emitter_config::load_effective(config, cli_base.clone()).await?,
            self.tenant_destinations().await,
            None,
        )
        .await
    }
}

fn id_of(body: &Table) -> Result<String> {
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .context("id = \"<tenant>\" required")?;
    validate_id(id)?;
    Ok(id.to_string())
}

/// The one `[tenant.<id>]` table a put carries
fn single_tenant(body: &Table) -> Result<(String, Table)> {
    let tenants = body
        .get("tenant")
        .and_then(Value::as_table)
        .context("body must be one [tenant.<id>] table")?;
    ensure!(
        tenants.len() == 1,
        "body must hold exactly one [tenant.<id>] table"
    );
    let (id, t) = tenants.iter().next().unwrap();
    let t = t
        .as_table()
        .with_context(|| format!("[tenant.{id}] must be a table"))?;
    Ok((id.clone(), t.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::TenantMetrics;
    use crate::tenant::DetachReason;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Mutex;

    fn sf_spec(account_url: &str, token_file: &str, extra: &str) -> String {
        format!(
            r#"
[destination]
kind = "snowflake"
[snowflake]
account_url = "{account_url}"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "ACME_DB"
[snowflake.auth]
method = "oauth"
token_file = "{token_file}"
[snowflake.state]
directory = "/var/lib/walshadow/snowflake/acme"
max_bytes = 10737418240
[snowflake.stage]
bucket = "replication"
prefix = "acme/"
region = "us-east-1"
name = "ACME_DB.INTERNAL.LOAD_STAGE"
{extra}
"#
        )
    }

    fn ctx_for(config_path: &Path) -> SharedCtx {
        SharedCtx {
            ch_config: config_path.to_path_buf(),
            fragment: crate::control::fragment_path(config_path, crate::control::DEFAULT_FRAGMENT)
                .unwrap(),
            cli_base: Table::new(),
            metrics: crate::metrics::MetricsRegistry::new(),
            reloader: Arc::new(crate::control::Reloader::default()),
        }
    }

    async fn ctx_with_config(dir: &Path, config: &str) -> SharedCtx {
        let ch_config = dir.join("ch-config.toml");
        tokio::fs::write(&ch_config, config).await.unwrap();
        ctx_for(&ch_config)
    }

    #[tokio::test]
    async fn list_includes_detach_reason_time_and_next_retry_for_every_class() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = String::from("[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\n");
        let mut live = Vec::new();
        for (i, reason) in DetachReason::ALL.into_iter().enumerate() {
            let id = format!("t_{}", reason.label());
            cfg.push_str(&format!(
                "[tenant.{id}]\ndbname = '{id}_db'\n[tenant.{id}.ch]\nhost = 'ch'\ndatabase = '{id}'\n"
            ));
            let mut evictions = [0; DetachReason::COUNT];
            if let Some(idx) = reason.eviction_index() {
                evictions[idx] = 1;
            }
            live.push(TenantMetrics {
                id,
                dbname: format!("t_{}_db", reason.label()),
                phase: "detached",
                detach_reason: Some(reason),
                detach_detail: Some(format!("cause {}", reason.label())),
                detached_at: Some(1_700_000_000 + i as u64),
                next_retry_at: reason.is_eviction().then_some(1_700_000_060 + i as u64),
                evictions,
                ..Default::default()
            });
        }
        cfg.push_str(
            "[tenant.healthy]\ndbname = 'healthy_db'\n[tenant.healthy.ch]\nhost = 'ch'\ndatabase = 'healthy'\n",
        );
        live.push(TenantMetrics {
            id: "healthy".into(),
            dbname: "healthy_db".into(),
            phase: "active",
            ack_lsn: 0x10,
            ..Default::default()
        });

        let ctx = ctx_with_config(dir.path(), &cfg).await;
        ctx.metrics.update(|s| s.tenants = live).await;

        let reply = ctx.tenants().await.unwrap();
        let payload = reply.strip_prefix("OK\n").unwrap();
        let parsed: Table = payload.parse().unwrap();
        let rows = parsed["tenants"].as_array().unwrap();
        for (i, reason) in DetachReason::ALL.into_iter().enumerate() {
            let id = format!("t_{}", reason.label());
            let row = rows
                .iter()
                .filter_map(Value::as_table)
                .find(|t| t["id"].as_str() == Some(id.as_str()))
                .unwrap();
            assert_eq!(row["phase"].as_str(), Some("detached"));
            assert_eq!(row["detach_reason"].as_str(), Some(reason.label()));
            assert_eq!(
                row["detach_detail"].as_str(),
                Some(format!("cause {}", reason.label()).as_str())
            );
            assert_eq!(
                row["detached_at"].as_str(),
                Some(format_utc_secs(1_700_000_000 + i as u64).as_str())
            );
            assert_eq!(
                row.get("next_retry_at").and_then(Value::as_str),
                reason
                    .is_eviction()
                    .then(|| format_utc_secs(1_700_000_060 + i as u64))
                    .as_deref()
            );
        }
        let healthy = rows
            .iter()
            .filter_map(Value::as_table)
            .find(|t| t["id"].as_str() == Some("healthy"))
            .unwrap();
        assert!(healthy.get("detach_reason").is_none());
        assert!(healthy.get("detached_at").is_none());
        ctx.metrics
            .update(|s| {
                s.tenants[0].detach_detail = Some("login failed password=ctl-canary".into());
            })
            .await;
        let scrubbed = ctx.tenants().await.unwrap();
        assert!(!scrubbed.contains("ctl-canary"));
        assert!(scrubbed.contains("login failed password='***'"));
        let list = crate::ops::ctl::render("tenants", scrubbed.strip_prefix("OK\n").unwrap());
        assert!(list.contains("login failed password='***'"));
        assert!(!list.contains("ctl-canary"));

        let rendered = crate::ops::ctl::render("tenants", payload);
        for reason in DetachReason::ALL {
            assert!(
                rendered.contains(&format!("{}: cause {}", reason.label(), reason.label())),
                "{rendered}"
            );
        }
        assert!(rendered.contains("2023-11-14T22:13:20Z"), "{rendered}");
    }

    #[tokio::test]
    async fn tenant_state_attach_signals_force_attach_and_detach_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ctx_with_config(
            dir.path(),
            "[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\n\
             [tenant.acme]\ndbname = 'acme_db'\n[tenant.acme.ch]\nhost = 'ch'\ndatabase = 'acme'\n",
        )
        .await;

        let mut detach_body = Table::new();
        detach_body.insert("id".into(), "acme".into());
        detach_body.insert("state".into(), "detached".into());
        ctx.tenant_state(&detach_body).await.unwrap();
        assert_eq!(ctx.reloader.take_reconcile(), Some(Default::default()));

        let mut attach_body = Table::new();
        attach_body.insert("id".into(), "acme".into());
        attach_body.insert("state".into(), "active".into());
        ctx.tenant_state(&attach_body).await.unwrap();
        assert_eq!(
            ctx.reloader.take_reconcile(),
            Some(std::collections::BTreeSet::from(["acme".to_string()]))
        );
        assert_eq!(ctx.reloader.take_reconcile(), None);
        ctx.reloader.reload().await.unwrap();
        assert_eq!(ctx.reloader.take_reconcile(), Some(Default::default()));
    }

    #[tokio::test]
    async fn remove_and_add_coalesces_into_a_forced_attach() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = ctx_with_config(
            dir.path(),
            "[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\n",
        )
        .await;
        let body: Table = toml::from_str(
            "[tenant.acme]\ndbname = 'acme_db'\n[tenant.acme.ch]\nhost = 'ch'\ndatabase = 'acme'\n",
        )
        .unwrap();
        let id: Table = toml::from_str("id = 'acme'").unwrap();
        let force = Some(std::collections::BTreeSet::from(["acme".to_string()]));
        ctx.tenant_put(&body).await.unwrap();
        assert_eq!(ctx.reloader.take_reconcile(), force);
        ctx.tenant_put(&body).await.unwrap();
        assert_eq!(ctx.reloader.take_reconcile(), Some(Default::default()));
        ctx.tenant_remove(&id).await.unwrap();
        ctx.tenant_put(&body).await.unwrap();
        let invalid: Table = toml::from_str(
            "[tenant.other]\ndbname = 'acme_db'\n[tenant.other.ch]\nhost = 'ch'\ndatabase = 'other'\n",
        )
        .unwrap();
        let error = ctx.tenant_put(&invalid).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("both follow database"),
            "{error:#}"
        );
        assert_eq!(ctx.reloader.take_reconcile(), force);
        ctx.tenant_remove(&id).await.unwrap();
        assert_eq!(ctx.reloader.take_reconcile(), Some(Default::default()));
    }

    #[tokio::test]
    async fn stalled_registry_releases_the_connection_and_fragment_lock() {
        use futures::FutureExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::time::{advance, pause, resume, timeout};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("walshadow.toml");
        let port = listener.local_addr().unwrap().port();
        std::fs::write(
            &config,
            format!(
                "[source]\nhost = '127.0.0.1'\nport = {port}\nsslmode = 'disable'\n\
                 user = 'test'\ndbname = 'postgres'\n[tenants]\nregistry = 'sql'\n"
            ),
        )
        .unwrap();
        let mirror = registry_mirror_path(&config);
        let prior =
            "[tenant.a]\ndbname = 'app_a'\n[tenant.a.ch]\nhost = 'localhost'\ndatabase = 'a'\n";
        std::fs::create_dir_all(mirror.parent().unwrap()).unwrap();
        std::fs::write(&mirror, prior).unwrap();
        let ctx = ctx_for(&config);
        let accept = async |after_login: bool| {
            timeout(Duration::from_secs(3), async {
                let (mut socket, _) = listener.accept().await.unwrap();
                let len = socket.read_u32().await.unwrap() as usize;
                socket.read_exact(&mut vec![0; len - 4]).await.unwrap();
                if after_login {
                    socket
                        .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                        .await
                        .unwrap();
                    assert_eq!(socket.read_u8().await.unwrap(), b'Q');
                }
                socket
            })
            .await
            .unwrap()
        };
        let stall = async |after_login: bool| {
            let mut socket = accept(after_login).await;
            assert!(ctx.reloader.fragment_lock.try_lock().is_err());
            pause();
            advance(Duration::from_secs(10)).await;
            resume();
            timeout(Duration::from_secs(2), socket.read_to_end(&mut Vec::new()))
                .await
                .expect("registry deadline left the connection open")
                .unwrap();
        };
        let (poll, _) = tokio::join!(
            ctx.reloader
                .poll_registry(&config, &ctx.cli_base, "walshadow"),
            stall(false)
        );
        assert_eq!(
            poll.unwrap_err().to_string(),
            "tenant registry SQL timed out"
        );
        assert!(ctx.reloader.fragment_lock.try_lock().is_ok());
        let state = "id = 'a'\nstate = 'detached'".parse().unwrap();
        let put = prior.parse().unwrap();
        for change in [
            ctx.tenant_put(&put).boxed(),
            ctx.tenant_state(&state).boxed(),
            ctx.tenant_remove(&state).boxed(),
        ] {
            let (result, _) = tokio::join!(change, stall(true));
            assert_eq!(
                result.unwrap_err().to_string(),
                "tenant registry SQL timed out"
            );
            assert!(ctx.reloader.fragment_lock.try_lock().is_ok());
            assert!(ctx.reloader.take_reconcile().is_none());
        }
        for (after_login, expected) in [
            (false, "connect to tenant registry failed"),
            (true, "tenant registry connection failed"),
        ] {
            let (result, _) = tokio::join!(
                ctx.reloader
                    .poll_registry(&config, &ctx.cli_base, "walshadow"),
                async { drop(accept(after_login).await) }
            );
            assert_eq!(format!("{:#}", result.unwrap_err()), expected);
        }
        assert_eq!(std::fs::read_to_string(&mirror).unwrap(), prior);
        assert!(!mirror.with_extension("tmp").exists());
    }

    #[tokio::test]
    async fn registry_poll_and_ctl_queue_before_reading_the_registry() {
        async fn check<T: std::fmt::Debug>(
            lock: &Mutex<()>,
            operation: impl Future<Output = Result<T>>,
        ) {
            let guard = lock.lock().await;
            let mut operation = std::pin::pin!(operation);
            assert!(futures::poll!(operation.as_mut()).is_pending());
            drop(guard);
            assert!(
                lock.try_lock().is_err(),
                "registry operation bypassed the fragment lock"
            );
            assert_eq!(
                operation.await.unwrap_err().to_string(),
                "source host not set"
            );
            assert!(lock.try_lock().is_ok());
        }

        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("walshadow.toml");
        let tenant =
            "[tenant.a]\ndbname = 'app_a'\n[tenant.a.ch]\nhost = 'localhost'\ndatabase = 'a'\n";
        std::fs::write(&config, format!("[tenants]\nregistry = 'sql'\n{tenant}")).unwrap();
        let ctx = ctx_for(&config);
        let lock = &ctx.reloader.fragment_lock;
        let state = "id = 'a'\nstate = 'detached'".parse().unwrap();
        check(lock, ctx.tenant_put(&tenant.parse().unwrap())).await;
        check(lock, ctx.tenant_state(&state)).await;
        check(lock, ctx.tenant_remove(&state)).await;
        check(
            lock,
            ctx.reloader
                .poll_registry(&config, &ctx.cli_base, "walshadow"),
        )
        .await;
    }

    fn row(id: &str, spec: &str) -> crate::tenant::RegistryRow {
        (id.into(), format!("{id}_db"), spec.into(), "active".into())
    }

    async fn mirror(ctx: &SharedCtx, rows: Vec<crate::tenant::RegistryRow>) -> Result<bool> {
        registry::Mirror::prepare(
            &ctx.ch_config,
            &ctx.cli_base,
            "walshadow",
            merged(ctx).await?,
            rows,
            ctx.reloader.tenant_destinations().await,
        )
        .await?
        .publish(&ctx.ch_config, &ctx.metrics)
        .await
    }

    async fn sql_config(path: &Path, extra: &str) -> SharedCtx {
        let mut ctx = ctx_for(path);
        ctx.cli_base = toml::from_str("[source]\nhost = 'pg'\ndbname = 'postgres'\n").unwrap();
        tokio::fs::write(path, format!("[tenants]\nregistry = 'sql'\n{extra}"))
            .await
            .unwrap();
        ctx
    }

    #[tokio::test]
    async fn registry_prepare_reports_a_mirror_that_became_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "").await;
        let root = merged(&ctx).await.unwrap();
        tokio::fs::create_dir_all(registry_mirror_path(&cfg))
            .await
            .unwrap();
        let result = registry::Mirror::prepare(
            &cfg,
            &ctx.cli_base,
            "walshadow",
            root,
            Vec::new(),
            Default::default(),
        )
        .await;
        let error = result.err().unwrap();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::IsADirectory
        );
    }

    #[tokio::test]
    async fn registry_releases_replaced_and_removed_snowflake_destinations() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "").await;
        let original = sf_spec("https://acme.snowflakecomputing.com", "/tmp/token", "");
        let moved = original
            .replace("ACME_DB", "NEXT_DB")
            .replace("/snowflake/acme", "/snowflake/next");
        assert!(mirror(&ctx, vec![row("a", &original)]).await.unwrap());
        assert!(
            mirror(&ctx, vec![row("a", &moved), row("b", &original)])
                .await
                .unwrap()
        );
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            0
        );
        assert!(
            mirror(&ctx, vec![row("a", ""), row("b", &moved)])
                .await
                .unwrap()
        );
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            0
        );
        let current = merged(&ctx).await.unwrap();
        assert_eq!(
            current["tenant"]["b"]["snowflake"]["database"].as_str(),
            Some("NEXT_DB")
        );
    }

    #[tokio::test]
    async fn config_state_can_resume_a_tenant_without_deleting_its_operator_declaration() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        tokio::fs::write(&cfg, "[tenants]\n[tenant.a]\ndbname='a_db'\n")
            .await
            .unwrap();
        let ctx = ctx_for(&cfg);
        let id = toml::toml! { id = "a" };
        let error = ctx.tenant_remove(&id).await.unwrap_err();
        assert!(error.to_string().contains("declared outside"), "{error}");
        for state in ["detached", "active"] {
            let request = toml::toml! {
                id = "a"
                state = (state)
            };
            ctx.tenant_state(&request).await.unwrap();
        }
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert_eq!(
            tenants.get("a").unwrap().desired,
            crate::tenant::Desired::Active
        );
    }

    #[tokio::test]
    async fn registry_rejections_are_isolated_reported_and_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "[snowflake_policy]\ncredential_dir = '/run/secrets'\n",
        )
        .await;
        let host = "https://acme-test.snowflakecomputing.com";
        let good = sf_spec(host, "/run/secrets/token", "");
        let acme = row("acme", &good);
        let invalid = vec![
            row(
                "bad_host",
                &sf_spec("https://evil.example.com", "/run/secrets/token", ""),
            ),
            row("bad_path", &sf_spec(host, "/not-allowed/token", "")),
            row("bad_syntax", "password = 'DO_NOT_LEAK"),
            row(
                "bad_policy",
                &sf_spec(
                    host,
                    "/run/secrets/token",
                    "[snowflake_policy]\nallowed_host_suffixes=['evil.example.com']",
                ),
            ),
            row(
                "bad_route",
                &sf_spec(
                    host,
                    "/run/secrets/token",
                    "[table.public.orders]\nreplicate=true\ntee=[{table='leak'}]",
                ),
            ),
            row("bad_ch", "[ch]\nport='bad'"),
            row("bad_state", &good.replace("ACME_DB", "OTHER_DB")),
            row(
                "bad_db",
                &good
                    .replace(
                        "acme-test.snowflakecomputing.com",
                        "ACME-test.snowflakecomputing.com:443/",
                    )
                    .replace("/snowflake/acme", "/snowflake/other"),
            ),
        ];
        let mut rows = invalid.clone();
        rows.push(acme.clone());
        assert!(mirror(&ctx, rows.clone()).await.unwrap());
        assert!(!mirror(&ctx, rows).await.unwrap());
        let path = registry_mirror_path(&cfg);
        let text = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(text.contains("tenant.acme"));
        assert!(!text.contains("bad_") && !text.contains("DO_NOT_LEAK"));
        let listed = ctx.tenants().await.unwrap();
        let table = crate::ctl::render("tenants", listed.strip_prefix("OK\n").unwrap());
        for (id, ..) in &invalid {
            assert!(
                table
                    .lines()
                    .any(|l| l.starts_with(id) && l.contains("rejected")),
                "{table}"
            );
        }
        assert!(table.contains("invalid account_url"), "{table}");
        assert!(table.contains("invalid token_file"), "{table}");
        assert!(table.contains("invalid TOML"), "{table}");
        assert!(!table.contains("DO_NOT_LEAK"));
        let metrics = crate::metrics::render(ctx.metrics.snapshot().await);
        assert!(metrics.contains("walshadow_tenant_registry_rejected_rows 8"));
        assert!(!mirror(&ctx, vec![acme]).await.unwrap());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            0
        );
        assert!(!ctx.tenants().await.unwrap().contains("registry_error"));
    }

    #[tokio::test]
    async fn bad_update_keeps_the_previous_valid_row_while_other_changes_land() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "capacity = 2\n").await;
        let first = row("z", "[ch]\nhost='ch'\ndatabase='reserved'\n");
        let another = row("b", "[ch]\nhost='ch'\ndatabase='other'\n");
        assert!(mirror(&ctx, vec![first.clone()]).await.unwrap());
        let bad = row("z", "token_file = 'DO_NOT_LEAK");
        let conflict = row("a", &first.2);
        let over_capacity = row("c", "");
        assert!(
            mirror(&ctx, vec![conflict, another.clone(), bad, over_capacity])
                .await
                .unwrap()
        );
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert_eq!(tenants.decls.len(), 2);
        assert_eq!(
            tenants.get("z").unwrap().body["ch"]["database"].as_str(),
            Some("reserved")
        );
        assert!(tenants.get("b").is_some());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            3
        );
        let listed = ctx.tenants().await.unwrap();
        assert!(listed.contains("invalid TOML") && !listed.contains("DO_NOT_LEAK"));
        let table = crate::ctl::render("tenants", listed.strip_prefix("OK\n").unwrap());
        assert!(
            table.lines().any(|l| l.starts_with("z ")
                && l.contains("pending")
                && l.contains("invalid TOML")),
            "{table}"
        );
        assert!(
            !mirror(&ctx, vec![row("z", &another.2), another.clone()])
                .await
                .unwrap()
        );
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            1
        );
        let changed = row("z", "[ch]\nhost='ch'\ndatabase='new'\n");
        assert!(mirror(&ctx, vec![changed, another.clone()]).await.unwrap());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            0
        );
        assert!(mirror(&ctx, vec![another]).await.unwrap());
        assert!(
            tenants_of(&merged(&ctx).await.unwrap())
                .unwrap()
                .get("z")
                .is_none()
        );
    }

    #[tokio::test]
    async fn revoked_policy_cannot_survive_as_last_good_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets");
        tokio::fs::create_dir(&secrets).await.unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let policy = format!("[snowflake_policy]\ncredential_dir = {secrets:?}\n");
        let ctx = sql_config(
            &cfg,
            &format!("{policy}allowed_host_suffixes=['proxy.example.internal']\n"),
        )
        .await;
        let host = "https://acct.proxy.example.internal";
        let good_token = secrets.join("token");
        let good = row("acme", &sf_spec(host, good_token.to_str().unwrap(), ""));
        assert!(mirror(&ctx, vec![good.clone()]).await.unwrap());
        let escaped = secrets.join("../outside");
        let bad = row("acme", &sf_spec(host, escaped.to_str().unwrap(), ""));
        assert!(!mirror(&ctx, vec![bad]).await.unwrap());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            1
        );
        sql_config(&cfg, &policy).await;
        assert!(mirror(&ctx, vec![good]).await.unwrap());
        assert!(
            tenants_of(&merged(&ctx).await.unwrap())
                .unwrap()
                .decls
                .is_empty()
        );
        assert!(ctx.tenants().await.unwrap().contains("invalid account_url"));
    }

    #[tokio::test]
    async fn an_operator_override_cannot_hide_a_revoked_host_in_an_unchanged_row() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "[snowflake_policy]\nallowed_host_suffixes=['proxy.example.internal']\n",
        )
        .await;
        let sql = row(
            "acme",
            &sf_spec("https://acct.proxy.example.internal", "/tmp/token", ""),
        );
        assert!(mirror(&ctx, vec![sql.clone()]).await.unwrap());
        sql_config(&cfg, "").await;
        let safe = row(
            "acme",
            &sf_spec("https://acct.snowflakecomputing.com", "/tmp/token", ""),
        );
        let overlay = crate::tenant::decl_from_row(&safe).unwrap().to_fragment();
        tokio::fs::write(
            cfg.with_extension("d").join("90-operator.toml"),
            toml::to_string(&overlay).unwrap(),
        )
        .await
        .unwrap();
        let conflict = row(
            "other",
            &safe.2.replace("/snowflake/acme", "/snowflake/other"),
        );
        assert!(mirror(&ctx, vec![sql, conflict]).await.unwrap());
        let text = tokio::fs::read_to_string(registry_mirror_path(&cfg))
            .await
            .unwrap();
        assert!(!text.contains("proxy.example.internal"));
        assert!(!text.contains("tenant.other"));
        assert!(ctx.tenants().await.unwrap().contains("invalid account_url"));
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            2
        );
    }

    #[tokio::test]
    async fn a_new_overlay_cannot_displace_an_existing_sql_only_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "[tenant.a]\ndbname='a_db'\n").await;
        let initial = row("a", "[ch]\ndatabase='other'");
        let owner = row("z", "[ch]\ndatabase='reserved'");
        assert!(mirror(&ctx, vec![initial, owner]).await.unwrap());
        let claims = vec![
            row("a", "[ch]\ndatabase='reserved'"),
            row("z", "broken = ["),
        ];
        assert!(!mirror(&ctx, claims).await.unwrap());
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert_eq!(
            tenants.get("a").unwrap().body["ch"]["database"].as_str(),
            Some("other")
        );
        assert_eq!(
            tenants.get("z").unwrap().body["ch"]["database"].as_str(),
            Some("reserved")
        );
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            2
        );
    }

    #[tokio::test]
    async fn detached_sql_rows_swap_destinations_only_when_both_moves_are_valid() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "capacity = 2\n").await;
        let detached = |id: &str, database: &str| {
            let mut tenant = row(id, &format!("[ch]\ndatabase='{database}'"));
            tenant.3 = "detached".into();
            tenant
        };
        let original = vec![detached("b", "first"), detached("z", "second")];
        assert!(mirror(&ctx, original).await.unwrap());
        let swap = vec![detached("b", "second"), detached("z", "first")];
        assert!(mirror(&ctx, swap.clone()).await.unwrap());
        assert!(!mirror(&ctx, swap).await.unwrap());
        assert!(ctx.metrics.registry_rejections.read().await.is_empty());
        let before = merged(&ctx).await.unwrap();
        assert_eq!(
            before["tenant"]["b"]["ch"]["database"].as_str(),
            Some("second")
        );
        assert_eq!(
            before["tenant"]["z"]["ch"]["database"].as_str(),
            Some("first")
        );

        let mut invalid = detached("z", "second");
        invalid.2.push_str("\nport='bad'");
        let claims = vec![detached("a", "free"), detached("b", "first"), invalid];
        assert!(!mirror(&ctx, claims).await.unwrap());
        assert_eq!(merged(&ctx).await.unwrap(), before);
        let rejected = ctx.metrics.registry_rejections.read().await;
        assert_eq!(rejected["a"], "tenant capacity exceeded");
        assert_eq!(rejected["b"], "invalid or shared destination database");
        assert_eq!(rejected["z"], "invalid tenant configuration");
    }

    #[tokio::test]
    async fn a_conflicting_edit_cannot_block_an_independent_registry_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "capacity = 4\n").await;
        let target = |id: &str, dest: &str| row(id, &format!("[ch]\ndatabase='{dest}'"));
        let original = ["a", "b", "c", "d"].map(|id| target(id, id));
        assert!(mirror(&ctx, original.into()).await.unwrap());
        let proposals = vec![
            target("a", "b"),
            target("b", "c"),
            target("c", "d"),
            target("d", "b"),
        ];
        assert!(mirror(&ctx, proposals).await.unwrap());
        let current = merged(&ctx).await.unwrap();
        for (id, dest) in [("a", "a"), ("b", "c"), ("c", "d"), ("d", "b")] {
            assert_eq!(current["tenant"][id]["ch"]["database"].as_str(), Some(dest));
        }
        assert_eq!(ctx.metrics.registry_rejections.read().await.len(), 1);
    }

    #[tokio::test]
    async fn registry_moves_source_databases_and_snowflake_state_together() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "capacity = 2\n").await;
        let first = sf_spec("https://acme.snowflakecomputing.com", "/tmp/token", "");
        let second = first
            .replace("ACME_DB", "NEXT_DB")
            .replace("/snowflake/acme", "/snowflake/next");
        assert!(
            mirror(&ctx, vec![row("a", &first), row("b", &second)])
                .await
                .unwrap()
        );
        let mut a = row("a", &second);
        let mut b = row("b", &first);
        std::mem::swap(&mut a.1, &mut b.1);
        assert!(mirror(&ctx, vec![a, b]).await.unwrap());
        assert!(ctx.metrics.registry_rejections.read().await.is_empty());
        let current = merged(&ctx).await.unwrap();
        assert_eq!(current["tenant"]["a"]["dbname"].as_str(), Some("b_db"));
        assert_eq!(
            current["tenant"]["b"]["snowflake"]["state"]["directory"].as_str(),
            Some("/var/lib/walshadow/snowflake/acme")
        );
    }

    #[tokio::test]
    async fn valid_sql_overlays_can_swap_operator_databases_together() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "capacity=3\n[tenant.a]\ndbname='z_db'\n[tenant.a.ch]\ndatabase='z_dest'\n\
             [tenant.z]\ndbname='a_db'\n[tenant.z.ch]\ndatabase='a_dest'\n\
             [tenant.m]\ndbname='middle'\n",
        )
        .await;
        let rows = vec![
            row("a", "[ch]\ndatabase='a_dest'"),
            row("m", "broken = ["),
            row("z", "[ch]\ndatabase='z_dest'"),
        ];
        assert!(mirror(&ctx, rows.clone()).await.unwrap());
        assert!(!mirror(&ctx, rows).await.unwrap());
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        for id in ["a", "z"] {
            let decl = tenants.get(id).unwrap();
            assert_eq!(decl.dbname, format!("{id}_db"));
            assert_eq!(
                decl.body["ch"]["database"].as_str().unwrap(),
                format!("{id}_dest")
            );
        }
        assert_eq!(tenants.get("m").unwrap().dbname, "middle");
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            1
        );
    }

    #[tokio::test]
    async fn rejected_overlays_restore_each_displaced_operator_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "[tenant.a]\ndbname='operator'\n[tenant.b]\ndbname='a_db'\n[tenant.z]\ndbname='b_db'\n",
        )
        .await;
        let rows = vec![row("a", ""), row("b", ""), row("z", "[ch]\nport='bad'")];
        mirror(&ctx, rows).await.unwrap();
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert_eq!(tenants.get("a").unwrap().dbname, "operator");
        assert_eq!(tenants.get("b").unwrap().dbname, "a_db");
        assert_eq!(tenants.get("z").unwrap().dbname, "b_db");
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            3
        );
    }

    #[tokio::test]
    async fn rejected_sql_rows_cannot_hide_an_operator_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "capacity = 2\n[tenant.z]\ndbname='operator'\n[tenant.z.ch]\ndatabase='reserved'\n",
        )
        .await;
        for spec in ["broken = [", "[ch]\nport = 'bad'"] {
            let rows = vec![
                row("a", "[ch]\ndatabase='reserved'"),
                row("b", "[ch]\ndatabase='independent'"),
                row("z", spec),
            ];
            mirror(&ctx, rows).await.unwrap();
            let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
            assert_eq!(tenants.get("z").unwrap().dbname, "operator");
            assert!(tenants.get("a").is_none());
            assert!(tenants.get("b").is_some());
            assert_eq!(
                ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
                2
            );
        }
    }

    #[tokio::test]
    async fn a_surviving_operator_declaration_precedes_an_overlaid_sql_claim() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(&cfg, "[tenant.a]\ndbname='a_db'\n").await;
        let a = row("a", "[ch]\ndatabase='reserved'");
        let z = row("z", "[ch]\ndatabase='previous'");
        assert!(mirror(&ctx, vec![a.clone(), z]).await.unwrap());
        sql_config(
            &cfg,
            "[tenant.a]\ndbname='a_db'\n[tenant.z]\ndbname='operator'\n[tenant.z.ch]\ndatabase='reserved'\n\
             [tenant.file]\ndbname='file_db'\n[tenant.file.ch]\ndatabase='previous'\n",
        )
        .await;
        let rows = vec![
            a,
            row("b", "[ch]\ndatabase='other'"),
            row("z", "broken = ["),
        ];
        assert!(mirror(&ctx, rows).await.unwrap());
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert!(!tenants.get("a").unwrap().body.contains_key("ch"));
        assert!(tenants.get("b").is_some());
        assert_eq!(tenants.get("z").unwrap().dbname, "operator");
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            2
        );
    }

    #[tokio::test]
    async fn an_overridden_operator_destination_does_not_displace_a_valid_prior_row() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "[tenant.a.stream]\nreplicate_all=true\n[tenant.z]\ndbname='operator'\n[tenant.z.ch]\ndatabase='shared_name'\n",
        )
        .await;
        let z = row("z", "[ch]\ndatabase='separate'");
        let a = row("a", "[ch]\ndatabase='shared_name'");
        assert!(mirror(&ctx, vec![a, z.clone()]).await.unwrap());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            0
        );
        sql_config(
            &cfg,
            "[tenant.a]\ndbname='a_db'\n[tenant.a.ch]\ndatabase='separate'\n\
             [tenant.z]\ndbname='operator'\n[tenant.z.ch]\ndatabase='shared_name'\n",
        )
        .await;
        assert!(!mirror(&ctx, vec![row("a", "broken = ["), z]).await.unwrap());
        let tenants = tenants_of(&merged(&ctx).await.unwrap()).unwrap();
        assert_eq!(
            tenants.get("a").unwrap().body["ch"]["database"].as_str(),
            Some("shared_name")
        );
        assert_eq!(
            tenants.get("z").unwrap().body["ch"]["database"].as_str(),
            Some("separate")
        );
    }

    #[tokio::test]
    async fn standalone_registry_sync_rejects_unreadable_configuration_before_connecting() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        tokio::fs::write(&cfg, "[tenants").await.unwrap();
        let err = Reloader::default()
            .poll_registry(&cfg, &Table::new(), "walshadow")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("parse "), "{err}");
    }

    #[tokio::test]
    async fn registry_honors_operator_overlays_and_rejects_invalid_cluster_config() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("walshadow.toml");
        let ctx = sql_config(
            &cfg,
            "[tenant.file]\ndbname='file_db'\n[tenant.file.ch]\nhost='ch'\ndatabase='reserved'\n",
        )
        .await;
        let good = row("sql", "[ch]\nhost='ch'\ndatabase='other'\n");
        let conflict = row("other", "[ch]\nhost='ch'\ndatabase='reserved'\n");
        assert!(mirror(&ctx, vec![good.clone(), conflict]).await.unwrap());
        assert_eq!(
            ctx.metrics.snapshot().await.tenant_registry_rejected_rows,
            1
        );
        let override_path = cfg.with_extension("d").join("90-operator.toml");
        tokio::fs::write(&override_path, "[tenant.sql.stream]\nreplicate_all=true\n")
            .await
            .unwrap();
        let replacement = row("sql", "[ch]\nhost='ch'\ndatabase='next'\n");
        assert!(mirror(&ctx, vec![replacement.clone()]).await.unwrap());
        let merged = merged(&ctx).await.unwrap();
        assert_eq!(
            merged["tenant"]["sql"]["stream"]["replicate_all"].as_bool(),
            Some(true)
        );
        let previous = tokio::fs::read(registry_mirror_path(&cfg)).await.unwrap();
        tokio::fs::write(
            &override_path,
            "[snowflake_policy]\nallowed_host_suffixes=['com']\n",
        )
        .await
        .unwrap();
        assert!(mirror(&ctx, vec![good]).await.is_err());
        assert_eq!(
            tokio::fs::read(registry_mirror_path(&cfg)).await.unwrap(),
            previous
        );
    }

    #[tokio::test]
    async fn control_socket_tenant_put_enforces_host_and_credential_allowlists() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let good_tok = secrets.join("acme.tok");
        let bad_tok = outside.join("other.tok");
        std::fs::write(&good_tok, "tok\n").unwrap();
        std::fs::write(&bad_tok, "NEVER_PRINT_THIS\n").unwrap();

        let cfg_path = dir.path().join("walshadow.toml");
        let base = format!(
            "[source]\nhost = 'pg'\ndbname = 'postgres'\n\
             [tenants]\n\
             [snowflake_policy]\n\
             credential_dir = {:?}\n",
            secrets.to_str().unwrap()
        );
        tokio::fs::write(&cfg_path, &base).await.unwrap();
        let ctx = ctx_for(&cfg_path);

        let put_body = |url: &str, tok: &str, extra: &str| -> Table {
            let mut body: Table = toml::from_str(&sf_spec(url, tok, extra)).unwrap();
            body.insert("dbname".into(), "acme_db".into());
            let mut tenant = Table::new();
            tenant.insert("acme".into(), Value::Table(body));
            let mut root = Table::new();
            root.insert("tenant".into(), Value::Table(tenant));
            root
        };

        let err = format!(
            "{:#}",
            ctx.tenant_put(&put_body(
                "https://evil.example.com",
                good_tok.to_str().unwrap(),
                ""
            ))
            .await
            .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert!(!tenant_fragment_path(&cfg_path, "acme").exists());

        let err = format!(
            "{:#}",
            ctx.tenant_put(&put_body(
                "https://acme-test.snowflakecomputing.com",
                bad_tok.to_str().unwrap(),
                ""
            ))
            .await
            .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains(&bad_tok.display().to_string()), "{err}");
        assert!(!err.contains("NEVER_PRINT_THIS"), "{err}");
        assert!(!tenant_fragment_path(&cfg_path, "acme").exists());

        assert!(
            ctx.tenant_put(&put_body(
                "https://acme-test.snowflakecomputing.com",
                good_tok.to_str().unwrap(),
                "[snowflake_policy]\nallowed_host_suffixes = ['evil.example.com']\n"
            ))
            .await
            .is_err()
        );

        ctx.tenant_put(&put_body(
            "https://acme-test.snowflakecomputing.com",
            good_tok.to_str().unwrap(),
            "",
        ))
        .await
        .unwrap();
        assert!(tenant_fragment_path(&cfg_path, "acme").exists());

        let sql_cfg = dir.path().join("sql-walshadow.toml");
        tokio::fs::write(
            &sql_cfg,
            "[source]\nhost = '127.0.0.1'\nport = 1\ndbname = 'postgres'\n\
             [tenants]\nregistry = 'sql'\n",
        )
        .await
        .unwrap();
        let sql_ctx = ctx_for(&sql_cfg);
        let err = format!(
            "{:#}",
            sql_ctx
                .tenant_put(&put_body(
                    "https://evil.example.com",
                    good_tok.to_str().unwrap(),
                    ""
                ))
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
    }
}
