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
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use toml::{Table, Value};

use crate::control::{Reloader, SharedCtx, ok, ok_toml};
use crate::tenant::{
    Registry, TenantDecl, TenantsConfig, decls_from_rows, format_utc_secs, registry_ddl,
    validate_id,
};

/// Fragment the config registry keeps for tenant `id`
pub fn tenant_fragment_path(config: &Path, id: &str) -> PathBuf {
    config
        .with_extension("d")
        .join(format!("60-tenant-{id}.toml"))
}

/// Mirror of the SQL registry
pub fn registry_mirror_path(config: &Path) -> PathBuf {
    config.with_extension("d").join("70-registry.toml")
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

    async fn change_tenant(&self, change: impl Future<Output = Result<()>>) -> Result<String> {
        {
            let _guard = self.reloader.fragment_lock.lock().await;
            change.await?;
        }
        self.reloader.reload().await?;
        Ok(ok())
    }

    pub async fn tenant_put(&self, body: &Table) -> Result<String> {
        self.change_tenant(put(self, body)).await
    }

    pub async fn tenant_remove(&self, body: &Table) -> Result<String> {
        self.change_tenant(remove(self, body)).await
    }

    pub async fn tenant_state(&self, body: &Table) -> Result<String> {
        self.change_tenant(set_state(self, body)).await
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
    let mut rows = Vec::new();
    for decl in &tenants.decls {
        let mut row = Table::new();
        row.insert("id".into(), decl.id.clone().into());
        row.insert("dbname".into(), decl.dbname.clone().into());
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

async fn put(ctx: &SharedCtx, body: &Table) -> Result<()> {
    let (id, tenant_body) = single_tenant(body)?;
    let decl = TenantDecl::parse(&id, &tenant_body)?;
    let root = merged(ctx).await?;
    let tenants = tenants_of(&root)?;
    let is_new = tenants.get(&id).is_none();
    match tenants.registry {
        Registry::Config => {
            let path = tenant_fragment_path(&ctx.ch_config, &id);
            write_validated(ctx, &path, Some(decl.to_fragment())).await?
        }
        Registry::Sql { schema, .. } => {
            let mut spec = decl.to_fragment();
            let spec = spec
                .get_mut("tenant")
                .and_then(|t| t.get_mut(&id))
                .and_then(Value::as_table_mut)
                .map(std::mem::take)
                .unwrap_or_default();
            let mut spec = spec;
            spec.remove("dbname");
            let state = match spec
                .remove("state")
                .and_then(|v| v.as_str().map(str::to_owned))
            {
                Some(s) => s,
                None => "active".into(),
            };
            // Validate the would-be merged config before the row lands
            let mut preview = root.clone();
            crate::emitter_config::merge_tables(&mut preview, decl.to_fragment());
            crate::tenant::check::validate(&preview)?;
            let s = crate::pg::quote_ident(&schema);
            let write = RegistryWrite {
                sql: format!(
                    "INSERT INTO {s}.tenant (id, dbname, spec, state, updated_at) \
                     VALUES ($1, $2, $3, $4, now()) \
                     ON CONFLICT (id) DO UPDATE SET dbname = EXCLUDED.dbname, \
                     spec = EXCLUDED.spec, state = EXCLUDED.state, updated_at = now()"
                ),
                params: &[&id, &decl.dbname, &toml::to_string(&spec)?, &state],
            };
            mirror_registry(&ctx.ch_config, &root, &ctx.cli_base, &schema, Some(write)).await?;
        }
    }
    if is_new || decl.desired == crate::tenant::Desired::Detached {
        ctx.reloader
            .set_tenant_attach(&id, decl.desired == crate::tenant::Desired::Active);
    }
    Ok(())
}

async fn remove(ctx: &SharedCtx, body: &Table) -> Result<()> {
    let id = id_of(body)?;
    let root = merged(ctx).await?;
    let tenants = tenants_of(&root)?;
    ensure!(tenants.get(&id).is_some(), "no tenant {id}");
    match tenants.registry {
        Registry::Config => {
            let path = tenant_fragment_path(&ctx.ch_config, &id);
            ensure!(
                tokio::fs::try_exists(&path).await.unwrap_or(false),
                "tenant {id} is declared outside {}; edit the operator config to remove it",
                path.display()
            );
            write_validated(ctx, &path, None).await?
        }
        Registry::Sql { schema, .. } => {
            let s = crate::pg::quote_ident(&schema);
            let write = RegistryWrite {
                sql: format!("DELETE FROM {s}.tenant WHERE id = $1"),
                params: &[&id],
            };
            mirror_registry(&ctx.ch_config, &root, &ctx.cli_base, &schema, Some(write)).await?;
        }
    }
    ctx.reloader.set_tenant_attach(&id, false);
    Ok(())
}

async fn set_state(ctx: &SharedCtx, body: &Table) -> Result<()> {
    let id = id_of(body)?;
    let state = body
        .get("state")
        .and_then(Value::as_str)
        .context("state = \"active\" or \"detached\" required")?;
    ensure!(
        matches!(state, "active" | "detached"),
        "state must be active or detached"
    );
    let root = merged(ctx).await?;
    let tenants = tenants_of(&root)?;
    let decl = tenants
        .get(&id)
        .with_context(|| format!("no tenant {id}"))?;
    let mut next = decl.clone();
    next.desired = if state == "active" {
        crate::tenant::Desired::Active
    } else {
        crate::tenant::Desired::Detached
    };
    match tenants.registry {
        Registry::Config => {
            let path = tenant_fragment_path(&ctx.ch_config, &id);
            write_validated(ctx, &path, Some(next.to_fragment())).await?
        }
        Registry::Sql { schema, .. } => {
            let s = crate::pg::quote_ident(&schema);
            let write = RegistryWrite {
                sql: format!("UPDATE {s}.tenant SET state = $2, updated_at = now() WHERE id = $1"),
                params: &[&id, &state],
            };
            mirror_registry(&ctx.ch_config, &root, &ctx.cli_base, &schema, Some(write)).await?;
        }
    }
    ctx.reloader
        .set_tenant_attach(&id, next.desired == crate::tenant::Desired::Active);
    Ok(())
}

/// Write or delete `path`, keeping the change only if the merged config
/// still validates
async fn write_validated(ctx: &SharedCtx, path: &Path, fragment: Option<Table>) -> Result<()> {
    let prev = tokio::fs::read(path).await.ok();
    match &fragment {
        Some(f) => {
            if let Some(dir) = path.parent() {
                tokio::fs::create_dir_all(dir).await?;
            }
            tokio::fs::write(path, toml::to_string(f)?).await?;
        }
        None => {
            let _ = tokio::fs::remove_file(path).await;
        }
    }
    let check = async { crate::tenant::check::validate(&merged(ctx).await?) }.await;
    if let Err(e) = check {
        match prev {
            Some(bytes) => tokio::fs::write(path, bytes).await?,
            None => {
                let _ = tokio::fs::remove_file(path).await;
            }
        }
        return Err(e).context("rejected: merged config invalid");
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
        let _guard = self.fragment_lock.lock().await;
        let root = crate::emitter_config::load_effective(config, cli_base.clone()).await?;
        mirror_registry(config, &root, cli_base, schema, None).await
    }
}

struct RegistryWrite<'a> {
    sql: String,
    params: &'a [&'a (dyn ToSql + Sync)],
}

async fn mirror_registry(
    config: &Path,
    root: &Table,
    cli_base: &Table,
    schema: &str,
    write: Option<RegistryWrite<'_>>,
) -> Result<bool> {
    let source = crate::control::pg_source(root)?;
    let sql = async {
        let (mut client, connection) = crate::source_feed::sql_connection(&source.to_pg_config())
            .await
            .map_err(|_| anyhow!("connect to tenant registry failed"))?;
        let transaction = async move {
            let tx = client.transaction().await?;
            tx.batch_execute(&format!(
                "SET LOCAL statement_timeout = '2s'; \
                 SET LOCAL idle_in_transaction_session_timeout = '2s';\n{}",
                registry_ddl(schema)
            ))
            .await?;
            if let Some(write) = write {
                tx.execute(&write.sql, write.params).await?;
                tx.batch_execute("SET CONSTRAINTS ALL IMMEDIATE").await?;
            }
            let s = crate::pg::quote_ident(schema);
            let rows = tx
                .query(
                    &format!("SELECT id, dbname, spec, state FROM {s}.tenant ORDER BY id"),
                    &[],
                )
                .await?;
            tx.commit().await?;
            Ok(rows)
        };
        tokio::try_join!(transaction, connection)
            .map(|(rows, ())| rows)
            .map_err(|e| match e.code() {
                Some(&SqlState::QUERY_CANCELED) => anyhow!("tenant registry SQL timed out"),
                Some(code) => anyhow!("tenant registry SQL failed (SQLSTATE {})", code.code()),
                None => anyhow!("tenant registry connection failed"),
            })
    };
    let rows = tokio::time::timeout(Duration::from_secs(5), sql)
        .await
        .context("tenant registry SQL timed out")??;
    let rows: Vec<(String, String, String, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    write_registry_mirror(config, cli_base, schema, &rows).await
}

async fn write_registry_mirror(
    config: &Path,
    cli_base: &Table,
    schema: &str,
    rows: &[(String, String, String, String)],
) -> Result<bool> {
    let decls = decls_from_rows(rows)?;
    let mut mirror = Table::new();
    for decl in &decls {
        crate::emitter_config::merge_tables(&mut mirror, decl.to_fragment());
    }
    let path = registry_mirror_path(config);
    let mut preview = cli_base.clone();
    let on_disk = crate::emitter_config::load_merged_with(config, Some((&path, &mirror))).await?;
    crate::emitter_config::merge_tables(&mut preview, on_disk);
    crate::tenant::check::validate(&preview)?;
    let text = format!(
        "# Mirror of {schema}.tenant, rewritten by walshadow; edit the table, not this file\n{}",
        toml::to_string(&mirror)?
    );
    if tokio::fs::read_to_string(&path).await.ok().as_deref() == Some(text.as_str()) {
        return Ok(false);
    }
    if let Some(dir) = path.parent() {
        tokio::fs::create_dir_all(dir).await?;
    }
    let tmp = path.with_extension("tmp");
    tokio::fs::write(&tmp, text).await?;
    tokio::fs::rename(&tmp, &path).await?;
    Ok(true)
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
    use std::sync::Arc;

    use tokio::sync::Mutex;

    use super::*;
    use crate::control::{DEFAULT_FRAGMENT, Reloader, fragment_path};
    use crate::metrics::{MetricsRegistry, TenantMetrics};
    use crate::tenant::DetachReason;

    async fn ctx_with_config(dir: &Path, config: &str) -> SharedCtx {
        let ch_config = dir.join("ch-config.toml");
        tokio::fs::write(&ch_config, config).await.unwrap();
        ctx_for(&ch_config)
    }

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
            fragment: fragment_path(config_path, DEFAULT_FRAGMENT).unwrap(),
            cli_base: Table::new(),
            metrics: MetricsRegistry::new(),
            reloader: Arc::new(Reloader::default()),
        }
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

    #[tokio::test]
    async fn registry_mirror_rejects_foreign_host_and_keeps_last_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("walshadow.toml");
        let base = "[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\nregistry = 'sql'\n";
        tokio::fs::write(&cfg_path, base).await.unwrap();
        let cli_base = Table::new();

        let bad_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec("https://evil.example.com", "/run/secrets/snowflake", ""),
            "active".into(),
        )];
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &bad_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert!(!registry_mirror_path(&cfg_path).exists());

        let good_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acme-test.snowflakecomputing.com",
                "/run/secrets/snowflake",
                "",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &good_rows)
                .await
                .unwrap()
        );
        assert!(
            !write_registry_mirror(&cfg_path, &cli_base, "walshadow", &good_rows)
                .await
                .unwrap()
        );
        let saved = tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
            .await
            .unwrap();

        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &bad_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert_eq!(
            tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
                .await
                .unwrap(),
            saved
        );

        let policy_smuggle = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                "/run/secrets/snowflake",
                "[snowflake_policy]\nallowed_host_suffixes = ['snowflake-proxy.example.internal']\n",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &policy_smuggle)
                .await
                .is_err()
        );
        assert_eq!(
            tokio::fs::read_to_string(registry_mirror_path(&cfg_path))
                .await
                .unwrap(),
            saved
        );
    }

    #[tokio::test]
    async fn registry_mirror_reads_fresh_policy_and_enforces_credential_dir() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&secrets).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let good_tok = secrets.join("acme.tok");
        let bad_tok = outside.join("other.tok");
        let traversal = secrets.join("..").join("outside").join("other.tok");
        std::fs::write(&good_tok, "tok\n").unwrap();
        std::fs::write(&bad_tok, "SECRET_DO_NOT_LEAK\n").unwrap();

        let cfg_path = dir.path().join("walshadow.toml");
        let cli_base: Table =
            toml::from_str("[source]\nhost = 'pg'\ndbname = 'postgres'\n").unwrap();
        let with_suffix = format!(
            "[tenants]\nregistry = 'sql'\n\
             [snowflake_policy]\n\
             allowed_host_suffixes = ['snowflake-proxy.example.internal']\n\
             credential_dir = {:?}\n",
            secrets.to_str().unwrap()
        );
        tokio::fs::write(&cfg_path, &with_suffix).await.unwrap();

        let escaped_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                traversal.to_str().unwrap(),
                "",
            ),
            "active".into(),
        )];
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &escaped_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains(&traversal.display().to_string()), "{err}");
        assert!(!err.contains("SECRET_DO_NOT_LEAK"), "{err}");
        assert!(!registry_mirror_path(&cfg_path).exists());

        let valid_rows = vec![(
            "acme".into(),
            "acme_db".into(),
            sf_spec(
                "https://acct.snowflake-proxy.example.internal",
                good_tok.to_str().unwrap(),
                "",
            ),
            "active".into(),
        )];
        assert!(
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &valid_rows)
                .await
                .unwrap()
        );

        let without_suffix = format!(
            "[tenants]\nregistry = 'sql'\n\
             [snowflake_policy]\n\
             credential_dir = {:?}\n",
            secrets.to_str().unwrap()
        );
        tokio::fs::write(&cfg_path, &without_suffix).await.unwrap();
        let err = format!(
            "{:#}",
            write_registry_mirror(&cfg_path, &cli_base, "walshadow", &valid_rows)
                .await
                .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(
            err.contains("acct.snowflake-proxy.example.internal"),
            "{err}"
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
