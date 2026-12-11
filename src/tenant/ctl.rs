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

use crate::control::{SharedCtx, ok, ok_toml};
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

    pub async fn tenant_put(&self, body: &Table) -> Result<String> {
        put(self, body).await
    }

    pub async fn tenant_remove(&self, body: &Table) -> Result<String> {
        remove(self, body).await
    }

    pub async fn tenant_state(&self, body: &Table) -> Result<String> {
        set_state(self, body).await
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
                        row.insert("detach_detail".into(), detail.clone().into());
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

async fn put(ctx: &SharedCtx, body: &Table) -> Result<String> {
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
            let client = crate::control::pg_connect(&root, None).await?;
            client.batch_execute(&registry_ddl(&schema)).await?;
            let s = crate::pg::quote_ident(&schema);
            client
                .execute(
                    &format!(
                        "INSERT INTO {s}.tenant (id, dbname, spec, state, updated_at) \
                         VALUES ($1, $2, $3, $4, now()) \
                         ON CONFLICT (id) DO UPDATE SET dbname = EXCLUDED.dbname, \
                         spec = EXCLUDED.spec, state = EXCLUDED.state, updated_at = now()"
                    ),
                    &[&id, &decl.dbname, &toml::to_string(&spec)?, &state],
                )
                .await
                .context("upsert registry row")?;
            mirror_registry(&ctx.ch_config, &root, &schema).await?;
        }
    }
    if is_new || decl.desired == crate::tenant::Desired::Detached {
        ctx.reloader
            .set_tenant_attach(&id, decl.desired == crate::tenant::Desired::Active);
    }
    ctx.reloader.reload().await?;
    Ok(ok())
}

async fn remove(ctx: &SharedCtx, body: &Table) -> Result<String> {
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
            let client = crate::control::pg_connect(&root, None).await?;
            let s = crate::pg::quote_ident(&schema);
            client
                .execute(&format!("DELETE FROM {s}.tenant WHERE id = $1"), &[&id])
                .await?;
            mirror_registry(&ctx.ch_config, &root, &schema).await?;
        }
    }
    ctx.reloader.set_tenant_attach(&id, false);
    ctx.reloader.reload().await?;
    Ok(ok())
}

async fn set_state(ctx: &SharedCtx, body: &Table) -> Result<String> {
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
            let client = crate::control::pg_connect(&root, None).await?;
            let s = crate::pg::quote_ident(&schema);
            client
                .execute(
                    &format!("UPDATE {s}.tenant SET state = $2, updated_at = now() WHERE id = $1"),
                    &[&id, &state],
                )
                .await?;
            mirror_registry(&ctx.ch_config, &root, &schema).await?;
        }
    }
    ctx.reloader
        .set_tenant_attach(&id, next.desired == crate::tenant::Desired::Active);
    ctx.reloader.reload().await?;
    Ok(ok())
}

/// Write or delete `path`, keeping the change only if the merged config
/// still validates
async fn write_validated(ctx: &SharedCtx, path: &Path, fragment: Option<Table>) -> Result<()> {
    let _guard = ctx.frag_lock.lock().await;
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

/// Rewrite the registry mirror from the rows; returns whether it changed.
/// The daemon polls this, so rows edited straight in SQL also take effect
pub async fn mirror_registry(config: &Path, root: &Table, schema: &str) -> Result<bool> {
    let client = crate::control::pg_connect(root, None).await?;
    client.batch_execute(&registry_ddl(schema)).await?;
    let s = crate::pg::quote_ident(schema);
    let rows = client
        .query(
            &format!("SELECT id, dbname, spec, state FROM {s}.tenant ORDER BY id"),
            &[],
        )
        .await
        .context("read tenant registry")?;
    let rows: Vec<(String, String, String, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    let decls = decls_from_rows(&rows)?;
    let mut mirror = Table::new();
    for decl in &decls {
        crate::emitter_config::merge_tables(&mut mirror, decl.to_fragment());
    }
    let text = format!(
        "# Mirror of {schema}.tenant, rewritten by walshadow; edit the table, not this file\n{}",
        toml::to_string(&mirror)?
    );
    let path = registry_mirror_path(config);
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
        SharedCtx {
            fragment: fragment_path(&ch_config, DEFAULT_FRAGMENT).unwrap(),
            ch_config,
            cli_base: Table::new(),
            metrics: MetricsRegistry::new(),
            reloader: Arc::new(Reloader::default()),
            frag_lock: Arc::new(Mutex::new(())),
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
}
