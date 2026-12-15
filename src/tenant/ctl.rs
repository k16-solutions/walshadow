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
use crate::tenant::{
    Registry, TenantDecl, TenantsConfig, decls_from_rows, registry_ddl, validate_id,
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
            let client = crate::control::pg_connect(&root, None).await?;
            let s = crate::pg::quote_ident(&schema);
            client
                .execute(&format!("DELETE FROM {s}.tenant WHERE id = $1"), &[&id])
                .await?;
            mirror_registry(&ctx.ch_config, &root, &schema).await?;
        }
    }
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
        mirror_registry(config, &root, schema).await
    }
}

async fn mirror_registry(config: &Path, root: &Table, schema: &str) -> Result<bool> {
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
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    fn ctx_for(config_path: &Path) -> SharedCtx {
        SharedCtx {
            ch_config: config_path.to_path_buf(),
            fragment: crate::control::fragment_path(config_path, crate::control::DEFAULT_FRAGMENT)
                .unwrap(),
            cli_base: Table::new(),
            metrics: crate::metrics::MetricsRegistry::new(),
            reloader: Arc::new(Reloader::default()),
        }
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
}
