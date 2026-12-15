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

use anyhow::{Context, Result, anyhow, bail, ensure};
use toml::{Table, Value};

use crate::control::{SharedCtx, ok, ok_toml};
use crate::ops::audit::Actor;
use crate::ops::tenant_service::{Mutation, ServiceError, TenantService};
use crate::tenant::{TenantDecl, TenantsConfig, validate_id};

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

    pub async fn tenant_put(&self, body: &Table, actor: &Actor) -> Result<String> {
        put(self, body, actor).await
    }

    pub async fn tenant_remove(&self, body: &Table, actor: &Actor) -> Result<String> {
        remove(self, body, actor).await
    }

    pub async fn tenant_state(&self, body: &Table, actor: &Actor) -> Result<String> {
        set_state(self, body, actor).await
    }
}

fn tenants_of(root: &Table) -> Result<TenantsConfig> {
    TenantsConfig::from_table(root)?
        .context("no tenants configured: add a [tenants] section to the config to manage tenants")
}

pub async fn list(ctx: &SharedCtx) -> Result<String> {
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

/// Socket mutations go through [`TenantService`], with `ctl`'s
/// compatibility: identity re-binds and attaches need no acknowledgement
fn socket_mutation(body: &Table, actor: &Actor, action: &str) -> Mutation {
    let mut m = Mutation::new(uuid::Uuid::new_v4().simple().to_string());
    m.actor = actor.clone();
    m.action = action.into();
    m.legacy_ack = true;
    m.acknowledge_resync = body
        .get("acknowledge_resync")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    m
}

fn socket_err(e: ServiceError) -> anyhow::Error {
    anyhow!("{} ({})", e.message, e.code)
}

async fn parsed<T>(ctx: &SharedCtx, actor: &Actor, action: &str, result: Result<T>) -> Result<T> {
    if let Err(e) = &result
        && let Some(log) = ctx.reloader.audit()
    {
        let draft = crate::ops::audit::Draft {
            request_id: uuid::Uuid::new_v4().simple().to_string(),
            phase: "result".into(),
            actor: actor.clone(),
            action: action.into(),
            outcome: "rejected".into(),
            error: Some(format!("{e:#}")),
            ..Default::default()
        };
        if let Err(e) = log.append(draft).await {
            tracing::error!(target: "walshadow::audit", error = %e, "could not audit a rejected socket mutation");
        }
    }
    result
}

pub async fn put(ctx: &SharedCtx, body: &Table, actor: &Actor) -> Result<String> {
    let (id, decl) = parsed(
        ctx,
        actor,
        "tenant.put",
        (|| {
            let (id, tenant_body) = single_tenant(body)?;
            let decl = TenantDecl::parse(&id, &tenant_body)?;
            Ok((id, decl))
        })(),
    )
    .await?;
    TenantService::new(ctx.clone(), None)
        .mutate(&id, &socket_mutation(body, actor, "tenant.put"), |_| {
            Ok(Some(decl))
        })
        .await
        .map_err(socket_err)?;
    Ok(ok())
}

pub async fn remove(ctx: &SharedCtx, body: &Table, actor: &Actor) -> Result<String> {
    let id = parsed(ctx, actor, "tenant.remove", id_of(body)).await?;
    TenantService::new(ctx.clone(), None)
        .mutate(
            &id,
            &socket_mutation(body, actor, "tenant.remove"),
            |current| match current {
                Some(_) => Ok(None),
                None => Err(ServiceError::new(404, "not_found", "no such tenant")),
            },
        )
        .await
        .map_err(socket_err)?;
    Ok(ok())
}

pub async fn set_state(ctx: &SharedCtx, body: &Table, actor: &Actor) -> Result<String> {
    let (id, desired) = parsed(
        ctx,
        actor,
        "tenant.state",
        (|| {
            let id = id_of(body)?;
            let state = body
                .get("state")
                .and_then(Value::as_str)
                .context("state = \"active\" or \"detached\" required")?;
            let desired = match state {
                "active" => crate::tenant::Desired::Active,
                "detached" => crate::tenant::Desired::Detached,
                _ => bail!("state must be active or detached"),
            };
            Ok((id, desired))
        })(),
    )
    .await?;
    let action = match desired {
        crate::tenant::Desired::Active => "tenant.attach",
        crate::tenant::Desired::Detached => "tenant.detach",
    };
    TenantService::new(ctx.clone(), None)
        .mutate(&id, &socket_mutation(body, actor, action), |current| {
            let mut next = current
                .cloned()
                .ok_or_else(|| ServiceError::new(404, "not_found", "no such tenant"))?;
            next.desired = desired;
            Ok(Some(next))
        })
        .await
        .map_err(socket_err)?;
    Ok(ok())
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
    use std::path::Path;
    use std::sync::Arc;

    use super::*;
    use crate::tenant::registry::tenant_fragment_path;
    use crate::tenant::registry::tests::sf_spec;

    fn ctx_for(config_path: &Path) -> SharedCtx {
        SharedCtx {
            ch_config: config_path.to_path_buf(),
            fragment: crate::control::fragment_path(config_path, crate::control::DEFAULT_FRAGMENT)
                .unwrap(),
            cli_base: Table::new(),
            metrics: crate::metrics::MetricsRegistry::new(),
            reloader: Arc::new(crate::control::Reloader::new(
                Some(config_path.to_path_buf()),
                Table::new(),
            )),
            mutation_lock: crate::control::mutation_lock(),
            spill_dir: None,
        }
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
            ctx.tenant_put(
                &put_body("https://evil.example.com", good_tok.to_str().unwrap(), ""),
                &Actor::default()
            )
            .await
            .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("evil.example.com"), "{err}");
        assert!(!tenant_fragment_path(&cfg_path, "acme").exists());

        let err = format!(
            "{:#}",
            ctx.tenant_put(
                &put_body(
                    "https://acme-test.snowflakecomputing.com",
                    bad_tok.to_str().unwrap(),
                    ""
                ),
                &Actor::default()
            )
            .await
            .unwrap_err()
        );
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains(&bad_tok.display().to_string()), "{err}");
        assert!(!err.contains("NEVER_PRINT_THIS"), "{err}");
        assert!(!tenant_fragment_path(&cfg_path, "acme").exists());

        assert!(
            ctx.tenant_put(
                &put_body(
                    "https://acme-test.snowflakecomputing.com",
                    good_tok.to_str().unwrap(),
                    "[snowflake_policy]\nallowed_host_suffixes = ['evil.example.com']\n"
                ),
                &Actor::default()
            )
            .await
            .is_err()
        );

        ctx.tenant_put(
            &put_body(
                "https://acme-test.snowflakecomputing.com",
                good_tok.to_str().unwrap(),
                "",
            ),
            &Actor::default(),
        )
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
                .tenant_put(
                    &put_body("https://evil.example.com", good_tok.to_str().unwrap(), ""),
                    &Actor::default()
                )
                .await
                .unwrap_err()
        );
        assert!(
            !crate::tenant::registry::registry_mirror_path(&sql_cfg).exists(),
            "{err}"
        );
    }
}
