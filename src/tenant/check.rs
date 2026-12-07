//! Config checks for declared tenants, run at boot, on reload and before a
//! control verb lands a change

use anyhow::{Context, Result, anyhow};
use toml::Table;

use crate::snowflake::{Keyed, serde_key};
use crate::tenant::{Registry, TenantDecl, TenantsConfig};

/// Every tenant parses and every tenant's effective config parses: what
/// the daemon checks at boot, so an accepted change stays restart-safe
pub fn validate(root: &Table) -> Result<()> {
    if let Some(err) = validate_all(root).1.into_iter().next() {
        return Err(err);
    }
    Ok(())
}

pub fn object_store_backup(
    cfg: Option<&crate::emitter_config::EmitterConfig>,
) -> Result<&walrus::config::Settings> {
    cfg.and_then(|c| c.backup.as_ref()).ok_or_else(|| {
        anyhow::Error::new(Keyed::new(
            "bootstrap.mode",
            "bootstrap: --bootstrap-mode object_store requires a [backup] section in --ch-config",
        ))
    })
}

fn check_bootstrap_prerequisites(cfg: &crate::emitter_config::EmitterConfig) -> Result<()> {
    if cfg.bootstrap.mode == Some(crate::emitter_config::BootstrapMode::ObjectStore) {
        object_store_backup(Some(cfg))?;
    }
    Ok(())
}

pub(crate) fn extract_error_key(err: &anyhow::Error) -> Option<String> {
    if let Some(keyed) = err.chain().find_map(|e| e.downcast_ref::<Keyed>()) {
        return Some(keyed.key.clone());
    }
    emitter_error_key(&format!("{err:#}"))
}

fn emitter_error_key(msg: &str) -> Option<String> {
    let rest = msg.strip_prefix("config: ").unwrap_or(msg);
    if let Some(key) = serde_key(rest) {
        return Some(key);
    }
    if let Some(after) = rest.strip_prefix('`') {
        return after.split_once('`').map(|(k, _)| k.to_owned());
    }
    if let Some(after) = rest.strip_prefix('[') {
        return after.split_once(']').map(|(k, _)| k.to_owned());
    }
    if let Some((prefix, _)) = rest.split_once(':')
        && !prefix.is_empty()
        && !prefix.contains(' ')
    {
        return Some(prefix.to_owned());
    }
    None
}

fn prefix_tenant_error(id: &str, err: anyhow::Error) -> anyhow::Error {
    let key = extract_error_key(&err).map_or_else(
        || format!("tenant.{id}"),
        |sub| format!("tenant.{id}.{sub}"),
    );
    anyhow::Error::new(Keyed::wrap(key, format!("tenant {id}"), err))
}

pub(crate) fn validate_all(root: &Table) -> (Option<Registry>, Vec<anyhow::Error>) {
    let mut errors = Vec::new();
    let clean_owned;
    let clean = if let Err(e) = crate::tenant::reject_database_sections(root) {
        errors.push(e);
        let mut t = root.clone();
        t.remove("database");
        clean_owned = t;
        &clean_owned
    } else {
        root
    };

    let (tenants, mut tenant_errors) = TenantsConfig::parse_all(clean);
    errors.append(&mut tenant_errors);
    let Some(tenants) = tenants else {
        check_destination_all(clean, false, &mut errors);
        return (None, errors);
    };

    let mut cluster = clean.clone();
    cluster.remove("tenant");
    cluster.remove("tenants");
    for section in crate::tenant::TENANT_SECTIONS {
        cluster.remove(*section);
    }
    let cluster_ok = match crate::emitter_config::EmitterConfig::from_table(&cluster) {
        Ok(cfg) => {
            if let Err(e) = check_bootstrap_prerequisites(&cfg) {
                errors.push(e);
            }
            true
        }
        Err(e) => {
            errors.push(anyhow!("{e}"));
            false
        }
    };

    let empty = Table::new();
    let base = if cluster_ok { &cluster } else { &empty };
    for decl in &tenants.decls {
        let mut per_tenant = Vec::new();
        check_destination_all(&decl.effective_table(base), true, &mut per_tenant);
        for err in per_tenant {
            errors.push(prefix_tenant_error(&decl.id, err));
        }
    }
    check_distinct_destinations(base, &tenants.decls, &mut errors);
    (Some(tenants.registry), errors)
}

/// The destination section and table rules parse, and a Snowflake
/// destination uses no ClickHouse-only routing
fn check_destination_all(root: &Table, tenant: bool, errors: &mut Vec<anyhow::Error>) {
    let dest = match crate::snowflake::config::DestinationConfig::from_table(root)
        .context("destination")
    {
        Ok(dest) => Some(dest),
        Err(e) => {
            errors.push(e);
            None
        }
    };
    let cfg = match crate::emitter_config::EmitterConfig::from_table(root) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            errors.push(anyhow!("{e}"));
            None
        }
    };
    if let Some(cfg) = cfg.as_ref() {
        if !tenant && let Err(e) = check_bootstrap_prerequisites(cfg) {
            errors.push(e);
        }
        if dest.as_ref().is_some_and(|d| d.snowflake.is_some()) {
            if let Err(e) = crate::snowflake::config::check_snowflake_routing(cfg) {
                errors.push(e);
            }
        } else if tenant && cfg.toast.uses_local() {
            // The session owns a local store's floor, cover and release
            errors.push(anyhow::Error::new(Keyed::new(
                "toast.mode",
                "the [toast] local store is single-database only",
            )));
        }
    }
}

/// Tenants own disjoint destinations: two tenants writing one Snowflake
/// database (whatever their internal schemas), one ClickHouse database or
/// one state directory would collide on tables, channels, receipts and
/// state locks
fn check_distinct_destinations(
    root: &Table,
    decls: &[TenantDecl],
    errors: &mut Vec<anyhow::Error>,
) {
    let mut seen_snowflake = std::collections::BTreeMap::new();
    let mut seen_state = std::collections::BTreeMap::new();
    let mut seen_ch = std::collections::BTreeMap::new();
    for decl in decls {
        let eff = decl.effective_table(root);
        let Ok(dest) = crate::snowflake::config::DestinationConfig::from_table(&eff) else {
            continue;
        };
        if let Some(sf) = dest.snowflake {
            let key = (
                sf.account_url.to_ascii_lowercase(),
                sf.database.to_ascii_uppercase(),
            );
            if let Some(other) = seen_snowflake.insert(key, decl.id.clone()) {
                errors.push(anyhow::Error::new(Keyed::new(
                    format!("tenant.{}.snowflake.database", decl.id),
                    format!(
                        "tenants {other} and {} share Snowflake database {}; give each tenant \
                         its own database",
                        decl.id, sf.database,
                    ),
                )));
            }
            if let Some(other) = seen_state.insert(sf.state.directory.clone(), decl.id.clone()) {
                errors.push(anyhow::Error::new(Keyed::new(
                    format!("tenant.{}.snowflake.state.directory", decl.id),
                    format!(
                        "tenants {other} and {} share Snowflake state directory {}",
                        decl.id,
                        sf.state.directory.display()
                    ),
                )));
            }
        } else if eff.contains_key("ch")
            && let Ok(cfg) = crate::emitter_config::EmitterConfig::from_table(&eff)
        {
            for (endpoint, database) in crate::tenant::clickhouse_scopes(&cfg) {
                let key = (endpoint.clone(), database.clone());
                if let Some(other) = seen_ch.insert(key, decl.id.clone()) {
                    errors.push(anyhow::Error::new(Keyed::new(
                        format!("tenant.{}.ch", decl.id),
                        format!(
                            "tenants {other} and {} both reach ClickHouse database {database} on \
                             {endpoint}; give each tenant its own databases, including \
                             `[ch] database`, namespace and table overrides, instances and tees",
                            decl.id,
                        ),
                    )));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(text: &str) -> Table {
        toml::from_str(text).unwrap()
    }

    fn snowflake_tenant(id: &str, database: &str, internal_schema: &str, extra: &str) -> String {
        format!(
            r#"
[tenant.{id}]
dbname = "{id}_db"
[tenant.{id}.destination]
kind = "snowflake"
[tenant.{id}.snowflake]
account_url = "https://acme-test.snowflakecomputing.com"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "{database}"
internal_schema = "{internal_schema}"
[tenant.{id}.snowflake.auth]
method = "oauth"
token_file = "/run/secrets/snowflake"
[tenant.{id}.snowflake.state]
directory = "/var/lib/walshadow/snowflake/{id}"
max_bytes = 10737418240
[tenant.{id}.snowflake.stage]
bucket = "replication"
prefix = "{id}/"
region = "us-east-1"
name = "{database}.INTERNAL.LOAD_STAGE"
{extra}
"#
        )
    }

    const CLUSTER: &str = "[source]\nhost = 'pg'\ndbname = 'postgres'\n[tenants]\n";

    #[test]
    fn database_sections_are_refused_in_either_layout() {
        let single = "[source]\ndbname = 'app'\n[ch]\nhost = 'h'\n\
                      [database.billing.table.public.ledger]\nreplicate = true\n";
        let err = validate(&root(single)).unwrap_err().to_string();
        assert!(err.contains("[tenant.<id>]"), "{err}");
        assert!(validate(&root(&format!("{CLUSTER}[database.b.table.public.t]\n"))).is_err());
    }

    #[test]
    fn snowflake_tenants_own_whole_databases() {
        let distinct = format!(
            "{CLUSTER}{}{}",
            snowflake_tenant("a", "A_DB", "WALSHADOW_INTERNAL", ""),
            snowflake_tenant("b", "B_DB", "WALSHADOW_INTERNAL", "")
        );
        validate(&root(&distinct)).unwrap();
        // A separate internal schema leaves public views colliding
        let shared = format!(
            "{CLUSTER}{}{}",
            snowflake_tenant("a", "SHARED", "A_INTERNAL", ""),
            snowflake_tenant("b", "SHARED", "B_INTERNAL", "")
        );
        let err = validate(&root(&shared)).unwrap_err().to_string();
        assert!(err.contains("share Snowflake database SHARED"), "{err}");
    }

    #[test]
    fn snowflake_tenants_refuse_clickhouse_only_routing() {
        for extra in [
            "[tenant.a.table.public.orders]\nreplicate = true\n\
             tee = [{ table = 'orders_audit' }]\n",
            "[tenant.a.table.public.events_2026]\nroute = 'self'\n",
        ] {
            let cfg = format!(
                "{CLUSTER}{}",
                snowflake_tenant("a", "A_DB", "WALSHADOW_INTERNAL", extra)
            );
            assert!(validate(&root(&cfg)).is_err(), "{extra}");
        }
    }

    #[test]
    fn the_local_toast_store_is_single_database_only() {
        let single = "[source]\ndbname = 'app'\n[ch]\nhost = 'h'\n[toast]\nmode = 'local'\n";
        validate(&root(single)).unwrap();
        for toast in ["mode = 'local'", "mode = 'clickhouse'\nnew_mode = 'local'"] {
            let cfg = format!(
                "{CLUSTER}[tenant.a]\ndbname = 'a_db'\n[tenant.a.ch]\nhost = 'ch'\n\
                 [tenant.a.toast]\n{toast}\n"
            );
            let err = format!("{:#}", validate(&root(&cfg)).unwrap_err());
            assert!(err.contains("single-database only"), "{err}");
        }
        let snowflake = format!(
            "{CLUSTER}{}",
            snowflake_tenant(
                "a",
                "A_DB",
                "WALSHADOW_INTERNAL",
                "[tenant.a.toast]\nmode = 'local'\n"
            )
        );
        let err = format!("{:#}", validate(&root(&snowflake)).unwrap_err());
        assert!(err.contains("Snowflake keeps TOAST history"), "{err}");
    }

    #[test]
    fn clickhouse_tenants_reaching_one_database_are_refused() {
        let ch = |id: &str, body: &str| {
            format!("[tenant.{id}]\ndbname = '{id}_db'\n[tenant.{id}.ch]\nhost = 'ch'\n{body}")
        };
        validate(&root(&format!(
            "{CLUSTER}{}{}",
            ch("a", "database = 'a'\n"),
            ch("b", "database = 'b'\n")
        )))
        .unwrap();
        // Different hosts may reuse a database name
        validate(&root(&format!(
            "{CLUSTER}{}[tenant.b]\ndbname = 'b_db'\n[tenant.b.ch]\nhost = 'other'\ndatabase = 'a'\n",
            ch("a", "database = 'a'\n"),
        )))
        .unwrap();
        let layered_route = format!(
            "{CLUSTER}{}[tenant.b]\ndbname = 'b_db'\n[tenant.b.ch]\nhost = 'other'\ndatabase = 'b'\n\
             [tenant.b.ch.instances.mirror]\nhost = 'ch'\ndatabase = 'mirror'\n\
             [tenant.b.table.public.\"*\"]\nmatch = 'glob'\ntarget_database = 'a'\n\
             [tenant.b.table.public.orders]\nreplicate = true\ntarget_instance = 'mirror'\n\
             tee = [{{ table = 'audit' }}]\n",
            ch("a", "database = 'a'\n"),
        );
        let err = validate(&root(&layered_route)).unwrap_err().to_string();
        assert!(err.contains("both reach ClickHouse database a"), "{err}");
        for converging in [
            // Both left at the default database
            String::new(),
            "database = 'b'\n[tenant.b.namespace.public]\ntarget_database = 'a'\n".into(),
            "database = 'b'\n[tenant.b.table.public.orders]\nreplicate = true\n\
             target_database = 'a'\n"
                .into(),
            "database = 'b'\n[tenant.b.table.public.orders]\nreplicate = true\n\
             tee = [{ database = 'a', table = 'orders_audit' }]\n"
                .into(),
            "database = 'b'\n[tenant.b.ch.instances.mirror]\nhost = 'ch'\ndatabase = 'a'\n".into(),
        ] {
            let a = if converging.is_empty() {
                ch("a", "")
            } else {
                ch("a", "database = 'a'\n")
            };
            let cfg = format!("{CLUSTER}{a}{}", ch("b", &converging));
            let err = validate(&root(&cfg)).unwrap_err().to_string();
            assert!(
                err.contains("both reach ClickHouse database"),
                "{converging}: {err}"
            );
        }
    }
}
