//! Config checks for declared tenants, run at boot, on reload and before a
//! control verb lands a change

use anyhow::{Context, Result, anyhow};
use toml::Table;

use crate::snowflake::{Keyed, serde_key};
use crate::tenant::{TenantDecl, TenantsConfig};

/// Every tenant parses and every tenant's effective config parses: what
/// the daemon checks at boot, so an accepted change stays restart-safe
pub fn validate(root: &Table) -> Result<()> {
    checked_tenants(root).map(drop)
}

pub fn checked_tenants(root: &Table) -> Result<Option<TenantsConfig>> {
    let (tenants, errors) = validate_all(root, 0);
    if let Some(err) = errors.into_iter().next() {
        return Err(err);
    }
    Ok(tenants)
}

pub(crate) fn extract_error_key(err: &anyhow::Error) -> Option<String> {
    if let Some(keyed) = err.chain().find_map(|e| e.downcast_ref::<Keyed>()) {
        return Some(keyed.key.clone());
    }
    emitter_error_key(&format!("{err:#}"))
}

fn emitter_error_key(msg: &str) -> Option<String> {
    let rest = msg.strip_prefix("config: ")?;
    serde_key(rest).or_else(|| {
        rest.strip_prefix('`')
            .and_then(|after| after.split_once('`'))
            .map(|(k, _)| k.to_owned())
    })
}

fn prefix_tenant_error(id: &str, err: anyhow::Error) -> anyhow::Error {
    let key = extract_error_key(&err).map_or_else(
        || format!("tenant.{id}"),
        |sub| format!("tenant.{id}.{sub}"),
    );
    anyhow::Error::new(Keyed::wrap(key, format!("tenant {id}"), err))
}

pub(crate) fn validate_all(
    root: &Table,
    xact_buffer_max: usize,
) -> (Option<TenantsConfig>, Vec<anyhow::Error>) {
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
    // Every destination check parses the policy again; report it once
    let policy_ok = match crate::snowflake::config::SnowflakePolicy::from_table(clean) {
        Ok(_) => true,
        Err(e) => {
            errors.push(e);
            false
        }
    };

    let (tenants, mut tenant_errors) = TenantsConfig::parse_all(clean);
    errors.append(&mut tenant_errors);
    let Some(tenants) = tenants else {
        if policy_ok {
            check_destination_all(clean, false, &mut errors);
        }
        return (None, errors);
    };

    if tenants.max_resident_bytes.is_some()
        && let Err(error) =
            crate::tenant::limits::LoadLimits::new(Some(&tenants), None, xact_buffer_max)
    {
        errors.push(anyhow::Error::new(Keyed::new(
            "tenants.max_resident_bytes",
            error.to_string(),
        )));
    }

    let mut cluster = clean.clone();
    cluster.remove("tenant");
    cluster.remove("tenants");
    for section in crate::tenant::TENANT_SECTIONS {
        cluster.remove(*section);
    }
    if let Err(e) = crate::emitter_config::EmitterConfig::from_table(&cluster) {
        // Tenants inherit the cluster sections, so checking them against a
        // partial base reports errors that are not there and misses real ones
        errors.push(anyhow!("{e}"));
        return (Some(tenants), errors);
    }
    if !policy_ok {
        return (Some(tenants), errors);
    }

    for decl in &tenants.decls {
        let mut per_tenant = Vec::new();
        check_destination_all(&decl.effective_table(&cluster), true, &mut per_tenant);
        for err in per_tenant {
            errors.push(prefix_tenant_error(&decl.id, err));
        }
    }
    check_distinct_destinations(&cluster, &tenants.decls, &mut errors);
    (Some(tenants), errors)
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
        if dest.as_ref().is_some_and(|d| d.snowflake.is_some()) {
            if let Err(e) = crate::snowflake::config::check_snowflake_routing(cfg) {
                errors.push(e);
            }
        } else if tenant && cfg.toast.uses_local() {
            let key = if cfg.toast.mode == crate::emitter_config::ToastMode::Local {
                "toast.mode"
            } else {
                "toast.new_mode"
            };
            // The session owns a local store's floor, cover and release
            errors.push(anyhow::Error::new(Keyed::new(
                key,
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
                        format!(
                            "tenant.{}.{}",
                            decl.id,
                            ch_database_key(&cfg, &endpoint, &database)
                        ),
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

/// The section that names `database`, so a collision points at the file
/// declaring it rather than at `[ch]`
fn ch_database_key(
    cfg: &crate::emitter_config::EmitterConfig,
    endpoint: &str,
    database: &str,
) -> String {
    let matches_endpoint = |conn| crate::tenant::ch_scope(conn, database).0 == endpoint;
    if cfg.conn.database == database && matches_endpoint(&cfg.conn) {
        return "ch.database".into();
    }
    if let Some(name) = cfg.instances.iter().find_map(|(name, inst)| {
        (inst.database == database && matches_endpoint(inst)).then_some(name)
    }) {
        return format!("ch.instances.{name}.database");
    }
    if let Some(ns) = cfg
        .namespaces
        .iter()
        .filter(|(_, ns)| ns.target_database.as_deref() == Some(database))
        .map(|(name, _)| name)
        .min()
    {
        return format!("namespace.{ns}.target_database");
    }
    cfg.table_entries
        .iter()
        .find_map(|(rel, _, rule)| {
            let table = format!("table.{}.{}", rel.namespace, rel.name);
            if rule.target_database.as_deref() == Some(database) {
                Some(format!("{table}.target_database"))
            } else {
                rule.tee
                    .iter()
                    .flatten()
                    .any(|tee| {
                        let conn = tee
                            .instance
                            .as_ref()
                            .or(rule.target_instance.as_ref())
                            .and_then(|name| cfg.instances.get(name))
                            .unwrap_or(&cfg.conn);
                        tee.database.as_deref() == Some(database) && matches_endpoint(conn)
                    })
                    .then(|| format!("{table}.tee"))
            }
        })
        .unwrap_or("ch".to_owned())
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

    #[test]
    fn snowflake_policy_applies_to_tenants_and_cannot_be_overridden_by_them() {
        validate(&root(&format!(
            "{CLUSTER}[snowflake_policy]\nallowed_host_suffixes = [\"snowflake-proxy.example.internal\"]\n"
        )))
        .unwrap();
        assert!(
            validate(&root(&format!(
                "{CLUSTER}[snowflake_policy]\nallowed_host_suffixes = [\"com\"]\n"
            )))
            .is_err()
        );

        let foreign = format!(
            "{CLUSTER}{}",
            snowflake_tenant("acme", "ACME_DB", "WALSHADOW_INTERNAL", "").replace(
                "https://acme-test.snowflakecomputing.com",
                "https://x.snowflakecomputing.com.example.net"
            )
        );
        let err = format!("{:#}", validate(&root(&foreign)).unwrap_err());
        assert!(err.contains("tenant acme"), "{err}");
        assert!(
            err.contains("x.snowflakecomputing.com.example.net"),
            "{err}"
        );

        let ip_tenant = format!(
            "{CLUSTER}{}",
            snowflake_tenant("acme", "ACME_DB", "WALSHADOW_INTERNAL", "").replace(
                "https://acme-test.snowflakecomputing.com",
                "https://127.0.0.1"
            )
        );
        let err = format!("{:#}", validate(&root(&ip_tenant)).unwrap_err());
        assert!(err.contains("tenant acme"), "{err}");
        assert!(err.contains("127.0.0.1"), "{err}");

        let custom_dns = format!(
            "{CLUSTER}[snowflake_policy]\nallowed_host_suffixes = [\"snowflake-proxy.example.internal\"]\n{}",
            snowflake_tenant("acme", "ACME_DB", "WALSHADOW_INTERNAL", "").replace(
                "https://acme-test.snowflakecomputing.com",
                "https://acct.snowflake-proxy.example.internal"
            )
        );
        validate(&root(&custom_dns)).unwrap();

        let tenant_policy = format!(
            "{CLUSTER}{}",
            snowflake_tenant(
                "acme",
                "ACME_DB",
                "WALSHADOW_INTERNAL",
                "[tenant.acme.snowflake_policy]\nallowed_host_suffixes = [\"evil.example.net\"]\n"
            )
        );
        assert!(validate(&root(&tenant_policy)).is_err());

        let tenant_suffix_in_sf = format!(
            "{CLUSTER}{}",
            snowflake_tenant("acme", "ACME_DB", "WALSHADOW_INTERNAL", "").replace(
                "database = \"ACME_DB\"",
                "database = \"ACME_DB\"\nallowed_host_suffixes = [\"evil.example.net\"]"
            )
        );
        assert!(validate(&root(&tenant_suffix_in_sf)).is_err());
    }

    #[test]
    fn credential_dir_checks_shape_at_load() {
        let dir = tempfile::tempdir().unwrap();
        let allowed = dir.path().join("secrets");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let good = allowed.join("acme.tok");
        let missing = allowed.join("late.tok");
        let detached_deleted = allowed.join("detached.tok");
        let bad = outside.join("other.tok");
        std::fs::write(&good, "ok-token\n").unwrap();
        std::fs::write(&bad, "FORBIDDEN_SECRET_DATA\n").unwrap();

        let policy = format!(
            "{CLUSTER}[snowflake_policy]\ncredential_dir = {:?}\n",
            allowed.to_str().unwrap()
        );
        let tenant_with = |id: &str, db: &str, path: &std::path::Path, extra: &str| {
            snowflake_tenant(id, db, "WALSHADOW_INTERNAL", extra)
                .replace("/run/secrets/snowflake", path.to_str().unwrap())
        };

        let multi = root(&format!(
            "{policy}{}{}{}",
            tenant_with("acme", "ACME_DB", &good, ""),
            tenant_with("late", "LATE_DB", &missing, ""),
            tenant_with("gone", "GONE_DB", &detached_deleted, "").replace(
                "dbname = \"gone_db\"",
                "dbname = \"gone_db\"\nstate = \"detached\""
            ),
        ));
        validate(&multi).unwrap();

        let tenants = TenantsConfig::from_table(&multi).unwrap().unwrap();
        assert_eq!(
            tenants.get("gone").unwrap().desired,
            crate::tenant::Desired::Detached
        );

        let traversal = allowed.join("..").join("outside").join("other.tok");
        for escaped in [bad.as_path(), traversal.as_path()] {
            let cfg = format!("{policy}{}", tenant_with("acme", "ACME_DB", escaped, ""));
            let err = format!("{:#}", validate(&root(&cfg)).unwrap_err());
            assert!(err.contains("tenant acme"), "{err}");
            assert!(err.contains(&escaped.display().to_string()), "{err}");
            assert!(!err.contains("FORBIDDEN_SECRET_DATA"), "{err}");
        }

        let tenant_cred_dir = format!(
            "{CLUSTER}{}",
            snowflake_tenant(
                "acme",
                "ACME_DB",
                "WALSHADOW_INTERNAL",
                &format!(
                    "[tenant.acme.snowflake_policy]\ncredential_dir = {:?}\n",
                    outside.to_str().unwrap()
                )
            )
        );
        assert!(validate(&root(&tenant_cred_dir)).is_err());
    }
}
