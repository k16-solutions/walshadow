//! Config checks for declared tenants, run at boot, on reload and before a
//! control verb lands a change

use anyhow::{Context, Result, anyhow, bail, ensure};
use toml::Table;

use crate::tenant::TenantsConfig;

/// Every tenant parses and every tenant's effective config parses: what
/// the daemon checks at boot, so an accepted change stays restart-safe
pub fn validate(root: &Table) -> Result<()> {
    crate::tenant::reject_database_sections(root)?;
    crate::snowflake::config::SnowflakePolicy::from_table(root)?;
    let Some(tenants) = TenantsConfig::from_table(root)? else {
        return check_destination(root, false);
    };
    for decl in &tenants.decls {
        check_destination(&decl.effective_table(root), true)
            .with_context(|| format!("tenant {}", decl.id))?;
    }
    ensure_distinct_destinations(root, &tenants)
}

/// The destination section and table rules parse, and a Snowflake
/// destination uses no ClickHouse-only routing
fn check_destination(root: &Table, tenant: bool) -> Result<()> {
    let dest =
        crate::snowflake::config::DestinationConfig::from_table(root).context("destination")?;
    let cfg = crate::emitter_config::EmitterConfig::from_table(root).map_err(|e| anyhow!("{e}"))?;
    if dest.snowflake.is_some() {
        crate::snowflake::config::check_snowflake_routing(&cfg)?;
    }
    // The session owns a local store's floor, cover and release
    ensure!(
        !tenant || !cfg.toast.uses_local(),
        "the [toast] local store is single-database only"
    );
    Ok(())
}

/// Tenants own disjoint destinations: two tenants writing one Snowflake
/// database (whatever their internal schemas), one ClickHouse database or
/// one state directory would collide on tables, channels, receipts and
/// state locks
fn ensure_distinct_destinations(root: &Table, tenants: &TenantsConfig) -> Result<()> {
    let mut seen_snowflake = std::collections::BTreeMap::new();
    let mut seen_state = std::collections::BTreeMap::new();
    let mut seen_ch = std::collections::BTreeMap::new();
    for decl in &tenants.decls {
        let eff = decl.effective_table(root);
        let dest = crate::snowflake::config::DestinationConfig::from_table(&eff)?;
        if let Some(sf) = dest.snowflake {
            let key = (
                sf.account_url.to_ascii_lowercase(),
                sf.database.to_ascii_uppercase(),
            );
            if let Some(other) = seen_snowflake.insert(key, decl.id.clone()) {
                bail!(
                    "tenants {other} and {} share Snowflake database {}; give each tenant \
                     its own database",
                    decl.id,
                    sf.database,
                );
            }
            if let Some(other) = seen_state.insert(sf.state.directory.clone(), decl.id.clone()) {
                bail!(
                    "tenants {other} and {} share Snowflake state directory {}",
                    decl.id,
                    sf.state.directory.display()
                );
            }
        } else if eff.contains_key("ch") {
            let cfg = crate::emitter_config::EmitterConfig::from_table(&eff)
                .map_err(|e| anyhow!("tenant {}: {e}", decl.id))?;
            for (endpoint, database) in crate::tenant::clickhouse_scopes(&cfg) {
                let key = (endpoint.clone(), database.clone());
                if let Some(other) = seen_ch.insert(key, decl.id.clone()) {
                    bail!(
                        "tenants {other} and {} both reach ClickHouse database {database} on \
                         {endpoint}; give each tenant its own databases, including \
                         `[ch] database`, namespace and table overrides, instances and tees",
                        decl.id,
                    );
                }
            }
        }
    }
    Ok(())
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

    #[tokio::test]
    async fn credential_dir_checks_shape_at_load_and_target_at_read() {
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
        let read_tenant = |id: &str| {
            let id = id.to_owned();
            let decl = tenants.get(&id).unwrap();
            let sf = crate::snowflake::config::DestinationConfig::from_table(
                &decl.effective_table(&multi),
            )
            .unwrap()
            .snowflake
            .unwrap();
            let http =
                crate::snowflake::http::SnowflakeHttp::new(sf.http_config().unwrap()).unwrap();
            async move {
                http.token_for_test()
                    .await
                    .with_context(|| format!("tenant {id}"))
            }
        };
        assert_eq!(
            read_tenant("acme").await.unwrap(),
            ("ok-token".to_owned(), "OAUTH")
        );
        let err = format!("{:#}", read_tenant("late").await.unwrap_err());
        assert!(err.contains("tenant late"), "{err}");
        assert!(err.contains(&missing.display().to_string()), "{err}");

        std::os::unix::fs::symlink(&bad, &missing).unwrap();
        let err = format!("{:#}", read_tenant("late").await.unwrap_err());
        assert!(err.contains("tenant late"), "{err}");
        assert!(err.contains(&missing.display().to_string()), "{err}");
        assert!(!err.contains("FORBIDDEN_SECRET_DATA"), "{err}");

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
