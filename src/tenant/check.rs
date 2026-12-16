//! Config checks for declared tenants, run at boot, on reload and before a
//! control verb lands a change

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow};
use toml::Table;

#[cfg(not(test))]
pub(super) use crate::snowflake::config::DestinationValidator;
use crate::snowflake::{Keyed, serde_key};
use crate::tenant::{BootLimits, Registry, TenantDecl, TenantsConfig};
#[cfg(test)]
pub(super) use tests::CountingValidator as DestinationValidator;

/// Every tenant parses and every tenant's effective config parses: what
/// the daemon checks at boot, so an accepted change stays restart-safe
pub fn validate(root: &Table) -> Result<()> {
    Destinations::default().validate(root).map(drop)
}

pub async fn validate_async(root: &Table) -> Result<()> {
    Destinations::default().validate_async(root).await.map(drop)
}

pub async fn load_validated(
    path: &Path,
    cli_base: Table,
) -> Result<(Table, Option<TenantsConfig>)> {
    Destinations::default().load_validated(path, cli_base).await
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
) -> (Option<Registry>, Vec<anyhow::Error>) {
    let (tenants, errors) = check_all(root, Destinations::default(), xact_buffer_max);
    (tenants.map(|t| t.registry), errors)
}

fn check_all(
    root: &Table,
    mut destinations: Destinations,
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
    let validator = match DestinationValidator::new(clean) {
        Ok(validator) => Some(validator),
        Err(e) => {
            errors.push(e);
            None
        }
    };

    let (tenants, mut tenant_errors) = TenantsConfig::parse_all(clean);
    errors.append(&mut tenant_errors);
    let Some(tenants) = tenants else {
        if let Some(validator) = validator {
            check_destination_all(&validator, clean, false, &mut errors);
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
    match crate::emitter_config::EmitterConfig::from_table(&cluster) {
        Ok(cfg) => {
            if let Some(boot) = destinations.boot_limits
                && boot != BootLimits::new(&tenants, &cfg)
            {
                errors.push(anyhow!(
                    "changing copy_concurrency, max_resident_bytes or capacity under a memory limit requires a daemon restart"
                ));
            }
        }
        Err(e) => {
            // Tenants inherit the cluster sections, so checking them against a
            // partial base reports errors that are not there and misses real ones
            errors.push(anyhow!("{e}"));
            return (Some(tenants), errors);
        }
    }
    if let Some(validator) = validator {
        for decl in &tenants.decls {
            destinations.check(&validator, &cluster, decl, false, &mut errors);
        }
    }
    (Some(tenants), errors)
}

/// The destination section and table rules parse, and a Snowflake
/// destination uses no ClickHouse-only routing
fn check_destination_all(
    validator: &DestinationValidator,
    root: &Table,
    tenant: bool,
    errors: &mut Vec<anyhow::Error>,
) -> Option<(
    crate::snowflake::config::DestinationConfig,
    crate::emitter_config::EmitterConfig,
)> {
    let dest = match validator.destination(root).context("destination") {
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
    dest.zip(cfg)
}

#[derive(Clone, Default)]
pub(crate) struct Destinations {
    snowflake: BTreeMap<(String, String), String>,
    state: BTreeMap<PathBuf, String>,
    clickhouse: BTreeMap<(String, String), String>,
    pub(crate) attached_clickhouse: BTreeMap<(String, String), String>,
    pub(crate) boot_limits: Option<BootLimits>,
}

impl Destinations {
    fn validate(self, root: &Table) -> Result<Option<TenantsConfig>> {
        let (tenants, errors) = check_all(root, self, 0);
        if let Some(err) = errors.into_iter().next() {
            return Err(err);
        }
        Ok(tenants)
    }

    pub(crate) async fn validate_async(self, root: &Table) -> Result<Option<TenantsConfig>> {
        let root = root.clone();
        tokio::task::spawn_blocking(move || self.validate(&root)).await?
    }

    pub(crate) async fn load_validated(
        self,
        path: &Path,
        cli_base: Table,
    ) -> Result<(Table, Option<TenantsConfig>)> {
        let merged = crate::emitter_config::load_effective(path, cli_base).await?;
        tokio::task::spawn_blocking(move || {
            let tenants = self.validate(&merged)?;
            Ok((merged, tenants))
        })
        .await?
    }

    pub(super) fn owners<'a>(&'a self, claims: &'a Self) -> impl Iterator<Item = &'a String> {
        claims
            .clickhouse
            .keys()
            .filter_map(|k| self.clickhouse.get(k))
            .chain(
                claims
                    .snowflake
                    .keys()
                    .filter_map(|k| self.snowflake.get(k)),
            )
            .chain(claims.state.keys().filter_map(|k| self.state.get(k)))
    }

    pub(super) fn reserve(&mut self, claims: &Self) -> bool {
        if self.owners(claims).next().is_some()
            || claims.clickhouse.iter().any(|(key, id)| {
                self.attached_clickhouse
                    .get(key)
                    .is_some_and(|owner| owner != id)
            })
        {
            return false;
        }
        self.snowflake.extend(claims.snowflake.clone());
        self.state.extend(claims.state.clone());
        self.clickhouse.extend(claims.clickhouse.clone());
        true
    }

    pub(super) fn release(&mut self, id: &str) {
        self.snowflake.retain(|_, owner| owner != id);
        self.state.retain(|_, owner| owner != id);
        self.clickhouse.retain(|_, owner| owner != id);
    }

    pub(super) fn check(
        &mut self,
        validator: &DestinationValidator,
        cluster: &Table,
        decl: &TenantDecl,
        replacing: bool,
        errors: &mut Vec<anyhow::Error>,
    ) {
        let eff = decl.effective_table(cluster);
        let mut per_tenant = Vec::new();
        let checked = check_destination_all(validator, &eff, true, &mut per_tenant);
        let before = errors.len();
        errors.extend(
            per_tenant
                .into_iter()
                .map(|err| prefix_tenant_error(&decl.id, err)),
        );
        let Some((dest, cfg)) = checked else { return };
        let id = &decl.id;
        if let Some(sf) = dest.snowflake {
            let key = (sf.account_origin(), sf.database.to_ascii_uppercase());
            if let Some(other) = self.snowflake.get(&key).filter(|other| *other != id) {
                errors.push(anyhow::Error::new(Keyed::new(
                    format!("tenant.{id}.snowflake.database"),
                    format!(
                        "tenants {other} and {id} share Snowflake database {}; give each tenant \
                         its own database",
                        sf.database,
                    ),
                )));
            }
            if let Some(other) = self
                .state
                .get(&sf.state.directory)
                .filter(|other| *other != id)
            {
                errors.push(anyhow::Error::new(Keyed::new(
                    format!("tenant.{id}.snowflake.state.directory"),
                    format!(
                        "tenants {other} and {id} share Snowflake state directory {}",
                        sf.state.directory.display()
                    ),
                )));
            }
            if before == errors.len() {
                if replacing {
                    self.release(id);
                }
                self.snowflake.insert(key, id.clone());
                self.state.insert(sf.state.directory, id.clone());
            }
        } else if eff.contains_key("ch") {
            let scopes = crate::tenant::clickhouse_scopes(&cfg);
            for key @ (endpoint, database) in &scopes {
                if let Some(other) = self
                    .attached_clickhouse
                    .get(key)
                    .or_else(|| self.clickhouse.get(key))
                    .filter(|other| *other != id)
                {
                    errors.push(anyhow::Error::new(Keyed::new(
                        format!("tenant.{id}.{}", ch_database_key(&cfg, endpoint, database)),
                        format!(
                            "tenants {other} and {id} both reach ClickHouse database {database} on \
                             {endpoint}; give each tenant its own databases, including \
                             `[ch] database`, namespace and table overrides, instances and tees",
                        ),
                    )));
                }
            }
            if before == errors.len() {
                if replacing {
                    self.release(id);
                }
                self.clickhouse
                    .extend(scopes.into_iter().map(|key| (key, id.clone())));
            }
        } else if replacing && before == errors.len() {
            self.release(id);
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

    thread_local! {
        static VALIDATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    pub(in crate::tenant) struct CountingValidator(crate::snowflake::config::DestinationValidator);

    impl CountingValidator {
        pub(in crate::tenant) fn new(root: &Table) -> Result<Self> {
            crate::snowflake::config::DestinationValidator::new(root).map(Self)
        }

        pub(super) fn destination(
            &self,
            root: &Table,
        ) -> Result<crate::snowflake::config::DestinationConfig> {
            VALIDATIONS.set(VALIDATIONS.get() + 1);
            self.0.destination(root)
        }
    }

    #[test]
    fn group_moves_respect_attached_clickhouse_owners() {
        let key = ("host".to_owned(), "orders".to_owned());
        let mut live = Destinations::default();
        live.attached_clickhouse.insert(key.clone(), "a".to_owned());
        let mut claims = Destinations::default();
        claims.clickhouse.insert(key.clone(), "b".to_owned());
        assert!(!live.reserve(&claims));
        assert!(live.clickhouse.is_empty());
        claims.clickhouse.insert(key, "a".to_owned());
        assert!(live.reserve(&claims));
        assert_eq!(live.clickhouse, claims.clickhouse);
    }

    #[test]
    fn failed_swaps_do_not_repeat_destination_checks_for_every_owner() {
        const N: usize = 50;
        let cluster = format!("{CLUSTER}registry = 'sql'\ncapacity = {}\n", N + 2);
        let tenants = |rotate: bool| {
            let mut text = cluster.clone();
            for i in 0..N {
                let dest = if rotate { (i + 1) % N } else { i };
                text.push_str(&snowflake_tenant(
                    &format!("t{i}"),
                    &format!("DB_{dest}"),
                    "INTERNAL",
                    "",
                ));
            }
            if rotate {
                text = text.replace("/snowflake/t0", "/snowflake/fixed");
            }
            text.push_str(&snowflake_tenant("fixed", "FIXED", "INTERNAL", ""));
            let independent = if rotate { "NEW_DB" } else { "OLD_DB" };
            text.push_str(&snowflake_tenant("other", independent, "INTERNAL", ""));
            root(&text)
        };
        let old = tenants(false);
        let next = tenants(true);
        let declarations = next["tenant"]
            .as_table()
            .unwrap()
            .iter()
            .map(|(id, body)| (id.clone(), TenantDecl::parse(id, body.as_table().unwrap())))
            .collect();
        VALIDATIONS.set(0);
        let (mirror, rejected) = crate::tenant::registry::select_rows(
            next,
            old.clone(),
            old.clone(),
            root(&cluster),
            declarations,
            Destinations::default(),
        )
        .unwrap();
        let checks = VALIDATIONS.get();
        assert_eq!(rejected.len(), N);
        assert_eq!(
            mirror["tenant"]["other"]["snowflake"]["database"].as_str(),
            Some("NEW_DB")
        );
        for i in 0..N {
            let id = format!("t{i}");
            assert_eq!(
                mirror["tenant"][&id]["snowflake"],
                old["tenant"][&id]["snowflake"]
            );
        }
        assert!(
            checks <= 3 * (N + 2) + 1,
            "{checks} validations for {} tenants",
            N + 2
        );
    }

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
        let normalized = shared.replacen(
            "https://acme-test.snowflakecomputing.com",
            "https://ACME-test.snowflakecomputing.com:443/",
            1,
        );
        let err = validate(&root(&normalized)).unwrap_err().to_string();
        assert!(err.contains("share Snowflake database SHARED"), "{err}");
        validate(&root(&normalized.replace(":443/", ":8443/"))).unwrap();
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
