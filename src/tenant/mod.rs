//! Tenants: one followed source database each, sharing one physical slot,
//! WAL pump and shadow.
//!
//! A cluster holding many client databases would otherwise need one daemon,
//! slot and full-cluster shadow per client. Every tenant gets its own
//! descriptor history, transaction buffer, pipeline, destination and state
//! directory; the pump routes each record to the tenant whose database wrote
//! it (see [`TenantRouter`](crate::tenant::router::TenantRouter)).
//!
//! Configuration is `[tenant.<id>]` tables in the merged config, usually one
//! `<config>.d/60-tenant-<id>.toml` each so `ctl tenant` can add, replace and
//! remove them. A tenant table holds `dbname` plus the sections a
//! single-database config would carry at the top level (`[destination]`,
//! `[snowflake]` or `[ch]`, `[stream]`, `[table.*]`, …). Without any tenant
//! table the daemon runs the classic single-database layout as tenant
//! [`LEGACY_TENANT`], with unchanged paths.
//!
//! Durable per-tenant state ([`TenantState`]) lives in
//! `<spill-dir>/tenants/<id>/tenant.toml` beside the tenant's own descriptor
//! log, backfill ledger and transaction spill.
//!
//! k16 fork: this module is the library side of the tenant feature. The
//! stream binary's half is `src/tenant/bin/stream/tenant.rs`, and the files
//! under `src/tenant/ext/` each extend the upstream module at the same path as
//! its `tenant` child module; see FORK.md.

pub mod check;
pub mod ctl;
pub mod lifecycle;
pub mod limits;
pub mod metrics;
pub mod reason;
mod registry;
pub mod router;
pub mod validate;

pub use reason::{DetachReason, EvictionBackoff, format_utc_secs, now_unix_secs};

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::snowflake::{Keyed, serde_key};

/// Tenant id of the single-database layout
pub const LEGACY_TENANT: &str = "default";

/// Matches WS_MAX_TENANTS in pgext/worker.c
const MAX_TENANTS: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct BootLimits {
    copy: usize,
    memory: Option<(NonZeroUsize, usize)>,
}

impl BootLimits {
    pub(crate) fn new(
        tenants: &TenantsConfig,
        cluster: &crate::emitter_config::EmitterConfig,
    ) -> Self {
        Self {
            copy: copy_concurrency(cluster.bootstrap.copy_concurrency),
            memory: tenants
                .max_resident_bytes
                .map(|max| (max, tenants.capacity)),
        }
    }
}

pub(crate) fn copy_concurrency(configured: Option<NonZeroUsize>) -> usize {
    configured.map_or(8, NonZeroUsize::get)
}

/// Top-level sections a tenant owns. Everything else (`[source]` endpoint
/// and slot, `[memory]`, `[bootstrap]`, `[backup]`) stays cluster-wide
pub const TENANT_SECTIONS: &[&str] = &[
    "destination",
    "ch",
    "snowflake",
    "stream",
    "table",
    "namespace",
    "runtime_config",
    "system_columns",
    "toast",
];

pub(crate) const STATE_FILE: &str = "tenant.toml";
const STATE_VERSION: u32 = 1;

/// What the operator wants a tenant to be
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Desired {
    /// Routed and holding the slot back to its progress
    #[default]
    Active,
    /// Configured but neither routed nor holding WAL. Re-activating resyncs
    /// every table with a fresh initial load
    Detached,
}

/// One `[tenant.<id>]` declaration
#[derive(Clone, Debug, PartialEq)]
pub struct TenantDecl {
    pub id: String,
    pub dbname: String,
    pub desired: Desired,
    /// Evict the tenant once its acknowledged position trails the pump by
    /// more than this. Overrides `[tenants] max_lag_bytes`
    pub max_lag_bytes: Option<u64>,
    /// Initial load applied to every in-scope table when the tenant attaches
    /// mid-stream (`copy` unless set; `none` skips existing rows)
    pub initial_load: String,
    /// Tenant-owned sections, shaped like a single-database config
    pub body: toml::Table,
}

/// Registry the daemon reconciles against
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Registry {
    /// `[tenant.<id>]` tables in the merged config
    Config,
    /// Rows of `<schema>.tenant` in the source's admin database, polled
    Sql { schema: String, poll: Duration },
}

/// `[tenants]` defaults plus every declaration
#[derive(Clone, Debug)]
pub struct TenantsConfig {
    pub decls: Vec<TenantDecl>,
    pub registry: Registry,
    /// Evict a tenant whose ack trails the pump by more than this. `None`
    /// never evicts on lag
    pub max_lag_bytes: Option<u64>,
    /// Evict a tenant whose queue refuses records this long: one stuck
    /// destination otherwise stalls the shared pump for everyone
    pub stall_timeout: Duration,
    /// Per-tenant pool sizes; tenants multiply every pool
    pub decoder_pool_size: usize,
    pub inserter_pool_size: usize,
    /// Bridge workers each tenant database gets in shadow
    pub bridge_workers: usize,
    /// Tenant bridge pools shadow reserves worker slots for
    pub capacity: usize,
    pub max_resident_bytes: Option<NonZeroUsize>,
    /// Optional exponential backoff for automatic re-attach of evicted tenants
    pub retry_backoff: Option<EvictionBackoff>,
}

/// ClickHouse `(host:port, database)` pairs, each owned by one tenant
pub type ChScopes = std::collections::BTreeSet<(String, String)>;

/// One ClickHouse scope: the endpoint `conn` names and `database` on it
pub fn ch_scope(conn: &crate::emitter_config::InstanceConfig, database: &str) -> (String, String) {
    (
        format!("{}:{}", conn.host.to_ascii_lowercase(), conn.port),
        database.to_owned(),
    )
}

/// Every ClickHouse database a config can route to: each connection's
/// default, namespace and table overrides, and tees. Over-reserves where an
/// override could land on several connections, so two tenants never share
/// a table through any route (runtime `config_*` rows included, which the
/// DDL applicator holds to these scopes)
pub fn clickhouse_scopes(cfg: &crate::emitter_config::EmitterConfig) -> ChScopes {
    let conn_of = |instance: Option<&str>| {
        instance
            .and_then(|name| cfg.instances.get(name))
            .unwrap_or(&cfg.conn)
    };
    let conns: Vec<_> = std::iter::once(&cfg.conn)
        .chain(cfg.instances.values())
        .collect();
    let mut scopes: ChScopes = conns.iter().map(|c| ch_scope(c, &c.database)).collect();
    for db in cfg
        .namespaces
        .values()
        .filter_map(|ns| ns.target_database.as_deref())
    {
        scopes.extend(conns.iter().map(|c| ch_scope(c, db)));
    }
    for (_, _, rule) in &cfg.table_entries {
        let conn = conn_of(rule.target_instance.as_deref());
        if let Some(db) = &rule.target_database {
            // A narrower rule may select another instance
            scopes.extend(conns.iter().map(|c| ch_scope(c, db)));
        }
        for tee in rule.tee.iter().flatten() {
            let tee_conn = tee.instance.as_deref().map_or(conn, |n| conn_of(Some(n)));
            if let Some(db) = &tee.database {
                scopes.insert(ch_scope(tee_conn, db));
            }
        }
    }
    scopes
}

/// Every further database is a tenant: `[database.<dbname>]` sections, which
/// followed several databases through one shared pipeline, destination and
/// ack, are rejected wherever a config is read (boot, reload, `ctl apply`)
pub fn reject_database_sections(root: &toml::Table) -> Result<()> {
    ensure!(
        !root.contains_key("database"),
        Keyed::new(
            "database",
            "`[database.<dbname>]` sections are not supported: declare a `[tenant.<id>]` \
             with its own `dbname` for each further database (docs/tenants.md)",
        )
    );
    Ok(())
}

impl TenantsConfig {
    /// `None`: no `[tenants]` and no `[tenant.*]`, the single-database layout
    pub fn from_table(root: &toml::Table) -> Result<Option<Self>> {
        let (cfg, errors) = Self::parse_all(root);
        if let Some(err) = errors.into_iter().next() {
            return Err(err);
        }
        Ok(cfg)
    }

    pub(crate) fn parse_all(root: &toml::Table) -> (Option<Self>, Vec<anyhow::Error>) {
        if !root.contains_key("tenants") && !root.contains_key("tenant") {
            return (None, Vec::new());
        }
        let mut errors = Vec::new();
        for section in TENANT_SECTIONS {
            if root.contains_key(*section) {
                errors.push(anyhow::Error::new(Keyed::new(
                    *section,
                    format!(
                        "[{section}] belongs inside a [tenant.<id>] table once tenants are configured"
                    ),
                )));
            }
        }
        #[derive(Deserialize, Default)]
        #[serde(deny_unknown_fields)]
        struct Defaults {
            registry: Option<String>,
            registry_schema: Option<String>,
            registry_poll_secs: Option<u64>,
            max_lag_bytes: Option<u64>,
            stall_timeout_secs: Option<u64>,
            decoder_pool_size: Option<usize>,
            inserter_pool_size: Option<usize>,
            bridge_workers: Option<usize>,
            capacity: Option<usize>,
            max_resident_bytes: Option<toml::Value>,
            retry_initial_backoff_secs: Option<toml::Value>,
            retry_max_backoff_secs: Option<toml::Value>,
        }
        let d: Defaults = match root
            .get("tenants")
            .cloned()
            .map(|v| v.try_into())
            .transpose()
        {
            Ok(d) => d.unwrap_or_default(),
            Err(e) => {
                let msg = crate::toml_de::message(e);
                let key =
                    serde_key(&msg).map_or_else(|| "tenants".into(), |k| format!("tenants.{k}"));
                errors.push(anyhow::Error::new(Keyed::wrap(
                    key,
                    "[tenants]",
                    anyhow::Error::msg(msg),
                )));
                Defaults::default()
            }
        };
        let registry = match d.registry.as_deref().unwrap_or("config") {
            "config" => Registry::Config,
            "sql" => Registry::Sql {
                schema: d.registry_schema.unwrap_or_else(|| "walshadow".into()),
                poll: Duration::from_secs(d.registry_poll_secs.unwrap_or(10).max(1)),
            },
            other => {
                errors.push(anyhow::Error::new(Keyed::new(
                    "tenants.registry",
                    format!("[tenants] registry must be 'config' or 'sql', not {other:?}"),
                )));
                Registry::Config
            }
        };
        let mut decls = Vec::new();
        let mut declared_count = 0usize;
        if let Some(tenants) = root.get("tenant") {
            if let Some(tenants) = tenants.as_table() {
                declared_count = tenants.len();
                for (id, body) in tenants {
                    let Some(body) = body.as_table() else {
                        errors.push(anyhow::Error::new(Keyed::new(
                            format!("tenant.{id}"),
                            format!("[tenant.{id}] must be a table"),
                        )));
                        continue;
                    };
                    match TenantDecl::parse(id, body) {
                        Ok(decl) => decls.push(decl),
                        Err(e) => errors.push(e),
                    }
                }
            } else {
                errors.push(anyhow::Error::new(Keyed::new(
                    "tenant",
                    "[tenant] must hold [tenant.<id>] tables",
                )));
            }
        }
        fn positive<T: TryFrom<i64>>(key: &str, value: Option<toml::Value>) -> Result<Option<T>> {
            value
                .map(|v| {
                    v.as_integer()
                        .filter(|n| *n > 0)
                        .and_then(|n| T::try_from(n).ok())
                        .ok_or_else(|| {
                            anyhow::Error::new(Keyed::new(key, "expected a positive integer"))
                        })
                })
                .transpose()
        }
        let retry_backoff = match (
            positive(
                "tenants.retry_initial_backoff_secs",
                d.retry_initial_backoff_secs,
            ),
            positive("tenants.retry_max_backoff_secs", d.retry_max_backoff_secs),
        ) {
            (Ok(initial), Ok(max)) => {
                EvictionBackoff::from_secs(initial, max).unwrap_or_else(|e| {
                    errors.push(e);
                    None
                })
            }
            (initial, max) => {
                errors.extend([initial, max].into_iter().filter_map(Result::err));
                None
            }
        };
        let cfg = Self {
            decls,
            registry,
            max_lag_bytes: d.max_lag_bytes,
            stall_timeout: Duration::from_secs(d.stall_timeout_secs.unwrap_or(300).max(1)),
            decoder_pool_size: d.decoder_pool_size.unwrap_or(2).max(1),
            inserter_pool_size: d.inserter_pool_size.unwrap_or(2).max(1),
            bridge_workers: d
                .bridge_workers
                .unwrap_or(2)
                .clamp(1, crate::ops::bridge::MAX_BRIDGE_WORKERS),
            capacity: d.capacity.unwrap_or(64).max(1),
            max_resident_bytes: positive("tenants.max_resident_bytes", d.max_resident_bytes)
                .unwrap_or_else(|e| {
                    errors.push(e);
                    None
                })
                .and_then(NonZeroUsize::new),
            retry_backoff,
        };
        cfg.validate_all(declared_count, &mut errors);
        (Some(cfg), errors)
    }

    fn validate_all(&self, declared_count: usize, errors: &mut Vec<anyhow::Error>) {
        if self.capacity > MAX_TENANTS {
            errors.push(anyhow::Error::new(Keyed::new(
                "tenants.capacity",
                format!(
                    "[tenants] capacity {} exceeds the pgext limit of {MAX_TENANTS} tenants",
                    self.capacity
                ),
            )));
        }
        let mut dbs = BTreeMap::new();
        for decl in &self.decls {
            if let Some(other) = dbs.insert(decl.dbname.clone(), decl.id.clone()) {
                errors.push(anyhow::Error::new(Keyed::new(
                    format!("tenant.{}.dbname", decl.id),
                    format!(
                        "tenants {other} and {} both follow database {}",
                        decl.id, decl.dbname
                    ),
                )));
            }
        }
        if declared_count > self.capacity {
            errors.push(anyhow::Error::new(Keyed::new(
                "tenants.capacity",
                format!(
                    "{declared_count} tenants exceed [tenants] capacity {}",
                    self.capacity
                ),
            )));
        }
    }

    pub fn get(&self, id: &str) -> Option<&TenantDecl> {
        self.decls.iter().find(|d| d.id == id)
    }

    pub fn lag_limit(&self, id: &str) -> Option<u64> {
        self.get(id)
            .and_then(|d| d.max_lag_bytes)
            .or(self.max_lag_bytes)
    }
}

impl TenantDecl {
    pub fn parse(id: &str, body: &toml::Table) -> Result<Self> {
        validate_id(id)?;
        ensure!(
            id != LEGACY_TENANT,
            Keyed::new(
                format!("tenant.{id}"),
                format!("tenant id {id:?} is reserved for the single-database layout"),
            )
        );
        let mut body = body.clone();
        let dbname = match body.remove("dbname") {
            Some(toml::Value::String(s)) if !s.is_empty() => s,
            _ => bail!(Keyed::new(
                format!("tenant.{id}.dbname"),
                format!("[tenant.{id}] requires dbname"),
            )),
        };
        ensure!(
            !dbname.contains('\0') && dbname.len() < 64,
            Keyed::new(
                format!("tenant.{id}.dbname"),
                format!("[tenant.{id}] dbname is not a PostgreSQL database name"),
            )
        );
        let desired = match body.remove("state") {
            None => Desired::Active,
            Some(v) => v.try_into().map_err(|e: toml::de::Error| {
                Keyed::wrap(
                    format!("tenant.{id}.state"),
                    format!("[tenant.{id}] state: active or detached"),
                    anyhow::Error::msg(crate::toml_de::message(e)),
                )
            })?,
        };
        let max_lag_bytes = match body.remove("max_lag_bytes") {
            None => None,
            Some(toml::Value::Integer(n)) if n > 0 => Some(n as u64),
            Some(_) => bail!(Keyed::new(
                format!("tenant.{id}.max_lag_bytes"),
                format!("[tenant.{id}] max_lag_bytes must be a positive integer"),
            )),
        };
        let initial_load = match body.remove("initial_load") {
            None => "copy".to_string(),
            Some(toml::Value::String(mode)) => {
                mode.parse::<crate::mapping::InitialLoadMode>()
                    .map_err(|e| {
                        Keyed::new(
                            format!("tenant.{id}.initial_load"),
                            format!("[tenant.{id}] initial_load: {e}"),
                        )
                    })?;
                mode
            }
            Some(_) => bail!(Keyed::new(
                format!("tenant.{id}.initial_load"),
                format!("[tenant.{id}] initial_load must be a string"),
            )),
        };
        for key in body.keys() {
            ensure!(
                TENANT_SECTIONS.contains(&key.as_str()),
                Keyed::new(
                    format!("tenant.{id}.{key}"),
                    format!(
                        "[tenant.{id}] has unknown key {key:?}; tenant tables carry dbname, state, \
                         max_lag_bytes, initial_load and the sections {}",
                        TENANT_SECTIONS.join(", ")
                    ),
                )
            );
        }
        Ok(Self {
            id: id.into(),
            dbname,
            desired,
            max_lag_bytes,
            initial_load,
            body,
        })
    }

    /// The tenant's effective config: cluster-wide sections of `root`, the
    /// tenant's own sections over them, `[source] dbname` pointing at the
    /// tenant's database. Shaped exactly like a single-database config, so
    /// every existing parser reads it unchanged
    pub fn effective_table(&self, root: &toml::Table) -> toml::Table {
        let mut out = root.clone();
        out.remove("tenant");
        out.remove("tenants");
        for (k, v) in &self.body {
            out.insert(k.clone(), v.clone());
        }
        let source = out
            .entry("source")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()));
        if let toml::Value::Table(source) = source {
            source.insert("dbname".into(), self.dbname.clone().into());
        }
        out
    }

    fn spec(&self) -> toml::Table {
        let mut body = self.body.clone();
        if let Some(n) = self.max_lag_bytes {
            body.insert("max_lag_bytes".into(), (n as i64).into());
        }
        body.insert("initial_load".into(), self.initial_load.clone().into());
        body
    }

    /// Declaration as a `[tenant.<id>]` fragment, the form `ctl tenant add`
    /// writes and the SQL registry mirrors
    pub fn to_fragment(&self) -> toml::Table {
        let mut body = self.spec();
        body.insert("dbname".into(), self.dbname.clone().into());
        if self.desired == Desired::Detached {
            body.insert("state".into(), "detached".into());
        }
        let mut tenant = toml::Table::new();
        tenant.insert(self.id.clone(), toml::Value::Table(body));
        let mut root = toml::Table::new();
        root.insert("tenant".into(), toml::Value::Table(tenant));
        root
    }

    pub fn destination_kind(&self) -> Result<crate::snowflake::config::DestinationKind> {
        crate::snowflake::config::DestinationKind::from_table(&self.body)
    }

    /// Changing any of these changes what the tenant's durable state is
    /// bound to, so it needs a detach and a fresh attach, never a reload
    pub fn identity_differs(&self, other: &Self, root: &toml::Table) -> Result<bool> {
        self.identity_differs_across(other, root, root)
    }

    /// [`identity_differs`](Self::identity_differs) with `self` read against
    /// `root` and `other` against `other_root`, as across a reload
    pub fn identity_differs_across(
        &self,
        other: &Self,
        root: &toml::Table,
        other_root: &toml::Table,
    ) -> Result<bool> {
        if self.dbname != other.dbname {
            return Ok(true);
        }
        let a = crate::snowflake::config::DestinationConfig::snowflake_fingerprint(
            &self.effective_table(root),
        )?;
        let b = crate::snowflake::config::DestinationConfig::snowflake_fingerprint(
            &other.effective_table(other_root),
        )?;
        Ok(a != b)
    }
}

/// Lower-case letters, digits, `-` and `_`: used in paths, metric labels and
/// Snowflake object names
pub fn validate_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id.len() <= 63
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'),
        Keyed::new(
            format!("tenant.{id}"),
            format!("tenant id {id:?} must be 1-63 of [a-z0-9_-]"),
        )
    );
    Ok(())
}

/// Where a tenant's durable artifacts live. The legacy tenant keeps the
/// spill dir itself, so single-database deployments see no path change
pub fn tenant_dir(spill_dir: &Path, id: &str) -> PathBuf {
    if id == LEGACY_TENANT {
        spill_dir.to_path_buf()
    } else {
        spill_dir.join("tenants").join(id)
    }
}

/// Lifecycle a tenant has reached, persisted across restarts
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Routed from `attached_lsn`, waiting for every transaction older than
    /// the attachment to finish; nothing is delivered yet. A restart
    /// restarts priming
    Priming,
    /// Delivering commits from `start_lsn` on
    Active,
    /// Not routed, holding no WAL. Holds why in `reason`
    Detached,
}

/// `<tenant-dir>/tenant.toml`
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantState {
    pub version: u32,
    pub id: String,
    pub dbname: String,
    /// Database OID the tenant's descriptor log is bound to. A database
    /// dropped and recreated under the same name gets a new OID, and is a
    /// different tenant
    pub db_oid: u32,
    pub phase: Phase,
    /// First record position routed to the tenant; its descriptor history
    /// starts here, so earlier records are never routed to it
    pub attached_lsn: u64,
    /// Commits before this drain as nothing: the initial load covers them
    pub start_lsn: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_class: Option<DetachReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_at: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub quarantined: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub eviction_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at: Option<u64>,
    /// Tables in scope when the tenant started, with the initial load each
    /// was opted in with. Re-applied at every boot so an unfinished load
    /// resumes; the backfill ledger no-ops finished ones
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub start_tables: Vec<StartTable>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartTable {
    pub namespace: String,
    pub name: String,
    pub initial_load: String,
}

impl TenantState {
    pub fn new(id: &str, dbname: &str, db_oid: u32) -> Self {
        Self {
            version: STATE_VERSION,
            id: id.into(),
            dbname: dbname.into(),
            db_oid,
            phase: Phase::Priming,
            attached_lsn: 0,
            start_lsn: 0,
            reason: None,
            reason_class: None,
            detached_at: None,
            quarantined: false,
            eviction_count: 0,
            next_retry_at: None,
            start_tables: Vec::new(),
        }
    }

    pub fn mark_detached(
        &mut self,
        class: DetachReason,
        detail: String,
        now: u64,
        prior_evictions: u32,
        backoff: Option<EvictionBackoff>,
    ) {
        self.phase = Phase::Detached;
        self.reason = Some(reason::sanitized_detail(&detail));
        self.reason_class = Some(class);
        self.detached_at = Some(now);
        if class.is_eviction() {
            let count = prior_evictions.saturating_add(1);
            self.quarantined = true;
            self.eviction_count = count;
            self.next_retry_at = backoff.map(|b| now.saturating_add(b.delay(count).as_secs()));
        } else {
            self.quarantined = false;
            self.eviction_count = 0;
            self.next_retry_at = None;
        }
    }

    pub fn clear_detach(&mut self) {
        self.reason = None;
        self.reason_class = None;
        self.detached_at = None;
        self.quarantined = false;
        self.next_retry_at = None;
    }

    pub async fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(STATE_FILE);
        let text = match tokio::fs::read_to_string(&path).await {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        let mut state: Self =
            toml::from_str(&text).map_err(|_| anyhow::anyhow!("parse {}", path.display()))?;
        state.reason = state.reason.as_deref().map(reason::sanitized_detail);
        ensure!(
            state.version == STATE_VERSION,
            "{} has unsupported version {}",
            path.display(),
            state.version
        );
        Ok(Some(state))
    }

    /// Write-temp, fsync, rename, fsync-dir: a crash leaves the old or the
    /// new state, never a torn one
    pub async fn store(&self, dir: &Path) -> Result<()> {
        tokio::fs::create_dir_all(dir)
            .await
            .with_context(|| format!("create {}", dir.display()))?;
        let text = toml::to_string(self)?;
        let path = dir.join(STATE_FILE);
        let tmp = dir.join(format!("{STATE_FILE}.tmp"));
        let dir = dir.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<()> {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
            std::fs::rename(&tmp, &path)?;
            std::fs::File::open(&dir)?.sync_all()?;
            Ok(())
        })
        .await??;
        Ok(())
    }
}

/// Registry table the SQL registry reads and `ctl tenant` writes, in the
/// source's admin database (`[source] dbname`)
pub fn registry_ddl(schema: &str) -> String {
    let s = crate::pg::quote_ident(schema);
    format!(
        "CREATE SCHEMA IF NOT EXISTS {s};\n\
         CREATE TABLE IF NOT EXISTS {s}.tenant (\n\
         \x20   id text PRIMARY KEY CHECK (id ~ '^[a-z0-9_-]{{1,63}}$'),\n\
         \x20   dbname text NOT NULL UNIQUE,\n\
         \x20   -- the [tenant.<id>] body as TOML, without dbname\n\
         \x20   spec text NOT NULL DEFAULT '',\n\
         \x20   state text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'detached')),\n\
         \x20   updated_at timestamptz NOT NULL DEFAULT now()\n\
         );\n\
         REVOKE ALL ON TABLE {s}.tenant FROM PUBLIC;\n"
    )
}

/// Declarations from registry rows `(id, dbname, spec, state)`
pub fn decls_from_rows(rows: &[RegistryRow]) -> Result<Vec<TenantDecl>> {
    rows.iter().map(decl_from_row).collect()
}

pub type RegistryRow = (String, String, String, String);

fn decl_from_row((id, dbname, spec, state): &RegistryRow) -> Result<TenantDecl> {
    let mut body: toml::Table =
        toml::from_str(spec).map_err(|_| Keyed::new("spec", "registry spec is not TOML"))?;
    body.insert("dbname".into(), dbname.clone().into());
    body.insert("state".into(), state.clone().into());
    TenantDecl::parse(id, &body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn no_tenant_tables_keeps_the_single_database_layout() {
        let r = root("[source]\ndbname = 'app'\n[ch]\nhost = 'h'\n");
        assert!(TenantsConfig::from_table(&r).unwrap().is_none());
        assert_eq!(tenant_dir(Path::new("/s"), LEGACY_TENANT), Path::new("/s"));
        assert_eq!(
            tenant_dir(Path::new("/s"), "acme"),
            Path::new("/s/tenants/acme")
        );
    }

    #[test]
    fn tenant_table_overlays_cluster_config_and_points_at_its_database() {
        let r = root(
            "[source]\nhost = 'pg'\ndbname = 'admin'\nslot = 's'\n\
             [memory]\nresident_payload_max = 1\n\
             [tenants]\nstall_timeout_secs = 5\n\
             [tenant.acme]\ndbname = 'acme_db'\nmax_lag_bytes = 100\n\
             [tenant.acme.stream]\nreplicate_all = false\n\
             [tenant.acme.table.public.orders]\nreplicate = true\n",
        );
        let cfg = TenantsConfig::from_table(&r).unwrap().unwrap();
        assert_eq!(cfg.stall_timeout, Duration::from_secs(5));
        let acme = cfg.get("acme").unwrap();
        assert_eq!(acme.dbname, "acme_db");
        assert_eq!(acme.max_lag_bytes, Some(100));
        assert_eq!(acme.initial_load, "copy");
        assert_eq!(
            acme.destination_kind().unwrap(),
            crate::snowflake::config::DestinationKind::ClickHouse
        );
        let sf_root = root(
            "[tenant.sf]\ndbname = 'sf_db'\n\
             [tenant.sf.destination]\nkind = 'snowflake'\n\
             [tenant.sf.snowflake]\n\
             account_url = 'https://acme-test.snowflakecomputing.com'\n\
             user = 'U'\nrole = 'R'\nwarehouse = 'W'\ndatabase = 'SF_DB'\n\
             [tenant.sf.snowflake.auth]\nmethod = 'oauth'\ntoken_file = '/run/sf'\n\
             [tenant.sf.snowflake.state]\ndirectory = '/tmp/sf'\nmax_bytes = 1024\n\
             [tenant.sf.snowflake.stage]\nbucket = 'b'\nprefix = 'sf/'\nregion = 'us-east-1'\nname = 'SF_DB.INTERNAL.S'\n",
        );
        let sf = TenantsConfig::from_table(&sf_root).unwrap().unwrap();
        assert_eq!(
            sf.get("sf").unwrap().destination_kind().unwrap(),
            crate::snowflake::config::DestinationKind::Snowflake
        );
        let bad_dest =
            root("[tenant.bad]\ndbname = 'b'\n[tenant.bad.destination]\nkind = 'bogus'\n");
        let bad = TenantsConfig::from_table(&bad_dest).unwrap().unwrap();
        assert!(bad.get("bad").unwrap().destination_kind().is_err());
        let eff = acme.effective_table(&r);
        assert!(!eff.contains_key("tenant") && !eff.contains_key("tenants"));
        assert_eq!(eff["source"]["dbname"].as_str(), Some("acme_db"));
        assert_eq!(eff["source"]["slot"].as_str(), Some("s"));
        assert_eq!(eff["memory"]["resident_payload_max"].as_integer(), Some(1));
        assert_eq!(eff["stream"]["replicate_all"].as_bool(), Some(false));
        let reparsed = TenantDecl::parse(
            "acme",
            &acme.to_fragment()["tenant"]["acme"]
                .as_table()
                .unwrap()
                .clone(),
        )
        .unwrap();
        assert_eq!(&reparsed, acme);
    }

    #[test]
    fn capacity_and_registry_cannot_exceed_the_bridge_launcher() {
        let mut table = root("[tenants]\ncapacity = 256\n");
        let mut tenants = toml::Table::new();
        for i in 0..MAX_TENANTS {
            tenants.insert(format!("t{i}"), root(&format!("dbname = 'd{i}'")).into());
        }
        table.insert("tenant".into(), tenants.into());
        let cfg = TenantsConfig::from_table(&table).unwrap().unwrap();
        assert_eq!(cfg.decls.len(), 256);
        table["tenant"]
            .as_table_mut()
            .unwrap()
            .insert("extra".into(), root("dbname = 'extra'").into());
        let err = TenantsConfig::from_table(&table).unwrap_err();
        assert!(err.to_string().contains("257 tenants exceed"), "{err}");
        let err = TenantsConfig::from_table(&root("[tenants]\ncapacity = 257\n")).unwrap_err();
        assert!(err.to_string().contains("pgext limit of 256"), "{err}");
    }

    #[test]
    fn misplaced_and_conflicting_declarations_are_refused() {
        assert!(TenantsConfig::from_table(&root("[tenants]\n[ch]\nhost = 'h'\n")).is_err());
        assert!(
            TenantsConfig::from_table(&root(
                "[tenant.a]\ndbname = 'x'\n[tenant.b]\ndbname = 'x'\n"
            ))
            .is_err()
        );
        assert!(TenantsConfig::from_table(&root("[tenant.A]\ndbname = 'x'\n")).is_err());
        let err = TenantsConfig::from_table(&root("[tenant.default]\ndbname = 'x'\n"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("reserved for the single-database layout"),
            "{err}"
        );
        assert!(TenantsConfig::from_table(&root("[tenant.a]\n")).is_err());
        assert!(
            TenantsConfig::from_table(&root("[tenant.a]\ndbname = 'x'\nslot = 'y'\n")).is_err()
        );
        assert!(
            TenantsConfig::from_table(&root("[tenant.a]\ndbname = 'x'\nstate = 'paused'\n"))
                .is_err()
        );
    }

    #[test]
    fn registry_rows_parse_like_config_tables() {
        let decls = decls_from_rows(&[(
            "acme".into(),
            "acme_db".into(),
            "initial_load = 'none'\n[stream]\nreplicate_all = true\n".into(),
            "detached".into(),
        )])
        .unwrap();
        assert_eq!(decls[0].desired, Desired::Detached);
        assert_eq!(decls[0].initial_load, "none");
        assert!(registry_ddl("walshadow").contains("\"walshadow\".tenant"));
    }

    #[tokio::test]
    async fn state_round_trips_atomically() {
        let dir = tempfile::tempdir().unwrap();
        assert!(TenantState::load(dir.path()).await.unwrap().is_none());
        let mut s = TenantState::new("acme", "acme_db", 16500);
        s.phase = Phase::Active;
        s.attached_lsn = 10;
        s.start_lsn = 20;
        s.start_tables.push(StartTable {
            namespace: "public".into(),
            name: "orders".into(),
            initial_load: "copy".into(),
        });
        s.store(dir.path()).await.unwrap();
        assert_eq!(TenantState::load(dir.path()).await.unwrap(), Some(s));
    }

    #[tokio::test]
    async fn detach_diagnostics_are_bounded_and_scrubbed_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tenant.toml");
        let mut state = TenantState::new("a", "db", 1);
        for (raw, expected) in [
            (
                "refused postgres://role:canary@host/db",
                "refused postgres://***@host/db",
            ),
            (
                "db error PASSWORD = 'two words canary'",
                "db error PASSWORD='***'",
            ),
            ("connect password=canary", "connect password='***'"),
            ("Authorization: Bearer canary", "***"),
            (
                "password authentication failed for user x",
                "password authentication failed for user x",
            ),
        ] {
            state.mark_detached(DetachReason::Open, raw.into(), 11, 0, None);
            state.store(dir.path()).await.unwrap();
            assert!(!std::fs::read_to_string(&path).unwrap().contains("canary"));
            assert_eq!(
                TenantState::load(dir.path())
                    .await
                    .unwrap()
                    .unwrap()
                    .reason
                    .as_deref(),
                Some(expected)
            );
            state.reason = Some(raw.into());
            std::fs::write(&path, toml::to_string(&state).unwrap()).unwrap();
            let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
            assert_eq!(loaded.reason.as_deref(), Some(expected));
        }
        let text = format!("{}\u{001b}\n{}", "x".repeat(509), "é".repeat(200));
        state.mark_detached(DetachReason::Error, text, 22, 0, None);
        let detail = state.reason.unwrap();
        assert_eq!(detail.len(), 511);
        assert!(!detail.contains(char::is_control));
    }

    #[tokio::test]
    async fn legacy_tenant_state_loads_without_quarantine_fields() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(
            dir.path().join("tenant.toml"),
            "version = 1\nid = 'acme'\ndbname = 'acme_db'\ndb_oid = 16500\n\
             phase = 'detached'\nattached_lsn = 10\nstart_lsn = 20\n\
             reason = 'fell 500 bytes behind'\n",
        )
        .await
        .unwrap();
        let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
        assert_eq!(loaded.phase, Phase::Detached);
        assert_eq!(loaded.reason.as_deref(), Some("fell 500 bytes behind"));
        assert_eq!(loaded.reason_class, None);
        assert_eq!(loaded.detached_at, None);
        assert!(!loaded.quarantined);
        assert_eq!(loaded.eviction_count, 0);
        assert_eq!(loaded.next_retry_at, None);
    }

    #[tokio::test]
    async fn eviction_and_operator_detach_persist_distinct_states() {
        let dir = tempfile::tempdir().unwrap();
        let backoff = EvictionBackoff::from_secs(Some(30), Some(120)).unwrap();
        let mut s = TenantState::new("acme", "acme_db", 16500);
        s.mark_detached(
            DetachReason::Lag,
            "fell behind".into(),
            1_700_000_000,
            0,
            backoff,
        );
        s.store(dir.path()).await.unwrap();
        let loaded = TenantState::load(dir.path()).await.unwrap().unwrap();
        assert_eq!(loaded, s);
        assert!(loaded.quarantined);
        assert_eq!(loaded.reason_class, Some(DetachReason::Lag));
        assert_eq!(loaded.detached_at, Some(1_700_000_000));
        assert_eq!(loaded.eviction_count, 1);
        assert_eq!(loaded.next_retry_at, Some(1_700_000_030));

        s.mark_detached(
            DetachReason::Operator,
            "detached by operator".into(),
            1_700_000_100,
            0,
            backoff,
        );
        assert!(!s.quarantined);
        assert_eq!(s.reason_class, Some(DetachReason::Operator));
        assert_eq!(s.eviction_count, 0);
        assert_eq!(s.next_retry_at, None);

        s.eviction_count = 2;
        s.clear_detach();
        assert_eq!(s.reason, None);
        assert_eq!(s.reason_class, None);
        assert_eq!(s.detached_at, None);
        assert!(!s.quarantined);
        assert_eq!(s.next_retry_at, None);
        assert_eq!(s.eviction_count, 2);
    }

    #[test]
    fn backoff_config_defaults_off_and_parses_when_set() {
        let off = TenantsConfig::from_table(&root("[tenants]\n"))
            .unwrap()
            .unwrap();
        assert_eq!(off.retry_backoff, None);

        let on = TenantsConfig::from_table(&root(
            "[tenants]\nretry_initial_backoff_secs = 15\nretry_max_backoff_secs = 300\n",
        ))
        .unwrap()
        .unwrap();
        assert_eq!(
            on.retry_backoff,
            Some(EvictionBackoff {
                initial: Duration::from_secs(15),
                max: Duration::from_secs(300),
            })
        );

        assert!(
            TenantsConfig::from_table(&root("[tenants]\nretry_max_backoff_secs = 300\n")).is_err()
        );
    }

    #[test]
    fn identity_comparison_does_not_touch_filesystem_or_policy() {
        let dir = tempfile::tempdir().unwrap();
        let not_a_dir = dir.path().join("replaced-with-file");
        std::fs::write(&not_a_dir, "not a dir").unwrap();

        let make_root = |cred_dir: &Path, token_file: &str| {
            root(&format!(
                r#"
[source]
host = "pg"
dbname = "postgres"
[tenants]
[snowflake_policy]
credential_dir = {:?}
[tenant.acme]
dbname = "acme_db"
[tenant.acme.destination]
kind = "snowflake"
[tenant.acme.snowflake]
account_url = "https://acme-test.snowflakecomputing.com"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "ACME_DB"
[tenant.acme.snowflake.auth]
method = "oauth"
token_file = {:?}
[tenant.acme.snowflake.state]
directory = "/var/lib/walshadow/snowflake/acme"
max_bytes = 10737418240
[tenant.acme.snowflake.stage]
bucket = "replication"
prefix = "acme/"
region = "us-east-1"
name = "ACME_DB.INTERNAL.LOAD_STAGE"
"#,
                cred_dir.to_str().unwrap(),
                token_file,
            ))
        };

        let old_root = make_root(&not_a_dir, "/nonexistent/old/acme.tok");
        let next_root = make_root(dir.path(), "/nonexistent/new/acme.tok");
        let old = TenantsConfig::from_table(&old_root)
            .unwrap()
            .unwrap()
            .get("acme")
            .unwrap()
            .clone();
        let next = TenantsConfig::from_table(&next_root)
            .unwrap()
            .unwrap()
            .get("acme")
            .unwrap()
            .clone();
        assert!(
            !old.identity_differs_across(&next, &old_root, &next_root)
                .unwrap()
        );
        let mut reformatted = next.clone();
        reformatted.body["snowflake"]["account_url"] =
            "https://ACME-TEST.snowflakecomputing.com:443/".into();
        assert!(!old.identity_differs(&reformatted, &old_root).unwrap());
        reformatted.body["snowflake"]["account_url"] =
            "https://acme-test.snowflakecomputing.com:8443/".into();
        assert!(old.identity_differs(&reformatted, &old_root).unwrap());
    }
}
