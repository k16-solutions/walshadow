//! Destination-specific configuration. Credentials are referenced, never embedded.
use super::http::{AuthConfig, HttpConfig};
use super::{Keyed, serde_key};
use anyhow::{Result, bail, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationKind {
    #[default]
    #[serde(rename = "clickhouse")]
    ClickHouse,
    Snowflake,
}

#[derive(Debug, Clone)]
pub struct DestinationConfig {
    pub kind: DestinationKind,
    pub snowflake: Option<SnowflakeConfig>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeConfig {
    pub account_url: String,
    pub user: String,
    pub role: String,
    pub warehouse: String,
    pub database: String,
    #[serde(default = "internal_schema")]
    pub internal_schema: String,
    pub auth: Authentication,
    pub state: StateConfig,
    pub stage: StageConfig,
    #[serde(default)]
    pub schema_mapping: BTreeMap<String, String>,
    #[serde(default = "channels")]
    pub channels_per_table: usize,
    #[serde(default = "concurrency")]
    pub max_in_flight: usize,
    #[serde(default = "row_budget")]
    pub batch_rows: usize,
    #[serde(default = "byte_budget")]
    pub batch_bytes: usize,
    #[serde(default = "flush_interval")]
    pub flush_interval_ms: u64,
    #[serde(default = "merge_interval")]
    pub merge_interval_ms: u64,
    /// Relations set up, prepared or published concurrently. These phases
    /// are metadata round trips, not warehouse work, so they scale past
    /// `max_in_flight`.
    #[serde(default = "metadata_concurrency")]
    pub metadata_concurrency: usize,
    /// Tables whose MERGE may run at once; bounds warehouse concurrency
    #[serde(default = "merge_concurrency")]
    pub merge_concurrency: usize,
    /// How long one SQL statement may run before delivery stops. A MERGE or
    /// COPY over a large backlog can take far longer than a status poll
    #[serde(default = "statement_timeout")]
    pub statement_timeout_secs: u64,
    /// When a live batch counts as delivered for the source slot
    #[serde(default)]
    pub ack_after: AckAfter,
    /// Submit every SQL statement asynchronously and poll for its result.
    /// By default reads and idempotent DDL run synchronously: Snowflake
    /// answers one that finishes within 45 seconds in the submission itself.
    /// COPY, MERGE transactions and view switches are always asynchronous.
    /// Set this where a proxy or gateway between the daemon and Snowflake
    /// drops a request held that long
    #[serde(default)]
    pub sql_async: bool,
    /// Table type of landing tables created from now on
    #[serde(default)]
    pub landing_tables: LandingTables,
}

/// Landing tables hold each batch between ingestion and its MERGE, then are
/// emptied of applied batches. A `permanent` table keeps every deleted row
/// through Time Travel and seven days of Fail-safe; a `transient` one, made
/// with no Time Travel, keeps neither. Only tables created after the setting
/// takes effect get it: Snowflake cannot convert an existing table
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandingTables {
    #[default]
    Permanent,
    Transient,
}

/// Acknowledging at `outbox` lets the slot advance once a batch is fsynced
/// locally, so a Snowflake outage fills local disk (bounded by
/// `state.max_bytes`) instead of the primary's WAL. The state directory then
/// holds rows no other copy has: back it up. `apply` waits for the verified
/// apply receipt
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckAfter {
    #[default]
    Apply,
    Outbox,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
pub enum Authentication {
    Jwt {
        account: String,
        private_key_file: PathBuf,
        public_key_fingerprint: String,
    },
    Oauth {
        token_file: PathBuf,
    },
}
impl std::fmt::Debug for Authentication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Jwt { .. } => "Jwt([redacted])",
            Self::Oauth { .. } => "Oauth([redacted])",
        })
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StateConfig {
    pub directory: PathBuf,
    pub max_bytes: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StageConfig {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub name: String,
}

fn internal_schema() -> String {
    "WALSHADOW_INTERNAL".into()
}
fn channels() -> usize {
    8
}
fn concurrency() -> usize {
    16
}
fn row_budget() -> usize {
    50_000
}
fn byte_budget() -> usize {
    8 << 20
}
fn flush_interval() -> u64 {
    250
}
fn merge_interval() -> u64 {
    15_000
}
fn metadata_concurrency() -> usize {
    32
}
fn merge_concurrency() -> usize {
    4
}
fn statement_timeout() -> u64 {
    6 * 3600
}

/// Snowflake writes one source-shaped table per relation over one
/// connection. ClickHouse-only routing (explicit column mappings, named
/// instances, tees, partition `route`) has no Snowflake meaning, so refuse it
/// rather than ignore it. Partitions replicate each to its own table
pub fn check_snowflake_routing(cfg: &crate::emitter_config::EmitterConfig) -> Result<()> {
    if let Some(rel) = cfg
        .tables
        .keys()
        .chain(cfg.column_entries.iter().map(|e| &e.rel))
        .min_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)))
    {
        bail!(Keyed::new(
            format!("table.{}.{}.columns", rel.namespace, rel.name),
            "Snowflake explicit column mappings are not supported; use source-shaped tables",
        ));
    }
    ensure!(
        cfg.instances.is_empty(),
        Keyed::new(
            "ch.instances",
            "`[ch.instances]` needs a ClickHouse destination"
        )
    );
    if cfg.toast.uses_local() {
        let key = if cfg.toast.mode == crate::emitter_config::ToastMode::Local {
            "toast.mode"
        } else {
            "toast.new_mode"
        };
        bail!(Keyed::new(
            key,
            "`[toast]` local store needs a ClickHouse destination; Snowflake keeps TOAST \
             history in its state directory",
        ));
    }
    for (rel, _, rule) in &cfg.table_entries {
        ensure!(
            rule.target_instance.is_none(),
            Keyed::new(
                format!("table.{}.{}.target_instance", rel.namespace, rel.name),
                format!("{rel}: `target_instance` needs a ClickHouse destination"),
            )
        );
        ensure!(
            rule.tee.is_none(),
            Keyed::new(
                format!("table.{}.{}.tee", rel.namespace, rel.name),
                format!("{rel}: `tee` needs a ClickHouse destination"),
            )
        );
        ensure!(
            rule.route.is_none(),
            Keyed::new(
                format!("table.{}.{}.route", rel.namespace, rel.name),
                format!(
                    "{rel}: Snowflake replicates every partition to its own table; `route` is not \
                     supported"
                ),
            )
        );
    }
    Ok(())
}

impl DestinationConfig {
    pub fn parse(text: &str) -> Result<Self> {
        Self::from_table(&toml::from_str(text)?)
    }

    pub fn from_table(root: &toml::Table) -> Result<Self> {
        #[derive(Default, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Selection {
            #[serde(default)]
            kind: DestinationKind,
        }
        let selection: Selection = root
            .get("destination")
            .cloned()
            .map(|v| v.try_into())
            .transpose()
            .map_err(|e: toml::de::Error| {
                let msg = crate::toml_de::message(e);
                let key = serde_key(&msg)
                    .map_or_else(|| "destination".into(), |k| format!("destination.{k}"));
                Keyed::wrap(key, "[destination]", anyhow::Error::msg(msg))
            })?
            .unwrap_or_default();
        match selection.kind {
            DestinationKind::ClickHouse => {
                ensure!(
                    !root.contains_key("snowflake"),
                    Keyed::new(
                        "snowflake",
                        "[snowflake] requires explicit destination.kind = 'snowflake'",
                    )
                );
                Ok(Self {
                    kind: selection.kind,
                    snowflake: None,
                })
            }
            DestinationKind::Snowflake => {
                ensure!(
                    !root.contains_key("ch"),
                    Keyed::new(
                        "ch",
                        "[ch] cannot be combined with the Snowflake destination"
                    )
                );
                let config: SnowflakeConfig = root
                    .get("snowflake")
                    .ok_or_else(|| {
                        Keyed::new(
                            "destination.kind",
                            "Snowflake destination requires [snowflake]",
                        )
                    })?
                    .clone()
                    .try_into()
                    .map_err(|e: toml::de::Error| {
                        let msg = crate::toml_de::message(e);
                        let key = serde_key(&msg)
                            .map_or_else(|| "snowflake".into(), |k| format!("snowflake.{k}"));
                        Keyed::new(key, msg)
                    })?;
                config.validate()?;
                Ok(Self {
                    kind: selection.kind,
                    snowflake: Some(config),
                })
            }
        }
    }
}

impl SnowflakeConfig {
    pub fn validate(&self) -> Result<()> {
        let url = url::Url::parse(&self.account_url)
            .map_err(|e| Keyed::new("snowflake.account_url", e.to_string()))?;
        ensure!(
            url.scheme() == "https"
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && (url.path().is_empty() || url.path() == "/"),
            Keyed::new(
                "snowflake.account_url",
                "account_url must be a credential-free HTTPS origin",
            )
        );
        for (label, value) in [
            ("user", &self.user),
            ("role", &self.role),
            ("warehouse", &self.warehouse),
            ("database", &self.database),
            ("internal_schema", &self.internal_schema),
        ] {
            ensure!(
                !value.trim().is_empty() && !value.contains('\0') && value.len() <= 255,
                Keyed::new(
                    format!("snowflake.{label}"),
                    format!("invalid Snowflake {label}")
                )
            );
        }
        ensure!(
            !self.state.directory.as_os_str().is_empty(),
            Keyed::new(
                "snowflake.state.directory",
                "Snowflake state directory and positive max_bytes required",
            )
        );
        ensure!(
            self.state.max_bytes > 0,
            Keyed::new(
                "snowflake.state.max_bytes",
                "Snowflake state directory and positive max_bytes required",
            )
        );
        ensure!(
            self.channels_per_table > 0 && self.channels_per_table <= 2000,
            Keyed::new(
                "snowflake.channels_per_table",
                "channels_per_table must be 1..=2000",
            )
        );
        ensure!(
            (1..=256).contains(&self.metadata_concurrency),
            Keyed::new(
                "snowflake.metadata_concurrency",
                "metadata_concurrency must be 1..=256",
            )
        );
        ensure!(
            (1..=64).contains(&self.merge_concurrency),
            Keyed::new(
                "snowflake.merge_concurrency",
                "merge_concurrency must be 1..=64",
            )
        );
        ensure!(
            self.statement_timeout_secs >= 60,
            Keyed::new(
                "snowflake.statement_timeout_secs",
                "statement_timeout_secs must be at least 60",
            )
        );
        for (key, value) in [
            ("max_in_flight", self.max_in_flight as u64),
            ("batch_rows", self.batch_rows as u64),
            ("batch_bytes", self.batch_bytes as u64),
            ("flush_interval_ms", self.flush_interval_ms),
            ("merge_interval_ms", self.merge_interval_ms),
        ] {
            ensure!(
                value > 0,
                Keyed::new(
                    format!("snowflake.{key}"),
                    "Snowflake budgets and intervals must be positive",
                )
            );
        }
        for (key, value) in [
            ("stage.bucket", &self.stage.bucket),
            ("stage.region", &self.stage.region),
            ("stage.name", &self.stage.name),
        ] {
            ensure!(
                !value.is_empty(),
                Keyed::new(
                    format!("snowflake.{key}"),
                    "S3 stage bucket, region and name required",
                )
            );
        }
        super::sql::quote_qualified_ident(&self.stage.name)
            .map_err(|e| Keyed::new("snowflake.stage.name", e))?;
        ensure!(
            !self.stage.prefix.starts_with('/')
                && !self.stage.prefix.split('/').any(|v| v == ".." || v == ".")
                && !self.stage.prefix.contains(['\0', '\\']),
            Keyed::new("snowflake.stage.prefix", "invalid S3 stage prefix")
        );
        ensure!(
            !self.stage.prefix.is_empty(),
            Keyed::new(
                "snowflake.stage.prefix",
                "dedicated S3 stage prefix required"
            )
        );
        // The stage writer and the streaming endpoints apply these rules on
        // first use; a configuration they would refuse must not start
        super::stage::validate_config(&self.stage_writer_config())?;
        for (label, value) in [
            ("database", &self.database),
            ("internal_schema", &self.internal_schema),
        ] {
            ensure!(
                value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                Keyed::new(
                    format!("snowflake.{label}"),
                    format!(
                        "Snowflake {label} must be ASCII letters, digits and underscores: Snowpipe \
                         Streaming addresses it by name"
                    ),
                )
            );
        }
        for (source, target) in &self.schema_mapping {
            let key = if source.is_empty() {
                "snowflake.schema_mapping".into()
            } else {
                format!("snowflake.schema_mapping.{source}")
            };
            ensure!(
                !source.is_empty()
                    && !target.is_empty()
                    && target != &self.internal_schema
                    && !source.contains('\0')
                    && !target.contains('\0'),
                Keyed::new(key, "invalid schema mapping")
            );
        }
        match &self.auth {
            Authentication::Jwt {
                account,
                private_key_file,
                public_key_fingerprint,
            } => {
                ensure!(
                    !account.is_empty(),
                    Keyed::new(
                        "snowflake.auth.account",
                        "JWT account, key file and SHA256 fingerprint required",
                    )
                );
                ensure!(
                    !private_key_file.as_os_str().is_empty(),
                    Keyed::new(
                        "snowflake.auth.private_key_file",
                        "JWT account, key file and SHA256 fingerprint required",
                    )
                );
                ensure!(
                    public_key_fingerprint.starts_with("SHA256:"),
                    Keyed::new(
                        "snowflake.auth.public_key_fingerprint",
                        "JWT account, key file and SHA256 fingerprint required",
                    )
                );
            }
            Authentication::Oauth { token_file } => ensure!(
                !token_file.as_os_str().is_empty(),
                Keyed::new("snowflake.auth.token_file", "OAuth token_file required")
            ),
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> String {
        let mapping = serde_json::to_string(&self.schema_mapping).expect("serializable mapping");
        let fields = [
            &self.account_url,
            &self.database,
            &self.internal_schema,
            &mapping,
            &self.stage.bucket,
            &self.stage.prefix,
            &self.stage.name,
        ];
        let mut hash = Sha256::new();
        for field in fields {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        hex::encode(hash.finalize())
    }

    /// S3 stage settings as the Parquet stage writer takes them
    pub fn stage_writer_config(&self) -> super::stage::StageConfig {
        super::stage::StageConfig {
            bucket: self.stage.bucket.clone(),
            prefix: self.stage.prefix.trim_end_matches('/').to_owned(),
            region: self.stage.region.clone(),
            stage_name: self.stage.name.clone(),
            max_file_bytes: 128 << 20,
        }
    }

    pub fn http_config(&self) -> Result<HttpConfig> {
        let auth = match &self.auth {
            Authentication::Jwt {
                account,
                private_key_file,
                public_key_fingerprint,
            } => AuthConfig::JwtKeyFile {
                account: account.clone(),
                user: self.user.clone(),
                private_key_path: private_key_file.clone(),
                public_key_fingerprint: public_key_fingerprint.clone(),
            },
            Authentication::Oauth { token_file } => AuthConfig::OAuthTokenFile {
                path: token_file.clone(),
            },
        };
        Ok(HttpConfig {
            account_url: url::Url::parse(&self.account_url)?,
            auth,
            user_agent: format!("walshadow/{}", env!("CARGO_PKG_VERSION")),
            database: Some(self.database.clone()),
            schema: Some(self.internal_schema.clone()),
            warehouse: Some(self.warehouse.clone()),
            role: Some(self.role.clone()),
            statement_timeout: std::time::Duration::from_secs(self.statement_timeout_secs),
            sql_async: self.sql_async,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SNOWFLAKE: &str = r#"
[destination]
kind = "snowflake"
[snowflake]
account_url = "https://acme-test.snowflakecomputing.com"
user = "REPLICATOR"
role = "REPLICATION"
warehouse = "INGEST"
database = "REPLICA"
[snowflake.auth]
method = "oauth"
token_file = "/run/secrets/snowflake"
[snowflake.state]
directory = "/var/lib/walshadow/snowflake"
max_bytes = 10737418240
[snowflake.stage]
bucket = "replication"
prefix = "walshadow/"
region = "us-east-1"
name = "REPLICA.INTERNAL.LOAD_STAGE"
"#;

    /// Each of these used to load, pass preflight, and stop delivery at the
    /// first staged batch or the first streaming append
    #[test]
    fn rejects_settings_staging_or_streaming_would_refuse_later() {
        let accepted = DestinationConfig::parse(SNOWFLAKE).unwrap();
        let stage = accepted.snowflake.unwrap().stage_writer_config();
        assert_eq!(stage.prefix, "walshadow");
        for (from, to) in [
            ("bucket = \"replication\"", "bucket = \"Replication\""),
            ("region = \"us-east-1\"", "region = \"US East\""),
            (
                "prefix = \"walshadow/\"",
                "prefix = \"walshadow/replica.db\"",
            ),
            ("LOAD_STAGE", "LOAD-STAGE"),
            ("database = \"REPLICA\"", "database = \"REPLICA-DB\""),
            (
                "database = \"REPLICA\"",
                "database = \"REPLICA\"\ninternal_schema = \"WALSHADOW INTERNAL\"",
            ),
        ] {
            let config = SNOWFLAKE.replace(from, to);
            assert_ne!(config, SNOWFLAKE, "{from} not found");
            assert!(DestinationConfig::parse(&config).is_err(), "accepted {to}");
        }
        assert_eq!(
            DestinationConfig::parse(SNOWFLAKE)
                .unwrap()
                .snowflake
                .unwrap()
                .landing_tables,
            LandingTables::Permanent
        );
        for (from, to) in [
            (
                "prefix = \"walshadow/\"",
                "prefix = \"walshadow/replica_db/\"",
            ),
            (
                "database = \"REPLICA\"",
                "database = \"replica_2\"\ninternal_schema = \"WS_INTERNAL\"",
            ),
        ] {
            assert!(
                DestinationConfig::parse(&SNOWFLAKE.replace(from, to)).is_ok(),
                "refused {to}"
            );
        }
    }

    #[test]
    fn transport_and_landing_settings_default_to_the_safe_choice() {
        let defaults = DestinationConfig::parse(SNOWFLAKE)
            .unwrap()
            .snowflake
            .unwrap();
        assert!(!defaults.sql_async);
        assert!(!defaults.http_config().unwrap().sql_async);
        assert_eq!(defaults.landing_tables, LandingTables::Permanent);
        let set = DestinationConfig::parse(&SNOWFLAKE.replace(
            "database = \"REPLICA\"",
            "database = \"REPLICA\"\nsql_async = true\nlanding_tables = \"transient\"",
        ))
        .unwrap()
        .snowflake
        .unwrap();
        assert!(set.http_config().unwrap().sql_async);
        assert_eq!(set.landing_tables, LandingTables::Transient);
        // Neither is bound to durable state: switching needs no fresh state
        assert_eq!(set.fingerprint(), defaults.fingerprint());
        assert!(
            DestinationConfig::parse(&SNOWFLAKE.replace(
                "database = \"REPLICA\"",
                "database = \"REPLICA\"\nlanding_tables = \"temporary\"",
            ))
            .is_err()
        );
    }
}
