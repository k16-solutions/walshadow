//! Destination-specific configuration. Credentials are referenced, never embedded.
use super::http::{AuthConfig, HttpConfig, match_allowed_host_suffix};
use super::{Keyed, credential, serde_key};
use anyhow::{Result, bail, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SnowflakePolicy {
    #[serde(default)]
    pub allowed_host_suffixes: Vec<String>,
    #[serde(default)]
    pub credential_dir: Option<PathBuf>,
}

impl SnowflakePolicy {
    pub fn from_table(root: &toml::Table) -> Result<Self> {
        Ok(DestinationValidator::new(root)?.policy)
    }

    fn parse(root: &toml::Table) -> Result<Self> {
        let Some(value) = root.get("snowflake_policy") else {
            return Ok(Self::default());
        };
        let policy: Self = value.clone().try_into().map_err(|e: toml::de::Error| {
            let msg = crate::toml_de::message(e);
            let key = serde_key(&msg).map_or_else(
                || "snowflake_policy".into(),
                |k| format!("snowflake_policy.{k}"),
            );
            Keyed::wrap(key, "[snowflake_policy]", anyhow::Error::msg(msg))
        })?;
        for suffix in &policy.allowed_host_suffixes {
            validate_host_suffix(suffix).map_err(|e| {
                Keyed::new("snowflake_policy.allowed_host_suffixes", format!("{e:#}"))
            })?;
        }
        Ok(policy)
    }

    fn open_directory(&self) -> Result<Option<std::fs::File>> {
        let Some(dir) = &self.credential_dir else {
            return Ok(None);
        };
        credential::directory(dir)
            .map_err(|e| Keyed::new("snowflake_policy.credential_dir", format!("{e:#}")).into())
    }
}

pub(crate) struct DestinationValidator {
    policy: SnowflakePolicy,
    directory: Option<std::fs::File>,
}

impl DestinationValidator {
    pub(crate) fn new(root: &toml::Table) -> Result<Self> {
        let policy = SnowflakePolicy::parse(root)?;
        let directory = policy.open_directory()?;
        Ok(Self { policy, directory })
    }

    pub(crate) fn destination(&self, root: &toml::Table) -> Result<DestinationConfig> {
        let mut dest = DestinationConfig::parse_table(root)?;
        if let Some(config) = &mut dest.snowflake {
            config.policy = self.policy.clone();
            config.validate_with_directory(self.directory.as_ref())?;
        }
        Ok(dest)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationKind {
    #[default]
    #[serde(rename = "clickhouse")]
    ClickHouse,
    Snowflake,
}

impl DestinationKind {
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
        Ok(selection.kind)
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::ClickHouse => "clickhouse",
            Self::Snowflake => "snowflake",
        }
    }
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
    #[serde(default)]
    pub primary_role_only: bool,
    /// Table type of landing tables created from now on
    #[serde(default)]
    pub landing_tables: LandingTables,
    #[serde(skip)]
    pub policy: SnowflakePolicy,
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
        public_key_fingerprint: Option<String>,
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
    pub run_prefix: Option<String>,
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
        DestinationValidator::new(root)?.destination(root)
    }

    pub async fn from_table_async(root: &toml::Table) -> Result<Self> {
        let root = root.clone();
        tokio::task::spawn_blocking(move || Self::from_table(&root)).await?
    }

    pub fn snowflake_fingerprint(root: &toml::Table) -> Result<Option<String>> {
        Ok(Self::parse_table(root)?
            .snowflake
            .map(|config| config.fingerprint()))
    }

    fn parse_table(root: &toml::Table) -> Result<Self> {
        let kind = DestinationKind::from_table(root)?;
        match kind {
            DestinationKind::ClickHouse => {
                ensure!(
                    !root.contains_key("snowflake"),
                    Keyed::new(
                        "snowflake",
                        "[snowflake] requires explicit destination.kind = 'snowflake'",
                    )
                );
                Ok(Self {
                    kind,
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
                Ok(Self {
                    kind,
                    snowflake: Some(config),
                })
            }
        }
    }
}

impl SnowflakeConfig {
    pub fn validate(&self) -> Result<()> {
        self.validate_with_directory(self.policy.open_directory()?.as_ref())
    }

    fn validate_with_directory(&self, directory: Option<&std::fs::File>) -> Result<()> {
        let url = url::Url::parse(&self.account_url)
            .map_err(|e| Keyed::new("snowflake.account_url", e.to_string()))?;
        let Some(host) = url.host() else {
            bail!(Keyed::new(
                "snowflake.account_url",
                "account_url must be a credential-free HTTPS origin",
            ));
        };
        ensure!(
            url.scheme() == "https"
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
        validate_account_host(host, &self.policy.allowed_host_suffixes)
            .map_err(|e| Keyed::new("snowflake.account_url", format!("{e:#}")))?;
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
        let (cred_key, cred_path) = match &self.auth {
            Authentication::Jwt {
                account,
                private_key_file,
                public_key_fingerprint,
            } => {
                ensure!(
                    !account.is_empty(),
                    Keyed::new(
                        "snowflake.auth.account",
                        "JWT account and key file required"
                    )
                );
                ensure!(
                    !private_key_file.as_os_str().is_empty(),
                    Keyed::new(
                        "snowflake.auth.private_key_file",
                        "JWT account and key file required",
                    )
                );
                if let Some(fingerprint) = public_key_fingerprint {
                    ensure!(
                        fingerprint.starts_with("SHA256:"),
                        Keyed::new(
                            "snowflake.auth.public_key_fingerprint",
                            "JWT public_key_fingerprint must start with SHA256:",
                        )
                    );
                }
                ("snowflake.auth.private_key_file", private_key_file)
            }
            Authentication::Oauth { token_file } => {
                ensure!(
                    !token_file.as_os_str().is_empty(),
                    Keyed::new("snowflake.auth.token_file", "OAuth token_file required")
                );
                ("snowflake.auth.token_file", token_file)
            }
        };
        if let Some(dir) = &self.policy.credential_dir {
            credential::resolve(cred_path, dir, directory).map_err(|e| {
                Keyed::wrap(cred_key, format!("{cred_key} {}", cred_path.display()), e)
            })?;
        }
        Ok(())
    }

    pub(crate) fn account_origin(&self) -> String {
        url::Url::parse(&self.account_url).map_or_else(
            |_| self.account_url.clone(),
            |url| url.origin().ascii_serialization(),
        )
    }

    pub fn fingerprint(&self) -> String {
        self.fingerprint_for(&self.account_origin())
    }

    pub(super) fn legacy_fingerprints(&self) -> Vec<String> {
        let origin = self.account_origin();
        let mut urls = vec![self.account_url.clone(), format!("{origin}/")];
        if url::Url::parse(&origin).is_ok_and(|u| u.port().is_none()) {
            urls.extend([format!("{origin}:443"), format!("{origin}:443/")]);
        }
        urls.iter().map(|url| self.fingerprint_for(url)).collect()
    }

    fn fingerprint_for(&self, account_url: &str) -> String {
        let mapping = serde_json::to_string(&self.schema_mapping).expect("serializable mapping");
        let fields = [
            account_url,
            &self.database,
            &self.internal_schema,
            &mapping,
            &self.stage.bucket,
            &self.stage.prefix,
            &self.stage.name,
        ];
        let mut hash = Sha256::new();
        for field in fields.into_iter().chain(self.stage.run_prefix.as_deref()) {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        if self.primary_role_only {
            hash.update(b"primary_role_only");
        }
        hex::encode(hash.finalize())
    }

    /// S3 stage settings as the Parquet stage writer takes them
    pub fn stage_writer_config(&self) -> super::stage::StageConfig {
        super::stage::StageConfig {
            bucket: self.stage.bucket.clone(),
            prefix: self.stage.prefix.trim_end_matches('/').to_owned(),
            run_prefix: self.stage.run_prefix.clone(),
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
            primary_role_only: self.primary_role_only,
            run_prefix: self.stage.run_prefix.clone(),
            credential_dir: self.policy.credential_dir.clone(),
            allowed_host_suffixes: self.policy.allowed_host_suffixes.clone(),
        })
    }
}

fn validate_host_suffix(suffix: &str) -> Result<()> {
    let lower = suffix.to_ascii_lowercase();
    ensure!(
        lower.len() <= 253
            && psl::domain_str(&lower).is_some()
            && !matches!(lower.as_str(), "amazonaws.com" | "amazonaws.com.cn")
            && lower.parse::<std::net::IpAddr>().is_err()
            && lower.split('.').all(is_valid_dns_label),
        "[snowflake_policy] invalid allowed_host_suffixes entry {suffix:?}, use a privately controlled domain below the public suffix"
    );
    Ok(())
}

fn is_valid_dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn validate_account_host(host: url::Host<&str>, allowed_suffixes: &[String]) -> Result<()> {
    let domain = match host {
        url::Host::Domain(domain) => domain,
        url::Host::Ipv4(ip) => {
            bail!("Snowflake account_url host {ip} is an IP address; use an allowed hostname")
        }
        url::Host::Ipv6(ip) => {
            bail!("Snowflake account_url host [{ip}] is an IP address; use an allowed hostname")
        }
    };
    ensure!(
        match_allowed_host_suffix(domain, allowed_suffixes).is_some(),
        "Snowflake account_url host {domain:?} is not under an allowed host suffix"
    );
    Ok(())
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

    #[test]
    fn stage_run_prefix_binds_state_without_moving_the_external_stage() {
        let parsed = |input: &str| DestinationConfig::parse(input).unwrap().snowflake.unwrap();
        let default = parsed(SNOWFLAKE);
        assert_eq!(
            default.fingerprint(),
            "8974f7fd7d81e263263cb1dd5fa0fbf13b219a46c77fa19014fc1a24cabdb094"
        );
        let run = parsed(&format!(r#"{SNOWFLAKE}run_prefix = "trial_a""#));
        let next = parsed(&format!(r#"{SNOWFLAKE}run_prefix = "trial_b""#));
        assert_ne!(default.fingerprint(), run.fingerprint());
        assert_ne!(run.fingerprint(), next.fingerprint());
        assert_eq!(
            run.http_config().unwrap().run_prefix.as_deref(),
            Some("trial_a")
        );
        let writer = run.stage_writer_config();
        assert_eq!(writer.prefix, "walshadow");
        assert_eq!(writer.run_prefix.as_deref(), Some("trial_a"));
        for prefix in ["", ".", "..", "run/path", "/absolute", "a%2fb", "a b", "a'"] {
            let input = format!(r#"{SNOWFLAKE}run_prefix = "{prefix}""#);
            assert!(DestinationConfig::parse(&input).is_err(), "{prefix:?}");
        }
    }

    #[test]
    fn normalized_origin_keeps_legacy_state_and_pending_batches() {
        use crate::snowflake::state::{DurableBatch, StateIdentity, StateStore};

        let cfg = DestinationConfig::parse(SNOWFLAKE)
            .unwrap()
            .snowflake
            .unwrap();
        let mut invalid = cfg.clone();
        invalid.account_url = "bad origin".into();
        assert_eq!(invalid.fingerprint(), invalid.fingerprint_for("bad origin"));
        assert!(invalid.validate().is_err());
        let origin = &cfg.account_url;
        let batch = DurableBatch {
            id: "pending".into(),
            channel: "wal".into(),
            sequence: 1,
            expected_rows: 1,
            payload: b"queued".to_vec(),
        };
        for url in [
            format!("{origin}/"),
            format!("{origin}:443"),
            format!("{origin}:443/"),
            format!("{}:443/", origin.to_ascii_uppercase()),
        ] {
            let mut old = cfg.clone();
            old.account_url = url.clone();
            assert_eq!(old.fingerprint(), cfg.fingerprint());
            let dir = tempfile::tempdir().unwrap();
            let identity = |fp| StateIdentity {
                source_system_id: 42,
                destination_fingerprint: fp,
            };
            let legacy = identity(old.fingerprint_for(&url));
            StateStore::open(dir.path(), legacy, 1024)
                .unwrap()
                .enqueue(&batch)
                .unwrap();
            let reopen = |config: &SnowflakeConfig, source_system_id| {
                StateStore::open_with_legacy(
                    dir.path(),
                    StateIdentity {
                        source_system_id,
                        destination_fingerprint: config.fingerprint(),
                    },
                    1024,
                    &config.legacy_fingerprints(),
                    Some("original"),
                )
            };
            assert!(reopen(&old, 99).is_err());
            let mut other = old.clone();
            other.account_url = format!("{origin}:8443");
            assert!(reopen(&other, 42).is_err());
            other = old.clone();
            other.database = "OTHER_DB".into();
            assert!(reopen(&other, 42).is_err());
            let unchanged = if url == url.to_ascii_lowercase() {
                &cfg
            } else {
                &old
            };
            drop(reopen(unchanged, 42).unwrap());
            let state = StateStore::open(dir.path(), identity(cfg.fingerprint()), 1024).unwrap();
            assert_eq!(
                state.get_metadata("source-database").unwrap().unwrap(),
                b"original"
            );
            assert_eq!(
                state.pending().unwrap().as_slice(),
                std::slice::from_ref(&batch)
            );
        }
    }

    #[tokio::test]
    async fn wrong_source_database_leaves_legacy_ownership_intact() {
        use crate::snowflake::runtime::SnowflakeRuntime;
        use crate::snowflake::state::{StateIdentity, StateStore};

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = DestinationConfig::parse(SNOWFLAKE)
            .unwrap()
            .snowflake
            .unwrap();
        cfg.state.directory = dir.path().to_owned();
        cfg.auth = Authentication::Oauth {
            token_file: dir.path().join("unused"),
        };
        let legacy = StateIdentity {
            source_system_id: 42,
            destination_fingerprint: cfg.fingerprint_for(&format!("{}:443/", cfg.account_url)),
        };
        StateStore::open(dir.path(), legacy.clone(), 1024)
            .unwrap()
            .put_metadata("source-database", b"original")
            .unwrap();
        let err = SnowflakeRuntime::open(cfg.clone(), 42, "different", "acme")
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("conflicting durable metadata"),
            "{err}"
        );
        let original = StateStore::open(dir.path(), legacy, 1024).unwrap();
        assert_eq!(
            original.get_metadata("source-database").unwrap().unwrap(),
            b"original"
        );
        drop(original);
        let err = SnowflakeRuntime::open(cfg, 42, "original", "acme")
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("token_file"), "{err:#}");
    }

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
    fn primary_role_only_is_opt_in_and_bound_to_durable_state() {
        let parse = |extra: &str| {
            DestinationConfig::parse(
                &SNOWFLAKE.replace("[snowflake]", &format!("[snowflake]\n{extra}")),
            )
            .unwrap()
            .snowflake
            .unwrap()
        };
        let default = parse("");
        assert!(!default.http_config().unwrap().primary_role_only);
        assert_eq!(default, parse("primary_role_only = false"));
        let restricted = parse("primary_role_only = true");
        assert!(restricted.http_config().unwrap().primary_role_only);
        assert_ne!(default.fingerprint(), restricted.fingerprint());
    }

    #[test]
    fn primary_role_only_rejects_a_pending_batch_from_the_other_mode() {
        use crate::snowflake::state::{DurableBatch, StateIdentity, StateStore};

        let dir = tempfile::tempdir().unwrap();
        let mut config = DestinationConfig::parse(SNOWFLAKE)
            .unwrap()
            .snowflake
            .unwrap();
        let open = |config: &SnowflakeConfig| {
            StateStore::open(
                dir.path(),
                StateIdentity {
                    source_system_id: 42,
                    destination_fingerprint: config.fingerprint(),
                },
                config.state.max_bytes,
            )
        };
        let batch = DurableBatch {
            id: "batch1".into(),
            channel: "wal".into(),
            sequence: 1,
            expected_rows: 1,
            payload: vec![42],
        };
        open(&config).unwrap().enqueue(&batch).unwrap();
        config.primary_role_only = true;
        let error = open(&config).err().unwrap();
        assert!(error.to_string().contains("ownership identity mismatch"));
        config.primary_role_only = false;
        assert_eq!(open(&config).unwrap().pending().unwrap(), vec![batch]);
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

    #[test]
    fn account_url_host_allowlist_enforces_dns_labels_and_rejects_ips() {
        let with_url = |url: &str, policy: &str| {
            format!(
                "{policy}\n{}",
                SNOWFLAKE.replace("https://acme-test.snowflakecomputing.com", url)
            )
        };

        for ok_url in [
            "https://acme-test.snowflakecomputing.com",
            "https://acme-test_team.snowflakecomputing.com",
            "https://acme.privatelink.snowflakecomputing.com",
            "https://acme.cn-northwest-1.snowflakecomputing.cn",
            "https://ACME-TEST.SNOWFLAKECOMPUTING.COM",
            "https://acme-test.snowflakecomputing.com:443/",
        ] {
            assert!(
                DestinationConfig::parse(&with_url(ok_url, "")).is_ok(),
                "rejected valid url {ok_url}"
            );
        }

        assert!(DestinationConfig::parse(&with_url("mailto:user@example.com", "")).is_err());

        for (bad_url, expected_host) in [
            ("https://snowflakecomputing.com", "snowflakecomputing.com"),
            ("https://snowflakecomputing.cn", "snowflakecomputing.cn"),
            ("https://evil.example.com", "evil.example.com"),
            (
                "https://snowflakecomputing.com.evil.net",
                "snowflakecomputing.com.evil.net",
            ),
            (
                "https://x.snowflakecomputing.com.example.net",
                "x.snowflakecomputing.com.example.net",
            ),
            (
                "https://evilsnowflakecomputing.com",
                "evilsnowflakecomputing.com",
            ),
            (
                "https://acme.snowflakecomputing.com.",
                "acme.snowflakecomputing.com.",
            ),
            ("https://127.0.0.1", "127.0.0.1"),
            ("https://[::1]", "[::1]"),
            ("https://[2001:db8::1]", "[2001:db8::1]"),
        ] {
            let err = format!(
                "{:#}",
                DestinationConfig::parse(&with_url(bad_url, "")).unwrap_err()
            );
            assert!(err.contains(expected_host), "{bad_url}: {err}");
        }

        let policy = "[snowflake_policy]\nallowed_host_suffixes = [\"snowflake-proxy.example.internal\", \"CUSTOM.CORP\"]\n";
        for ok_url in [
            "https://acct.snowflake-proxy.example.internal",
            "https://ACCT.CUSTOM.CORP",
            "https://acme-test.snowflakecomputing.com",
            "https://acme.cn-northwest-1.snowflakecomputing.cn",
        ] {
            assert!(
                DestinationConfig::parse(&with_url(ok_url, policy)).is_ok(),
                "rejected allowed suffix url {ok_url}"
            );
        }
        for bad_url in [
            "https://snowflake-proxy.example.internal",
            "https://CUSTOM.CORP",
            "https://snowflake-proxy.example.internal.evil.net",
            "https://evilsnowflake-proxy.example.internal",
            "https://10.0.0.1",
        ] {
            assert!(
                DestinationConfig::parse(&with_url(bad_url, policy)).is_err(),
                "accepted disallowed url {bad_url}"
            );
        }

        for bad_suffix in [
            "",
            ".snowflake-proxy.example.internal",
            "snowflake-proxy.example.internal.",
            "com",
            "co.uk",
            "GITHUB.IO",
            "amazonaws.COM",
            "amazonaws.com.cn",
            "s3.amazonaws.com",
            "cloudfront.net",
            "*.snowflake-proxy.example.internal",
            "127.0.0.1",
            "a..b",
            "-bad.internal",
        ] {
            let cfg = with_url(
                "https://acme-test.snowflakecomputing.com",
                &format!("[snowflake_policy]\nallowed_host_suffixes = [\"{bad_suffix}\"]\n"),
            );
            assert!(SnowflakePolicy::from_table(&cfg.parse().unwrap()).is_err());
            assert!(
                DestinationConfig::parse(&cfg).is_err(),
                "accepted bad suffix {bad_suffix:?}"
            );
        }

        for misplaced in [
            "allowed_host_suffixes = [\"snowflake-proxy.example.internal\"]",
            "credential_dir = \"/run/secrets\"",
        ] {
            let cfg = SNOWFLAKE.replace(
                "database = \"REPLICA\"",
                &format!("database = \"REPLICA\"\n{misplaced}"),
            );
            assert!(
                DestinationConfig::parse(&cfg).is_err(),
                "accepted misplaced {misplaced}"
            );
        }
        assert!(
            DestinationConfig::parse(&format!(
                "[snowflake_policy]\nunknown_key = true\n{SNOWFLAKE}"
            ))
            .is_err()
        );
    }

    #[test]
    fn credential_dir_checks_existing_links_without_requiring_files() {
        let root = tempfile::tempdir().unwrap();
        let allowed = root.path().join("secrets");
        let nested = allowed.join("nested");
        let sibling = root.path().join("secrets-evil");
        let outside = root.path().join("outside");
        for dir in [&allowed, &nested, &sibling, &outside] {
            std::fs::create_dir_all(dir).unwrap();
        }

        let inside_tok = allowed.join("oauth.tok");
        let nested_key = nested.join("key.p8");
        let missing_inside = allowed.join("late-mounted.tok");
        let curdir_inside = allowed.join(".").join("late-mounted.tok");
        let sibling_tok = sibling.join("tok");
        let outside_secret = outside.join("secret");
        std::fs::write(&inside_tok, "tok\n").unwrap();
        std::fs::write(&nested_key, "key\n").unwrap();
        std::fs::write(&sibling_tok, "SIBLING_SECRET_CONTENT\n").unwrap();
        std::fs::write(&outside_secret, "OUTSIDE_SECRET_CONTENT\n").unwrap();

        let policy = format!(
            "[snowflake_policy]\ncredential_dir = {:?}\n",
            allowed.to_str().unwrap()
        );
        let oauth_cfg = |path: &std::path::Path| {
            format!(
                "{policy}{}",
                SNOWFLAKE.replace("/run/secrets/snowflake", path.to_str().unwrap())
            )
        };
        let jwt_cfg = |path: &std::path::Path| {
            format!(
                "{policy}{}",
                SNOWFLAKE.replace(
                    "method = \"oauth\"\ntoken_file = \"/run/secrets/snowflake\"",
                    &format!(
                        "method = \"jwt\"\naccount = \"ACME\"\nprivate_key_file = {:?}\npublic_key_fingerprint = \"SHA256:abc\"",
                        path.to_str().unwrap()
                    )
                )
            )
        };

        let parsed = DestinationConfig::parse(&oauth_cfg(&inside_tok))
            .unwrap()
            .snowflake
            .unwrap();
        let http = parsed.http_config().unwrap();
        assert_eq!(http.credential_dir, Some(allowed.clone()));
        assert!(http.allowed_host_suffixes.is_empty());
        assert!(DestinationConfig::parse(&oauth_cfg(&missing_inside)).is_ok());
        assert!(DestinationConfig::parse(&oauth_cfg(&curdir_inside)).is_ok());
        assert!(DestinationConfig::parse(&jwt_cfg(&nested_key)).is_ok());
        assert!(DestinationConfig::parse(&jwt_cfg(&missing_inside)).is_ok());

        let missing_dir = root.path().join("not-yet-mounted").join("secrets");
        let missing_dir_cfg = format!(
            "[snowflake_policy]\ncredential_dir = {:?}\n{}",
            missing_dir.to_str().unwrap(),
            SNOWFLAKE.replace(
                "/run/secrets/snowflake",
                missing_dir.join("acme.tok").to_str().unwrap()
            )
        );
        assert!(DestinationConfig::parse(&missing_dir_cfg).is_ok());
        let missing_dir_escape = format!(
            "[snowflake_policy]\ncredential_dir = {:?}\n{}",
            missing_dir.to_str().unwrap(),
            SNOWFLAKE.replace(
                "/run/secrets/snowflake",
                missing_dir.join("..").join("other.tok").to_str().unwrap()
            )
        );
        assert!(DestinationConfig::parse(&missing_dir_escape).is_err());
        for (cfg, setting) in [
            (
                oauth_cfg(&inside_tok.join("sub")),
                "snowflake.auth.token_file",
            ),
            (
                jwt_cfg(&nested_key.join("sub")),
                "snowflake.auth.private_key_file",
            ),
        ] {
            let err = format!("{:#}", DestinationConfig::parse(&cfg).unwrap_err());
            assert!(err.contains(setting), "{err}");
            assert!(!err.contains("[snowflake_policy] credential_dir"), "{err}");
        }

        let traversal = allowed.join("..").join("outside").join("secret");
        let deep_traversal = allowed
            .join("nested")
            .join("..")
            .join("..")
            .join("outside")
            .join("secret");

        for bad in [
            outside_secret.as_path(),
            sibling_tok.as_path(),
            traversal.as_path(),
            deep_traversal.as_path(),
            std::path::Path::new("relative/token"),
            allowed.as_path(),
            &allowed.join("."),
        ] {
            for cfg in [oauth_cfg(bad), jwt_cfg(bad)] {
                let err = format!("{:#}", DestinationConfig::parse(&cfg).unwrap_err());
                assert!(err.contains(&bad.display().to_string()), "{err}");
                assert!(!err.contains("OUTSIDE_SECRET_CONTENT"), "{err}");
                assert!(!err.contains("SIBLING_SECRET_CONTENT"), "{err}");
            }
        }

        for bad_dir in [
            "relative/secrets".to_string(),
            inside_tok.display().to_string(),
            inside_tok.join("sub").display().to_string(),
        ] {
            let cfg = format!("[snowflake_policy]\ncredential_dir = {bad_dir:?}\n{SNOWFLAKE}");
            assert!(
                DestinationConfig::parse(&cfg).is_err(),
                "accepted bad credential_dir {bad_dir:?}"
            );
        }
    }

    #[test]
    fn jwt_auth_makes_public_key_fingerprint_optional_and_validates_prefix() {
        let jwt = SNOWFLAKE.replace(
            "method = \"oauth\"\ntoken_file = \"/run/secrets/snowflake\"",
            "method = \"jwt\"\naccount = \"ORG-ACCT\"\nprivate_key_file = \"/run/secrets/key.p8\"",
        );
        let omitted = DestinationConfig::parse(&jwt).unwrap().snowflake.unwrap();
        assert!(matches!(
            omitted.http_config().unwrap().auth,
            AuthConfig::JwtKeyFile {
                public_key_fingerprint: None,
                ..
            }
        ));

        let pinned = DestinationConfig::parse(&jwt.replace(
            "private_key_file = \"/run/secrets/key.p8\"",
            "private_key_file = \"/run/secrets/key.p8\"\npublic_key_fingerprint = \"SHA256:abc=\"",
        ))
        .unwrap()
        .snowflake
        .unwrap();
        assert!(matches!(
            pinned.http_config().unwrap().auth,
            AuthConfig::JwtKeyFile {
                public_key_fingerprint: Some(ref fp),
                ..
            } if fp == "SHA256:abc="
        ));

        for bad in [
            jwt.replace(
                "private_key_file = \"/run/secrets/key.p8\"",
                "private_key_file = \"/run/secrets/key.p8\"\npublic_key_fingerprint = \"MD5:abc\"",
            ),
            jwt.replace("account = \"ORG-ACCT\"", "account = \"\""),
            jwt.replace(
                "private_key_file = \"/run/secrets/key.p8\"",
                "private_key_file = \"\"",
            ),
        ] {
            assert!(DestinationConfig::parse(&bad).is_err(), "{bad}");
        }
    }
}
