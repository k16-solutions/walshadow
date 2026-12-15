use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use walshadow::tenant::{LEGACY_TENANT, validate_id};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shared {
    pub environment: String,
    pub tenant_key_arn: String,
    pub stage: Stage,
    pub clusters: BTreeMap<String, Release>,
    pub snowflake: Snowflake,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub bucket: String,
    pub root_prefix: String,
    pub region: String,
    pub kms_key_arn: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub release: String,
    pub namespace: String,
    pub prefix: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snowflake {
    pub organization: String,
    pub account: String,
    pub provisioner_role: String,
    pub provisioner_secret_name: String,
    pub storage_integration: String,
    pub network_policy: String,
    pub warehouses: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    pub environment: String,
    pub prometheus_url: String,
    pub clusters: BTreeMap<String, Cluster>,
    pub tiers: BTreeMap<String, Tier>,
    pub callers: BTreeMap<String, Grant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    pub host: String,
    pub port: u16,
    pub admin_database: String,
    #[serde(default = "default_registry_schema")]
    pub registry_schema: String,
    pub pg_major: u32,
    pub registry_secret_name: String,
    pub preflight_secret_name: String,
    pub external_secret: String,
    pub capacity: usize,
    pub tenant_limit: usize,
    pub max_tables: usize,
    pub clients: BTreeMap<String, Client>,
}

fn default_registry_schema() -> String {
    "walshadow".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Client {
    pub tenant: String,
    pub secondary_public_key: Option<String>,
}

impl Client {
    pub fn secondary_fingerprint(&self) -> Option<String> {
        self.secondary_public_key
            .as_deref()
            .map(|key| crate::key::public_fingerprint(key).expect("validated RSA public key"))
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    pub ack_after: String,
    pub max_bytes: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub tenants: BTreeSet<String>,
    pub actions: BTreeSet<Action>,
    pub tiers: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Read,
    Create,
    Update,
    Detach,
    Attach,
    Offboard,
}

impl Action {
    pub fn requires_tier(self) -> bool {
        matches!(self, Self::Create | Self::Update | Self::Attach)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub schema: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub tier: String,
    pub tables: Option<Vec<Table>>,
}

pub struct Config {
    pub shared: Shared,
    pub inventory: Inventory,
    pub credentials: PathBuf,
    pub source_ca: Option<String>,
}

pub struct Placement<'a> {
    pub cfg: &'a Config,
    pub id: &'a str,
    pub dbname: &'a str,
    pub cluster: &'a str,
    pub source: &'a Cluster,
    pub release: &'a Release,
    pub client: &'a Client,
}

fn label(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn segment(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn identifier(s: &str) -> bool {
    (1..=255).contains(&s.len())
        && s.as_bytes()[0].is_ascii_uppercase()
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

fn pg_name(s: &str) -> bool {
    (1..=63).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn kms_account<'a>(arn: &'a str, region: &str) -> Result<&'a str> {
    let Some((account, key)) = arn
        .strip_prefix(&format!("arn:aws:kms:{region}:"))
        .and_then(|s| s.split_once(":key/"))
    else {
        anyhow::bail!("invalid KMS key ARN");
    };
    let hex = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    };
    ensure!(
        account.len() == 12
            && account.bytes().all(|b| b.is_ascii_digit())
            && (uuid::Uuid::parse_str(key).is_ok_and(|id| id.to_string() == key)
                || key
                    .strip_prefix("mrk-")
                    .is_some_and(|s| s.len() == 32 && hex(s))),
        "invalid KMS key ARN"
    );
    Ok(account)
}

impl Config {
    pub fn load(dir: &Path, credentials: PathBuf) -> Result<Self> {
        let ca = credentials.join("postgres-ca.crt");
        let cfg = Self {
            shared: serde_json::from_slice(&std::fs::read(dir.join("tenant-api.json"))?)?,
            inventory: serde_json::from_slice(&std::fs::read(dir.join("inventory.json"))?)?,
            source_ca: ca.try_exists()?.then(|| ca.display().to_string()),
            credentials,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        let Shared {
            environment,
            tenant_key_arn,
            stage,
            clusters,
            snowflake: sf,
        } = &self.shared;
        let inv = &self.inventory;
        ensure!(
            matches!(environment.as_str(), "staging" | "production")
                && *environment == inv.environment,
            "environment mismatch"
        );
        ensure!(
            !clusters.is_empty() && clusters.keys().eq(inv.clusters.keys()),
            "cluster mismatch"
        );
        ensure!(
            !inv.tiers.is_empty() && inv.tiers.keys().eq(sf.warehouses.keys()),
            "tier mismatch"
        );
        let url = reqwest::Url::parse(&inv.prometheus_url)?;
        ensure!(
            url.scheme() == "https"
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "invalid Prometheus URL"
        );
        ensure!(
            stage.root_prefix.split('/').all(segment)
                && stage.bucket.split('.').all(label)
                && label(&stage.region),
            "invalid stage"
        );
        ensure!(
            tenant_key_arn != &stage.kms_key_arn
                && kms_account(tenant_key_arn, &stage.region)?
                    == kms_account(&stage.kms_key_arn, &stage.region)?,
            "use distinct tenant and stage keys from the same account and region"
        );
        ensure!(
            segment(&sf.organization)
                && segment(&sf.account)
                && label(&sf.account_id().to_lowercase().replace('_', "-")),
            "invalid Snowflake account"
        );
        ensure!(
            [
                &sf.provisioner_role,
                &sf.network_policy,
                &sf.storage_integration
            ]
            .into_iter()
            .chain(sf.warehouses.values())
            .all(|v| identifier(v)),
            "invalid Snowflake identifier"
        );
        ensure!(
            !matches!(
                sf.provisioner_role.as_str(),
                "ACCOUNTADMIN" | "SECURITYADMIN" | "ORGADMIN" | "USERADMIN" | "SYSADMIN" | "PUBLIC"
            ),
            "dedicated provisioner role required"
        );
        let secret = |s: &str| {
            s.starts_with(&format!("walshadow/{environment}/"))
                && !s.contains("/tenant/")
                && !s.contains("/source/")
                && s.split('/').all(segment)
        };
        ensure!(
            secret(&sf.provisioner_secret_name),
            "invalid provisioner secret"
        );
        for (name, tier) in &inv.tiers {
            ensure!(
                segment(name)
                    && matches!(tier.ack_after.as_str(), "apply" | "outbox")
                    && tier.max_bytes > 0,
                "invalid tier"
            );
        }
        let mut releases = BTreeSet::new();
        let mut sync_targets = BTreeSet::new();
        let mut sources = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut databases = BTreeSet::new();
        let mut rotation_keys = BTreeSet::new();
        let mut refs = BTreeSet::from([&sf.provisioner_secret_name]);
        for (key, cluster) in &inv.clusters {
            let r = &clusters[key];
            ensure!(
                segment(key)
                    && key.len() <= 63
                    && label(&r.release)
                    && r.release.len() <= 50
                    && label(&r.namespace)
                    && r.namespace != format!("walshadow-tenant-api-{environment}")
                    && releases.insert(&r.release)
                    && r.prefix == format!("{}/{}", stage.root_prefix, r.release),
                "invalid release"
            );
            ensure!(
                cluster.host.split('.').all(label)
                    && cluster.port > 0
                    && pg_name(&cluster.admin_database)
                    && pg_name(&cluster.registry_schema)
                    && !cluster.registry_schema.starts_with("pg_")
                    && !cluster
                        .registry_schema
                        .starts_with(|c: char| c.is_ascii_digit())
                    && !cluster
                        .registry_schema
                        .bytes()
                        .any(|b| b.is_ascii_uppercase())
                    && sources.insert((&cluster.host, cluster.port))
                    && (16..=19).contains(&cluster.pg_major),
                "invalid source"
            );
            ensure!(
                label(&cluster.external_secret)
                    && cluster.external_secret.ends_with("-keys")
                    && sync_targets.insert((&r.namespace, &cluster.external_secret))
                    && [
                        &cluster.registry_secret_name,
                        &cluster.preflight_secret_name
                    ]
                    .into_iter()
                    .all(|s| secret(s)
                        && s.starts_with(&format!("walshadow/{environment}/{}/api/", r.release))
                        && refs.insert(s)),
                "invalid source secret"
            );
            ensure!(
                cluster.capacity > 0
                    && cluster.capacity <= 500
                    && cluster.tenant_limit > 0
                    && cluster.max_tables > 0,
                "invalid capacity"
            );
            for (db, client) in &cluster.clients {
                validate_id(&client.tenant)?;
                ensure!(
                    client.tenant != LEGACY_TENANT && ids.insert(&client.tenant),
                    "ambiguous tenant"
                );
                ensure!(
                    segment(db)
                        && db.len() <= 63
                        && !matches!(db.as_str(), "postgres" | "template0" | "template1")
                        && db != &cluster.admin_database
                        && databases.insert(db),
                    "ambiguous or reserved database"
                );
                if let Some(key) = &client.secondary_public_key {
                    crate::key::validate_public_key(key)?;
                    ensure!(rotation_keys.insert(key), "shared secondary public key");
                }
            }
        }
        ensure!(!inv.callers.is_empty(), "missing callers");
        for (name, grant) in &inv.callers {
            let parts = name.split(':').collect::<Vec<_>>();
            ensure!(
                parts.len() == 4
                    && parts[..2] == ["system", "serviceaccount"]
                    && label(parts[2])
                    && label(parts[3]),
                "expected Kubernetes service account"
            );
            ensure!(
                !grant.tenants.is_empty()
                    && grant.tenants.iter().all(|id| ids.contains(id))
                    && grant.actions.contains(&Action::Read)
                    && grant.tiers.iter().all(|t| inv.tiers.contains_key(t)),
                "invalid caller grant"
            );
        }
        Ok(())
    }

    pub fn place(&self, dbname: &str) -> Option<Placement<'_>> {
        self.inventory
            .clusters
            .iter()
            .find_map(|(cluster, source)| {
                let (dbname, client) = source.clients.get_key_value(dbname)?;
                Some(Placement {
                    cfg: self,
                    id: &client.tenant,
                    dbname,
                    cluster,
                    source,
                    release: &self.shared.clusters[cluster],
                    client,
                })
            })
    }
}

impl Snowflake {
    pub fn account_id(&self) -> String {
        format!("{}-{}", self.organization, self.account).to_uppercase()
    }

    pub fn url(&self) -> String {
        format!(
            "https://{}.snowflakecomputing.com/",
            self.account_id().to_lowercase().replace('_', "-")
        )
    }
}

impl Stage {
    pub fn account(&self) -> &str {
        self.kms_key_arn
            .split(':')
            .nth(4)
            .expect("validated KMS ARN")
    }
}

impl Cluster {
    pub fn limit(&self) -> usize {
        self.capacity.min(self.tenant_limit)
    }
}

impl Placement<'_> {
    pub fn validate_selection(&self, selection: &Selection) -> bool {
        self.cfg.inventory.tiers.contains_key(&selection.tier)
            && selection.tables.as_ref().is_none_or(|tables| {
                !tables.is_empty()
                    && tables.len() <= self.source.max_tables
                    && tables.iter().collect::<BTreeSet<_>>().len() == tables.len()
                    && tables.iter().all(|t| {
                        pg_name(&t.schema)
                            && pg_name(&t.name)
                            && !t.schema.starts_with("pg_")
                            && !matches!(
                                t.schema.as_str(),
                                "information_schema" | "WALSHADOW_INTERNAL"
                            )
                    })
            })
    }

    pub fn binding(&self) -> String {
        let shared = &self.cfg.shared;
        let sf = &shared.snowflake;
        let encoded = serde_json::to_vec(&(
            &shared.environment,
            self.cluster,
            (
                &self.source.host,
                self.source.port,
                &self.source.admin_database,
                &self.source.registry_schema,
                self.source.pg_major,
                &self.source.registry_secret_name,
                &self.source.preflight_secret_name,
                &self.source.external_secret,
            ),
            self.release,
            self.id,
            self.dbname,
            self.key_name(),
            &shared.stage,
            &shared.tenant_key_arn,
            sf.account_id(),
            &sf.provisioner_role,
            &sf.provisioner_secret_name,
            &sf.storage_integration,
            &sf.network_policy,
        ))
        .expect("binding");
        hex::encode(Sha256::digest(encoded))
    }

    pub fn object(&self, suffix: &str) -> String {
        let env = &self.cfg.shared.environment;
        let release = &self.release.release;
        let stem = format!("WS_{env}_{release}_{}", self.id)
            .to_uppercase()
            .replace('-', "_");
        let digest = hex::encode_upper(Sha256::digest(format!("{env}/{release}/{}", self.id)));
        format!("{stem}_{}_{suffix}", &digest[..16])
    }

    pub fn prefix(&self) -> String {
        format!("{}/{}", self.release.prefix, self.id)
    }

    pub fn key_path(&self) -> String {
        format!("/run/secrets/walshadow/{}.p8", self.id)
    }

    pub fn key_prefix(&self) -> String {
        format!(
            "walshadow/{}/{}/tenant/",
            self.cfg.shared.environment, self.release.release
        )
    }

    pub fn key_name(&self) -> String {
        format!("{}{}/snowflake-key", self.key_prefix(), self.id)
    }
}
