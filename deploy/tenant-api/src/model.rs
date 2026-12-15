use crate::config::{Action, Placement, Selection, Table};
use crate::observe::Observation;
use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Retry(&'static str),
    Stop(&'static str),
}

impl From<tokio_postgres::Error> for Failure {
    fn from(error: tokio_postgres::Error) -> Self {
        eprintln!(
            "{}",
            serde_json::json!({
                "event":"tenant_registry_failed", "sqlstate":error.code().map(|state| state.code())
            })
        );
        Self::Retry("registry_unavailable")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Provisioning,
    Registered,
    Priming,
    Active,
    Detached,
    Offboarding,
    Offboarded,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    Preflight,
    CheckStage,
    WriteKey,
    Provision,
    Register,
    Refresh,
    AwaitSync,
    Activate,
    ConfirmActive,
    Monitor,
    GrantTier,
    Update,
    RevokeTier,
    Detach,
    ConfirmDetached,
    Remove,
    Drop,
    EmptyStage,
    DeleteKey,
    AwaitDeletion,
    AwaitPurge,
    Retire,
    Idle,
}

fn supplied<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Create {
    pub dbname: String,
    pub tier: String,
    #[serde(default, deserialize_with = "supplied")]
    pub tables: Option<Vec<Table>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    #[serde(default, deserialize_with = "supplied")]
    pub tier: Option<String>,
    #[serde(default, deserialize_with = "supplied")]
    pub tables: Option<Vec<Table>>,
}

#[derive(Serialize)]
pub enum Command {
    Create(Create),
    Update(Update),
    Detach,
    Attach,
    Offboard,
    Retry,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub dbname: String,
    pub cluster: String,
    pub owner: Uuid,
    pub binding: String,
    pub actor: String,
    pub action: Action,
    pub plan: Plan,
    pub applied: Option<Plan>,
    pub detached: bool,
    pub public_key: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub secondary_fingerprint: Option<String>,
    pub registry_revision: Option<String>,
    pub state: State,
    pub step: Step,
    pub report: Option<Report>,
    pub observation: Option<Observation>,
    pub error: Option<String>,
    pub attempts: u32,
    pub attach_retries: u32,
    pub after: i64,
    pub due: Option<i64>,
    pub started: i64,
    pub revision: i64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub selection: Selection,
    pub warehouse: String,
    pub spec: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Report {
    pub selected_tables: usize,
    pub copy_tables: usize,
    pub sampled_tables: usize,
    pub sampled_rows: u64,
    pub toast_copy_tables: usize,
    pub toast_copy_denied: usize,
    pub findings: Vec<Finding>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Finding {
    pub severity: Severity,
    pub code: String,
    pub schema: Option<String>,
    pub table: Option<String>,
    pub column: Option<String>,
    pub fix: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Warning,
    Blocker,
}

impl Report {
    pub fn blocked(&self) -> bool {
        self.findings
            .iter()
            .any(|f| f.severity == Severity::Blocker)
    }
}

impl Job {
    pub fn matches(&self, p: &Placement<'_>) -> bool {
        self.id == p.id
            && self.dbname == p.dbname
            && self.cluster == p.cluster
            && self.binding == p.binding()
    }
}
