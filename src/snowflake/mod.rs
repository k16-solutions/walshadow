//! k16 fork: the Snowflake destination. Snowflake delivery, materialization
//! and durable recovery primitives, plus destination selection
//! ([`config`]).
//!
//! The files under `src/snowflake/ext/` are not part of this module. Each
//! extends the upstream module at the same path as its `snowflake` child
//! module; see FORK.md.
macro_rules! crash_at {
    ($step:ident) => {{
        #[cfg(feature = "test-support")]
        crate::crash_test::hit_now(crate::crash_test::Point::Snowflake(
            crate::snowflake::crash::Step::$step,
        ));
    }};
}

pub mod changes;
pub mod config;
#[cfg(feature = "test-support")]
pub mod crash;
mod credential;
pub(crate) mod delivery_stats;
pub mod generation;
pub mod http;
pub mod prewarm;
pub mod retry;
pub mod runtime;
pub mod slot;
pub mod sql;
pub mod stage;
pub mod state;
pub mod types;

#[cfg(test)]
mod sql_tests;
#[cfg(test)]
mod tenant_outage_tests;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod types_tests;

fn scoped_digest(mut hash: sha2::Sha256, run_prefix: Option<&str>) -> [u8; 32] {
    use sha2::Digest;
    if let Some(prefix) = run_prefix {
        hash.update(b"\0run_prefix\0");
        hash.update(prefix);
    }
    hash.finalize().into()
}

#[derive(Debug)]
pub struct Keyed {
    pub key: String,
    pub message: String,
    source: Option<anyhow::Error>,
}

impl Keyed {
    pub fn new(key: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
            source: None,
        }
    }

    pub fn wrap(
        key: impl Into<String>,
        message: impl Into<String>,
        source: impl Into<anyhow::Error>,
    ) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
            source: Some(source.into()),
        }
    }
}

impl std::fmt::Display for Keyed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Keyed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_deref().map(|e| e as _)
    }
}

fn backtick_after<'a>(msg: &'a str, marker: &str) -> Option<&'a str> {
    let rest = msg.split_once(marker)?.1;
    rest.split_once('`').map(|(k, _)| k)
}

pub(crate) fn serde_key(msg: &str) -> Option<String> {
    let base = msg
        .rsplit_once(" in `")
        .and_then(|(_, rest)| rest.split_once('`').map(|(k, _)| k));
    let field =
        backtick_after(msg, "unknown field `").or_else(|| backtick_after(msg, "missing field `"));
    match (base, field) {
        (Some(b), Some(f)) => Some(format!("{b}.{f}")),
        (Some(b), None) => Some(b.to_owned()),
        (None, Some(f)) => Some(f.to_owned()),
        (None, None) => None,
    }
}
