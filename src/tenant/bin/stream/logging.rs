use std::io::IsTerminal;

use tracing_subscriber::Layer;
use tracing_subscriber::fmt::format::Writer;
use walshadow::tenant::reason::{format_utc_secs, now_unix_secs, sanitized_detail};

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub(crate) enum LogFormat {
    Text,
    Json,
}

tokio::task_local! {
    static JSON: ();
}

impl LogFormat {
    pub(crate) fn run(self, daemon: impl FnOnce() -> anyhow::Result<()>) -> anyhow::Result<()> {
        let Self::Json = self else {
            return daemon();
        };
        let Err(error) = JSON.sync_scope((), daemon) else {
            return Ok(());
        };
        diagnostic("ERROR", &sanitized_detail(&error.to_string()));
        std::process::exit(1)
    }
}

fn diagnostic(level: &str, message: &str) {
    eprintln!(
        "{}",
        serde_json::json!({
            "timestamp": format_utc_secs(now_unix_secs()),
            "level": level,
            "target": "walshadow",
            "fields": { "message": message },
        })
    );
}

pub(crate) fn otlp_failure(endpoint: &str, error: &anyhow::Error) {
    if JSON.try_with(|_| ()).is_ok() {
        diagnostic("WARN", "OTLP exporter init failed");
    } else {
        eprintln!(
            "walshadow: OTLP exporter init failed for {}: {}",
            sanitized_detail(endpoint),
            sanitized_detail(&format!("{error:#}"))
        );
    }
}

pub(crate) fn fmt_layer<S>() -> impl Layer<S>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + 'static,
{
    if JSON.try_with(|_| ()).is_ok() {
        json_layer(std::io::stderr).boxed()
    } else {
        tracing_subscriber::fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(std::io::stderr().is_terminal())
            .boxed()
    }
}

fn json_layer<S, W>(writer: W) -> impl tracing_subscriber::Layer<S>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + 'static,
{
    tracing_subscriber::fmt::layer()
        .json()
        .with_ansi(false)
        .with_current_span(false)
        .with_span_list(true)
        .map_event_format(SafeJson)
        .with_writer(writer)
}

struct SafeJson<F>(F);

impl<S, N, F> tracing_subscriber::fmt::FormatEvent<S, N> for SafeJson<F>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    N: for<'a> tracing_subscriber::fmt::FormatFields<'a> + 'static,
    F: tracing_subscriber::fmt::FormatEvent<S, N>,
{
    fn format_event(
        &self,
        ctx: &tracing_subscriber::fmt::FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        let mut line = String::new();
        self.0.format_event(ctx, Writer::new(&mut line), event)?;
        let mut json: serde_json::Value =
            serde_json::from_str(&line).map_err(|_| std::fmt::Error)?;
        let object = json.as_object_mut().ok_or(std::fmt::Error)?;
        let spans = object.remove("spans");
        let fields = object
            .get_mut("fields")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or(std::fmt::Error)?;
        let target = event.metadata().target().split("::").next();
        if matches!(target, Some("walshadow" | "walshadow_stream")) {
            fields.retain(|key, value| {
                matches!(
                    key.as_str(),
                    "message"
                        | "event"
                        | "tenant"
                        | "database"
                        | "dbname"
                        | "schema"
                        | "table"
                        | "batch"
                        | "reason_class"
                        | "sanitized_error"
                        | "when"
                        | "next_retry_at"
                        | "floor"
                        | "start"
                        | "attached"
                        | "lsn"
                ) || key.ends_with("_lsn")
                    || ((value.is_number() || value.is_boolean())
                        && matches!(
                            key.as_str(),
                            "status"
                                | "delay_ms"
                                | "attempt"
                                | "elapsed_secs"
                                | "elapsed_ms"
                                | "bytes"
                                | "rows"
                                | "tables"
                                | "batches"
                                | "manifests"
                                | "toast_rows"
                                | "was"
                                | "now"
                                | "oid"
                                | "pid"
                                | "uid"
                                | "gid"
                                | "timeline"
                                | "generation"
                                | "sequence"
                        ))
            });
            if let Some(serde_json::Value::Array(spans)) = spans {
                for span in spans.into_iter().rev() {
                    for key in ["tenant", "table", "batch"] {
                        if let Some(value) = span.get(key).and_then(serde_json::Value::as_str) {
                            fields.entry(key).or_insert_with(|| value.into());
                        }
                    }
                }
            }
        } else {
            fields.clear();
        }
        writeln!(writer, "{json}")
    }
}

#[cfg(test)]
pub(crate) fn capture_json() -> (tempfile::NamedTempFile, tracing::subscriber::DefaultGuard) {
    use tracing_subscriber::prelude::*;
    let output = tempfile::NamedTempFile::new().unwrap();
    let guard = tracing_subscriber::registry()
        .with(json_layer(output.reopen().unwrap()))
        .set_default();
    (output, guard)
}

#[test]
fn json_omits_private_fields_and_dependency_messages() {
    let (output, _guard) = capture_json();
    tracing::warn!(target: "walshadow::tenant", tenant = "alice", table = "orders", batch = "b1",
            sanitized_error = "disk full", error = "error-canary", reason = "reason-canary", row = "row-canary", sql = "SELECT sql-canary",
            request_token = "request-canary", password = "password-canary", url = "https://url-canary.invalid",
            "retry\nnow");
    tracing::warn!(target: "transport", "https://dependency-canary.invalid");
    let log = std::fs::read_to_string(output.path()).unwrap();
    assert!(!log.contains("canary"));
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0]["fields"],
        serde_json::json!({"message":"retry\nnow", "sanitized_error":"disk full", "tenant":"alice","table":"orders","batch":"b1"})
    );
    assert_eq!(events[1]["target"], "transport");
}

#[test]
fn json_inherits_only_delivery_identifiers_and_prefers_event_fields() {
    let (output, _guard) = capture_json();
    {
        let _tenant = tracing::info_span!(
            "tenant",
            tenant = "acme",
            table = "outer",
            password = "span-canary"
        )
        .entered();
        let _batch = tracing::info_span!(
            "delivery",
            table = "orders",
            batch = "old",
            sql = "sql-canary"
        )
        .entered();
        tracing::info!(target: "walshadow::snowflake", batch = "b2", status = 503, reason_class = "server", row = 123456789, "retrying");
        tracing::info!(target: "walshadow_dependency", tenant = "other", "foreign-canary");
    }
    let log = std::fs::read_to_string(output.path()).unwrap();
    assert!(!log.contains("canary") && !log.contains("123456789"));
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0]["fields"],
        serde_json::json!({"message": "retrying", "status": 503, "reason_class": "server", "tenant":"acme", "table":"orders", "batch":"b2"})
    );
    assert_eq!(events[1]["fields"], serde_json::json!({}));
    assert!(
        events
            .iter()
            .all(|e| e.get("spans").is_none() && e.get("span").is_none())
    );
}

#[cfg(test)]
pub(crate) async fn snowflake_fixture(
    dir: &std::path::Path,
) -> std::sync::Arc<walshadow::snowflake::runtime::SnowflakeRuntime> {
    let config = serde_json::from_value(serde_json::json!({
        "account_url": "https://test.snowflakecomputing.com",
        "user": "TEST", "role": "TEST", "warehouse": "TEST", "database": "DB",
        "auth": {"method": "oauth", "token_file": "unused-canary"},
        "state": {"directory": dir, "max_bytes": 1_000_000},
        "stage": {"bucket":"test", "region":"us-east-1", "prefix":"test/", "name":"DB.INTERNAL.STAGE"}
    })).unwrap();
    walshadow::snowflake::runtime::SnowflakeRuntime::bind(config, 1, "source", "acme")
        .await
        .unwrap()
}
