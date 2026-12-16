//! Process-wide `tracing` wiring, with an optional OTLP export layer.

use tracing_subscriber::fmt::format::Writer;

use crate::args::LogFormat;

/// OTLP/gRPC batch tracer provider for `endpoint`. Must run inside the tokio
/// runtime (tonic exporter + batch worker need it).
pub(crate) fn build_otlp_provider(
    endpoint: &str,
) -> anyhow::Result<opentelemetry_sdk::trace::SdkTracerProvider> {
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::Resource;
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;
    // Head sampling happens at span creation (per txn, see TxnSpanRegistry),
    // so the SDK exports everything it's handed.
    Ok(SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_batch_exporter(exporter)
        .with_resource(Resource::builder().with_service_name("walshadow").build())
        .build())
}

/// Wire `tracing` once per process (`RUST_LOG` filter, default
/// `warn,walshadow=info`). With `otlp_endpoint` set, stacks an OTel layer on
/// the stderr `fmt` layer; the returned provider must be `.shutdown()` at exit.
pub(crate) fn init_tracing(
    format: LogFormat,
    otlp_endpoint: Option<&str>,
) -> Option<opentelemetry_sdk::trace::SdkTracerProvider> {
    use std::io::IsTerminal;

    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::prelude::*;

    let fmt_layer = match format {
        LogFormat::Text => tracing_subscriber::fmt::layer()
            .with_writer(std::io::stderr)
            .with_ansi(std::io::stderr().is_terminal())
            .boxed(),
        LogFormat::Json => json_layer(std::io::stderr).boxed(),
    };

    let provider = otlp_endpoint.and_then(|endpoint| build_otlp_provider(endpoint).ok());
    if let Some(p) = &provider {
        opentelemetry::global::set_tracer_provider(p.clone());
    }

    // `walshadow::trace` spans only feed the OTLP exporter; with none attached
    // they are pure per-record overhead, so disable that target — unless the
    // user explicitly set it in RUST_LOG.
    let user_set_trace = std::env::var("RUST_LOG")
        .map(|v| v.contains("walshadow::trace"))
        .unwrap_or(false);
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn,walshadow=info"));
    let filter = if provider.is_some() || user_set_trace {
        filter
    } else {
        filter.add_directive(
            "walshadow::trace=off"
                .parse()
                .expect("static trace-off directive parses"),
        )
    };
    let otel_layer = provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("walshadow")));

    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(otel_layer)
        .with(walshadow::log_events::LogEventLayer)
        .try_init();
    if otlp_endpoint.is_some() && provider.is_none() {
        tracing::warn!(target: "walshadow", "OTLP exporter init failed");
    }
    provider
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
            error = "error-canary", reason = "reason-canary", row = "row-canary", sql = "SELECT sql-canary",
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
        serde_json::json!({"message":"retry\nnow", "tenant":"alice","table":"orders","batch":"b1"})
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
pub(crate) fn snowflake_fixture(
    dir: &std::path::Path,
) -> std::sync::Arc<walshadow::snowflake::runtime::SnowflakeRuntime> {
    let config = serde_json::from_value(serde_json::json!({
        "account_url": "https://test.snowflakecomputing.com",
        "user": "TEST", "role": "TEST", "warehouse": "TEST", "database": "DB",
        "auth": {"method": "oauth", "token_file": "unused-canary"},
        "state": {"directory": dir, "max_bytes": 1_000_000},
        "stage": {"bucket":"test", "region":"us-east-1", "prefix":"test/", "name":"DB.INTERNAL.STAGE"}
    })).unwrap();
    walshadow::snowflake::runtime::SnowflakeRuntime::bind(config, 1, "source", "acme").unwrap()
}
