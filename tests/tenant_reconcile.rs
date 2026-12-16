#[path = "../tools/reconcile/tests/common/identity.rs"]
mod identity;

#[path = "../tools/reconcile/src/metrics.rs"]
mod metrics;

use walshadow::metrics::{DbSeries, MetricsSnapshot, SourceMode, TenantMetrics, render};
use walshadow::snowflake::config::{DestinationConfig, DestinationKind};
use walshadow::snowflake::runtime::SnowflakeRuntime;
use walshadow::snowflake::state::{StateIdentity, StateStore};

type Result<T> = std::result::Result<T, &'static str>;

#[test]
fn reconcile_uses_the_daemons_active_snowflake_identity() {
    let system_id = u64::MAX - 2;
    let actual = render(MetricsSnapshot {
        source_system_id: system_id,
        source_timeline: 1,
        tenants: vec![TenantMetrics {
            id: "fixture".into(),
            dbname: "postgres".into(),
            phase: "active",
            destination: DestinationKind::Snowflake,
            attached: true,
            ..Default::default()
        }],
        ..Default::default()
    });
    let expected = identity::active_scrape(&system_id.to_string());
    for sample in expected.lines() {
        assert_eq!(
            actual.lines().filter(|s| *s == sample).count(),
            1,
            "{sample}"
        );
    }
}

#[tokio::test]
async fn oracle_accepts_a_quiet_daemon_and_refuses_an_unfinished_snapshot() {
    let system_id = u64::MAX - 2;
    let ack = (1u64 << 53) + 8;
    let dir = tempfile::tempdir().unwrap();
    let mut config = DestinationConfig::parse(include_str!("../config/snowflake.toml"))
        .unwrap()
        .snowflake
        .unwrap();
    config.state.directory = dir.path().to_owned();
    let identity = StateIdentity {
        source_system_id: system_id,
        destination_fingerprint: config.fingerprint(),
    };
    let scrape = async || {
        let runtime = SnowflakeRuntime::bind(config.clone(), system_id, "postgres", "fixture")
            .await
            .unwrap();
        render(MetricsSnapshot {
            source_system_id: system_id,
            source_timeline: 1,
            source_mode: SourceMode::Streaming.one_hot(),
            source_server_wal_end_lsn: Some(ack + 64),
            uptime_seconds: 23,
            by_database: vec![DbSeries {
                database: "postgres".into(),
                ..Default::default()
            }],
            tenants: vec![TenantMetrics {
                id: "fixture".into(),
                dbname: "postgres".into(),
                phase: "active",
                destination: DestinationKind::Snowflake,
                attached: true,
                ack_lsn: ack,
                resume_safe_lsn: ack,
                decoder_commit_lsn: ack,
                lag_bytes: 64,
                ..Default::default()
            }],
            snowflake_retries: [("fixture".into(), runtime.retry_status())].into(),
            ..Default::default()
        })
    };
    let read = |text: &str| metrics::read(text, "fixture", "postgres", Some(ack));
    let idle = scrape().await;
    let metrics::Reading::Ready(snapshot) = read(&idle).unwrap() else {
        panic!("expected quiet daemon")
    };
    assert_eq!(snapshot.system_id, system_id);
    assert_eq!(snapshot.quiet.unwrap().progress.replay, ack + 64);
    let state = StateStore::open(dir.path(), identity, config.state.max_bytes).unwrap();
    state
        .prepare_generation("snapshot-1", 9, ack, "schema")
        .unwrap();
    drop(state);
    let busy = scrape().await;
    assert!(busy.contains(r#"walshadow_snowflake_open_snapshots{tenant="fixture"} 1"#));
    assert_eq!(
        read(&busy),
        Err("Snowflake apply or source quiescence unconfirmed")
    );
}
