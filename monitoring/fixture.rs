use tracing_subscriber::prelude::*;
use walshadow::metrics::{
    DbSeries, DestinationEmitterMetrics, MetricsSnapshot, TenantMetrics, render,
};
use walshadow::ops::{log_events::LogEventLayer, stages::BOOTSTRAP_GATE};
use walshadow::pos::Pos;
use walshadow::snowflake::config::DestinationKind::Snowflake;
use walshadow::tenant::DetachReason;

fn main() {
    tracing_subscriber::registry().with(LogEventLayer).init();
    tracing::error!(target: "walshadow::snowflake", "fixture");
    BOOTSTRAP_GATE.set_work(1, 2);
    let snapshot = MetricsSnapshot {
        source_received_lsn: Pos::new(300),
        emitter_ack_lsn: Pos::new(200),
        floor_lsn: Pos::new(100),
        tenants: vec![
            TenantMetrics {
                id: "acme".into(),
                dbname: "acme_db".into(),
                phase: "active",
                destination: Snowflake,
                attached: true,
                ack_commit_ts: Some(1_500_000),
                ..Default::default()
            },
            TenantMetrics {
                id: "globex".into(),
                dbname: "globex_db".into(),
                phase: "detached",
                destination: Snowflake,
                detach_reason: Some(DetachReason::Lag),
                evictions: [1, 2, 3, 4, 5, 0],
                ..Default::default()
            },
        ],
        emitter_by_destination: [(Snowflake, DestinationEmitterMetrics::default())].into(),
        by_database: vec![DbSeries {
            database: "acme_db".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    print!("{}", render(snapshot));
}
