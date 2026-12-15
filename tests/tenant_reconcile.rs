#[path = "../tools/reconcile/tests/common/identity.rs"]
mod identity;

use walshadow::metrics::{MetricsSnapshot, TenantMetrics, render};
use walshadow::snowflake::config::DestinationKind;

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
