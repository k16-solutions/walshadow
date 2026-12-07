//! k16 fork: `destination=` labelled emitter series, attached to `ops::metrics`
//! as its `snowflake` child module. See FORK.md.

use super::*;
use crate::snowflake::config::DestinationKind;

impl crate::emit::stats::EmitterStats {
    pub fn destination(&self) -> DestinationKind {
        DestinationKind::from_snowflake(
            self.destination_snowflake
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }
}

pub(super) fn encode_emitter(
    snap: &MetricsSnapshot,
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    let destination = snap.emitter_destination.label();
    let counters = [
        (
            "walshadow_emitter_rows_total",
            "Rows the emitter has delivered to its destination.",
            snap.emitter_rows_total,
        ),
        (
            "walshadow_emitter_blocks_total",
            "Batches or native blocks the emitter has written.",
            snap.emitter_blocks_total,
        ),
        (
            "walshadow_emitter_xacts_total",
            "Xacts the emitter has drained.",
            snap.emitter_xacts_total,
        ),
        (
            "walshadow_emitter_unsupported_relations",
            "Tuples skipped because the source relation has no mapping in config.",
            snap.emitter_unsupported_relations,
        ),
    ];
    for (name, help, value) in counters {
        counter_series(enc, name, help, "destination", [(destination, value)])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emit::stats::EmitterStats;
    use std::sync::atomic::Ordering;

    const CLICKHOUSE_ONLY_FAMILIES: &[&str] = &[
        "walshadow_emitter_retries_attempted",
        "walshadow_emitter_reconnects",
        "walshadow_inserter_batches_in",
        "walshadow_inserter_ch_seconds",
        "walshadow_cells_inserted",
    ];

    fn mentions_ch(help: &str) -> bool {
        help.to_ascii_lowercase().contains("clickhouse")
            || help
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|token| token == "CH")
    }

    #[test]
    fn render_labels_snowflake_emitter_and_omits_ch_from_shared_help() {
        let body = render(MetricsSnapshot {
            emitter_destination: DestinationKind::Snowflake,
            emitter_rows_total: 42,
            emitter_blocks_total: 7,
            emitter_xacts_total: 3,
            emitter_unsupported_relations: 5,
            emitter_retries_attempted_total: 1,
            emitter_reconnects_total: 2,
            ..MetricsSnapshot::default()
        });

        for want in [
            "walshadow_emitter_rows_total{destination=\"snowflake\"} 42",
            "walshadow_emitter_blocks_total{destination=\"snowflake\"} 7",
            "walshadow_emitter_xacts_total{destination=\"snowflake\"} 3",
            "walshadow_emitter_unsupported_relations_total{destination=\"snowflake\"} 5",
            "walshadow_emitter_retries_attempted_total 1",
            "walshadow_emitter_reconnects_total 2",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }

        let mut shared_help_checked = 0usize;
        let mut ch_only_checked = 0usize;
        for line in body.lines() {
            let Some(rest) = line.strip_prefix("# HELP ") else {
                continue;
            };
            let (family, help) = rest.split_once(' ').expect("HELP text");
            if CLICKHOUSE_ONLY_FAMILIES.contains(&family) {
                ch_only_checked += 1;
                assert!(mentions_ch(help), "expected CH wording on {family}: {help}");
                continue;
            }
            shared_help_checked += 1;
            assert!(
                !mentions_ch(help),
                "shared metric {family} mentions CH/ClickHouse in HELP: {help}"
            );
        }
        assert!(shared_help_checked > 0);
        assert_eq!(ch_only_checked, CLICKHOUSE_ONLY_FAMILIES.len());
    }

    #[test]
    fn render_labels_clickhouse_emitter_by_default() {
        let body = render(MetricsSnapshot {
            emitter_rows_total: 11,
            emitter_blocks_total: 2,
            emitter_xacts_total: 4,
            emitter_unsupported_relations: 6,
            ..MetricsSnapshot::default()
        });

        for want in [
            "walshadow_emitter_rows_total{destination=\"clickhouse\"} 11",
            "walshadow_emitter_blocks_total{destination=\"clickhouse\"} 2",
            "walshadow_emitter_xacts_total{destination=\"clickhouse\"} 4",
            "walshadow_emitter_unsupported_relations_total{destination=\"clickhouse\"} 6",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }

    #[test]
    fn emitter_stats_reports_configured_destination() {
        let stats = EmitterStats::default();
        assert_eq!(stats.destination(), DestinationKind::ClickHouse);
        stats.destination_snowflake.store(true, Ordering::Relaxed);
        assert_eq!(stats.destination(), DestinationKind::Snowflake);
    }
}
