#[cfg(test)]
mod tests {
    use super::super::*;
    use walshadow::metrics::DestinationEmitterMetrics;
    use walshadow::snowflake::config::DestinationKind;

    #[test]
    fn snowflake_emitter_populates_destination_map_and_inserter_busy_worker_seconds() {
        let emitter = EmitterStats::default();
        emitter.set_destination(DestinationKind::Snowflake);
        emitter.rows_emitted.store(42, Ordering::Relaxed);
        emitter.blocks_sent.store(7, Ordering::Relaxed);
        emitter.xacts_committed.store(3, Ordering::Relaxed);
        emitter.unsupported_relations.store(5, Ordering::Relaxed);
        emitter
            .snowflake_delivery_nanos
            .store(2_500_000_000, Ordering::Relaxed);

        let snap = stage_gauges(&StageCounters {
            db_name: &|oid| format!("db{oid}"),
            emitter: Some(&emitter),
            oracle: [None, None],
            bootstrap: None,
            bootstrap_attempt: 0,
            uptime_secs: 0,
        });
        assert_eq!(
            snap.emitter_by_destination.get(&DestinationKind::Snowflake),
            Some(&DestinationEmitterMetrics {
                rows: 42,
                blocks: 7,
                xacts: 3,
                unsupported_relations: 5,
            })
        );
        assert_eq!(snap.emitter_by_destination.len(), 1);
        assert_eq!(snap.snowflake_delivery_seconds_total, 2.5);

        let pump = PumpClock {
            busy_secs: 0.0,
            idle_secs: 0.0,
            hold_secs: 0.0,
            lap: Instant::now(),
            waited_secs: 0.0,
        };
        let rows = pipeline_worker_seconds(&pump, 0.0, [0.0; 4], Some(&emitter));
        assert!(
            rows.contains(&("inserter", WorkerState::Busy, 2.5)),
            "{rows:?}"
        );
    }
}
