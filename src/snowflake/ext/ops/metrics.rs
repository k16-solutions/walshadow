//! k16 fork: `destination=` labelled emitter series, attached to `ops::metrics`
//! as its `snowflake` child module. See FORK.md.

use super::*;
use crate::snowflake::config::DestinationKind;
use crate::snowflake::delivery_stats::DeliverySnapshot;
use std::sync::atomic::Ordering;

const DEST_CLICKHOUSE: u8 = 1;
const DEST_SNOWFLAKE: u8 = 2;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DestinationEmitterMetrics {
    pub rows: u64,
    pub blocks: u64,
    pub xacts: u64,
    pub unsupported_relations: u64,
}

impl DestinationEmitterMetrics {
    pub fn by_destination(
        stats: Option<&crate::emit::stats::EmitterStats>,
        base: &BTreeMap<DestinationKind, Self>,
    ) -> BTreeMap<DestinationKind, Self> {
        let Some(stats) = stats else {
            return base.clone();
        };
        let Some(dest) = stats.destination() else {
            return BTreeMap::new();
        };
        BTreeMap::from([(
            dest,
            Self {
                rows: stats.rows_emitted.load(Ordering::Relaxed),
                blocks: stats.blocks_sent.load(Ordering::Relaxed),
                xacts: stats.xacts_committed.load(Ordering::Relaxed),
                unsupported_relations: stats.unsupported_relations.load(Ordering::Relaxed),
            },
        )])
    }
}

pub async fn seed_destination(
    metrics: &MetricsRegistry,
    stats: &crate::emit::stats::EmitterStats,
    cfg: Option<&crate::emitter_config::EmitterConfig>,
) {
    let Some(cfg) = cfg else {
        return;
    };
    let dest = stats.set_destination_from_config(cfg);
    metrics
        .update(|snap| {
            snap.emitter_by_destination.entry(dest).or_default();
            if let Some(runtime) = cfg.snowflake.get() {
                snap.snowflake_retries
                    .insert(crate::tenant::LEGACY_TENANT.into(), runtime.retry_status());
            }
        })
        .await;
}

impl MetricsSnapshot {
    pub(crate) fn add_snowflake_status(&self, out: &mut toml::Table) {
        if self.snowflake_retries.is_empty() {
            return;
        }
        let mut destinations = toml::Table::new();
        for (tenant, rx) in &self.snowflake_retries {
            let s = rx.borrow();
            let mut row = toml::Table::new();
            row.insert("apply_failed".into(), (s.failed != 0).into());
            row.insert("retrying".into(), (s.transient != 0).into());
            row.insert("retries".into(), (s.retries as i64).into());
            row.insert("backoff_ms".into(), (s.backoff_ms() as i64).into());
            destinations.insert(tenant.clone(), row.into());
        }
        out.insert("snowflake".into(), destinations.into());
    }
}

impl crate::emit::stats::EmitterStats {
    pub fn destination(&self) -> Option<DestinationKind> {
        match self.destination.load(Ordering::Relaxed) {
            DEST_CLICKHOUSE => Some(DestinationKind::ClickHouse),
            DEST_SNOWFLAKE => Some(DestinationKind::Snowflake),
            _ => None,
        }
    }

    pub fn set_destination(&self, kind: DestinationKind) {
        let code = match kind {
            DestinationKind::ClickHouse => DEST_CLICKHOUSE,
            DestinationKind::Snowflake => DEST_SNOWFLAKE,
        };
        self.destination.store(code, Ordering::Relaxed);
    }

    pub fn set_destination_from_config(
        &self,
        cfg: &crate::emitter_config::EmitterConfig,
    ) -> DestinationKind {
        let kind = if cfg.snowflake.is_some() {
            DestinationKind::Snowflake
        } else {
            DestinationKind::ClickHouse
        };
        self.set_destination(kind);
        kind
    }

    pub fn inserter_busy_nanos(&self) -> u64 {
        self.inserter_ch_nanos.load(Ordering::Relaxed)
            + self.snowflake_delivery_nanos.load(Ordering::Relaxed)
    }
}

pub(super) fn encode_emitter(
    snap: &MetricsSnapshot,
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    type Pick = fn(&DestinationEmitterMetrics) -> u64;
    const COUNTERS: [(&str, &str, Pick); 4] = [
        (
            "walshadow_emitter_rows",
            "Rows the emitter has delivered to its destination.",
            |m| m.rows,
        ),
        (
            "walshadow_emitter_blocks",
            "Batches or native blocks the emitter has written.",
            |m| m.blocks,
        ),
        (
            "walshadow_emitter_xacts",
            "Xacts the emitter has drained.",
            |m| m.xacts,
        ),
        (
            "walshadow_emitter_unsupported_relations",
            "Tuples skipped because the source relation has no mapping in config.",
            |m| m.unsupported_relations,
        ),
    ];
    for (name, help, pick) in COUNTERS {
        counter_series(
            enc,
            name,
            help,
            "destination",
            snap.emitter_by_destination
                .iter()
                .map(|(dest, counts)| (dest.label(), pick(counts))),
        )?;
    }
    if snap
        .emitter_by_destination
        .contains_key(&DestinationKind::Snowflake)
    {
        counter(
            enc,
            "walshadow_snowflake_delivery_seconds",
            "Cumulative time inside Snowflake batch delivery.",
            snap.snowflake_delivery_seconds_total,
        )?;
    }
    if !snap.snowflake_retries.is_empty() {
        let delivery: Vec<_> = snap
            .snowflake_retries
            .iter()
            .filter_map(|(tenant, rx)| {
                Some((tenant.as_str(), rx.borrow().delivery.as_ref()?.snapshot()))
            })
            .collect();
        if !delivery.is_empty() {
            encode_delivery(&delivery, enc)?;
        }
        let retries: Vec<_> = snap
            .snowflake_retries
            .iter()
            .map(|(id, rx)| {
                let s = rx.borrow();
                (
                    id.as_str(),
                    s.retries,
                    s.backoff_ms() as f64 / 1000.0,
                    u64::from(s.failed != 0),
                )
            })
            .collect();
        counter_series(
            enc,
            "walshadow_snowflake_retries",
            "Retries of failed Snowflake deliveries and S3 uploads.",
            "tenant",
            retries.iter().map(|&(id, n, _, _)| (id, n)),
        )?;
        gauge_series(
            enc,
            "walshadow_snowflake_backoff_seconds",
            "Largest current Snowflake or S3 retry delay.",
            "tenant",
            retries.iter().map(|&(id, _, delay, _)| (id, delay)),
        )?;
        gauge_series(
            enc,
            "walshadow_snowflake_apply_failed",
            "An outbox batch has an unresolved non-transient apply failure.",
            "tenant",
            retries.iter().map(|&(id, _, _, failed)| (id, failed)),
        )?;
    }
    Ok(())
}

fn encode_delivery(
    tenants: &[(&str, DeliverySnapshot)],
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    gauge_series(
        enc,
        "walshadow_snowflake_outbox_bytes",
        "Logical bytes of unapplied outbound batches.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.bytes)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_outbox_capacity_bytes",
        "Space for outbound batches after TOAST and pending rows.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.capacity)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_oldest_unapplied_seconds",
        "Age of the oldest queued or verified batch.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.oldest_seconds)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_merges_in_flight",
        "MERGE operations holding a concurrency permit.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.merges)),
    )?;
    counter_series(
        enc,
        "walshadow_snowflake_receipt_readback_failures",
        "Committed MERGE receipts missing or invalid on readback.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.receipt_failures)),
    )?;
    type Pick = fn(&DeliverySnapshot) -> &HistogramSnapshot;
    const MERGES: [(&str, &str, Pick); 3] = [
        (
            "walshadow_snowflake_merge_seconds",
            "Time holding a MERGE permit, including receipt readback.",
            |s| &s.merge_seconds,
        ),
        (
            "walshadow_snowflake_merge_batches",
            "Verified batches in each MERGE.",
            |s| &s.merge_batches,
        ),
        (
            "walshadow_snowflake_merge_rows",
            "Landing rows in each MERGE.",
            |s| &s.merge_rows,
        ),
    ];
    for (name, help, pick) in MERGES {
        let mut family = declare(enc, name, help, MetricType::Histogram)?;
        for &(id, ref s) in tenants {
            let value = pick(s);
            family
                .encode_family(&[("tenant", id)])?
                .encode_histogram::<NoLabelSet>(
                    value.sum,
                    value.count,
                    value.encoded_buckets(),
                    None,
                )?;
        }
    }
    const TRANSPORTS: [&str; 2] = ["streaming", "copy"];
    let mut land = declare(
        enc,
        "walshadow_snowflake_land_seconds",
        "Time from durable enqueue to verification in the landing table.",
        MetricType::Histogram,
    )?;
    for &(id, ref s) in tenants {
        for (transport, (value, _, _)) in TRANSPORTS.into_iter().zip(&s.transfers) {
            land.encode_family(&[("tenant", id), ("transport", transport)])?
                .encode_histogram::<NoLabelSet>(
                    value.sum,
                    value.count,
                    value.encoded_buckets(),
                    None,
                )?;
        }
    }
    let mut attempts = declare(
        enc,
        "walshadow_snowflake_batch_attempts",
        "Delivery attempts by transport and result.",
        MetricType::Counter,
    )?;
    for &(id, ref s) in tenants {
        for (transport, (_, succeeded, failed)) in TRANSPORTS.into_iter().zip(&s.transfers) {
            for (result, n) in [("success", succeeded), ("failure", failed)] {
                attempts
                    .encode_family(&[("tenant", id), ("transport", transport), ("result", result)])?
                    .encode_counter::<NoLabelSet, _, u64>(n, None)?;
            }
        }
    }
    gauge_series(
        enc,
        "walshadow_snowflake_schema_barrier_blocked",
        "A schema transition is waiting or has stopped on an error.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.blocked)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_open_snapshots",
        "Snapshot generations still awaiting publication or replay.",
        "tenant",
        tenants
            .iter()
            .map(|(id, s)| (*id, s.generations.open_snapshots)),
    )?;
    counter_pairs(
        enc,
        "walshadow_snowflake_generation_ops",
        "Durable generation journal transitions.",
        ["tenant", "op", "phase"],
        tenants.iter().flat_map(|&(id, ref s)| {
            s.generations
                .counts
                .iter()
                .map(move |(&(op, phase), &n)| ([id, op, phase], n))
        }),
    )?;
    counter_pairs(
        enc,
        "walshadow_snowflake_maintenance_runs",
        "Housekeeping passes by outcome.",
        ["tenant", "result"],
        tenants.iter().flat_map(|&(id, ref s)| {
            [
                ([id, "success"], s.maintenance[0]),
                ([id, "error"], s.maintenance[1]),
            ]
        }),
    )?;
    counter_series(
        enc,
        "walshadow_snowflake_pruned_rows",
        "Rows removed by Snowflake housekeeping.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.pruned_rows)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_credential_mtime_timestamp_seconds",
        "Modification time of the credential last read, in Unix seconds.",
        "tenant",
        tenants
            .iter()
            .map(|(id, s)| (*id, s.traffic.credential_mtime)),
    )?;
    gauge_series(
        enc,
        "walshadow_snowflake_jwt_expiry_timestamp_seconds",
        "Unix expiry of the cached signing JWT, or zero without a cached JWT.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.traffic.jwt_expiry)),
    )?;
    counter_series(
        enc,
        "walshadow_snowflake_rejected_rows",
        "Rows reported rejected by Snowpipe Streaming.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.traffic.rejected_rows)),
    )?;
    counter_series(
        enc,
        "walshadow_snowflake_s3_put_bytes",
        "Bytes uploaded successfully to the Snowflake stage.",
        "tenant",
        tenants.iter().map(|(id, s)| (*id, s.traffic.s3_bytes)),
    )?;
    counter_pairs(
        enc,
        "walshadow_snowflake_s3_errors",
        "Failed Snowflake stage requests.",
        ["tenant", "op"],
        tenants.iter().flat_map(|&(id, ref s)| {
            [
                ([id, "put"], s.traffic.s3_put_errors),
                ([id, "get"], s.traffic.s3_get_errors),
            ]
        }),
    )?;
    counter_pairs(
        enc,
        "walshadow_snowflake_http_responses",
        "HTTP responses from Snowflake by API and status code.",
        ["tenant", "api", "code"],
        tenants.iter().flat_map(|&(id, ref s)| {
            s.traffic
                .responses
                .iter()
                .map(move |((api, code), n)| ([id, *api, code.as_str()], *n))
        }),
    )?;
    counter_pairs(
        enc,
        "walshadow_snowflake_transport_retries",
        "Retries of Snowflake requests and deliveries.",
        ["tenant", "op", "reason"],
        tenants.iter().flat_map(|&(id, ref s)| {
            s.traffic
                .retries
                .iter()
                .map(move |(&(op, reason), &n)| ([id, op, reason], n))
        }),
    )?;
    let mut durations = declare(
        enc,
        "walshadow_snowflake_http_request_seconds",
        "Snowflake request time until response headers or transport failure.",
        MetricType::Histogram,
    )?;
    for &(id, ref s) in tenants {
        for (api, value) in &s.traffic.durations {
            durations
                .encode_family(&[("tenant", id), ("api", *api)])?
                .encode_histogram::<NoLabelSet>(
                    value.sum,
                    value.count,
                    value.encoded_buckets(),
                    None,
                )?;
        }
    }
    let mut family = declare(
        enc,
        "walshadow_snowflake_batches",
        "Durable batches by journal phase.",
        MetricType::Gauge,
    )?;
    for &(id, ref s) in tenants {
        for (phase, count) in ["queued", "verified", "applied"].into_iter().zip(s.phases) {
            family
                .encode_family(&[("tenant", id), ("phase", phase)])?
                .encode_gauge(&count)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emit::stats::EmitterStats;
    use crate::emitter_config::EmitterConfig;
    use crate::tenant::metrics::render_for_test as render;

    const CLICKHOUSE_ONLY_FAMILIES: &[&str] = &[
        "walshadow_emitter_retries_attempted",
        "walshadow_emitter_reconnects",
        "walshadow_inserter_batches_in",
        "walshadow_inserter_ch_seconds",
        "walshadow_cells_inserted",
        "walshadow_replication_latency_seconds",
    ];

    fn mentions_ch(help: &str) -> bool {
        help.to_ascii_lowercase().contains("clickhouse")
            || help
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|token| token == "CH")
    }

    #[test]
    fn render_omits_emitter_destination_samples_while_unknown() {
        let body = render(MetricsSnapshot::default());
        for absent in [
            "walshadow_emitter_rows_total{",
            "walshadow_emitter_blocks_total{",
            "walshadow_emitter_xacts_total{",
            "walshadow_emitter_unsupported_relations_total{",
            "walshadow_snowflake_delivery_seconds",
        ] {
            assert!(!body.contains(absent), "unexpected {absent}\n{body}");
        }

        let ch_body = render(MetricsSnapshot {
            emitter_by_destination: BTreeMap::from([(
                DestinationKind::ClickHouse,
                DestinationEmitterMetrics::default(),
            )]),
            ..MetricsSnapshot::default()
        });
        assert!(
            ch_body.contains("walshadow_emitter_rows_total{destination=\"clickhouse\"} 0"),
            "{ch_body}"
        );
        assert!(
            !ch_body.contains("walshadow_snowflake_delivery_seconds"),
            "{ch_body}"
        );
    }

    #[test]
    fn render_labels_snowflake_emitter_and_omits_ch_from_shared_help() {
        let body = render(MetricsSnapshot {
            emitter_by_destination: BTreeMap::from([(
                DestinationKind::Snowflake,
                DestinationEmitterMetrics {
                    rows: 42,
                    blocks: 7,
                    xacts: 3,
                    unsupported_relations: 5,
                },
            )]),
            snowflake_delivery_seconds_total: 12.5,
            emitter_retries_attempted_total: 1,
            emitter_reconnects_total: 2,
            ..MetricsSnapshot::default()
        });

        for want in [
            "walshadow_emitter_rows_total{destination=\"snowflake\"} 42",
            "walshadow_emitter_blocks_total{destination=\"snowflake\"} 7",
            "walshadow_emitter_xacts_total{destination=\"snowflake\"} 3",
            "walshadow_emitter_unsupported_relations_total{destination=\"snowflake\"} 5",
            "walshadow_snowflake_delivery_seconds_total 12.5",
            "walshadow_inserter_ch_seconds_total 0.0",
            "walshadow_emitter_retries_attempted_total 1",
            "walshadow_emitter_reconnects_total 2",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
        assert!(!body.contains("destination=\"clickhouse\""), "{body}");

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
    fn render_labels_both_destinations_when_mixed() {
        let body = render(MetricsSnapshot {
            emitter_by_destination: BTreeMap::from([
                (
                    DestinationKind::ClickHouse,
                    DestinationEmitterMetrics {
                        rows: 11,
                        blocks: 2,
                        xacts: 4,
                        unsupported_relations: 6,
                    },
                ),
                (
                    DestinationKind::Snowflake,
                    DestinationEmitterMetrics {
                        rows: 22,
                        blocks: 3,
                        xacts: 5,
                        unsupported_relations: 7,
                    },
                ),
            ]),
            ..MetricsSnapshot::default()
        });

        for want in [
            "walshadow_emitter_rows_total{destination=\"clickhouse\"} 11",
            "walshadow_emitter_blocks_total{destination=\"clickhouse\"} 2",
            "walshadow_emitter_xacts_total{destination=\"clickhouse\"} 4",
            "walshadow_emitter_unsupported_relations_total{destination=\"clickhouse\"} 6",
            "walshadow_emitter_rows_total{destination=\"snowflake\"} 22",
            "walshadow_emitter_blocks_total{destination=\"snowflake\"} 3",
            "walshadow_emitter_xacts_total{destination=\"snowflake\"} 5",
            "walshadow_emitter_unsupported_relations_total{destination=\"snowflake\"} 7",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }

    #[test]
    fn emitter_stats_tracks_optional_destination_and_inserter_busy_nanos() {
        let stats = EmitterStats::default();
        assert_eq!(stats.destination(), None);
        assert_eq!(
            stats.set_destination_from_config(&EmitterConfig::default()),
            DestinationKind::ClickHouse
        );
        assert_eq!(stats.destination(), Some(DestinationKind::ClickHouse));
        stats.set_destination(DestinationKind::Snowflake);
        assert_eq!(stats.destination(), Some(DestinationKind::Snowflake));
        stats.destination.store(0, Ordering::Relaxed);
        assert_eq!(stats.destination(), None);

        stats.rows_emitted.store(10, Ordering::Relaxed);
        stats.blocks_sent.store(2, Ordering::Relaxed);
        stats.xacts_committed.store(1, Ordering::Relaxed);
        stats.unsupported_relations.store(3, Ordering::Relaxed);
        stats.inserter_ch_nanos.store(300, Ordering::Relaxed);
        stats.snowflake_delivery_nanos.store(700, Ordering::Relaxed);
        assert_eq!(stats.inserter_busy_nanos(), 1000);

        let counts = DestinationEmitterMetrics {
            rows: 10,
            blocks: 2,
            xacts: 1,
            unsupported_relations: 3,
        };
        let seeded = BTreeMap::from([(DestinationKind::Snowflake, counts)]);
        assert_eq!(
            DestinationEmitterMetrics::by_destination(None, &seeded),
            seeded
        );
        assert!(DestinationEmitterMetrics::by_destination(Some(&stats), &seeded).is_empty());
        stats.set_destination(DestinationKind::ClickHouse);
        let base = MetricsSnapshot {
            emitter_by_destination: seeded,
            ..MetricsSnapshot::default()
        };
        let pass = |s: MetricsSnapshot| s;
        let updated = MetricsSnapshot {
            emitter_by_destination: DestinationEmitterMetrics::by_destination(
                Some(&stats),
                &base.emitter_by_destination,
            ),
            ..pass(base)
        };
        assert_eq!(updated.emitter_by_destination.len(), 1);
        assert_eq!(
            updated
                .emitter_by_destination
                .get(&DestinationKind::ClickHouse),
            Some(&counts)
        );
    }

    #[tokio::test]
    async fn seed_destination_sets_stats_and_seeds_snapshot_for_each_destination() {
        use crate::snowflake::slot::RuntimeSlot;
        use crate::snowflake::types::TableSchema;

        let registry = MetricsRegistry::new();
        let stats = EmitterStats::default();
        seed_destination(&registry, &stats, None).await;
        assert_eq!(stats.destination(), None);
        assert!(registry.snapshot().await.emitter_by_destination.is_empty());

        let ch_cfg = EmitterConfig::default();
        seed_destination(&registry, &stats, Some(&ch_cfg)).await;
        assert_eq!(stats.destination(), Some(DestinationKind::ClickHouse));
        assert_eq!(
            registry.snapshot().await.emitter_by_destination,
            BTreeMap::from([(
                DestinationKind::ClickHouse,
                DestinationEmitterMetrics::default()
            )])
        );

        let dir = tempfile::tempdir().unwrap();
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            columns: vec![],
            key_indexes: vec![],
            relation_oid: 1,
        };
        let (runtime, _rx) =
            crate::snowflake::runtime::tests::test_outbox_runtime(dir.path(), &schema).await;
        let sf_cfg = EmitterConfig {
            snowflake: RuntimeSlot::of(runtime),
            ..EmitterConfig::default()
        };
        let sf_registry = MetricsRegistry::new();
        let sf_stats = EmitterStats::default();
        seed_destination(&sf_registry, &sf_stats, Some(&sf_cfg)).await;
        assert_eq!(sf_stats.destination(), Some(DestinationKind::Snowflake));
        assert_eq!(
            sf_registry.snapshot().await.emitter_by_destination,
            BTreeMap::from([(
                DestinationKind::Snowflake,
                DestinationEmitterMetrics::default()
            )])
        );
    }

    #[test]
    fn encode_emitter_propagates_failing_writer() {
        struct FailAfter {
            writes: usize,
        }
        impl fmt::Write for FailAfter {
            fn write_str(&mut self, _s: &str) -> fmt::Result {
                if self.writes == 0 {
                    return Err(fmt::Error);
                }
                self.writes -= 1;
                Ok(())
            }
        }
        let snap = MetricsSnapshot {
            emitter_by_destination: BTreeMap::from([
                (
                    DestinationKind::ClickHouse,
                    DestinationEmitterMetrics {
                        rows: 1,
                        blocks: 2,
                        xacts: 3,
                        unsupported_relations: 4,
                    },
                ),
                (
                    DestinationKind::Snowflake,
                    DestinationEmitterMetrics {
                        rows: 5,
                        blocks: 6,
                        xacts: 7,
                        unsupported_relations: 8,
                    },
                ),
            ]),
            snowflake_delivery_seconds_total: 1.5,
            ..MetricsSnapshot::default()
        };
        let mut registry = Registry::default();
        registry.register_collector(Box::new(SnapshotCollector(snap)));
        let mut whole = FailAfter { writes: usize::MAX };
        text::encode(&mut whole, &registry).unwrap();
        let total = usize::MAX - whole.writes;
        for writes in 0..total {
            let mut w = FailAfter { writes };
            assert!(
                text::encode(&mut w, &registry).is_err(),
                "prefix {writes} must fail"
            );
        }
    }
}
