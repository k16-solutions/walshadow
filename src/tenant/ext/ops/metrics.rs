//! k16 fork: `tenant=` labelled series, attached to `ops::metrics` as its
//! `tenant` child module. See FORK.md.

use super::*;
use crate::tenant::reason::DetachReason;

#[derive(Debug, Clone)]
pub struct TenantLoadMetrics {
    pub copy_limit: u64,
    pub copy_active: u64,
    pub copy_waits: u64,
    pub memory: Option<TenantMemoryMetrics>,
}

#[derive(Debug, Clone)]
pub struct TenantMemoryMetrics {
    pub max: u64,
    pub resident: u64,
    pub xact_per_tenant: u64,
    pub payload_limit: u64,
    pub output_limit: u64,
    pub waits: u64,
    pub overshoots: u64,
}

impl MetricsRegistry {
    pub(super) async fn fill_registry_metrics(&self, snapshot: &mut MetricsSnapshot) {
        snapshot.tenant_registry_rejected_rows = self.registry_rejections.read().await.len() as u64;
    }
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct TenantMetrics {
    pub id: String,
    pub dbname: String,
    pub phase: &'static str,
    pub destination: crate::snowflake::config::DestinationKind,
    pub attached: bool,
    pub ack_lsn: u64,
    pub resume_safe_lsn: u64,
    pub lag_bytes: u64,
    pub queue_depth: u64,
    pub xacts_active: u64,
    pub backfill_copy_rows: u64,
    pub detach_reason: Option<DetachReason>,
    pub detach_detail: Option<String>,
    pub detached_at: Option<u64>,
    pub next_retry_at: Option<u64>,
    pub evictions: [u64; DetachReason::COUNT],
    pub rows_emitted: u64,
    pub decoder_commit_lsn: u64,
    pub xact_bytes_in_memory: u64,
    pub spill_xacts_active: u64,
    pub spill_bytes_active: u64,
    pub drain_resident_bytes: u64,
    pub toast_xact_spool_bytes: u64,
    pub resident_payload_bytes: u64,
    pub memory_budget_waits_total: u64,
    pub memory_budget_overshoots_total: u64,
    pub buffer_bytes: [u64; 2],
    pub oracle_blocks_total: u64,
    pub oracle_rows_total: u64,
    pub oracle_errors_total: u64,
    pub oracle_conversion_errors_total: u64,
    /// Highest acknowledged commit `xact_time` (PG epoch µs); `None` until a commit is acknowledged
    pub ack_commit_ts: Option<i64>,
    pub replication_latency: HistogramSnapshot,
}

impl TenantMetrics {
    pub const BUFFER_LABELS: [&'static str; 2] = ["insert_output", "batcher_open"];
}

type Pick = fn(&TenantMetrics) -> u64;

const MINIMAL_GAUGES: [(&str, &str, Pick); 6] = [
    (
        "walshadow_tenant_ack_lsn",
        "Tenant's contiguous destination acknowledgment.",
        |t| t.ack_lsn,
    ),
    (
        "walshadow_tenant_resume_safe_lsn",
        "Lowest position a restart replays for this tenant; the slot holds WAL back to the least of these.",
        |t| t.resume_safe_lsn,
    ),
    (
        "walshadow_tenant_lag_bytes",
        "Bytes between the pump's routing position and the tenant's resume floor.",
        |t| t.lag_bytes,
    ),
    (
        "walshadow_tenant_queue_depth",
        "Records queued for the tenant's decoder.",
        |t| t.queue_depth,
    ),
    (
        "walshadow_tenant_xacts_active",
        "Transactions the tenant is buffering.",
        |t| t.xacts_active,
    ),
    (
        "walshadow_tenant_backfill_copy_rows",
        "Rows the tenant's COPY initial loads shipped.",
        |t| t.backfill_copy_rows,
    ),
];

const PIPELINE_GAUGES: [(&str, &str, Pick); 7] = [
    (
        "walshadow_tenant_decoder_commit_lsn",
        "Highest commit drained for this tenant.",
        |t| t.decoder_commit_lsn,
    ),
    (
        "walshadow_tenant_xact_bytes_in_memory",
        "Allocated bytes held in memory across the tenant's buffered xacts.",
        |t| t.xact_bytes_in_memory,
    ),
    (
        "walshadow_tenant_spill_xacts_active",
        "Tenant xacts with at least one entry currently in their spill file.",
        |t| t.spill_xacts_active,
    ),
    (
        "walshadow_tenant_spill_bytes_active",
        "Bytes currently held across the tenant's active xact spill files.",
        |t| t.spill_bytes_active,
    ),
    (
        "walshadow_tenant_drain_resident_bytes",
        "Bytes resident inside the tenant's active commit drain (heads + chunk generations + mirror rows).",
        |t| t.drain_resident_bytes,
    ),
    (
        "walshadow_tenant_toast_xact_spool_bytes",
        "Bytes in the tenant's transaction TOAST body spool files (disk, not resident).",
        |t| t.toast_xact_spool_bytes,
    ),
    (
        "walshadow_tenant_resident_payload_bytes",
        "Bytes held by live memory-budget permits across the tenant's pipeline stages.",
        |t| t.resident_payload_bytes,
    ),
];

const PIPELINE_COUNTERS: [(&str, &str, Pick); 6] = [
    (
        "walshadow_tenant_memory_budget_waits_total",
        "Tenant memory-budget acquisitions that waited for a release.",
        |t| t.memory_budget_waits_total,
    ),
    (
        "walshadow_tenant_memory_budget_overshoots_total",
        "Tenant requests above a budget compartment, admitted with only the satisfiable share metered.",
        |t| t.memory_budget_overshoots_total,
    ),
    (
        "walshadow_tenant_oracle_blocks_total",
        "Partial Native blocks the extension returned and validated for this tenant.",
        |t| t.oracle_blocks_total,
    ),
    (
        "walshadow_tenant_oracle_rows_total",
        "Rows carried by the tenant's oracle blocks.",
        |t| t.oracle_rows_total,
    ),
    (
        "walshadow_tenant_oracle_errors_total",
        "Tenant oracle request, transport, or response-validation failures.",
        |t| t.oracle_errors_total,
    ),
    (
        "walshadow_tenant_oracle_conversion_errors_total",
        "Tenant oracle requests failed on one PG Datum that could not convert.",
        |t| t.oracle_conversion_errors_total,
    ),
];

pub(super) fn encode_tenants(
    snap: &MetricsSnapshot,
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    if let Some(load) = &snap.tenant_load {
        gauge(
            enc,
            "walshadow_tenants_copy_limit",
            "Source COPY slots shared across tenants.",
            load.copy_limit,
        )?;
        gauge(
            enc,
            "walshadow_tenants_copy_active",
            "Source COPY slots in use, excluding live TOAST seeds.",
            load.copy_active,
        )?;
        counter(
            enc,
            "walshadow_tenants_copy_waits_total",
            "Requests that waited for a shared COPY slot.",
            load.copy_waits,
        )?;
        if let Some(m) = &load.memory {
            gauge(
                enc,
                "walshadow_tenants_max_resident_bytes",
                "Configured cluster limit for buffered transactions, payload and insert output.",
                m.max,
            )?;
            gauge(
                enc,
                "walshadow_tenants_resident_bytes",
                "Bytes held by tenant transaction buffers and shared payload and output permits.",
                m.resident,
            )?;
            gauge(
                enc,
                "walshadow_tenants_xact_buffer_max_bytes",
                "Per-tenant transaction spill threshold under the cluster limit.",
                m.xact_per_tenant,
            )?;
            gauge(
                enc,
                "walshadow_tenants_payload_limit_bytes",
                "Cluster limit for decoded payloads.",
                m.payload_limit,
            )?;
            gauge(
                enc,
                "walshadow_tenants_output_limit_bytes",
                "Cluster limit for insert output and seal workspace.",
                m.output_limit,
            )?;
            counter(
                enc,
                "walshadow_tenants_memory_waits_total",
                "Reservations that waited on a shared memory pool.",
                m.waits,
            )?;
            counter(
                enc,
                "walshadow_tenants_memory_overshoots_total",
                "Requests above a payload or output compartment or reservation.",
                m.overshoots,
            )?;
        }
    }
    let tenants = &snap.tenants;
    if tenants.is_empty() {
        return Ok(());
    }
    let mut info = declare(
        enc,
        "walshadow_tenant_info",
        "Configured tenant: followed database, lifecycle phase and destination.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        info.encode_family(&[
            ("tenant", t.id.as_str()),
            ("dbname", t.dbname.as_str()),
            ("phase", t.phase),
            ("destination", t.destination.label()),
        ])?
        .encode_gauge(&1u64)?;
    }
    for (name, help, pick) in MINIMAL_GAUGES {
        gauge_series(
            enc,
            name,
            help,
            "tenant",
            tenants.iter().map(|t| (t.id.as_str(), pick(t))),
        )?;
    }
    gauge_series(
        enc,
        "walshadow_tenant_ack_commit_timestamp_seconds",
        "Highest source commit time in Unix seconds acknowledged by the tenant (high-water mark). Holds its value while the tenant is idle; absent until a commit is acknowledged, and restarting the daemon clears it until the next commit is acknowledged.",
        "tenant",
        tenants.iter().filter_map(|t| {
            t.ack_commit_ts
                .map(|pg_us| (t.id.as_str(), unix_seconds(pg_us)))
        }),
    )?;
    counter_series(
        enc,
        "walshadow_tenant_rows_emitted_total",
        "Rows the tenant's pipeline delivered to its destination.",
        "tenant",
        tenants.iter().map(|t| (t.id.as_str(), t.rows_emitted)),
    )?;
    let mut latency = declare(
        enc,
        "walshadow_tenant_replication_latency_seconds",
        "Seconds from a transaction's commit on the source to the tenant acknowledging it, one observation per confirmed commit: 1ms doubling to 131s. Clock skew between source and host shifts every sample. Initial loads and table backfills are not counted.",
        MetricType::Histogram,
    )?;
    for t in tenants {
        let value = &t.replication_latency;
        latency
            .encode_family(&[("tenant", t.id.as_str())])?
            .encode_histogram::<NoLabelSet>(
                value.sum,
                value.count,
                value.encoded_buckets(),
                None,
            )?;
    }
    let mut detach_reason = declare(
        enc,
        "walshadow_tenant_detach_reason",
        "Current reason class of a detached tenant.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        if t.phase == "detached"
            && let Some(reason) = t.detach_reason
        {
            detach_reason
                .encode_family(&[("tenant", t.id.as_str()), ("reason", reason.label())])?
                .encode_gauge(&1u64)?;
        }
    }
    let mut evictions = declare(
        enc,
        "walshadow_tenant_evictions_total",
        "Tenant evictions by reason class.",
        MetricType::Counter,
    )?;
    for t in tenants {
        for reason in DetachReason::ALL.into_iter().filter(|r| r.is_eviction()) {
            evictions
                .encode_family(&[("tenant", t.id.as_str()), ("reason", reason.label())])?
                .encode_counter::<NoLabelSet, _, u64>(&t.evictions[reason.index()], None)?;
        }
    }
    let attached: Vec<&TenantMetrics> = tenants.iter().filter(|t| t.attached).collect();
    if attached.is_empty() {
        return Ok(());
    }
    for (name, help, pick) in PIPELINE_GAUGES {
        gauge_series(
            enc,
            name,
            help,
            "tenant",
            attached.iter().map(|t| (t.id.as_str(), pick(t))),
        )?;
    }
    for (name, help, pick) in PIPELINE_COUNTERS {
        counter_series(
            enc,
            name,
            help,
            "tenant",
            attached.iter().map(|t| (t.id.as_str(), pick(t))),
        )?;
    }
    let mut buffers = declare(
        enc,
        "walshadow_tenant_buffer_bytes",
        "Data held right now by a tenant's insert pipeline, by buffer.",
        MetricType::Gauge,
    )?;
    for t in &attached {
        for (buffer, value) in TenantMetrics::BUFFER_LABELS.into_iter().zip(t.buffer_bytes) {
            buffers
                .encode_family(&[("tenant", t.id.as_str()), ("buffer", buffer)])?
                .encode_gauge(&value)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emit::pipeline::ack;
    use crate::emit::pipeline::fatal::Fatal;
    use crate::emit::stats::{EmitterStats, ReplicationLatency};
    use crate::pos::Monotone;
    use crate::tenant::metrics::render_for_test as render;

    #[test]
    fn render_labels_attached_and_omits_pipeline_series_for_inactive() {
        let hist = ReplicationLatency::default();
        hist.observe(2_500_000);
        let out = render(MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "acme".into(),
                    dbname: "acme_db".into(),
                    phase: "active",
                    attached: true,
                    lag_bytes: 7,
                    rows_emitted: 3,
                    decoder_commit_lsn: 0x3200,
                    xact_bytes_in_memory: 1024,
                    spill_xacts_active: 2,
                    spill_bytes_active: 8192,
                    drain_resident_bytes: 2048,
                    toast_xact_spool_bytes: 512,
                    resident_payload_bytes: 4096,
                    memory_budget_waits_total: 4,
                    memory_budget_overshoots_total: 1,
                    buffer_bytes: [50, 60],
                    oracle_blocks_total: 5,
                    oracle_rows_total: 50,
                    oracle_errors_total: 2,
                    oracle_conversion_errors_total: 1,
                    ack_commit_ts: Some(1_500_000),
                    replication_latency: hist.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "globex".into(),
                    dbname: "globex_db".into(),
                    phase: "detached",
                    detach_reason: Some(DetachReason::Lag),
                    evictions: [1, 2, 3, 4, 5, 0],
                    destination: crate::snowflake::config::DestinationKind::Snowflake,
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        for want in [
            "walshadow_tenant_info{tenant=\"acme\",dbname=\"acme_db\",phase=\"active\",destination=\"clickhouse\"} 1",
            "walshadow_tenant_info{tenant=\"globex\",dbname=\"globex_db\",phase=\"detached\",destination=\"snowflake\"} 1",
            "walshadow_tenant_lag_bytes{tenant=\"acme\"} 7",
            "walshadow_tenant_lag_bytes{tenant=\"globex\"} 0",
            "walshadow_tenant_rows_emitted_total{tenant=\"acme\"} 3",
            "walshadow_tenant_rows_emitted_total{tenant=\"globex\"} 0",
            "walshadow_tenant_decoder_commit_lsn{tenant=\"acme\"} 12800",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"acme\"} 1024",
            "walshadow_tenant_spill_xacts_active{tenant=\"acme\"} 2",
            "walshadow_tenant_spill_bytes_active{tenant=\"acme\"} 8192",
            "walshadow_tenant_drain_resident_bytes{tenant=\"acme\"} 2048",
            "walshadow_tenant_toast_xact_spool_bytes{tenant=\"acme\"} 512",
            "walshadow_tenant_resident_payload_bytes{tenant=\"acme\"} 4096",
            "walshadow_tenant_memory_budget_waits_total{tenant=\"acme\"} 4",
            "walshadow_tenant_memory_budget_overshoots_total{tenant=\"acme\"} 1",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"insert_output\"} 50",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"batcher_open\"} 60",
            "walshadow_tenant_oracle_blocks_total{tenant=\"acme\"} 5",
            "walshadow_tenant_oracle_rows_total{tenant=\"acme\"} 50",
            "walshadow_tenant_oracle_errors_total{tenant=\"acme\"} 2",
            "walshadow_tenant_oracle_conversion_errors_total{tenant=\"acme\"} 1",
        ] {
            assert!(out.contains(want), "missing {want}\n{out}");
        }
        for absent in [
            "walshadow_tenant_decoder_commit_lsn{tenant=\"globex\"}",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"globex\"}",
            "walshadow_tenant_drain_resident_bytes{tenant=\"globex\"}",
            "walshadow_tenant_resident_payload_bytes{tenant=\"globex\"}",
            "walshadow_tenant_buffer_bytes{tenant=\"globex\"",
            "walshadow_tenant_oracle_blocks_total{tenant=\"globex\"}",
            "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"globex\"}",
            "walshadow_tenant_catalog_boundary_stalled_lsn",
            "walshadow_tenant_worker_seconds",
        ] {
            assert!(!out.contains(absent), "unexpected {absent}\n{out}");
        }
        assert!(out.contains("# TYPE walshadow_tenant_ack_commit_timestamp_seconds gauge"));
        assert!(out.contains(
            "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"acme\"} 946684801.5"
        ));
        assert!(out.contains("# TYPE walshadow_tenant_replication_latency_seconds histogram"));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"acme\"} 1")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_sum{tenant=\"acme\"} 2.5")
        );
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"2.048\",tenant=\"acme\"} 0"
        ));
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"4.096\",tenant=\"acme\"} 1"
        ));
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"+Inf\",tenant=\"acme\"} 1"
        ));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"globex\"} 0")
        );
        assert!(out.contains(
            "walshadow_tenant_replication_latency_seconds_bucket{le=\"+Inf\",tenant=\"globex\"} 0"
        ));
        assert!(out.contains("walshadow_tenant_detach_reason{tenant=\"globex\",reason=\"lag\"} 1"));
        assert_eq!(
            out.lines()
                .filter(|line| line.starts_with("walshadow_tenant_detach_reason{"))
                .count(),
            1
        );
        assert!(
            out.contains("walshadow_tenant_evictions_total{tenant=\"globex\",reason=\"stall\"} 1")
        );
        assert!(
            out.contains("walshadow_tenant_evictions_total{tenant=\"globex\",reason=\"lag\"} 2")
        );
        assert!(
            out.contains("walshadow_tenant_evictions_total{tenant=\"globex\",reason=\"error\"} 3")
        );
        assert!(
            out.contains("walshadow_tenant_evictions_total{tenant=\"globex\",reason=\"open\"} 4")
        );
        assert!(
            out.contains("walshadow_tenant_evictions_total{tenant=\"globex\",reason=\"attach\"} 5")
        );
    }

    #[tokio::test]
    async fn idle_tenant_holds_last_ack_commit_ts_across_trailing_advances() {
        let now_pg_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
            - walrus::pg::replication::PG_EPOCH_USEC;
        let idle_commit_ts = 10_000_000i64;
        let active_commit_ts = now_pg_us - 500_000;

        let active_ack_lsn = Arc::new(Monotone::default());
        let active_stats = Arc::new(EmitterStats::default());
        let (active_ack, active_collector) = ack::spawn_observed(
            active_ack_lsn.clone(),
            Fatal::new(),
            Some(active_stats.clone()),
        );

        let idle_ack_lsn = Arc::new(Monotone::default());
        let idle_stats = Arc::new(EmitterStats::default());
        let (idle_ack, idle_collector) =
            ack::spawn_observed(idle_ack_lsn.clone(), Fatal::new(), Some(idle_stats.clone()));

        let mut idle_seqs = idle_ack.seqs(0);
        idle_seqs.mark(100, Some(idle_commit_ts));
        idle_ack.wait_through(1).await.unwrap();

        let mut active_seqs = active_ack.seqs(0);
        active_seqs.mark(200, Some(active_commit_ts));
        active_ack.wait_through(1).await.unwrap();

        idle_ack.trailing(900);
        idle_ack_lsn.watch().wait(Pos::new(900)).await.unwrap();

        let later_commit_ts = now_pg_us - 100_000;
        active_seqs.mark(900, Some(later_commit_ts));
        active_ack.wait_through(2).await.unwrap();

        let snap = MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "active".into(),
                    dbname: "active_db".into(),
                    phase: "active",
                    ack_lsn: active_ack_lsn.get().get(),
                    ack_commit_ts: active_ack.probe().borrow().ack_commit_ts,
                    replication_latency: active_stats.replication_latency.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "idle".into(),
                    dbname: "idle_db".into(),
                    phase: "active",
                    ack_lsn: idle_ack_lsn.get().get(),
                    ack_commit_ts: idle_ack.probe().borrow().ack_commit_ts,
                    replication_latency: idle_stats.replication_latency.snapshot(1e6),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "fresh".into(),
                    dbname: "fresh_db".into(),
                    phase: "priming",
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let out = render(snap);
        let idle_ts_line = format!(
            "walshadow_tenant_ack_commit_timestamp_seconds{{tenant=\"idle\"}} {}",
            unix_seconds(idle_commit_ts)
        );
        let active_ts_line = format!(
            "walshadow_tenant_ack_commit_timestamp_seconds{{tenant=\"active\"}} {}",
            unix_seconds(later_commit_ts)
        );
        assert!(out.contains("walshadow_tenant_ack_lsn{tenant=\"idle\"} 900"));
        assert!(out.contains(&idle_ts_line));
        assert!(out.contains(&active_ts_line));
        assert!(!out.contains("walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"fresh\"}"));
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"idle\"} 1")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"active\"} 2")
        );
        assert!(
            out.contains("walshadow_tenant_replication_latency_seconds_count{tenant=\"fresh\"} 0")
        );

        drop((active_seqs, active_ack, idle_seqs, idle_ack));
        active_collector.await.unwrap();
        idle_collector.await.unwrap();
    }

    #[test]
    fn inactive_only_tenants_omit_pipeline_families() {
        let out = render(MetricsSnapshot {
            tenants: vec![TenantMetrics {
                id: "idle".into(),
                dbname: "idle_db".into(),
                phase: "pending",
                ..Default::default()
            }],
            ..Default::default()
        });
        assert!(
            out.contains(
                "walshadow_tenant_info{tenant=\"idle\",dbname=\"idle_db\",phase=\"pending\",destination=\"clickhouse\"} 1"
            ),
            "{out}"
        );
        assert!(out.contains("walshadow_tenant_lag_bytes{tenant=\"idle\"} 0"));
        assert!(!out.contains("walshadow_tenant_xact_bytes_in_memory"));
        assert!(!out.contains("walshadow_tenant_buffer_bytes"));
        assert!(!out.contains("walshadow_tenant_oracle_blocks"));
    }

    #[test]
    fn single_database_layout_keeps_only_the_registry_gauge() {
        let out = render(MetricsSnapshot::default());
        let tenant_metrics: Vec<_> = out
            .lines()
            .filter(|line| {
                line.starts_with("# TYPE walshadow_tenant_")
                    || line.starts_with("walshadow_tenant_")
            })
            .collect();
        assert_eq!(
            tenant_metrics,
            [
                "# TYPE walshadow_tenant_registry_rejected_rows gauge",
                "walshadow_tenant_registry_rejected_rows 0",
            ]
        );
    }

    #[test]
    fn multi_tenant_render_declares_each_family_once_as_valid_openmetrics() {
        let out = render(MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "alpha".into(),
                    dbname: "alpha_db".into(),
                    phase: "active",
                    attached: true,
                    ..Default::default()
                },
                TenantMetrics {
                    id: "beta".into(),
                    dbname: "beta_db".into(),
                    phase: "priming",
                    attached: true,
                    ..Default::default()
                },
                TenantMetrics {
                    id: "gamma".into(),
                    dbname: "gamma_db".into(),
                    phase: "detached",
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        let (families, tail) = out.split_once("# EOF\n").expect("EOF marker");
        assert!(tail.is_empty(), "trailing bytes after EOF: {tail:?}");
        let mut seen: foldhash::HashMap<&str, usize> = foldhash::HashMap::default();
        let mut declared: Option<(&str, &str)> = None;
        let mut helped = "";
        for line in families.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let (name, help) = rest.split_once(' ').expect("HELP text");
                assert!(!help.is_empty(), "{name} has empty HELP");
                helped = name;
                continue;
            }
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').expect("TYPE keyword");
                assert_eq!(name, helped, "TYPE without matching HELP: {line}");
                assert!(matches!(kind, "counter" | "gauge" | "histogram"), "{line}");
                *seen.entry(name).or_default() += 1;
                declared = Some((name, kind));
                continue;
            }
            let (head, value) = line.rsplit_once(' ').expect("sample value");
            let name = head.split_once('{').map_or(head, |(n, _)| n);
            let (family, kind) = declared.expect("sample before TYPE");
            if kind == "counter" {
                assert_eq!(name, format!("{family}_total"), "bad counter name: {line}");
            } else if kind == "gauge" {
                assert_eq!(name, family, "bad gauge name: {line}");
            }
            assert!(value.parse::<f64>().is_ok(), "unparseable value: {line}");
        }
        let dupes: Vec<_> = seen.iter().filter(|(_, n)| **n > 1).collect();
        assert!(dupes.is_empty(), "duplicate families: {dupes:?}");
    }

    #[test]
    fn encode_tenants_propagates_failing_writer() {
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
            tenants: vec![
                TenantMetrics {
                    id: "x".repeat(1 << 16),
                    dbname: "db".into(),
                    phase: "active",
                    attached: true,
                    ..Default::default()
                },
                TenantMetrics {
                    id: "y".into(),
                    dbname: "db2".into(),
                    phase: "detached",
                    ..Default::default()
                },
            ],
            ..Default::default()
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
