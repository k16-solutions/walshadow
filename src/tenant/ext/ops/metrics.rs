//! k16 fork: `tenant=` labelled series, attached to `ops::metrics` as its
//! `tenant` child module. See FORK.md.

use super::*;

macro_rules! encode_tenant_metric {
    ($enc:expr, $tenants:expr, counter, $name:expr, $help:expr, $field:ident) => {
        counter_series(
            $enc,
            $name,
            $help,
            "tenant",
            $tenants.iter().map(|t| (t.id.as_str(), t.$field)),
        )?
    };
    ($enc:expr, $tenants:expr, gauge, $name:expr, $help:expr, $field:ident) => {
        gauge_series(
            $enc,
            $name,
            $help,
            "tenant",
            $tenants.iter().map(|t| (t.id.as_str(), t.$field)),
        )?
    };
    (
        $enc:expr, $tenants:expr, counter, $name:expr, $help:expr, $field:ident,
        $key:literal, $labels:expr
    ) => {
        tenant_counter_grid(
            $enc,
            $name,
            $help,
            $key,
            $tenants
                .iter()
                .map(|t| (t.id.as_str(), $labels.into_iter().zip(t.$field))),
        )?
    };
}

macro_rules! tenant_snapshot {
    (
        custom { $($custom:ident: $custom_ty:ty,)* }
        $(
            $kind:ident $field:ident: $ty:ty $([$key:literal = $labels:expr])? = $help:literal,
        )*
    ) => {
        #[derive(Debug, Default, Clone, PartialEq)]
        pub struct TenantMetrics {
            $(pub $custom: $custom_ty,)*
            $(pub $field: $ty,)*
        }

        fn encode_tenant_fields(
            tenants: &[TenantMetrics],
            enc: &mut DescriptorEncoder<'_>,
        ) -> fmt::Result {
            $(encode_tenant_metric!(
                enc,
                tenants,
                $kind,
                concat!("walshadow_tenant_", stringify!($field)),
                $help,
                $field
                $(, $key, $labels)?
            );)*
            Ok(())
        }
    };
}

tenant_snapshot! {
    custom {
        id: String,
        dbname: String,
        phase: &'static str,
        ack_commit_timestamp_seconds: Option<i64>,
        buffer_bytes: [u64; 2],
        worker_seconds: [f64; 5],
    }

    gauge ack_lsn: u64 = "Tenant's contiguous destination acknowledgment.",
    gauge resume_safe_lsn: u64 =
        "Lowest position a restart replays for this tenant; the slot holds WAL back to the least of these.",
    gauge decoder_commit_lsn: u64 = "Highest commit drained for this tenant.",
    gauge lag_bytes: u64 = "Bytes between the pump's routing position and the tenant's resume floor.",
    gauge queue_depth: u64 = "Records queued for the tenant's decoder.",
    gauge xacts_active: u64 = "Transactions the tenant is buffering.",
    gauge xact_bytes_in_memory: u64 =
        "Allocated bytes held in memory across the tenant's buffered xacts.",
    gauge spill_xacts_active: u64 =
        "Tenant xacts with at least one entry currently in their spill file.",
    gauge spill_bytes_active: u64 =
        "Bytes currently held across the tenant's active xact spill files.",
    gauge drain_resident_bytes: u64 =
        "Bytes resident inside the tenant's active commit drain (heads + chunk generations + mirror rows).",
    gauge drain_chunk_resident_bytes: u64 =
        "Chunk-generation share of the tenant's drain_resident_bytes, held until consumers drop.",
    gauge drain_row_resident_bytes: u64 =
        "Mirror-row share of the tenant's drain_resident_bytes, held until store put completes.",
    gauge toast_xact_spool_bytes: u64 =
        "Bytes in the tenant's transaction TOAST body spool files (disk, not resident).",
    gauge resident_payload_bytes: u64 =
        "Bytes held by live memory-budget permits across the tenant's pipeline stages.",
    gauge resident_payload_peak_bytes: u64 =
        "High-water mark of the tenant's resident payload permit bytes.",
    counter memory_budget_waits_total: u64 =
        "Tenant memory-budget acquisitions that waited for a release.",
    counter memory_budget_overshoots_total: u64 =
        "Tenant requests above a budget compartment, admitted with only the satisfiable share metered.",
    counter memory_budget_big_leaf_waits_total: u64 =
        "Tenant large values that waited for another large value to finish.",
    counter spill_evictions_total: u64 = "Tenant evictions in→spill since daemon start.",
    counter xacts_committed_total: u64 =
        "Tenant commits drained that carried buffered rows for mapped tables.",
    counter xacts_aborted_total: u64 =
        "Tenant aborts that discarded buffered rows for mapped tables.",
    counter raw_stash_bytes_by_storage: [u64; 2] ["storage" = ["mem", "spill"]] =
        "Cumulative tenant raw-stash payload bytes by first landing.",
    counter oracle_blocks_total: u64 =
        "Partial Native blocks the extension returned and validated for this tenant.",
    counter oracle_rows_total: u64 = "Rows carried by the tenant's oracle blocks.",
    counter oracle_cells_total: u64 = "Source cells sent for oracle conversion for this tenant.",
    counter oracle_conversion_errors_total: u64 =
        "Tenant oracle requests failed on one PG Datum that could not convert.",
    counter oracle_errors_total: u64 =
        "Tenant oracle request, transport, or response-validation failures.",
    counter catalog_boundary_holds_total: u64 =
        "Publication holds released at catalog-mutating commit boundaries for this tenant.",
    counter catalog_boundary_hold_failures_total: u64 =
        "Tenant catalog-boundary holds interrupted by decoder worker failure.",
    counter catalog_boundary_hold_seconds_total: f64 =
        "Cumulative seconds the pump parked in released catalog-boundary holds for this tenant.",
    gauge catalog_boundary_stalled_lsn: u64 =
        "Target replay LSN of a catalog boundary the shadow has not reached for this tenant, or 0.",
    counter decoder_decoded_total: u64 = "Heap records decoded for this tenant since daemon start.",
    counter decoder_records_by_op: [u64; 5]
        ["op" = ["insert", "update", "hot_update", "delete", "truncate"]] =
        "Tenant decoded heap row changes by operation.",
    counter decoder_buffer_lock_acquires_total: u64 =
        "Tenant acquisitions of the xact-buffer mutex from the per-record decode path.",
    counter decoder_buffer_lock_waits_total: u64 =
        "Tenant xact-buffer mutex acquisitions that had to block.",
    counter decoder_buffer_lock_wait_seconds_total: f64 =
        "Cumulative seconds the tenant's decode path blocked on the xact-buffer mutex.",
    counter decoder_partial_total: u64 =
        "Tenant decoded tuples with prefix/suffix-from-old elided columns.",
    counter decoder_toast_chunks_total: u64 =
        "Tenant TOAST chunks routed into the xact buffer's chunk slot.",
    counter decoder_toast_malformed_total: u64 =
        "Tenant TOAST inserts the decoder could not reinterpret as a chunk.",
    counter decoder_toast_deletes_total: u64 =
        "Tenant DELETE records on toast relations buffered as tombstone rows.",
    counter decoder_catalog_not_found_total: u64 =
        "Tenant heap records skipped because no descriptor covered their relfilenode.",
    counter decoder_skipped_op_total: u64 =
        "Tenant heap records that decoded to no row change.",
    counter decoder_skipped_no_block_total: u64 =
        "Tenant heap records skipped for carrying no block reference.",
    counter toast_stash_buffered_total: u64 =
        "Tenant records on marker-proven invisible filenodes stashed raw for commit-time resolution.",
    counter raw_stash_deferred_total: u64 =
        "Tenant records held raw because their xact tree wrote catalog state earlier in the stream.",
    gauge backfill_copy_rows: u64 = "Rows the tenant's COPY initial loads shipped.",
    counter backfill_copy_bytes_total: u64 =
        "Field payload bytes decoded from source COPY for the tenant's table backfills.",
    counter rows_emitted: u64 = "Rows the tenant's pipeline delivered to its destination.",
    counter emitter_blocks_total: u64 = "Native blocks the tenant's emitter has written.",
    counter emitter_xacts_total: u64 = "Xacts the tenant's emitter has drained.",
    counter emitter_unsupported_relations_total: u64 =
        "Tenant tuples skipped because the source relation has no mapping.",
    counter emitter_deletes_discarded_total: u64 =
        "Tenant DELETE rows dropped because is_deleted = false leaves no marker column.",
    counter emitter_retries_attempted_total: u64 =
        "Failed destination operations retried for this tenant.",
    counter emitter_reconnects_total: u64 =
        "Destination client dials after the first for this tenant.",
    counter queue_jobs_out_total: u64 =
        "DecodeJobs the tenant's queueing worker shipped to its decode pool.",
    counter decode_jobs_in_total: u64 =
        "DecodeJobs the tenant's decode pool has pulled.",
    counter decode_rows_out_total: u64 =
        "Rows the tenant's decode pool routed to its insertbatch builder.",
    counter insertbatch_rows_in_total: u64 =
        "Rows the tenant's insertbatch builder accepted before sealing.",
    counter insertbatch_batches_out_total: u64 =
        "InsertBatches the tenant's builder sealed and pushed to its inserter pool.",
    counter inserter_batches_in_total: u64 =
        "InsertBatches the tenant's inserters finished draining.",
    counter inserter_ch_seconds_total: f64 =
        "Cumulative tenant inserter time inside destination INSERT round trips.",
    counter resident_seal_seconds_total: f64 =
        "Cumulative tenant resolver time serializing and compressing sealed blocks.",
    counter resident_raw_bytes_total: u64 =
        "Serialized block bytes sealed for insertion by this tenant before compression.",
    counter resident_stored_bytes_total: u64 =
        "Bytes allocated for the tenant's sealed blocks while awaiting insertion.",
    counter oracle_resolve_seconds_total: f64 =
        "Cumulative tenant resolver time inside oracle round trips.",
    counter oracle_local_columns_total: u64 =
        "Oracle-routed columns the daemon built locally for this tenant.",
    counter xact_plan_rows_total: u64 = "Routed heaps sealed into transaction plans for this tenant.",
    counter xact_plan_bytes_by_storage: [u64; 2] ["storage" = ["mem", "file"]] =
        "Tenant sealed transaction-plan bytes by final backing.",
    counter xact_plan_failures_total: u64 =
        "Tenant failures during commit planning or deferred encoding across all reasons.",
    counter toast_chunks_stored_total: u64 =
        "Tenant TOAST chunk rows persisted to the chunk store.",
    counter toast_tombstones_stored_total: u64 =
        "Tenant TOAST delete tombstone rows persisted to the chunk store.",
    counter toast_values_fetched_total: u64 =
        "Tenant TOAST values reassembled out of the chunk store.",
    counter toast_fetch_miss_total: u64 =
        "Tenant TOAST resolution failures caused by missing chunks or size mismatches.",
    gauge pending_outstanding_xids: u64 =
        "Transaction ids the tenant's pending rows still wait on.",
    gauge pending_undecidable_xids: u64 =
        "Tenant outstanding transaction ids absent from shadow pg_xact.",
}

impl TenantMetrics {
    pub const BUFFER_LABELS: [&'static str; 2] = ["insert_output", "batcher_open"];
    pub const WORKER_SLOTS: [(&'static str, WorkerState); 5] = [
        ("batcher", WorkerState::Busy),
        ("batcher", WorkerState::Idle),
        ("batcher", WorkerState::BlockedOut),
        ("inserter", WorkerState::Busy),
        ("inserter", WorkerState::Idle),
    ];
}

fn tenant_counter_grid<'a, V, I>(
    enc: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    key: &str,
    rows: impl IntoIterator<Item = (&'a str, I)>,
) -> fmt::Result
where
    V: EncodeCounterValue,
    I: IntoIterator<Item = (&'a str, V)>,
{
    let mut family = declare(enc, name, help, MetricType::Counter)?;
    for (tenant, series) in rows {
        for (label, value) in series {
            family
                .encode_family(&[("tenant", tenant), (key, label)])?
                .encode_counter::<NoLabelSet, _, u64>(&value, None)?;
        }
    }
    Ok(())
}

pub(super) fn encode_tenants(
    tenants: &[TenantMetrics],
    enc: &mut DescriptorEncoder<'_>,
) -> fmt::Result {
    if tenants.is_empty() {
        return Ok(());
    }
    let mut info = declare(
        enc,
        "walshadow_tenant_info",
        "Configured tenant: followed database and lifecycle phase.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        info.encode_family(&[
            ("tenant", t.id.as_str()),
            ("dbname", t.dbname.as_str()),
            ("phase", t.phase),
        ])?
        .encode_gauge(&1u64)?;
    }
    encode_tenant_fields(tenants, enc)?;
    gauge_series(
        enc,
        "walshadow_tenant_ack_commit_timestamp_seconds",
        "Commit time in Unix seconds of the newest transaction acknowledged for the tenant. Absent until its first commit.",
        "tenant",
        tenants.iter().filter_map(|t| {
            t.ack_commit_timestamp_seconds
                .map(|pg_us| (t.id.as_str(), unix_seconds(pg_us)))
        }),
    )?;
    let mut buffers = declare(
        enc,
        "walshadow_tenant_buffer_bytes",
        "Data held right now by a tenant's insert pipeline, by buffer.",
        MetricType::Gauge,
    )?;
    for t in tenants {
        for (buffer, value) in TenantMetrics::BUFFER_LABELS.into_iter().zip(t.buffer_bytes) {
            buffers
                .encode_family(&[("tenant", t.id.as_str()), ("buffer", buffer)])?
                .encode_gauge(&value)?;
        }
    }
    let mut workers = declare(
        enc,
        "walshadow_tenant_worker_seconds_total",
        "Wall time of each tenant's batcher and inserter workers by state.",
        MetricType::Counter,
    )?;
    for t in tenants {
        for ((worker, state), secs) in TenantMetrics::WORKER_SLOTS
            .into_iter()
            .zip(t.worker_seconds)
        {
            workers
                .encode_family(&[
                    ("tenant", t.id.as_str()),
                    ("worker", worker),
                    ("state", state.label()),
                ])?
                .encode_counter::<NoLabelSet, _, u64>(&secs, None)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_labels_every_tenant_series() {
        let out = render(MetricsSnapshot {
            tenants: vec![
                TenantMetrics {
                    id: "acme".into(),
                    dbname: "acme_db".into(),
                    phase: "active",
                    lag_bytes: 7,
                    rows_emitted: 3,
                    xact_bytes_in_memory: 1024,
                    drain_resident_bytes: 2048,
                    resident_payload_bytes: 4096,
                    oracle_blocks_total: 5,
                    decoder_records_by_op: [1, 2, 3, 4, 5],
                    raw_stash_bytes_by_storage: [10, 20],
                    xact_plan_bytes_by_storage: [30, 40],
                    buffer_bytes: [50, 60],
                    worker_seconds: [1.0, 2.0, 3.0, 4.0, 5.0],
                    ack_commit_timestamp_seconds: Some(1_500_000),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "globex".into(),
                    dbname: "globex_db".into(),
                    phase: "detached",
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        for want in [
            "walshadow_tenant_info{tenant=\"acme\",dbname=\"acme_db\",phase=\"active\"} 1",
            "walshadow_tenant_info{tenant=\"globex\",dbname=\"globex_db\",phase=\"detached\"} 1",
            "walshadow_tenant_lag_bytes{tenant=\"acme\"} 7",
            "walshadow_tenant_rows_emitted_total{tenant=\"acme\"} 3",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"acme\"} 1024",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"globex\"} 0",
            "walshadow_tenant_drain_resident_bytes{tenant=\"acme\"} 2048",
            "walshadow_tenant_resident_payload_bytes{tenant=\"acme\"} 4096",
            "walshadow_tenant_oracle_blocks_total{tenant=\"acme\"} 5",
            "walshadow_tenant_decoder_records_total{tenant=\"acme\",op=\"hot_update\"} 3",
            "walshadow_tenant_raw_stash_bytes_total{tenant=\"acme\",storage=\"spill\"} 20",
            "walshadow_tenant_xact_plan_bytes_total{tenant=\"acme\",storage=\"file\"} 40",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"insert_output\"} 50",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"batcher_open\"} 60",
            "walshadow_tenant_worker_seconds_total{tenant=\"acme\",worker=\"batcher\",state=\"blocked_out\"} 3.0",
            "walshadow_tenant_worker_seconds_total{tenant=\"acme\",worker=\"inserter\",state=\"busy\"} 4.0",
            "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"acme\"} 946684801.5",
        ] {
            assert!(out.contains(want), "missing {want}\n{out}");
        }
        assert!(
            !out.contains("walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"globex\"}"),
            "unset commit timestamp must be omitted: {out}"
        );
    }

    #[test]
    fn single_database_layout_omits_tenant_families() {
        let out = render(MetricsSnapshot::default());
        assert!(
            !out.contains("walshadow_tenant_"),
            "single-database render must not emit tenant families:\n{out}"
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
                    ack_commit_timestamp_seconds: Some(2_000_000),
                    ..Default::default()
                },
                TenantMetrics {
                    id: "beta".into(),
                    dbname: "beta_db".into(),
                    phase: "priming",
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
            tenants: vec![TenantMetrics {
                id: "x".repeat(1 << 16),
                dbname: "db".into(),
                phase: "active",
                ack_commit_timestamp_seconds: Some(1_000_000),
                ..Default::default()
            }],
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
