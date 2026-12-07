use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::atomic_stats::HistogramSnapshot;
use crate::budget::MemoryBudget;
use crate::decode::decoder_sink::{DecoderStats, SkipReason};
use crate::emit::pipeline::row_ledger::TableRowCounts;
use crate::emit::stats::EmitterStats;
use crate::ops::metrics::{Buffer, MetricsSnapshot, SkippedRel, TenantMetrics, WorkerState};
use crate::ops::oracle::OracleStats;
use crate::pos::{Drain, Pos};
use crate::source::boundary_hold::BoundaryHoldStats;
use crate::xact::xact_buffer::{XactBuffer, XactBufferStats};

const UNMAPPED_STATUS_ROWS: usize = 20;

const EMITTER_WORKER_SLOTS: [(&str, WorkerState); 5] = [
    ("batcher", WorkerState::Busy),
    ("batcher", WorkerState::Idle),
    ("batcher", WorkerState::BlockedOut),
    ("inserter", WorkerState::Busy),
    ("inserter", WorkerState::Idle),
];

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DrainResidentBytes {
    pub total: u64,
    pub chunks: u64,
    pub rows: u64,
    pub spool: u64,
}

impl DrainResidentBytes {
    pub fn from_buffer(b: &XactBuffer) -> Self {
        Self {
            total: b.drain_resident_bytes(),
            chunks: b.drain_chunk_resident_bytes(),
            rows: b.drain_row_resident_bytes(),
            spool: b.toast_spool_bytes(),
        }
    }
}

pub struct AttachedTenantMetrics<'a> {
    pub id: &'a str,
    pub dbname: &'a str,
    pub phase: &'static str,
    pub ack_lsn: u64,
    pub resume_safe_lsn: u64,
    pub lag_bytes: u64,
    pub queue_depth: u64,
    pub ack_commit_ts: Option<i64>,
    pub xact_stats: XactBufferStats,
    pub drain_resident: DrainResidentBytes,
    pub budget: Option<&'a MemoryBudget>,
    pub oracle: Option<&'a OracleStats>,
    pub decoder: &'a DecoderStats,
    pub emitter: Option<&'a EmitterStats>,
    pub boundary_hold: &'a BoundaryHoldStats,
}

pub struct RetiredTenant<'a> {
    pub xact_stats: &'a XactBufferStats,
    pub budget: Option<&'a MemoryBudget>,
    pub oracle: Option<&'a OracleStats>,
    pub decoder: &'a DecoderStats,
    pub emitter: Option<&'a EmitterStats>,
    pub boundary_hold: &'a BoundaryHoldStats,
}

pub enum TenantMetricsEntry<'a> {
    Attached(Box<AttachedTenantMetrics<'a>>),
    Inactive {
        id: &'a str,
        dbname: &'a str,
        phase: &'static str,
    },
}

#[derive(Default)]
pub struct TenantAggregator {
    resident_payload_peak_bytes: u64,
    retired: CounterTotals,
}

fn ld(a: &AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

fn add_arr<const N: usize>(dst: &mut [u64; N], src: [u64; N]) {
    for (d, s) in dst.iter_mut().zip(src) {
        *d += s;
    }
}

fn add_table_counts(
    dst: &mut BTreeMap<(String, String), u64>,
    src: &TableRowCounts,
    db_name: &dyn Fn(u32) -> String,
) {
    for (key, rows) in src.snapshot() {
        *dst.entry((db_name(key.db_oid), key.rel.to_string()))
            .or_default() += rows;
    }
}

fn sorted_pairs<A: Ord, B: Ord>(map: BTreeMap<(A, B), u64>) -> Vec<(A, B, u64)> {
    let mut rows: Vec<_> = map.into_iter().collect();
    rows.sort_unstable_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
    rows.into_iter().map(|((a, b), n)| (a, b, n)).collect()
}

macro_rules! scalar_counter_group {
    (
        struct $name:ident ($src_ty:ty) {
            u64 { $($field:ident => $($src_field:ident).+,)* }
            nanos { $($sec_field:ident => $($sec_src_field:ident).+,)* }
        }
    ) => {
        #[derive(Default, Clone)]
        struct $name {
            $($field: u64,)*
            $($sec_field: u64,)*
        }

        impl $name {
            fn add(&mut self, s: &$src_ty) {
                $(self.$field += ld(&s.$($src_field).+);)*
                $(self.$sec_field += ld(&s.$($sec_src_field).+);)*
            }

            fn write_into(self, snap: &mut MetricsSnapshot) {
                $(snap.$field = self.$field;)*
                $(snap.$sec_field = self.$sec_field as f64 / 1e9;)*
            }
        }
    };
}

scalar_counter_group! {
    struct DecoderScalars (DecoderStats) {
        u64 {
            decoder_decoded_total => decoded,
            decoder_buffer_lock_acquires_total => buffer_lock_acquires,
            decoder_buffer_lock_waits_total => buffer_lock_waits,
            decoder_partial_total => partial,
            decoder_toast_chunks_total => toast_chunks_buffered,
            decoder_toast_malformed_total => toast_chunks_malformed,
            decoder_toast_deletes_total => toast_chunk_deletes,
            decoder_catalog_not_found_total => catalog_not_found,
            decoder_skipped_op_total => skipped_op,
            decoder_skipped_no_block_total => skipped_no_block,
            toast_stash_buffered_total => toast_stash_buffered,
            raw_stash_deferred_total => raw_stash_deferred,
        }
        nanos {
            decoder_buffer_lock_wait_seconds_total => buffer_lock_wait_nanos,
        }
    }
}

scalar_counter_group! {
    struct EmitterScalars (EmitterStats) {
        u64 {
            pending_rows_total => pending_rows,
            pending_tables_total => pending_tables,
            pending_tables_dropped_total => pending_tables_dropped,
            pending_xacts_settled_total => pending_xacts_settled,
            toast_chunk_puts_total => toast_chunk_puts,
            toast_chunks_stored_total => toast_chunks_stored,
            toast_tombstones_stored_total => toast_tombstones_stored,
            toast_values_fetched_total => toast_values_fetched,
            toast_value_fetch_batches_total => toast_value_fetch_batches,
            toast_values_read_ahead_total => toast_values_read_ahead,
            toast_image_rows_mirrored_total => toast_image_rows_mirrored,
            toast_values_filled_superseded_total => toast_values_filled_superseded,
            toast_values_filled_mismatch_total => toast_values_filled_mismatch,
            toast_values_filled_generation_total => toast_values_filled_generation,
            toast_values_filled_oversize_total => toast_values_filled_oversize,
            toast_fetch_miss_total => toast_fetch_miss,
            bootstrap_replay_covered_rows_total => bootstrap_replay_covered_rows,
            bootstrap_gate_chunks_gated_total => gate_chunks_gated,
            bootstrap_gate_multixact_emitted_total => gate_multixact_emitted,
            toast_mirror_truncates_total => toast_mirror_truncates,
            toast_mirror_retires_total => toast_mirror_retires,
            toast_rewrite_barriers_total => toast_rewrite_barriers,
            toast_stash_decoded_total => toast_stash_decoded,
            toast_stash_discarded_total => toast_stash_discarded,
            toast_stash_in_place_total => toast_stash_in_place,
            stash_foreign_db_skipped_total => stash_foreign_db_skipped,
            xact_plan_rows => plan_rows,
            emitter_rows_total => rows_emitted,
            backfill_backup_rows_total => backfill_backup_walk.tuples_emitted,
            backfill_backup_bytes_total => backfill_backup_pump.bytes_tapped,
            backfill_copy_rows_total => backfill_copy_rows,
            backfill_copy_bytes_total => backfill_copy_bytes,
            emitter_blocks_total => blocks_sent,
            queue_jobs_out_total => queue_jobs_out,
            decode_jobs_in_total => decode_jobs_in,
            decode_rows_out_total => decode_rows_out,
            insertbatch_rows_in_total => insertbatch_rows_in,
            insertbatch_batches_out_total => insertbatch_batches_out,
            inserter_batches_in_total => inserter_batches_in,
            resident_raw_bytes_total => resident_raw_bytes,
            resident_stored_bytes_total => resident_stored_bytes,
            emitter_xacts_total => xacts_committed,
            emitter_unsupported_relations => unsupported_relations,
            emitter_deletes_discarded => deletes_discarded,
            emitter_retries_attempted_total => retries_attempted,
            emitter_reconnects_total => reconnects,
            oracle_local_columns_total => oracle_local_columns,
        }
        nanos {
            toast_chunk_put_seconds => toast_chunk_put_nanos,
            toast_value_fetch_seconds => toast_value_fetch_nanos,
            toast_value_wait_seconds => toast_value_wait_nanos,
            inserter_ch_seconds_total => inserter_ch_nanos,
            resident_seal_seconds_total => resident_seal_nanos,
            oracle_resolve_seconds_total => oracle_resolve_nanos,
        }
    }
}

scalar_counter_group! {
    struct OracleScalars (OracleStats) {
        u64 {
            oracle_blocks_total => blocks,
            oracle_rows_total => rows,
            oracle_cells_total => cells,
            oracle_conversion_errors_total => conversion_errors,
            oracle_errors_total => errors,
        }
        nanos {}
    }
}

scalar_counter_group! {
    struct BoundaryScalars (BoundaryHoldStats) {
        u64 {
            catalog_boundary_holds_total => holds,
            catalog_boundary_hold_failures_total => failures,
        }
        nanos {
            catalog_boundary_hold_seconds_total => hold_nanos,
        }
    }
}

#[derive(Default, Clone)]
struct CounterTotals {
    spill_evictions_total: u64,
    xacts_committed_total: u64,
    xacts_aborted_total: u64,
    raw_stash_bytes_by_storage: [u64; 2],
    memory_budget_waits_total: u64,
    memory_budget_overshoots_total: u64,
    memory_budget_big_leaf_waits_total: u64,
    oracle: OracleScalars,
    boundary: BoundaryScalars,
    decoder: DecoderScalars,
    decoder_records_by_op: [u64; 5],
    raw_stash_records_by_kind_op: [[u64; 7]; 2],
    skipped_by_rel: BTreeMap<(String, u32, &'static str, SkipReason), u64>,
    has_emitter: bool,
    worker_nanos: [u64; 5],
    emitter: EmitterScalars,
    toast_values_per_fetch: HistogramSnapshot,
    replication_latency_seconds: HistogramSnapshot,
    bootstrap_gate_tuples_by_verdict: [u64; 4],
    xact_plan_bytes_by_storage: [u64; 2],
    xact_plan_failures_by_reason: [u64; 12],
    raw_decode_records_by_kind_op: [[u64; 7]; 2],
    raw_decode_rows_by_op: [u64; 7],
    unmapped_rows_by_table: BTreeMap<(String, String), u64>,
    rows_inserted_by_table: BTreeMap<(String, String), u64>,
    cells_inserted_by_type: BTreeMap<(String, &'static str), u64>,
}

impl CounterTotals {
    fn add_decoder(&mut self, d: &DecoderStats, db_name: &dyn Fn(u32) -> String) {
        self.decoder.add(d);
        add_arr(
            &mut self.decoder_records_by_op,
            [
                &d.inserts,
                &d.updates,
                &d.hot_updates,
                &d.deletes,
                &d.truncates,
            ]
            .map(ld),
        );
        add_arr(
            &mut self.raw_stash_records_by_kind_op[0],
            d.raw_stash_dirty_ops.load(),
        );
        add_arr(
            &mut self.raw_stash_records_by_kind_op[1],
            d.raw_stash_marker_ops.load(),
        );
        for (key, n) in d.skipped_by_rel.snapshot() {
            *self
                .skipped_by_rel
                .entry((db_name(key.db_oid), key.rel_node, key.op, key.reason))
                .or_default() += n;
        }
    }

    fn add_emitter(&mut self, s: &EmitterStats, db_name: &dyn Fn(u32) -> String) {
        self.has_emitter = true;
        self.emitter.add(s);
        add_arr(
            &mut self.worker_nanos,
            [
                &s.batcher_busy_nanos,
                &s.batcher_idle_nanos,
                &s.batcher_send_nanos,
                &s.inserter_ch_nanos,
                &s.inserter_idle_nanos,
            ]
            .map(ld),
        );
        self.toast_values_per_fetch
            .merge(s.toast_values_per_fetch.snapshot(1.0));
        self.replication_latency_seconds
            .merge(s.replication_latency.snapshot(1e6));
        add_arr(
            &mut self.bootstrap_gate_tuples_by_verdict,
            [
                &s.gate_emitted,
                &s.gate_gated,
                &s.gate_deferred,
                &s.gate_pending,
            ]
            .map(ld),
        );
        add_arr(
            &mut self.xact_plan_bytes_by_storage,
            [ld(&s.plan_bytes_mem), ld(&s.plan_bytes_file)],
        );
        add_arr(
            &mut self.xact_plan_failures_by_reason,
            [
                &s.plan_failures_spool,
                &s.plan_failures_fail_closed_image_only,
                &s.plan_failures_fail_closed_malformed,
                &s.plan_failures_fail_closed_unsupported_op,
                &s.plan_failures_stash_ambiguous,
                &s.plan_failures_incomplete_toast,
                &s.plan_failures_missing_stash_resolution,
                &s.plan_failures_detoast,
                &s.plan_failures_partial_update,
                &s.plan_failures_view,
                &s.plan_failures_encode,
                &s.plan_failures_drain,
            ]
            .map(ld),
        );
        add_arr(
            &mut self.raw_decode_records_by_kind_op[0],
            s.raw_decode_toast_ops.load(),
        );
        add_arr(
            &mut self.raw_decode_records_by_kind_op[1],
            s.raw_decode_ordinary_ops.load(),
        );
        add_arr(
            &mut self.raw_decode_rows_by_op,
            s.raw_decode_rows_ops.load(),
        );
        add_table_counts(
            &mut self.unmapped_rows_by_table,
            &s.unmapped_rows_by_table,
            db_name,
        );
        add_table_counts(
            &mut self.rows_inserted_by_table,
            &s.rows_inserted_by_table,
            db_name,
        );
        for (key, n) in s.cells_inserted_by_type.snapshot() {
            *self.cells_inserted_by_type.entry(key).or_default() += n;
        }
    }

    fn add_tenant(&mut self, t: &RetiredTenant<'_>, db_name: &dyn Fn(u32) -> String) {
        self.spill_evictions_total += t.xact_stats.spill_evictions_total;
        self.xacts_committed_total += t.xact_stats.committed_xacts_total;
        self.xacts_aborted_total += t.xact_stats.aborted_xacts_total;
        self.raw_stash_bytes_by_storage[0] += t.xact_stats.raw_stash_bytes_mem;
        self.raw_stash_bytes_by_storage[1] += t.xact_stats.raw_stash_bytes_spill;
        if let Some(b) = t.budget {
            self.memory_budget_waits_total += b.waits_total();
            self.memory_budget_overshoots_total += b.overshoots_total();
            self.memory_budget_big_leaf_waits_total += b.big_leaf_waits_total();
        }
        if let Some(o) = t.oracle {
            self.oracle.add(o);
        }
        self.boundary.add(t.boundary_hold);
        self.add_decoder(t.decoder, db_name);
        if let Some(e) = t.emitter {
            self.add_emitter(e, db_name);
        }
    }

    fn write_into(self, snap: &mut MetricsSnapshot) {
        snap.spill_evictions_total = self.spill_evictions_total;
        snap.xacts_committed_total = self.xacts_committed_total;
        snap.xacts_aborted_total = self.xacts_aborted_total;
        snap.raw_stash_bytes_by_storage = self.raw_stash_bytes_by_storage;
        snap.memory_budget_waits_total = self.memory_budget_waits_total;
        snap.memory_budget_overshoots_total = self.memory_budget_overshoots_total;
        snap.memory_budget_big_leaf_waits_total = self.memory_budget_big_leaf_waits_total;
        self.oracle.write_into(snap);
        self.boundary.write_into(snap);
        self.decoder.write_into(snap);
        snap.decoder_records_by_op = self.decoder_records_by_op;
        snap.raw_stash_records_by_kind_op = self.raw_stash_records_by_kind_op;

        let mut skipped: Vec<_> = self.skipped_by_rel.into_iter().collect();
        skipped.sort_unstable_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
        let mut per_reason: BTreeMap<SkipReason, usize> = BTreeMap::new();
        snap.skipped_records_by_rel = skipped
            .into_iter()
            .filter(|((_, _, _, reason), _)| {
                let seen = per_reason.entry(*reason).or_default();
                *seen += 1;
                *seen <= UNMAPPED_STATUS_ROWS
            })
            .map(|((database, rel_node, op, reason), records)| SkippedRel {
                database,
                rel_node: rel_node.to_string(),
                op,
                reason: reason.label(),
                records,
            })
            .collect();

        if self.has_emitter {
            for ((worker, state), nanos) in EMITTER_WORKER_SLOTS.into_iter().zip(self.worker_nanos)
            {
                let value = nanos as f64 / 1e9;
                if let Some(slot) = snap
                    .worker_seconds
                    .iter_mut()
                    .find(|(w, s, _)| *w == worker && *s == state)
                {
                    slot.2 = value;
                } else {
                    snap.worker_seconds.push((worker, state, value));
                }
            }
        }
        self.emitter.write_into(snap);
        snap.toast_values_per_fetch = self.toast_values_per_fetch;
        snap.replication_latency_seconds = self.replication_latency_seconds;
        snap.bootstrap_gate_tuples_by_verdict = self.bootstrap_gate_tuples_by_verdict;
        snap.xact_plan_bytes_by_storage = self.xact_plan_bytes_by_storage;
        snap.xact_plan_failures_by_reason = self.xact_plan_failures_by_reason;
        snap.raw_decode_records_by_kind_op = self.raw_decode_records_by_kind_op;
        snap.raw_decode_rows_by_op = self.raw_decode_rows_by_op;
        let mut unmapped = sorted_pairs(self.unmapped_rows_by_table);
        unmapped.truncate(UNMAPPED_STATUS_ROWS);
        snap.unmapped_rows_by_table = unmapped;
        snap.rows_inserted_by_table = sorted_pairs(self.rows_inserted_by_table);
        snap.cells_inserted_by_type = sorted_pairs(self.cells_inserted_by_type);
    }
}

fn build_tenant_metrics(t: &AttachedTenantMetrics<'_>) -> TenantMetrics {
    let em = |pick: fn(&EmitterStats) -> &AtomicU64| t.emitter.map_or(0, |s| ld(pick(s)));
    let or = |pick: fn(&OracleStats) -> &AtomicU64| t.oracle.map_or(0, |s| ld(pick(s)));
    TenantMetrics {
        id: t.id.to_owned(),
        dbname: t.dbname.to_owned(),
        phase: t.phase,
        attached: true,
        ack_lsn: t.ack_lsn,
        resume_safe_lsn: t.resume_safe_lsn,
        lag_bytes: t.lag_bytes,
        queue_depth: t.queue_depth,
        xacts_active: t.xact_stats.xacts_active,
        backfill_copy_rows: em(|s| &s.backfill_copy_rows),
        rows_emitted: em(|s| &s.rows_emitted),
        decoder_commit_lsn: t.xact_stats.drain_lsn.get(),
        xact_bytes_in_memory: t.xact_stats.bytes_in_memory,
        spill_xacts_active: t.xact_stats.spill_xacts_active,
        spill_bytes_active: t.xact_stats.spill_bytes_active,
        drain_resident_bytes: t.drain_resident.total,
        toast_xact_spool_bytes: t.drain_resident.spool,
        resident_payload_bytes: t.budget.map_or(0, MemoryBudget::resident_bytes),
        memory_budget_waits_total: t.budget.map_or(0, MemoryBudget::waits_total),
        memory_budget_overshoots_total: t.budget.map_or(0, MemoryBudget::overshoots_total),
        buffer_bytes: [
            em(|s| &s.output_resident_bytes),
            em(|s| &s.batcher_open_bytes),
        ],
        oracle_blocks_total: or(|s| &s.blocks),
        oracle_rows_total: or(|s| &s.rows),
        oracle_errors_total: or(|s| &s.errors),
        oracle_conversion_errors_total: or(|s| &s.conversion_errors),
    }
}

impl TenantAggregator {
    pub fn retire(&mut self, tenant: &RetiredTenant<'_>, db_name: &dyn Fn(u32) -> String) {
        self.retired.add_tenant(tenant, db_name);
    }

    pub fn apply(
        &mut self,
        snap: &mut MetricsSnapshot,
        entries: &[TenantMetricsEntry<'_>],
        bootstrap_oracle: Option<&OracleStats>,
        db_name: &dyn Fn(u32) -> String,
    ) {
        let mut tenant_views = Vec::with_capacity(entries.len());
        let mut totals = self.retired.clone();

        let mut drain_lsn: Option<Pos<Drain>> = None;
        let mut ack_commit_ts: Option<i64> = None;
        let mut stalled_lsn = 0u64;
        let mut xact_active = 0u64;
        let mut xact_bytes_in_memory = 0u64;
        let mut spill_xacts_active = 0u64;
        let mut spill_bytes_active = 0u64;
        let mut drain_resident_bytes = 0u64;
        let mut drain_chunk_resident_bytes = 0u64;
        let mut drain_row_resident_bytes = 0u64;
        let mut toast_xact_spool_bytes = 0u64;
        let mut resident_payload_bytes = 0u64;
        let mut output_resident_bytes = 0u64;
        let mut batcher_open_bytes = 0u64;
        let mut bootstrap_deferred_bytes = 0u64;
        let mut bootstrap_deferred_spool_bytes = 0u64;
        let mut bootstrap_deferred_replay_bytes = 0u64;
        let mut bootstrap_deferred_replayed_bytes = 0u64;
        let mut pending_outstanding_xids = 0u64;
        let mut pending_undecidable_xids = 0u64;

        for entry in entries {
            match entry {
                TenantMetricsEntry::Attached(t) => {
                    tenant_views.push(build_tenant_metrics(t));
                    totals.add_tenant(
                        &RetiredTenant {
                            xact_stats: &t.xact_stats,
                            budget: t.budget,
                            oracle: t.oracle,
                            decoder: t.decoder,
                            emitter: t.emitter,
                            boundary_hold: t.boundary_hold,
                        },
                        db_name,
                    );
                    if t.xact_stats.drain_lsn != Pos::ZERO {
                        drain_lsn = Some(drain_lsn.map_or(t.xact_stats.drain_lsn, |cur| {
                            cur.min(t.xact_stats.drain_lsn)
                        }));
                    }
                    if let Some(ts) = t.ack_commit_ts {
                        ack_commit_ts = Some(ack_commit_ts.map_or(ts, |cur| cur.max(ts)));
                    }
                    stalled_lsn = stalled_lsn.max(ld(&t.boundary_hold.stalled_lsn));
                    xact_active += t.xact_stats.xacts_active;
                    xact_bytes_in_memory += t.xact_stats.bytes_in_memory;
                    spill_xacts_active += t.xact_stats.spill_xacts_active;
                    spill_bytes_active += t.xact_stats.spill_bytes_active;
                    drain_resident_bytes += t.drain_resident.total;
                    drain_chunk_resident_bytes += t.drain_resident.chunks;
                    drain_row_resident_bytes += t.drain_resident.rows;
                    toast_xact_spool_bytes += t.drain_resident.spool;
                    if let Some(b) = t.budget {
                        resident_payload_bytes += b.resident_bytes();
                    }
                    if let Some(s) = t.emitter {
                        output_resident_bytes += ld(&s.output_resident_bytes);
                        batcher_open_bytes += ld(&s.batcher_open_bytes);
                        bootstrap_deferred_bytes += ld(&s.bootstrap_deferred_bytes);
                        bootstrap_deferred_spool_bytes += ld(&s.bootstrap_deferred_spool_bytes);
                        bootstrap_deferred_replay_bytes += ld(&s.bootstrap_deferred_replay_bytes);
                        bootstrap_deferred_replayed_bytes +=
                            ld(&s.bootstrap_deferred_replayed_bytes);
                        pending_outstanding_xids += ld(&s.pending_outstanding_xids);
                        pending_undecidable_xids += ld(&s.pending_undecidable_xids);
                    }
                }
                TenantMetricsEntry::Inactive { id, dbname, phase } => {
                    tenant_views.push(TenantMetrics {
                        id: (*id).to_owned(),
                        dbname: (*dbname).to_owned(),
                        phase,
                        ..Default::default()
                    });
                }
            }
        }
        if let Some(o) = bootstrap_oracle {
            totals.oracle.add(o);
        }

        self.resident_payload_peak_bytes =
            self.resident_payload_peak_bytes.max(resident_payload_bytes);

        snap.tenants = tenant_views;
        snap.decoder_commit_lsn = drain_lsn.unwrap_or(Pos::ZERO);
        snap.emitter_ack_commit_timestamp_seconds = ack_commit_ts;
        snap.catalog_boundary_stalled_lsn = stalled_lsn;
        snap.xact_active = xact_active;
        snap.xact_bytes_in_memory = xact_bytes_in_memory;
        snap.spill_xacts_active = spill_xacts_active;
        snap.spill_bytes_active = spill_bytes_active;
        snap.drain_resident_bytes = drain_resident_bytes;
        snap.drain_chunk_resident_bytes = drain_chunk_resident_bytes;
        snap.drain_row_resident_bytes = drain_row_resident_bytes;
        snap.toast_xact_spool_bytes = toast_xact_spool_bytes;
        snap.resident_payload_bytes = resident_payload_bytes;
        snap.resident_payload_peak_bytes = self.resident_payload_peak_bytes;
        snap.buffer_bytes[Buffer::InsertOutput.index()] = output_resident_bytes;
        snap.buffer_bytes[Buffer::BatcherOpen.index()] = batcher_open_bytes;
        snap.bootstrap_deferred_bytes = bootstrap_deferred_bytes;
        snap.bootstrap_deferred_spool_bytes = bootstrap_deferred_spool_bytes;
        snap.bootstrap_deferred_replay_bytes = bootstrap_deferred_replay_bytes;
        snap.bootstrap_deferred_replayed_bytes = bootstrap_deferred_replayed_bytes;
        snap.pending_outstanding_xids = pending_outstanding_xids;
        snap.pending_undecidable_xids = pending_undecidable_xids;
        totals.write_into(snap);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::heap_decoder::{XLOG_HEAP_DELETE, XLOG_HEAP_INSERT};
    use crate::ops::metrics::render;
    use crate::schema::{RelName, TableKey};
    use crate::xact::xact_buffer::XactBufferConfig;
    use walrus::pg::walparser::{RmId, XLogRecordHeader};

    fn db_label(oid: u32) -> String {
        match oid {
            10 => "acme_db".into(),
            20 => "globex_db".into(),
            _ => format!("db{oid}"),
        }
    }

    fn worker_sec(snap: &MetricsSnapshot, worker: &str, state: WorkerState) -> f64 {
        snap.worker_seconds
            .iter()
            .find(|(w, s, _)| *w == worker && *s == state)
            .map(|(_, _, v)| *v)
            .unwrap()
    }

    fn attached<'a>(
        id: &'a str,
        dbname: &'a str,
        phase: &'static str,
        decoder: &'a DecoderStats,
        boundary_hold: &'a BoundaryHoldStats,
    ) -> AttachedTenantMetrics<'a> {
        AttachedTenantMetrics {
            id,
            dbname,
            phase,
            ack_lsn: 0,
            resume_safe_lsn: 0,
            lag_bytes: 0,
            queue_depth: 0,
            ack_commit_ts: None,
            xact_stats: XactBufferStats::default(),
            drain_resident: DrainResidentBytes::default(),
            budget: None,
            oracle: None,
            decoder,
            emitter: None,
            boundary_hold,
        }
    }

    #[tokio::test]
    async fn two_tenants_under_load_report_distinct_series_and_summed_aggregates() {
        let budget_a = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let budget_b = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let _permit_a = budget_a.acquire(10_000).await;
        let _permit_b = budget_b.acquire(25_000).await;

        let oracle_a = OracleStats::default();
        oracle_a.blocks.store(3, Ordering::Relaxed);
        oracle_a.rows.store(30, Ordering::Relaxed);
        oracle_a.cells.store(90, Ordering::Relaxed);
        oracle_a.conversion_errors.store(1, Ordering::Relaxed);
        oracle_a.errors.store(2, Ordering::Relaxed);

        let oracle_b = OracleStats::default();
        oracle_b.blocks.store(7, Ordering::Relaxed);
        oracle_b.rows.store(70, Ordering::Relaxed);
        oracle_b.cells.store(210, Ordering::Relaxed);
        oracle_b.conversion_errors.store(4, Ordering::Relaxed);
        oracle_b.errors.store(5, Ordering::Relaxed);

        let boot_oracle = OracleStats::default();
        boot_oracle.blocks.store(1, Ordering::Relaxed);

        let decoder_a = DecoderStats::default();
        decoder_a.decoded.store(100, Ordering::Relaxed);
        decoder_a.inserts.store(60, Ordering::Relaxed);
        decoder_a.updates.store(40, Ordering::Relaxed);
        decoder_a
            .buffer_lock_wait_nanos
            .store(500_000_000, Ordering::Relaxed);
        decoder_a
            .raw_stash_dirty_ops
            .add(RmId::Heap as u8, XLOG_HEAP_INSERT, 3);
        decoder_a
            .raw_stash_marker_ops
            .add(RmId::Heap as u8, XLOG_HEAP_DELETE, 2);

        let decoder_b = DecoderStats::default();
        decoder_b.decoded.store(250, Ordering::Relaxed);
        decoder_b.inserts.store(150, Ordering::Relaxed);
        decoder_b.deletes.store(100, Ordering::Relaxed);
        decoder_b
            .buffer_lock_wait_nanos
            .store(1_500_000_000, Ordering::Relaxed);
        decoder_b
            .raw_stash_dirty_ops
            .add(RmId::Heap as u8, XLOG_HEAP_INSERT, 7);
        decoder_b
            .raw_stash_marker_ops
            .add(RmId::Heap as u8, XLOG_HEAP_DELETE, 4);

        let header = XLogRecordHeader {
            resource_manager_id: RmId::Heap as u8,
            info: XLOG_HEAP_INSERT,
            ..Default::default()
        };
        decoder_a.skip(SkipReason::NotCovered, &header, 0x1000, 10, 16401);
        decoder_b.skip(SkipReason::NotCovered, &header, 0x2000, 20, 16402);
        decoder_b.skip(SkipReason::NotCovered, &header, 0x2008, 20, 16402);

        let emitter_a = EmitterStats::default();
        emitter_a.rows_emitted.store(100, Ordering::Relaxed);
        emitter_a.backfill_copy_rows.store(10, Ordering::Relaxed);
        emitter_a.blocks_sent.store(5, Ordering::Relaxed);
        emitter_a
            .inserter_ch_nanos
            .store(1_000_000_000, Ordering::Relaxed);
        emitter_a
            .batcher_busy_nanos
            .store(500_000_000, Ordering::Relaxed);
        emitter_a
            .output_resident_bytes
            .store(1024, Ordering::Relaxed);
        emitter_a.batcher_open_bytes.store(512, Ordering::Relaxed);
        emitter_a.plan_rows.store(50, Ordering::Relaxed);
        emitter_a.plan_failures_spool.store(1, Ordering::Relaxed);
        emitter_a.toast_values_per_fetch.observe(5);
        emitter_a.replication_latency.observe(10_000);
        emitter_a
            .rows_inserted_by_table
            .counter(&TableKey::new(10, RelName::new("public", "orders")))
            .fetch_add(100, Ordering::Relaxed);
        emitter_a
            .unmapped_rows_by_table
            .counter(&TableKey::new(10, RelName::new("public", "skip_a")))
            .fetch_add(4, Ordering::Relaxed);
        emitter_a
            .cells_inserted_by_type
            .counter(&("Int64".into(), "local"))
            .fetch_add(100, Ordering::Relaxed);

        let emitter_b = EmitterStats::default();
        emitter_b.rows_emitted.store(300, Ordering::Relaxed);
        emitter_b.backfill_copy_rows.store(40, Ordering::Relaxed);
        emitter_b.blocks_sent.store(15, Ordering::Relaxed);
        emitter_b
            .inserter_ch_nanos
            .store(3_000_000_000, Ordering::Relaxed);
        emitter_b
            .batcher_busy_nanos
            .store(1_500_000_000, Ordering::Relaxed);
        emitter_b
            .output_resident_bytes
            .store(2048, Ordering::Relaxed);
        emitter_b.batcher_open_bytes.store(1024, Ordering::Relaxed);
        emitter_b.plan_rows.store(120, Ordering::Relaxed);
        emitter_b.plan_failures_drain.store(3, Ordering::Relaxed);
        emitter_b.toast_values_per_fetch.observe(15);
        emitter_b.replication_latency.observe(50_000);
        emitter_b
            .rows_inserted_by_table
            .counter(&TableKey::new(20, RelName::new("public", "invoices")))
            .fetch_add(300, Ordering::Relaxed);
        emitter_b
            .rows_inserted_by_table
            .counter(&TableKey::new(20, RelName::new("public", "items")))
            .fetch_add(100, Ordering::Relaxed);
        emitter_b
            .unmapped_rows_by_table
            .counter(&TableKey::new(20, RelName::new("public", "skip_b")))
            .fetch_add(9, Ordering::Relaxed);
        emitter_b
            .cells_inserted_by_type
            .counter(&("Int64".into(), "local"))
            .fetch_add(250, Ordering::Relaxed);

        let hold_a = BoundaryHoldStats::default();
        hold_a.holds.store(2, Ordering::Relaxed);
        hold_a.hold_nanos.store(500_000_000, Ordering::Relaxed);
        let hold_b = BoundaryHoldStats::default();
        hold_b.holds.store(5, Ordering::Relaxed);
        hold_b.hold_nanos.store(1_500_000_000, Ordering::Relaxed);
        hold_b.stalled_lsn.store(0x5000, Ordering::Relaxed);

        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot {
            buffer_bytes: [777, 1, 2],
            worker_seconds: vec![
                ("pump", WorkerState::Busy, 9.0),
                ("batcher", WorkerState::Busy, 0.1),
            ],
            ..Default::default()
        };
        let entries = [
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack_commit_ts: Some(5_000_000),
                xact_stats: XactBufferStats {
                    xacts_active: 2,
                    bytes_in_memory: 11_000,
                    spill_xacts_active: 1,
                    spill_bytes_active: 30_000,
                    spill_evictions_total: 3,
                    committed_xacts_total: 10,
                    aborted_xacts_total: 1,
                    drain_lsn: Pos::new(0x3200),
                    raw_stash_bytes_mem: 500,
                    raw_stash_bytes_spill: 1500,
                    ..Default::default()
                },
                drain_resident: DrainResidentBytes {
                    total: 8_000,
                    chunks: 5_000,
                    rows: 3_000,
                    spool: 12_000,
                },
                budget: Some(&budget_a),
                oracle: Some(&oracle_a),
                emitter: Some(&emitter_a),
                ..attached("acme", "acme_db", "active", &decoder_a, &hold_a)
            })),
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack_commit_ts: Some(2_000_000),
                xact_stats: XactBufferStats {
                    xacts_active: 5,
                    bytes_in_memory: 29_000,
                    spill_xacts_active: 3,
                    spill_bytes_active: 70_000,
                    spill_evictions_total: 7,
                    committed_xacts_total: 25,
                    aborted_xacts_total: 4,
                    drain_lsn: Pos::new(0x2100),
                    raw_stash_bytes_mem: 1500,
                    raw_stash_bytes_spill: 3500,
                    ..Default::default()
                },
                drain_resident: DrainResidentBytes {
                    total: 17_000,
                    chunks: 10_000,
                    rows: 7_000,
                    spool: 28_000,
                },
                budget: Some(&budget_b),
                oracle: Some(&oracle_b),
                emitter: Some(&emitter_b),
                ..attached("globex", "globex_db", "priming", &decoder_b, &hold_b)
            })),
            TenantMetricsEntry::Inactive {
                id: "initech",
                dbname: "initech_db",
                phase: "detached",
            },
        ];

        agg.apply(&mut snap, &entries, Some(&boot_oracle), &db_label);

        assert_eq!(snap.tenants.len(), 3);
        assert_eq!(snap.xact_active, 7);
        assert_eq!(snap.xact_bytes_in_memory, 40_000);
        assert_eq!(snap.spill_xacts_active, 4);
        assert_eq!(snap.spill_bytes_active, 100_000);
        assert_eq!(snap.decoder_commit_lsn.get(), 0x2100);
        assert_eq!(snap.drain_resident_bytes, 25_000);
        assert_eq!(snap.toast_xact_spool_bytes, 40_000);
        assert_eq!(
            snap.resident_payload_bytes,
            budget_a.resident_bytes() + budget_b.resident_bytes()
        );
        assert_eq!(
            snap.resident_payload_peak_bytes,
            snap.resident_payload_bytes
        );
        assert_eq!(snap.oracle_blocks_total, 11);
        assert_eq!(snap.oracle_rows_total, 100);
        assert_eq!(snap.oracle_errors_total, 7);
        assert_eq!(snap.oracle_conversion_errors_total, 5);
        assert_eq!(snap.catalog_boundary_holds_total, 7);
        assert!((snap.catalog_boundary_hold_seconds_total - 2.0).abs() < 1e-9);
        assert_eq!(snap.catalog_boundary_stalled_lsn, 0x5000);
        assert_eq!(snap.decoder_decoded_total, 350);
        assert_eq!(snap.decoder_records_by_op, [210, 40, 0, 100, 0]);
        assert!((snap.decoder_buffer_lock_wait_seconds_total - 2.0).abs() < 1e-9);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(5_000_000));
        assert_eq!(snap.buffer_bytes, [777, 3072, 1536]);
        assert_eq!(snap.emitter_rows_total, 400);
        assert_eq!(snap.backfill_copy_rows_total, 50);
        assert_eq!(snap.emitter_blocks_total, 20);
        assert_eq!(snap.xact_plan_rows, 170);
        assert_eq!(snap.xact_plan_failures_by_reason[0], 1);
        assert_eq!(snap.xact_plan_failures_by_reason[11], 3);
        assert_eq!(snap.toast_values_per_fetch.count, 2);
        assert_eq!(snap.replication_latency_seconds.count, 2);
        assert_eq!(
            snap.rows_inserted_by_table,
            vec![
                ("globex_db".into(), "public.invoices".into(), 300),
                ("acme_db".into(), "public.orders".into(), 100),
                ("globex_db".into(), "public.items".into(), 100),
            ]
        );
        assert_eq!(
            snap.unmapped_rows_by_table,
            vec![
                ("globex_db".into(), "public.skip_b".into(), 9),
                ("acme_db".into(), "public.skip_a".into(), 4),
            ]
        );
        assert_eq!(
            snap.cells_inserted_by_type,
            vec![("Int64".into(), "local", 350)]
        );
        assert_eq!(snap.skipped_records_by_rel.len(), 2);
        assert_eq!(worker_sec(&snap, "pump", WorkerState::Busy), 9.0);
        assert_eq!(worker_sec(&snap, "batcher", WorkerState::Busy), 2.0);
        assert_eq!(worker_sec(&snap, "inserter", WorkerState::Busy), 4.0);

        let body = render(snap);
        for want in [
            "walshadow_xact_active 7",
            "walshadow_tenant_xacts_active{tenant=\"acme\"} 2",
            "walshadow_tenant_xacts_active{tenant=\"globex\"} 5",
            "walshadow_xact_bytes_in_memory 40000",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"acme\"} 11000",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"globex\"} 29000",
            "walshadow_drain_resident_bytes 25000",
            "walshadow_tenant_drain_resident_bytes{tenant=\"acme\"} 8000",
            "walshadow_tenant_drain_resident_bytes{tenant=\"globex\"} 17000",
            "walshadow_oracle_blocks_total 11",
            "walshadow_tenant_oracle_blocks_total{tenant=\"acme\"} 3",
            "walshadow_tenant_oracle_blocks_total{tenant=\"globex\"} 7",
            "walshadow_buffer_bytes{buffer=\"insert_output\"} 3072",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"insert_output\"} 1024",
            "walshadow_tenant_buffer_bytes{tenant=\"globex\",buffer=\"insert_output\"} 2048",
            "walshadow_position_lsn{at=\"decoder_commit\"} 8448",
            "walshadow_tenant_decoder_commit_lsn{tenant=\"acme\"} 12800",
            "walshadow_tenant_decoder_commit_lsn{tenant=\"globex\"} 8448",
            "walshadow_commit_timestamp_seconds{at=\"ack\"} 946684805.0",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
        assert!(!body.contains("walshadow_tenant_xact_bytes_in_memory{tenant=\"initech\"}"));
    }

    #[tokio::test]
    async fn detaching_tenants_keeps_counters_monotonic_and_zeros_gauges() {
        let budget_a = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let budget_b = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let permit_a = budget_a.acquire(10_000).await;
        let permit_b = budget_b.acquire(20_000).await;

        let (oracle_a, oracle_b) = (OracleStats::default(), OracleStats::default());
        oracle_a.blocks.store(2, Ordering::Relaxed);
        oracle_b.blocks.store(5, Ordering::Relaxed);
        let (dec_a, dec_b) = (DecoderStats::default(), DecoderStats::default());
        dec_a.decoded.store(10, Ordering::Relaxed);
        dec_b.decoded.store(25, Ordering::Relaxed);
        let (hold_a, hold_b) = (BoundaryHoldStats::default(), BoundaryHoldStats::default());
        hold_a.holds.store(1, Ordering::Relaxed);
        hold_b.holds.store(3, Ordering::Relaxed);

        let em_a = EmitterStats::default();
        em_a.rows_emitted.store(40, Ordering::Relaxed);
        em_a.blocks_sent.store(4, Ordering::Relaxed);
        em_a.output_resident_bytes.store(500, Ordering::Relaxed);
        em_a.batcher_busy_nanos
            .store(1_000_000_000, Ordering::Relaxed);
        em_a.inserter_ch_nanos
            .store(2_000_000_000, Ordering::Relaxed);
        em_a.toast_values_per_fetch.observe(3);
        em_a.replication_latency.observe(10_000);

        let em_b = EmitterStats::default();
        em_b.rows_emitted.store(60, Ordering::Relaxed);
        em_b.blocks_sent.store(6, Ordering::Relaxed);
        em_b.output_resident_bytes.store(900, Ordering::Relaxed);
        em_b.batcher_busy_nanos
            .store(3_000_000_000, Ordering::Relaxed);
        em_b.inserter_ch_nanos
            .store(4_000_000_000, Ordering::Relaxed);
        em_b.toast_values_per_fetch.observe(7);
        em_b.replication_latency.observe(20_000);

        let xact_a = XactBufferStats {
            xacts_active: 2,
            bytes_in_memory: 1000,
            committed_xacts_total: 5,
            drain_lsn: Pos::new(0x1000),
            ..Default::default()
        };
        let xact_b = XactBufferStats {
            xacts_active: 3,
            bytes_in_memory: 2000,
            committed_xacts_total: 9,
            drain_lsn: Pos::new(0x2000),
            ..Default::default()
        };

        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot {
            buffer_bytes: [111, 0, 0],
            worker_seconds: vec![("pump", WorkerState::Busy, 1.5)],
            ..Default::default()
        };
        let entry_a = || {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack_commit_ts: Some(1_000_000),
                xact_stats: xact_a.clone(),
                drain_resident: DrainResidentBytes {
                    total: 400,
                    ..Default::default()
                },
                budget: Some(&budget_a),
                oracle: Some(&oracle_a),
                emitter: Some(&em_a),
                ..attached("a", "acme_db", "active", &dec_a, &hold_a)
            }))
        };
        let entry_b = TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
            ack_commit_ts: Some(4_000_000),
            xact_stats: xact_b.clone(),
            drain_resident: DrainResidentBytes {
                total: 600,
                ..Default::default()
            },
            budget: Some(&budget_b),
            oracle: Some(&oracle_b),
            emitter: Some(&em_b),
            ..attached("b", "globex_db", "active", &dec_b, &hold_b)
        }));
        agg.apply(&mut snap, &[entry_a(), entry_b], None, &db_label);
        let peak_both = snap.resident_payload_peak_bytes;
        assert_eq!(snap.emitter_rows_total, 100);
        assert_eq!(worker_sec(&snap, "batcher", WorkerState::Busy), 4.0);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(4_000_000));

        em_b.rows_emitted.fetch_add(5, Ordering::Relaxed);
        em_b.batcher_busy_nanos
            .fetch_add(500_000_000, Ordering::Relaxed);
        agg.retire(
            &RetiredTenant {
                xact_stats: &xact_b,
                budget: Some(&budget_b),
                oracle: Some(&oracle_b),
                decoder: &dec_b,
                emitter: Some(&em_b),
                boundary_hold: &hold_b,
            },
            &db_label,
        );
        drop(permit_b);

        let b_detached = TenantMetricsEntry::Inactive {
            id: "b",
            dbname: "globex_db",
            phase: "detached",
        };
        agg.apply(&mut snap, &[entry_a(), b_detached], None, &db_label);
        assert_eq!(snap.emitter_rows_total, 105);
        assert_eq!(snap.emitter_blocks_total, 10);
        assert_eq!(snap.oracle_blocks_total, 7);
        assert_eq!(snap.decoder_decoded_total, 35);
        assert_eq!(snap.xacts_committed_total, 14);
        assert_eq!(snap.catalog_boundary_holds_total, 4);
        assert_eq!(snap.toast_values_per_fetch.count, 2);
        assert_eq!(snap.replication_latency_seconds.count, 2);
        assert_eq!(worker_sec(&snap, "batcher", WorkerState::Busy), 4.5);
        assert_eq!(worker_sec(&snap, "inserter", WorkerState::Busy), 6.0);
        assert_eq!(snap.xact_active, 2);
        assert_eq!(snap.xact_bytes_in_memory, 1000);
        assert_eq!(snap.drain_resident_bytes, 400);
        assert_eq!(snap.resident_payload_bytes, budget_a.resident_bytes());
        assert_eq!(snap.resident_payload_peak_bytes, peak_both);
        assert_eq!(snap.buffer_bytes, [111, 500, 0]);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(1_000_000));

        em_a.rows_emitted.fetch_add(7, Ordering::Relaxed);
        em_a.inserter_ch_nanos
            .fetch_add(1_000_000_000, Ordering::Relaxed);
        agg.retire(
            &RetiredTenant {
                xact_stats: &xact_a,
                budget: Some(&budget_a),
                oracle: Some(&oracle_a),
                decoder: &dec_a,
                emitter: Some(&em_a),
                boundary_hold: &hold_a,
            },
            &db_label,
        );
        drop(permit_a);

        let none_attached = [
            TenantMetricsEntry::Inactive {
                id: "a",
                dbname: "acme_db",
                phase: "detached",
            },
            TenantMetricsEntry::Inactive {
                id: "b",
                dbname: "globex_db",
                phase: "detached",
            },
        ];
        agg.apply(&mut snap, &none_attached, None, &db_label);
        assert_eq!(snap.emitter_rows_total, 112);
        assert_eq!(snap.toast_values_per_fetch.count, 2);
        assert_eq!(snap.replication_latency_seconds.count, 2);
        assert_eq!(worker_sec(&snap, "batcher", WorkerState::Busy), 4.5);
        assert_eq!(worker_sec(&snap, "inserter", WorkerState::Busy), 7.0);
        assert_eq!(snap.xact_active, 0);
        assert_eq!(snap.resident_payload_bytes, 0);
        assert_eq!(snap.resident_payload_peak_bytes, peak_both);
        assert_eq!(snap.buffer_bytes, [111, 0, 0]);
        assert_eq!(snap.decoder_commit_lsn, Pos::ZERO);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, None);

        let fresh_em_b = EmitterStats::default();
        fresh_em_b.rows_emitted.store(13, Ordering::Relaxed);
        let fresh_dec_b = DecoderStats::default();
        let fresh_hold_b = BoundaryHoldStats::default();
        let reattached = [TenantMetricsEntry::Attached(Box::new(
            AttachedTenantMetrics {
                ack_commit_ts: Some(6_000_000),
                emitter: Some(&fresh_em_b),
                ..attached("b", "globex_db", "active", &fresh_dec_b, &fresh_hold_b)
            },
        ))];
        agg.apply(&mut snap, &reattached, None, &db_label);
        assert_eq!(snap.emitter_rows_total, 125);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(6_000_000));
    }

    #[tokio::test]
    async fn peak_is_high_water_mark_of_summed_residency_and_decoder_commit_ignores_zero() {
        let budget_a = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let budget_b = MemoryBudget::with_leaf_reserve(1024 * 1024, 64 * 1024);
        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();

        let permit_a = budget_a.acquire(10_000).await;
        let expected_a = budget_a.resident_bytes();
        let tick = [
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                xact_stats: XactBufferStats {
                    drain_lsn: Pos::new(0x3200),
                    ..Default::default()
                },
                budget: Some(&budget_a),
                ..attached("a", "acme_db", "active", &dec, &hold)
            })),
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                budget: Some(&budget_b),
                ..attached("b", "globex_db", "priming", &dec, &hold)
            })),
        ];
        agg.apply(&mut snap, &tick, None, &db_label);
        assert_eq!(snap.resident_payload_bytes, expected_a);
        assert_eq!(snap.resident_payload_peak_bytes, expected_a);
        assert_eq!(snap.decoder_commit_lsn, Pos::new(0x3200));

        drop(permit_a);
        let permit_b = budget_b.acquire(25_000).await;
        let expected_b = budget_b.resident_bytes();
        assert!(expected_b > expected_a);
        agg.apply(&mut snap, &tick, None, &db_label);
        assert_eq!(snap.resident_payload_bytes, expected_b);
        assert_eq!(snap.resident_payload_peak_bytes, expected_b);

        drop(permit_b);
        let all_zero = [TenantMetricsEntry::Attached(Box::new(
            AttachedTenantMetrics {
                budget: Some(&budget_a),
                ..attached("a", "acme_db", "active", &dec, &hold)
            },
        ))];
        agg.apply(&mut snap, &all_zero, None, &db_label);
        assert_eq!(snap.resident_payload_bytes, 0);
        assert_eq!(snap.resident_payload_peak_bytes, expected_b);
        assert_eq!(snap.decoder_commit_lsn, Pos::ZERO);
    }

    #[test]
    fn inactive_and_metrics_only_tenants_skip_emitter_worker_rows() {
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot {
            xact_active: 9,
            emitter_rows_total: 42,
            buffer_bytes: [555, 100, 200],
            worker_seconds: vec![("pump", WorkerState::Busy, 3.0)],
            ..Default::default()
        };
        let inactive = [TenantMetricsEntry::Inactive {
            id: "idle",
            dbname: "idle_db",
            phase: "pending",
        }];
        agg.apply(&mut snap, &inactive, None, &db_label);
        assert!(!snap.tenants[0].attached);
        assert_eq!(snap.xact_active, 0);
        assert_eq!(snap.emitter_rows_total, 0);
        assert_eq!(snap.buffer_bytes, [555, 0, 0]);
        assert_eq!(snap.worker_seconds, vec![("pump", WorkerState::Busy, 3.0)]);

        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let bare = [TenantMetricsEntry::Attached(Box::new(attached(
            "metrics_only",
            "bare_db",
            "active",
            &dec,
            &hold,
        )))];
        agg.apply(&mut snap, &bare, None, &db_label);
        assert!(snap.tenants[0].attached);
        assert_eq!(snap.worker_seconds, vec![("pump", WorkerState::Busy, 3.0)]);
    }

    #[test]
    fn drain_resident_reads_buffer_and_skipped_caps_per_reason() {
        let dir = tempfile::tempdir().unwrap();
        let buf = XactBuffer::new(XactBufferConfig::new(dir.path().to_path_buf())).unwrap();
        assert_eq!(
            DrainResidentBytes::from_buffer(&buf),
            DrainResidentBytes::default()
        );

        let dec = DecoderStats::default();
        let header = XLogRecordHeader {
            resource_manager_id: RmId::Heap as u8,
            info: XLOG_HEAP_INSERT,
            ..Default::default()
        };
        for rel in 1..=25 {
            dec.skip(SkipReason::NotCovered, &header, 0x1000, 10, rel);
        }
        dec.skip(SkipReason::Unresolvable, &header, 0x1008, 99, 1);
        let hold = BoundaryHoldStats::default();
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();
        let entries = [TenantMetricsEntry::Attached(Box::new(attached(
            "acme", "acme_db", "active", &dec, &hold,
        )))];
        agg.apply(&mut snap, &entries, None, &db_label);
        let not_covered: Vec<_> = snap
            .skipped_records_by_rel
            .iter()
            .filter(|r| r.reason == "not_covered")
            .collect();
        assert_eq!(not_covered.len(), UNMAPPED_STATUS_ROWS);
        assert!(not_covered.iter().all(|r| r.database == "acme_db"));
        assert!(
            snap.skipped_records_by_rel
                .iter()
                .any(|r| r.reason == "unresolvable" && r.database == "db99")
        );
    }

    #[test]
    fn aggregator_accounts_for_every_metrics_snapshot_field() {
        let mut snap = MetricsSnapshot {
            tenants: vec![TenantMetrics {
                id: "stale".into(),
                ..Default::default()
            }],
            raw_stash_records_by_kind_op: [[1; 7]; 2],
            raw_decode_records_by_kind_op: [[1; 7]; 2],
            unmapped_rows_by_table: vec![("db".into(), "t".into(), 1)],
            rows_inserted_by_table: vec![("db".into(), "t".into(), 1)],
            cells_inserted_by_type: vec![("Int64".into(), "local", 1)],
            skipped_records_by_rel: vec![SkippedRel::default()],
            buffer_bytes: [99, 1, 2],
            decoder_commit_lsn: Pos::new(1),
            catalog_boundary_stalled_lsn: 1,
            emitter_ack_commit_timestamp_seconds: Some(1),
            xact_active: 1,
            xact_bytes_in_memory: 1,
            spill_xacts_active: 1,
            spill_bytes_active: 1,
            drain_resident_bytes: 1,
            drain_chunk_resident_bytes: 1,
            drain_row_resident_bytes: 1,
            toast_xact_spool_bytes: 1,
            resident_payload_bytes: 1,
            resident_payload_peak_bytes: 1,
            memory_budget_waits_total: 1,
            memory_budget_overshoots_total: 1,
            memory_budget_big_leaf_waits_total: 1,
            bootstrap_deferred_bytes: 1,
            bootstrap_deferred_spool_bytes: 1,
            bootstrap_deferred_replay_bytes: 1,
            bootstrap_deferred_replayed_bytes: 1,
            pending_rows_total: 1,
            pending_tables_total: 1,
            pending_tables_dropped_total: 1,
            pending_xacts_settled_total: 1,
            pending_outstanding_xids: 1,
            pending_undecidable_xids: 1,
            spill_evictions_total: 1,
            xacts_committed_total: 1,
            xacts_aborted_total: 1,
            decoder_decoded_total: 1,
            decoder_records_by_op: [1; 5],
            decoder_buffer_lock_acquires_total: 1,
            decoder_buffer_lock_waits_total: 1,
            decoder_buffer_lock_wait_seconds_total: 1.0,
            decoder_partial_total: 1,
            decoder_toast_chunks_total: 1,
            decoder_toast_malformed_total: 1,
            decoder_toast_deletes_total: 1,
            decoder_catalog_not_found_total: 1,
            decoder_skipped_op_total: 1,
            decoder_skipped_no_block_total: 1,
            toast_chunks_stored_total: 1,
            toast_chunk_puts_total: 1,
            toast_chunk_put_seconds: 1.0,
            toast_tombstones_stored_total: 1,
            toast_values_fetched_total: 1,
            toast_value_fetch_batches_total: 1,
            toast_value_fetch_seconds: 1.0,
            toast_values_read_ahead_total: 1,
            toast_value_wait_seconds: 1.0,
            toast_values_per_fetch: HistogramSnapshot {
                buckets: vec![(f64::INFINITY, 1)],
                sum: 1.0,
                count: 1,
            },
            replication_latency_seconds: HistogramSnapshot {
                buckets: vec![(f64::INFINITY, 1)],
                sum: 1.0,
                count: 1,
            },
            toast_image_rows_mirrored_total: 1,
            toast_values_filled_superseded_total: 1,
            toast_values_filled_mismatch_total: 1,
            toast_values_filled_generation_total: 1,
            toast_values_filled_oversize_total: 1,
            toast_fetch_miss_total: 1,
            bootstrap_replay_covered_rows_total: 1,
            bootstrap_gate_tuples_by_verdict: [1; 4],
            bootstrap_gate_chunks_gated_total: 1,
            bootstrap_gate_multixact_emitted_total: 1,
            toast_mirror_truncates_total: 1,
            toast_mirror_retires_total: 1,
            toast_rewrite_barriers_total: 1,
            toast_stash_buffered_total: 1,
            raw_stash_deferred_total: 1,
            toast_stash_decoded_total: 1,
            toast_stash_discarded_total: 1,
            toast_stash_in_place_total: 1,
            stash_foreign_db_skipped_total: 1,
            xact_plan_rows: 1,
            xact_plan_bytes_by_storage: [1; 2],
            xact_plan_failures_by_reason: [1; 12],
            raw_stash_bytes_by_storage: [1; 2],
            raw_decode_rows_by_op: [1; 7],
            backfill_backup_rows_total: 1,
            backfill_backup_bytes_total: 1,
            backfill_copy_rows_total: 1,
            backfill_copy_bytes_total: 1,
            emitter_rows_total: 1,
            emitter_blocks_total: 1,
            emitter_xacts_total: 1,
            emitter_unsupported_relations: 1,
            emitter_deletes_discarded: 1,
            emitter_retries_attempted_total: 1,
            emitter_reconnects_total: 1,
            queue_jobs_out_total: 1,
            decode_jobs_in_total: 1,
            decode_rows_out_total: 1,
            insertbatch_rows_in_total: 1,
            insertbatch_batches_out_total: 1,
            inserter_batches_in_total: 1,
            inserter_ch_seconds_total: 1.0,
            resident_seal_seconds_total: 1.0,
            resident_raw_bytes_total: 1,
            resident_stored_bytes_total: 1,
            oracle_resolve_seconds_total: 1.0,
            oracle_local_columns_total: 1,
            oracle_blocks_total: 1,
            oracle_rows_total: 1,
            oracle_cells_total: 1,
            oracle_conversion_errors_total: 1,
            oracle_errors_total: 1,
            catalog_boundary_holds_total: 1,
            catalog_boundary_hold_failures_total: 1,
            catalog_boundary_hold_seconds_total: 1.0,
            ..Default::default()
        };

        // Exhaustive destructure fails to compile if a new field is added to
        // MetricsSnapshot without classifying it here as tenant-aggregated or session-wide.
        let MetricsSnapshot {
            tenants: _,
            raw_stash_records_by_kind_op: _,
            raw_decode_records_by_kind_op: _,
            unmapped_rows_by_table: _,
            rows_inserted_by_table: _,
            cells_inserted_by_type: _,
            skipped_records_by_rel: _,
            buffer_bytes: _,
            decoder_commit_lsn: _,
            catalog_boundary_stalled_lsn: _,
            emitter_ack_commit_timestamp_seconds: _,
            xact_active: _,
            xact_bytes_in_memory: _,
            spill_xacts_active: _,
            spill_bytes_active: _,
            drain_resident_bytes: _,
            drain_chunk_resident_bytes: _,
            drain_row_resident_bytes: _,
            toast_xact_spool_bytes: _,
            resident_payload_bytes: _,
            resident_payload_peak_bytes: _,
            memory_budget_waits_total: _,
            memory_budget_overshoots_total: _,
            memory_budget_big_leaf_waits_total: _,
            bootstrap_deferred_bytes: _,
            bootstrap_deferred_spool_bytes: _,
            bootstrap_deferred_replay_bytes: _,
            bootstrap_deferred_replayed_bytes: _,
            pending_rows_total: _,
            pending_tables_total: _,
            pending_tables_dropped_total: _,
            pending_xacts_settled_total: _,
            pending_outstanding_xids: _,
            pending_undecidable_xids: _,
            spill_evictions_total: _,
            xacts_committed_total: _,
            xacts_aborted_total: _,
            decoder_decoded_total: _,
            decoder_records_by_op: _,
            decoder_buffer_lock_acquires_total: _,
            decoder_buffer_lock_waits_total: _,
            decoder_buffer_lock_wait_seconds_total: _,
            decoder_partial_total: _,
            decoder_toast_chunks_total: _,
            decoder_toast_malformed_total: _,
            decoder_toast_deletes_total: _,
            decoder_catalog_not_found_total: _,
            decoder_skipped_op_total: _,
            decoder_skipped_no_block_total: _,
            toast_chunks_stored_total: _,
            toast_chunk_puts_total: _,
            toast_chunk_put_seconds: _,
            toast_tombstones_stored_total: _,
            toast_values_fetched_total: _,
            toast_value_fetch_batches_total: _,
            toast_value_fetch_seconds: _,
            toast_values_read_ahead_total: _,
            toast_value_wait_seconds: _,
            toast_values_per_fetch: _,
            replication_latency_seconds: _,
            toast_image_rows_mirrored_total: _,
            toast_values_filled_superseded_total: _,
            toast_values_filled_mismatch_total: _,
            toast_values_filled_generation_total: _,
            toast_values_filled_oversize_total: _,
            toast_fetch_miss_total: _,
            bootstrap_replay_covered_rows_total: _,
            bootstrap_gate_tuples_by_verdict: _,
            bootstrap_gate_chunks_gated_total: _,
            bootstrap_gate_multixact_emitted_total: _,
            toast_mirror_truncates_total: _,
            toast_mirror_retires_total: _,
            toast_rewrite_barriers_total: _,
            toast_stash_buffered_total: _,
            raw_stash_deferred_total: _,
            toast_stash_decoded_total: _,
            toast_stash_discarded_total: _,
            toast_stash_in_place_total: _,
            stash_foreign_db_skipped_total: _,
            xact_plan_rows: _,
            xact_plan_bytes_by_storage: _,
            xact_plan_failures_by_reason: _,
            raw_stash_bytes_by_storage: _,
            raw_decode_rows_by_op: _,
            backfill_backup_rows_total: _,
            backfill_backup_bytes_total: _,
            backfill_copy_rows_total: _,
            backfill_copy_bytes_total: _,
            emitter_rows_total: _,
            emitter_blocks_total: _,
            emitter_xacts_total: _,
            emitter_unsupported_relations: _,
            emitter_deletes_discarded: _,
            emitter_retries_attempted_total: _,
            emitter_reconnects_total: _,
            queue_jobs_out_total: _,
            decode_jobs_in_total: _,
            decode_rows_out_total: _,
            insertbatch_rows_in_total: _,
            insertbatch_batches_out_total: _,
            inserter_batches_in_total: _,
            inserter_ch_seconds_total: _,
            resident_seal_seconds_total: _,
            resident_raw_bytes_total: _,
            resident_stored_bytes_total: _,
            oracle_resolve_seconds_total: _,
            oracle_local_columns_total: _,
            oracle_blocks_total: _,
            oracle_rows_total: _,
            oracle_cells_total: _,
            oracle_conversion_errors_total: _,
            oracle_errors_total: _,
            catalog_boundary_holds_total: _,
            catalog_boundary_hold_failures_total: _,
            catalog_boundary_hold_seconds_total: _,
            records_by_rm_route: _,
            by_database: _,
            config_backfills_pending: _,
            worker_seconds: _,
            errors: _,
            wal_bytes: _,
            crossing_blocked_on: _,
            source_system_id: _,
            source_endpoint_swap_blocked_on: _,
            crossing_detail: _,
            pause_refrozen: _,
            promotion_ready: _,
            promotion_blocked_on: _,
            promotion_target_in_recovery: _,
            promotion_target_replay_lsn: _,
            promotion_target_receive_lsn: _,
            source_received_lsn: _,
            source_server_wal_end_lsn: _,
            filter_lsn: _,
            shadow_replay_lsn: _,
            emitter_ack_lsn: _,
            floor_lsn: _,
            timeline_switch_lsn: _,
            pause_consumed_lsn: _,
            pause_received_lsn: _,
            source_last_commit_timestamp_seconds: _,
            bootstrap_parts_total: _,
            bootstrap_parts_done: _,
            bootstrap_bytes_tapped: _,
            bootstrap_pages_walked: _,
            bootstrap_tuples_emitted: _,
            bootstrap_files_walked: _,
            bootstrap_files_skipped_unmapped: _,
            pump_queue_depth: _,
            queue_records_out_total: _,
            process_cpu_seconds_total: _,
            process_resident_memory_bytes: _,
            process_threads: _,
            uptime_seconds: _,
            bootstrap_attempt: _,
            archive_wal_segments_total: _,
            archive_fetch_seconds_total: _,
            archive_wait_seconds_total: _,
            archive_replay_seconds_total: _,
            archive_restore_active: _,
            source_mode: _,
            source_endpoint_swaps_total: _,
            source_endpoint_swap_failures_total: _,
            source_endpoint_swap_pending: _,
            source_timeline: _,
            floor_timeline: _,
            timeline_switches_total: _,
            timeline_switch_failures_by_reason: _,
            timeline_prefix_bytes_verified_total: _,
            timeline_transition_seconds_total: _,
            shadow_served_timeline: _,
            shadow_replay_timeline: _,
            shadow_apply_lag_bytes: _,
            shadow_apply_lag_seconds: _,
            shadow_stream_active_connections: _,
            shadow_stream_sockets_by_event: _,
        } = &snap;

        TenantAggregator::default().apply(&mut snap, &[], None, &db_label);
        assert!(snap.unmapped_rows_by_table.is_empty());
        assert_eq!(
            render(snap),
            render(MetricsSnapshot {
                buffer_bytes: [99, 0, 0],
                ..Default::default()
            })
        );
    }
}
