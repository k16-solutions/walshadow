use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{Mutex, watch};

use crate::atomic_stats::HistogramSnapshot;
use crate::budget::MemoryBudget;
use crate::decode::decoder_sink::{DecoderStats, SkipReason};
use crate::emit::pipeline::ack::AckSnapshot;
use crate::emit::pipeline::row_ledger::TableRowCounts;
use crate::emit::stats::EmitterStats;
use crate::ops::metrics::{
    Buffer, DestinationEmitterMetrics, MetricsSnapshot, SkippedRel, TenantMetrics, WorkerState,
};
use crate::ops::oracle::OracleStats;
use crate::pos::{Drain, Pos};
use crate::schema::RelName;
use crate::snowflake::config::DestinationKind;
use crate::source::boundary_hold::BoundaryHoldStats;
use crate::xact::xact_buffer::{XactBuffer, XactBufferStats};

const TABLE_SERIES_LIMIT: usize = 20;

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

pub struct BufferSample {
    pub ack: AckSnapshot,
    pub xact_stats: XactBufferStats,
    pub drain_resident: DrainResidentBytes,
    pub resume_safe_lsn: u64,
}

impl BufferSample {
    pub async fn capture(
        ack_probe: &watch::Receiver<AckSnapshot>,
        xact_buffer: &Mutex<XactBuffer>,
    ) -> Self {
        let ack = *ack_probe.borrow();
        let mut b = xact_buffer.lock().await;
        let resume_safe_lsn = b.resume_safe_lsn(ack.ack_lsn).get();
        let xact_stats = b.stats().clone();
        let drain_resident = DrainResidentBytes::from_buffer(&b);
        Self {
            ack,
            xact_stats,
            drain_resident,
            resume_safe_lsn,
        }
    }
}

pub struct AttachedTenantMetrics<'a> {
    pub id: &'a str,
    pub dbname: &'a str,
    pub phase: &'static str,
    pub destination: DestinationKind,
    pub ack: AckSnapshot,
    pub resume_safe_lsn: u64,
    pub lag_bytes: u64,
    pub queue_depth: u64,
    pub xact_stats: XactBufferStats,
    pub drain_resident: DrainResidentBytes,
    pub budget: Option<&'a MemoryBudget>,
    pub oracle: Option<&'a OracleStats>,
    pub decoder: &'a DecoderStats,
    pub emitter: Option<&'a EmitterStats>,
    pub boundary_hold: &'a BoundaryHoldStats,
}

pub struct RetiredTenant<'a> {
    pub xact_stats: Option<&'a XactBufferStats>,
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
        destination: DestinationKind,
    },
}

#[derive(Default, Clone, Copy)]
struct XactCounters {
    spill_evictions_total: u64,
    committed_xacts_total: u64,
    aborted_xacts_total: u64,
    raw_stash_bytes_mem: u64,
    raw_stash_bytes_spill: u64,
}

impl XactCounters {
    fn from_stats(s: &XactBufferStats) -> Self {
        Self {
            spill_evictions_total: s.spill_evictions_total,
            committed_xacts_total: s.committed_xacts_total,
            aborted_xacts_total: s.aborted_xacts_total,
            raw_stash_bytes_mem: s.raw_stash_bytes_mem,
            raw_stash_bytes_spill: s.raw_stash_bytes_spill,
        }
    }
}

struct OverlappingCounters {
    emitter_rows_total: u64,
    replication_latency: HistogramSnapshot,
    backfill_copy_rows_total: u64,
    memory_budget_waits_total: u64,
    memory_budget_overshoots_total: u64,
    oracle_blocks_total: u64,
    oracle_rows_total: u64,
    oracle_errors_total: u64,
    oracle_conversion_errors_total: u64,
}

impl OverlappingCounters {
    fn from_view(v: &TenantMetrics) -> Self {
        Self {
            emitter_rows_total: v.rows_emitted,
            replication_latency: v.replication_latency.clone(),
            backfill_copy_rows_total: v.backfill_copy_rows,
            memory_budget_waits_total: v.memory_budget_waits_total,
            memory_budget_overshoots_total: v.memory_budget_overshoots_total,
            oracle_blocks_total: v.oracle_blocks_total,
            oracle_rows_total: v.oracle_rows_total,
            oracle_errors_total: v.oracle_errors_total,
            oracle_conversion_errors_total: v.oracle_conversion_errors_total,
        }
    }

    fn from_retired(t: &RetiredTenant<'_>) -> Self {
        let em = |pick: fn(&EmitterStats) -> &AtomicU64| t.emitter.map_or(0, |s| ld(pick(s)));
        let or = |pick: fn(&OracleStats) -> &AtomicU64| t.oracle.map_or(0, |s| ld(pick(s)));
        Self {
            emitter_rows_total: em(|s| &s.rows_emitted),
            replication_latency: t
                .emitter
                .map(|s| s.replication_latency.snapshot(1e6))
                .unwrap_or_default(),
            backfill_copy_rows_total: em(|s| &s.backfill_copy_rows),
            memory_budget_waits_total: t.budget.map_or(0, MemoryBudget::waits_total),
            memory_budget_overshoots_total: t.budget.map_or(0, MemoryBudget::overshoots_total),
            oracle_blocks_total: or(|s| &s.blocks),
            oracle_rows_total: or(|s| &s.rows),
            oracle_errors_total: or(|s| &s.errors),
            oracle_conversion_errors_total: or(|s| &s.conversion_errors),
        }
    }
}

#[derive(Default)]
pub struct TenantAggregator {
    resident_payload_peak_bytes: u64,
    retired: CounterTotals,
    last_xact_counters: BTreeMap<String, XactCounters>,
}

fn ld(a: &AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

fn add_arr<const N: usize>(dst: &mut [u64; N], src: [u64; N]) {
    for (d, s) in dst.iter_mut().zip(src) {
        *d += s;
    }
}

type TableCounts = BTreeMap<(Arc<str>, RelName), u64>;

fn add_table_counts(
    dst: &mut TableCounts,
    src: &TableRowCounts,
    db_name: &dyn Fn(u32) -> Arc<str>,
) {
    for (key, rows) in src.snapshot() {
        *dst.entry((db_name(key.db_oid), key.rel)).or_default() += rows;
    }
}

fn by_count<K: Ord>(l: &(K, u64), r: &(K, u64)) -> std::cmp::Ordering {
    r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0))
}

fn table_series(counts: TableCounts) -> Vec<(String, String, u64)> {
    let mut rows: Vec<_> = counts.into_iter().collect();
    if rows.len() > TABLE_SERIES_LIMIT {
        rows.select_nth_unstable_by(TABLE_SERIES_LIMIT, by_count);
        rows.truncate(TABLE_SERIES_LIMIT);
    }
    rows.sort_unstable_by(by_count);
    rows.into_iter()
        .map(|((db, rel), rows)| (db.to_string(), rel.to_string(), rows))
        .collect()
}

fn sorted_pairs<A: Ord, B: Ord>(map: BTreeMap<(A, B), u64>) -> Vec<(A, B, u64)> {
    let mut rows: Vec<_> = map.into_iter().collect();
    rows.sort_unstable_by(by_count);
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
            backfill_backup_rows_total => backfill_backup_walk.tuples_emitted,
            backfill_backup_bytes_total => backfill_backup_pump.bytes_tapped,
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
            snowflake_delivery_seconds_total => snowflake_delivery_nanos,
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
    skipped_by_rel: BTreeMap<(Arc<str>, u32, &'static str, SkipReason), u64>,
    has_emitter: bool,
    emitter_rows_total: u64,
    emitter_by_destination: BTreeMap<DestinationKind, DestinationEmitterMetrics>,
    backfill_copy_rows_total: u64,
    worker_nanos: [u64; 5],
    emitter: EmitterScalars,
    toast_values_per_fetch: HistogramSnapshot,
    replication_latency_seconds: HistogramSnapshot,
    bootstrap_gate_tuples_by_verdict: [u64; 4],
    xact_plan_bytes_by_storage: [u64; 2],
    xact_plan_failures_by_reason: [u64; 12],
    raw_decode_records_by_kind_op: [[u64; 7]; 2],
    raw_decode_rows_by_op: [u64; 7],
    unmapped_rows_by_table: TableCounts,
    rows_inserted_by_table: TableCounts,
    cells_inserted_by_type: BTreeMap<(String, &'static str), u64>,
}

impl CounterTotals {
    fn add_decoder(&mut self, d: &DecoderStats, db_name: &dyn Fn(u32) -> Arc<str>) {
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

    fn add_emitter(
        &mut self,
        s: &EmitterStats,
        rows_emitted: u64,
        db_name: &dyn Fn(u32) -> Arc<str>,
    ) {
        self.has_emitter = true;
        self.emitter.add(s);
        if let Some(dest) = s.destination() {
            let slot = self.emitter_by_destination.entry(dest).or_default();
            slot.rows += rows_emitted;
            slot.blocks += ld(&s.blocks_sent);
            slot.xacts += ld(&s.xacts_committed);
            slot.unsupported_relations += ld(&s.unsupported_relations);
        }
        add_arr(
            &mut self.worker_nanos,
            [
                ld(&s.batcher_busy_nanos),
                ld(&s.batcher_idle_nanos),
                ld(&s.batcher_send_nanos),
                s.inserter_busy_nanos(),
                ld(&s.inserter_idle_nanos),
            ],
        );
        self.toast_values_per_fetch
            .merge(s.toast_values_per_fetch.snapshot(1.0));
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

    fn add_tenant(
        &mut self,
        xact: XactCounters,
        t: &RetiredTenant<'_>,
        overlap: OverlappingCounters,
        db_name: &dyn Fn(u32) -> Arc<str>,
    ) {
        self.spill_evictions_total += xact.spill_evictions_total;
        self.xacts_committed_total += xact.committed_xacts_total;
        self.xacts_aborted_total += xact.aborted_xacts_total;
        self.raw_stash_bytes_by_storage[0] += xact.raw_stash_bytes_mem;
        self.raw_stash_bytes_by_storage[1] += xact.raw_stash_bytes_spill;
        self.memory_budget_waits_total += overlap.memory_budget_waits_total;
        self.memory_budget_overshoots_total += overlap.memory_budget_overshoots_total;
        if let Some(b) = t.budget {
            self.memory_budget_big_leaf_waits_total += b.big_leaf_waits_total();
        }
        self.oracle.oracle_blocks_total += overlap.oracle_blocks_total;
        self.oracle.oracle_rows_total += overlap.oracle_rows_total;
        self.oracle.oracle_errors_total += overlap.oracle_errors_total;
        self.oracle.oracle_conversion_errors_total += overlap.oracle_conversion_errors_total;
        if let Some(o) = t.oracle {
            self.oracle.oracle_cells_total += ld(&o.cells);
        }
        self.boundary.add(t.boundary_hold);
        self.add_decoder(t.decoder, db_name);
        self.emitter_rows_total += overlap.emitter_rows_total;
        self.backfill_copy_rows_total += overlap.backfill_copy_rows_total;
        if let Some(e) = t.emitter {
            self.add_emitter(e, overlap.emitter_rows_total, db_name);
            self.replication_latency_seconds
                .merge(overlap.replication_latency);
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
        skipped.sort_unstable_by(by_count);
        let mut per_reason: BTreeMap<SkipReason, usize> = BTreeMap::new();
        snap.skipped_records_by_rel = skipped
            .into_iter()
            .filter(|((_, _, _, reason), _)| {
                let seen = per_reason.entry(*reason).or_default();
                *seen += 1;
                *seen <= TABLE_SERIES_LIMIT
            })
            .map(|((database, rel_node, op, reason), records)| SkippedRel {
                database: database.to_string(),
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
        snap.emitter_rows_total = self.emitter_rows_total;
        snap.emitter_by_destination = self.emitter_by_destination;
        snap.backfill_copy_rows_total = self.backfill_copy_rows_total;
        snap.toast_values_per_fetch = self.toast_values_per_fetch;
        snap.replication_latency_seconds = self.replication_latency_seconds;
        snap.bootstrap_gate_tuples_by_verdict = self.bootstrap_gate_tuples_by_verdict;
        snap.xact_plan_bytes_by_storage = self.xact_plan_bytes_by_storage;
        snap.xact_plan_failures_by_reason = self.xact_plan_failures_by_reason;
        snap.raw_decode_records_by_kind_op = self.raw_decode_records_by_kind_op;
        snap.raw_decode_rows_by_op = self.raw_decode_rows_by_op;
        snap.unmapped_rows_by_table = table_series(self.unmapped_rows_by_table);
        snap.rows_inserted_by_table = table_series(self.rows_inserted_by_table);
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
        destination: t.destination,
        attached: true,
        ack_lsn: t.ack.ack_lsn.get(),
        ack_commit_ts: t.ack.ack_commit_ts,
        resume_safe_lsn: t.resume_safe_lsn,
        lag_bytes: t.lag_bytes,
        queue_depth: t.queue_depth,
        xacts_active: t.xact_stats.xacts_active,
        backfill_copy_rows: em(|s| &s.backfill_copy_rows),
        rows_emitted: em(|s| &s.rows_emitted),
        replication_latency: t
            .emitter
            .map(|s| s.replication_latency.snapshot(1e6))
            .unwrap_or_default(),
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
        // Detach state and eviction counts come from the tenant tracker
        detach_reason: None,
        detach_detail: None,
        detached_at: None,
        next_retry_at: None,
        evictions: Default::default(),
    }
}

#[derive(Default)]
struct GaugeTotals {
    drain_lsn: Option<Pos<Drain>>,
    min_ack: Option<(u64, i64)>,
    max_idle_ack_ts: Option<i64>,
    stalled_lsn: u64,
    xact_active: u64,
    xact_bytes_in_memory: u64,
    spill_xacts_active: u64,
    spill_bytes_active: u64,
    drain_resident_bytes: u64,
    drain_chunk_resident_bytes: u64,
    drain_row_resident_bytes: u64,
    toast_xact_spool_bytes: u64,
    resident_payload_bytes: u64,
    max_tenant_peak_bytes: u64,
    output_resident_bytes: u64,
    batcher_open_bytes: u64,
    bootstrap_deferred_bytes: u64,
    bootstrap_deferred_spool_bytes: u64,
    bootstrap_deferred_replay_bytes: u64,
    bootstrap_deferred_replayed_bytes: u64,
    pending_outstanding_xids: u64,
    pending_undecidable_xids: u64,
}

impl GaugeTotals {
    fn add(&mut self, t: &AttachedTenantMetrics<'_>, view: &TenantMetrics) {
        if view.decoder_commit_lsn != 0 {
            let pos = Pos::new(view.decoder_commit_lsn);
            self.drain_lsn = Some(self.drain_lsn.map_or(pos, |cur| cur.min(pos)));
        }
        if let Some(ts) = t.ack.ack_commit_ts {
            let idle_heartbeat = t.ack.all_done()
                && view.xacts_active == 0
                && view.queue_depth == 0
                && t.ack.trailing_held > t.ack.watermark_lsn;
            if idle_heartbeat {
                self.max_idle_ack_ts = self.max_idle_ack_ts.max(Some(ts));
            } else {
                let ack_lsn = t.ack.ack_lsn.get();
                match self.min_ack {
                    None => self.min_ack = Some((ack_lsn, ts)),
                    Some((cur_lsn, _)) if ack_lsn < cur_lsn => {
                        self.min_ack = Some((ack_lsn, ts));
                    }
                    Some((cur_lsn, cur_ts)) if ack_lsn == cur_lsn => {
                        self.min_ack = Some((cur_lsn, cur_ts.max(ts)));
                    }
                    Some(_) => {}
                }
            }
        }
        self.stalled_lsn = self.stalled_lsn.max(ld(&t.boundary_hold.stalled_lsn));
        self.xact_active += view.xacts_active;
        self.xact_bytes_in_memory += view.xact_bytes_in_memory;
        self.spill_xacts_active += view.spill_xacts_active;
        self.spill_bytes_active += view.spill_bytes_active;
        self.drain_resident_bytes += view.drain_resident_bytes;
        self.drain_chunk_resident_bytes += t.drain_resident.chunks;
        self.drain_row_resident_bytes += t.drain_resident.rows;
        self.toast_xact_spool_bytes += view.toast_xact_spool_bytes;
        self.resident_payload_bytes += view.resident_payload_bytes;
        if let Some(b) = t.budget {
            self.max_tenant_peak_bytes = self.max_tenant_peak_bytes.max(b.peak_bytes());
        }
        self.output_resident_bytes += view.buffer_bytes[0];
        self.batcher_open_bytes += view.buffer_bytes[1];
        if let Some(s) = t.emitter {
            self.bootstrap_deferred_bytes += ld(&s.bootstrap_deferred_bytes);
            self.bootstrap_deferred_spool_bytes += ld(&s.bootstrap_deferred_spool_bytes);
            self.bootstrap_deferred_replay_bytes += ld(&s.bootstrap_deferred_replay_bytes);
            self.bootstrap_deferred_replayed_bytes += ld(&s.bootstrap_deferred_replayed_bytes);
            self.pending_outstanding_xids += ld(&s.pending_outstanding_xids);
            self.pending_undecidable_xids += ld(&s.pending_undecidable_xids);
        }
    }

    fn write_into(self, snap: &mut MetricsSnapshot, peak: u64) {
        snap.decoder_commit_lsn = self.drain_lsn.unwrap_or(Pos::ZERO);
        snap.emitter_ack_commit_timestamp_seconds =
            self.min_ack.map(|(_, ts)| ts).or(self.max_idle_ack_ts);
        snap.catalog_boundary_stalled_lsn = self.stalled_lsn;
        snap.xact_active = self.xact_active;
        snap.xact_bytes_in_memory = self.xact_bytes_in_memory;
        snap.spill_xacts_active = self.spill_xacts_active;
        snap.spill_bytes_active = self.spill_bytes_active;
        snap.drain_resident_bytes = self.drain_resident_bytes;
        snap.drain_chunk_resident_bytes = self.drain_chunk_resident_bytes;
        snap.drain_row_resident_bytes = self.drain_row_resident_bytes;
        snap.toast_xact_spool_bytes = self.toast_xact_spool_bytes;
        snap.resident_payload_bytes = self.resident_payload_bytes;
        snap.resident_payload_peak_bytes = peak;
        snap.buffer_bytes[Buffer::InsertOutput.index()] = self.output_resident_bytes;
        snap.buffer_bytes[Buffer::BatcherOpen.index()] = self.batcher_open_bytes;
        snap.bootstrap_deferred_bytes = self.bootstrap_deferred_bytes;
        snap.bootstrap_deferred_spool_bytes = self.bootstrap_deferred_spool_bytes;
        snap.bootstrap_deferred_replay_bytes = self.bootstrap_deferred_replay_bytes;
        snap.bootstrap_deferred_replayed_bytes = self.bootstrap_deferred_replayed_bytes;
        snap.pending_outstanding_xids = self.pending_outstanding_xids;
        snap.pending_undecidable_xids = self.pending_undecidable_xids;
    }
}

impl TenantAggregator {
    pub fn retire(
        &mut self,
        id: &str,
        tenant: &RetiredTenant<'_>,
        db_name: &dyn Fn(u32) -> Arc<str>,
    ) {
        let fallback = self.last_xact_counters.remove(id);
        let xact = tenant
            .xact_stats
            .map(XactCounters::from_stats)
            .or(fallback)
            .unwrap_or_default();
        if let Some(b) = tenant.budget {
            self.resident_payload_peak_bytes = self.resident_payload_peak_bytes.max(b.peak_bytes());
        }
        self.retired.add_tenant(
            xact,
            tenant,
            OverlappingCounters::from_retired(tenant),
            db_name,
        );
    }

    pub fn apply(
        &mut self,
        snap: &mut MetricsSnapshot,
        entries: &[TenantMetricsEntry<'_>],
        bootstrap_oracle: Option<&OracleStats>,
        db_name: &dyn Fn(u32) -> Arc<str>,
    ) {
        let mut tenant_views = Vec::with_capacity(entries.len());
        let mut totals = self.retired.clone();
        let mut gauges = GaugeTotals::default();

        for entry in entries {
            match entry {
                TenantMetricsEntry::Attached(t) => {
                    let view = build_tenant_metrics(t);
                    let xc = XactCounters::from_stats(&t.xact_stats);
                    if let Some(slot) = self.last_xact_counters.get_mut(t.id) {
                        *slot = xc;
                    } else {
                        self.last_xact_counters.insert(t.id.to_owned(), xc);
                    }
                    totals.add_tenant(
                        xc,
                        &RetiredTenant {
                            xact_stats: Some(&t.xact_stats),
                            budget: t.budget,
                            oracle: t.oracle,
                            decoder: t.decoder,
                            emitter: t.emitter,
                            boundary_hold: t.boundary_hold,
                        },
                        OverlappingCounters::from_view(&view),
                        db_name,
                    );
                    gauges.add(t, &view);
                    tenant_views.push(view);
                }
                TenantMetricsEntry::Inactive {
                    id,
                    dbname,
                    phase,
                    destination,
                } => {
                    tenant_views.push(TenantMetrics {
                        id: (*id).to_owned(),
                        dbname: (*dbname).to_owned(),
                        phase,
                        destination: *destination,
                        ..Default::default()
                    });
                }
            }
        }
        if let Some(o) = bootstrap_oracle {
            totals.oracle.add(o);
        }

        self.resident_payload_peak_bytes = self
            .resident_payload_peak_bytes
            .max(gauges.resident_payload_bytes)
            .max(gauges.max_tenant_peak_bytes);

        snap.tenants = tenant_views;
        gauges.write_into(snap, self.resident_payload_peak_bytes);
        totals.write_into(snap);
    }
}

#[cfg(test)]
pub(crate) fn render_for_test(snap: MetricsSnapshot) -> String {
    crate::ops::metrics::render(snap)
}

#[cfg(test)]
mod tests {
    use super::render_for_test as render;
    use super::*;
    use crate::decode::heap_decoder::{XLOG_HEAP_DELETE, XLOG_HEAP_INSERT};
    use crate::schema::TableKey;
    use crate::xact::xact_buffer::XactBufferConfig;
    use walrus::pg::walparser::{RmId, XLogRecordHeader};

    fn db_label(oid: u32) -> Arc<str> {
        match oid {
            10 => "acme_db".into(),
            20 => "globex_db".into(),
            _ => format!("db{oid}").into(),
        }
    }

    fn worker_sec(snap: &MetricsSnapshot, worker: &str, state: WorkerState) -> f64 {
        snap.worker_seconds
            .iter()
            .find(|(w, s, _)| *w == worker && *s == state)
            .map(|(_, _, v)| *v)
            .unwrap()
    }

    fn ack(lsn: u64, ack_commit_ts: Option<i64>) -> AckSnapshot {
        AckSnapshot {
            ack_lsn: Pos::new(lsn),
            ack_commit_ts,
            ..Default::default()
        }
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
            destination: DestinationKind::ClickHouse,
            ack: AckSnapshot::default(),
            resume_safe_lsn: 0,
            lag_bytes: 0,
            queue_depth: 0,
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
                ack: ack(0, Some(5_000_000)),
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
                ack: ack(0, Some(2_000_000)),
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
                destination: DestinationKind::ClickHouse,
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

    #[test]
    fn aggregation_uses_the_latency_snapshot_captured_for_the_tenant() {
        let emitter = EmitterStats::default();
        let decoder = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let tenant = AttachedTenantMetrics {
            emitter: Some(&emitter),
            ..attached("a", "acme", "active", &decoder, &hold)
        };
        emitter.replication_latency.observe(10_000);
        let view = build_tenant_metrics(&tenant);
        emitter.replication_latency.observe(50_000);
        let mut totals = CounterTotals::default();
        totals.add_tenant(
            XactCounters::default(),
            &RetiredTenant {
                xact_stats: None,
                budget: None,
                oracle: None,
                decoder: &decoder,
                emitter: Some(&emitter),
                boundary_hold: &hold,
            },
            OverlappingCounters::from_view(&view),
            &db_label,
        );
        assert_eq!(totals.replication_latency_seconds, view.replication_latency);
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

        let header = XLogRecordHeader {
            resource_manager_id: RmId::Heap as u8,
            info: XLOG_HEAP_INSERT,
            ..Default::default()
        };
        dec_b.skip(SkipReason::NotCovered, &header, 0x2000, 20, 16402);
        dec_b.skip(SkipReason::NotCovered, &header, 0x2008, 10, 16401);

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
        em_b.rows_inserted_by_table
            .counter(&TableKey::new(20, RelName::new("public", "invoices")))
            .fetch_add(60, Ordering::Relaxed);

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
                ack: ack(0, Some(1_000_000)),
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
            ack: ack(0, Some(4_000_000)),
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
        em_b.rows_inserted_by_table
            .counter(&TableKey::new(20, RelName::new("public", "invoices")))
            .fetch_add(5, Ordering::Relaxed);
        dec_b.skip(SkipReason::NotCovered, &header, 0x2010, 20, 16402);
        agg.retire(
            "b",
            &RetiredTenant {
                xact_stats: Some(&xact_b),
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
            destination: DestinationKind::ClickHouse,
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
        assert_eq!(
            snap.rows_inserted_by_table,
            vec![("globex_db".into(), "public.invoices".into(), 65)]
        );
        assert!(
            snap.skipped_records_by_rel
                .iter()
                .any(|r| { r.database == "globex_db" && r.rel_node == "16402" && r.records == 2 })
        );
        assert!(
            snap.skipped_records_by_rel
                .iter()
                .any(|r| { r.database == "acme_db" && r.rel_node == "16401" && r.records == 1 })
        );

        em_a.rows_emitted.fetch_add(7, Ordering::Relaxed);
        em_a.inserter_ch_nanos
            .fetch_add(1_000_000_000, Ordering::Relaxed);
        agg.retire(
            "a",
            &RetiredTenant {
                xact_stats: None,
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
                destination: DestinationKind::ClickHouse,
            },
            TenantMetricsEntry::Inactive {
                id: "b",
                dbname: "globex_db",
                phase: "detached",
                destination: DestinationKind::ClickHouse,
            },
        ];
        agg.apply(&mut snap, &none_attached, None, &db_label);
        assert_eq!(snap.emitter_rows_total, 112);
        assert_eq!(snap.xacts_committed_total, 14);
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
        assert_eq!(
            snap.rows_inserted_by_table,
            vec![("globex_db".into(), "public.invoices".into(), 65)]
        );

        let fresh_em_b = EmitterStats::default();
        fresh_em_b.rows_emitted.store(13, Ordering::Relaxed);
        fresh_em_b
            .rows_inserted_by_table
            .counter(&TableKey::new(20, RelName::new("public", "invoices")))
            .fetch_add(13, Ordering::Relaxed);
        let fresh_dec_b = DecoderStats::default();
        fresh_dec_b.skip(SkipReason::NotCovered, &header, 0x3000, 20, 16402);
        let fresh_hold_b = BoundaryHoldStats::default();
        let reattached = [TenantMetricsEntry::Attached(Box::new(
            AttachedTenantMetrics {
                ack: ack(0, Some(6_000_000)),
                emitter: Some(&fresh_em_b),
                ..attached("b", "globex_db", "active", &fresh_dec_b, &fresh_hold_b)
            },
        ))];
        agg.apply(&mut snap, &reattached, None, &db_label);
        assert_eq!(snap.emitter_rows_total, 125);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(6_000_000));
        assert_eq!(
            snap.rows_inserted_by_table,
            vec![("globex_db".into(), "public.invoices".into(), 78)]
        );
        assert!(
            snap.skipped_records_by_rel
                .iter()
                .any(|r| { r.database == "globex_db" && r.rel_node == "16402" && r.records == 3 })
        );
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
        let spike = budget_a.acquire(40_000).await;
        let spike_peak = budget_a.peak_bytes();
        assert!(spike_peak > expected_b);
        drop(spike);
        let all_zero = [TenantMetricsEntry::Attached(Box::new(
            AttachedTenantMetrics {
                budget: Some(&budget_a),
                ..attached("a", "acme_db", "active", &dec, &hold)
            },
        ))];
        agg.apply(&mut snap, &all_zero, None, &db_label);
        assert_eq!(snap.resident_payload_bytes, 0);
        assert_eq!(snap.resident_payload_peak_bytes, spike_peak);
        assert_eq!(snap.decoder_commit_lsn, Pos::ZERO);
    }

    #[test]
    fn ack_timestamp_follows_min_ack_tenant() {
        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();

        let fast = || {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack: ack(0x5000, Some(10_000_000)),
                ..attached("fast", "acme_db", "active", &dec, &hold)
            }))
        };
        let stalled = |ts| {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack: ack(0x2000, ts),
                ..attached("stalled", "globex_db", "active", &dec, &hold)
            }))
        };

        agg.apply(
            &mut snap,
            &[fast(), stalled(Some(2_000_000))],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(2_000_000));

        agg.apply(
            &mut snap,
            &[stalled(Some(2_000_000)), fast()],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(2_000_000));

        agg.apply(&mut snap, &[fast(), stalled(None)], None, &db_label);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(10_000_000));

        agg.apply(&mut snap, &[stalled(None)], None, &db_label);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, None);

        let caught_up = TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
            ack: ack(0x5000, Some(2_000_000)),
            ..attached("idle", "globex_db", "active", &dec, &hold)
        }));
        agg.apply(&mut snap, &[caught_up, fast()], None, &db_label);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(10_000_000));
    }

    #[tokio::test]
    async fn ack_timestamp_skips_idle_heartbeat_tenants_but_keeps_lagging_ones() {
        use std::sync::Arc;

        use crate::emit::pipeline::ack::{self, IncompleteSeq};
        use crate::emit::pipeline::fatal::Fatal;
        use crate::pos::{EmitterAck, Monotone};

        let ack_active = Arc::new(Monotone::<EmitterAck>::default());
        let (handle_active, col_active) = ack::spawn(ack_active, Fatal::new());
        let mut probe_active = handle_active.probe();

        let ack_idle = Arc::new(Monotone::<EmitterAck>::default());
        let (handle_idle, col_idle) = ack::spawn(ack_idle, Fatal::new());
        let mut probe_idle = handle_idle.probe();

        // Idle tenant committed long ago, then advanced via router heartbeats.
        let mut idle_seqs = handle_idle.seqs(0);
        idle_seqs.mark(0x1000, Some(1_000_000));
        handle_idle.wait_through(1).await.unwrap();
        handle_idle.trailing(0x4000);
        while probe_idle.borrow().ack_lsn < Pos::new(0x4000) {
            probe_idle.changed().await.unwrap();
        }
        let idle_snap = *probe_idle.borrow();
        assert_eq!(idle_snap.watermark_lsn, Pos::new(0x1000));
        assert_eq!(idle_snap.trailing_held, Pos::new(0x4000));
        assert_eq!(idle_snap.ack_lsn, Pos::new(0x4000));

        // Active tenant committed at 0x5000 (on_idle_advance also sets trailing == 0x5000).
        let mut active_seqs = handle_active.seqs(0);
        active_seqs.mark(0x5000, Some(10_000_000));
        handle_active.wait_through(1).await.unwrap();
        handle_active.trailing(0x5000);
        while probe_active.borrow().trailing_held < Pos::new(0x5000) {
            probe_active.changed().await.unwrap();
        }
        let active_snap = *probe_active.borrow();
        assert_eq!(active_snap.watermark_lsn, Pos::new(0x5000));
        assert_eq!(active_snap.trailing_held, Pos::new(0x5000));

        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();
        let make = |id: &'static str, dbname: &'static str, ack_snap, xacts_active| {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack: ack_snap,
                xact_stats: XactBufferStats {
                    xacts_active,
                    ..Default::default()
                },
                ..attached(id, dbname, "active", &dec, &hold)
            }))
        };

        // Idle tenant sits at lower ack_lsn (0x4000 < 0x5000) with an old
        // timestamp, but its ack came from a heartbeat: active tenant wins.
        agg.apply(
            &mut snap,
            &[
                make("idle", "globex_db", idle_snap, 0),
                make("active", "acme_db", active_snap, 0),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(10_000_000));

        // If every tenant advances on heartbeats, fall back to the newest
        // acknowledged commit timestamp across idle tenants.
        handle_active.trailing(0x6000);
        while probe_active.borrow().ack_lsn < Pos::new(0x6000) {
            probe_active.changed().await.unwrap();
        }
        let active_now_idle = *probe_active.borrow();
        agg.apply(
            &mut snap,
            &[
                make("idle", "globex_db", idle_snap, 0),
                make("active", "acme_db", active_now_idle, 0),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(10_000_000));

        // A tenant that previously heartbeated but now has an incomplete seq
        // or open buffered xact is lagging, not idle, so it pins the timestamp.
        let stalled_seq = AckSnapshot {
            oldest_incomplete: Some(IncompleteSeq {
                seq: 1,
                commit_lsn: Pos::new(0x4100),
                rows: Some(10),
                acked: 0,
            }),
            ..idle_snap
        };
        agg.apply(
            &mut snap,
            &[
                make("stalled", "globex_db", stalled_seq, 0),
                make("active", "acme_db", active_snap, 0),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(1_000_000));

        agg.apply(
            &mut snap,
            &[
                make("stalled_xact", "globex_db", idle_snap, 1),
                make("active", "acme_db", active_snap, 0),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(1_000_000));

        let queued = TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
            ack: idle_snap,
            queue_depth: 1,
            ..attached("queued", "globex_db", "active", &dec, &hold)
        }));
        agg.apply(
            &mut snap,
            &[queued, make("active", "acme_db", active_snap, 0)],
            None,
            &db_label,
        );
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(1_000_000));

        drop((idle_seqs, handle_idle, active_seqs, handle_active));
        col_idle.await.unwrap();
        col_active.await.unwrap();
    }

    #[tokio::test]
    async fn ack_sample_stays_consistent_when_collector_advances_across_buffer_lock() {
        use std::future::Future;
        use std::sync::Arc;
        use std::task::{Context, Poll, Waker};

        use crate::emit::pipeline::ack;
        use crate::emit::pipeline::fatal::Fatal;
        use crate::pos::{EmitterAck, Monotone};

        let ack_a = Arc::new(Monotone::<EmitterAck>::new(Pos::new(0x1000)));
        let (handle_a, collector_a) = ack::spawn(ack_a, Fatal::new());
        let mut probe_a = handle_a.probe();
        assert_eq!(probe_a.borrow().ack_lsn, Pos::new(0x1000));
        assert_eq!(probe_a.borrow().ack_commit_ts, None);

        let ack_b = Arc::new(Monotone::<EmitterAck>::default());
        let (handle_b, collector_b) = ack::spawn(ack_b, Fatal::new());
        let mut probe_b = handle_b.probe();

        let mut seqs_a = handle_a.seqs(0);
        seqs_a.mark(0x2000, Some(2_000_000));
        while probe_a.borrow().ack_lsn < Pos::new(0x2000) {
            probe_a.changed().await.unwrap();
        }
        let mut seqs_b = handle_b.seqs(0);
        seqs_b.mark(0x3000, Some(3_000_000));
        while probe_b.borrow().ack_lsn < Pos::new(0x3000) {
            probe_b.changed().await.unwrap();
        }

        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let buf_a =
            Mutex::new(XactBuffer::new(XactBufferConfig::new(dir_a.path().to_path_buf())).unwrap());
        let buf_b =
            Mutex::new(XactBuffer::new(XactBufferConfig::new(dir_b.path().to_path_buf())).unwrap());

        let guard = buf_a.lock().await;
        let mut watch_a = probe_a.clone();
        let cap_a = BufferSample::capture(&probe_a, &buf_a);
        tokio::pin!(cap_a);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(cap_a.as_mut().poll(&mut cx), Poll::Pending));

        seqs_a.mark(0x5000, Some(5_000_000));
        while watch_a.borrow().ack_lsn < Pos::new(0x5000) {
            watch_a.changed().await.unwrap();
        }
        assert_eq!(watch_a.borrow().ack_commit_ts, Some(5_000_000));

        drop(guard);
        let sample_a = cap_a.await;
        let sample_b = BufferSample::capture(&probe_b, &buf_b).await;

        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();
        let entry = |id: &'static str, dbname: &'static str, s: BufferSample| {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                ack: s.ack,
                resume_safe_lsn: s.resume_safe_lsn,
                xact_stats: s.xact_stats,
                drain_resident: s.drain_resident,
                ..attached(id, dbname, "active", &dec, &hold)
            }))
        };
        agg.apply(
            &mut snap,
            &[
                entry("a", "acme_db", sample_a),
                entry("b", "globex_db", sample_b),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.tenants[0].ack_lsn, 0x2000);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(2_000_000));

        let next_a = BufferSample::capture(&probe_a, &buf_a).await;
        let next_b = BufferSample::capture(&probe_b, &buf_b).await;
        agg.apply(
            &mut snap,
            &[
                entry("a", "acme_db", next_a),
                entry("b", "globex_db", next_b),
            ],
            None,
            &db_label,
        );
        assert_eq!(snap.tenants[0].ack_lsn, 0x5000);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(3_000_000));

        drop((seqs_a, handle_a, seqs_b, handle_b));
        collector_a.await.unwrap();
        collector_b.await.unwrap();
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
            destination: DestinationKind::ClickHouse,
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

        agg.retire(
            "never_seen",
            &RetiredTenant {
                xact_stats: None,
                budget: None,
                oracle: None,
                decoder: &dec,
                emitter: None,
                boundary_hold: &hold,
            },
            &db_label,
        );
        agg.apply(&mut snap, &[], None, &db_label);
        assert_eq!(snap.worker_seconds, vec![("pump", WorkerState::Busy, 3.0)]);
    }

    #[test]
    fn table_series_bound_each_scrape_without_losing_emitter_totals() {
        let decoder = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let emitter = EmitterStats::default();
        for i in 1..=50_u64 {
            let rel = RelName::new("public", &format!("orders_{i}"));
            emitter
                .rows_inserted_by_table
                .counter(&TableKey::new(10, rel))
                .store(i, Ordering::Relaxed);
            emitter.rows_emitted.fetch_add(i, Ordering::Relaxed);
        }
        let mut tenant = attached("acme", "acme_db", "active", &decoder, &hold);
        tenant.emitter = Some(&emitter);
        let entries = [TenantMetricsEntry::Attached(Box::new(tenant))];
        let mut snap = MetricsSnapshot::default();
        TenantAggregator::default().apply(&mut snap, &entries, None, &db_label);
        assert_eq!(snap.rows_inserted_by_table.len(), 20);
        assert_eq!(
            snap.rows_inserted_by_table[0],
            ("acme_db".into(), "public.orders_50".into(), 50)
        );
        assert_eq!(snap.rows_inserted_by_table.last().unwrap().2, 31);
        assert_eq!(snap.emitter_rows_total, 1275);
        assert_eq!(
            render(snap)
                .lines()
                .filter(|line| line.starts_with("walshadow_table_rows_inserted_total{"))
                .count(),
            20
        );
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
        assert_eq!(not_covered.len(), TABLE_SERIES_LIMIT);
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
            tenant_load: None,
            tenant_registry_rejected_rows: 3,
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
            emitter_by_destination: BTreeMap::from([(
                DestinationKind::Snowflake,
                DestinationEmitterMetrics {
                    rows: 1,
                    blocks: 1,
                    xacts: 1,
                    unsupported_relations: 1,
                },
            )]),
            snowflake_delivery_seconds_total: 1.0,
            snowflake_retries: BTreeMap::new(),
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
            records_by_rm_route: Default::default(),
            by_database: Default::default(),
            config_backfills_pending: 0,
            worker_seconds: Default::default(),
            errors: Default::default(),
            wal_bytes: Default::default(),
            crossing_blocked_on: "",
            source_system_id: 0,
            source_endpoint_swap_blocked_on: "",
            crossing_detail: Default::default(),
            pause_refrozen: false,
            promotion_ready: false,
            promotion_blocked_on: "",
            promotion_target_in_recovery: false,
            promotion_target_replay_lsn: 0,
            promotion_target_receive_lsn: 0,
            source_received_lsn: Pos::ZERO,
            source_server_wal_end_lsn: None,
            filter_lsn: Pos::ZERO,
            shadow_replay_lsn: Pos::ZERO,
            emitter_ack_lsn: Pos::ZERO,
            floor_lsn: Pos::ZERO,
            timeline_switch_lsn: 0,
            pause_consumed_lsn: 0,
            pause_received_lsn: 0,
            source_last_commit_timestamp_seconds: None,
            bootstrap_parts_total: 0,
            bootstrap_parts_done: 0,
            bootstrap_bytes_tapped: 0,
            bootstrap_pages_walked: 0,
            bootstrap_tuples_emitted: 0,
            bootstrap_files_walked: 0,
            bootstrap_files_skipped_unmapped: 0,
            pump_queue_depth: 0,
            queue_records_out_total: 0,
            process_cpu_seconds_total: 0.0,
            process_resident_memory_bytes: 0,
            process_threads: 0,
            uptime_seconds: 0,
            bootstrap_attempt: 0,
            archive_wal_segments_total: 0,
            archive_fetch_seconds_total: 0.0,
            archive_wait_seconds_total: 0.0,
            archive_replay_seconds_total: 0.0,
            archive_restore_active: 0,
            source_mode: Default::default(),
            source_endpoint_swaps_total: 0,
            source_endpoint_swap_failures_total: 0,
            source_endpoint_swap_pending: 0,
            source_timeline: 0,
            floor_timeline: 0,
            timeline_switches_total: 0,
            timeline_switch_failures_by_reason: Default::default(),
            timeline_prefix_bytes_verified_total: 0,
            timeline_transition_seconds_total: 0.0,
            shadow_served_timeline: 0,
            shadow_replay_timeline: 0,
            shadow_apply_lag_bytes: 0,
            shadow_apply_lag_seconds: 0.0,
            shadow_stream_active_connections: 0,
            shadow_stream_sockets_by_event: Default::default(),
        };

        TenantAggregator::default().apply(&mut snap, &[], None, &db_label);
        assert!(snap.unmapped_rows_by_table.is_empty());
        assert_eq!(
            render(snap),
            render(MetricsSnapshot {
                tenant_registry_rejected_rows: 3,
                buffer_bytes: [99, 0, 0],
                ..Default::default()
            })
        );
    }

    #[test]
    fn mixed_destinations_aggregate_and_stay_monotonic_per_destination_across_detach() {
        let dec_ch1 = DecoderStats::default();
        let dec_ch2 = DecoderStats::default();
        let dec_sf = DecoderStats::default();
        let hold_ch1 = BoundaryHoldStats::default();
        let hold_ch2 = BoundaryHoldStats::default();
        let hold_sf = BoundaryHoldStats::default();

        let em_ch1 = EmitterStats::default();
        em_ch1.set_destination(DestinationKind::ClickHouse);
        em_ch1.rows_emitted.store(100, Ordering::Relaxed);
        em_ch1.blocks_sent.store(10, Ordering::Relaxed);
        em_ch1.xacts_committed.store(5, Ordering::Relaxed);
        em_ch1.unsupported_relations.store(2, Ordering::Relaxed);
        em_ch1
            .inserter_ch_nanos
            .store(2_000_000_000, Ordering::Relaxed);

        let em_ch2 = EmitterStats::default();
        em_ch2.set_destination(DestinationKind::ClickHouse);
        em_ch2.rows_emitted.store(50, Ordering::Relaxed);
        em_ch2.blocks_sent.store(4, Ordering::Relaxed);
        em_ch2.xacts_committed.store(3, Ordering::Relaxed);
        em_ch2.unsupported_relations.store(1, Ordering::Relaxed);
        em_ch2
            .inserter_ch_nanos
            .store(1_000_000_000, Ordering::Relaxed);

        let em_sf = EmitterStats::default();
        em_sf.set_destination(DestinationKind::Snowflake);
        em_sf.rows_emitted.store(400, Ordering::Relaxed);
        em_sf.blocks_sent.store(20, Ordering::Relaxed);
        em_sf.xacts_committed.store(12, Ordering::Relaxed);
        em_sf.unsupported_relations.store(6, Ordering::Relaxed);
        em_sf
            .snowflake_delivery_nanos
            .store(4_500_000_000, Ordering::Relaxed);

        let mut agg = TenantAggregator::default();
        let mut snap = MetricsSnapshot::default();
        let entries = [
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                destination: DestinationKind::ClickHouse,
                emitter: Some(&em_ch1),
                ..attached("ch1", "ch1_db", "active", &dec_ch1, &hold_ch1)
            })),
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                destination: DestinationKind::ClickHouse,
                emitter: Some(&em_ch2),
                ..attached("ch2", "ch2_db", "active", &dec_ch2, &hold_ch2)
            })),
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                destination: DestinationKind::Snowflake,
                emitter: Some(&em_sf),
                ..attached("sf1", "sf1_db", "active", &dec_sf, &hold_sf)
            })),
        ];
        agg.apply(&mut snap, &entries, None, &db_label);

        assert_eq!(snap.emitter_rows_total, 550);
        assert_eq!(snap.emitter_blocks_total, 34);
        assert_eq!(snap.emitter_xacts_total, 20);
        assert_eq!(snap.emitter_unsupported_relations, 9);
        assert_eq!(snap.inserter_ch_seconds_total, 3.0);
        assert_eq!(snap.snowflake_delivery_seconds_total, 4.5);
        assert_eq!(worker_sec(&snap, "inserter", WorkerState::Busy), 7.5);
        let body = render(snap.clone());
        for want in [
            "walshadow_tenant_info{tenant=\"ch1\",dbname=\"ch1_db\",phase=\"active\",destination=\"clickhouse\"} 1",
            "walshadow_tenant_info{tenant=\"ch2\",dbname=\"ch2_db\",phase=\"active\",destination=\"clickhouse\"} 1",
            "walshadow_tenant_info{tenant=\"sf1\",dbname=\"sf1_db\",phase=\"active\",destination=\"snowflake\"} 1",
            "walshadow_emitter_rows_total{destination=\"clickhouse\"} 150",
            "walshadow_emitter_blocks_total{destination=\"clickhouse\"} 14",
            "walshadow_emitter_xacts_total{destination=\"clickhouse\"} 8",
            "walshadow_emitter_unsupported_relations_total{destination=\"clickhouse\"} 3",
            "walshadow_emitter_rows_total{destination=\"snowflake\"} 400",
            "walshadow_emitter_blocks_total{destination=\"snowflake\"} 20",
            "walshadow_emitter_xacts_total{destination=\"snowflake\"} 12",
            "walshadow_emitter_unsupported_relations_total{destination=\"snowflake\"} 6",
            "walshadow_inserter_ch_seconds_total 3.0",
            "walshadow_snowflake_delivery_seconds_total 4.5",
            "walshadow_worker_seconds_total{worker=\"inserter\",state=\"busy\"} 7.5",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }

        em_ch1.rows_emitted.fetch_add(10, Ordering::Relaxed);
        em_ch1.blocks_sent.fetch_add(1, Ordering::Relaxed);
        em_ch1.xacts_committed.fetch_add(1, Ordering::Relaxed);
        em_ch1.unsupported_relations.fetch_add(1, Ordering::Relaxed);
        agg.retire(
            "ch1",
            &RetiredTenant {
                xact_stats: None,
                budget: None,
                oracle: None,
                decoder: &dec_ch1,
                emitter: Some(&em_ch1),
                boundary_hold: &hold_ch1,
            },
            &db_label,
        );

        em_sf.rows_emitted.fetch_add(25, Ordering::Relaxed);
        em_sf.blocks_sent.fetch_add(2, Ordering::Relaxed);
        em_sf
            .snowflake_delivery_nanos
            .fetch_add(500_000_000, Ordering::Relaxed);
        agg.retire(
            "sf1",
            &RetiredTenant {
                xact_stats: None,
                budget: None,
                oracle: None,
                decoder: &dec_sf,
                emitter: Some(&em_sf),
                boundary_hold: &hold_sf,
            },
            &db_label,
        );

        em_ch2.rows_emitted.fetch_add(30, Ordering::Relaxed);
        em_ch2.blocks_sent.fetch_add(3, Ordering::Relaxed);
        em_ch2
            .inserter_ch_nanos
            .fetch_add(1_000_000_000, Ordering::Relaxed);

        let after_detach = [
            TenantMetricsEntry::Inactive {
                id: "ch1",
                dbname: "ch1_db",
                phase: "detached",
                destination: DestinationKind::ClickHouse,
            },
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                destination: DestinationKind::ClickHouse,
                emitter: Some(&em_ch2),
                ..attached("ch2", "ch2_db", "active", &dec_ch2, &hold_ch2)
            })),
            TenantMetricsEntry::Inactive {
                id: "sf1",
                dbname: "sf1_db",
                phase: "detached",
                destination: DestinationKind::Snowflake,
            },
        ];
        agg.apply(&mut snap, &after_detach, None, &db_label);

        assert_eq!(snap.inserter_ch_seconds_total, 4.0);
        assert_eq!(snap.snowflake_delivery_seconds_total, 5.0);
        assert_eq!(worker_sec(&snap, "inserter", WorkerState::Busy), 9.0);
        let body = render(snap);
        for want in [
            "walshadow_tenant_info{tenant=\"ch1\",dbname=\"ch1_db\",phase=\"detached\",destination=\"clickhouse\"} 1",
            "walshadow_tenant_info{tenant=\"ch2\",dbname=\"ch2_db\",phase=\"active\",destination=\"clickhouse\"} 1",
            "walshadow_tenant_info{tenant=\"sf1\",dbname=\"sf1_db\",phase=\"detached\",destination=\"snowflake\"} 1",
            "walshadow_emitter_rows_total{destination=\"clickhouse\"} 190",
            "walshadow_emitter_blocks_total{destination=\"clickhouse\"} 18",
            "walshadow_emitter_xacts_total{destination=\"clickhouse\"} 9",
            "walshadow_emitter_unsupported_relations_total{destination=\"clickhouse\"} 4",
            "walshadow_emitter_rows_total{destination=\"snowflake\"} 425",
            "walshadow_emitter_blocks_total{destination=\"snowflake\"} 22",
            "walshadow_emitter_xacts_total{destination=\"snowflake\"} 12",
            "walshadow_emitter_unsupported_relations_total{destination=\"snowflake\"} 6",
            "walshadow_inserter_ch_seconds_total 4.0",
            "walshadow_snowflake_delivery_seconds_total 5.0",
            "walshadow_worker_seconds_total{worker=\"inserter\",state=\"busy\"} 9.0",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }
}
