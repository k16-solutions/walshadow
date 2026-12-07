use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::atomic_stats::HistogramSnapshot;
use crate::budget::MemoryBudget;
use crate::decode::decoder_sink::{DecoderStats, SkipKey, SkipReason};
use crate::decode::heap_decoder::OpCounters;
use crate::emit::pipeline::row_ledger::TableRowCounts;
use crate::emit::stats::EmitterStats;
use crate::ops::metrics::{Buffer, MetricsSnapshot, SkippedRel, TenantMetrics, WorkerState};
use crate::ops::oracle::OracleStats;
use crate::pos::{Drain, Pos};
use crate::schema::TableKey;
use crate::source::boundary_hold::BoundaryHoldStats;
use crate::xact::xact_buffer::{XactBuffer, XactBufferStats};

const UNMAPPED_STATUS_ROWS: usize = 20;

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

pub enum TenantMetricsEntry<'a> {
    Attached(Box<AttachedTenantMetrics<'a>>),
    Inactive {
        id: &'a str,
        dbname: &'a str,
        phase: &'static str,
    },
}

fn ld(a: &AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

fn secs(a: &AtomicU64) -> f64 {
    ld(a) as f64 / 1e9
}

fn single_emitter_worker_seconds(s: &EmitterStats) -> [f64; 5] {
    [
        secs(&s.batcher_busy_nanos),
        secs(&s.batcher_idle_nanos),
        secs(&s.batcher_send_nanos),
        secs(&s.inserter_ch_nanos),
        secs(&s.inserter_idle_nanos),
    ]
}

pub fn emitter_worker_seconds<'a>(
    emitters: impl IntoIterator<Item = &'a EmitterStats>,
) -> Option<[f64; 5]> {
    let mut totals = [0.0; 5];
    let mut any = false;
    for s in emitters {
        any = true;
        for (acc, v) in totals.iter_mut().zip(single_emitter_worker_seconds(s)) {
            *acc += v;
        }
    }
    any.then_some(totals)
}

pub fn merge_emitter_worker_seconds<'a>(
    into: &mut Vec<(&'static str, WorkerState, f64)>,
    emitters: impl IntoIterator<Item = &'a EmitterStats>,
) {
    let Some(totals) = emitter_worker_seconds(emitters) else {
        return;
    };
    for ((worker, state), value) in TenantMetrics::WORKER_SLOTS.into_iter().zip(totals) {
        if let Some(slot) = into
            .iter_mut()
            .find(|(w, s, _)| *w == worker && *s == state)
        {
            slot.2 = value;
        } else {
            into.push((worker, state, value));
        }
    }
}

fn decoder_records(d: &DecoderStats) -> [u64; 5] {
    [
        &d.inserts,
        &d.updates,
        &d.hot_updates,
        &d.deletes,
        &d.truncates,
    ]
    .map(ld)
}

fn plan_failures(s: &EmitterStats) -> [u64; 12] {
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
    .map(ld)
}

fn add_arr<const N: usize>(dst: &mut [u64; N], src: [u64; N]) {
    for (d, s) in dst.iter_mut().zip(src) {
        *d += s;
    }
}

fn sum_u64<'a>(emitters: &[&'a EmitterStats], pick: fn(&'a EmitterStats) -> &'a AtomicU64) -> u64 {
    emitters.iter().map(|s| ld(pick(s))).sum()
}

fn sum_secs<'a>(emitters: &[&'a EmitterStats], pick: fn(&'a EmitterStats) -> &'a AtomicU64) -> f64 {
    sum_u64(emitters, pick) as f64 / 1e9
}

fn sum_ops<'a>(
    emitters: &[&'a EmitterStats],
    pick: fn(&'a EmitterStats) -> &'a OpCounters,
) -> [u64; 7] {
    let mut out = [0u64; 7];
    for s in emitters {
        add_arr(&mut out, pick(s).load());
    }
    out
}

fn merge_table_counts(
    emitters: &[&EmitterStats],
    pick: fn(&EmitterStats) -> &TableRowCounts,
    db_name: &dyn Fn(u32) -> String,
) -> Vec<(String, String, u64)> {
    let mut merged: BTreeMap<TableKey, u64> = BTreeMap::new();
    for s in emitters {
        for (key, rows) in pick(s).snapshot() {
            *merged.entry(key).or_default() += rows;
        }
    }
    let mut rows: Vec<_> = merged.into_iter().collect();
    rows.sort_unstable_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
    rows.into_iter()
        .map(|(key, n)| (db_name(key.db_oid), key.rel.to_string(), n))
        .collect()
}

fn merge_cell_counts(emitters: &[&EmitterStats]) -> Vec<(String, &'static str, u64)> {
    let mut merged: BTreeMap<(String, &'static str), u64> = BTreeMap::new();
    for s in emitters {
        for (key, n) in s.cells_inserted_by_type.snapshot() {
            *merged.entry(key).or_default() += n;
        }
    }
    let mut rows: Vec<_> = merged.into_iter().collect();
    rows.sort_unstable_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
    rows.into_iter()
        .map(|((ty, enc), n)| (ty, enc, n))
        .collect()
}

fn merge_skipped_by_rel(
    decoders: &[&DecoderStats],
    db_name: &dyn Fn(u32) -> String,
) -> Vec<SkippedRel> {
    let mut merged: BTreeMap<SkipKey, u64> = BTreeMap::new();
    for d in decoders {
        for (key, n) in d.skipped_by_rel.snapshot() {
            *merged.entry(key).or_default() += n;
        }
    }
    let mut rows: Vec<_> = merged.into_iter().collect();
    rows.sort_unstable_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
    let mut per_reason: BTreeMap<SkipReason, usize> = BTreeMap::new();
    rows.into_iter()
        .filter(|(key, _)| {
            let seen = per_reason.entry(key.reason).or_default();
            *seen += 1;
            *seen <= UNMAPPED_STATUS_ROWS
        })
        .map(|(key, records)| SkippedRel {
            database: db_name(key.db_oid),
            rel_node: key.rel_node.to_string(),
            op: key.op,
            reason: key.reason.label(),
            records,
        })
        .collect()
}

fn build_tenant_metrics(t: &AttachedTenantMetrics<'_>) -> TenantMetrics {
    let em = |pick: fn(&EmitterStats) -> &AtomicU64| t.emitter.map_or(0, |s| ld(pick(s)));
    let em_secs = |pick: fn(&EmitterStats) -> &AtomicU64| em(pick) as f64 / 1e9;
    let or = |pick: fn(&OracleStats) -> &AtomicU64| t.oracle.map_or(0, |s| ld(pick(s)));
    let plan_fail_total = t.emitter.map_or(0, |s| plan_failures(s).into_iter().sum());
    TenantMetrics {
        id: t.id.to_owned(),
        dbname: t.dbname.to_owned(),
        phase: t.phase,
        ack_commit_timestamp_seconds: t.ack_commit_ts,
        buffer_bytes: [
            em(|s| &s.output_resident_bytes),
            em(|s| &s.batcher_open_bytes),
        ],
        worker_seconds: t.emitter.map_or([0.0; 5], single_emitter_worker_seconds),
        ack_lsn: t.ack_lsn,
        resume_safe_lsn: t.resume_safe_lsn,
        decoder_commit_lsn: t.xact_stats.drain_lsn.get(),
        lag_bytes: t.lag_bytes,
        queue_depth: t.queue_depth,
        xacts_active: t.xact_stats.xacts_active,
        xact_bytes_in_memory: t.xact_stats.bytes_in_memory,
        spill_xacts_active: t.xact_stats.spill_xacts_active,
        spill_bytes_active: t.xact_stats.spill_bytes_active,
        drain_resident_bytes: t.drain_resident.total,
        drain_chunk_resident_bytes: t.drain_resident.chunks,
        drain_row_resident_bytes: t.drain_resident.rows,
        toast_xact_spool_bytes: t.drain_resident.spool,
        resident_payload_bytes: t.budget.map_or(0, MemoryBudget::resident_bytes),
        resident_payload_peak_bytes: t.budget.map_or(0, MemoryBudget::peak_bytes),
        memory_budget_waits_total: t.budget.map_or(0, MemoryBudget::waits_total),
        memory_budget_overshoots_total: t.budget.map_or(0, MemoryBudget::overshoots_total),
        memory_budget_big_leaf_waits_total: t.budget.map_or(0, MemoryBudget::big_leaf_waits_total),
        spill_evictions_total: t.xact_stats.spill_evictions_total,
        xacts_committed_total: t.xact_stats.committed_xacts_total,
        xacts_aborted_total: t.xact_stats.aborted_xacts_total,
        raw_stash_bytes_by_storage: [
            t.xact_stats.raw_stash_bytes_mem,
            t.xact_stats.raw_stash_bytes_spill,
        ],
        oracle_blocks_total: or(|s| &s.blocks),
        oracle_rows_total: or(|s| &s.rows),
        oracle_cells_total: or(|s| &s.cells),
        oracle_conversion_errors_total: or(|s| &s.conversion_errors),
        oracle_errors_total: or(|s| &s.errors),
        catalog_boundary_holds_total: ld(&t.boundary_hold.holds),
        catalog_boundary_hold_failures_total: ld(&t.boundary_hold.failures),
        catalog_boundary_hold_seconds_total: t.boundary_hold.hold_seconds_total(),
        catalog_boundary_stalled_lsn: ld(&t.boundary_hold.stalled_lsn),
        decoder_decoded_total: ld(&t.decoder.decoded),
        decoder_records_by_op: decoder_records(t.decoder),
        decoder_buffer_lock_acquires_total: ld(&t.decoder.buffer_lock_acquires),
        decoder_buffer_lock_waits_total: ld(&t.decoder.buffer_lock_waits),
        decoder_buffer_lock_wait_seconds_total: secs(&t.decoder.buffer_lock_wait_nanos),
        decoder_partial_total: ld(&t.decoder.partial),
        decoder_toast_chunks_total: ld(&t.decoder.toast_chunks_buffered),
        decoder_toast_malformed_total: ld(&t.decoder.toast_chunks_malformed),
        decoder_toast_deletes_total: ld(&t.decoder.toast_chunk_deletes),
        decoder_catalog_not_found_total: ld(&t.decoder.catalog_not_found),
        decoder_skipped_op_total: ld(&t.decoder.skipped_op),
        decoder_skipped_no_block_total: ld(&t.decoder.skipped_no_block),
        toast_stash_buffered_total: ld(&t.decoder.toast_stash_buffered),
        raw_stash_deferred_total: ld(&t.decoder.raw_stash_deferred),
        backfill_copy_rows: em(|s| &s.backfill_copy_rows),
        backfill_copy_bytes_total: em(|s| &s.backfill_copy_bytes),
        rows_emitted: em(|s| &s.rows_emitted),
        emitter_blocks_total: em(|s| &s.blocks_sent),
        emitter_xacts_total: em(|s| &s.xacts_committed),
        emitter_unsupported_relations_total: em(|s| &s.unsupported_relations),
        emitter_deletes_discarded_total: em(|s| &s.deletes_discarded),
        emitter_retries_attempted_total: em(|s| &s.retries_attempted),
        emitter_reconnects_total: em(|s| &s.reconnects),
        queue_jobs_out_total: em(|s| &s.queue_jobs_out),
        decode_jobs_in_total: em(|s| &s.decode_jobs_in),
        decode_rows_out_total: em(|s| &s.decode_rows_out),
        insertbatch_rows_in_total: em(|s| &s.insertbatch_rows_in),
        insertbatch_batches_out_total: em(|s| &s.insertbatch_batches_out),
        inserter_batches_in_total: em(|s| &s.inserter_batches_in),
        inserter_ch_seconds_total: em_secs(|s| &s.inserter_ch_nanos),
        resident_seal_seconds_total: em_secs(|s| &s.resident_seal_nanos),
        resident_raw_bytes_total: em(|s| &s.resident_raw_bytes),
        resident_stored_bytes_total: em(|s| &s.resident_stored_bytes),
        oracle_resolve_seconds_total: em_secs(|s| &s.oracle_resolve_nanos),
        oracle_local_columns_total: em(|s| &s.oracle_local_columns),
        xact_plan_rows_total: em(|s| &s.plan_rows),
        xact_plan_bytes_by_storage: [em(|s| &s.plan_bytes_mem), em(|s| &s.plan_bytes_file)],
        xact_plan_failures_total: plan_fail_total,
        toast_chunks_stored_total: em(|s| &s.toast_chunks_stored),
        toast_tombstones_stored_total: em(|s| &s.toast_tombstones_stored),
        toast_values_fetched_total: em(|s| &s.toast_values_fetched),
        toast_fetch_miss_total: em(|s| &s.toast_fetch_miss),
        pending_outstanding_xids: em(|s| &s.pending_outstanding_xids),
        pending_undecidable_xids: em(|s| &s.pending_undecidable_xids),
    }
}

pub fn apply_tenant_metrics(
    snap: &mut MetricsSnapshot,
    entries: &[TenantMetricsEntry<'_>],
    bootstrap_oracle: Option<&OracleStats>,
    db_name: &dyn Fn(u32) -> String,
) {
    let mut tenant_views = Vec::with_capacity(entries.len());
    let mut attached = Vec::new();
    for entry in entries {
        match entry {
            TenantMetricsEntry::Attached(t) => {
                tenant_views.push(build_tenant_metrics(t));
                attached.push(t.as_ref());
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

    let mut drain_lsn: Option<Pos<Drain>> = None;
    let mut ack_commit_ts: Option<i64> = None;
    let mut stalled_lsn = 0u64;
    let mut xact_active = 0u64;
    let mut xact_bytes_in_memory = 0u64;
    let mut spill_xacts_active = 0u64;
    let mut spill_bytes_active = 0u64;
    let mut spill_evictions_total = 0u64;
    let mut xacts_committed_total = 0u64;
    let mut xacts_aborted_total = 0u64;
    let mut raw_stash_bytes_by_storage = [0u64; 2];
    let mut drain_resident_bytes = 0u64;
    let mut drain_chunk_resident_bytes = 0u64;
    let mut drain_row_resident_bytes = 0u64;
    let mut toast_xact_spool_bytes = 0u64;
    let mut resident_payload_bytes = 0u64;
    let mut resident_payload_peak_bytes = 0u64;
    let mut memory_budget_waits_total = 0u64;
    let mut memory_budget_overshoots_total = 0u64;
    let mut memory_budget_big_leaf_waits_total = 0u64;
    let mut catalog_boundary_holds_total = 0u64;
    let mut catalog_boundary_hold_failures_total = 0u64;
    let mut catalog_boundary_hold_nanos = 0u64;
    let mut decoder_decoded_total = 0u64;
    let mut decoder_records_by_op = [0u64; 5];
    let mut decoder_buffer_lock_acquires_total = 0u64;
    let mut decoder_buffer_lock_waits_total = 0u64;
    let mut decoder_buffer_lock_wait_nanos = 0u64;
    let mut decoder_partial_total = 0u64;
    let mut decoder_toast_chunks_total = 0u64;
    let mut decoder_toast_malformed_total = 0u64;
    let mut decoder_toast_deletes_total = 0u64;
    let mut decoder_catalog_not_found_total = 0u64;
    let mut decoder_skipped_op_total = 0u64;
    let mut decoder_skipped_no_block_total = 0u64;
    let mut toast_stash_buffered_total = 0u64;
    let mut raw_stash_deferred_total = 0u64;
    let mut raw_stash_records_by_kind_op = [[0u64; 7]; 2];

    let mut decoders = Vec::with_capacity(attached.len());
    let mut emitters = Vec::with_capacity(attached.len());
    let mut oracles = Vec::with_capacity(attached.len() + usize::from(bootstrap_oracle.is_some()));

    for t in &attached {
        drain_lsn = Some(drain_lsn.map_or(t.xact_stats.drain_lsn, |cur| {
            cur.min(t.xact_stats.drain_lsn)
        }));
        if let Some(ts) = t.ack_commit_ts {
            ack_commit_ts = Some(ack_commit_ts.map_or(ts, |cur| cur.min(ts)));
        }
        xact_active += t.xact_stats.xacts_active;
        xact_bytes_in_memory += t.xact_stats.bytes_in_memory;
        spill_xacts_active += t.xact_stats.spill_xacts_active;
        spill_bytes_active += t.xact_stats.spill_bytes_active;
        spill_evictions_total += t.xact_stats.spill_evictions_total;
        xacts_committed_total += t.xact_stats.committed_xacts_total;
        xacts_aborted_total += t.xact_stats.aborted_xacts_total;
        raw_stash_bytes_by_storage[0] += t.xact_stats.raw_stash_bytes_mem;
        raw_stash_bytes_by_storage[1] += t.xact_stats.raw_stash_bytes_spill;
        drain_resident_bytes += t.drain_resident.total;
        drain_chunk_resident_bytes += t.drain_resident.chunks;
        drain_row_resident_bytes += t.drain_resident.rows;
        toast_xact_spool_bytes += t.drain_resident.spool;
        if let Some(b) = t.budget {
            resident_payload_bytes += b.resident_bytes();
            resident_payload_peak_bytes += b.peak_bytes();
            memory_budget_waits_total += b.waits_total();
            memory_budget_overshoots_total += b.overshoots_total();
            memory_budget_big_leaf_waits_total += b.big_leaf_waits_total();
        }
        if let Some(o) = t.oracle {
            oracles.push(o);
        }
        catalog_boundary_holds_total += ld(&t.boundary_hold.holds);
        catalog_boundary_hold_failures_total += ld(&t.boundary_hold.failures);
        catalog_boundary_hold_nanos += ld(&t.boundary_hold.hold_nanos);
        stalled_lsn = stalled_lsn.max(ld(&t.boundary_hold.stalled_lsn));
        decoders.push(t.decoder);
        decoder_decoded_total += ld(&t.decoder.decoded);
        add_arr(&mut decoder_records_by_op, decoder_records(t.decoder));
        decoder_buffer_lock_acquires_total += ld(&t.decoder.buffer_lock_acquires);
        decoder_buffer_lock_waits_total += ld(&t.decoder.buffer_lock_waits);
        decoder_buffer_lock_wait_nanos += ld(&t.decoder.buffer_lock_wait_nanos);
        decoder_partial_total += ld(&t.decoder.partial);
        decoder_toast_chunks_total += ld(&t.decoder.toast_chunks_buffered);
        decoder_toast_malformed_total += ld(&t.decoder.toast_chunks_malformed);
        decoder_toast_deletes_total += ld(&t.decoder.toast_chunk_deletes);
        decoder_catalog_not_found_total += ld(&t.decoder.catalog_not_found);
        decoder_skipped_op_total += ld(&t.decoder.skipped_op);
        decoder_skipped_no_block_total += ld(&t.decoder.skipped_no_block);
        toast_stash_buffered_total += ld(&t.decoder.toast_stash_buffered);
        raw_stash_deferred_total += ld(&t.decoder.raw_stash_deferred);
        add_arr(
            &mut raw_stash_records_by_kind_op[0],
            t.decoder.raw_stash_dirty_ops.load(),
        );
        add_arr(
            &mut raw_stash_records_by_kind_op[1],
            t.decoder.raw_stash_marker_ops.load(),
        );
        if let Some(e) = t.emitter {
            emitters.push(e);
        }
    }
    if let Some(o) = bootstrap_oracle {
        oracles.push(o);
    }

    let oracle_sum =
        |pick: fn(&OracleStats) -> &AtomicU64| -> u64 { oracles.iter().map(|o| ld(pick(o))).sum() };

    let mut toast_values_per_fetch = HistogramSnapshot::default();
    let mut replication_latency_seconds = HistogramSnapshot::default();
    let mut xact_plan_failures_by_reason = [0u64; 12];
    for s in &emitters {
        toast_values_per_fetch.merge(s.toast_values_per_fetch.snapshot(1.0));
        replication_latency_seconds.merge(s.replication_latency.snapshot(1e6));
        add_arr(&mut xact_plan_failures_by_reason, plan_failures(s));
    }

    let mut unmapped_rows_by_table =
        merge_table_counts(&emitters, |s| &s.unmapped_rows_by_table, db_name);
    unmapped_rows_by_table.truncate(UNMAPPED_STATUS_ROWS);

    snap.tenants = tenant_views;
    snap.decoder_commit_lsn = drain_lsn.unwrap_or(Pos::ZERO);
    snap.emitter_ack_commit_timestamp_seconds = ack_commit_ts;
    snap.catalog_boundary_stalled_lsn = stalled_lsn;
    snap.xact_active = xact_active;
    snap.xact_bytes_in_memory = xact_bytes_in_memory;
    snap.spill_xacts_active = spill_xacts_active;
    snap.spill_bytes_active = spill_bytes_active;
    snap.spill_evictions_total = spill_evictions_total;
    snap.xacts_committed_total = xacts_committed_total;
    snap.xacts_aborted_total = xacts_aborted_total;
    snap.raw_stash_bytes_by_storage = raw_stash_bytes_by_storage;
    snap.drain_resident_bytes = drain_resident_bytes;
    snap.drain_chunk_resident_bytes = drain_chunk_resident_bytes;
    snap.drain_row_resident_bytes = drain_row_resident_bytes;
    snap.toast_xact_spool_bytes = toast_xact_spool_bytes;
    snap.resident_payload_bytes = resident_payload_bytes;
    snap.resident_payload_peak_bytes = resident_payload_peak_bytes;
    snap.memory_budget_waits_total = memory_budget_waits_total;
    snap.memory_budget_overshoots_total = memory_budget_overshoots_total;
    snap.memory_budget_big_leaf_waits_total = memory_budget_big_leaf_waits_total;
    snap.oracle_blocks_total = oracle_sum(|s| &s.blocks);
    snap.oracle_rows_total = oracle_sum(|s| &s.rows);
    snap.oracle_cells_total = oracle_sum(|s| &s.cells);
    snap.oracle_conversion_errors_total = oracle_sum(|s| &s.conversion_errors);
    snap.oracle_errors_total = oracle_sum(|s| &s.errors);
    snap.catalog_boundary_holds_total = catalog_boundary_holds_total;
    snap.catalog_boundary_hold_failures_total = catalog_boundary_hold_failures_total;
    snap.catalog_boundary_hold_seconds_total = catalog_boundary_hold_nanos as f64 / 1e9;
    snap.decoder_decoded_total = decoder_decoded_total;
    snap.decoder_records_by_op = decoder_records_by_op;
    snap.decoder_buffer_lock_acquires_total = decoder_buffer_lock_acquires_total;
    snap.decoder_buffer_lock_waits_total = decoder_buffer_lock_waits_total;
    snap.decoder_buffer_lock_wait_seconds_total = decoder_buffer_lock_wait_nanos as f64 / 1e9;
    snap.decoder_partial_total = decoder_partial_total;
    snap.decoder_toast_chunks_total = decoder_toast_chunks_total;
    snap.decoder_toast_malformed_total = decoder_toast_malformed_total;
    snap.decoder_toast_deletes_total = decoder_toast_deletes_total;
    snap.decoder_catalog_not_found_total = decoder_catalog_not_found_total;
    snap.decoder_skipped_op_total = decoder_skipped_op_total;
    snap.decoder_skipped_no_block_total = decoder_skipped_no_block_total;
    snap.skipped_records_by_rel = merge_skipped_by_rel(&decoders, db_name);
    snap.toast_stash_buffered_total = toast_stash_buffered_total;
    snap.raw_stash_deferred_total = raw_stash_deferred_total;
    snap.raw_stash_records_by_kind_op = raw_stash_records_by_kind_op;
    snap.buffer_bytes[Buffer::InsertOutput.index()] =
        sum_u64(&emitters, |s| &s.output_resident_bytes);
    snap.buffer_bytes[Buffer::BatcherOpen.index()] = sum_u64(&emitters, |s| &s.batcher_open_bytes);
    merge_emitter_worker_seconds(&mut snap.worker_seconds, emitters.iter().copied());
    snap.bootstrap_deferred_bytes = sum_u64(&emitters, |s| &s.bootstrap_deferred_bytes);
    snap.bootstrap_deferred_spool_bytes = sum_u64(&emitters, |s| &s.bootstrap_deferred_spool_bytes);
    snap.bootstrap_deferred_replay_bytes =
        sum_u64(&emitters, |s| &s.bootstrap_deferred_replay_bytes);
    snap.bootstrap_deferred_replayed_bytes =
        sum_u64(&emitters, |s| &s.bootstrap_deferred_replayed_bytes);
    snap.pending_rows_total = sum_u64(&emitters, |s| &s.pending_rows);
    snap.pending_tables_total = sum_u64(&emitters, |s| &s.pending_tables);
    snap.pending_tables_dropped_total = sum_u64(&emitters, |s| &s.pending_tables_dropped);
    snap.pending_xacts_settled_total = sum_u64(&emitters, |s| &s.pending_xacts_settled);
    snap.pending_outstanding_xids = sum_u64(&emitters, |s| &s.pending_outstanding_xids);
    snap.pending_undecidable_xids = sum_u64(&emitters, |s| &s.pending_undecidable_xids);
    snap.toast_chunk_puts_total = sum_u64(&emitters, |s| &s.toast_chunk_puts);
    snap.toast_chunk_put_seconds = sum_secs(&emitters, |s| &s.toast_chunk_put_nanos);
    snap.toast_chunks_stored_total = sum_u64(&emitters, |s| &s.toast_chunks_stored);
    snap.toast_tombstones_stored_total = sum_u64(&emitters, |s| &s.toast_tombstones_stored);
    snap.toast_values_fetched_total = sum_u64(&emitters, |s| &s.toast_values_fetched);
    snap.toast_value_fetch_batches_total = sum_u64(&emitters, |s| &s.toast_value_fetch_batches);
    snap.toast_value_fetch_seconds = sum_secs(&emitters, |s| &s.toast_value_fetch_nanos);
    snap.toast_values_read_ahead_total = sum_u64(&emitters, |s| &s.toast_values_read_ahead);
    snap.toast_value_wait_seconds = sum_secs(&emitters, |s| &s.toast_value_wait_nanos);
    snap.toast_values_per_fetch = toast_values_per_fetch;
    snap.replication_latency_seconds = replication_latency_seconds;
    snap.toast_image_rows_mirrored_total = sum_u64(&emitters, |s| &s.toast_image_rows_mirrored);
    snap.toast_values_filled_superseded_total =
        sum_u64(&emitters, |s| &s.toast_values_filled_superseded);
    snap.toast_values_filled_mismatch_total =
        sum_u64(&emitters, |s| &s.toast_values_filled_mismatch);
    snap.toast_values_filled_generation_total =
        sum_u64(&emitters, |s| &s.toast_values_filled_generation);
    snap.toast_values_filled_oversize_total =
        sum_u64(&emitters, |s| &s.toast_values_filled_oversize);
    snap.toast_fetch_miss_total = sum_u64(&emitters, |s| &s.toast_fetch_miss);
    snap.bootstrap_replay_covered_rows_total =
        sum_u64(&emitters, |s| &s.bootstrap_replay_covered_rows);
    snap.bootstrap_gate_tuples_by_verdict = [
        sum_u64(&emitters, |s| &s.gate_emitted),
        sum_u64(&emitters, |s| &s.gate_gated),
        sum_u64(&emitters, |s| &s.gate_deferred),
        sum_u64(&emitters, |s| &s.gate_pending),
    ];
    snap.bootstrap_gate_chunks_gated_total = sum_u64(&emitters, |s| &s.gate_chunks_gated);
    snap.bootstrap_gate_multixact_emitted_total = sum_u64(&emitters, |s| &s.gate_multixact_emitted);
    snap.toast_mirror_truncates_total = sum_u64(&emitters, |s| &s.toast_mirror_truncates);
    snap.toast_mirror_retires_total = sum_u64(&emitters, |s| &s.toast_mirror_retires);
    snap.toast_rewrite_barriers_total = sum_u64(&emitters, |s| &s.toast_rewrite_barriers);
    snap.toast_stash_decoded_total = sum_u64(&emitters, |s| &s.toast_stash_decoded);
    snap.toast_stash_discarded_total = sum_u64(&emitters, |s| &s.toast_stash_discarded);
    snap.toast_stash_in_place_total = sum_u64(&emitters, |s| &s.toast_stash_in_place);
    snap.stash_foreign_db_skipped_total = sum_u64(&emitters, |s| &s.stash_foreign_db_skipped);
    snap.xact_plan_rows = sum_u64(&emitters, |s| &s.plan_rows);
    snap.xact_plan_bytes_by_storage = [
        sum_u64(&emitters, |s| &s.plan_bytes_mem),
        sum_u64(&emitters, |s| &s.plan_bytes_file),
    ];
    snap.xact_plan_failures_by_reason = xact_plan_failures_by_reason;
    snap.raw_decode_records_by_kind_op = [
        sum_ops(&emitters, |s| &s.raw_decode_toast_ops),
        sum_ops(&emitters, |s| &s.raw_decode_ordinary_ops),
    ];
    snap.raw_decode_rows_by_op = sum_ops(&emitters, |s| &s.raw_decode_rows_ops);
    snap.emitter_rows_total = sum_u64(&emitters, |s| &s.rows_emitted);
    snap.backfill_backup_rows_total =
        sum_u64(&emitters, |s| &s.backfill_backup_walk.tuples_emitted);
    snap.backfill_backup_bytes_total = sum_u64(&emitters, |s| &s.backfill_backup_pump.bytes_tapped);
    snap.backfill_copy_rows_total = sum_u64(&emitters, |s| &s.backfill_copy_rows);
    snap.backfill_copy_bytes_total = sum_u64(&emitters, |s| &s.backfill_copy_bytes);
    snap.emitter_blocks_total = sum_u64(&emitters, |s| &s.blocks_sent);
    snap.queue_jobs_out_total = sum_u64(&emitters, |s| &s.queue_jobs_out);
    snap.decode_jobs_in_total = sum_u64(&emitters, |s| &s.decode_jobs_in);
    snap.decode_rows_out_total = sum_u64(&emitters, |s| &s.decode_rows_out);
    snap.insertbatch_rows_in_total = sum_u64(&emitters, |s| &s.insertbatch_rows_in);
    snap.insertbatch_batches_out_total = sum_u64(&emitters, |s| &s.insertbatch_batches_out);
    snap.inserter_batches_in_total = sum_u64(&emitters, |s| &s.inserter_batches_in);
    snap.inserter_ch_seconds_total = sum_secs(&emitters, |s| &s.inserter_ch_nanos);
    snap.resident_seal_seconds_total = sum_secs(&emitters, |s| &s.resident_seal_nanos);
    snap.resident_raw_bytes_total = sum_u64(&emitters, |s| &s.resident_raw_bytes);
    snap.resident_stored_bytes_total = sum_u64(&emitters, |s| &s.resident_stored_bytes);
    snap.oracle_resolve_seconds_total = sum_secs(&emitters, |s| &s.oracle_resolve_nanos);
    snap.emitter_xacts_total = sum_u64(&emitters, |s| &s.xacts_committed);
    snap.emitter_unsupported_relations = sum_u64(&emitters, |s| &s.unsupported_relations);
    snap.emitter_deletes_discarded = sum_u64(&emitters, |s| &s.deletes_discarded);
    snap.unmapped_rows_by_table = unmapped_rows_by_table;
    snap.rows_inserted_by_table =
        merge_table_counts(&emitters, |s| &s.rows_inserted_by_table, db_name);
    snap.cells_inserted_by_type = merge_cell_counts(&emitters);
    snap.emitter_retries_attempted_total = sum_u64(&emitters, |s| &s.retries_attempted);
    snap.emitter_reconnects_total = sum_u64(&emitters, |s| &s.reconnects);
    snap.oracle_local_columns_total = sum_u64(&emitters, |s| &s.oracle_local_columns);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::heap_decoder::{XLOG_HEAP_DELETE, XLOG_HEAP_INSERT};
    use crate::ops::metrics::render;
    use crate::schema::RelName;
    use crate::xact::xact_buffer::XactBufferConfig;
    use walrus::pg::walparser::{RmId, XLogRecordHeader};

    fn db_label(oid: u32) -> String {
        match oid {
            10 => "acme_db".into(),
            20 => "globex_db".into(),
            _ => format!("db{oid}"),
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
        decoder_a.buffer_lock_acquires.store(11, Ordering::Relaxed);
        decoder_a.buffer_lock_waits.store(2, Ordering::Relaxed);
        decoder_a
            .buffer_lock_wait_nanos
            .store(500_000_000, Ordering::Relaxed);
        decoder_a.partial.store(3, Ordering::Relaxed);
        decoder_a.toast_chunks_buffered.store(4, Ordering::Relaxed);
        decoder_a.toast_chunks_malformed.store(1, Ordering::Relaxed);
        decoder_a.toast_chunk_deletes.store(2, Ordering::Relaxed);
        decoder_a.catalog_not_found.store(5, Ordering::Relaxed);
        decoder_a.skipped_op.store(6, Ordering::Relaxed);
        decoder_a.skipped_no_block.store(7, Ordering::Relaxed);
        decoder_a.toast_stash_buffered.store(8, Ordering::Relaxed);
        decoder_a.raw_stash_deferred.store(9, Ordering::Relaxed);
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
        decoder_b.buffer_lock_acquires.store(22, Ordering::Relaxed);
        decoder_b.buffer_lock_waits.store(5, Ordering::Relaxed);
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
        emitter_a.backfill_copy_bytes.store(1000, Ordering::Relaxed);
        emitter_a.blocks_sent.store(5, Ordering::Relaxed);
        emitter_a.xacts_committed.store(8, Ordering::Relaxed);
        emitter_a.unsupported_relations.store(1, Ordering::Relaxed);
        emitter_a.deletes_discarded.store(2, Ordering::Relaxed);
        emitter_a.retries_attempted.store(3, Ordering::Relaxed);
        emitter_a.reconnects.store(1, Ordering::Relaxed);
        emitter_a.queue_jobs_out.store(20, Ordering::Relaxed);
        emitter_a.decode_jobs_in.store(19, Ordering::Relaxed);
        emitter_a.decode_rows_out.store(105, Ordering::Relaxed);
        emitter_a.insertbatch_rows_in.store(104, Ordering::Relaxed);
        emitter_a
            .insertbatch_batches_out
            .store(6, Ordering::Relaxed);
        emitter_a.inserter_batches_in.store(5, Ordering::Relaxed);
        emitter_a
            .inserter_ch_nanos
            .store(1_000_000_000, Ordering::Relaxed);
        emitter_a
            .inserter_idle_nanos
            .store(2_000_000_000, Ordering::Relaxed);
        emitter_a
            .batcher_busy_nanos
            .store(500_000_000, Ordering::Relaxed);
        emitter_a
            .batcher_idle_nanos
            .store(1_500_000_000, Ordering::Relaxed);
        emitter_a
            .batcher_send_nanos
            .store(250_000_000, Ordering::Relaxed);
        emitter_a
            .resident_seal_nanos
            .store(300_000_000, Ordering::Relaxed);
        emitter_a.resident_raw_bytes.store(4000, Ordering::Relaxed);
        emitter_a
            .resident_stored_bytes
            .store(2000, Ordering::Relaxed);
        emitter_a
            .oracle_resolve_nanos
            .store(400_000_000, Ordering::Relaxed);
        emitter_a.oracle_local_columns.store(9, Ordering::Relaxed);
        emitter_a
            .output_resident_bytes
            .store(1024, Ordering::Relaxed);
        emitter_a.batcher_open_bytes.store(512, Ordering::Relaxed);
        emitter_a.plan_rows.store(50, Ordering::Relaxed);
        emitter_a.plan_bytes_mem.store(4096, Ordering::Relaxed);
        emitter_a.plan_bytes_file.store(8192, Ordering::Relaxed);
        emitter_a.plan_failures_spool.store(1, Ordering::Relaxed);
        emitter_a.plan_failures_encode.store(2, Ordering::Relaxed);
        emitter_a.toast_chunks_stored.store(12, Ordering::Relaxed);
        emitter_a
            .toast_tombstones_stored
            .store(3, Ordering::Relaxed);
        emitter_a.toast_values_fetched.store(4, Ordering::Relaxed);
        emitter_a.toast_fetch_miss.store(1, Ordering::Relaxed);
        emitter_a
            .pending_outstanding_xids
            .store(2, Ordering::Relaxed);
        emitter_a
            .pending_undecidable_xids
            .store(1, Ordering::Relaxed);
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
        emitter_a
            .cells_inserted_by_type
            .counter(&("String".into(), "local"))
            .fetch_add(50, Ordering::Relaxed);
        emitter_a
            .cells_inserted_by_type
            .counter(&("UInt64".into(), "oracle"))
            .fetch_add(50, Ordering::Relaxed);

        let emitter_b = EmitterStats::default();
        emitter_b.rows_emitted.store(300, Ordering::Relaxed);
        emitter_b.backfill_copy_rows.store(40, Ordering::Relaxed);
        emitter_b.backfill_copy_bytes.store(4000, Ordering::Relaxed);
        emitter_b.blocks_sent.store(15, Ordering::Relaxed);
        emitter_b.xacts_committed.store(22, Ordering::Relaxed);
        emitter_b
            .inserter_ch_nanos
            .store(3_000_000_000, Ordering::Relaxed);
        emitter_b
            .inserter_idle_nanos
            .store(4_000_000_000, Ordering::Relaxed);
        emitter_b
            .batcher_busy_nanos
            .store(1_500_000_000, Ordering::Relaxed);
        emitter_b
            .batcher_idle_nanos
            .store(2_500_000_000, Ordering::Relaxed);
        emitter_b
            .batcher_send_nanos
            .store(750_000_000, Ordering::Relaxed);
        emitter_b
            .output_resident_bytes
            .store(2048, Ordering::Relaxed);
        emitter_b.batcher_open_bytes.store(1024, Ordering::Relaxed);
        emitter_b.plan_rows.store(120, Ordering::Relaxed);
        emitter_b.plan_bytes_mem.store(10_000, Ordering::Relaxed);
        emitter_b.plan_bytes_file.store(20_000, Ordering::Relaxed);
        emitter_b.plan_failures_drain.store(3, Ordering::Relaxed);
        emitter_b.toast_chunks_stored.store(28, Ordering::Relaxed);
        emitter_b.toast_values_fetched.store(16, Ordering::Relaxed);
        emitter_b.toast_fetch_miss.store(2, Ordering::Relaxed);
        emitter_b
            .pending_outstanding_xids
            .store(5, Ordering::Relaxed);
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
        hold_a.failures.store(1, Ordering::Relaxed);
        hold_a.hold_nanos.store(500_000_000, Ordering::Relaxed);
        hold_a.stalled_lsn.store(0, Ordering::Relaxed);

        let hold_b = BoundaryHoldStats::default();
        hold_b.holds.store(5, Ordering::Relaxed);
        hold_b.failures.store(2, Ordering::Relaxed);
        hold_b.hold_nanos.store(1_500_000_000, Ordering::Relaxed);
        hold_b.stalled_lsn.store(0x5000, Ordering::Relaxed);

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
                id: "acme",
                dbname: "acme_db",
                phase: "active",
                ack_lsn: 0x3000,
                resume_safe_lsn: 0x2800,
                lag_bytes: 100,
                queue_depth: 4,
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
                decoder: &decoder_a,
                emitter: Some(&emitter_a),
                boundary_hold: &hold_a,
            })),
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                id: "globex",
                dbname: "globex_db",
                phase: "priming",
                ack_lsn: 0x2000,
                resume_safe_lsn: 0x1800,
                lag_bytes: 500,
                queue_depth: 9,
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
                decoder: &decoder_b,
                emitter: Some(&emitter_b),
                boundary_hold: &hold_b,
            })),
            TenantMetricsEntry::Inactive {
                id: "initech",
                dbname: "initech_db",
                phase: "detached",
            },
        ];

        apply_tenant_metrics(&mut snap, &entries, Some(&boot_oracle), &db_label);

        assert_eq!(snap.tenants.len(), 3);
        assert_eq!(snap.xact_active, 7);
        assert_eq!(snap.xact_bytes_in_memory, 40_000);
        assert_eq!(snap.spill_xacts_active, 4);
        assert_eq!(snap.spill_bytes_active, 100_000);
        assert_eq!(snap.spill_evictions_total, 10);
        assert_eq!(snap.xacts_committed_total, 35);
        assert_eq!(snap.xacts_aborted_total, 5);
        assert_eq!(snap.raw_stash_bytes_by_storage, [2_000, 5_000]);
        assert_eq!(snap.decoder_commit_lsn.get(), 0x2100);
        assert_eq!(snap.drain_resident_bytes, 25_000);
        assert_eq!(snap.drain_chunk_resident_bytes, 15_000);
        assert_eq!(snap.drain_row_resident_bytes, 10_000);
        assert_eq!(snap.toast_xact_spool_bytes, 40_000);
        assert_eq!(
            snap.resident_payload_bytes,
            budget_a.resident_bytes() + budget_b.resident_bytes()
        );
        assert_eq!(
            snap.resident_payload_peak_bytes,
            budget_a.peak_bytes() + budget_b.peak_bytes()
        );
        assert_eq!(snap.oracle_blocks_total, 11);
        assert_eq!(snap.oracle_rows_total, 100);
        assert_eq!(snap.oracle_cells_total, 300);
        assert_eq!(snap.oracle_conversion_errors_total, 5);
        assert_eq!(snap.oracle_errors_total, 7);
        assert_eq!(snap.catalog_boundary_holds_total, 7);
        assert_eq!(snap.catalog_boundary_hold_failures_total, 3);
        assert!((snap.catalog_boundary_hold_seconds_total - 2.0).abs() < 1e-9);
        assert_eq!(snap.catalog_boundary_stalled_lsn, 0x5000);
        assert_eq!(snap.decoder_decoded_total, 350);
        assert_eq!(snap.decoder_records_by_op, [210, 40, 0, 100, 0]);
        assert_eq!(snap.decoder_buffer_lock_acquires_total, 33);
        assert_eq!(snap.decoder_buffer_lock_waits_total, 7);
        assert!((snap.decoder_buffer_lock_wait_seconds_total - 2.0).abs() < 1e-9);
        assert_eq!(snap.raw_stash_records_by_kind_op[0][0], 10);
        assert_eq!(snap.raw_stash_records_by_kind_op[1][1], 6);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, Some(2_000_000));
        assert_eq!(snap.buffer_bytes, [777, 3072, 1536]);
        assert_eq!(snap.emitter_rows_total, 400);
        assert_eq!(snap.backfill_copy_rows_total, 50);
        assert_eq!(snap.backfill_copy_bytes_total, 5000);
        assert_eq!(snap.emitter_blocks_total, 20);
        assert_eq!(snap.emitter_xacts_total, 30);
        assert_eq!(snap.xact_plan_rows, 170);
        assert_eq!(snap.xact_plan_bytes_by_storage, [14_096, 28_192]);
        assert_eq!(snap.xact_plan_failures_by_reason[0], 1);
        assert_eq!(snap.xact_plan_failures_by_reason[10], 2);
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
            vec![
                ("Int64".into(), "local", 350),
                ("String".into(), "local", 50),
                ("UInt64".into(), "oracle", 50),
            ]
        );
        assert_eq!(snap.skipped_records_by_rel.len(), 2);
        assert_eq!(snap.skipped_records_by_rel[0].database, "globex_db");
        assert_eq!(snap.skipped_records_by_rel[0].records, 2);
        assert_eq!(snap.skipped_records_by_rel[1].database, "acme_db");
        assert_eq!(snap.skipped_records_by_rel[1].records, 1);
        assert!(
            snap.worker_seconds
                .contains(&("pump", WorkerState::Busy, 9.0))
        );
        assert!(
            snap.worker_seconds
                .contains(&("batcher", WorkerState::Busy, 2.0))
        );
        assert!(
            snap.worker_seconds
                .contains(&("inserter", WorkerState::Busy, 4.0))
        );

        let body = render(snap);
        for want in [
            "walshadow_xact_active 7",
            "walshadow_tenant_xacts_active{tenant=\"acme\"} 2",
            "walshadow_tenant_xacts_active{tenant=\"globex\"} 5",
            "walshadow_tenant_xacts_active{tenant=\"initech\"} 0",
            "walshadow_xact_bytes_in_memory 40000",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"acme\"} 11000",
            "walshadow_tenant_xact_bytes_in_memory{tenant=\"globex\"} 29000",
            "walshadow_drain_resident_bytes 25000",
            "walshadow_tenant_drain_resident_bytes{tenant=\"acme\"} 8000",
            "walshadow_tenant_drain_resident_bytes{tenant=\"globex\"} 17000",
            "walshadow_oracle_blocks_total 11",
            "walshadow_tenant_oracle_blocks_total{tenant=\"acme\"} 3",
            "walshadow_tenant_oracle_blocks_total{tenant=\"globex\"} 7",
            "walshadow_buffer_bytes{buffer=\"walsender_send_queue\"} 777",
            "walshadow_buffer_bytes{buffer=\"insert_output\"} 3072",
            "walshadow_buffer_bytes{buffer=\"batcher_open\"} 1536",
            "walshadow_tenant_buffer_bytes{tenant=\"acme\",buffer=\"insert_output\"} 1024",
            "walshadow_tenant_buffer_bytes{tenant=\"globex\",buffer=\"insert_output\"} 2048",
            "walshadow_worker_seconds_total{worker=\"batcher\",state=\"busy\"} 2.0",
            "walshadow_worker_seconds_total{worker=\"inserter\",state=\"busy\"} 4.0",
            "walshadow_tenant_worker_seconds_total{tenant=\"acme\",worker=\"batcher\",state=\"busy\"} 0.5",
            "walshadow_tenant_worker_seconds_total{tenant=\"globex\",worker=\"batcher\",state=\"busy\"} 1.5",
            "walshadow_position_lsn{at=\"decoder_commit\"} 8448",
            "walshadow_tenant_decoder_commit_lsn{tenant=\"acme\"} 12800",
            "walshadow_tenant_decoder_commit_lsn{tenant=\"globex\"} 8448",
            "walshadow_position_lsn{at=\"catalog_boundary_stalled\"} 20480",
            "walshadow_tenant_catalog_boundary_stalled_lsn{tenant=\"acme\"} 0",
            "walshadow_tenant_catalog_boundary_stalled_lsn{tenant=\"globex\"} 20480",
            "walshadow_tenant_xact_plan_failures_total{tenant=\"acme\"} 3",
            "walshadow_tenant_xact_plan_failures_total{tenant=\"globex\"} 3",
            "walshadow_table_rows_inserted_total{database=\"acme_db\",table=\"public.orders\"} 100",
            "walshadow_table_rows_inserted_total{database=\"globex_db\",table=\"public.invoices\"} 300",
            "walshadow_cells_inserted_total{type=\"Int64\",encoding=\"local\"} 350",
            "walshadow_decoder_skipped_records_total{database=\"acme_db\",rel_node=\"16401\",op=\"insert\",reason=\"not_covered\"} 1",
            "walshadow_decoder_skipped_records_total{database=\"globex_db\",rel_node=\"16402\",op=\"insert\",reason=\"not_covered\"} 2",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }

    #[test]
    fn inactive_only_tenants_zero_aggregates_and_skip_worker_merge() {
        let mut snap = MetricsSnapshot {
            xact_active: 9,
            emitter_rows_total: 42,
            buffer_bytes: [555, 100, 200],
            worker_seconds: vec![("pump", WorkerState::Busy, 3.0)],
            ..Default::default()
        };
        let entries = [TenantMetricsEntry::Inactive {
            id: "idle",
            dbname: "idle_db",
            phase: "pending",
        }];
        apply_tenant_metrics(&mut snap, &entries, None, &db_label);
        assert_eq!(snap.tenants.len(), 1);
        assert_eq!(snap.tenants[0].phase, "pending");
        assert_eq!(snap.xact_active, 0);
        assert_eq!(snap.emitter_rows_total, 0);
        assert_eq!(snap.decoder_commit_lsn.get(), 0);
        assert_eq!(snap.emitter_ack_commit_timestamp_seconds, None);
        assert_eq!(snap.buffer_bytes, [555, 0, 0]);
        assert_eq!(snap.worker_seconds, vec![("pump", WorkerState::Busy, 3.0)]);

        let dec = DecoderStats::default();
        let hold = BoundaryHoldStats::default();
        let bare = [TenantMetricsEntry::Attached(Box::new(
            AttachedTenantMetrics {
                id: "metrics_only",
                dbname: "bare_db",
                phase: "active",
                ack_lsn: 0,
                resume_safe_lsn: 0,
                lag_bytes: 0,
                queue_depth: 0,
                ack_commit_ts: None,
                xact_stats: XactBufferStats::default(),
                drain_resident: DrainResidentBytes::default(),
                budget: None,
                oracle: None,
                decoder: &dec,
                emitter: None,
                boundary_hold: &hold,
            },
        ))];
        apply_tenant_metrics(&mut snap, &bare, None, &db_label);
        assert_eq!(snap.tenants[0].id, "metrics_only");
        assert_eq!(snap.tenants[0].resident_payload_bytes, 0);
        assert_eq!(snap.tenants[0].oracle_blocks_total, 0);
        assert_eq!(snap.tenants[0].rows_emitted, 0);
        assert_eq!(snap.tenants[0].worker_seconds, [0.0; 5]);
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
        let merged = merge_skipped_by_rel(&[&dec], &db_label);
        let not_covered: Vec<_> = merged
            .iter()
            .filter(|r| r.reason == "not_covered")
            .collect();
        assert_eq!(not_covered.len(), UNMAPPED_STATUS_ROWS);
        assert!(not_covered.iter().all(|r| r.database == "acme_db"));
        assert!(
            merged
                .iter()
                .any(|r| r.reason == "unresolvable" && r.database == "db99")
        );
    }

    #[test]
    fn single_database_render_is_byte_identical_without_tenants() {
        let single = MetricsSnapshot {
            xact_active: 2,
            xact_bytes_in_memory: 4096,
            drain_resident_bytes: 1024,
            resident_payload_bytes: 8192,
            oracle_blocks_total: 3,
            emitter_rows_total: 100,
            decoder_commit_lsn: Pos::new(0x1000),
            emitter_ack_commit_timestamp_seconds: Some(1_500_000),
            buffer_bytes: [10, 20, 30],
            worker_seconds: vec![
                ("pump", WorkerState::Busy, 1.0),
                ("batcher", WorkerState::Busy, 0.5),
            ],
            ..Default::default()
        };
        let body = render(single);
        assert!(!body.contains("walshadow_tenant_"));
        assert!(!body.contains("tenant="));
        for want in [
            "walshadow_xact_active 2",
            "walshadow_xact_bytes_in_memory 4096",
            "walshadow_drain_resident_bytes 1024",
            "walshadow_resident_payload_bytes 8192",
            "walshadow_oracle_blocks_total 3",
            "walshadow_emitter_rows_total 100",
            "walshadow_position_lsn{at=\"decoder_commit\"} 4096",
            "walshadow_commit_timestamp_seconds{at=\"ack\"} 946684801.5",
            "walshadow_buffer_bytes{buffer=\"walsender_send_queue\"} 10",
            "walshadow_buffer_bytes{buffer=\"insert_output\"} 20",
            "walshadow_buffer_bytes{buffer=\"batcher_open\"} 30",
            "walshadow_worker_seconds_total{worker=\"batcher\",state=\"busy\"} 0.5",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }
}
