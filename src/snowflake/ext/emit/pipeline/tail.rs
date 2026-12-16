//! k16 fork: Snowflake delivery tail, attached to `emit::pipeline::tail` as
//! its `snowflake` child module so the upstream file carries only the hook. See
//! FORK.md before moving code back into upstream-owned files.
//!
//! Upstream's tail merges ClickHouse column chunks. Snowflake instead takes
//! source bytes: live and replayed WAL records as pending segments
//! ([`BatcherMsg::Pending`]) and bootstrap, backup and COPY rows as load
//! slabs, and reads them through [`crate::snowflake::types`].

use super::*;

use crate::budget::{MemoryBudget, MemoryPermit};
use crate::emit::pipeline::batcher::LoadRow;
use crate::emit::pipeline::encode::PendingSegment;
use crate::emit::pipeline::plan_spool::PendingHeap;
use crate::emitter_config::EmitterConfig;
use crate::ops::oracle::Oracle;
use crate::schema::{RelDescriptor, RelName};
use crate::snowflake::changes::{backfill_change, record_changes, record_images};
use crate::snowflake::runtime::SnowflakeRuntime;
use crate::snowflake::types::{Change, Lineage, SnowflakeRow, TableSchema, render_chunk};
use std::time::Duration;
use tokio::time::Instant;

/// [`spawn_with_config`] hook: a Snowflake destination replaces the
/// ClickHouse batcher, inserter pool and resolver with its own tail
pub(super) fn snowflake_tail(
    dest: &DestEmitter,
    stats: &Arc<EmitterStats>,
    emitter_ack: &Arc<Monotone<EmitterAck>>,
    fatal: &Fatal,
    oracle: &Option<Arc<Oracle>>,
) -> Option<(mpsc::Sender<BatcherMsg>, AckHandle, TailParts)> {
    let emitter = dest.current();
    stats.set_destination_from_config(&emitter);
    let runtime = emitter.snowflake.get()?;
    Some(spawn_snowflake_tail(
        &emitter,
        runtime,
        stats.clone(),
        emitter_ack.clone(),
        fatal.clone(),
        oracle.clone(),
    ))
}

struct SnowflakeLookup {
    rel: Arc<RelDescriptor>,
    route: Arc<crate::emit::route::RouteSnapshot>,
    schema: TableSchema,
    lineage: (u64, u64),
}

struct SnowflakeBatch {
    snapshot: Option<String>,
    schema: TableSchema,
    rows: Vec<SnowflakeRow>,
    per_seq: HashMap<u64, u64>,
    permits: Vec<Arc<MemoryPermit>>,
    charge: Option<MemoryPermit>,
    bytes: usize,
    deadline: Instant,
}

/// Source bytes of one routed change
enum SnowflakeInput {
    /// WAL record with resolved external values, committed at `commit_lsn`
    Record { heap: PendingHeap, commit_lsn: u64 },
    /// Bootstrap, backup or COPY tuple
    Load(LoadRow),
}

/// A routed input with the table it resolved to and the ack rows it counts
struct SnowflakeRouted {
    rel: Arc<RelDescriptor>,
    route: Arc<crate::emit::route::RouteSnapshot>,
    seq: u64,
    /// Rows the producer placed under `seq` for this input
    weight: u64,
    input: SnowflakeInput,
}

/// One routed input's warehouse rows and the ack rows it settles
struct SnowflakeInputRows {
    seq: u64,
    weight: u64,
    rows: Vec<SnowflakeRow>,
}

enum SnowflakeTableMsg {
    /// One relation's inputs of one message, in placement order, sharing
    /// that message's memory permit
    Rows(Vec<SnowflakeRouted>, Option<Arc<MemoryPermit>>),
    Flush(oneshot::Sender<()>),
}

/// Per-relation worker channels and the tasks behind them
struct SnowflakeRouter<'a> {
    senders: HashMap<RelName, mpsc::Sender<SnowflakeTableMsg>>,
    workers: tokio::task::JoinSet<()>,
    runtime: &'a Arc<SnowflakeRuntime>,
    snapshot_operations: &'a HashMap<RelName, String>,
    stats: &'a Arc<EmitterStats>,
    oracle: Option<&'a Arc<Oracle>>,
    ack: &'a AckHandle,
    fatal: &'a Fatal,
    budgets: BatchLimits,
}

#[derive(Clone)]
struct BatchLimits {
    rows: usize,
    bytes: usize,
    timeout: Duration,
    output: Option<MemoryBudget>,
}

fn spawn_snowflake_tail(
    emitter: &EmitterConfig,
    runtime: Arc<SnowflakeRuntime>,
    stats: Arc<EmitterStats>,
    emitter_ack: Arc<Monotone<EmitterAck>>,
    fatal: Fatal,
    oracle: Option<Arc<Oracle>>,
) -> (mpsc::Sender<BatcherMsg>, AckHandle, TailParts) {
    let (ack, collector) = ack::spawn_observed(emitter_ack, fatal.clone(), Some(stats.clone()));
    let (msg_tx, mut rx) = mpsc::channel::<BatcherMsg>(256);
    let worker_ack = ack.clone();
    let snapshot_operations = emitter.snowflake_snapshots.clone();
    let mut budgets = BatchLimits {
        rows: runtime.config.batch_rows,
        bytes: runtime.config.batch_bytes,
        timeout: Duration::from_millis(runtime.config.flush_interval_ms),
        output: None,
    };
    if let Some(pool) = &emitter.tenant_output {
        let output = runtime.output_budget(pool, stats.output_resident_bytes.clone());
        budgets.bytes = budgets.bytes.min(output.batch_max());
        budgets.output = Some(output);
    }
    let worker = crate::task_scope::spawn(async move {
        let mut router = SnowflakeRouter {
            senders: HashMap::new(),
            workers: tokio::task::JoinSet::new(),
            runtime: &runtime,
            snapshot_operations: &snapshot_operations,
            stats: &stats,
            oracle: oracle.as_ref(),
            ack: &worker_ack,
            fatal: &fatal,
            budgets,
        };
        while let Some(msg) = rx.recv().await {
            let routed = match msg {
                BatcherMsg::Pending(segments, permit) => {
                    router.route_pending(segments, permit).await
                }
                BatcherMsg::Load(slab) => router.route_load(slab).await,
                // Snowflake plans stay resident; only a transaction past
                // `[ch] plan_disk_max` spills to column chunks
                BatcherMsg::Segments(_) | BatcherMsg::Encoded(_) => Err(
                    "ClickHouse-encoded rows reached the Snowflake tail: a transaction \
                     outgrew `[ch] plan_disk_max`"
                        .into(),
                ),
                BatcherMsg::FlushAll(reply) => match router.flush().await {
                    Ok(()) => {
                        let _ = reply.send(());
                        Ok(())
                    }
                    Err(e) => Err(format!("flush: {e}")),
                },
            };
            if let Err(e) = routed {
                fatal.set(format!("snowflake tail: {e}"));
                break;
            }
        }
        let SnowflakeRouter {
            senders,
            mut workers,
            ..
        } = router;
        drop(senders);
        while let Some(result) = workers.join_next().await {
            if let Err(e) = result {
                fatal.set(format!("snowflake table worker panicked: {e}"));
            }
        }
    });
    (
        msg_tx,
        ack,
        TailParts {
            collector,
            batcher: worker,
            resolvers: Vec::new(),
            inserters: Vec::new(),
        },
    )
}

impl SnowflakeRouter<'_> {
    /// Route every record of `segments`, which share `permit`
    async fn route_pending(
        &mut self,
        segments: Vec<PendingSegment>,
        permit: Option<MemoryPermit>,
    ) -> Result<(), String> {
        let permit = permit.map(Arc::new);
        let mut routed = Vec::new();
        let mut recovered = Vec::new();
        for PendingSegment { seq, rows, records } in segments {
            let commit_lsn = records.commit_lsn();
            let mut counted = 0;
            let mut covered = 0;
            for heap in records.into_heaps() {
                let weight = heap.planned_rows().map_err(|e| e.to_string())?;
                counted += weight;
                if self.runtime.covers_replayed_row(
                    heap.input().descriptor.oid,
                    commit_lsn,
                    heap.input().input.source_lsn,
                ) {
                    covered += weight;
                    continue;
                }
                routed.push(SnowflakeRouted {
                    rel: heap.input().descriptor.clone(),
                    route: heap.route().clone(),
                    seq,
                    weight,
                    input: SnowflakeInput::Record { heap, commit_lsn },
                });
            }
            if counted != rows {
                return Err(format!(
                    "seq {seq} carries {counted} rows, {rows} were placed"
                ));
            }
            if covered > 0 {
                recovered.push((seq, covered));
            }
        }
        if !recovered.is_empty() {
            self.ack.delivered(recovered);
        }
        self.route(routed, permit).await
    }

    /// Route every row of `slab`, which share its leaf permit
    async fn route_load(
        &mut self,
        slab: crate::emit::pipeline::batcher::Slab,
    ) -> Result<(), String> {
        let crate::emit::pipeline::batcher::Slab {
            tables,
            rows,
            permit,
            queued,
            ..
        } = slab;
        let routed = rows
            .into_iter()
            .map(|row| {
                let table = &tables[row.table as usize];
                SnowflakeRouted {
                    rel: table.rel.clone(),
                    route: table.route.clone(),
                    seq: row.seq,
                    weight: 1,
                    input: SnowflakeInput::Load(row),
                }
            })
            .collect();
        let routed = self.route(routed, permit).await;
        // The lane may queue its next slab once this one is with the workers
        drop(queued);
        routed
    }

    /// One send per relation per message, not per row. Grouping by source
    /// name keeps each relation's rows in placement order even when the
    /// message lists it under more than one descriptor version
    async fn route(
        &mut self,
        rows: Vec<SnowflakeRouted>,
        permit: Option<Arc<MemoryPermit>>,
    ) -> Result<(), String> {
        let mut groups: Vec<(RelName, Vec<SnowflakeRouted>)> = Vec::new();
        let mut slot_of: HashMap<RelName, usize> = HashMap::new();
        for row in rows {
            let slot = *slot_of.entry(row.rel.rel_name.clone()).or_insert_with(|| {
                groups.push((row.rel.rel_name.clone(), Vec::new()));
                groups.len() - 1
            });
            groups[slot].1.push(row);
        }
        for (rel, group) in groups {
            let tx = self.sender(rel);
            tx.send(SnowflakeTableMsg::Rows(group, permit.clone()))
                .await
                .map_err(|_| "Snowflake table worker closed".to_string())?;
        }
        Ok(())
    }

    fn sender(&mut self, key: RelName) -> mpsc::Sender<SnowflakeTableMsg> {
        if let Some(tx) = self.senders.get(&key) {
            return tx.clone();
        }
        let (tx, rx) = mpsc::channel(32);
        self.workers.spawn(snowflake_table_worker(
            self.runtime.clone(),
            self.snapshot_operations.get(&key).cloned(),
            self.stats.clone(),
            self.oracle.cloned(),
            self.ack.clone(),
            self.fatal.clone(),
            rx,
            self.budgets.clone(),
        ));
        self.senders.insert(key, tx.clone());
        tx
    }

    /// Deliver every open batch, then reply
    async fn flush(&mut self) -> Result<(), String> {
        let mut replies = Vec::with_capacity(self.senders.len());
        for tx in self.senders.values() {
            let (done_tx, done_rx) = oneshot::channel();
            if tx.send(SnowflakeTableMsg::Flush(done_tx)).await.is_err() {
                return Err("table worker closed before flush".into());
            }
            replies.push(done_rx);
        }
        for result in futures::future::join_all(replies).await {
            if result.is_err() {
                return Err("table worker failed during flush".into());
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn snowflake_table_worker(
    runtime: Arc<SnowflakeRuntime>,
    snapshot: Option<String>,
    stats: Arc<EmitterStats>,
    oracle: Option<Arc<Oracle>>,
    ack: AckHandle,
    fatal: Fatal,
    mut rx: mpsc::Receiver<SnowflakeTableMsg>,
    budgets: BatchLimits,
) {
    let mut lookup = None;
    let mut output = TableOutput {
        runtime: &runtime,
        stats: &stats,
        ack: &ack,
        snapshot: snapshot.as_deref(),
        limits: &budgets,
        batch: None,
        deliveries: tokio::task::JoinSet::new(),
    };
    'worker: loop {
        let next = output.batch.as_ref().map(|b| b.deadline);
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(SnowflakeTableMsg::Rows(rows, permit)) => {
                    for run in runs(rows) {
                        if let Err(e) = output.write_run(&mut lookup, oracle.as_deref(), run, permit.as_ref()).await {
                            fatal.set(format!("snowflake table: {e}"));
                            break 'worker;
                        }
                    }
                }
                Some(SnowflakeTableMsg::Flush(reply)) => {
                    if let Err(e) = output.flush().await {
                        fatal.set(format!("snowflake table flush: {e}"));
                        break;
                    }
                    let _ = reply.send(());
                }
                None => {
                    if let Err(e) = output.flush().await {
                        fatal.set(format!("snowflake table final flush: {e}"));
                    }
                    break;
                }
            },
            _ = async { if let Some(at) = next { tokio::time::sleep_until(at).await } }, if next.is_some() => {
                if let Err(e) = output.deliver().await {
                    fatal.set(format!("snowflake table deadline: {e}"));
                    break;
                }
            },
            result = output.deliveries.join_next(), if !output.deliveries.is_empty() => {
                if let Err(e) = snowflake_delivery_result(result) {
                    fatal.set(format!("snowflake table delivery: {e}"));
                    break;
                }
            }
        }
    }
}

/// Split a relation's inputs into runs sharing one descriptor and route
fn runs(rows: Vec<SnowflakeRouted>) -> Vec<Vec<SnowflakeRouted>> {
    let mut runs: Vec<Vec<SnowflakeRouted>> = Vec::new();
    for row in rows {
        match runs.last_mut() {
            Some(run)
                if Arc::ptr_eq(&run[0].rel, &row.rel) && Arc::ptr_eq(&run[0].route, &row.route) =>
            {
                run.push(row)
            }
            _ => runs.push(vec![row]),
        }
    }
    runs
}

struct TableOutput<'a> {
    runtime: &'a Arc<SnowflakeRuntime>,
    stats: &'a Arc<EmitterStats>,
    ack: &'a AckHandle,
    snapshot: Option<&'a str>,
    limits: &'a BatchLimits,
    batch: Option<SnowflakeBatch>,
    deliveries: tokio::task::JoinSet<Result<(), String>>,
}

impl TableOutput<'_> {
    async fn deliver(&mut self) -> Result<(), String> {
        snowflake_start_delivery(
            self.runtime,
            self.stats,
            self.ack,
            &mut self.batch,
            &mut self.deliveries,
            self.runtime.config.channels_per_table,
        )
        .await
    }

    async fn flush(&mut self) -> Result<(), String> {
        self.deliver().await?;
        snowflake_drain_deliveries(&mut self.deliveries).await
    }

    async fn write_run(
        &mut self,
        lookup: &mut Option<SnowflakeLookup>,
        oracle: Option<&Oracle>,
        run: Vec<SnowflakeRouted>,
        permit: Option<&Arc<MemoryPermit>>,
    ) -> Result<(), String> {
        let runtime = self.runtime;
        let snapshot = self.snapshot;
        let Some(first) = run.first() else {
            return Ok(());
        };
        let (rel, route) = (first.rel.clone(), first.route.clone());
        let cached = if let Some(cached) = lookup
            .as_ref()
            .filter(|cached| Arc::ptr_eq(&cached.rel, &rel) && Arc::ptr_eq(&cached.route, &route))
        {
            cached
        } else {
            let schema = runtime
                .schema_for(&rel, &route)
                .await
                .map_err(|e| e.to_string())?;
            let mut lineage = runtime.lineage(&rel).map_err(|e| e.to_string())?;
            if let Some(operation) = snapshot {
                lineage.1 = runtime
                    .state
                    .generation(operation)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| "missing snapshot generation".to_owned())?
                    .generation_id;
            }
            lookup.insert(SnowflakeLookup {
                rel: rel.clone(),
                route: route.clone(),
                schema,
                lineage,
            })
        };
        let schema = cached.schema.clone();
        let (incarnation, generation) = cached.lineage;
        let lineage = Lineage {
            source_identity: &runtime.source_identity,
            relation_incarnation: incarnation,
            load_generation: generation,
        };
        let images = run
            .iter()
            .map(|r| match &r.input {
                SnowflakeInput::Record { heap, .. } => record_images(heap.input()).map(Some),
                SnowflakeInput::Load(_) => Ok(None),
            })
            .collect::<Result<Vec<_>, String>>()?;
        let mut changes: Vec<Change<'_>> = Vec::with_capacity(run.len());
        let mut through = Vec::new();
        for (r, images) in run.iter().zip(&images) {
            let start = changes.len();
            match (&r.input, images) {
                (SnowflakeInput::Record { heap, commit_lsn }, Some(images)) => {
                    changes.extend(record_changes(
                        images,
                        heap.patches(),
                        heap.input().input.source_lsn,
                        *commit_lsn,
                    )?);
                }
                (SnowflakeInput::Load(row), _) => {
                    let (tuple, patch) = row.snowflake_parts();
                    changes.push(backfill_change(tuple, patch, &rel, 0)?);
                }
                (SnowflakeInput::Record { .. }, None) => unreachable!("record images built above"),
            }
            if self.limits.output.is_some() && changes.len() - start > 1 {
                through.extend((start + 1..=changes.len()).map(|end| (r.seq, 1, end)));
            } else {
                through.push((r.seq, r.weight, changes.len()));
            }
        }
        let mut through = through.into_iter().peekable();
        let mut start = 0;
        while start < changes.len() {
            let mut charge = None;
            let mut remaining = None;
            if let Some(pool) = &self.limits.output {
                let mut rows = self.limits.rows;
                let mut bytes = self.limits.bytes;
                if let Some(batch) = &self.batch {
                    rows -= batch.rows.len();
                    bytes -= batch.bytes;
                } else {
                    charge = Some(pool.admit(bytes).await);
                }
                remaining = Some((rows, bytes));
            }
            let (rows, ends) =
                render_chunk(&schema, &rel, &changes[start..], lineage, oracle, remaining).await?;
            let mut rows = rows.into_iter();
            let mut taken = 0;
            let stop = start + ends.len();
            while let Some((seq, weight, end)) = through.next_if(|&(_, _, end)| end <= stop) {
                let end_row = (end - start).checked_sub(1).map_or(taken, |i| ends[i]);
                let input = SnowflakeInputRows {
                    seq,
                    weight,
                    rows: rows.by_ref().take(end_row - taken).collect(),
                };
                taken = end_row;
                snowflake_append(
                    &mut self.batch,
                    self.snapshot,
                    &schema,
                    input,
                    permit,
                    self.limits.timeout,
                    charge.take(),
                )?;
                if (remaining.is_none() || end == stop)
                    && self.batch.as_ref().is_some_and(|b| {
                        b.rows.len() >= self.limits.rows || b.bytes >= self.limits.bytes
                    })
                {
                    self.deliver().await?;
                }
            }
            start = stop;
        }
        Ok(())
    }
}

/// Add one input's rows to the open batch
fn snowflake_append(
    batch: &mut Option<SnowflakeBatch>,
    snapshot: Option<&str>,
    schema: &TableSchema,
    input: SnowflakeInputRows,
    chunk_permit: Option<&Arc<MemoryPermit>>,
    timeout: Duration,
    charge: Option<MemoryPermit>,
) -> Result<(), String> {
    let held = batch.get_or_insert_with(|| SnowflakeBatch {
        snapshot: snapshot.map(str::to_owned),
        schema: schema.clone(),
        rows: Vec::new(),
        per_seq: HashMap::new(),
        permits: Vec::new(),
        charge,
        bytes: 0,
        deadline: Instant::now() + timeout,
    });
    if held.schema != *schema {
        return Err("Snowflake schema changed inside open batch".into());
    }
    if input.weight > 0 {
        *held.per_seq.entry(input.seq).or_insert(0) += input.weight;
    }
    let bytes: usize = input.rows.iter().map(SnowflakeRow::staged_bytes).sum();
    held.bytes = held.bytes.saturating_add(bytes);
    held.rows.extend(input.rows);
    // A message's rows arrive together: hold its permit once per batch,
    // unless the batch's output charge already covers its rows
    if held.charge.is_none()
        && let Some(p) = chunk_permit
        && !held.permits.last().is_some_and(|last| Arc::ptr_eq(last, p))
    {
        held.permits.push(p.clone());
    }
    Ok(())
}
async fn snowflake_start_delivery(
    runtime: &Arc<SnowflakeRuntime>,
    stats: &Arc<EmitterStats>,
    ack: &AckHandle,
    batch: &mut Option<SnowflakeBatch>,
    deliveries: &mut tokio::task::JoinSet<Result<(), String>>,
    max_parallel: usize,
) -> Result<(), String> {
    let Some(mut held) = batch.take() else {
        return Ok(());
    };
    if let Some(charge) = &mut held.charge {
        charge.settle(held.bytes as u64);
    }
    while deliveries.len() >= max_parallel {
        snowflake_delivery_result(deliveries.join_next().await)?;
    }
    let runtime = runtime.clone();
    let ack = ack.clone();
    let stats = stats.clone();
    deliveries.spawn(async move {
        complete_after_delivery(
            async {
                let n_rows = held.rows.len() as u64;
                let started = std::time::Instant::now();
                let res = runtime
                    .deliver_batch(
                        held.schema,
                        held.rows,
                        held.snapshot.as_deref(),
                        held.charge,
                    )
                    .await;
                stats.snowflake_delivery_nanos.fetch_add(
                    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    std::sync::atomic::Ordering::Relaxed,
                );
                res?;
                stats
                    .rows_emitted
                    .fetch_add(n_rows, std::sync::atomic::Ordering::Relaxed);
                stats
                    .blocks_sent
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            },
            &ack,
            held.per_seq.into_iter().collect(),
            held.permits,
        )
        .await
    });
    Ok(())
}
fn snowflake_delivery_result(
    result: Option<Result<Result<(), String>, tokio::task::JoinError>>,
) -> Result<(), String> {
    match result {
        Some(Ok(result)) => result,
        Some(Err(e)) => Err(format!("delivery task failed: {e}")),
        None => Err("delivery task disappeared".into()),
    }
}
async fn snowflake_drain_deliveries(
    deliveries: &mut tokio::task::JoinSet<Result<(), String>>,
) -> Result<(), String> {
    while !deliveries.is_empty() {
        snowflake_delivery_result(deliveries.join_next().await)?;
    }
    Ok(())
}

async fn complete_after_delivery<F>(
    delivery: F,
    ack: &AckHandle,
    per_seq: Vec<(u64, u64)>,
    permits: Vec<Arc<MemoryPermit>>,
) -> Result<(), String>
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    delivery.await.map_err(|e| e.to_string())?;
    ack.delivered(per_seq);
    drop(permits);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn snowflake_delivery_failure_does_not_advance_ack() {
        let watermark = Arc::new(Monotone::<EmitterAck>::new(crate::pos::Pos::ZERO));
        let (ack, collector) = ack::spawn(watermark.clone(), Fatal::new());
        let mut seqs = ack.seqs(0);
        let (first, second) = (
            seqs.open(100, None, ack::Publish::Commit),
            seqs.open(200, None, ack::Publish::Commit),
        );
        seqs.place(first, 1);
        seqs.place(second, 1);
        let failed = complete_after_delivery(
            async { anyhow::bail!("warehouse rejected batch") },
            &ack,
            vec![(0, 1)],
            vec![],
        )
        .await;
        assert!(failed.is_err());
        complete_after_delivery(async { Ok(()) }, &ack, vec![(1, 1)], vec![])
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), ack.wait_through(2))
                .await
                .is_err()
        );
        complete_after_delivery(async { Ok(()) }, &ack, vec![(0, 1)], vec![])
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), ack.wait_through(2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(watermark.get(), 200);
        drop((ack, seqs));
        collector.await.unwrap();
    }

    #[test]
    fn inputs_add_converted_bytes_and_their_ack_rows() {
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            columns: vec![],
            key_indexes: vec![],
            relation_oid: 1,
        };
        let row = |text: &str| SnowflakeRow {
            values: vec![crate::snowflake::types::SnowflakeValue::Text(text.into())],
            key: "k".into(),
            source_identity: "s".into(),
            relation_incarnation: 1,
            load_generation: 0,
            commit_lsn: 3,
            record_lsn: 2,
            row_ordinal: 0,
            event_id: "e".into(),
            deleted: false,
        };
        let input = |seq, weight, rows: Vec<SnowflakeRow>| SnowflakeInputRows { seq, weight, rows };
        let mut batch = None;
        let big = "x".repeat(1 << 16);
        let append = |batch: &mut Option<SnowflakeBatch>, input| {
            snowflake_append(
                batch,
                None,
                &schema,
                input,
                None,
                Duration::from_secs(1),
                None,
            )
        };
        append(&mut batch, input(4, 2, vec![row(&big), row("")])).unwrap();
        // An input the planner placed no rows for settles none
        append(&mut batch, input(4, 0, vec![row("")])).unwrap();
        append(&mut batch, input(5, 1, vec![row("")])).unwrap();
        let held = batch.as_ref().unwrap();
        assert_eq!(held.rows.len(), 4);
        let mut settled: Vec<_> = held.per_seq.iter().map(|(s, n)| (*s, *n)).collect();
        settled.sort();
        assert_eq!(settled, [(4, 2), (5, 1)]);
        assert_eq!(
            held.bytes,
            held.rows
                .iter()
                .map(SnowflakeRow::staged_bytes)
                .sum::<usize>()
        );
        assert!(held.bytes > 1 << 16);

        let other = TableSchema {
            table: "U".into(),
            ..schema.clone()
        };
        let err = snowflake_append(
            &mut batch,
            None,
            &other,
            input(6, 1, vec![]),
            None,
            Duration::from_secs(1),
            None,
        );
        assert!(err.unwrap_err().contains("schema changed"));
    }

    #[tokio::test]
    async fn concurrent_snowflake_batches_ack_contiguously() {
        let watermark = Arc::new(Monotone::<EmitterAck>::new(crate::pos::Pos::ZERO));
        let (ack, collector) = ack::spawn(watermark.clone(), Fatal::new());
        let mut seqs = ack.seqs(0);
        let (first, second) = (
            seqs.open(100, None, ack::Publish::Commit),
            seqs.open(200, None, ack::Publish::Commit),
        );
        seqs.place(first, 1);
        seqs.place(second, 1);
        let (first_tx, first_rx) = oneshot::channel::<()>();
        let (second_tx, second_rx) = oneshot::channel::<()>();
        let mut deliveries = tokio::task::JoinSet::new();
        for (seq, ready) in [(0, first_rx), (1, second_rx)] {
            let ack = ack.clone();
            deliveries.spawn(async move {
                complete_after_delivery(
                    async move { ready.await.map_err(anyhow::Error::from) },
                    &ack,
                    vec![(seq, 1)],
                    vec![],
                )
                .await
            });
        }
        second_tx.send(()).unwrap();
        snowflake_delivery_result(deliveries.join_next().await).unwrap();
        assert_eq!(watermark.get(), 0, "later batch cannot cross the gap");
        first_tx.send(()).unwrap();
        snowflake_drain_deliveries(&mut deliveries).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), ack.wait_through(2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(watermark.get(), 200);
        drop((ack, seqs));
        collector.await.unwrap();
    }

    #[tokio::test]
    async fn capped_live_tail_admits_before_rendering_and_splits_multi_insert() {
        use crate::decode::datum::Datum;
        use crate::emit::route::RouteSnapshot;
        use crate::mapping::{ColumnMapping, TableMapping, TableTarget};
        use crate::xact::spill::{DescribedInput, HeapInput};
        use crate::xact::xact_buffer::raw_fixtures::{int4_descriptor, multi_insert_raw};
        use std::sync::atomic::Ordering;
        use tokio::time::timeout;

        let mut rel = int4_descriptor(16400);
        let desc = Arc::make_mut(&mut rel);
        desc.replident = crate::schema::ReplIdent::Default {
            pk_attnums: Some(vec![1]),
        };
        desc.attributes[0].not_null = true;
        let schema = TableSchema::from_descriptor(&rel, "PUBLIC", "T", &[]).unwrap();
        let route = RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("PUBLIC", "T"),
                columns: vec![ColumnMapping {
                    src_attnum: 1,
                    target_name: "id".into(),
                    target_type: "Int32".into(),
                    type_pinned: false,
                }],
                tees: vec![],
            }),
            Arc::default(),
            Default::default(),
        );
        let run = |values: &[i32], patches| {
            let raw = multi_insert_raw(9, 0x4242, 16400, values);
            let input = DescribedInput {
                input: HeapInput::from_parsed(&raw.to_xlog_record(), raw.source_lsn, 3),
                descriptor: rel.clone(),
                descriptor_valid_from: 0x100,
            };
            let heap = PendingHeap::of_input(route.clone(), Box::new(input), patches);
            vec![SnowflakeRouted {
                rel: rel.clone(),
                route: route.clone(),
                seq: 0,
                weight: heap.planned_rows().unwrap(),
                input: SnowflakeInput::Record {
                    heap,
                    commit_lsn: 0x4300,
                },
            }]
        };
        let wait = Duration::from_secs(3);
        for (capped, rows, expected_batches) in [(true, 1, 3), (true, 2, 2), (false, 1, 1)] {
            let dir = tempfile::tempdir().unwrap();
            let (runtime, _queued) =
                crate::snowflake::runtime::tests::test_outbox_runtime(dir.path(), &schema).await;
            let stats = Arc::new(EmitterStats::default());
            let cluster = MemoryBudget::cluster(4096);
            let limits = BatchLimits {
                rows,
                bytes: 1024,
                timeout: wait,
                output: capped.then(|| {
                    runtime.output_budget(
                        &crate::budget::TenantOutput::new(cluster.clone()),
                        stats.output_resident_bytes.clone(),
                    )
                }),
            };
            let watermark = Arc::new(Monotone::<EmitterAck>::new(crate::pos::Pos::ZERO));
            let (ack, collector) = ack::spawn(watermark.clone(), Fatal::new());
            let mut seqs = ack.seqs(0);
            let seq = seqs.open(0x4300, None, ack::Publish::Commit);
            let count = if rows == 2 { 4 } else { 3 };
            seqs.place(seq, count);
            let mut lookup = Some(SnowflakeLookup {
                rel: rel.clone(),
                route: route.clone(),
                schema: schema.clone(),
                lineage: (1, 0),
            });
            let mut output = TableOutput {
                runtime: &runtime,
                stats: &stats,
                ack: &ack,
                snapshot: None,
                limits: &limits,
                batch: None,
                deliveries: tokio::task::JoinSet::new(),
            };
            if capped {
                let full = cluster.try_admit(cluster.admission_max()).unwrap();
                let invalid = run(&[5, 6, 7], vec![[vec![(0, Datum::Null)], vec![]]]);
                let mut render = Box::pin(output.write_run(&mut lookup, None, invalid, None));
                assert!(futures::poll!(&mut render).is_pending());
                drop(full);
                let error = timeout(wait, render).await.unwrap().unwrap_err();
                assert!(error.contains("key column id is NULL"), "{error}");
                assert_eq!(cluster.resident_bytes(), 0);
                assert_eq!(watermark.get(), 0);
            }
            timeout(
                wait,
                output.write_run(&mut lookup, None, run(&[5, 6, 7], vec![]), None),
            )
            .await
            .unwrap()
            .unwrap();
            if rows == 2 {
                assert_eq!(output.batch.as_ref().unwrap().rows.len(), 1);
                timeout(
                    wait,
                    output.write_run(&mut lookup, None, run(&[8], vec![]), None),
                )
                .await
                .unwrap()
                .unwrap();
            }
            timeout(wait, output.flush()).await.unwrap().unwrap();
            timeout(wait, ack.wait_through(1)).await.unwrap().unwrap();
            assert_eq!(watermark.get(), 0x4300);
            assert_eq!(stats.rows_emitted.load(Ordering::Relaxed), count);
            assert_eq!(stats.blocks_sent.load(Ordering::Relaxed), expected_batches);
            assert_eq!(cluster.resident_bytes(), 0);
            assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
            drop(output);
            drop((ack, seqs));
            collector.await.unwrap();
        }
    }

    #[tokio::test]
    async fn snowflake_tail_sets_destination_and_records_snowflake_delivery_timer() {
        use crate::snowflake::config::DestinationKind;
        use crate::snowflake::slot::RuntimeSlot;
        use std::sync::atomic::Ordering;

        let watermark = Arc::new(Monotone::<EmitterAck>::new(crate::pos::Pos::ZERO));
        let fatal = Fatal::new();

        let ch_stats = Arc::new(EmitterStats::default());
        assert_eq!(ch_stats.destination(), None);
        let ch_dest = DestEmitter::new(Arc::new(EmitterConfig::default()), None);
        assert!(snowflake_tail(&ch_dest, &ch_stats, &watermark, &fatal, &None).is_none());
        assert_eq!(ch_stats.destination(), Some(DestinationKind::ClickHouse));

        let dir = tempfile::tempdir().unwrap();
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            columns: vec![],
            key_indexes: vec![],
            relation_oid: 1,
        };
        let (runtime, outbox_rx) =
            crate::snowflake::runtime::tests::test_outbox_runtime(dir.path(), &schema).await;
        let cluster = MemoryBudget::cluster(4096);
        let sf_cfg = EmitterConfig {
            snowflake: RuntimeSlot::of(runtime.clone()),
            tenant_output: Some(Arc::new(crate::budget::TenantOutput::new(cluster.clone()))),
            ..EmitterConfig::default()
        };
        let sf_dest = DestEmitter::new(Arc::new(sf_cfg), None);
        let sf_stats = Arc::new(EmitterStats::default());
        assert_eq!(sf_stats.destination(), None);
        let tail = snowflake_tail(&sf_dest, &sf_stats, &watermark, &fatal, &None);
        assert!(tail.is_some());
        assert_eq!(sf_stats.destination(), Some(DestinationKind::Snowflake));
        drop(tail);

        let (ack, collector) = ack::spawn(watermark.clone(), Fatal::new());
        let mut seqs = ack.seqs(0);
        let seq = seqs.open(100, None, ack::Publish::Commit);
        seqs.place(seq, 1);
        let make_batch = |seq_id, charge| {
            let mut per_seq = HashMap::new();
            per_seq.insert(seq_id, 1);
            Some(SnowflakeBatch {
                snapshot: None,
                schema: schema.clone(),
                rows: vec![SnowflakeRow {
                    values: vec![],
                    key: "k".into(),
                    source_identity: "s".into(),
                    relation_incarnation: 1,
                    load_generation: 0,
                    commit_lsn: 100,
                    record_lsn: 90,
                    row_ordinal: 0,
                    event_id: "e".into(),
                    deleted: false,
                }],
                per_seq,
                permits: vec![],
                charge,
                bytes: 16,
                deadline: Instant::now() + Duration::from_secs(1),
            })
        };
        let mut deliveries = tokio::task::JoinSet::new();
        let output = runtime.output_budget(
            &crate::budget::TenantOutput::new(cluster.clone()),
            sf_stats.output_resident_bytes.clone(),
        );
        let mut batch = make_batch(0, Some(output.admit(16).await));
        snowflake_start_delivery(&runtime, &sf_stats, &ack, &mut batch, &mut deliveries, 1)
            .await
            .unwrap();
        snowflake_drain_deliveries(&mut deliveries).await.unwrap();
        assert_eq!(cluster.peak_bytes(), 16);
        assert_eq!(cluster.resident_bytes(), 0);
        assert_eq!(sf_stats.output_resident_bytes.load(Ordering::Relaxed), 0);
        let after_ok_nanos = sf_stats.snowflake_delivery_nanos.load(Ordering::Relaxed);
        assert_eq!(sf_stats.rows_emitted.load(Ordering::Relaxed), 1);
        assert_eq!(sf_stats.blocks_sent.load(Ordering::Relaxed), 1);
        assert!(after_ok_nanos > 0);
        assert_eq!(sf_stats.inserter_ch_nanos.load(Ordering::Relaxed), 0);
        assert_eq!(sf_stats.inserter_busy_nanos(), after_ok_nanos);

        drop(outbox_rx);
        let seq2 = seqs.open(200, None, ack::Publish::Commit);
        seqs.place(seq2, 1);
        let input = MemoryBudget::new(256);
        for limit in [Some(&output), None] {
            let mut failed_batch = make_batch(1, limit.map(|pool| pool.try_admit(16).unwrap()));
            failed_batch
                .as_mut()
                .unwrap()
                .permits
                .push(Arc::new(input.admit(256).await));
            snowflake_start_delivery(
                &runtime,
                &sf_stats,
                &ack,
                &mut failed_batch,
                &mut deliveries,
                1,
            )
            .await
            .unwrap();
            assert_eq!(input.resident_bytes(), 256);
            assert!(snowflake_drain_deliveries(&mut deliveries).await.is_err());
            assert_eq!(input.resident_bytes(), 0);
        }
        assert_eq!(cluster.resident_bytes(), 0);
        assert!(sf_stats.snowflake_delivery_nanos.load(Ordering::Relaxed) > after_ok_nanos);
        assert_eq!(sf_stats.rows_emitted.load(Ordering::Relaxed), 1);
        assert_eq!(sf_stats.blocks_sent.load(Ordering::Relaxed), 1);
        drop((ack, seqs));
        collector.await.unwrap();
    }

    #[tokio::test]
    async fn offline_batches_release_output_before_retry_and_leave_healthy_tenants_running() {
        use crate::snowflake::runtime::tests::{SETUP, test_outbox_runtime};
        use crate::snowflake::stage::tests::{row, schema};
        use std::sync::atomic::Ordering;
        use tokio::time::timeout;
        use tokio_util::sync::CancellationToken;

        let pool = MemoryBudget::cluster(4096).with_batch_max(1024);
        let payload = MemoryBudget::cluster(4096);
        let shutdown = CancellationToken::new();
        let start = async |runtime: &Arc<SnowflakeRuntime>, stats: &Arc<EmitterStats>| {
            let decoded = payload.try_admit(payload.admission_max()).unwrap();
            let output = runtime.output_budget(
                &crate::budget::TenantOutput::new(pool.clone()),
                stats.output_resident_bytes.clone(),
            );
            let watermark = Arc::new(Monotone::default());
            let (ack, collector) = ack::spawn(watermark.clone(), Fatal::new());
            let mut seqs = ack.seqs(0);
            let seq = seqs.open(100, None, ack::Publish::Commit);
            seqs.place(seq, 1);
            let mut batch = None;
            snowflake_append(
                &mut batch,
                None,
                &schema(),
                SnowflakeInputRows {
                    seq: 0,
                    weight: 1,
                    rows: vec![row()],
                },
                Some(&Arc::new(decoded)),
                Duration::from_secs(1),
                Some(output.admit(output.batch_max()).await),
            )
            .unwrap();
            assert_eq!(payload.resident_bytes(), 0);
            let mut deliveries = tokio::task::JoinSet::new();
            snowflake_start_delivery(runtime, stats, &ack, &mut batch, &mut deliveries, 1)
                .await
                .unwrap();
            (deliveries, collector, watermark)
        };

        let dir = tempfile::tempdir().unwrap();
        let mut responses = vec![(200, SETUP); 8];
        let count = pool.admission_max() / row().staged_bytes().next_multiple_of(256);
        assert!(count >= 2);
        responses.extend(vec![(503, "offline"); count]);
        let (offline, requests) =
            SnowflakeRuntime::for_test(&dir.path().join("offline"), responses).await;
        let offline = Arc::new(offline);
        offline.stop_retries_on_shutdown(shutdown.clone());
        let mut status = offline.retry_status();
        let stats = Arc::new(EmitterStats::default());
        let wait = Duration::from_secs(5);
        let mut retrying = Vec::new();
        for n in 1..=count {
            retrying.push(timeout(wait, start(&offline, &stats)).await.unwrap());
            timeout(wait, status.wait_for(|s| s.transient == n as u64))
                .await
                .unwrap()
                .unwrap();
        }
        requests.await.unwrap();
        assert_eq!(payload.resident_bytes(), 0);
        let pending = offline.state.pending().unwrap();
        assert_eq!(pending.len(), count);

        let (healthy, queued) = test_outbox_runtime(&dir.path().join("healthy"), &schema()).await;
        let other = Arc::new(EmitterStats::default());
        let (mut deliveries, done, advanced) = timeout(wait, start(&healthy, &other))
            .await
            .expect("offline tenant blocked healthy output");
        snowflake_drain_deliveries(&mut deliveries).await.unwrap();
        done.await.unwrap();
        assert!(queued.try_recv().unwrap().1);
        assert_eq!(advanced.get(), 100);
        assert_eq!(other.output_resident_bytes.load(Ordering::Relaxed), 0);
        let admission = timeout(wait, pool.admit(pool.admission_max()))
            .await
            .unwrap();
        let reserve = timeout(wait, pool.acquire(pool.leaf_max())).await.unwrap();
        assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
        shutdown.cancel();
        for (mut deliveries, collector, watermark) in retrying {
            let err = timeout(wait, snowflake_drain_deliveries(&mut deliveries))
                .await
                .unwrap()
                .unwrap_err();
            assert!(err.contains("shutdown"), "{err}");
            collector.await.unwrap();
            assert_eq!(watermark.get(), 0);
        }
        assert_eq!(offline.state.pending().unwrap(), pending);
        assert_eq!(status.borrow().transient, 0);
        assert_eq!(status.borrow().backoff_ms(), 0);
        drop(reserve);
        drop(admission);
        assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(pool.resident_bytes(), 0);
        assert_eq!(pool.overshoots_total(), 0);
    }

    #[tokio::test]
    async fn snowflake_tail_observes_commit_ts_and_replication_latency() {
        let dir = tempfile::tempdir().unwrap();
        let (runtime, _requests) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let stats = Arc::new(EmitterStats::default());
        let watermark = Arc::new(Monotone::<EmitterAck>::new(crate::pos::Pos::ZERO));
        let (msg_tx, ack, parts) = spawn_snowflake_tail(
            &EmitterConfig::default(),
            Arc::new(runtime),
            stats.clone(),
            watermark.clone(),
            Fatal::new(),
            None,
        );
        let probe = ack.probe();
        assert_eq!(probe.borrow().ack_commit_ts, None);

        let now_pg_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
            - walrus::pg::replication::PG_EPOCH_USEC;
        let commit_ts = now_pg_us - 2_000_000;

        let mut seqs = ack.seqs(0);
        let first = seqs.open(100, Some(commit_ts), ack::Publish::Commit);
        seqs.place(first, 1);
        complete_after_delivery(async { Ok(()) }, &ack, vec![(0, 1)], vec![])
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), ack.wait_through(1))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(watermark.get(), 100);
        assert_eq!(probe.borrow().ack_commit_ts, Some(commit_ts));
        let latency = stats.replication_latency.snapshot(1e6);
        assert_eq!(latency.count, 1);
        assert!(latency.sum >= 2.0);

        ack.trailing(500);
        tokio::time::timeout(Duration::from_secs(1), async {
            let rx = watermark.watch();
            rx.wait(crate::pos::Pos::new(500)).await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(probe.borrow().ack_commit_ts, Some(commit_ts));
        assert_eq!(stats.replication_latency.snapshot(1e6).count, 1);

        drop((seqs, probe));
        parts.close(msg_tx, ack).await;
    }
}
