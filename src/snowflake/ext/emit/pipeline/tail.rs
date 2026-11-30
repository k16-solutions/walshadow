//! k16 fork: Snowflake delivery tail, attached to `emit::pipeline::tail` as
//! its `snowflake` child module so the upstream file carries only the hook. See
//! FORK.md before moving code back into upstream-owned files.
//!
//! Upstream's tail merges ClickHouse column chunks. Snowflake instead takes
//! source bytes: live and replayed WAL records as pending segments
//! ([`BatcherMsg::Pending`]) and bootstrap, backup and COPY rows as load
//! slabs, and reads them through [`crate::snowflake::types`].

use super::*;

use crate::backfill::tuple::approx_bytes;
use crate::emit::pipeline::batcher::LoadRow;
use crate::emit::pipeline::encode::PendingSegment;
use crate::emit::pipeline::plan_spool::PendingHeap;
use crate::emitter_config::EmitterConfig;
use crate::ops::oracle::Oracle;
use crate::schema::{RelDescriptor, RelName};
use crate::snowflake::changes::{backfill_change, record_changes, record_images};
use crate::snowflake::runtime::SnowflakeRuntime;
use crate::snowflake::types::{Change, Lineage, SnowflakeRow, TableSchema, change_rows};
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
    let runtime = emitter.snowflake.clone()?;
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
    permits: Vec<Arc<crate::budget::MemoryPermit>>,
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

impl SnowflakeRouted {
    fn bytes(&self) -> usize {
        match &self.input {
            SnowflakeInput::Record { heap, .. } => heap.input().approx_bytes(),
            SnowflakeInput::Load(row) => approx_bytes(row.snowflake_parts().0),
        }
    }
}

enum SnowflakeTableMsg {
    /// One relation's inputs of one message, in placement order, sharing
    /// that message's memory permit
    Rows(
        Vec<SnowflakeRouted>,
        Option<Arc<crate::budget::MemoryPermit>>,
    ),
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
    budgets: (usize, usize, Duration),
}

fn spawn_snowflake_tail(
    emitter: &EmitterConfig,
    runtime: Arc<SnowflakeRuntime>,
    stats: Arc<EmitterStats>,
    emitter_ack: Arc<Monotone<EmitterAck>>,
    fatal: Fatal,
    oracle: Option<Arc<Oracle>>,
) -> (mpsc::Sender<BatcherMsg>, AckHandle, TailParts) {
    let (ack, collector) = ack::spawn(emitter_ack, fatal.clone());
    let (msg_tx, mut rx) = mpsc::channel::<BatcherMsg>(256);
    let worker_ack = ack.clone();
    let snapshot_operations = emitter.snowflake_snapshots.clone();
    let budgets = (
        runtime.config.batch_rows,
        runtime.config.batch_bytes,
        Duration::from_millis(runtime.config.flush_interval_ms),
    );
    let worker = tokio::spawn(async move {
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
            collector: AbortOnDropHandle::new(collector),
            batcher: AbortOnDropHandle::new(worker),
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
        permit: Option<crate::budget::MemoryPermit>,
    ) -> Result<(), String> {
        let permit = permit.map(Arc::new);
        let mut routed = Vec::new();
        for PendingSegment { seq, rows, records } in segments {
            let commit_lsn = records.commit_lsn();
            let mut counted = 0;
            for heap in records.into_heaps() {
                let weight = heap.planned_rows().map_err(|e| e.to_string())?;
                counted += weight;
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
        permit: Option<Arc<crate::budget::MemoryPermit>>,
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
            self.budgets,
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
    (row_budget, byte_budget, timeout): (usize, usize, Duration),
) {
    let mut batch: Option<SnowflakeBatch> = None;
    let mut lookup: Option<SnowflakeLookup> = None;
    let mut deliveries = tokio::task::JoinSet::new();
    let max_parallel = runtime.config.channels_per_table;
    loop {
        let next = batch.as_ref().map(|b| b.deadline);
        tokio::select! {
            msg=rx.recv()=>match msg {
                Some(SnowflakeTableMsg::Rows(rows,permit))=>{
                    let mut failed=false;
                    for run in runs(rows) {
                        if let Err(e)=snowflake_add(&runtime,snapshot.as_deref(),oracle.as_deref(),&mut batch,&mut lookup,run,permit.as_ref(),timeout).await {
                            fatal.set(format!("snowflake table: {e}"));failed=true;break;
                        }
                        if batch.as_ref().is_some_and(|b| b.rows.len() >= row_budget || b.bytes >= byte_budget)
                            && let Err(e)=snowflake_start_delivery(&runtime,&stats,&ack,&mut batch,&mut deliveries,max_parallel).await {
                                fatal.set(format!("snowflake table delivery: {e}"));failed=true;break;
                            }
                    }
                    if failed {break;}
                }
                Some(SnowflakeTableMsg::Flush(reply))=>{
                    let result=async {
                        snowflake_start_delivery(&runtime,&stats,&ack,&mut batch,&mut deliveries,max_parallel).await?;
                        snowflake_drain_deliveries(&mut deliveries).await
                    }.await;
                    if let Err(e)=result {fatal.set(format!("snowflake table flush: {e}"));break;}
                    let _=reply.send(());
                }
                None=>{
                    let result=async {
                        snowflake_start_delivery(&runtime,&stats,&ack,&mut batch,&mut deliveries,max_parallel).await?;
                        snowflake_drain_deliveries(&mut deliveries).await
                    }.await;
                    if let Err(e)=result {fatal.set(format!("snowflake table final flush: {e}"));}
                    break;
                }
            },
            _=async {if let Some(at)=next {tokio::time::sleep_until(at).await}},if next.is_some()=>{
                if let Err(e)=snowflake_start_delivery(&runtime,&stats,&ack,&mut batch,&mut deliveries,max_parallel).await {fatal.set(format!("snowflake table deadline: {e}"));break;}
            },
            result=deliveries.join_next(),if !deliveries.is_empty()=>{
                if let Err(e)=snowflake_delivery_result(result) {fatal.set(format!("snowflake table delivery: {e}"));break;}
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

/// Encode one run of a relation's inputs into the open batch
#[allow(clippy::too_many_arguments)]
async fn snowflake_add(
    runtime: &SnowflakeRuntime,
    snapshot: Option<&str>,
    oracle: Option<&Oracle>,
    batch: &mut Option<SnowflakeBatch>,
    lookup: &mut Option<SnowflakeLookup>,
    run: Vec<SnowflakeRouted>,
    chunk_permit: Option<&Arc<crate::budget::MemoryPermit>>,
    timeout: Duration,
) -> Result<(), String> {
    let (rel, route) = (run[0].rel.clone(), run[0].route.clone());
    if !lookup
        .as_ref()
        .is_some_and(|cached| Arc::ptr_eq(&cached.rel, &rel) && Arc::ptr_eq(&cached.route, &route))
    {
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
        *lookup = Some(SnowflakeLookup {
            rel: rel.clone(),
            route: route.clone(),
            schema,
            lineage,
        });
    }
    let cached = lookup.as_ref().expect("lookup populated");
    let schema = cached.schema.clone();
    let (incarnation, generation) = cached.lineage;
    // Record images borrow their record; build every view before the changes
    let images = run
        .iter()
        .map(|r| match &r.input {
            SnowflakeInput::Record { heap, .. } => record_images(heap.input()).map(Some),
            SnowflakeInput::Load(_) => Ok(None),
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut changes: Vec<Change<'_>> = Vec::with_capacity(run.len());
    for (r, images) in run.iter().zip(&images) {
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
    }
    let lineage = Lineage {
        source_identity: &runtime.source_identity,
        relation_incarnation: incarnation,
        load_generation: generation,
    };
    let encoded = change_rows(&schema, &rel, &changes, lineage, oracle).await?;
    drop(changes);
    let held = batch.get_or_insert_with(|| SnowflakeBatch {
        snapshot: snapshot.map(str::to_owned),
        schema: schema.clone(),
        rows: Vec::new(),
        per_seq: HashMap::new(),
        permits: Vec::new(),
        bytes: 0,
        deadline: Instant::now() + timeout,
    });
    if held.schema != schema {
        return Err("Snowflake schema changed inside open batch".into());
    }
    held.rows.extend(encoded);
    for r in &run {
        if r.weight > 0 {
            *held.per_seq.entry(r.seq).or_insert(0) += r.weight;
        }
        held.bytes = held.bytes.saturating_add(r.bytes());
    }
    // A message's rows arrive together: hold its permit once per batch
    if let Some(p) = chunk_permit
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
    if batch.is_none() {
        return Ok(());
    }
    while deliveries.len() >= max_parallel {
        snowflake_delivery_result(deliveries.join_next().await)?;
    }
    let Some(held) = batch.take() else {
        return Ok(());
    };
    let runtime = runtime.clone();
    let ack = ack.clone();
    let stats = stats.clone();
    deliveries.spawn(async move {
        complete_after_delivery(
            async {
                let n_rows = held.rows.len() as u64;
                let started = std::time::Instant::now();
                match &held.snapshot {
                    Some(operation) => runtime
                        .deliver_snapshot(held.schema, held.rows, operation)
                        .await
                        .map(|_| ()),
                    None => runtime.deliver(held.schema, held.rows).await,
                }?;
                stats
                    .rows_emitted
                    .fetch_add(n_rows, std::sync::atomic::Ordering::Relaxed);
                stats
                    .blocks_sent
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                stats.inserter_ch_nanos.fetch_add(
                    started.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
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
    permits: Vec<Arc<crate::budget::MemoryPermit>>,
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
}
