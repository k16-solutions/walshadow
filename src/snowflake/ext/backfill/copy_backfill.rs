//! k16 fork: Snowflake COPY loads and greenfield ledger seeding, attached to
//! `backfill::copy_backfill` as its `snowflake` child module so the upstream
//! file carries only hooks. See FORK.md before moving code back.

use super::*;

use crate::budget::{MemoryBudget, MemoryPermit};
use crate::emit::route::RouteSnapshot;
use crate::emitter_config::EmitterConfig;
use crate::snowflake::changes::backfill_change;
use crate::snowflake::runtime::SnowflakeRuntime;
use crate::snowflake::state::{GenerationPhase, GenerationRecord};
use crate::snowflake::types::{Lineage, SnowflakeRow, TableSchema, render_chunk};
use sha2::{Digest, Sha256};

/// Record relations a completed greenfield bootstrap loaded at `s_lsn` as
/// finished initial loads. Returns how many new ledger entries were written.
pub async fn record_bootstrap_loaded(
    spill_dir: &Path,
    system_id: u64,
    rels: impl IntoIterator<Item = RelName>,
    s_lsn: u64,
) -> std::io::Result<usize> {
    Ledger::record_bootstrap_loaded(spill_dir, system_id, rels, s_lsn).await
}

impl Ledger {
    /// Mark relations a greenfield bootstrap already loaded at `s_lsn` as
    /// done, so boot's opt-in seed does not load them a second time. An
    /// existing entry is newer intent and stays untouched.
    pub(crate) async fn record_bootstrap_loaded(
        spill_dir: &Path,
        system_id: u64,
        rels: impl IntoIterator<Item = RelName>,
        s_lsn: u64,
    ) -> std::io::Result<usize> {
        let mut ledger = Self::load(spill_dir, system_id).await?;
        let mut added = 0;
        for rel in rels {
            ledger.entries.entry(rel).or_insert_with(|| {
                added += 1;
                LedgerRec {
                    s_lsn: Pos::new(s_lsn),
                    mode: InitialLoadMode::BaseBackup,
                    phase: Phase::Done,
                    toast_seeded: false,
                }
            });
        }
        if added > 0 {
            ledger.persist().await?;
        }
        Ok(added)
    }
}

impl CopyBackfiller {
    pub(super) async fn staged_pass_snowflake(
        &self,
        mode: InitialLoadMode,
        reqs: &[BackupRequest],
        dest: Arc<EmitterConfig>,
        runtime: Arc<SnowflakeRuntime>,
    ) -> anyhow::Result<PassOutcome> {
        let config = self.config_rx.as_ref().map(|rx| rx.borrow().clone());
        let plan = backfill_staging::prepare_snowflake(
            &runtime,
            &dest,
            &self.mapping,
            reqs,
            mode,
            config.as_ref(),
            self.config_rx.as_ref(),
        )
        .await?;
        let mut outcome = PassOutcome::default();
        if !plan.operations.is_empty() {
            let active_reqs: Vec<BackupRequest> = reqs
                .iter()
                .filter(|r| plan.operations.contains_key(&r.desc.rel_name))
                .cloned()
                .collect();
            let mut pass_emitter = (*dest).clone();
            pass_emitter.snowflake_snapshots = Arc::new(plan.operations.clone());
            // Snowflake generations make a rerun idempotent, so the pass
            // never resumes from a backup checkpoint
            let scratch_dir = self.spill_dir.join("backup_backfill");
            BackupCheckpoint::discard(&scratch_dir).await?;
            let checkpoint = BackupCheckpoint::new(
                mode,
                &active_reqs,
                &plan.mapping.snapshot(),
                &pass_emitter,
                config.as_deref(),
            );
            let ctx = PassContext {
                pg: self.source_pg(),
                dest: DestEmitter::new(Arc::new(pass_emitter), None),
                mapping: plan.mapping,
                published: self.mapping.clone(),
                stats: self.stats.clone(),
                catalog: self.catalog.clone(),
                log: self.log.clone(),
                scratch_dir,
                config_rx: self.config_rx.clone(),
                history_rx: self.history_rx.clone(),
                budget: self.budget.clone(),
                oracle: self.oracle.clone(),
                source_major: self.source_major,
                checkpoint,
                checkpoint_period: crate::backfill::walk_barrier::WALK_CHECKPOINT_PERIOD,
            };
            outcome = crate::backfill::backup_backfill::run_pass(&ctx, mode, &active_reqs).await?;
            BackupCheckpoint::discard(&ctx.scratch_dir).await?;
        }
        // Pending visibility rows are durable before publication. Their xid
        // manifest must be durable too, so a crash after a view swap cannot
        // leave undecided rows with no settlement path.
        self.pending_rows
            .lock()
            .await
            .reconcile_snowflake(&runtime)
            .await
            .map_err(anyhow::Error::msg)
            .context("Snowflake pending visibility reconciliation")?;
        let selected = plan
            .rels
            .iter()
            .map(|r| r.desc.rel_name.clone())
            .collect::<Vec<_>>();
        let _mapping_guard = self
            .mapping
            .guard_matches(&plan.source_mapping, &selected)
            .await
            .context("Snowflake snapshot mapping changed before publication")?;
        if let (Some(expected), Some(rx)) = (&config, &self.config_rx) {
            let current = rx.borrow();
            anyhow::ensure!(
                plan.rels
                    .iter()
                    .all(|r| backfill_staging::route_config_matches(expected, &current, &r.desc)),
                "Snowflake snapshot routing config changed before publication"
            );
        }
        crate::backfill::backfill_bootstrap::publish_snapshot_rels(&runtime, &plan.rels).await?;
        let mut ledger = self.pending_rows.lock().await;
        if !ledger.is_empty() {
            let mut session = StagingSession::connect(self.dest.clone()).await?;
            crate::backfill::visibility_pending::settle(&mut ledger, &mut session, &self.stats)
                .await
                .map_err(anyhow::Error::msg)?;
        }
        drop(ledger);
        for rel in &plan.rels {
            self.mark_done_entry(&rel.desc.rel_name).await;
        }
        Ok(outcome)
    }

    pub(super) async fn copy_once_snowflake(
        &self,
        desc: &Arc<RelDescriptor>,
        s_lsn: Pos<Snapshot>,
        runtime: &Arc<SnowflakeRuntime>,
    ) -> anyhow::Result<Option<CopyOutcome>> {
        let redact = |e| redact_pg_copy_error(e, &desc.rel_name, s_lsn.get());
        let mapping = self.mapping.snapshot();
        let table = mapping.get(&desc.rel_name).with_context(|| {
            format!(
                "Snowflake COPY relation {} is no longer mapped",
                desc.rel_name
            )
        })?;
        let config = self.config_rx.as_ref().map(|rx| rx.borrow().clone());
        let route = RouteSnapshot::freeze(
            table.clone(),
            config
                .as_ref()
                .map_or_else(Arc::default, |rc| rc.column_rules.clone()),
            self.dest
                .current()
                .row_policy()
                .for_rel(config.as_deref(), &desc.rel_name),
        );
        let preparation_guard = self
            .mapping
            .guard_matches(&mapping, std::slice::from_ref(&desc.rel_name))
            .await
            .context("Snowflake COPY mapping changed before preparation")?;
        if let (Some(expected), Some(rx)) = (&config, &self.config_rx) {
            let current = rx.borrow();
            anyhow::ensure!(
                backfill_staging::route_config_matches(expected, &current, desc),
                "Snowflake COPY routing config changed before preparation"
            );
        }
        runtime.defer_publication(desc)?;
        let schema = runtime.schema_for(desc, &route).await?;
        let logical_id = snowflake_copy_operation_id(&runtime.source_identity, desc, s_lsn.get());
        let generation = runtime
            .begin_snapshot_attempt(desc, s_lsn.get(), &logical_id)
            .await?;
        drop(preparation_guard);
        if generation.phase == GenerationPhase::Replayed {
            let _slot = self.copy_slots.acquire().await;
            let session = self.open_copy_client(s_lsn).await?;
            return Ok(Some(CopyOutcome {
                rows: 0,
                skipped_empty: false,
                p_hi: snapshot_wal_lsn(&session.client).await.map_err(redact)?,
            }));
        }
        anyhow::ensure!(
            generation.phase == GenerationPhase::Prepared,
            "Snowflake snapshot attempt is not prepared"
        );
        let (incarnation, _) = runtime.lineage(desc)?;

        let (tx, rx) = mpsc::channel(self.copy_queue_depth());
        let read = read_until_outage(runtime.retry_status(), async move {
            let _slot = self.copy_slots.acquire().await;
            let session = self.open_copy_client(s_lsn).await?;
            let client = session.checked().await.map_err(redact)?;
            let nonempty: bool = client
                .query_one(&copy_probe_sql(&desc.rel_name), &[])
                .await
                .context("Snowflake COPY emptiness probe")
                .map_err(redact)?
                .get(0);
            let rows = if nonempty {
                let client = session.checked().await.map_err(redact)?;
                crate::ops::stages::COPY
                    .measure(copy_rows_into(
                        client,
                        desc,
                        s_lsn.get(),
                        &tx,
                        &self.stats,
                        BlockRange {
                            start: 0,
                            end: None,
                        },
                    ))
                    .await
                    .map_err(redact)?
            } else {
                0
            };
            drop(tx);
            let p_hi = snapshot_wal_lsn(&session.client).await.map_err(redact)?;
            Ok((rows, p_hi))
        });
        let drain =
            drain_snowflake_copy(
                rx,
                runtime.clone(),
                schema,
                desc.clone(),
                self.oracle.clone(),
                &generation,
                incarnation,
                self.dest.base().tenant_output.as_ref().map(|pool| {
                    runtime.output_budget(pool, self.stats.output_resident_bytes.clone())
                }),
            );
        let (read, batch_ids) = tokio::try_join!(read, drain)?;
        let Some((rows, p_hi)) = read else {
            return Ok(None);
        };
        let _mapping_guard = self
            .mapping
            .guard_matches(&mapping, std::slice::from_ref(&desc.rel_name))
            .await
            .context("Snowflake COPY mapping changed before publication")?;
        if let (Some(expected), Some(rx)) = (&config, &self.config_rx) {
            let current = rx.borrow();
            anyhow::ensure!(
                backfill_staging::route_config_matches(expected, &current, desc),
                "Snowflake COPY routing config changed before publication"
            );
        }
        let operation_id = generation.operation_id;
        runtime
            .mark_snapshot_loaded(desc, &operation_id, &batch_ids, rows == 0)
            .await?;
        runtime.publish_snapshot(desc, &operation_id).await?;
        Ok(Some(CopyOutcome {
            rows,
            skipped_empty: rows == 0,
            p_hi,
        }))
    }
}

async fn read_until_outage<T>(
    mut status: tokio::sync::watch::Receiver<crate::snowflake::retry::RetryStats>,
    read: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<Option<T>> {
    status
        .wait_for(|s| s.transient == 0 && s.failed == 0)
        .await?;
    tokio::select! {
        biased;
        result = read => result.map(Some),
        interrupted = status.wait_for(crate::snowflake::retry::RetryStats::sustained) => {
            interrupted?;
            Ok(None)
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Snowflake COPY of {rel_name} at {s_lsn:#X} failed with PostgreSQL SQLSTATE {sqlstate}")]
struct RedactedPgCopyError {
    rel_name: RelName,
    s_lsn: u64,
    sqlstate: String,
    recovery_conflict: bool,
}

fn redact_pg_copy_error(err: anyhow::Error, rel_name: &RelName, s_lsn: u64) -> anyhow::Error {
    let Some(sqlstate) = err
        .chain()
        .filter_map(|e| e.downcast_ref::<tokio_postgres::Error>())
        .find_map(tokio_postgres::Error::code)
    else {
        return err;
    };
    let recovery_conflict = crate::pg::is_recovery_conflict(&err);
    anyhow::Error::new(RedactedPgCopyError {
        rel_name: rel_name.clone(),
        s_lsn,
        sqlstate: sqlstate.code().to_owned(),
        recovery_conflict,
    })
}

pub(super) fn is_redacted_recovery_conflict(err: &anyhow::Error) -> bool {
    err.chain()
        .filter_map(|e| e.downcast_ref::<RedactedPgCopyError>())
        .any(|e| e.recovery_conflict)
}

fn snowflake_copy_operation_id(source_identity: &str, desc: &RelDescriptor, s_lsn: u64) -> String {
    snowflake_snapshot_logical_id("copy", source_identity, desc, s_lsn)
}

pub(crate) fn snowflake_snapshot_logical_id(
    kind: &str,
    source_identity: &str,
    desc: &RelDescriptor,
    s_lsn: u64,
) -> String {
    let mut digest = Sha256::new();
    for part in [
        b"snowflake-snapshot-v1".as_slice(),
        kind.as_bytes(),
        source_identity.as_bytes(),
        &desc.oid.to_be_bytes(),
        &desc.rfn.spc_node.to_be_bytes(),
        &desc.rfn.db_node.to_be_bytes(),
        &desc.rfn.rel_node.to_be_bytes(),
        &s_lsn.to_be_bytes(),
    ] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    format!("{kind}-{}", hex::encode(digest.finalize()))
}

fn snapshot_in_flight(cfg: &crate::snowflake::config::SnowflakeConfig) -> usize {
    cfg.channels_per_table.clamp(1, 4)
}

#[allow(clippy::too_many_arguments)]
async fn drain_snowflake_copy(
    mut rx: mpsc::Receiver<Vec<BackfillTuple>>,
    runtime: Arc<SnowflakeRuntime>,
    schema: TableSchema,
    desc: Arc<RelDescriptor>,
    oracle: Option<Arc<Oracle>>,
    generation: &GenerationRecord,
    incarnation: u64,
    output: Option<MemoryBudget>,
) -> anyhow::Result<Vec<String>> {
    // Snapshot batches land as Parquet through COPY INTO, which favors larger
    // files than live streaming, and several stay in flight so verified
    // batches of the generation share one grouped MERGE instead of each
    // paying a full round trip before the next seals
    let mut batch = SnapshotBatch::new(
        runtime.config.batch_rows.max(SNAPSHOT_BATCH_ROWS),
        runtime.config.batch_bytes.max(SNAPSHOT_BATCH_BYTES),
        output,
    );
    let mut deliveries = SnapshotDeliveries {
        tasks: tokio::task::JoinSet::new(),
        ids: Vec::new(),
        limit: snapshot_in_flight(&runtime.config),
    };
    let send = |deliveries: &mut SnapshotDeliveries, (rows, permit)| {
        let runtime = runtime.clone();
        let schema = schema.clone();
        let operation_id = generation.operation_id.clone();
        deliveries.tasks.spawn(async move {
            runtime
                .deliver_batch(schema, rows, Some(&operation_id), permit)
                .await
        });
    };
    let lineage = Lineage {
        source_identity: &runtime.source_identity,
        relation_incarnation: incarnation,
        load_generation: generation.generation_id,
    };
    while let Some(slab) = deliveries.wait(rx.recv()).await? {
        let changes = slab
            .iter()
            .map(|tuple| backfill_change(tuple, &[], &desc, 0))
            .collect::<Result<Vec<_>, String>>()
            .map_err(anyhow::Error::msg)?;
        let mut pending = changes.as_slice();
        while !pending.is_empty() {
            if let Some(full) = deliveries.wait(batch.reserve()).await? {
                send(&mut deliveries, full);
                continue;
            }
            let remaining = batch.output.as_ref().map(|_| {
                (
                    batch.row_limit - batch.rows.len(),
                    batch.byte_limit - batch.bytes,
                )
            });
            let (rows, ends) = deliveries
                .wait(render_chunk(
                    &schema,
                    &desc,
                    pending,
                    lineage,
                    oracle.as_deref(),
                    remaining,
                ))
                .await?
                .map_err(anyhow::Error::msg)?;
            let mut rows = rows.into_iter().peekable();
            let mut taken = 0;
            while let Some(full) = batch.fill(&mut rows, &mut taken) {
                send(&mut deliveries, full);
                if rows.peek().is_some() {
                    if batch.output.is_some() {
                        break;
                    }
                    deliveries.wait(std::future::ready(())).await?;
                }
            }
            pending = &pending[taken.min(ends.len())..];
        }
        batch.shrink_to_resident();
    }
    if !batch.rows.is_empty() {
        send(&mut deliveries, batch.take());
    }
    while let Some(done) = deliveries.tasks.join_next().await {
        deliveries
            .ids
            .push(done.context("snapshot delivery task failed")??);
    }
    Ok(deliveries.ids)
}

struct SnapshotDeliveries {
    tasks: tokio::task::JoinSet<anyhow::Result<String>>,
    ids: Vec<String>,
    limit: usize,
}

impl SnapshotDeliveries {
    async fn wait<T>(&mut self, input: impl Future<Output = T>) -> anyhow::Result<T> {
        tokio::pin!(input);
        loop {
            tokio::select! {
                biased;
                Some(done) = self.tasks.join_next() => self.ids.push(done.context("snapshot delivery task failed")??),
                value = &mut input, if self.tasks.len() < self.limit => return Ok(value),
            }
        }
    }
}

/// Snapshot batch floors; live batches keep `[snowflake] batch_rows/bytes`
const SNAPSHOT_BATCH_ROWS: usize = 200_000;
const SNAPSHOT_BATCH_BYTES: usize = 32 << 20;

/// Rows of one snapshot batch. Bytes count what the rows stage as, since a
/// value can render far larger than PostgreSQL stores it (a `numeric` of
/// `1e100000` is 100,001 digits) and delivery never splits a batch
struct SnapshotBatch {
    rows: Vec<SnowflakeRow>,
    bytes: usize,
    permit: Option<MemoryPermit>,
    row_limit: usize,
    byte_limit: usize,
    output: Option<MemoryBudget>,
}

impl SnapshotBatch {
    fn new(row_limit: usize, byte_limit: usize, output: Option<MemoryBudget>) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            permit: None,
            row_limit,
            byte_limit: output
                .as_ref()
                .map_or(byte_limit, |pool| byte_limit.min(pool.batch_max())),
            output,
        }
    }

    async fn reserve(&mut self) -> Option<(Vec<SnowflakeRow>, Option<MemoryPermit>)> {
        let pool = self.output.as_ref()?;
        if let Some(permit) = &mut self.permit {
            let need = (self.byte_limit as u64).saturating_sub(permit.bytes());
            if need > 0 && !permit.try_grow(need) {
                return Some(self.take());
            }
        } else {
            self.permit = Some(pool.admit(self.byte_limit).await);
        }
        None
    }

    fn fill(
        &mut self,
        rows: &mut std::iter::Peekable<impl Iterator<Item = SnowflakeRow>>,
        taken: &mut usize,
    ) -> Option<(Vec<SnowflakeRow>, Option<MemoryPermit>)> {
        while let Some(row) = rows.peek() {
            let bytes = self.bytes.saturating_add(row.staged_bytes());
            if !self.rows.is_empty() && bytes > self.byte_limit {
                return Some(self.take());
            }
            self.bytes = bytes;
            self.rows.push(rows.next()?);
            *taken += 1;
            if self.rows.len() >= self.row_limit || self.bytes >= self.byte_limit {
                return Some(self.take());
            }
        }
        None
    }

    fn shrink_to_resident(&mut self) {
        if let Some(permit) = &mut self.permit {
            permit.shrink(self.bytes as u64);
        }
    }

    fn take(&mut self) -> (Vec<SnowflakeRow>, Option<MemoryPermit>) {
        if let (Some(permit), Some(pool)) = (&mut self.permit, &self.output) {
            if self.bytes > pool.admission_max() {
                permit.try_grow((pool.admission_max() as u64).saturating_sub(permit.bytes()));
            }
            permit.settle(self.bytes as u64);
        }
        self.bytes = 0;
        (std::mem::take(&mut self.rows), self.permit.take())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::TenantOutput;
    use crate::schema::{INT8OID, TEXTOID};
    use crate::snowflake::runtime::tests::{
        retrying_snapshot, test_outbox_runtime, test_outbox_runtime_with_limit,
    };
    use crate::snowflake::test_support::{attr, desc};
    use crate::snowflake::types::change_rows;

    fn copy_input() -> (Arc<RelDescriptor>, TableSchema, BackfillTuple) {
        let mut id = attr(1, "id", INT8OID);
        id.not_null = true;
        let desc = Arc::new(desc(
            "orders",
            vec![id, attr(2, "body", TEXTOID)],
            Some(vec![1]),
        ));
        let schema = TableSchema::from_descriptor(&desc, "PUBLIC", "T", &[]).unwrap();
        let tuple = BackfillTuple {
            rfn: desc.rfn,
            xid: 0,
            xmax: 0,
            infomask: 0,
            source_lsn: 42,
            page_lsn: 0,
            blkno: 0,
            offnum: 0,
            data: TupleData::Copy(CopyRow::new(&[Some(&1i64.to_le_bytes()), None])),
            pending: None,
        };
        (desc, schema, tuple)
    }

    fn with_body(tuple: &BackfillTuple, bytes: usize) -> BackfillTuple {
        BackfillTuple {
            data: TupleData::Copy(CopyRow::new(&[
                Some(&1i64.to_le_bytes()),
                Some(&vec![b'x'; bytes]),
            ])),
            ..tuple.clone()
        }
    }

    fn capped_limits() -> (
        crate::tenant::limits::LoadLimits,
        EmitterConfig,
        EmitterConfig,
    ) {
        use crate::tenant::{TenantsConfig, limits::LoadLimits};

        let root =
            toml::from_str("[tenants]\ncapacity = 2\nmax_resident_bytes = 201326592").unwrap();
        let tenants = TenantsConfig::from_table(&root).unwrap().unwrap();
        let limits = LoadLimits::new(Some(&tenants), None, 512 << 20).unwrap();
        let mut first = EmitterConfig::default();
        limits.configure_emitter(&mut first);
        let mut second = EmitterConfig::default();
        limits.configure_emitter(&mut second);
        (limits, first, second)
    }

    async fn sample_rows(
        schema: &TableSchema,
        desc: &RelDescriptor,
        tuple: &BackfillTuple,
        runtime: &SnowflakeRuntime,
        generation_id: u64,
    ) -> Vec<SnowflakeRow> {
        change_rows(
            schema,
            desc,
            &[backfill_change(tuple, &[], desc, 0).unwrap()],
            Lineage {
                source_identity: &runtime.source_identity,
                relation_incarnation: 1,
                load_generation: generation_id,
            },
            None,
        )
        .await
        .unwrap()
    }

    async fn deliver_healthy(dir: &Path, other: &MemoryBudget) -> MemoryPermit {
        let (desc, schema, tuple) = copy_input();
        let (healthy, queued) = test_outbox_runtime(&dir.join("healthy"), &schema).await;
        let rows = sample_rows(&schema, &desc, &tuple, &healthy, 0).await;
        let permit = other
            .try_admit(other.batch_max())
            .expect("healthy tenant is starved");
        healthy.deliver(schema, rows).await.unwrap();
        assert_eq!(queued.len(), 1);
        permit
    }

    async fn assert_released(pool: &MemoryBudget) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool.resident_bytes() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(pool.try_admit(pool.admission_max()).is_some());
    }

    #[tokio::test]
    async fn capped_copy_waits_before_rendering_the_first_and_following_tuples() {
        let (desc, schema, tuple) = copy_input();
        let invalid = BackfillTuple {
            data: TupleData::Copy(CopyRow::new(&[None, None])),
            ..tuple.clone()
        };
        for slab in [vec![invalid.clone()], vec![tuple, invalid]] {
            let dir = tempfile::tempdir().unwrap();
            let (runtime, _) = test_outbox_runtime(dir.path(), &schema).await;
            let generation = runtime
                .state
                .prepare_generation("copy", desc.oid, 42, "v1")
                .unwrap();
            let cluster = MemoryBudget::cluster(4 << 20);
            let output = TenantOutput::new(cluster.clone()).snowflake(Arc::default());
            let held = output.admit(output.admission_max()).await;
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(slab).unwrap();
            drop(tx);
            let mut drain = Box::pin(drain_snowflake_copy(
                rx,
                runtime,
                schema.clone(),
                desc.clone(),
                None,
                &generation,
                1,
                Some(output.clone()),
            ));
            assert!(futures::poll!(&mut drain).is_pending());
            assert_eq!(output.waits_total(), 1);
            drop(held);
            let error = drain.await.unwrap_err();
            assert!(
                error.to_string().contains("key column id is NULL"),
                "{error}"
            );
            assert_eq!(output.resident_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn partial_snapshot_leaves_room_for_another_tenants_delivery() {
        let (limits, first, second) = capped_limits();
        let snapshot = first
            .tenant_output
            .as_ref()
            .unwrap()
            .snowflake(Arc::default());
        let other = second
            .tenant_output
            .as_ref()
            .unwrap()
            .snowflake(Arc::default());
        assert_eq!(snapshot.admission_max(), 16 << 20);
        assert_eq!(snapshot.batch_max(), first.drain_batch_bytes);
        assert!(snapshot.batch_max() * 2 <= snapshot.admission_max());

        let dir = tempfile::tempdir().unwrap();
        let (desc, schema, tuple) = copy_input();
        let (runtime, _) = SnowflakeRuntime::for_test(&dir.path().join("snapshot"), vec![]).await;
        let generation = runtime
            .state
            .prepare_generation("copy", desc.oid, 42, "v1")
            .unwrap();
        let rows = sample_rows(&schema, &desc, &tuple, &runtime, generation.generation_id).await;
        let bytes = rows[0].staged_bytes() as u64;
        let (tx, rx) = mpsc::channel(1);
        let mut drain = Box::pin(drain_snowflake_copy(
            rx,
            Arc::new(runtime),
            schema,
            desc,
            None,
            &generation,
            1,
            Some(snapshot.clone()),
        ));
        for n in 1..=2 {
            tx.try_send(vec![tuple.clone()]).unwrap();
            assert!(futures::poll!(&mut drain).is_pending());
            assert_eq!(snapshot.resident_bytes(), n * bytes);
        }
        drop(deliver_healthy(dir.path(), &other).await);
        let memory = limits.metrics(0).memory.unwrap();
        assert_eq!(memory.resident, 2 * bytes);
        drop(drain);
        let memory = limits.metrics(0).memory.unwrap();
        assert_eq!(memory.resident, 0);
        assert_eq!(memory.overshoots, 0);
        assert!(other.try_admit(other.admission_max()).is_some());
    }

    #[tokio::test]
    async fn retrying_copy_releases_snapshot_admission_and_charges_replay() {
        let dir = tempfile::tempdir().unwrap();
        let (desc, _, tuple) = copy_input();
        let (runtime, schema, _servers) = retrying_snapshot(dir.path(), &desc).await;
        let generation = runtime.prepare_snapshot(&desc, 42, "copy").await.unwrap();
        let (_, cfg, _) = capped_limits();
        let stats = EmitterStats::default();
        let output = runtime.output_budget(
            cfg.tenant_output.as_ref().unwrap(),
            stats.output_resident_bytes.clone(),
        );
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(vec![tuple]).unwrap();
        drop(tx);
        let mut status = runtime.retry_status();
        let mut copy = std::pin::pin!(drain_snowflake_copy(
            rx,
            runtime.clone(),
            schema,
            desc,
            None,
            &generation,
            1,
            Some(output.clone()),
        ));
        let wait = Duration::from_secs(5);
        let slots = crate::tenant::limits::CopySlots::new(std::num::NonZeroUsize::new(1)).unwrap();
        let mut source = Box::pin(read_until_outage(runtime.retry_status(), async {
            let _slot = slots.acquire().await;
            std::future::pending::<anyhow::Result<()>>().await
        }));
        assert!(futures::poll!(&mut source).is_pending());
        tokio::select! {
            result = &mut copy => panic!("COPY finished before retry: {result:?}"),
            result = tokio::time::timeout(wait, status.wait_for(|s| s.transient == 1)) => {
                result.unwrap().unwrap();
            }
        }
        assert!(futures::poll!(&mut source).is_pending());
        drop(source);
        let mut resume = Box::pin(read_until_outage(runtime.retry_status(), async {
            let _slot = slots.acquire().await;
            Ok(42)
        }));
        assert!(futures::poll!(&mut resume).is_pending());
        drop(tokio::time::timeout(wait, slots.acquire()).await.unwrap());
        assert!(output.peak_bytes() > 0);
        assert_eq!(output.resident_bytes(), 0);
        let pending = runtime.state.pending().unwrap();
        assert_eq!(pending.len(), 1);
        let admission = output.try_admit(output.admission_max()).unwrap();
        let reserve = output.try_acquire(output.leaf_max()).unwrap();
        tokio::time::timeout(wait, async {
            while output.waits_total() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(reserve);
        let ids = tokio::time::timeout(wait, copy).await.unwrap().unwrap();
        assert_eq!(
            tokio::time::timeout(wait, resume).await.unwrap().unwrap(),
            Some(42)
        );
        assert_eq!(ids, [pending[0].id.clone()]);
        assert!(runtime.state.pending().unwrap().is_empty());
        drop(admission);
        assert_eq!(output.resident_bytes(), 0);
        assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn copy_releases_its_source_only_through_a_sustained_outage() {
        use crate::snowflake::retry::RetryStats;
        let (status, rx) = tokio::sync::watch::channel(RetryStats::default());
        let mut source = Box::pin(read_until_outage(
            rx.clone(),
            std::future::pending::<anyhow::Result<()>>(),
        ));
        assert!(futures::poll!(&mut source).is_pending());
        status.send_modify(|s| s.transient = 1);
        assert!(futures::poll!(&mut source).is_pending());
        status.send_modify(|s| s.failed = 1);
        assert!(source.await.unwrap().is_none());
        let mut resume = Box::pin(read_until_outage(rx, async { Ok(42) }));
        assert!(futures::poll!(&mut resume).is_pending());
        status.send_modify(|s| s.failed = 0);
        assert!(futures::poll!(&mut resume).is_pending());
        status.send_modify(|s| s.transient = 0);
        assert_eq!(resume.await.unwrap(), Some(42));
    }

    #[tokio::test]
    async fn four_blocked_snapshot_deliveries_leave_a_healthy_tenant_room() {
        blocked_snapshots(1).await;
    }

    #[tokio::test]
    async fn cancelling_copy_at_tenant_admission_preserves_the_ledger() -> anyhow::Result<()> {
        use crate::backfill::visibility_pending::PendingLedger;
        use crate::catalog::desc_log::{DescLogIdentity, DescriptorLog};
        use crate::catalog::shadow::{BridgeConf, Shadow, ShadowConfig, ShadowError};
        use crate::mapping::{TableMapping, derive::derive_columns_for_mapping, mapping_handle};
        use crate::snowflake::slot::RuntimeSlot;
        use crate::source::timeline::TimelineHistory;
        use walrus::pg::replication::tls::SslMode;

        struct Stop<'a>(&'a Shadow);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                let _ = self.0.stop();
            }
        }

        let dir = tempfile::tempdir()?;
        let mut config = ShadowConfig::new(dir.path().join("source"), dir.path().to_owned());
        let mut worker = BridgeConf::in_dir(&config.socket_dir);
        let lib = Path::new(env!("CARGO_MANIFEST_DIR")).join("pgext");
        worker.library_dir = Some(lib.clone());
        config.bridge = Some(worker);
        let source = Shadow::new(config);
        let init = source.initdb();
        if matches!(init, Err(ShadowError::MissingBinary(_)))
            && std::env::var_os("WALSHADOW_REQUIRE_TOOLS").is_none()
        {
            return Ok(());
        }
        init?;
        anyhow::ensure!(
            lib.join("walshadow.so").is_file(),
            "run make -C pgext test-deps"
        );
        source.write_base_conf()?;
        source.start()?;
        let _stop = Stop(&source);
        source.psql_one(
            "CREATE TABLE orders (id bigint PRIMARY KEY); INSERT INTO orders VALUES (1)",
        )?;
        let pg = PgConfig {
            host: source.config().socket_dir.to_str().unwrap().into(),
            port: source.config().port,
            user: source.config().user.clone(),
            database: source.config().dbname.clone(),
            application_name: "snapshot".into(),
            password: None,
            sslmode: SslMode::Disable,
            tls: Default::default(),
        };
        let bridge = crate::ops::bridge::connect_with_budget(
            source.bridge_socket().unwrap(),
            1,
            Duration::from_secs(10),
        )
        .await?;
        let major = bridge.info().pg_version_num / 10000;
        let mut catalog = ShadowCatalog::connect(
            &crate::pg::socket_conninfo(&pg.host, pg.port, &pg.user, &pg.database),
            Arc::new(bridge),
        )
        .await?;
        let rel = RelName::new("public", "orders");
        let desc = catalog.descriptor_by_name(&rel).await?.unwrap();
        let mapping = TableMapping {
            target: TableTarget::new("public", "orders"),
            columns: derive_columns_for_mapping(&desc, &Default::default()),
            tees: Vec::new(),
        };
        let log = DescriptorLog::open(
            dir.path(),
            DescLogIdentity {
                pg_major: major,
                system_id: "1".into(),
                timeline: 1,
                db_oid: desc.rfn.db_node,
                wal_seg_size: 16 << 20,
            },
        )
        .await?;
        let response = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","resultSetMetaData":{"rowType":[{"name":"name"},{"name":"comment"}],"partitionInfo":[{}]},"data":[["0"]]}"#;
        let mut responses = vec![(503, "{}")];
        responses.extend([(200, response); 8]);
        let (runtime, _requests) =
            SnowflakeRuntime::for_test(&dir.path().join("outbox"), responses).await;
        block_outbox(&runtime);
        let runtime = Arc::new(runtime);
        let (_, mut cfg, _) = capped_limits();
        cfg.snowflake = RuntimeSlot::of(runtime.clone());
        let parent = TaskScope::default();
        let tasks = BackfillTasks::new(&parent);
        let slots = crate::tenant::limits::CopySlots::new(std::num::NonZeroUsize::new(1))?;
        let mut status = runtime.retry_status();
        let copy = Arc::new(
            CopyBackfiller::new(
                pg,
                DestEmitter::new(Arc::new(cfg), None),
                mapping_handle([(rel.clone(), mapping)].into_iter().collect()),
                Arc::default(),
                Arc::new(Mutex::new(catalog)),
                Arc::new(log),
                dir.path(),
                None,
                watch::channel(Arc::new(TimelineHistory::root(1))).1,
                None,
                None,
                major,
                1,
                PendingLedger::load(dir.path(), 1).await?.shared(),
                tasks.scope(),
            )
            .await?
            .with_backfill_tasks(&tasks)
            .with_copy_slots(slots.clone()),
        );
        let output = copy
            .dest
            .base()
            .tenant_output
            .as_ref()
            .unwrap()
            .snowflake(copy.stats.output_resident_bytes.clone());
        let held = output.admit(output.admission_max()).await;
        CopyBackfiller::note_opt_in(&copy, &desc, InitialLoadMode::Copy, 42).await;
        tokio::time::timeout(Duration::from_secs(5), status.wait_for(|s| s.transient > 0))
            .await??;
        assert!(futures::poll!(Box::pin(slots.acquire())).is_ready());
        tokio::time::timeout(Duration::from_secs(5), async {
            while output.waits_total() == 0 {
                assert!(
                    copy.inner.lock().await.active.contains(&rel),
                    "COPY failed before admission"
                );
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert_eq!(copy.stats.backfill_copy_rows.load(Ordering::Relaxed), 1);
        drop(tokio::time::timeout(Duration::from_secs(5), slots.acquire()).await?);
        tasks.shutdown().await;
        drop(held);
        assert!(output.try_admit(output.admission_max()).is_some());
        assert!(runtime.state.generation_loading()?);
        let pending = runtime.state.pending()?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, "blocked");
        let ledger = Ledger::load(dir.path(), 1).await?;
        assert_eq!(ledger.entries[&rel].s_lsn.get(), 42);
        assert!(!ledger.entries[&rel].done());
        Ok(())
    }

    #[tokio::test]
    async fn copy_keeps_both_sides_of_a_staged_byte_boundary_charged() {
        let dir = tempfile::tempdir().unwrap();
        let (desc, schema, tuple) = copy_input();
        let (mut runtime, _) = test_outbox_runtime(dir.path(), &schema).await;
        Arc::get_mut(&mut runtime)
            .unwrap()
            .config
            .channels_per_table = 4;
        block_outbox(&runtime);
        let generation = runtime
            .state
            .prepare_generation("copy", desc.oid, 42, "v1")
            .unwrap();
        let first = sample_rows(&schema, &desc, &tuple, &runtime, generation.generation_id).await;
        let bytes = first[0].staged_bytes();
        let cluster = MemoryBudget::cluster(8192).with_batch_max(bytes + 1);
        let output = TenantOutput::new(cluster.clone()).snowflake(Arc::default());
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(vec![tuple.clone(), tuple]).unwrap();
        drop(tx);
        let mut drain = Box::pin(drain_snowflake_copy(
            rx,
            runtime,
            schema,
            desc,
            None,
            &generation,
            1,
            Some(output),
        ));
        assert!(futures::poll!(&mut drain).is_pending());
        assert_eq!(cluster.resident_bytes(), 2 * bytes as u64);
        assert_eq!(cluster.overshoots_total(), 0);
        drop(drain);
        assert_released(&cluster).await;
    }

    #[tokio::test]
    async fn blocked_snapshot_tables_share_one_tenant_allowance() {
        blocked_snapshots(4).await;
    }

    fn block_outbox(runtime: &SnowflakeRuntime) {
        runtime
            .state
            .enqueue(&crate::snowflake::state::DurableBatch {
                id: "blocked".into(),
                channel: "busy".into(),
                sequence: 1,
                expected_rows: 1,
                payload: vec![0; runtime.config.state.max_bytes as usize],
            })
            .unwrap();
    }

    async fn blocked_snapshots(tables: usize) {
        let (limits, cfg, peer_cfg) = capped_limits();
        let stats = EmitterStats::default();
        let tenant_output = cfg.tenant_output.as_ref().unwrap();
        let other = peer_cfg
            .tenant_output
            .as_ref()
            .unwrap()
            .snowflake(Arc::default());
        let batch_max = other.batch_max();
        let dir = tempfile::tempdir().unwrap();
        let mut drains = Vec::new();
        for i in 0..tables {
            let (mut desc, mut schema, tuple) = copy_input();
            Arc::make_mut(&mut desc).oid += i as u32;
            schema.relation_oid = desc.oid;
            schema.table = format!("T{i}");
            let (mut runtime, _) =
                test_outbox_runtime_with_limit(&dir.path().join(&schema.table), &schema, 16 << 20)
                    .await;
            Arc::get_mut(&mut runtime)
                .unwrap()
                .config
                .channels_per_table = 4;
            block_outbox(&runtime);
            let generation = runtime
                .state
                .prepare_generation("copy", desc.oid, 42, "v1")
                .unwrap();
            let row = sample_rows(&schema, &desc, &tuple, &runtime, generation.generation_id).await;
            let full = with_body(&tuple, batch_max - row[0].staged_bytes());
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(vec![full; 4 / tables]).unwrap();
            drop(tx);
            let output = Some(tenant_output.snowflake(stats.output_resident_bytes.clone()));
            let mut drain = Box::pin(async move {
                drain_snowflake_copy(rx, runtime, schema, desc, None, &generation, 1, output).await
            });
            assert!(futures::poll!(&mut drain).is_pending());
            drains.push(drain);
        }
        tokio::task::yield_now().await;
        for drain in &mut drains {
            assert!(futures::poll!(drain).is_pending());
        }
        let healthy = deliver_healthy(dir.path(), &other).await;
        assert_eq!(
            stats.output_resident_bytes.load(Ordering::Relaxed),
            2 * batch_max as u64
        );
        let memory = limits.metrics(0).memory.unwrap();
        assert_eq!(memory.resident, 3 * batch_max as u64);
        assert_eq!(memory.overshoots, 0);
        drop((drains, healthy));
        tokio::time::timeout(Duration::from_secs(2), async {
            while limits.metrics(0).memory.unwrap().resident != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(other.try_admit(other.admission_max()).is_some());
    }

    #[tokio::test]
    async fn deliveries_reap_successes_before_reading_past_the_limit() {
        let mut deliveries = SnapshotDeliveries {
            tasks: tokio::task::JoinSet::new(),
            ids: Vec::new(),
            limit: 1,
        };
        let (release, ready) = tokio::sync::oneshot::channel();
        deliveries.tasks.spawn(async move { Ok(ready.await?) });
        {
            let mut next = std::pin::pin!(deliveries.wait(std::future::ready(42)));
            assert!(futures::poll!(&mut next).is_pending());
            release.send("first".into()).unwrap();
            assert_eq!(next.await.unwrap(), 42);
        }
        assert_eq!(deliveries.ids, ["first"]);
        deliveries.tasks.spawn(std::future::pending()).abort();
        let error = deliveries.wait(std::future::ready(())).await.unwrap_err();
        assert_eq!(error.to_string(), "snapshot delivery task failed");
    }

    #[tokio::test]
    async fn failed_durable_snapshot_interrupts_input_wait() {
        failed_snapshot(false).await;
    }

    #[tokio::test]
    async fn failed_durable_snapshot_interrupts_admission_with_a_full_outbox() {
        failed_snapshot(true).await;
    }

    async fn failed_snapshot(wait_for_admission: bool) {
        let dir = tempfile::tempdir().unwrap();
        let (desc, schema, tuple) = copy_input();
        let (mut runtime, _) = test_outbox_runtime(dir.path(), &schema).await;
        Arc::get_mut(&mut runtime)
            .unwrap()
            .config
            .channels_per_table = 4;
        let generation = runtime
            .state
            .prepare_generation("copy", desc.oid, 42, "wrong-schema")
            .unwrap();
        let pool = MemoryBudget::cluster(4 << 20).with_batch_max(512 << 10);
        let output = TenantOutput::new(pool.clone()).snowflake(Arc::default());
        let (tx, rx) = mpsc::channel(1);
        let mut slab = vec![with_body(&tuple, 600_000)];
        if wait_for_admission {
            slab.push(with_body(&tuple, 600_000));
            slab.push(with_body(&tuple, 600_000));
            slab.push(with_body(&tuple, output.admission_max()));
        }
        tx.try_send(slab).unwrap();
        let mut drain = Box::pin(drain_snowflake_copy(
            rx,
            runtime.clone(),
            schema,
            desc,
            None,
            &generation,
            1,
            Some(output.clone()),
        ));
        assert!(futures::poll!(&mut drain).is_pending());
        assert_eq!(output.waits_total(), u64::from(wait_for_admission));
        let result = tokio::time::timeout(Duration::from_secs(3), drain)
            .await
            .expect("failed delivery hidden behind a pending wait");
        assert_eq!(
            result.unwrap_err().to_string(),
            "snapshot operation belongs to another schema"
        );
        assert!(tx.is_closed());
        let pending = runtime.state.pending().unwrap();
        assert_eq!(pending.len(), 1);
        assert!(pending[0].payload.len() > 500_000);
        assert_eq!(
            runtime.state.generation("copy").unwrap().unwrap(),
            generation
        );
        assert_released(&pool).await;
    }

    #[tokio::test]
    async fn snapshot_drain_releases_full_and_final_batches_on_delivery_error() {
        let dir = tempfile::tempdir().unwrap();
        let (desc, schema, tuple) = copy_input();
        let (mut runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        runtime.config.channels_per_table = 1;
        let generation = runtime
            .state
            .prepare_generation("other", desc.oid + 1, 42, "v1")
            .unwrap();
        let runtime = Arc::new(runtime);
        for (count, limit) in [(0, 1024), (1, 1024), (2, 128)] {
            let pool = MemoryBudget::cluster(4096).with_batch_max(limit);
            let (tx, rx) = mpsc::channel(1);
            tx.try_send(vec![tuple.clone(); count]).unwrap();
            drop(tx);
            let result = drain_snowflake_copy(
                rx,
                runtime.clone(),
                schema.clone(),
                desc.clone(),
                None,
                &generation,
                1,
                Some(TenantOutput::new(pool.clone()).snowflake(Arc::default())),
            )
            .await;
            if count == 0 {
                assert!(result.unwrap().is_empty());
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "snapshot relation mismatch"
                );
            }
            assert_eq!(pool.resident_bytes(), 0);
            assert!(pool.try_admit(pool.admission_max()).is_some());
        }
    }

    fn row(digits: usize) -> SnowflakeRow {
        SnowflakeRow {
            values: vec![crate::snowflake::types::SnowflakeValue::Number(
                "9".repeat(digits),
            )],
            key: String::new(),
            source_identity: String::new(),
            relation_incarnation: 1,
            load_generation: 1,
            commit_lsn: 0,
            record_lsn: 0,
            row_ordinal: 0,
            event_id: String::new(),
            deleted: false,
        }
    }

    #[tokio::test]
    async fn oversized_snapshot_waits_for_its_tenant_and_releases_the_next_table() {
        let stats = EmitterStats::default();
        let pool = MemoryBudget::cluster(4096).with_batch_max(512);
        let tenant = TenantOutput::new(pool.clone());
        let output = tenant.snowflake(stats.output_resident_bytes.clone());
        let mut batch = SnapshotBatch::new(
            3,
            SNAPSHOT_BATCH_BYTES,
            Some(tenant.snowflake(stats.output_resident_bytes.clone())),
        );
        let mut rows = [row(4096)].into_iter().peekable();
        let part = output.admit(output.admission_max() - 511).await;
        let mut oversized = Box::pin(batch.reserve());
        assert!(futures::poll!(&mut oversized).is_pending());
        drop(part);
        assert!(oversized.await.is_none());
        let mut taken = 0;
        let (full, permit) = batch.fill(&mut rows, &mut taken).unwrap();
        assert_eq!(taken, 1);
        assert_eq!(pool.overshoots_total(), 1);
        assert_eq!(pool.resident_bytes(), full[0].staged_bytes() as u64);
        let mut next = std::pin::pin!(output.admit(1));
        assert!(futures::poll!(&mut next).is_pending());
        let peer = TenantOutput::new(pool.clone()).snowflake(Arc::default());
        let healthy = peer.try_admit(peer.admission_max()).unwrap();
        drop(permit);
        drop((next.await, healthy));
        assert_eq!(pool.resident_bytes(), 0);
        assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn snapshot_batches_cut_on_staged_bytes() {
        let cluster = MemoryBudget::cluster(4 << 20).with_batch_max(512 << 10);
        let output = TenantOutput::new(cluster.clone()).snowflake(Arc::default());
        let mut batch = SnapshotBatch::new(3, SNAPSHOT_BATCH_BYTES, Some(output.clone()));
        let mut input = [row(512 << 10)].into_iter().peekable();
        assert!(batch.reserve().await.is_none());
        let mut taken = 0;
        let (rows, permit) = batch.fill(&mut input, &mut taken).unwrap();
        assert_eq!(taken, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(cluster.resident_bytes(), rows[0].staged_bytes() as u64);
        assert_eq!(cluster.overshoots_total(), 0);
        drop(permit);
        let mut input = [row(10), row(1 << 20)].into_iter().peekable();
        assert!(batch.reserve().await.is_none());
        let mut taken = 0;
        let (rows, permit) = batch.fill(&mut input, &mut taken).unwrap();
        assert_eq!(taken, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(cluster.resident_bytes(), rows[0].staged_bytes() as u64);
        drop(permit);
        assert!(batch.reserve().await.is_none());
        let (rows, permit) = batch.fill(&mut input, &mut taken).unwrap();
        assert_eq!(taken, 2);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            cluster.resident_bytes(),
            rows.iter().map(|r| r.staged_bytes() as u64).sum::<u64>()
        );
        assert!(output.try_admit(1).is_none());
        assert_eq!(cluster.overshoots_total(), 1);
        drop(permit);
        assert_eq!(cluster.resident_bytes(), 0);
        assert_eq!(batch.bytes, 0);

        let mut input = [row(1)].into_iter().peekable();
        assert!(batch.reserve().await.is_none());
        let mut taken = 0;
        assert!(batch.fill(&mut input, &mut taken).is_none());
        assert_eq!(taken, 1);
        batch.shrink_to_resident();
        assert_eq!(batch.rows.len(), 1);
        let other = output.admit(output.admission_max() - 256).await;
        let (rows, permit) = batch.reserve().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(cluster.overshoots_total(), 1);
        assert_eq!(cluster.waits_total(), 0);
        drop((permit, other));
        let mut input = [row(1)].into_iter().peekable();
        assert!(batch.reserve().await.is_none());
        assert!(batch.fill(&mut input, &mut taken).is_none());
        assert!(batch.reserve().await.is_none());
        assert_eq!(batch.rows.len(), 1);
        drop(batch.take());
        assert_eq!(cluster.resident_bytes(), 0);

        let mut batch = SnapshotBatch::new(3, SNAPSHOT_BATCH_BYTES, None);
        let mut input = [row(1), row(1), row(1)].into_iter().peekable();
        assert!(batch.reserve().await.is_none());
        let mut taken = 0;
        let (rows, permit) = batch.fill(&mut input, &mut taken).unwrap();
        assert_eq!(taken, 3);
        assert_eq!(rows.len(), 3);
        assert!(permit.is_none());
        assert!(batch.rows.is_empty());
    }

    #[tokio::test]
    async fn capped_copy_batches_chunks_and_re_reserves_after_boundary_split() {
        let dir = tempfile::tempdir().unwrap();
        let (desc, schema, tuple) = copy_input();
        let (mut runtime, _) = test_outbox_runtime(dir.path(), &schema).await;
        Arc::get_mut(&mut runtime)
            .unwrap()
            .config
            .channels_per_table = 4;
        block_outbox(&runtime);
        let generation = runtime
            .state
            .prepare_generation("copy", desc.oid, 42, "v1")
            .unwrap();
        let sample = sample_rows(&schema, &desc, &tuple, &runtime, generation.generation_id).await;
        let row_bytes = sample[0].staged_bytes();
        // `render_chunk` stops only once estimated bytes reach `batch_limit`, so
        // two rows render in one call and cross `batch_limit` on the second row,
        // forcing a re-reserve before the second row re-renders
        let batch_limit = 2 * row_bytes - 10;
        assert!(batch_limit > row_bytes);
        let cluster = MemoryBudget::cluster(8192).with_batch_max(batch_limit);
        let output = TenantOutput::new(cluster.clone()).snowflake(Arc::default());

        let (tx, rx) = mpsc::channel(1);
        let invalid = BackfillTuple {
            data: TupleData::Copy(CopyRow::new(&[None, None])),
            ..tuple.clone()
        };
        tx.try_send(vec![tuple.clone(), tuple, invalid]).unwrap();
        drop(tx);
        let held = output.admit(output.admission_max() - batch_limit).await;
        let mut drain = Box::pin(drain_snowflake_copy(
            rx,
            runtime,
            schema,
            desc,
            None,
            &generation,
            1,
            Some(output.clone()),
        ));
        // Batch 1 flushes row 1 and holds its permit; batch 2 must wait on
        // admission before rendering row 2 or the invalid third row
        assert!(futures::poll!(&mut drain).is_pending());
        assert_eq!(output.waits_total(), 1);
        drop(held);
        let err = drain.await.unwrap_err();
        assert!(err.to_string().contains("key column id is NULL"), "{err}");
        assert_released(&cluster).await;
    }

    #[test]
    fn snowflake_copy_operation_is_stable_and_source_qualified() {
        let d = desc("orders", vec![attr(1, "id", INT8OID)], None);
        let id = snowflake_copy_operation_id("source-a", &d, 42);
        assert_eq!(id, snowflake_copy_operation_id("source-a", &d, 42));
        assert_ne!(id, snowflake_copy_operation_id("source-b", &d, 42));
        assert_ne!(id, snowflake_copy_operation_id("source-a", &d, 43));
        let mut reincarnated = d;
        reincarnated.rfn.rel_node += 1;
        assert_ne!(
            id,
            snowflake_copy_operation_id("source-a", &reincarnated, 42)
        );
    }

    async fn mock_pg_db_error(
        sqlstate: &str,
        message: &str,
        detail: Option<&str>,
    ) -> tokio_postgres::Error {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (client_io, mut server_io) = tokio::io::duplex(4096);
        let sqlstate = sqlstate.to_owned();
        let message = message.to_owned();
        let detail = detail.map(str::to_owned);
        crate::task_scope::detach(async move {
            let mut len_buf = [0u8; 4];
            server_io.read_exact(&mut len_buf).await.unwrap();
            let startup_len = u32::from_be_bytes(len_buf) as usize;
            let mut startup = vec![0u8; startup_len - 4];
            server_io.read_exact(&mut startup).await.unwrap();
            // AuthenticationOk + ReadyForQuery('I')
            server_io
                .write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'])
                .await
                .unwrap();

            let mut tag = [0u8; 1];
            server_io.read_exact(&mut tag).await.unwrap();
            server_io.read_exact(&mut len_buf).await.unwrap();
            let msg_len = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; msg_len - 4];
            server_io.read_exact(&mut body).await.unwrap();

            let mut err_fields = Vec::new();
            for (field, val) in [
                (b'S', "ERROR"),
                (b'C', sqlstate.as_str()),
                (b'M', message.as_str()),
            ] {
                err_fields.push(field);
                err_fields.extend_from_slice(val.as_bytes());
                err_fields.push(0);
            }
            if let Some(detail) = &detail {
                err_fields.push(b'D');
                err_fields.extend_from_slice(detail.as_bytes());
                err_fields.push(0);
            }
            err_fields.push(0);
            let mut frame = Vec::with_capacity(1 + 4 + err_fields.len() + 6);
            frame.push(b'E');
            frame.extend_from_slice(&((err_fields.len() + 4) as u32).to_be_bytes());
            frame.extend_from_slice(&err_fields);
            frame.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
            server_io.write_all(&frame).await.unwrap();
        });

        let mut cfg = tokio_postgres::Config::new();
        cfg.ssl_mode(tokio_postgres::config::SslMode::Disable);
        let (client, conn) = cfg
            .connect_raw(client_io, tokio_postgres::NoTls)
            .await
            .unwrap();
        crate::task_scope::detach(conn);
        client.simple_query("SELECT 1").await.unwrap_err()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_db_errors_redact_message_and_preserve_recovery_conflicts() {
        let rel = RelName::new("public", "orders");
        let sentinel = "secret-ssn-123-45-6789";
        let detail_sentinel = "secret-detail-98765";

        let pg_err = mock_pg_db_error(
            "22P02",
            &format!(r#"invalid input syntax for type custom: "{sentinel}""#),
            Some(&format!(r#"Key (ssn)=("{detail_sentinel}") failed"#)),
        )
        .await;
        let wrapped = anyhow::Error::from(pg_err).context("backfill: COPY stream");
        let redacted = redact_pg_copy_error(wrapped, &rel, 0xABCD);
        let formatted = format!("{redacted:#}");
        assert!(!formatted.contains(sentinel), "{formatted}");
        assert!(!formatted.contains(detail_sentinel), "{formatted}");
        assert_eq!(
            formatted,
            "Snowflake COPY of public.orders at 0xABCD failed with PostgreSQL SQLSTATE 22P02"
        );
        assert!(!is_redacted_recovery_conflict(&redacted));

        for state in ["40001", "40P01"] {
            let pg_err = mock_pg_db_error(
                state,
                &format!("canceling statement due to conflict with recovery: {sentinel}"),
                None,
            )
            .await;
            let wrapped = anyhow::Error::from(pg_err).context("backfill: COPY stream");
            let redacted = redact_pg_copy_error(wrapped, &rel, 0x1234);
            let formatted = format!("{redacted:#}");
            assert!(!formatted.contains(sentinel), "{formatted}");
            assert_eq!(
                formatted,
                format!(
                    "Snowflake COPY of public.orders at 0x1234 failed with PostgreSQL SQLSTATE {state}"
                )
            );
            assert!(is_redacted_recovery_conflict(&redacted), "{state}");
        }

        let non_pg = anyhow::anyhow!("backfill: drain closed early");
        let kept = redact_pg_copy_error(non_pg, &rel, 0x5678);
        assert_eq!(format!("{kept:#}"), "backfill: drain closed early");
        assert!(!is_redacted_recovery_conflict(&kept));
    }
}
