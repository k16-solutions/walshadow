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
        session: &standby::CopySession,
        desc: &Arc<RelDescriptor>,
        s_lsn: Pos<Snapshot>,
        runtime: Arc<SnowflakeRuntime>,
    ) -> anyhow::Result<CopyOutcome> {
        let client = &session.client;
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
            return Ok(CopyOutcome {
                rows: 0,
                skipped_empty: false,
                p_hi: snapshot_wal_lsn(client).await.map_err(redact)?,
            });
        }
        anyhow::ensure!(
            generation.phase == GenerationPhase::Prepared,
            "Snowflake snapshot attempt is not prepared"
        );
        let (incarnation, _) = runtime.lineage(desc)?;

        let qtable = format!(
            "{}.{}",
            quote_ident(&desc.rel_name.namespace),
            quote_ident(&desc.rel_name.name)
        );
        let nonempty: bool = client
            .query_one(&format!("SELECT EXISTS (SELECT 1 FROM ONLY {qtable})"), &[])
            .await
            .context("Snowflake COPY emptiness probe")
            .map_err(redact)?
            .get(0);
        let (rows, batch_ids) = if nonempty {
            let (tx, rx) = mpsc::channel::<Vec<BackfillTuple>>(self.copy_queue_depth());
            let copy = async {
                let client = session.checked().await.map_err(redact)?;
                let result = crate::ops::stages::COPY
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
                    .map_err(redact);
                drop(tx);
                result
            };
            let drain = drain_snowflake_copy(
                rx,
                runtime.clone(),
                schema,
                desc.clone(),
                self.oracle.clone(),
                &generation,
                incarnation,
                self.dest
                    .base()
                    .tenant_output
                    .as_ref()
                    .map(|pool| pool.snowflake(self.stats.output_resident_bytes.clone())),
            );
            tokio::try_join!(copy, drain)?
        } else {
            (0, Vec::new())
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
        let p_hi = snapshot_wal_lsn(client).await.map_err(redact)?;
        Ok(CopyOutcome {
            rows,
            skipped_empty: rows == 0,
            p_hi,
        })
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
    let byte_limit = runtime.config.batch_bytes.max(SNAPSHOT_BATCH_BYTES);
    let mut batch = SnapshotBatch {
        rows: Vec::new(),
        bytes: 0,
        permit: None,
        row_limit: runtime.config.batch_rows.max(SNAPSHOT_BATCH_ROWS),
        byte_limit: output
            .as_ref()
            .map_or(byte_limit, |pool| byte_limit.min(pool.admission_max())),
    };
    let in_flight = runtime.config.channels_per_table.clamp(1, 4);
    let mut deliveries = tokio::task::JoinSet::new();
    let mut ids = Vec::new();
    let send = |(rows, permit): (Vec<SnowflakeRow>, Option<MemoryPermit>),
                deliveries: &mut tokio::task::JoinSet<anyhow::Result<String>>| {
        let runtime = runtime.clone();
        let schema = schema.clone();
        let operation_id = generation.operation_id.clone();
        deliveries.spawn(async move {
            let _permit = permit;
            runtime.deliver_snapshot(schema, rows, &operation_id).await
        });
    };
    let lineage = Lineage {
        source_identity: &runtime.source_identity,
        relation_incarnation: incarnation,
        load_generation: generation.generation_id,
    };
    while let Some(slab) = rx.recv().await {
        let changes = slab
            .iter()
            .map(|tuple| backfill_change(tuple, &[], &desc, 0))
            .collect::<Result<Vec<_>, String>>()
            .map_err(anyhow::Error::msg)?;
        let mut pending = changes.as_slice();
        while !pending.is_empty() {
            if batch.rows.is_empty() {
                batch.permit = crate::budget::admit_opt(output.as_ref(), batch.byte_limit).await;
            }
            let remaining = output.as_ref().map(|_| {
                (
                    batch.row_limit - batch.rows.len(),
                    batch.byte_limit - batch.bytes,
                )
            });
            let (rows, ends) = render_chunk(
                &schema,
                &desc,
                pending,
                lineage,
                oracle.as_deref(),
                remaining,
            )
            .await
            .map_err(anyhow::Error::msg)?;
            pending = &pending[ends.len()..];
            let mut rows = rows.into_iter();
            while let Some(row) = rows.next() {
                let Some(full) = batch.push(row, remaining.is_none() || rows.len() == 0) else {
                    continue;
                };
                while deliveries.len() >= in_flight {
                    ids.push(joined(deliveries.join_next().await)?);
                }
                send(full, &mut deliveries);
            }
        }
    }
    if !batch.rows.is_empty() {
        send(batch.take(), &mut deliveries);
    }
    while let Some(done) = deliveries.join_next().await {
        ids.push(joined(Some(done))?);
    }
    Ok(ids)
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
}

impl SnapshotBatch {
    /// Add `row`, returning the batch once it reaches either limit
    fn push(
        &mut self,
        row: SnowflakeRow,
        seal: bool,
    ) -> Option<(Vec<SnowflakeRow>, Option<MemoryPermit>)> {
        self.bytes = self.bytes.saturating_add(row.staged_bytes());
        self.rows.push(row);
        if !seal || (self.rows.len() < self.row_limit && self.bytes < self.byte_limit) {
            return None;
        }
        Some(self.take())
    }

    fn take(&mut self) -> (Vec<SnowflakeRow>, Option<MemoryPermit>) {
        let mut permit = self.permit.take();
        if let Some(held) = &mut permit {
            held.settle(self.bytes as u64);
        }
        self.bytes = 0;
        (std::mem::take(&mut self.rows), permit)
    }
}

fn joined(
    done: Option<Result<anyhow::Result<String>, tokio::task::JoinError>>,
) -> anyhow::Result<String> {
    match done {
        Some(Ok(result)) => result,
        Some(Err(e)) => Err(anyhow::anyhow!("snapshot delivery task failed: {e}")),
        None => Err(anyhow::anyhow!("snapshot delivery task disappeared")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::INT8OID;
    use crate::snowflake::test_support::{attr, desc};

    #[tokio::test]
    async fn capped_copy_waits_for_output_before_rendering_the_next_tuple() {
        let mut id = attr(1, "id", INT8OID);
        id.not_null = true;
        let desc = Arc::new(desc("orders", vec![id], Some(vec![1])));
        let schema = TableSchema::from_descriptor(&desc, "PUBLIC", "T", &[]).unwrap();
        let tuple = |value: Option<&[u8]>| BackfillTuple {
            rfn: desc.rfn,
            xid: 0,
            xmax: 0,
            infomask: 0,
            source_lsn: 42,
            page_lsn: 0,
            blkno: 0,
            offnum: 0,
            data: TupleData::Copy(CopyRow::new(&[value])),
            pending: None,
        };
        let dir = tempfile::tempdir().unwrap();
        let (runtime, requests) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let generation = runtime
            .state
            .prepare_generation("copy", desc.oid, 42, "v1")
            .unwrap();
        let cluster = MemoryBudget::cluster(4 << 20);
        let output = crate::budget::TenantOutput::new(cluster.clone()).snowflake(Arc::default());
        let held = output.admit(output.admission_max()).await;
        let (tx, rx) = mpsc::channel(1);
        tx.try_send(vec![tuple(Some(&1i64.to_le_bytes())), tuple(None)])
            .unwrap();
        drop(tx);
        let mut drain = Box::pin(drain_snowflake_copy(
            rx,
            Arc::new(runtime),
            schema,
            desc,
            None,
            &generation,
            1,
            Some(output),
        ));
        assert!(futures::poll!(&mut drain).is_pending());
        drop(held);
        let error = drain.await.unwrap_err();
        assert!(
            error.to_string().contains("key column id is NULL"),
            "{error}"
        );
        assert_eq!(cluster.resident_bytes(), 0);
        assert!(requests.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn snapshot_batches_cut_on_staged_bytes() {
        let row = |digits: usize| SnowflakeRow {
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
        };
        let cluster = MemoryBudget::cluster(4 << 20);
        let output = crate::budget::TenantOutput::new(cluster.clone()).snowflake(Arc::default());
        let mut batch = SnapshotBatch {
            rows: Vec::new(),
            bytes: 0,
            permit: Some(output.admit(1 << 20).await),
            row_limit: 3,
            byte_limit: 1 << 20,
        };
        // A value that renders past the byte limit seals its batch alone
        assert!(batch.push(row(10), true).is_none());
        let (rows, permit) = batch.push(row(1 << 20), true).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            cluster.resident_bytes(),
            rows.iter().map(|r| r.staged_bytes() as u64).sum::<u64>()
        );
        assert!(output.try_admit(1).is_none());
        drop(permit);
        assert_eq!(cluster.resident_bytes(), 0);
        assert_eq!(batch.bytes, 0);
        // Small rows cut at the row limit
        assert!(batch.push(row(1), true).is_none());
        assert!(batch.push(row(1), true).is_none());
        assert_eq!(batch.push(row(1), true).map(|(b, _)| b.len()), Some(3));
        assert!(batch.rows.is_empty());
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
        tokio::spawn(async move {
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
        tokio::spawn(async move {
            let _ = conn.await;
        });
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
