//! Journaled snapshot generation publication and crash reconciliation.

use super::*;
use crate::snowflake::generation::{GenerationSqlPlan, ReplaySource};
use crate::snowflake::state::{BatchPhase, GenerationPhase, GenerationRecord};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Serialize, Deserialize)]
pub(super) struct GenerationBinding {
    pub operation_id: String,
    pub relation_oid: u32,
    pub schema_fingerprint: String,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct SnapshotLoadSeal {
    batch_ids: Vec<String>,
    explicitly_empty: bool,
}

impl SnowflakeRuntime {
    pub(super) async fn recover_unrouted_snapshots(&self) -> Result<()> {
        let mut operations = HashSet::new();
        let mut generations = HashSet::new();
        for record in self.state.prepared_generations() {
            let record = record?;
            let id = &record.operation_id;
            if self
                .state
                .get_metadata(&snapshot_route_key(record.relation_oid))?
                .as_deref()
                == Some(id.as_bytes())
            {
                continue;
            }
            let Some(logical) = self.state.get_metadata(&snapshot_logical_key(id))? else {
                continue;
            };
            let digest = hex::encode(Sha256::digest(&logical));
            let generation = record.generation_id;
            if logical.is_empty()
                || !id
                    .strip_prefix(&format!("snap_{}_", &digest[..24]))
                    .is_some_and(|suffix| {
                        suffix
                            .parse::<u64>()
                            .is_ok_and(|n| n != 0 && n.to_string() == suffix)
                    })
                || self.state.get_metadata(&snapshot_load_key(id))?.is_some()
                || self
                    .state
                    .get_metadata(&generation_floor_key(generation))?
                    .is_some()
                || self
                    .state
                    .get_metadata(&snapshot_batches_key(id))?
                    .is_some()
                || self
                    .state
                    .metadata_references("snapshot-route", id.as_bytes())?
                || self
                    .state
                    .metadata_references("active-generation", &generation.to_le_bytes())?
                || self
                    .state
                    .metadata_references("snapshot-batch", &generation.to_le_bytes())?
            {
                continue;
            }
            if let Some(bytes) = self.state.get_metadata(&generation_index_key(generation))? {
                let binding: GenerationBinding = serde_json::from_slice(&bytes)?;
                ensure!(
                    binding.operation_id == *id
                        && binding.relation_oid == record.relation_oid
                        && binding.schema_fingerprint == record.schema_fingerprint,
                    "unrouted snapshot generation index mismatch"
                );
            }
            for pending in self.state.pending_for_relation(record.relation_oid)? {
                if pending.phase != crate::snowflake::state::PendingPhase::Retired {
                    let row: pending::PendingPayload =
                        decode_payload("pending row", &pending.row.id, &pending.row.payload)?;
                    ensure!(
                        row.captured_generation != generation,
                        "unrouted snapshot has pending visibility rows"
                    );
                }
            }
            operations.insert(record.operation_id);
            generations.insert(generation);
        }
        if operations.is_empty() {
            return Ok(());
        }
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            state.visit_pending_headers(|payload: merge_queue::PayloadHeader| {
                ensure!(
                    payload
                        .pending_generation
                        .is_none_or(|id| !generations.contains(&id))
                        && payload.snapshot.is_none_or(|s| {
                            !operations.contains(&s.operation_id)
                                && !generations.contains(&s.generation_id)
                        }),
                    "unrouted snapshot has an unapplied batch"
                );
                Ok(())
            })?;
            for id in operations {
                state.abort_generation(&id)?;
            }
            Ok(())
        })
        .await
        .context("Snowflake snapshot recovery task")?
    }

    pub fn registered_snapshot_batch_ids(&self, operation_id: &str) -> Result<Vec<String>> {
        self.state
            .generation(operation_id)?
            .context("unknown snapshot operation")?;
        let ids = self
            .state
            .get_metadata(&snapshot_batches_key(operation_id))?;
        Ok(ids
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()?
            .unwrap_or_default())
    }

    pub async fn prepare_snapshot(
        &self,
        desc: &RelDescriptor,
        snapshot_lsn: u64,
        operation_id: &str,
    ) -> Result<GenerationRecord> {
        self.lineage(desc)?;
        self.prepare_storage(desc, snapshot_lsn, operation_id).await
    }

    pub(super) async fn prepare_storage(
        &self,
        desc: &RelDescriptor,
        snapshot_lsn: u64,
        operation_id: &str,
    ) -> Result<GenerationRecord> {
        let schema = self.schema(desc)?;
        self.ensure_schema(&schema).await?;
        let lock = self.table_lock(&schema).await;
        let _guard = lock.lock().await;
        let record = self.prepare_generation_journal(&schema, snapshot_lsn, operation_id)?;
        let plan = self.generation_sql_plan(&schema, record.generation_id)?;
        let tag = self.plan_tag(&plan.base, StatementKind::Ddl);
        self.retries
            .run(Policy::Table(&schema.table), |_| {
                self.http.execute_sql(
                    &plan.create_storage_sql,
                    request_id(operation_id, "prepare-storage"),
                    tag,
                )
            })
            .await?;
        Ok(record)
    }

    fn prepare_generation_journal(
        &self,
        schema: &TableSchema,
        snapshot_lsn: u64,
        operation_id: &str,
    ) -> Result<GenerationRecord> {
        let fingerprint = schema_fingerprint(schema)?;
        let route_key = snapshot_route_key(schema.relation_oid);
        let existing = self.state.generation(operation_id)?;
        let expected = self.state.get_metadata(&route_key)?;
        if let Some(previous) = &expected {
            let prior_id = std::str::from_utf8(previous).context("snapshot route is not UTF-8")?;
            if prior_id != operation_id {
                let prior = self
                    .state
                    .generation(prior_id)?
                    .context("snapshot route has no journal")?;
                ensure!(
                    matches!(
                        prior.phase,
                        GenerationPhase::Replayed
                            | GenerationPhase::Retired
                            | GenerationPhase::Aborted
                    ),
                    "previous snapshot generation has not finished publication"
                );
                if let Some(record) = &existing {
                    ensure!(
                        record.phase == GenerationPhase::Prepared
                            && record.generation_id > prior.generation_id,
                        "older snapshot operation cannot replace the current route"
                    );
                }
            }
        }
        let record = self.state.prepare_with_route(
            operation_id,
            schema.relation_oid,
            snapshot_lsn,
            &fingerprint,
            Some((&route_key, expected.as_deref())),
        )?;
        ensure!(
            record.phase != GenerationPhase::Aborted,
            "aborted snapshot attempt cannot be prepared again"
        );
        let binding = GenerationBinding {
            operation_id: operation_id.into(),
            relation_oid: schema.relation_oid,
            schema_fingerprint: fingerprint,
        };
        self.state.put_metadata(
            &generation_index_key(record.generation_id),
            &serde_json::to_vec(&binding)?,
        )?;
        Ok(record)
    }

    /// Bind a durable outbox batch to its snapshot operation before transport.
    /// The caller must invoke this after enqueue and before remote delivery,
    /// with the payload it enqueued: reloading it would read and decode every
    /// snapshot batch a second time.
    pub(super) async fn register_snapshot_batch(
        &self,
        operation_id: &str,
        batch_id: &str,
        payload: &Payload,
    ) -> Result<()> {
        ensure!(
            self.state
                .phase(batch_id)?
                .is_some_and(|phase| phase != BatchPhase::Applied),
            "snapshot batch is not pending in durable outbox"
        );
        let lock = self.table_lock(&payload.schema).await;
        let _guard = lock.lock().await;
        let generation = self.generation_for_schema(&payload.schema, operation_id)?;
        ensure!(
            generation.phase == GenerationPhase::Prepared,
            "snapshot batch registered after load seal"
        );
        ensure!(
            self.state
                .get_metadata(&snapshot_load_key(operation_id))?
                .is_none(),
            "snapshot load is sealed"
        );
        let target = payload
            .snapshot
            .as_ref()
            .context("batch is not a snapshot batch")?;
        ensure!(
            target.operation_id == operation_id
                && target.generation_id == generation.generation_id
                && payload.schema.relation_oid == generation.relation_oid
                && payload
                    .rows
                    .iter()
                    .all(|row| row.load_generation == generation.generation_id),
            "snapshot batch does not match its generation"
        );
        self.state.put_metadata(
            &snapshot_batch_key(operation_id, batch_id),
            &generation.generation_id.to_le_bytes(),
        )?;
        crash_at!(SnapshotBound);
        let list_key = snapshot_batches_key(operation_id);
        loop {
            let old = self.state.get_metadata(&list_key)?;
            let mut ids: Vec<String> = old
                .as_deref()
                .map(serde_json::from_slice)
                .transpose()?
                .unwrap_or_default();
            if ids.iter().any(|id| id == batch_id) {
                return Ok(());
            }
            ids.push(batch_id.to_owned());
            ids.sort();
            if self.state.compare_exchange_metadata(
                &list_key,
                old.as_deref(),
                &serde_json::to_vec(&ids)?,
            )? {
                crash_at!(SnapshotRegistered);
                return Ok(());
            }
        }
    }

    /// Start a fresh physical attempt for a logical snapshot. A partially
    /// loaded generation cannot be reused after a failed COPY because the
    /// remote table may contain a strict subset of its intended rows.
    pub async fn begin_snapshot_attempt(
        &self,
        desc: &RelDescriptor,
        snapshot_lsn: u64,
        logical_id: &str,
    ) -> Result<GenerationRecord> {
        ensure!(!logical_id.is_empty(), "empty logical snapshot id");
        let schema = self.schema(desc)?;
        if let Some(route) = self
            .state
            .get_metadata(&snapshot_route_key(schema.relation_oid))?
        {
            let prior_id = std::str::from_utf8(&route)?;
            let prior = self
                .state
                .generation(prior_id)?
                .context("snapshot route journal missing")?;
            ensure!(
                prior.relation_oid == schema.relation_oid,
                "snapshot route relation changed"
            );
            if prior.schema_fingerprint != schema_fingerprint(&schema)? {
                ensure!(
                    matches!(
                        prior.phase,
                        GenerationPhase::Replayed
                            | GenerationPhase::Retired
                            | GenerationPhase::Aborted
                    ) && self.active_generation(&schema)? != 0
                        && self
                            .state
                            .get_metadata(&generation_floor_key(self.active_generation(&schema)?))?
                            .is_some(),
                    "prior snapshot schema changed without a published schema barrier"
                );
            } else {
                if self
                    .state
                    .get_metadata(&snapshot_logical_key(prior_id))?
                    .as_deref()
                    == Some(logical_id.as_bytes())
                {
                    ensure!(
                        prior.snapshot_lsn == snapshot_lsn,
                        "logical snapshot LSN changed"
                    );
                    match prior.phase {
                        GenerationPhase::Prepared => {
                            self.retries
                                .run(Policy::Table(&schema.table), |_| {
                                    self.abort_snapshot(desc, prior_id)
                                })
                                .await?;
                        }
                        GenerationPhase::Loaded
                        | GenerationPhase::Published
                        | GenerationPhase::Replayed => {
                            self.publish_snapshot(desc, prior_id).await?;
                            return self
                                .state
                                .generation(prior_id)?
                                .context("published snapshot journal missing");
                        }
                        GenerationPhase::Aborted => {}
                        GenerationPhase::Retired => bail!("logical snapshot was already retired"),
                    }
                } else {
                    ensure!(
                        matches!(
                            prior.phase,
                            GenerationPhase::Aborted
                                | GenerationPhase::Replayed
                                | GenerationPhase::Retired
                        ),
                        "another snapshot operation owns this relation"
                    );
                }
            }
        }
        let digest = hex::encode(Sha256::digest(logical_id.as_bytes()));
        // Skip ids an earlier attempt already journaled: state written before
        // attempt sequences were durable can repeat one after a restart
        let operation_id = loop {
            let sequence = self
                .state
                .allocate_durable_sequence(&format!("snapshot-attempt/{}", schema.relation_oid))?;
            let candidate = format!("snap_{}_{}", &digest[..24], sequence);
            if self.state.generation(&candidate)?.is_none() {
                break candidate;
            }
        };
        self.state
            .put_metadata(&snapshot_logical_key(&operation_id), logical_id.as_bytes())?;
        self.prepare_snapshot(desc, snapshot_lsn, &operation_id)
            .await
    }

    /// Abandon only a generation that has never been exposed by the public
    /// view. Retain its storage for explicit cleanup; never drop it here.
    pub async fn abort_snapshot(&self, desc: &RelDescriptor, operation_id: &str) -> Result<()> {
        let schema = self.schema(desc)?;
        let lock = self.table_lock(&schema).await;
        let _guard = lock.lock().await;
        let record = self.generation_for_schema(&schema, operation_id)?;
        ensure!(
            matches!(
                record.phase,
                GenerationPhase::Prepared | GenerationPhase::Loaded | GenerationPhase::Aborted
            ),
            "published snapshot generation cannot be abandoned"
        );
        ensure!(
            self.active_generation(&schema)? != record.generation_id,
            "active snapshot generation cannot be abandoned"
        );
        let plan = self.generation_sql_plan(&schema, record.generation_id)?;
        ensure!(
            self.view_comment(&schema, &plan).await?.as_deref() != Some(plan.view_marker.as_str()),
            "snapshot generation is already visible"
        );
        for id in self.state.pending_ids()? {
            let Some(batch) = self.state.get_batch(&id)? else {
                continue;
            };
            let payload: Payload = decode_payload("batch", &batch.id, &batch.payload)?;
            ensure!(
                payload
                    .snapshot
                    .as_ref()
                    .is_none_or(|target| target.operation_id != operation_id),
                "snapshot has an unapplied batch; recover it before abandonment"
            );
        }
        self.state.abort_generation(operation_id)
    }

    /// Seal the complete batch set after every batch has a Snowflake apply
    /// receipt. An empty snapshot must be asserted explicitly by the caller.
    pub async fn mark_snapshot_loaded(
        &self,
        desc: &RelDescriptor,
        operation_id: &str,
        batch_ids: &[String],
        explicitly_empty: bool,
    ) -> Result<()> {
        let schema = self.schema(desc)?;
        let lock = self.table_lock(&schema).await;
        let _guard = lock.lock().await;
        let record = self.generation_for_schema(&schema, operation_id)?;
        ensure!(
            matches!(
                record.phase,
                GenerationPhase::Prepared | GenerationPhase::Loaded
            ),
            "snapshot load cannot be sealed in this phase"
        );
        let mut expected = batch_ids.to_vec();
        expected.sort();
        expected.dedup();
        ensure!(
            expected.len() == batch_ids.len(),
            "duplicate snapshot batch id"
        );
        ensure!(
            !expected.is_empty() || explicitly_empty,
            "snapshot load requires a batch or explicit empty assertion"
        );
        ensure!(
            !explicitly_empty || expected.is_empty(),
            "nonempty snapshot cannot be marked empty"
        );
        let registered: Vec<String> = self
            .state
            .get_metadata(&snapshot_batches_key(operation_id))?
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()?
            .unwrap_or_default();
        ensure!(
            expected == registered,
            "snapshot batch set does not match durable registrations"
        );
        // Enqueue and registration are separate durable writes. A concurrent
        // producer may be between them when this load barrier is requested.
        for id in self.state.pending_ids()? {
            let Some(pending) = self.state.get_batch(&id)? else {
                continue;
            };
            let payload: Payload = decode_payload("batch", &pending.id, &pending.payload)?;
            ensure!(
                payload.snapshot.as_ref().is_none_or(|target| {
                    target.operation_id != operation_id || expected.contains(&pending.id)
                }),
                "snapshot batch was enqueued but not included in the load barrier"
            );
        }
        for id in &expected {
            ensure!(
                self.state.phase(id)? == Some(BatchPhase::Applied),
                "snapshot batch {id} lacks a verified Snowflake apply receipt"
            );
            ensure!(
                self.state
                    .get_metadata(&snapshot_batch_key(operation_id, id))?
                    .as_deref()
                    == Some(record.generation_id.to_le_bytes().as_slice()),
                "snapshot batch generation binding missing"
            );
        }
        let seal = SnapshotLoadSeal {
            batch_ids: expected,
            explicitly_empty,
        };
        self.state.put_metadata(
            &snapshot_load_key(operation_id),
            &serde_json::to_vec(&seal)?,
        )?;
        crash_at!(SnapshotSealed);
        self.state.mark_generation_loaded(operation_id)?;
        Ok(())
    }

    pub async fn publish_snapshot(&self, desc: &RelDescriptor, operation_id: &str) -> Result<()> {
        // Live rows written into the hidden generation must land first
        self.quiesce().await?;
        self.ensure_table(desc).await?;
        self.publish_loaded(desc, operation_id).await
    }

    pub(super) async fn publish_loaded(
        &self,
        desc: &RelDescriptor,
        operation_id: &str,
    ) -> Result<()> {
        self.retries
            .run(Policy::Table(&desc.rel_name.name), |_| {
                self.publish_generation(desc, operation_id)
            })
            .await
    }

    async fn publish_generation(&self, desc: &RelDescriptor, operation_id: &str) -> Result<()> {
        let schema = self.schema(desc)?;
        let lock = self.table_lock(&schema).await;
        let _guard = lock.lock().await;
        let record = self.generation_for_schema(&schema, operation_id)?;
        ensure!(
            matches!(
                record.phase,
                GenerationPhase::Loaded | GenerationPhase::Published | GenerationPhase::Replayed
            ),
            "snapshot generation is not loaded"
        );
        let seal: SnapshotLoadSeal = serde_json::from_slice(
            &self
                .state
                .get_metadata(&snapshot_load_key(operation_id))?
                .context("snapshot load seal missing")?,
        )?;
        let registered: Vec<String> = serde_json::from_slice(
            &self
                .state
                .get_metadata(&snapshot_batches_key(operation_id))?
                .unwrap_or_else(|| b"[]".to_vec()),
        )?;
        ensure!(
            seal.batch_ids == registered && (!seal.batch_ids.is_empty() || seal.explicitly_empty),
            "snapshot load seal no longer matches registered batches"
        );
        for id in &seal.batch_ids {
            ensure!(
                self.state.phase(id)? == Some(BatchPhase::Applied),
                "snapshot batch {id} is no longer applied"
            );
        }
        let plan = self.generation_sql_plan(&schema, record.generation_id)?;
        ensure!(
            self.storage_exists(&plan).await?,
            "snapshot generation storage is missing"
        );
        let active = self.active_generation(&schema)?;
        let view = self.view_comment(&schema, &plan).await?;
        if view.as_deref() != Some(&plan.view_marker) {
            ensure!(
                active != record.generation_id,
                "active pointer advanced but public view did not"
            );
            ensure!(
                record.phase == GenerationPhase::Loaded,
                "published generation view marker missing"
            );
            self.ensure_expected_old_view(&schema, active, view.as_deref())?;
            let old = (active != 0)
                .then(|| self.generation_sql_plan(&schema, active))
                .transpose()?;
            let source = old
                .as_ref()
                .map(ReplaySource::Generation)
                .unwrap_or(ReplaySource::Base);
            let sql = if let Some(marker) = self
                .state
                .get_metadata(&truncate_generation_key(operation_id))?
            {
                ensure!(
                    marker == record.snapshot_lsn.to_le_bytes(),
                    "truncate cutoff changed"
                );
                plan.replay_live_after_record_lsn_sql(source, record.snapshot_lsn)
            } else {
                plan.replay_live_sql(source, record.snapshot_lsn)
            }
            .map_err(anyhow::Error::msg)?;
            let tag = self.plan_tag(&plan.base, StatementKind::Merge);
            self.http
                .execute_sql(&sql, request_id(operation_id, "replay-live"), tag)
                .await?;
            crash_at!(LiveReplayed);
            self.switch_view(operation_id, &schema, &plan).await?;
        }
        self.finish_publication(&schema, operation_id, active, &record, &plan)
    }

    pub fn active_generation(&self, schema: &TableSchema) -> Result<u64> {
        let key = active_key(schema);
        let Some(bytes) = self.state.get_metadata(&key)? else {
            return Ok(0);
        };
        ensure!(bytes.len() == 8, "active generation pointer is corrupt");
        Ok(u64::from_le_bytes(bytes.as_slice().try_into()?))
    }

    /// Resolve the physical table used by live WAL. The caller holds the
    /// table lock; this reconciles a crash after view switch but before CAS.
    pub async fn active_plan(&self, schema: &TableSchema) -> Result<TableSqlPlan> {
        let mut active = self.active_generation(schema)?;
        if let Some(route) = self
            .state
            .get_metadata(&snapshot_route_key(schema.relation_oid))?
        {
            let operation_id = std::str::from_utf8(&route)?;
            let record = self
                .state
                .generation(operation_id)?
                .context("snapshot route journal missing")?;
            if record.schema_fingerprint != schema_fingerprint(schema)? {
                ensure!(
                    active != 0
                        && self
                            .state
                            .get_metadata(&generation_floor_key(active))?
                            .is_some(),
                    "snapshot route schema differs without a published schema generation"
                );
            } else {
                if matches!(
                    record.phase,
                    GenerationPhase::Loaded | GenerationPhase::Published
                ) || (record.phase == GenerationPhase::Replayed
                    && record.generation_id != active)
                {
                    let plan = self.generation_sql_plan(schema, record.generation_id)?;
                    if self.view_comment(schema, &plan).await?.as_deref() == Some(&plan.view_marker)
                    {
                        ensure!(
                            self.storage_exists(&plan).await?,
                            "published generation storage missing"
                        );
                        self.finish_publication(schema, operation_id, active, &record, &plan)?;
                        active = record.generation_id;
                    }
                }
            }
        }
        if active == 0 {
            return TableSqlPlan::new(schema, &self.config.internal_schema)
                .map_err(anyhow::Error::msg);
        }
        let mut plan = self.generation_plan(schema, active)?;
        let binding: GenerationBinding = serde_json::from_slice(
            &self
                .state
                .get_metadata(&generation_index_key(active))?
                .context("active generation index missing")?,
        )?;
        let record = self
            .state
            .generation(&binding.operation_id)?
            .context("active generation journal missing")?;
        if let Some(floor) = self.state.get_metadata(&generation_floor_key(active))? {
            let floor: GenerationFloor = serde_json::from_slice(&floor)?;
            plan.min_commit_lsn = floor.min_commit_lsn;
            plan.min_record_lsn = floor.min_record_lsn;
        } else if self
            .state
            .get_metadata(&truncate_generation_key(&binding.operation_id))?
            .is_some()
        {
            plan.min_record_lsn = Some(record.snapshot_lsn);
        } else {
            plan.min_commit_lsn = Some(record.snapshot_lsn);
        }
        Ok(plan)
    }

    pub fn generation_plan(
        &self,
        schema: &TableSchema,
        generation_id: u64,
    ) -> Result<TableSqlPlan> {
        let bytes = self
            .state
            .get_metadata(&generation_index_key(generation_id))?
            .context("unknown snapshot generation")?;
        let binding: GenerationBinding = serde_json::from_slice(&bytes)?;
        ensure!(
            binding.relation_oid == schema.relation_oid
                && binding.schema_fingerprint == schema_fingerprint(schema)?,
            "snapshot generation belongs to another schema"
        );
        let record = self
            .state
            .generation(&binding.operation_id)?
            .context("generation journal missing")?;
        ensure!(
            record.generation_id == generation_id,
            "generation index mismatches journal"
        );
        ensure!(
            record.phase != GenerationPhase::Aborted,
            "snapshot generation was abandoned"
        );
        let mut plan =
            TableSqlPlan::new(schema, &self.config.internal_schema).map_err(anyhow::Error::msg)?;
        plan.state_table = self
            .generation_sql_plan(schema, generation_id)?
            .storage_table;
        Ok(plan)
    }

    pub fn publication_view(&self, schema: &TableSchema) -> Result<String> {
        let active = self.active_generation(schema)?;
        if active == 0 {
            let plan = TableSqlPlan::new(schema, &self.config.internal_schema)
                .map_err(anyhow::Error::msg)?;
            let owner = base_view_marker(&self.source_identity, schema);
            let view = plan.view_sql.replacen(
                " COPY GRANTS AS SELECT",
                &format!(
                    " COPY GRANTS COMMENT = {} AS SELECT",
                    super::super::sql::quote_literal(&owner)
                ),
                1,
            );
            ensure!(
                view != plan.view_sql,
                "base view ownership marker was not added"
            );
            return Ok(view);
        }
        Ok(self.generation_sql_plan(schema, active)?.view_switch_sql)
    }

    fn generation_for_schema(
        &self,
        schema: &TableSchema,
        operation_id: &str,
    ) -> Result<GenerationRecord> {
        let record = self
            .state
            .generation(operation_id)?
            .context("unknown snapshot operation")?;
        ensure!(
            record.relation_oid == schema.relation_oid
                && record.schema_fingerprint == schema_fingerprint(schema)?,
            "snapshot operation belongs to another schema"
        );
        ensure!(
            self.state
                .get_metadata(&snapshot_route_key(schema.relation_oid))?
                .as_deref()
                == Some(operation_id.as_bytes()),
            "snapshot operation is not the current route"
        );
        Ok(record)
    }

    fn generation_sql_plan(
        &self,
        schema: &TableSchema,
        generation_id: u64,
    ) -> Result<GenerationSqlPlan> {
        GenerationSqlPlan::new(
            schema,
            &self.config.internal_schema,
            generation_id,
            &self.source_identity,
        )
        .map_err(anyhow::Error::msg)
    }

    fn ensure_expected_old_view(
        &self,
        schema: &TableSchema,
        active: u64,
        current: Option<&str>,
    ) -> Result<()> {
        if active == 0 && current.is_none() {
            ensure!(
                self.state
                    .get_metadata(&format!("publication-pending/{}", schema.relation_oid))?
                    .is_some(),
                "initial public view is missing without a publication barrier"
            );
            return Ok(());
        }
        let expected = if active == 0 {
            base_view_marker(&self.source_identity, schema)
        } else {
            self.generation_sql_plan(schema, active)?.view_marker
        };
        ensure!(
            current == Some(expected.as_str()),
            "public view has an unexpected owner or generation"
        );
        Ok(())
    }

    async fn switch_view(
        &self,
        operation_id: &str,
        schema: &TableSchema,
        plan: &GenerationSqlPlan,
    ) -> Result<()> {
        let tag = self.plan_tag(&plan.base, StatementKind::Ddl);
        if let Err(error) = self
            .http
            .execute_sql(
                &plan.view_switch_sql,
                request_id(operation_id, "switch-view"),
                tag,
            )
            .await
            && self.view_comment(schema, plan).await?.as_deref() != Some(plan.view_marker.as_str())
        {
            return Err(error.context("Snowflake view publication failed or outcome is ambiguous"));
        }
        crash_at!(ViewSwitched);
        ensure!(
            self.view_comment(schema, plan).await?.as_deref() == Some(plan.view_marker.as_str()),
            "Snowflake view marker missing after publication"
        );
        Ok(())
    }

    /// Caller holds the table lock and has already observed the generation
    /// storage and the public view marker under it, so no remote recheck.
    fn finish_publication(
        &self,
        schema: &TableSchema,
        operation_id: &str,
        old_active: u64,
        record: &GenerationRecord,
        plan: &GenerationSqlPlan,
    ) -> Result<()> {
        self.record_published_view(schema, &plan.view_switch_sql)?;
        let key = active_key(schema);
        let previous = if old_active == 0 {
            None
        } else {
            Some(old_active.to_le_bytes())
        };
        if old_active != record.generation_id {
            let changed = self.state.compare_exchange_metadata(
                &key,
                previous.as_ref().map(|v| v.as_slice()),
                &record.generation_id.to_le_bytes(),
            )?;
            if !changed {
                ensure!(
                    self.active_generation(schema)? == record.generation_id,
                    "active generation changed during publication"
                );
            }
            crash_at!(PointerAdvanced);
        }
        if record.phase == GenerationPhase::Loaded {
            self.state.mark_generation_published(operation_id)?;
        }
        if record.phase != GenerationPhase::Replayed {
            self.state.mark_generation_replayed(operation_id)?;
        }
        Ok(())
    }

    pub(super) async fn view_comment(
        &self,
        schema: &TableSchema,
        _plan: &GenerationSqlPlan,
    ) -> Result<Option<String>> {
        let tag = QueryTag {
            tenant: self.tenant(),
            schema: Some(&schema.database),
            table: Some(&schema.table),
            kind: StatementKind::Verify,
        };
        let result = self
            .http
            .execute_sql_once(
                &format!(
                    "SHOW VIEWS LIKE {} IN SCHEMA {}",
                    super::super::sql::quote_literal(&schema.table),
                    super::super::sql::quote_ident(&schema.database).map_err(anyhow::Error::msg)?
                ),
                tag,
            )
            .await?;
        let names = result_column(&result.row_type, "name")?;
        let comments = result_column(&result.row_type, "comment")?;
        let mut found = None;
        for row in &result.rows {
            if row.get(names).and_then(serde_json::Value::as_str) == Some(schema.table.as_str()) {
                ensure!(found.is_none(), "duplicate public view result");
                found = Some(
                    row.get(comments)
                        .and_then(serde_json::Value::as_str)
                        .context("public view comment missing")?
                        .to_owned(),
                );
            }
        }
        Ok(found)
    }

    pub(super) async fn storage_exists(&self, plan: &GenerationSqlPlan) -> Result<bool> {
        let tag = self.plan_tag(&plan.base, StatementKind::Verify);
        let result = self
            .http
            .execute_sql_once(&plan.show_storage_sql, tag)
            .await?;
        let names = result_column(&result.row_type, "name")?;
        let expected = plan
            .storage_table
            .rsplit_once('.')
            .context("invalid generation storage name")?
            .1
            .trim_matches('"');
        Ok(result
            .rows
            .iter()
            .any(|row| row.get(names).and_then(serde_json::Value::as_str) == Some(expected)))
    }
}

pub(super) fn schema_fingerprint(schema: &TableSchema) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(schema)?)))
}
pub(super) fn active_key(schema: &TableSchema) -> String {
    format!("active-generation/{}", table_key(schema))
}
fn snapshot_route_key(oid: u32) -> String {
    format!("snapshot-route/{oid}")
}
pub(super) fn generation_index_key(id: u64) -> String {
    format!("generation-index/{id}")
}
fn snapshot_batch_key(operation_id: &str, batch_id: &str) -> String {
    format!("snapshot-batch/{operation_id}/{batch_id}")
}
fn snapshot_batches_key(operation_id: &str) -> String {
    format!("snapshot-batches/{operation_id}")
}
fn snapshot_load_key(operation_id: &str) -> String {
    format!("snapshot-load/{operation_id}")
}
fn snapshot_logical_key(operation_id: &str) -> String {
    format!("snapshot-logical/{operation_id}")
}
fn truncate_generation_key(operation_id: &str) -> String {
    format!("truncate-generation/{operation_id}")
}
pub(super) fn generation_floor_key(id: u64) -> String {
    format!("generation-floor/{id}")
}

fn base_view_marker(source_identity: &str, schema: &TableSchema) -> String {
    format!(
        "walshadow:source:{source_identity}:table:{}",
        table_key(schema)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snowflake::{
        state::StateIdentity,
        types::{SnowflakeColumn, SnowflakeType},
    };
    use serde_json::json;

    fn legacy_attempt(
        runtime: &SnowflakeRuntime,
        schema: &TableSchema,
        sequence: u64,
    ) -> Result<GenerationRecord> {
        let digest = hex::encode(Sha256::digest("backup"));
        let id = format!("snap_{}_{sequence}", &digest[..24]);
        runtime
            .state
            .put_metadata(&snapshot_logical_key(&id), b"backup")?;
        runtime.state.prepare_generation(
            &id,
            schema.relation_oid,
            100,
            &schema_fingerprint(schema)?,
        )
    }

    #[tokio::test]
    async fn reopen_abandons_only_unrouted_snapshot_attempts_and_unblocks_maintenance() -> Result<()>
    {
        use super::super::tests::statement;
        use crate::snowflake::test_support::{attr, desc};
        let dir = tempfile::tempdir()?;
        let (runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let mut id = attr(1, "id", 23);
        id.not_null = true;
        let desc = desc("records", vec![id], Some(vec![1]));
        let schema = runtime.schema(&desc)?;
        let orphan = legacy_attempt(&runtime, &schema, 1)?;
        assert!(runtime.state.generation_loading()?);
        let plan = runtime.generation_sql_plan(&schema, 2)?;
        let storage = plan
            .storage_table
            .rsplit_once('.')
            .unwrap()
            .1
            .trim_matches('"');
        let empty = statement(&["NAME", "COMMENT"], json!([]));
        let found = statement(&["NAME"], json!([[storage]]));
        let visible = statement(
            &["NAME", "COMMENT"],
            json!([[schema.table, plan.view_marker]]),
        );
        drop(runtime);

        let (runtime, requests) = SnowflakeRuntime::for_test(
            dir.path(),
            [empty, found, empty, empty, empty, visible]
                .map(|body| (200, body))
                .to_vec(),
        )
        .await;
        let runtime = Arc::new(runtime);
        runtime.recover_schema_changes().await?;
        runtime.defer_publication(&desc)?;
        runtime
            .ready
            .lock()
            .await
            .insert(table_key(&schema), serde_json::to_vec(&schema)?);
        let fresh = runtime.begin_snapshot_attempt(&desc, 100, "backup").await?;
        assert_eq!(
            fresh.operation_id,
            format!("snap_{}_2", &hex::encode(Sha256::digest("backup"))[..24])
        );
        assert!(runtime.state.generation_loading()?);
        runtime
            .mark_snapshot_loaded(&desc, &fresh.operation_id, &[], true)
            .await?;
        runtime.publish_snapshot(&desc, &fresh.operation_id).await?;
        assert_eq!(runtime.active_generation(&schema)?, fresh.generation_id);
        assert_eq!(
            runtime
                .state
                .generation(&fresh.operation_id)?
                .unwrap()
                .phase,
            GenerationPhase::Replayed
        );
        assert!(!runtime.state.generation_loading()?);
        assert_eq!(
            runtime
                .state
                .generation(&orphan.operation_id)?
                .unwrap()
                .phase,
            GenerationPhase::Aborted
        );
        let batch = DurableBatch {
            id: "applied".into(),
            channel: "live".into(),
            sequence: 1,
            expected_rows: 1,
            payload: vec![1],
        };
        runtime.state.enqueue(&batch)?;
        runtime.state.mark_verified(&batch.id)?;
        runtime.state.mark_applied(&batch.id)?;
        runtime.maintain(100).await?;
        assert_eq!(runtime.state.phase(&batch.id)?, Some(BatchPhase::Applied));
        runtime.maintain(100).await?;
        assert_eq!(runtime.state.phase(&batch.id)?, None);
        assert_eq!(requests.await?.len(), 6);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_preserves_prepared_operations_with_durable_references() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let schema = crate::snowflake::stage::tests::schema();
        let state = &runtime.state;
        let routed = legacy_attempt(&runtime, &schema, 1)?;
        state.put_metadata(
            &snapshot_route_key(schema.relation_oid),
            routed.operation_id.as_bytes(),
        )?;
        let visible = legacy_attempt(&runtime, &schema, 2)?;
        state.put_metadata(&active_key(&schema), &visible.generation_id.to_le_bytes())?;
        let sealed = legacy_attempt(&runtime, &schema, 3)?;
        state.put_metadata(&snapshot_load_key(&sealed.operation_id), b"sealed")?;
        let bound = legacy_attempt(&runtime, &schema, 4)?;
        state.put_metadata(
            &snapshot_batch_key(&bound.operation_id, "batch"),
            &bound.generation_id.to_le_bytes(),
        )?;
        let registered = legacy_attempt(&runtime, &schema, 5)?;
        state.put_metadata(
            &snapshot_batches_key(&registered.operation_id),
            br#"["batch"]"#,
        )?;
        let other = state.prepare_generation("schema_7", 7, 200, "schema")?;
        let unknown = legacy_attempt(&runtime, &schema, 0)?;
        let alias = legacy_attempt(&runtime, &schema, 8)?;
        state.put_metadata(&snapshot_route_key(99), alias.operation_id.as_bytes())?;
        let projected = legacy_attempt(&runtime, &schema, 9)?;
        state.put_metadata(&generation_floor_key(projected.generation_id), b"{}")?;
        let orphan = legacy_attempt(&runtime, &schema, 6)?;
        let binding = serde_json::to_vec(&GenerationBinding {
            operation_id: orphan.operation_id.clone(),
            relation_oid: schema.relation_oid,
            schema_fingerprint: orphan.schema_fingerprint.clone(),
        })?;
        state.put_metadata(&generation_index_key(orphan.generation_id), &binding)?;
        runtime.recover_unrouted_snapshots().await?;
        for record in [
            routed, visible, sealed, bound, registered, other, unknown, alias, projected,
        ] {
            assert_eq!(state.generation(&record.operation_id)?.unwrap(), record);
        }
        assert_eq!(
            state.generation(&orphan.operation_id)?.unwrap().phase,
            GenerationPhase::Aborted
        );
        let conflicting = legacy_attempt(&runtime, &schema, 7)?;
        state.put_metadata(&generation_index_key(conflicting.generation_id), &binding)?;
        let error = runtime.recover_unrouted_snapshots().await.unwrap_err();
        assert!(error.to_string().contains("generation index mismatch"));
        assert_eq!(
            state.generation(&conflicting.operation_id)?.unwrap(),
            conflicting
        );
        Ok(())
    }

    #[tokio::test]
    async fn recovery_checks_all_orphans_before_aborting_any() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let schema = crate::snowflake::stage::tests::schema();
        let first = legacy_attempt(&runtime, &schema, 1)?;
        let second = legacy_attempt(&runtime, &schema, 2)?;
        let state = &runtime.state;
        for (sequence, generation) in [(1, 99), (2, second.generation_id)] {
            let batch = DurableBatch {
                id: format!("pending_{sequence}"),
                channel: "pending".into(),
                sequence,
                expected_rows: 1,
                payload: serde_json::to_vec(&Payload {
                    schema: schema.clone(),
                    rows: vec![crate::snowflake::stage::tests::row()],
                    snapshot: None,
                    pending_generation: Some(generation),
                })?,
            };
            state.enqueue(&batch)?;
            state.mark_verified(&batch.id)?;
        }
        let error = runtime.recover_unrouted_snapshots().await.unwrap_err();
        assert!(error.to_string().contains("unapplied batch"));
        for record in [&first, &second] {
            assert_eq!(
                state.generation(&record.operation_id)?.as_ref(),
                Some(record)
            );
        }
        state.mark_applied("pending_2")?;
        runtime.recover_unrouted_snapshots().await?;
        assert!(!state.generation_loading()?);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_does_not_abandon_snapshots_with_unapplied_or_pending_rows() -> Result<()> {
        use crate::snowflake::stage::tests::{row, schema};
        let dir = tempfile::tempdir()?;
        let (runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let record = legacy_attempt(&runtime, &schema(), 1)?;
        let generation_id = record.generation_id;
        let mut row = row();
        row.source_identity.clone_from(&runtime.source_identity);
        let batch = DurableBatch {
            id: "unapplied".into(),
            channel: "snapshot".into(),
            sequence: 1,
            expected_rows: 1,
            payload: serde_json::to_vec(&Payload {
                schema: schema(),
                rows: vec![row.clone()],
                snapshot: Some(SnapshotTarget {
                    operation_id: record.operation_id.clone(),
                    generation_id,
                }),
                pending_generation: None,
            })?,
        };
        runtime.state.enqueue(&batch)?;
        let tenant = crate::budget::TenantOutput::new(MemoryBudget::cluster(8192));
        let output = runtime.output_budget(&tenant, Arc::default());
        let error = runtime.recover_schema_changes().await.unwrap_err();
        assert_eq!(output.peak_bytes(), 0);
        assert!(error.to_string().contains("unapplied batch"));
        runtime.state.mark_verified(&batch.id)?;
        runtime.state.mark_applied(&batch.id)?;
        let mut unrelated = row.clone();
        unrelated.event_id = "other".into();
        for (row, xid, captured) in [(row, 10, generation_id), (unrelated, 11, 0)] {
            let id = row.event_id.clone();
            runtime.capture_pending("public", "records", schema(), row, id, xid, 0, captured)?;
        }
        let error = runtime.recover_unrouted_snapshots().await.unwrap_err();
        assert!(error.to_string().contains("pending visibility rows"));
        assert_eq!(
            runtime.state.generation(&record.operation_id)?.unwrap(),
            record
        );
        let settled = runtime
            .settle_pending_relation(record.relation_oid, &[], &[10])
            .await?;
        assert_eq!(settled, 1);
        runtime.recover_unrouted_snapshots().await?;
        assert_eq!(
            runtime
                .state
                .generation(&record.operation_id)?
                .unwrap()
                .phase,
            GenerationPhase::Aborted
        );
        assert_eq!(runtime.pending_manifests()?[0].xids, [11]);
        Ok(())
    }

    #[tokio::test]
    async fn active_pointer_and_aborted_generation_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let config: SnowflakeConfig = serde_json::from_value(json!({
            "account_url":"https://test.snowflakecomputing.com", "user":"USER", "role":"ROLE", "warehouse":"WH", "database":"DB",
            "auth":{"method":"oauth","token_file":"unused"},
            "state":{"directory":dir.path(),"max_bytes":1_000_000},
            "stage":{"bucket":"test","region":"us-east-1","prefix":"test/","name":"DB.INTERNAL.STAGE"}
        })).unwrap();
        let state = Arc::new(
            StateStore::open(
                dir.path(),
                StateIdentity {
                    source_system_id: 1,
                    destination_fingerprint: "test".into(),
                },
                1_000_000,
            )
            .unwrap(),
        );
        let runtime = SnowflakeRuntime {
            http: SnowflakeHttp::new(config.http_config().unwrap()).unwrap(),
            config,
            retries: Arc::new(Retries::new("acme", state.delivery.clone())),
            state,
            source_identity: "1".into(),
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            recovered: Default::default(),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            in_flight: Semaphore::new(1),
            merge_in_flight: Semaphore::new(1),
            merge_notifies: Mutex::new(HashMap::new()),
            appliers: std::sync::OnceLock::new(),
            output: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        };
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            relation_oid: 1,
            key_indexes: vec![0],
            columns: vec![SnowflakeColumn {
                attnum: 1,
                source_name: "id".into(),
                name: "id".into(),
                type_oid: 23,
                data_type: SnowflakeType::Number {
                    precision: 10,
                    scale: 0,
                },
                not_null: true,
            }],
        };
        assert_eq!(runtime.active_generation(&schema).unwrap(), 0);
        assert!(
            runtime
                .state
                .compare_exchange_metadata(&active_key(&schema), None, &1u64.to_le_bytes())
                .unwrap()
        );
        assert_eq!(runtime.active_generation(&schema).unwrap(), 1);
        let fingerprint = schema_fingerprint(&schema).unwrap();
        let record = runtime
            .state
            .prepare_generation("attempt_1", 1, 10, &fingerprint)
            .unwrap();
        runtime
            .state
            .put_metadata(
                &generation_index_key(record.generation_id),
                &serde_json::to_vec(&GenerationBinding {
                    operation_id: record.operation_id.clone(),
                    relation_oid: 1,
                    schema_fingerprint: fingerprint,
                })
                .unwrap(),
            )
            .unwrap();
        assert!(
            runtime
                .generation_plan(&schema, record.generation_id)
                .is_ok()
        );
        runtime
            .state
            .abort_generation(&record.operation_id)
            .unwrap();
        assert!(
            runtime
                .generation_plan(&schema, record.generation_id)
                .is_err()
        );
        let fingerprint = schema_fingerprint(&schema).unwrap();
        let interrupted = runtime
            .state
            .prepare_generation("attempt_2", 1, 20, &fingerprint)
            .unwrap();
        let resumed = runtime
            .prepare_generation_journal(&schema, 20, "attempt_2")
            .unwrap();
        assert_eq!(interrupted.generation_id, resumed.generation_id);
        assert_eq!(
            runtime
                .state
                .get_metadata(&snapshot_route_key(1))
                .unwrap()
                .as_deref(),
            Some(b"attempt_2".as_slice())
        );
        runtime.state.mark_generation_loaded("attempt_2").unwrap();
        runtime
            .state
            .mark_generation_published("attempt_2")
            .unwrap();
        runtime.state.mark_generation_replayed("attempt_2").unwrap();
        let next = runtime
            .state
            .prepare_generation("attempt_3", 1, 30, &fingerprint)
            .unwrap();
        assert_eq!(
            runtime
                .prepare_generation_journal(&schema, 30, "attempt_3")
                .unwrap()
                .generation_id,
            next.generation_id
        );
        assert!(
            runtime
                .prepare_generation_journal(&schema, 20, "attempt_2")
                .is_err()
        );
    }

    #[tokio::test]
    async fn interrupted_copy_retries_abandonment_before_allocating_a_new_generation() -> Result<()>
    {
        use crate::snowflake::runtime::tests::SETUP;
        use crate::snowflake::test_support::{attr, desc};

        let dir = tempfile::tempdir()?;
        let (runtime, requests) = SnowflakeRuntime::for_test(
            dir.path(),
            vec![
                (200, SETUP),
                (503, "unavailable"),
                (200, SETUP),
                (200, SETUP),
                (403, "forbidden"),
            ],
        )
        .await;
        let mut id = attr(1, "id", 23);
        id.not_null = true;
        let table = desc("orders", vec![id], Some(vec![1]));
        let schema = runtime.schema(&table)?;
        runtime.defer_publication(&table)?;
        runtime
            .ready
            .lock()
            .await
            .insert(table_key(&schema), serde_json::to_vec(&schema)?);
        let first = runtime.begin_snapshot_attempt(&table, 42, "load").await?;
        let wait = Duration::from_secs(5);
        let next = tokio::time::timeout(wait, runtime.begin_snapshot_attempt(&table, 42, "load"))
            .await??;
        assert_eq!(runtime.retry_status().borrow().retries, 1);
        assert_eq!(runtime.retry_status().borrow().transient, 0);
        assert_eq!(
            runtime
                .state
                .generation(&first.operation_id)?
                .unwrap()
                .phase,
            GenerationPhase::Aborted
        );
        assert_eq!(next.phase, GenerationPhase::Prepared);
        assert_ne!(first.generation_id, next.generation_id);
        let error = tokio::time::timeout(wait, runtime.begin_snapshot_attempt(&table, 42, "load"))
            .await?
            .unwrap_err();
        assert!(error.to_string().contains("403"));
        assert_eq!(runtime.retry_status().borrow().retries, 1);
        assert_eq!(
            runtime.state.generation(&next.operation_id)?.unwrap().phase,
            GenerationPhase::Prepared
        );
        assert_eq!(runtime.active_generation(&schema)?, 0);
        let requests = tokio::time::timeout(wait, requests).await??;
        assert_eq!(
            requests
                .iter()
                .map(|r| r.contains("SHOW VIEWS"))
                .collect::<Vec<_>>(),
            [false, true, true, false, true]
        );
        Ok(())
    }

    #[tokio::test]
    async fn retry_after_view_publication_verifies_the_same_generation() -> Result<()> {
        use crate::snowflake::runtime::tests::SETUP;
        use crate::snowflake::test_support::{attr, desc};

        let dir = tempfile::tempdir()?;
        let (runtime, _requests) = SnowflakeRuntime::for_test(dir.path(), vec![(200, SETUP)]).await;
        let mut id = attr(1, "id", 23);
        id.not_null = true;
        let table = desc("orders", vec![id], Some(vec![1]));
        let schema = runtime.schema(&table)?;
        runtime.defer_publication(&table)?;
        runtime
            .ready
            .lock()
            .await
            .insert(table_key(&schema), serde_json::to_vec(&schema)?);
        let first = runtime.begin_snapshot_attempt(&table, 42, "load").await?;
        runtime
            .mark_snapshot_loaded(&table, &first.operation_id, &[], true)
            .await?;
        let plan = runtime.generation_sql_plan(&schema, first.generation_id)?;
        let storage = plan
            .storage_table
            .rsplit_once('.')
            .unwrap()
            .1
            .trim_matches('"');
        let mut reply: serde_json::Value = serde_json::from_str(SETUP)?;
        let empty = json!([]);
        let stored = json!([[storage]]);
        let published = json!([[schema.table, plan.view_marker]]);
        let replies = [
            &stored, &empty, &empty, &empty, &published, &stored, &published, &stored, &empty,
        ]
        .into_iter()
        .map(|rows| {
            reply["data"] = rows.clone();
            (200, serde_json::to_vec(&reply).unwrap())
        })
        .collect();
        let (url, requests) = crate::snowflake::http::tests::server_bytes(replies).await;
        runtime.http.edit_config(|c| c.account_url = url);
        runtime
            .publish_snapshot(&table, &first.operation_id)
            .await?;
        let replayed = runtime.begin_snapshot_attempt(&table, 42, "load").await?;
        assert_eq!(replayed.operation_id, first.operation_id);
        assert_eq!(replayed.phase, GenerationPhase::Replayed);
        assert_eq!(runtime.active_generation(&schema)?, first.generation_id);
        let error = runtime
            .begin_snapshot_attempt(&table, 42, "load")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("active pointer advanced"));
        let requests = tokio::time::timeout(Duration::from_secs(5), requests).await??;
        assert_eq!(
            requests.iter().filter(|r| r.contains("MERGE INTO")).count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.contains("CREATE OR REPLACE VIEW"))
                .count(),
            1
        );
        Ok(())
    }
}
