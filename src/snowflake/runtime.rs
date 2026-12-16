//! Durable delivery coordinator. A source row is acknowledged only after a
//! verified, transactional current-state apply receipt exists in Snowflake.
use super::{
    http::{ChannelRef, HttpConfig, QueryTag, SnowflakeHttp, StatementKind},
    slot::RuntimeSlot,
    sql::{TableSqlPlan, quote_ident, quote_qualified_ident},
    stage::{self, StageWriter},
    state::{DurableBatch, StateIdentity, StateStore, decode_payload},
    types::{SnowflakeRow, TableSchema},
};
use crate::{
    emit::route::RouteSnapshot,
    schema::{RelDescriptor, RelName, SchemaEvent},
    snowflake::config::{LandingTables, SnowflakeConfig},
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Notify, OnceCell, Semaphore};
use uuid::Uuid;
mod lifecycle;
mod merge_queue;
mod pending;
use merge_queue::SnapshotTarget;
mod publication;
mod schema_changes;

#[derive(Serialize, Deserialize)]
struct Payload {
    schema: TableSchema,
    rows: Vec<SnowflakeRow>,
    #[serde(default)]
    snapshot: Option<SnapshotTarget>,
    #[serde(default)]
    pending_generation: Option<u64>,
}

pub struct SnowflakeRuntime {
    pub config: SnowflakeConfig,
    pub state: Arc<StateStore>,
    pub source_identity: String,
    tenant: String,
    http: SnowflakeHttp,
    stage: OnceCell<StageWriter>,
    tables: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Per Named Channel lock, holding the continuation token of the last
    /// append this process made while every earlier append on it committed
    channels: Mutex<HashMap<String, Arc<Mutex<Option<String>>>>>,
    ready: Mutex<HashMap<String, Vec<u8>>>,
    /// Idempotent DDL shared by many tables (schemas, receipts), run once.
    shared_ddl: Mutex<std::collections::HashSet<String>>,
    in_flight: Semaphore,
    merge_in_flight: Semaphore,
    merge_notifies: Mutex<HashMap<String, Arc<Notify>>>,
    /// `ack_after = "outbox"`: ids of enqueued live batches for the applier
    /// pool, which reloads each payload from disk
    appliers: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<String>>,
    /// Enqueued live batches the appliers have not finished
    outstanding: std::sync::atomic::AtomicU64,
    applied: Notify,
    /// First non-transient apply failure; delivery stops on it
    apply_failed: std::sync::OnceLock<String>,
    /// (landing, receipts, schema, table) applied into since the last cleanup
    landed: std::sync::Mutex<std::collections::HashSet<(String, String, String, String)>>,
    last_cleanup: std::sync::Mutex<Option<std::time::Instant>>,
}

impl std::fmt::Debug for SnowflakeRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnowflakeRuntime")
            .field("source_identity", &self.source_identity)
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl RuntimeSlot {
    pub fn of(runtime: Arc<SnowflakeRuntime>) -> Self {
        Self(Some(runtime))
    }

    pub fn get(&self) -> Option<Arc<SnowflakeRuntime>> {
        let runtime = self.0.clone()?;
        Some(
            runtime
                .downcast()
                .expect("only RuntimeSlot::of fills a slot"),
        )
    }
}

impl SnowflakeRuntime {
    pub async fn open(
        config: SnowflakeConfig,
        source_system_id: u64,
        source_database: &str,
        tenant: &str,
    ) -> Result<Arc<Self>> {
        ensure!(
            !source_database.is_empty(),
            "Snowflake replication requires an explicit source database"
        );
        let database = source_database.to_owned();
        let (config, state) = tokio::task::spawn_blocking(move || -> Result<_> {
            config.validate()?;
            let state = StateStore::open_with_legacy(
                &config.state.directory,
                StateIdentity {
                    source_system_id,
                    destination_fingerprint: config.fingerprint(),
                },
                config.state.max_bytes,
                &config.legacy_fingerprints(),
                Some(&database),
            )?;
            Ok((config, Arc::new(state)))
        })
        .await??;
        let http = SnowflakeHttp::new(config.http_config()?)?;
        let runtime = Arc::new(Self {
            in_flight: Semaphore::new(config.max_in_flight),
            merge_in_flight: Semaphore::new(config.merge_concurrency),
            merge_notifies: Mutex::new(HashMap::new()),
            config,
            state,
            source_identity: format!("{source_system_id}:{source_database}"),
            tenant: tenant.to_owned(),
            http,
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            appliers: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            apply_failed: std::sync::OnceLock::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        });
        runtime.preflight().await?;
        runtime.recover_schema_changes().await?;
        runtime.recover().await?;
        if runtime.config.ack_after == crate::snowflake::config::AckAfter::Outbox {
            runtime.spawn_appliers();
        }
        Ok(runtime)
    }

    /// Apply a reloaded `[snowflake]` table. Role, warehouse, user and
    /// credential files swap into the transport; batch and flush sizes flow
    /// through the emitter config. What durable state is bound to (account,
    /// database, schemas, stage, mapping) and sized resources (channels,
    /// in-flight and merge pools, state directory and budget) are refused
    pub fn update_settings(&self, next: &SnowflakeConfig) -> Result<()> {
        next.validate()?;
        self.apply_validated_settings(next)
    }

    pub(crate) fn apply_validated_settings(&self, next: &SnowflakeConfig) -> Result<()> {
        ensure!(
            next.fingerprint() == self.config.fingerprint(),
            "Snowflake account, database, internal schema, stage (including run_prefix), schema mapping and \
             primary_role_only are bound to durable state. Detach and re-attach the tenant to change them"
        );
        let current = &self.config;
        let reloadable = next.channels_per_table == current.channels_per_table
            && next.max_in_flight == current.max_in_flight
            && next.merge_concurrency == current.merge_concurrency
            && next.metadata_concurrency == current.metadata_concurrency
            && next.state == current.state
            && next.merge_interval_ms == current.merge_interval_ms
            && next.ack_after == current.ack_after
            && next.landing_tables == current.landing_tables;
        let next = next.http_config()?;
        if reloadable {
            return self.http.update_config(next);
        }
        let live = self.http.cfg();
        if next.credential_dir != live.credential_dir
            || next.allowed_host_suffixes != live.allowed_host_suffixes
        {
            self.http.update_config(HttpConfig {
                auth: next.auth,
                credential_dir: next.credential_dir,
                allowed_host_suffixes: next.allowed_host_suffixes,
                ..(*live).clone()
            })?;
        }
        bail!(
            "Snowflake channel, pool, merge-interval, landing-table and state settings take \
             effect on restart"
        )
    }

    pub(super) fn tag(&self, kind: StatementKind) -> QueryTag<'_> {
        QueryTag {
            tenant: &self.tenant,
            schema: None,
            table: None,
            kind,
        }
    }

    pub(super) fn plan_tag<'a>(
        &'a self,
        plan: &'a TableSqlPlan,
        kind: StatementKind,
    ) -> QueryTag<'a> {
        QueryTag {
            tenant: &self.tenant,
            schema: Some(&plan.target_schema),
            table: Some(&plan.target_table),
            kind,
        }
    }

    pub async fn preflight(&self) -> Result<()> {
        self.http
            .execute_sql_once(
                &format!(
                    "CREATE SCHEMA IF NOT EXISTS {}",
                    ident(&self.config.internal_schema)?
                ),
                self.tag(StatementKind::Ddl),
            )
            .await?;
        // The external stage is provisioned with a Snowflake storage integration;
        // daemon credentials never appear in SQL or generated configuration.
        let result = self
            .http
            .execute_sql_once(
                &format!(
                    "DESC STAGE {}",
                    quote_qualified_ident(&self.config.stage.name).map_err(anyhow::Error::msg)?
                ),
                self.tag(StatementKind::Verify),
            )
            .await?;
        let expected = format!(
            "s3://{}/{}/",
            self.config.stage.bucket,
            self.config.stage.prefix.trim_end_matches('/')
        );
        validate_stage_url(&result, &expected)?;
        Ok(())
    }

    fn schema(&self, desc: &RelDescriptor) -> Result<TableSchema> {
        let namespace = self
            .config
            .schema_mapping
            .get(desc.rel_name.namespace.as_ref())
            .map(String::as_str)
            .unwrap_or(&desc.rel_name.namespace);
        ensure!(
            namespace != self.config.internal_schema,
            "source schema collides with Snowflake internal schema"
        );
        TableSchema::from_descriptor(desc, namespace, &desc.rel_name.name, &[])
            .map_err(anyhow::Error::msg)
    }

    pub async fn schema_for(
        &self,
        desc: &RelDescriptor,
        route: &RouteSnapshot,
    ) -> Result<TableSchema> {
        let schema = self.schema(desc)?;
        ensure!(
            route.mapping.target.database == schema.database
                && route.mapping.target.table == schema.table,
            "Snowflake route target differs from the declared source-shaped schema"
        );
        ensure!(
            route.mapping.columns.len() == schema.columns.len(),
            "Snowflake requires a complete source-shaped mapping"
        );
        for column in &schema.columns {
            ensure!(
                route
                    .column_rules
                    .settings(&desc.rel_name, &column.source_name)
                    .target_type
                    .is_none(),
                "Snowflake explicit column casts require a schema rebuild"
            );
            ensure!(
                route
                    .mapping
                    .columns
                    .iter()
                    .any(|m| m.src_attnum == column.attnum && m.target_name == column.name),
                "Snowflake column remapping is not supported by this schema generation"
            );
        }
        self.ensure_table(desc).await?;
        Ok(schema)
    }

    pub fn lineage(&self, desc: &RelDescriptor) -> Result<(u64, u64)> {
        self.lineage_with_truncate_barrier(desc)
    }

    async fn table_lock(&self, schema: &TableSchema) -> Arc<Mutex<()>> {
        self.tables
            .lock()
            .await
            .entry(table_key(schema))
            .or_default()
            .clone()
    }

    pub async fn ensure_table(&self, desc: &RelDescriptor) -> Result<()> {
        self.lineage(desc)?;
        self.ensure_schema(&self.schema(desc)?).await
    }

    /// Initial loads keep base storage hidden until their complete generation
    /// is published. Live WAL may continue writing into that hidden storage.
    pub fn defer_publication(&self, desc: &RelDescriptor) -> Result<()> {
        self.state
            .put_metadata(&format!("publication-pending/{}", desc.oid), b"1")
    }

    async fn ensure_schema(&self, schema: &TableSchema) -> Result<()> {
        let key = table_key(schema);
        ensure!(
            self.state
                .get_metadata(&format!("schema-retired/{key}"))?
                .is_none(),
            "Snowflake descriptor belongs to a retired schema generation"
        );
        let bytes = serde_json::to_vec(schema)?;
        if let Some(previous) = self.ready.lock().await.get(&key) {
            ensure!(
                previous == &bytes,
                "Snowflake schema changed without a schema barrier"
            );
            return Ok(());
        }
        let lock = self.table_lock(schema).await;
        let _guard = lock.lock().await;
        // Callers that queued behind the first setup find it done
        if let Some(previous) = self.ready.lock().await.get(&key) {
            ensure!(
                previous == &bytes,
                "Snowflake schema changed without a schema barrier"
            );
            return Ok(());
        }
        let verified_key = format!("table-verified/{key}");
        let schema_digest = Sha256::digest(&bytes).to_vec();
        let storage_verified =
            self.state.get_metadata(&verified_key)?.as_deref() == Some(schema_digest.as_slice());
        // Persist before remote effects; a changed schema on restart is rejected.
        self.state
            .put_metadata(&format!("table-schema/{key}"), &bytes)?;
        let plan =
            TableSqlPlan::new(schema, &self.config.internal_schema).map_err(anyhow::Error::msg)?;
        self.shared_ddl(format!(
            "CREATE SCHEMA IF NOT EXISTS {}",
            ident(&schema.database)?
        ))
        .await?;
        self.shared_ddl(plan.create_receipts_sql.clone()).await?;
        // Storage chain and the view listing are independent round trips
        let storage = async {
            let ddl_tag = self.plan_tag(&plan, StatementKind::Ddl);
            tokio::try_join!(
                self.http
                    .execute_sql_once(landing_ddl(self.config.landing_tables, &plan), ddl_tag),
                self.http.execute_sql_once(&plan.create_state_sql, ddl_tag),
            )?;
            self.http
                .execute_sql_once(
                    &plan
                        .create_streaming_pipe_sql(schema, &pipe_name(schema))
                        .map_err(anyhow::Error::msg)?,
                    ddl_tag,
                )
                .await?;
            // The ownership scan reads the whole state table; once proven for
            // this schema it holds, since only this source writes there
            if !storage_verified {
                let foreign = self
                    .http
                    .execute_sql_once(
                        &format!(
                            "SELECT COUNT(*) FROM {} WHERE _WS_SOURCE_IDENTITY <> {}",
                            plan.state_table,
                            super::sql::quote_literal(&self.source_identity)
                        ),
                        self.plan_tag(&plan, StatementKind::Verify),
                    )
                    .await?;
                ensure!(
                    receipt_exists(&foreign.rows, 0)?,
                    "Snowflake state storage belongs to another PostgreSQL source"
                );
            }
            Ok(())
        };
        let views = async {
            self.http
                .execute_sql_once(
                    &format!(
                        "SHOW VIEWS LIKE {} IN SCHEMA {}",
                        super::sql::quote_literal(&schema.table),
                        ident(&schema.database)?
                    ),
                    self.plan_tag(&plan, StatementKind::Verify),
                )
                .await
        };
        let ((), views) = tokio::try_join!(storage, views)?;
        // Reconcile a view replacement committed before the local active
        // pointer. Recreating the base view here would undo a published load.
        let _active_plan = self.active_plan(schema).await?;
        let active = self.active_generation(schema)?;
        let owner = if active == 0 {
            format!("walshadow:source:{}:table:{key}", self.source_identity)
        } else {
            super::generation::GenerationSqlPlan::new(
                schema,
                &self.config.internal_schema,
                active,
                &self.source_identity,
            )
            .map_err(anyhow::Error::msg)?
            .view_marker
        };
        let names = result_column(&views.row_type, "name")?;
        let comments = result_column(&views.row_type, "comment")?;
        let mut view_present = false;
        for row in &views.rows {
            if row.get(names).and_then(serde_json::Value::as_str) == Some(&schema.table) {
                ensure!(
                    row.get(comments).and_then(serde_json::Value::as_str) == Some(&owner),
                    "refusing to replace a Snowflake view owned by another source or application"
                );
                view_present = true;
            }
        }
        if active != 0
            || self
                .state
                .get_metadata(&format!("publication-pending/{}", schema.relation_oid))?
                .is_none()
        {
            // Replacing a view resets its change tracking and stales
            // downstream streams, so replace only when its text changed
            let view = self.publication_view(schema)?;
            let digest = Sha256::digest(view.as_bytes());
            if !view_present
                || self
                    .state
                    .get_metadata(&format!("view-published/{key}"))?
                    .as_deref()
                    != Some(&digest[..])
            {
                self.http
                    .execute_sql_once(&view, self.plan_tag(&plan, StatementKind::Ddl))
                    .await?;
                self.record_published_view(schema, &view)?;
            }
        }
        if !storage_verified {
            self.state.put_metadata(&verified_key, &schema_digest)?;
        }
        self.ready.lock().await.insert(key, bytes);
        Ok(())
    }

    /// Remember the view text now live, so a restart does not replace an
    /// unchanged view and reset its change tracking
    fn record_published_view(&self, schema: &TableSchema, view_sql: &str) -> Result<()> {
        self.state.put_metadata(
            &format!("view-published/{}", table_key(schema)),
            &Sha256::digest(view_sql.as_bytes()),
        )
    }

    async fn shared_ddl(&self, sql: String) -> Result<()> {
        if self.shared_ddl.lock().await.contains(&sql) {
            return Ok(());
        }
        // Concurrent first callers may both run it; the DDL is idempotent
        self.http
            .execute_sql_once(&sql, self.tag(StatementKind::Ddl))
            .await?;
        self.shared_ddl.lock().await.insert(sql);
        Ok(())
    }

    pub async fn apply_schema(&self, event: &SchemaEvent) -> Result<()> {
        self.apply_schema_at(event, 0).await
    }

    pub async fn apply_schema_at(&self, event: &SchemaEvent, commit_lsn: u64) -> Result<()> {
        if !matches!(event, SchemaEvent::Added { .. }) {
            self.quiesce().await?;
        }
        match event {
            SchemaEvent::Added { desc } => self.ensure_table(desc).await,
            SchemaEvent::Changed { old, new, diff }
                if diff.is_empty()
                    && old.replident == new.replident
                    && old.rel_name == new.rel_name =>
            {
                self.ensure_table(new).await
            }
            SchemaEvent::Changed { old, new, diff } => {
                self.apply_schema_change(old, new, diff, commit_lsn).await
            }
            SchemaEvent::Dropped { oid, rel_name, .. } => {
                self.drop_relation_at(*oid, rel_name, commit_lsn).await
            }
        }
    }

    pub fn truncate(&self, _rel: &RelName) -> Result<()> {
        bail!(
            "Snowflake TRUNCATE requires a journaled generation publication; source progress stopped"
        )
    }

    /// Replay every unapplied batch. Concurrently, so batches of one table
    /// join one grouped MERGE instead of each waiting out the merge interval;
    /// version-ordered MERGEs make their order irrelevant
    pub async fn recover(&self) -> Result<()> {
        use futures::StreamExt;
        let ids = self.state.pending_ids()?;
        if ids.is_empty() {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let total = ids.len();
        let results: Vec<Result<()>> = futures::stream::iter(ids)
            .map(|id| async move {
                let Some(batch) = self.state.get_batch(&id)? else {
                    return Ok(());
                };
                let payload: Payload = decode_payload("batch", &batch.id, &batch.payload)?;
                self.ensure_schema(&payload.schema).await?;
                self.apply(&batch, &payload).await
            })
            .buffer_unordered(self.config.max_in_flight.max(1))
            .collect()
            .await;
        results.into_iter().collect::<Result<Vec<()>>>()?;
        tracing::info!(
            target: "walshadow::snowflake",
            batches = total,
            elapsed_secs = started.elapsed().as_secs_f64(),
            "recovered durable batches",
        );
        Ok(())
    }

    pub async fn deliver(&self, schema: TableSchema, rows: Vec<SnowflakeRow>) -> Result<()> {
        if let Some(e) = self.apply_failed.get() {
            bail!("Snowflake apply failed: {e}");
        }
        if let Some(queue) = self.appliers.get() {
            return self.enqueue_for_appliers(schema, rows, queue).await;
        }
        self.enqueue_delivery(schema, rows, None, None)
            .await
            .map(|_| ())
    }

    fn batch_id(&self, sequence: u64, payload: &[u8]) -> String {
        let hash = Sha256::new()
            .chain_update(sequence.to_be_bytes())
            .chain_update(payload);
        hex::encode(super::scoped_digest(
            hash,
            self.config.stage.run_prefix.as_deref(),
        ))
    }

    /// Durable enqueue, then hand the id to the applier pool. Returns once
    /// the batch is fsynced: the source may acknowledge it
    async fn enqueue_for_appliers(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        queue: &tokio::sync::mpsc::UnboundedSender<String>,
    ) -> Result<()> {
        ensure!(!rows.is_empty(), "cannot deliver an empty Snowflake batch");
        self.ensure_schema(&schema).await?;
        let channel = pipe_name(&schema);
        let sequence = self.state.allocate_sequence(&channel)?;
        let expected_rows = rows.len() as u64;
        let payload = Payload {
            schema,
            rows,
            snapshot: None,
            pending_generation: None,
        };
        let bytes = serde_json::to_vec(&payload)?;
        drop(payload);
        let id = self.batch_id(sequence, &bytes);
        let batch = DurableBatch {
            id: id.clone(),
            channel,
            sequence,
            expected_rows,
            payload: bytes,
        };
        self.enqueue_durable(&batch).await?;
        self.outstanding
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if queue.send(id).is_err() {
            self.outstanding
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            bail!("Snowflake applier pool stopped");
        }
        Ok(())
    }

    /// `max_in_flight` appliers draining the outbox queue. A transient
    /// failure retries inside `apply`; anything else stops delivery, and the
    /// batch stays durable for the next boot's recovery
    fn spawn_appliers(self: &Arc<Self>) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        if self.appliers.set(tx).is_err() {
            return;
        }
        let rx = Arc::new(Mutex::new(rx));
        for _ in 0..self.config.max_in_flight {
            let runtime = Arc::downgrade(self);
            let rx = rx.clone();
            tokio::spawn(async move {
                loop {
                    let Some(id) = rx.lock().await.recv().await else {
                        return;
                    };
                    let Some(runtime) = runtime.upgrade() else {
                        return;
                    };
                    let result = async {
                        let Some(batch) = runtime.state.get_batch(&id)? else {
                            return Ok(());
                        };
                        let payload: Payload = decode_payload("batch", &batch.id, &batch.payload)?;
                        runtime.apply_retrying(&batch, &payload, true).await
                    }
                    .await;
                    if let Err(e) = result {
                        let msg = format!("{e:#}");
                        tracing::error!(
                            target: "walshadow::snowflake",
                            batch = %id,
                            error = %msg,
                            "outbox apply failed; delivery stops, the batch stays durable",
                        );
                        let _ = runtime.apply_failed.set(msg);
                    }
                    runtime
                        .outstanding
                        .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                    runtime.applied.notify_waiters();
                }
            });
        }
    }

    /// Wait until every outbox batch handed to the appliers has applied: a
    /// schema change, truncate or drop must not race an older batch
    pub async fn quiesce(&self) -> Result<()> {
        loop {
            let outstanding = self.outbox_outstanding();
            if let Some(e) = self.apply_failed.get() {
                bail!("Snowflake apply failed: {e}");
            }
            if outstanding == 0 {
                return Ok(());
            }
            let _ = tokio::time::timeout(Duration::from_millis(200), self.applied.notified()).await;
        }
    }

    /// Batches acknowledged to the source but not yet applied in Snowflake
    pub fn outbox_outstanding(&self) -> u64 {
        self.outstanding.load(std::sync::atomic::Ordering::Acquire)
    }

    pub async fn deliver_snapshot(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        operation_id: &str,
    ) -> Result<String> {
        let generation = self
            .state
            .generation(operation_id)?
            .context("snapshot generation not prepared")?;
        ensure!(
            generation.relation_oid == schema.relation_oid,
            "snapshot relation mismatch"
        );
        ensure!(
            rows.iter()
                .all(|row| row.load_generation == generation.generation_id),
            "snapshot rows have wrong generation"
        );
        self.enqueue_delivery(
            schema,
            rows,
            Some(SnapshotTarget {
                operation_id: operation_id.into(),
                generation_id: generation.generation_id,
            }),
            None,
        )
        .await
    }

    async fn enqueue_pending_delivery(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        captured_generation: u64,
    ) -> Result<String> {
        self.enqueue_delivery(schema, rows, None, Some(captured_generation))
            .await
    }

    async fn enqueue_delivery(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        snapshot: Option<SnapshotTarget>,
        pending_generation: Option<u64>,
    ) -> Result<String> {
        ensure!(!rows.is_empty(), "cannot deliver an empty Snowflake batch");
        self.ensure_schema(&schema).await?;
        let channel = pipe_name(&schema);
        let sequence = self.state.allocate_sequence(&channel)?;
        let payload = Payload {
            schema,
            rows,
            snapshot,
            pending_generation,
        };
        let bytes = serde_json::to_vec(&payload)?;
        let id = self.batch_id(sequence, &bytes);
        let batch = DurableBatch {
            id,
            channel,
            sequence,
            expected_rows: payload.rows.len() as u64,
            payload: bytes,
        };
        self.enqueue_durable(&batch).await?;
        if let Some(snapshot) = &payload.snapshot {
            self.register_snapshot_batch(&snapshot.operation_id, &batch.id, &payload)
                .await?;
        }
        self.apply_retrying(&batch, &payload, true).await?;
        Ok(batch.id)
    }

    /// Persist off the async workers (several fsyncs), waiting for applied
    /// batches to release budget instead of failing when the outbox is full
    async fn enqueue_durable(&self, batch: &DurableBatch) -> Result<()> {
        let mut waited = std::time::Instant::now();
        loop {
            let state = self.state.clone();
            let attempt = batch.clone();
            let result = tokio::task::spawn_blocking(move || state.enqueue(&attempt))
                .await
                .context("Snowflake enqueue task")?;
            match result {
                Err(e) if e.is::<super::state::BudgetExceeded>() => {
                    if waited.elapsed() >= Duration::from_secs(30) {
                        tracing::warn!(
                            target: "walshadow::snowflake",
                            bytes = batch.payload.len(),
                            "outbox at its byte budget; delivery waits for applied batches",
                        );
                        waited = std::time::Instant::now();
                    }
                    self.state.space_released().await;
                }
                other => return other,
            }
        }
    }

    /// Periodic housekeeping below `floor`, the durable resume floor: no
    /// restart re-decodes WAL under it. Drops applied manifests and TOAST
    /// history no later read can observe. Skipped while an initial load is
    /// preparing, since backup rows read TOAST as of their older snapshot
    pub async fn maintain(self: &Arc<Self>, floor: u64) -> Result<()> {
        if floor == 0 || self.state.generation_loading()? {
            return Ok(());
        }
        let state = self.state.clone();
        let (manifests, toast) = tokio::task::spawn_blocking(move || -> Result<(usize, u64)> {
            let manifests = state.gc_applied()?;
            let toast = state
                .toast_store()
                .gc_below(floor)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok((manifests, toast))
        })
        .await
        .context("Snowflake maintenance task")??;
        if manifests > 0 || toast > 0 {
            tracing::debug!(
                target: "walshadow::snowflake",
                manifests,
                toast_rows = toast,
                floor,
                "reclaimed Snowflake state",
            );
        }
        self.clean_landing().await;
        Ok(())
    }

    /// Hourly: drop landing rows whose batch has an apply receipt (the
    /// receipt commits with the MERGE, and a retried batch checks its receipt
    /// before landing again), and receipts older than a week (only batches
    /// still unapplied locally are ever retried, and those are recent).
    /// Landing lookups filter by batch id, so an unpruned landing table makes
    /// every later batch scan the whole history
    async fn clean_landing(&self) {
        const EVERY: Duration = Duration::from_secs(3600);
        {
            let mut last = self.last_cleanup.lock().unwrap();
            match *last {
                Some(at) if at.elapsed() < EVERY => return,
                None => {
                    *last = Some(std::time::Instant::now());
                    return;
                }
                _ => *last = Some(std::time::Instant::now()),
            }
        }
        let tables: Vec<_> = self.landed.lock().unwrap().drain().collect();
        let receipts: std::collections::BTreeSet<_> =
            tables.iter().map(|(_, r, _, _)| r.clone()).collect();
        for (landing, receipts_table, schema, table) in &tables {
            let sql = format!(
                "DELETE FROM {landing} l USING {receipts_table} r WHERE l._WS_BATCH_ID = r.BATCH_ID"
            );
            let tag = QueryTag {
                tenant: &self.tenant,
                schema: Some(schema),
                table: Some(table),
                kind: StatementKind::Cleanup,
            };
            if let Err(e) = self.http.execute_sql_once(&sql, tag).await {
                tracing::warn!(target: "walshadow::snowflake", table = %landing, error = %format!("{e:#}"), "landing cleanup failed; retried next hour");
                self.landed.lock().unwrap().insert((
                    landing.clone(),
                    receipts_table.clone(),
                    schema.clone(),
                    table.clone(),
                ));
            }
        }
        for receipts_table in receipts {
            let sql = format!(
                "DELETE FROM {receipts_table} WHERE APPLIED_AT < DATEADD(day, -7, CURRENT_TIMESTAMP())"
            );
            if let Err(e) = self
                .http
                .execute_sql_once(&sql, self.tag(StatementKind::Cleanup))
                .await
            {
                tracing::warn!(target: "walshadow::snowflake", error = %format!("{e:#}"), "receipt pruning failed");
            }
        }
        if !tables.is_empty() {
            tracing::info!(target: "walshadow::snowflake", tables = tables.len(), "landing tables pruned of applied batches");
        }
    }

    /// Apply, retrying transient transport failures. Every step is
    /// idempotent against the durable batch: a retry checks the apply
    /// receipt first and replays the channel from its committed offset
    async fn apply_retrying(
        &self,
        batch: &DurableBatch,
        payload: &Payload,
        fresh: bool,
    ) -> Result<()> {
        let mut attempt = 0u32;
        loop {
            let outcome = self.apply_once(batch, payload, fresh && attempt == 0).await;
            if outcome.is_ok()
                && let Ok(plan) = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
            {
                self.landed.lock().unwrap().insert((
                    plan.landing_table,
                    plan.receipts_table,
                    plan.target_schema,
                    plan.target_table,
                ));
            }
            match outcome {
                Err(e) if attempt < APPLY_RETRIES && transient(&e) => {
                    attempt += 1;
                    let delay = Duration::from_millis(500u64 << attempt.min(6));
                    tracing::warn!(
                        target: "walshadow::snowflake",
                        batch = %batch.id,
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        error = %format!("{e:#}"),
                        "transient Snowflake failure; retrying batch",
                    );
                    tokio::time::sleep(delay).await;
                }
                other => return other,
            }
        }
    }

    async fn apply(&self, batch: &DurableBatch, payload: &Payload) -> Result<()> {
        self.apply_retrying(batch, payload, false).await
    }

    /// `fresh`: enqueued by this process and never sent, so no earlier
    /// attempt can have landed or applied it and the receipt probe is skipped
    async fn apply_once(&self, batch: &DurableBatch, payload: &Payload, fresh: bool) -> Result<()> {
        if self.state.phase(&batch.id)? == Some(super::state::BatchPhase::Applied) {
            return Ok(());
        }
        let _permit = self.in_flight.acquire().await?;
        let plan = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
            .map_err(anyhow::Error::msg)?;
        if !fresh {
            let receipt = self
                .http
                .execute_sql_once(
                    &plan.receipt_sql(&batch.id),
                    self.plan_tag(&plan, StatementKind::Receipt),
                )
                .await?;
            if receipt_exists(&receipt.rows, batch.expected_rows)? {
                self.mark_verified_or_applied(&batch.id)?;
                self.state.mark_applied(&batch.id)?;
                return Ok(());
            }
        }
        // A snapshot batch always stages, so it is encoded once, as Parquet.
        // Any other batch streams while its rows fit one append request
        let ndjson = match payload.snapshot {
            Some(_) => None,
            None => stage::to_ndjson(
                &payload.schema,
                &payload.rows,
                &batch.id,
                STREAMING_MAX_BYTES,
            )?,
        };
        let Some(ndjson) = ndjson else {
            let stage = self
                .stage
                .get_or_try_init(|| StageWriter::new(self.config.stage_writer_config()))
                .await?;
            let file = stage
                .stage_batch(&batch.id, &payload.schema, &payload.rows)
                .await?;
            let sql = plan
                .copy_into_sql(
                    &payload.schema,
                    &self.config.stage.name,
                    &[file.relative_path],
                )
                .map_err(anyhow::Error::msg)?;
            let tag = self.plan_tag(&plan, StatementKind::Copy);
            self.http
                .execute_sql(&sql, request_id(&batch.id, "copy"), tag)
                .await?;
            drop(_permit);
            return self.materialize_landed(batch, payload).await;
        };
        {
            let channel = ChannelRef {
                database: self.config.database.clone(),
                schema: self.config.internal_schema.clone(),
                pipe: batch.channel.clone(),
                channel: format!(
                    "WS_{}",
                    batch.sequence % self.config.channels_per_table as u64
                ),
            };
            let channel_lock = self
                .channels
                .lock()
                .await
                .entry(format!("{}/{}", channel.pipe, channel.channel))
                .or_default()
                .clone();
            let mut continuation = channel_lock.lock().await;
            // A cached continuation means every earlier append this process
            // made on the channel committed, so nothing uncertain needs
            // discarding. Otherwise reopen: every row remains in the fsynced
            // outbox until its apply receipt, so discarding an uncertain
            // uncommitted tail is safe; the exact batch is replayed below
            let token = match (fresh, continuation.take()) {
                (true, Some(token)) => Some(token),
                _ => {
                    let opened = self
                        .http
                        .reopen_channel_with_durable_replay(&channel, None)
                        .await?;
                    ensure!(
                        opened.status.rows_errors == 0,
                        "Snowflake channel has rejected rows"
                    );
                    (opened.status.last_committed_offset_token.as_deref()
                        != Some(batch.id.as_str()))
                    .then_some(opened.continuation_token)
                }
            };
            let mut next_token = None;
            if let Some(token) = token {
                next_token = Some(
                    self.http
                        .append_ndjson(
                            &channel,
                            &token,
                            &batch.id,
                            &batch.id,
                            ndjson,
                            request_id(&batch.id, "append"),
                        )
                        .await?,
                );
            }
            let mut committed = false;
            for _ in 0..120 {
                let status = self.http.channel_status(&channel).await?;
                ensure!(
                    status.rows_errors == 0,
                    "Snowflake rejected one or more batch rows"
                );
                if status.last_committed_offset_token.as_deref() == Some(batch.id.as_str()) {
                    committed = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            ensure!(
                committed,
                "Snowflake channel did not commit batch before timeout"
            );
            // Kept only on success: any error above leaves it empty, forcing
            // the next append on this channel to reopen and reconcile
            *continuation = next_token;
        }
        drop(_permit);
        self.materialize_landed(batch, payload).await
    }

    /// Verify a batch whose rows reached the landing table, then merge it
    /// into the state its kind targets
    async fn materialize_landed(&self, batch: &DurableBatch, payload: &Payload) -> Result<()> {
        if payload.snapshot.is_none() && payload.pending_generation.is_none() {
            let landing_plan = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
                .map_err(anyhow::Error::msg)?;
            self.verify_batch(batch, &landing_plan).await?;
            let key = table_key(&payload.schema);
            let notify = self
                .merge_notifies
                .lock()
                .await
                .entry(key)
                .or_default()
                .clone();
            notify.notify_one();
            let lock = self.table_lock(&payload.schema).await;
            let _table_guard = lock.lock().await;
            return self
                .materialize_live_group(batch, &payload.schema, &notify)
                .await;
        }
        if let Some(snapshot) = &payload.snapshot {
            // Verify outside the table lock so sibling batches become group
            // candidates while an earlier group's MERGE holds it.
            let landing_plan = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
                .map_err(anyhow::Error::msg)?;
            self.verify_batch(batch, &landing_plan).await?;
            let lock = self.table_lock(&payload.schema).await;
            let _table_guard = lock.lock().await;
            if self.state.phase(&batch.id)? == Some(super::state::BatchPhase::Applied) {
                // A sibling's group committed and read back this receipt
                return Ok(());
            }
            let plan = self.generation_plan(&payload.schema, snapshot.generation_id)?;
            return self
                .materialize_snapshot_group(batch, snapshot, &payload.schema, &plan)
                .await;
        }
        let lock = self.table_lock(&payload.schema).await;
        let _table_guard = lock.lock().await;
        let mut plan = self.active_plan(&payload.schema).await?;
        if let Some(expected) = payload.pending_generation {
            ensure!(
                self.active_generation(&payload.schema)? == expected,
                "pending row generation was superseded during delivery"
            );
            plan.min_commit_lsn = None;
            plan.min_record_lsn = None;
        }
        self.materialize(batch, &plan).await
    }

    async fn materialize(&self, batch: &DurableBatch, plan: &TableSqlPlan) -> Result<()> {
        self.verify_batch(batch, plan).await?;
        let _merge_permit = self.merge_in_flight.acquire().await?;
        self.http
            .execute_sql_multi(
                &[
                    "BEGIN TRANSACTION".into(),
                    plan.merge_sql(&batch.id),
                    plan.insert_receipt_sql(&batch.id, batch.expected_rows),
                    "COMMIT".into(),
                ],
                request_id(&batch.id, &format!("apply:{}", plan.state_table)),
                self.plan_tag(plan, StatementKind::Merge),
            )
            .await?;
        let receipt = self
            .http
            .execute_sql_once(
                &plan.receipt_sql(&batch.id),
                self.plan_tag(plan, StatementKind::Receipt),
            )
            .await?;
        ensure!(
            receipt_exists(&receipt.rows, batch.expected_rows)?,
            "Snowflake apply receipt missing after commit"
        );
        self.state.mark_applied(&batch.id)?;
        Ok(())
    }

    async fn verify_batch(&self, batch: &DurableBatch, plan: &TableSqlPlan) -> Result<()> {
        let complete = self
            .http
            .execute_sql_once(
                &plan.batch_completeness_sql(&batch.id, batch.expected_rows),
                self.plan_tag(plan, StatementKind::Verify),
            )
            .await?;
        ensure!(
            receipt_exists(&complete.rows, batch.expected_rows)?,
            "Snowflake batch is incomplete or has conflicting event payloads"
        );
        self.mark_verified_or_applied(&batch.id)
    }

    fn mark_verified_or_applied(&self, id: &str) -> Result<()> {
        if self.state.phase(id)? == Some(super::state::BatchPhase::Applied) {
            return Ok(());
        }
        match self.state.mark_verified(id) {
            Ok(()) => Ok(()),
            Err(_) if self.state.phase(id)? == Some(super::state::BatchPhase::Applied) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Caller holds the table lock. This blocks a generation swap while
    /// verified live batches coalesce and the state-table MERGE commits.
    async fn materialize_live_group(
        &self,
        first: &DurableBatch,
        schema: &TableSchema,
        notify: &Notify,
    ) -> Result<()> {
        if self.state.phase(&first.id)? == Some(super::state::BatchPhase::Applied) {
            // An earlier group committed and read back this receipt
            return Ok(());
        }
        let plan = self.active_plan(schema).await?;
        let receipt = self
            .http
            .execute_sql_once(
                &plan.receipt_sql(&first.id),
                self.plan_tag(&plan, StatementKind::Receipt),
            )
            .await?;
        if receipt_exists(&receipt.rows, first.expected_rows)? {
            self.state.mark_applied(&first.id)?;
            return Ok(());
        }
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(self.config.merge_interval_ms);
        // Wait out the interval or a full merge budget on manifests alone.
        // Payloads load once, when the group is chosen, not on every batch
        // verified in the meantime
        loop {
            if tokio::time::Instant::now() >= deadline
                || self.state.verified_reaches(
                    &first.channel,
                    first.sequence,
                    merge_queue::MAX_MERGE_BYTES,
                )?
            {
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                _ = notify.notified() => {},
            }
        }
        let candidates = self
            .verified_candidates(&first.channel, first.sequence)
            .await?;
        let selected = merge_queue::select(first, candidates, schema)?;
        let _merge_permit = self.merge_in_flight.acquire().await?;
        let ids = selected.iter().map(|b| b.id.clone()).collect::<Vec<_>>();
        let receipts = selected
            .iter()
            .map(|b| (b.id.clone(), b.expected_rows))
            .collect::<Vec<_>>();
        self.http
            .execute_sql_multi(
                &[
                    "BEGIN TRANSACTION".into(),
                    plan.merge_sql_group(&ids).map_err(anyhow::Error::msg)?,
                    plan.merge_receipts_sql(&receipts)
                        .map_err(anyhow::Error::msg)?,
                    "COMMIT".into(),
                ],
                merge_queue::request_id(&plan.state_table, &selected),
                self.plan_tag(&plan, StatementKind::Merge),
            )
            .await?;
        self.read_back_group(&plan, &selected).await
    }

    /// Caller holds the table lock and has verified `first`. Coalesce every
    /// verified batch of the same snapshot generation into one MERGE and one
    /// receipt transaction. The MERGE keeps the newest version per key, so a
    /// group reaches the same state as applying its batches one at a time.
    async fn materialize_snapshot_group(
        &self,
        first: &DurableBatch,
        target: &SnapshotTarget,
        schema: &TableSchema,
        plan: &TableSqlPlan,
    ) -> Result<()> {
        let candidates = self.verified_candidates(&first.channel, 0).await?;
        let selected = merge_queue::select_snapshot(first, candidates, schema, target)?;
        let _merge_permit = self.merge_in_flight.acquire().await?;
        let ids = selected.iter().map(|b| b.id.clone()).collect::<Vec<_>>();
        let receipts = selected
            .iter()
            .map(|b| (b.id.clone(), b.expected_rows))
            .collect::<Vec<_>>();
        self.http
            .execute_sql_multi(
                &[
                    "BEGIN TRANSACTION".into(),
                    plan.merge_sql_group(&ids).map_err(anyhow::Error::msg)?,
                    plan.merge_receipts_sql(&receipts)
                        .map_err(anyhow::Error::msg)?,
                    "COMMIT".into(),
                ],
                merge_queue::request_id(&plan.state_table, &selected),
                self.plan_tag(plan, StatementKind::Merge),
            )
            .await?;
        self.read_back_group(plan, &selected).await
    }

    /// Verified batches of one channel within a merge budget. Their payload
    /// files are read and checksummed, so this runs off the async workers
    async fn verified_candidates(
        &self,
        channel: &str,
        min_sequence: u64,
    ) -> Result<Vec<DurableBatch>> {
        let state = self.state.clone();
        let channel = channel.to_owned();
        tokio::task::spawn_blocking(move || {
            state.verified_candidates(&channel, min_sequence, merge_queue::MAX_MERGE_BYTES)
        })
        .await
        .context("Snowflake merge candidate task")?
    }

    /// Read every receipt of a committed group back in one statement before
    /// any batch is marked applied.
    async fn read_back_group(&self, plan: &TableSqlPlan, selected: &[DurableBatch]) -> Result<()> {
        let ids = selected.iter().map(|b| b.id.clone()).collect::<Vec<_>>();
        let result = self
            .http
            .execute_sql_once(
                &plan.receipts_sql_group(&ids).map_err(anyhow::Error::msg)?,
                self.plan_tag(plan, StatementKind::Receipt),
            )
            .await?;
        let counts = group_receipts(&result.rows)?;
        for batch in selected {
            ensure!(
                counts.get(batch.id.as_str()) == Some(&batch.expected_rows),
                "Snowflake grouped apply receipt missing after commit"
            );
        }
        for batch in selected {
            self.state.mark_applied(&batch.id)?;
        }
        Ok(())
    }
}

/// Parse `(BATCH_ID, EXPECTED_COUNT)` rows; a duplicate id is corruption.
fn group_receipts(rows: &[Vec<serde_json::Value>]) -> Result<HashMap<&str, u64>> {
    let mut counts = HashMap::with_capacity(rows.len());
    for row in rows {
        ensure!(row.len() == 2, "invalid Snowflake grouped receipt row");
        let id = row[0]
            .as_str()
            .context("invalid Snowflake receipt batch id")?;
        let count = row[1]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| row[1].as_u64())
            .context("invalid Snowflake receipt count")?;
        ensure!(
            counts.insert(id, count).is_none(),
            "duplicate Snowflake batch receipt"
        );
    }
    Ok(counts)
}

/// DDL for a landing table that does not exist yet. An existing one keeps
/// the type it was created with
pub(super) fn landing_ddl(kind: LandingTables, plan: &TableSqlPlan) -> &str {
    match kind {
        LandingTables::Permanent => &plan.create_landing_sql,
        LandingTables::Transient => &plan.create_transient_landing_sql,
    }
}

fn ident(value: &str) -> Result<String> {
    quote_ident(value).map_err(anyhow::Error::msg)
}

fn validate_stage_url(result: &super::http::SqlResult, expected: &str) -> Result<()> {
    let parent = result_column(&result.row_type, "parent_property")?;
    let property = result_column(&result.row_type, "property")?;
    let value = result_column(&result.row_type, "property_value")?;
    let matches = result
        .rows
        .iter()
        .filter(|row| {
            row.get(parent).and_then(serde_json::Value::as_str) == Some("STAGE_LOCATION")
                && row.get(property).and_then(serde_json::Value::as_str) == Some("URL")
        })
        .collect::<Vec<_>>();
    ensure!(
        matches.len() == 1,
        "external stage must report exactly one location URL"
    );
    // DESCRIBE STAGE encodes URL as a JSON array in its VARCHAR result cell.
    let urls: Vec<String> = serde_json::from_str(
        matches[0]
            .get(value)
            .and_then(serde_json::Value::as_str)
            .context("missing stage URL property value")?,
    )
    .context("invalid stage URL property value")?;
    ensure!(
        urls.len() == 1 && urls[0] == expected,
        "external stage URL does not match configured S3 bucket/prefix"
    );
    Ok(())
}
fn result_column(row_type: &serde_json::Value, name: &str) -> Result<usize> {
    row_type
        .as_array()
        .and_then(|columns| {
            columns.iter().position(|column| {
                column
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|n| n.eq_ignore_ascii_case(name))
            })
        })
        .with_context(|| format!("Snowflake result is missing column {name}"))
}
const APPLY_RETRIES: u32 = 8;
/// Encoded rows at or past this size stage through S3 instead of streaming;
/// one streaming append carries at most 4 MB
const STREAMING_MAX_BYTES: usize = 3_500_000;

/// Failures a later attempt can clear: throttling, server errors, timeouts
/// and dropped connections. Rejected rows and state mismatches are not
fn transient(error: &anyhow::Error) -> bool {
    if error.downcast_ref::<stage::TransientUpload>().is_some() {
        return true;
    }
    error.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<reqwest::Error>() {
            return e.is_timeout() || e.is_connect() || e.is_request() || e.is_body();
        }
        let msg = cause.to_string();
        [
            "HTTP 429",
            "HTTP 500",
            "HTTP 502",
            "HTTP 503",
            "HTTP 504",
            "attempts exhausted",
            "did not commit batch before timeout",
            "streaming append failed: 5",
            "streaming append failed: 429",
            // The cached scoped token was dropped; the retry mints a new one
            "streaming append failed: 401",
        ]
        .iter()
        .any(|needle| msg.contains(needle))
    })
}

fn table_key(schema: &TableSchema) -> String {
    let bytes = serde_json::to_vec(&(schema.relation_oid, &schema.database, &schema.table))
        .expect("serializable table identity");
    hex::encode(Sha256::digest(bytes))
}
fn pipe_name(schema: &TableSchema) -> String {
    let shape = serde_json::to_vec(schema).expect("serializable schema");
    // Streaming REST resolves pipe names case-insensitively, even when the
    // SQL API created them with quoted identifiers.
    format!("WS_{}_PIPE", hex::encode_upper(Sha256::digest(shape)))
}
fn request_id(batch: &str, operation: &str) -> Uuid {
    let bytes = Sha256::digest(format!("{batch}/{operation}"));
    let mut id = [0; 16];
    id.copy_from_slice(&bytes[..16]);
    Uuid::from_bytes(id)
}
fn receipt_exists(rows: &[Vec<serde_json::Value>], expected: u64) -> Result<bool> {
    if rows.is_empty() {
        return Ok(false);
    }
    ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "invalid or duplicate Snowflake batch receipt"
    );
    let value = &rows[0][0];
    let count = value
        .as_str()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| value.as_u64())
        .context("invalid Snowflake receipt count")?;
    ensure!(count == expected, "Snowflake receipt row count mismatch");
    Ok(true)
}

#[cfg(test)]
impl SnowflakeRuntime {
    pub(crate) async fn for_test(
        dir: &std::path::Path,
        responses: Vec<(u16, &'static str)>,
    ) -> (Self, tokio::task::JoinHandle<Vec<String>>) {
        let (url, requests) = super::http::tests::server(responses).await;
        let http = super::http::tests::client(url).await;
        let config: SnowflakeConfig = serde_json::from_value(serde_json::json!({
            "account_url": "https://test.snowflakecomputing.com",
            "user": "USER",
            "role": "ROLE",
            "warehouse": "WH",
            "database": "DB",
            "auth": {"method": "oauth", "token_file": "unused"},
            "state": {"directory": dir, "max_bytes": 1_000_000},
            "stage": {"bucket": "test", "region": "us-east-1", "prefix": "test/", "name": "DB.INTERNAL.STAGE"}
        }))
        .unwrap();
        let state = Arc::new(
            StateStore::open(
                dir,
                StateIdentity {
                    source_system_id: 1,
                    destination_fingerprint: "test".into(),
                },
                1_000_000,
            )
            .unwrap(),
        );
        let runtime = Self {
            config,
            state,
            source_identity: "1".into(),
            tenant: "acme".into(),
            http,
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            in_flight: Semaphore::new(1),
            merge_in_flight: Semaphore::new(4),
            merge_notifies: Mutex::new(HashMap::new()),
            appliers: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            apply_failed: std::sync::OnceLock::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        };
        (runtime, requests)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn tenant_drain_waits_for_the_last_outbox_apply_and_propagates_failure() {
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        let (runtime, requests) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        for failed in [false, true] {
            runtime.outstanding.store(1, Ordering::Release);
            let drain = runtime.quiesce();
            tokio::pin!(drain);
            assert!(futures::poll!(&mut drain).is_pending());
            if failed {
                runtime.apply_failed.set("failed batch".into()).unwrap();
            }
            runtime.outstanding.fetch_sub(1, Ordering::AcqRel);
            runtime.applied.notify_waiters();
            assert_eq!(drain.await.is_err(), failed);
        }
        assert!(requests.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn tenant_acknowledges_a_warehouse_only_after_the_transport_switches() {
        use crate::config::ConfigResolver;
        use crate::emitter_config::EmitterConfig;
        use crate::tenant::TenantsConfig;

        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        let path = dir.path().join("config.toml");
        let (mut runtime, requests) = SnowflakeRuntime::for_test(&state, vec![]).await;
        let allowed = dir.path().join("allowed");
        let token = allowed.join("token");
        runtime.config.policy.credential_dir = Some(dir.path().to_owned());
        runtime.config.auth = crate::snowflake::config::Authentication::Oauth {
            token_file: dir.path().join("old"),
        };
        runtime
            .http
            .edit_config(|c| *c = runtime.config.http_config().unwrap());
        let runtime = Arc::new(runtime);
        let document =
            |warehouse: &str, max_bytes: i64, credentials: &std::path::Path, file: &str| {
                let token_file = credentials.join(file);
                let root = toml::toml! {
                    [source]
                    dbname = "postgres"
                    [tenants]
                    registry = "sql"
                    [snowflake_policy]
                    credential_dir = (credentials.to_str().unwrap())
                    [tenant.acme]
                    dbname = "finance"
                    [tenant.acme.destination]
                    kind = "snowflake"
                    [tenant.acme.snowflake]
                    account_url = "https://test.snowflakecomputing.com"
                    user = "USER"
                    role = "ROLE"
                    warehouse = (warehouse)
                    database = "DB"
                    [tenant.acme.snowflake.auth]
                    method = "oauth"
                    token_file = (token_file.to_str().unwrap())
                    [tenant.acme.snowflake.state]
                    directory = (state.to_str().unwrap())
                    max_bytes = (max_bytes)
                    [tenant.acme.snowflake.stage]
                    bucket = "test"
                    region = "us-east-1"
                    prefix = "test/"
                    name = "DB.INTERNAL.STAGE"
                };
                std::fs::write(&path, toml::to_string(&root).unwrap()).unwrap();
                let decl = TenantsConfig::from_table(&root)
                    .unwrap()
                    .unwrap()
                    .decls
                    .remove(0);
                (decl, root)
            };
        let (old, root) = document("WH", 1_000_000, dir.path(), "old");
        let mut base = EmitterConfig::from_table(&old.effective_table(&root)).unwrap();
        base.snowflake = RuntimeSlot::of(runtime.clone());
        let (resolver, _rx) = ConfigResolver::new(
            &base,
            Default::default(),
            Some(path.clone()),
            toml::Table::new(),
            crate::mapping::mapping_handle(Default::default()),
            Default::default(),
        );
        resolver.bind_tenant(&old.id, Default::default()).await;
        resolver.tenant_opened(&old);
        let (invalid, _) = document("LARGE", 2_000_000, &allowed, "token");
        assert!(
            resolver
                .reload()
                .await
                .unwrap_err()
                .to_string()
                .contains("on restart")
        );
        assert!(!resolver.tenant_applied(&invalid));
        assert!(resolver.tenant_applied(&old));
        let live = runtime.http.cfg();
        assert_eq!(live.warehouse.as_deref(), Some("WH"));
        assert_eq!(live.credential_dir.as_ref(), Some(&allowed));
        assert!(
            matches!(&live.auth, crate::snowflake::http::AuthConfig::OAuthTokenFile { path } if path == &token)
        );
        let (next, _) = document("LARGE", 1_000_000, &allowed, "token");
        assert!(!resolver.tenant_applied(&next));
        resolver.reload().await.unwrap();
        assert!(resolver.tenant_applied(&next));
        runtime
            .http
            .edit_config(|c| assert_eq!(c.warehouse.as_deref(), Some("LARGE")));
        assert!(requests.await.unwrap().is_empty());
    }

    #[test]
    fn streaming_pipe_name_survives_case_insensitive_rest_resolution() {
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "source_table".into(),
            columns: vec![],
            key_indexes: vec![],
            relation_oid: 42,
        };
        let name = pipe_name(&schema);
        assert_eq!(name, name.to_ascii_uppercase());
        assert_eq!(name, pipe_name(&schema));
    }
    #[test]
    fn stage_location_uses_describe_array_and_exact_property() {
        let mut result = super::super::http::SqlResult {
            statement_handle: String::new(),
            row_type: json!([{"name":"parent_property"},{"name":"property"},{"name":"property_value"}]),
            rows: vec![vec![
                json!("STAGE_LOCATION"),
                json!("URL"),
                json!("[\"s3://bucket/prefix/\"]"),
            ]],
        };
        assert!(validate_stage_url(&result, "s3://bucket/prefix/").is_ok());
        assert!(validate_stage_url(&result, "s3://other/prefix/").is_err());
        result.rows[0][0] = json!("STAGE_FILE_FORMAT");
        assert!(validate_stage_url(&result, "s3://bucket/prefix/").is_err());
        result.rows[0][0] = json!("STAGE_LOCATION");
        result.rows[0][2] = json!("[\"s3://bucket/prefix/\",\"s3://other/\"]");
        assert!(validate_stage_url(&result, "s3://bucket/prefix/").is_err());
    }
    #[test]
    fn receipts_require_one_exact_count() {
        assert!(!receipt_exists(&[], 2).unwrap());
        assert!(receipt_exists(&[vec![json!("2")]], 2).unwrap());
        assert!(receipt_exists(&[vec![json!("1")]], 2).is_err());
        assert!(receipt_exists(&[vec![json!(2)], vec![json!(2)]], 2).is_err());
        assert!(receipt_exists(&[vec![json!("2.0")]], 2).is_err());
    }
    #[test]
    fn transient_failures_are_the_ones_a_retry_can_clear() {
        for message in [
            "Snowflake HTTP 503 Service Unavailable: unknown",
            "Snowflake streaming append failed: 401 Unauthorized",
            "Snowflake streaming append failed: 429 Too Many Requests",
            "Snowflake channel did not commit batch before timeout",
        ] {
            assert!(transient(&anyhow::anyhow!(message)), "{message}");
            assert!(
                transient(&anyhow::anyhow!(message).context("apply batch")),
                "{message}"
            );
        }
        assert!(transient(
            &anyhow::anyhow!("dispatch failure").context(stage::TransientUpload)
        ));
        for message in [
            "Snowflake HTTP 422 Unprocessable Entity: 002003",
            "Snowflake streaming append failed: 400 Bad Request",
            "Snowflake rejected one or more batch rows",
            "staged object key collision or corrupt existing object",
        ] {
            assert!(!transient(&anyhow::anyhow!(message)), "{message}");
        }
    }
    #[test]
    fn retry_identifiers_are_stable_and_operation_scoped() {
        assert_eq!(request_id("a", "copy"), request_id("a", "copy"));
        assert_ne!(request_id("a", "copy"), request_id("a", "apply"));
    }

    fn sql_result(rows: serde_json::Value) -> &'static str {
        Box::leak(
            json!({"statementHandle":"00000000-0000-0000-0000-000000000001",
            "resultSetMetaData":{"rowType":[{"name":"COUNT"}],"partitionInfo":[{}]},"data":rows})
            .to_string()
            .into_boxed_str(),
        )
    }

    fn child_result(id: u8) -> &'static str {
        Box::leak(
            sql_result(json!([]))
                .replace("000000000001", &format!("{id:012}"))
                .into_boxed_str(),
        )
    }

    async fn fixture(
        responses: Vec<(u16, &'static str)>,
    ) -> (
        tempfile::TempDir,
        SnowflakeRuntime,
        DurableBatch,
        TableSchema,
        TableSqlPlan,
        tokio::task::JoinHandle<Vec<String>>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (runtime, requests) = SnowflakeRuntime::for_test(dir.path(), responses).await;
        let batch = DurableBatch {
            id: "batch1".into(),
            channel: "c".into(),
            sequence: 1,
            expected_rows: 2,
            payload: vec![1, 2, 3],
        };
        runtime.state.enqueue(&batch).unwrap();
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            columns: vec![super::super::types::SnowflakeColumn {
                attnum: 1,
                source_name: "id".into(),
                name: "id".into(),
                type_oid: 23,
                data_type: super::super::types::SnowflakeType::Number {
                    precision: 10,
                    scale: 0,
                },
                not_null: true,
            }],
            key_indexes: vec![0],
            relation_oid: 1,
        };
        let plan = TableSqlPlan::new(&schema, "INTERNAL").unwrap();
        (dir, runtime, batch, schema, plan, requests)
    }

    #[tokio::test]
    async fn restart_only_change_cannot_keep_revoked_credentials_live() {
        use crate::snowflake::config::Authentication;
        use crate::snowflake::http::AuthConfig;

        let (dir, mut runtime, batch, _, _, _) = fixture(vec![]).await;
        let allowed = dir.path().join("allowed");
        let token = allowed.join("token");
        runtime.config.policy.credential_dir = Some(allowed.clone());
        runtime.config.auth = Authentication::Oauth {
            token_file: token.clone(),
        };
        runtime.http = SnowflakeHttp::new(runtime.config.http_config().unwrap()).unwrap();
        let mut previous = runtime.config.clone();
        previous.policy.credential_dir = Some(dir.path().to_owned());
        previous.auth = Authentication::Oauth {
            token_file: dir.path().join("old"),
        };
        runtime.update_settings(&previous).unwrap();

        let mut next = runtime.config.clone();
        next.max_in_flight += 1;
        next.role = "OTHER".into();
        let err = runtime.update_settings(&next).unwrap_err();
        assert!(err.to_string().contains("restart"), "{err}");
        let active = runtime.http.cfg();
        assert_eq!(active.credential_dir.as_ref(), Some(&allowed));
        assert!(matches!(&active.auth, AuthConfig::OAuthTokenFile { path } if path == &token));
        assert_eq!(active.role.as_ref(), Some(&previous.role));
        assert!(runtime.update_settings(&next).is_err());
        previous.primary_role_only = !previous.primary_role_only;
        assert!(runtime.update_settings(&previous).is_err());
        assert!(Arc::ptr_eq(&active, &runtime.http.cfg()));
        next.policy.allowed_host_suffixes = vec!["proxy.example.internal".into()];
        assert!(runtime.update_settings(&next).is_err());
        assert_eq!(
            runtime.http.cfg().allowed_host_suffixes,
            next.policy.allowed_host_suffixes
        );
        assert_ne!(runtime.config.max_in_flight, next.max_in_flight);
        assert_eq!(runtime.state.pending().unwrap(), vec![batch]);
    }

    /// Answers every table-setup statement: a zero count for the ownership
    /// scan, and a view listing that names no view of ours
    const SETUP: &str = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","resultSetMetaData":{"rowType":[{"name":"name"},{"name":"comment"}],"partitionInfo":[{}]},"data":[["0"]]}"#;

    #[tokio::test]
    async fn run_prefix_separates_batch_ids_across_fresh_outboxes() {
        async fn first_batch(prefix: Option<&str>) -> DurableBatch {
            let (_dir, mut runtime, _, schema, _, requests) = fixture(vec![(200, SETUP); 8]).await;
            runtime.config.stage.run_prefix = prefix.map(str::to_owned);
            let row = SnowflakeRow {
                values: vec![crate::snowflake::types::SnowflakeValue::Number("1".into())],
                key: "key".into(),
                source_identity: "1".into(),
                relation_incarnation: 1,
                load_generation: 0,
                commit_lsn: 100,
                record_lsn: 100,
                row_ordinal: 1,
                event_id: "first".into(),
                deleted: false,
            };
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            runtime
                .enqueue_for_appliers(schema, vec![row], &tx)
                .await
                .unwrap();
            let id = rx.try_recv().unwrap();
            let batch = runtime.state.get_batch(&id).unwrap().unwrap();
            assert_eq!(batch.sequence, 1);
            requests.await.unwrap();
            batch
        }

        let legacy = first_batch(None).await;
        let expected = Sha256::new()
            .chain_update(1u64.to_be_bytes())
            .chain_update(&legacy.payload);
        assert_eq!(legacy.id, hex::encode(expected.finalize()));
        let first = first_batch(Some("trial_a")).await;
        let restarted = first_batch(Some("trial_a")).await;
        let next = first_batch(Some("trial_b")).await;
        assert_eq!(legacy.payload, first.payload);
        assert_eq!(first.payload, next.payload);
        assert_ne!(legacy.id, first.id);
        assert_eq!(first.id, restarted.id);
        assert_ne!(first.id, next.id);
    }

    async fn table_setup_statements(kind: LandingTables) -> Vec<String> {
        let (_dir, mut runtime, _, schema, _, requests) = fixture(vec![(200, SETUP); 8]).await;
        runtime.config.landing_tables = kind;
        runtime.ensure_schema(&schema).await.unwrap();
        // A second caller finds the table ready and sends nothing
        runtime.ensure_schema(&schema).await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 8);
        let plan = TableSqlPlan::new(&schema, &runtime.config.internal_schema).unwrap();
        // Bare object name: the request body JSON-escapes the quoting
        let landing = plan
            .landing_table
            .rsplit_once('.')
            .unwrap()
            .1
            .trim_matches('"')
            .to_owned();
        assert!(landing.ends_with("_LANDING"));
        let creates: Vec<_> = requests
            .iter()
            .filter(|r| r.contains("TABLE IF NOT EXISTS") && r.contains(&landing))
            .collect();
        assert_eq!(creates.len(), 1, "one landing table DDL");
        assert!(
            requests
                .iter()
                .any(|r| r.contains("CREATE PIPE IF NOT EXISTS") && r.contains(&landing)),
            "the streaming pipe loads the landing table"
        );
        requests
    }

    #[tokio::test]
    async fn table_setup_creates_permanent_landing_tables_by_default() {
        let requests = table_setup_statements(LandingTables::Permanent).await;
        assert!(requests.iter().all(|r| !r.contains("TRANSIENT")));
        assert!(requests.iter().all(|r| !r.contains("DATA_RETENTION")));
        for request in &requests {
            let tag = super::super::http::tests::request_query_tag(request);
            assert_eq!(tag["tenant"], "acme");
            let sql = super::super::http::tests::request_json(request)["statement"]
                .as_str()
                .unwrap()
                .to_owned();
            if sql.starts_with("CREATE SCHEMA") || sql.contains("_RECEIPTS") {
                assert_eq!(tag, json!({"tenant": "acme", "kind": "ddl"}));
            } else if sql.starts_with("SELECT ") || sql.starts_with("SHOW ") {
                assert_eq!(
                    tag,
                    json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "verify"})
                );
            } else {
                assert_eq!(
                    tag,
                    json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "ddl"})
                );
            }
        }
    }

    #[tokio::test]
    async fn transient_setting_changes_only_the_landing_table() {
        let requests = table_setup_statements(LandingTables::Transient).await;
        let transient: Vec<_> = requests
            .iter()
            .filter(|r| r.contains("TRANSIENT"))
            .collect();
        assert_eq!(transient.len(), 1, "state and receipts stay permanent");
        assert!(transient[0].contains("CREATE TRANSIENT TABLE IF NOT EXISTS"));
        assert!(transient[0].contains("_LANDING"));
        assert!(transient[0].contains("DATA_RETENTION_TIME_IN_DAYS = 0"));
        assert!(
            requests
                .iter()
                .any(|r| r.contains("_STATE") && r.contains("CREATE TABLE IF NOT EXISTS"))
        );
    }

    #[tokio::test]
    async fn incomplete_ingestion_never_submits_merge_or_retires_payload() {
        let (_dir, runtime, batch, _, plan, requests) =
            fixture(vec![(200, sql_result(json!([])))]).await;
        assert!(runtime.materialize(&batch, &plan).await.is_err());
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(super::super::state::BatchPhase::Queued)
        );
        assert_eq!(runtime.state.pending().unwrap().len(), 1);
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(!requests[0].contains("MERGE INTO"));
    }

    #[tokio::test]
    async fn failed_apply_keeps_verified_batch_for_recovery() {
        let (_dir, runtime, batch, _, plan, requests) = fixture(vec![
            (200, sql_result(json!([["2"]]))),
            (422, r#"{"code":"1001","message":"MERGE failed"}"#),
        ])
        .await;
        assert!(runtime.materialize(&batch, &plan).await.is_err());
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(super::super::state::BatchPhase::Verified)
        );
        assert_eq!(runtime.state.pending().unwrap().len(), 1);
        let requests = requests.await.unwrap();
        assert!(requests[1].contains("BEGIN TRANSACTION"));
        assert!(requests[1].contains("MERGE INTO"));
        assert!(requests[1].contains("INSERT INTO"));
        assert!(requests[1].contains("COMMIT"));
    }

    #[tokio::test]
    async fn committed_apply_requires_read_back_receipt_before_retiring_payload() {
        let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
        for receipt in [json!([]), json!([["2"]])] {
            let success = !receipt.as_array().unwrap().is_empty();
            let (_dir, runtime, batch, _, plan, requests) = fixture(vec![
                (200, sql_result(json!([["2"]]))),
                (200, parent),
                (200, child_result(2)),
                (200, child_result(3)),
                (200, child_result(4)),
                (200, child_result(5)),
                (200, sql_result(receipt)),
            ])
            .await;
            assert_eq!(runtime.materialize(&batch, &plan).await.is_ok(), success);
            assert_eq!(runtime.state.pending().unwrap().is_empty(), success);
            assert_eq!(requests.await.unwrap().len(), 7);
        }
    }

    fn live_batch(
        runtime: &SnowflakeRuntime,
        schema: &TableSchema,
        id: &str,
        sequence: u64,
    ) -> DurableBatch {
        let payload = Payload {
            schema: schema.clone(),
            rows: vec![],
            snapshot: None,
            pending_generation: None,
        };
        let batch = DurableBatch {
            id: id.into(),
            channel: "c".into(),
            sequence,
            expected_rows: 1,
            payload: serde_json::to_vec(&payload).unwrap(),
        };
        runtime.state.enqueue(&batch).unwrap();
        runtime.state.mark_verified(id).unwrap();
        batch
    }

    #[tokio::test]
    async fn live_merge_groups_verified_batches_and_followers_return_immediately() {
        let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
        let responses = vec![
            (200, sql_result(json!([]))),
            (200, parent),
            (200, child_result(2)),
            (200, child_result(3)),
            (200, child_result(4)),
            (200, child_result(5)),
            (200, sql_result(json!([["first", "1"], ["second", "1"]]))),
        ];
        let (_dir, mut runtime, _, schema, _plan, requests) = fixture(responses).await;
        runtime.config.merge_interval_ms = 1;
        let first = live_batch(&runtime, &schema, "first", 2);
        let second = live_batch(&runtime, &schema, "second", 3);
        let notify = Notify::new();
        runtime
            .materialize_live_group(&first, &schema, &notify)
            .await
            .unwrap();
        assert_eq!(
            runtime.state.phase(&first.id).unwrap(),
            Some(super::super::state::BatchPhase::Applied)
        );
        assert_eq!(
            runtime.state.phase(&second.id).unwrap(),
            Some(super::super::state::BatchPhase::Applied)
        );
        runtime.config.merge_interval_ms = 15_000;
        tokio::time::timeout(
            Duration::from_millis(100),
            runtime.materialize_live_group(&second, &schema, &notify),
        )
        .await
        .unwrap()
        .unwrap();
        let requests = requests.await.unwrap();
        assert!(requests[1].contains("MERGE INTO"));
        assert!(requests[1].contains("_WS_BATCH_ID IN ('first', 'second')"));
        assert!(requests[1].contains("WHEN NOT MATCHED THEN INSERT"));
        // One grouped read-back; the follower issued no SQL of its own
        assert_eq!(requests.len(), 7);
        assert!(requests[6].contains("BATCH_ID IN ('first', 'second')"));
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[0]),
            json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "receipt"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[1]),
            json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "merge"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[6]),
            json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "receipt"})
        );
    }

    #[tokio::test]
    async fn grouped_read_back_refuses_a_missing_receipt() {
        let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
        let (_dir, mut runtime, _, _, _plan, _requests) = fixture(vec![
            (200, sql_result(json!([]))),
            (200, parent),
            (200, child_result(2)),
            (200, child_result(3)),
            (200, child_result(4)),
            (200, child_result(5)),
            (200, sql_result(json!([["first", "1"]]))),
        ])
        .await;
        runtime.config.merge_interval_ms = 1;
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            relation_oid: 1,
            columns: vec![],
            key_indexes: vec![],
        };
        let first = live_batch(&runtime, &schema, "first", 2);
        let second = live_batch(&runtime, &schema, "second", 3);
        assert!(
            runtime
                .materialize_live_group(&first, &schema, &Notify::new())
                .await
                .is_err()
        );
        for id in [&first.id, &second.id] {
            assert_eq!(
                runtime.state.phase(id).unwrap(),
                Some(super::super::state::BatchPhase::Verified)
            );
        }
    }

    fn snapshot_batch(
        runtime: &SnowflakeRuntime,
        schema: &TableSchema,
        id: &str,
        sequence: u64,
        operation_id: &str,
    ) -> DurableBatch {
        let payload = Payload {
            schema: schema.clone(),
            rows: vec![],
            snapshot: Some(SnapshotTarget {
                operation_id: operation_id.into(),
                generation_id: 7,
            }),
            pending_generation: None,
        };
        let batch = DurableBatch {
            id: id.into(),
            channel: "c".into(),
            sequence,
            expected_rows: 1,
            payload: serde_json::to_vec(&payload).unwrap(),
        };
        runtime.state.enqueue(&batch).unwrap();
        runtime.state.mark_verified(id).unwrap();
        batch
    }

    #[tokio::test]
    async fn snapshot_group_merges_only_its_generation_including_earlier_sequences() {
        let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
        let (_dir, runtime, _, _, plan, requests) = fixture(vec![
            (200, parent),
            (200, child_result(2)),
            (200, child_result(3)),
            (200, child_result(4)),
            (200, child_result(5)),
            (200, sql_result(json!([["a", "1"], ["b", "1"], ["c", "1"]]))),
        ])
        .await;
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            relation_oid: 1,
            columns: vec![],
            key_indexes: vec![],
        };
        let earlier = snapshot_batch(&runtime, &schema, "a", 11, "op");
        let first = snapshot_batch(&runtime, &schema, "b", 12, "op");
        let later = snapshot_batch(&runtime, &schema, "c", 13, "op");
        let other = snapshot_batch(&runtime, &schema, "z", 14, "other-op");
        let live = live_batch(&runtime, &schema, "live", 15);
        let target = SnapshotTarget {
            operation_id: "op".into(),
            generation_id: 7,
        };
        runtime
            .materialize_snapshot_group(&first, &target, &schema, &plan)
            .await
            .unwrap();
        for batch in [&earlier, &first, &later] {
            assert_eq!(
                runtime.state.phase(&batch.id).unwrap(),
                Some(super::super::state::BatchPhase::Applied)
            );
        }
        for batch in [&other, &live] {
            assert_eq!(
                runtime.state.phase(&batch.id).unwrap(),
                Some(super::super::state::BatchPhase::Verified)
            );
        }
        let requests = requests.await.unwrap();
        assert!(requests[0].contains("_WS_BATCH_ID IN ('b', 'a', 'c')"));
        assert_eq!(requests.len(), 6);
        assert!(requests[5].contains("BATCH_ID IN ('b', 'a', 'c')"));
    }

    #[test]
    fn grouped_receipts_reject_duplicates_and_parse_counts() {
        let rows = vec![vec![json!("a"), json!("2")], vec![json!("b"), json!(3)]];
        let counts = group_receipts(&rows).unwrap();
        assert_eq!(counts.get("a"), Some(&2));
        assert_eq!(counts.get("b"), Some(&3));
        let dup = vec![vec![json!("a"), json!("2")], vec![json!("a"), json!("2")]];
        assert!(group_receipts(&dup).is_err());
        assert!(group_receipts(&[vec![json!("a")]]).is_err());
    }

    #[tokio::test]
    async fn failed_live_group_keeps_every_batch_verified() {
        let (_dir, mut runtime, _, _, _plan, _requests) = fixture(vec![
            (200, sql_result(json!([]))),
            (422, r#"{"code":"1001","message":"MERGE failed"}"#),
        ])
        .await;
        runtime.config.merge_interval_ms = 1;
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            relation_oid: 1,
            columns: vec![],
            key_indexes: vec![],
        };
        let first = live_batch(&runtime, &schema, "first", 2);
        let second = live_batch(&runtime, &schema, "second", 3);
        assert!(
            runtime
                .materialize_live_group(&first, &schema, &Notify::new())
                .await
                .is_err()
        );
        assert_eq!(
            runtime.state.phase(&first.id).unwrap(),
            Some(super::super::state::BatchPhase::Verified)
        );
        assert_eq!(
            runtime.state.phase(&second.id).unwrap(),
            Some(super::super::state::BatchPhase::Verified)
        );
    }

    #[tokio::test]
    async fn single_live_batch_waits_merge_interval_then_applies() {
        let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
        let (_dir, mut runtime, _, _, _plan, _requests) = fixture(vec![
            (200, sql_result(json!([]))),
            (200, parent),
            (200, child_result(2)),
            (200, child_result(3)),
            (200, child_result(4)),
            (200, child_result(5)),
            (200, sql_result(json!([["single", "1"]]))),
        ])
        .await;
        runtime.config.merge_interval_ms = 20;
        let schema = TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            relation_oid: 1,
            columns: vec![],
            key_indexes: vec![],
        };
        let first = live_batch(&runtime, &schema, "single", 2);
        let start = tokio::time::Instant::now();
        runtime
            .materialize_live_group(&first, &schema, &Notify::new())
            .await
            .unwrap();
        assert!(start.elapsed() >= Duration::from_millis(20));
    }

    #[tokio::test]
    async fn preflight_and_cleanup_tag_statements_without_row_data() {
        let stage_desc: &'static str = Box::leak(
            json!({
                "statementHandle": "00000000-0000-0000-0000-000000000001",
                "resultSetMetaData": {
                    "rowType": [
                        {"name": "parent_property"},
                        {"name": "property"},
                        {"name": "property_value"}
                    ],
                    "partitionInfo": [{}]
                },
                "data": [["STAGE_LOCATION", "URL", "[\"s3://test/test/\"]"]]
            })
            .to_string()
            .into_boxed_str(),
        );
        let (_dir, runtime, batch, schema, _, requests) = fixture(vec![
            (200, sql_result(json!([]))),
            (200, stage_desc),
            (200, sql_result(json!([["2"]]))),
            (200, sql_result(json!([]))),
            (200, sql_result(json!([]))),
        ])
        .await;
        runtime.preflight().await.unwrap();
        let payload = Payload {
            schema,
            rows: vec![],
            snapshot: None,
            pending_generation: None,
        };
        runtime.apply(&batch, &payload).await.unwrap();
        *runtime.last_cleanup.lock().unwrap() =
            Some(std::time::Instant::now() - Duration::from_secs(7200));
        runtime.clean_landing().await;
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[0]),
            json!({"tenant": "acme", "kind": "ddl"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[1]),
            json!({"tenant": "acme", "kind": "verify"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[2]),
            json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "receipt"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[3]),
            json!({"tenant": "acme", "schema": "PUBLIC", "table": "T", "kind": "cleanup"})
        );
        assert_eq!(
            super::super::http::tests::request_query_tag(&requests[4]),
            json!({"tenant": "acme", "kind": "cleanup"})
        );
    }

    #[tokio::test]
    async fn malformed_batch_payload_decode_omits_stored_values() {
        let (_dir, runtime, batch, _, _, _) = fixture(vec![]).await;
        runtime.state.mark_verified(&batch.id).unwrap();
        runtime.state.mark_applied(&batch.id).unwrap();
        let secret = "secret-sentinel";
        let malformed = DurableBatch {
            id: "bad-batch".into(),
            channel: "c".into(),
            sequence: 2,
            expected_rows: 1,
            payload: format!(r#"{{"schema":"{secret}","rows":[]}}"#).into_bytes(),
        };
        runtime.state.enqueue(&malformed).unwrap();
        let err = runtime.recover().await.unwrap_err().to_string();
        assert!(!err.contains(secret), "{err}");
        assert!(
            err.contains("decode durable Snowflake batch bad-batch: Data at line 1 column "),
            "{err}"
        );
    }
}
