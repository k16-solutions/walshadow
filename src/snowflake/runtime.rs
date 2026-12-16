//! Durable delivery coordinator. A source row is acknowledged only after a
//! verified, transactional current-state apply receipt exists in Snowflake.
use super::{
    delivery_stats::Transport,
    http::{ChannelRef, HttpConfig, QueryTag, SnowflakeHttp, StatementKind},
    retry::{BatchTable, Failure, Policy, Retries, log_detail},
    slot::RuntimeSlot,
    sql::{TableSqlPlan, quote_ident, quote_qualified_ident},
    stage::{self, StageWriter},
    state::{DurableBatch, StateIdentity, StateStore, VerifiedBatch, decode_payload},
    types::{SnowflakeRow, TableSchema},
};
use crate::{
    budget::{MemoryBudget, MemoryPermit, acquire_opt},
    emit::route::RouteSnapshot,
    schema::{RelDescriptor, RelName, SchemaEvent},
    snowflake::config::{LandingTables, SnowflakeConfig},
};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{Mutex, Notify, OnceCell, Semaphore};
use uuid::Uuid;
mod lifecycle;
mod merge_queue;
#[cfg(test)]
mod outages;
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

enum Replay {
    Recovery,
    Fresh,
    Retry,
}

#[derive(Default, Serialize, Deserialize)]
struct GenerationFloor {
    min_commit_lsn: Option<u64>,
    min_record_lsn: Option<u64>,
}

#[derive(Default)]
struct RecoveredRelation {
    schema_commit: u64,
    drop_commit: u64,
    truncate_record: u64,
    schema_seen: std::sync::atomic::AtomicBool,
}

impl RecoveredRelation {
    fn before(&self, commit_lsn: u64, record_lsn: u64) -> bool {
        (commit_lsn != 0 && commit_lsn < self.schema_commit.max(self.drop_commit))
            || (record_lsn != 0 && record_lsn < self.truncate_record)
    }
}

pub struct SnowflakeRuntime {
    pub config: SnowflakeConfig,
    pub state: Arc<StateStore>,
    pub source_identity: String,
    http: SnowflakeHttp,
    stage: OnceCell<StageWriter>,
    tables: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Per Named Channel lock, holding the continuation token of the last
    /// append this process made while every earlier append on it committed
    channels: Mutex<HashMap<String, Arc<Mutex<Option<String>>>>>,
    ready: Mutex<HashMap<String, Vec<u8>>>,
    recovered: std::sync::OnceLock<HashMap<u32, RecoveredRelation>>,
    /// Idempotent DDL shared by many tables (schemas, receipts), run once.
    shared_ddl: Mutex<std::collections::HashSet<String>>,
    in_flight: Semaphore,
    merge_in_flight: Semaphore,
    merge_notifies: Mutex<HashMap<String, Arc<Notify>>>,
    /// `ack_after = "outbox"`: ids of enqueued live batches for the applier
    /// pool, which reloads each payload from disk
    appliers: std::sync::OnceLock<async_channel::Sender<(String, bool)>>,
    /// Enqueued live batches the appliers have not finished
    outstanding: std::sync::atomic::AtomicU64,
    output: std::sync::OnceLock<MemoryBudget>,
    applied: Notify,
    retries: Arc<Retries>,
    /// (landing, receipts, schema, table) applied into since the last cleanup
    landed: std::sync::Mutex<std::collections::HashSet<(String, String, String, String)>>,
    last_cleanup: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Drop for SnowflakeRuntime {
    fn drop(&mut self) {
        self.retries.stop.cancel();
    }
}

impl std::fmt::Debug for SnowflakeRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnowflakeRuntime")
            .field("source_identity", &self.source_identity)
            .field("tenant", &self.tenant())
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
        let runtime = Self::bind(config, source_system_id, source_database, tenant).await?;
        runtime.preflight().await?;
        runtime.recover().await?;
        Ok(runtime)
    }

    pub async fn bind(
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
        let mut http = SnowflakeHttp::new(config.http_config()?)?;
        http.traffic = state.delivery.traffic.clone();
        let runtime = Arc::new(Self {
            in_flight: Semaphore::new(config.max_in_flight),
            merge_in_flight: Semaphore::new(config.merge_concurrency),
            merge_notifies: Mutex::new(HashMap::new()),
            config,
            retries: Arc::new(Retries::new(tenant, state.delivery.clone())),
            state,
            source_identity: format!("{source_system_id}:{source_database}"),
            http,
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            recovered: Default::default(),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            appliers: std::sync::OnceLock::new(),
            output: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        });
        if runtime.config.ack_after == crate::snowflake::config::AckAfter::Outbox {
            runtime.spawn_appliers()?;
        }
        Ok(runtime)
    }

    pub(crate) async fn start_tenant(&self) -> Result<()> {
        self.retries
            .admission_stop
            .run_until_cancelled(self.retries.run(Policy::Transport, |_| self.preflight()))
            .await
            .context(Failure::Shutdown)??;
        self.recover().await
    }

    pub(crate) fn output_budget(
        &self,
        pool: &crate::budget::TenantOutput,
        gauge: Arc<std::sync::atomic::AtomicU64>,
    ) -> MemoryBudget {
        self.output.get_or_init(|| pool.snowflake(gauge)).clone()
    }

    pub fn tenant(&self) -> &str {
        &self.retries.tenant
    }

    pub fn retry_status(&self) -> tokio::sync::watch::Receiver<super::retry::RetryStats> {
        self.retries.subscribe()
    }

    pub fn stop_retries_on_shutdown(&self, shutdown: tokio_util::sync::CancellationToken) {
        self.retries.stop_on_shutdown(shutdown);
    }

    pub fn stop_retries(&self) {
        self.retries.stop.cancel();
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
            self.http.update_config(next)?;
            self.retries.wake.notify_waiters();
            return Ok(());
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
            tenant: self.tenant(),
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
            tenant: self.tenant(),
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

    pub async fn prepare_start_table(
        &self,
        desc: &RelDescriptor,
        initial_load: &str,
        ready: bool,
    ) -> Result<()> {
        async {
            if initial_load != "none" {
                self.defer_publication(desc)?;
            }
            if ready {
                self.prewarm_table(desc).await?;
            }
            Ok(())
        }
        .await
        .inspect_err(|error| {
            tracing::warn!(
                target: "walshadow::tenant",
                sanitized_error = %log_detail(error),
                tenant = self.tenant(),
                schema = %desc.rel_name.namespace,
                table = %desc.rel_name.name,
                "start table prewarm failed; its opt-in retries",
            );
        })
    }

    pub async fn prewarm_table(&self, desc: &RelDescriptor) -> Result<()> {
        if self.defer_truncate_setup(desc)? {
            return Ok(());
        }
        self.lineage(desc)?;
        super::retry::DELIVERY_ATTEMPT
            .scope((), self.ensure_schema_once(&self.schema(desc)?))
            .await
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
        self.retries
            .run(Policy::Table(&schema.table), |_| {
                self.ensure_schema_once(schema)
            })
            .await
    }

    async fn ensure_schema_once(&self, schema: &TableSchema) -> Result<()> {
        let key = table_key(schema);
        ensure!(
            self.state
                .get_metadata(&format!("schema-retired/{key}"))?
                .is_none(),
            "Snowflake descriptor belongs to a retired schema generation"
        );
        let bytes = serde_json::to_vec(schema)?;
        if let Some(previous) = self.ready.lock().await.get(&key) {
            ensure!(previous == &bytes, Failure::SchemaMismatch);
            return Ok(());
        }
        let lock = self.table_lock(schema).await;
        let _guard = lock.lock().await;
        // Callers that queued behind the first setup find it done
        if let Some(previous) = self.ready.lock().await.get(&key) {
            ensure!(previous == &bytes, Failure::SchemaMismatch);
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
            self.record_digest(&verified_key, &schema_digest)?;
        }
        self.ready.lock().await.insert(key, bytes);
        Ok(())
    }

    /// Remember the view text now live, so a restart does not replace an
    /// unchanged view and reset its change tracking
    fn record_published_view(&self, schema: &TableSchema, view_sql: &str) -> Result<()> {
        self.record_digest(
            &format!("view-published/{}", table_key(schema)),
            &Sha256::digest(view_sql.as_bytes()),
        )
    }

    fn record_digest(&self, key: &str, digest: &[u8]) -> Result<()> {
        let previous = self.state.get_metadata(key)?;
        if previous.as_deref() != Some(digest) {
            ensure!(
                self.state
                    .compare_exchange_metadata(key, previous.as_deref(), digest)?,
                "Snowflake table digest changed concurrently"
            );
        }
        Ok(())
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

    pub(crate) fn block_schema(&self, oid: u32) {
        self.state
            .delivery
            .barriers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(oid);
    }

    pub async fn apply_schema_at(&self, event: &SchemaEvent, commit_lsn: u64) -> Result<()> {
        let barrier = match event {
            SchemaEvent::Added { .. } => None,
            SchemaEvent::Changed { old, .. } => Some(old.oid),
            SchemaEvent::Dropped { oid, .. } => Some(*oid),
        };
        if let Some(oid) = barrier {
            self.block_schema(oid);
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
                self.retries
                    .run(Policy::Table(&new.rel_name.name), |_| {
                        self.apply_schema_change(old, new, diff, commit_lsn)
                    })
                    .await
            }
            SchemaEvent::Dropped { oid, rel_name, .. } => {
                self.retries
                    .run(Policy::Table(&rel_name.name), |_| {
                        self.drop_relation_at(*oid, rel_name, commit_lsn)
                    })
                    .await
            }
        }?;
        if let Some(oid) = barrier {
            self.clear_schema_barrier(oid);
        }
        Ok(())
    }

    fn clear_schema_barrier(&self, oid: u32) {
        self.state
            .delivery
            .barriers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&oid);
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
        use futures::TryStreamExt;
        self.retries
            .run(Policy::Transport, |_| self.recover_schema_changes())
            .await?;
        let ids = self.state.pending_ids()?;
        if ids.is_empty() {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let total = ids.len();
        futures::stream::iter(ids.into_iter().map(Ok))
            .try_for_each_concurrent(self.config.max_in_flight.max(1), |id| async move {
                self.retries
                    .run(Policy::Batch(&id), |_| {
                        self.apply_saved(&id, Replay::Recovery)
                    })
                    .await
            })
            .await?;
        tracing::info!(
            target: "walshadow::snowflake",
            tenant = self.tenant(),
            batches = total,
            elapsed_secs = started.elapsed().as_secs_f64(),
            "replayed or scheduled durable batches",
        );
        Ok(())
    }

    pub async fn deliver(&self, schema: TableSchema, rows: Vec<SnowflakeRow>) -> Result<()> {
        self.deliver_batch(schema, rows, None, None)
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

    fn schedule(
        &self,
        queue: &async_channel::Sender<(String, bool)>,
        id: String,
        fresh: bool,
    ) -> Result<()> {
        ensure!(!self.retries.stop.is_cancelled(), Failure::Shutdown);
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        if queue.try_send((id, fresh)).is_err() {
            self.stop_retries();
            bail!("Snowflake applier pool stopped")
        }
        Ok(())
    }

    fn spawn_appliers(self: &Arc<Self>) -> Result<()> {
        let (tx, rx) = async_channel::unbounded();
        if self.appliers.set(tx).is_err() {
            return Ok(());
        }
        self.state
            .admission_stop
            .set(self.retries.admission_stop.clone())
            .map_err(|_| anyhow::anyhow!("state store already has an applier pool"))?;
        for _ in 0..self.config.max_in_flight {
            let runtime = Arc::downgrade(self);
            let retries = self.retries.clone();
            let rx = rx.clone();
            crate::task_scope::detach(async move {
                loop {
                    let job = tokio::select! {
                        () = retries.stop.cancelled() => return,
                        job = rx.recv() => job,
                    };
                    let Ok((id, fresh)) = job else { return };
                    let result = retries
                        .run(Policy::Outbox(&id), |first| {
                            let (runtime, id) = (&runtime, &id);
                            async move {
                                let runtime = runtime.upgrade().context(Failure::Shutdown)?;
                                let replay = if fresh && first {
                                    Replay::Fresh
                                } else {
                                    Replay::Retry
                                };
                                runtime
                                    .apply_saved(id, replay)
                                    .await
                                    .with_context(|| format!("apply Snowflake batch {id}"))
                            }
                        })
                        .await;
                    if result.is_err() {
                        return;
                    }
                    let Some(runtime) = runtime.upgrade() else {
                        return;
                    };
                    runtime.outstanding.fetch_sub(1, Ordering::AcqRel);
                    runtime.applied.notify_waiters();
                }
            });
        }
        Ok(())
    }

    /// Wait until every outbox batch handed to the appliers has applied: a
    /// schema change, truncate or drop must not race an older batch
    pub async fn quiesce(&self) -> Result<()> {
        loop {
            let applied = self.applied.notified();
            if self.outbox_outstanding() == 0 {
                return Ok(());
            }
            tokio::select! {
                () = self.retries.stop.cancelled() => bail!(Failure::Shutdown),
                () = applied => {},
            }
        }
    }

    /// Batches acknowledged to the source but not yet applied in Snowflake
    pub fn outbox_outstanding(&self) -> u64 {
        self.outstanding.load(Ordering::Acquire)
    }

    pub async fn deliver_snapshot(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        operation_id: &str,
    ) -> Result<String> {
        self.deliver_batch(schema, rows, Some(operation_id), None)
            .await
    }

    pub(crate) async fn deliver_batch(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        operation: Option<&str>,
        charge: Option<MemoryPermit>,
    ) -> Result<String> {
        let snapshot = operation
            .map(|operation_id| -> Result<_> {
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
                Ok(SnapshotTarget {
                    operation_id: operation_id.into(),
                    generation_id: generation.generation_id,
                })
            })
            .transpose()?;
        self.enqueue_delivery(
            Payload {
                schema,
                rows,
                snapshot,
                pending_generation: None,
            },
            charge,
        )
        .await
    }

    async fn enqueue_pending_delivery(
        &self,
        schema: TableSchema,
        rows: Vec<SnowflakeRow>,
        captured_generation: u64,
    ) -> Result<String> {
        self.enqueue_delivery(
            Payload {
                schema,
                rows,
                snapshot: None,
                pending_generation: Some(captured_generation),
            },
            None,
        )
        .await
    }

    async fn enqueue_delivery(
        &self,
        payload: Payload,
        charge: Option<MemoryPermit>,
    ) -> Result<String> {
        ensure!(
            !payload.rows.is_empty(),
            "cannot deliver an empty Snowflake batch"
        );
        self.ensure_schema(&payload.schema).await?;
        let channel = pipe_name(&payload.schema);
        let sequence = self.state.allocate_sequence(&channel)?;
        let bytes = serde_json::to_vec(&payload)?;
        let id = self.batch_id(sequence, &bytes);
        let batch = DurableBatch {
            id,
            channel,
            sequence,
            expected_rows: payload.rows.len() as u64,
            payload: bytes,
        };
        if let Some(queue) = self.appliers.get()
            && payload.snapshot.is_none()
            && payload.pending_generation.is_none()
        {
            let table = payload.schema.table;
            drop(payload.rows);
            let (batch, _) = self.enqueue_durable(batch, &table).await?;
            self.schedule(queue, batch.id.clone(), true)?;
            return Ok(batch.id);
        }
        let (batch, _applying) = self.enqueue_durable(batch, &payload.schema.table).await?;
        if let Some(snapshot) = &payload.snapshot {
            self.register_snapshot_batch(&snapshot.operation_id, &batch.id, &payload)
                .await?;
        }
        let id = batch.id.clone();
        let mut initial = Some((batch, payload, charge));
        self.retries
            .run(Policy::Batch(&id), |_| {
                let initial = initial.take();
                let id = &id;
                async move {
                    let Some((batch, payload, charge)) = initial else {
                        return self.apply_saved(id, Replay::Retry).await;
                    };
                    self.apply_once(batch, payload, charge, true).await
                }
            })
            .await?;
        Ok(id)
    }

    /// Persist off the async workers (several fsyncs), waiting for applied
    /// batches to release budget instead of failing when the outbox is full
    async fn enqueue_durable(
        &self,
        mut batch: DurableBatch,
        table: &str,
    ) -> Result<(DurableBatch, Option<super::state::ForegroundApply<'_>>)> {
        let mut waited = tokio::time::Instant::now();
        loop {
            let applying = self
                .appliers
                .get()
                .is_none()
                .then(|| self.state.foreground_apply());
            let state = self.state.clone();
            let result;
            (batch, result) = tokio::task::spawn_blocking(move || {
                let result = state.enqueue(&batch);
                (batch, result)
            })
            .await
            .context("Snowflake enqueue task")?;
            match result {
                Err(e) if e.is::<super::state::BudgetExceeded>() => {
                    drop(applying);
                    if waited.elapsed() >= Duration::from_secs(30) {
                        tracing::warn!(
                            target: "walshadow::snowflake",
                            tenant = self.tenant(), table, batch = %batch.id,
                            bytes = batch.payload.len(),
                            "outbox at its byte budget; delivery waits for applied batches",
                        );
                        waited = tokio::time::Instant::now();
                    }
                    tokio::select! {
                        biased;
                        () = self.retries.admission_stop.cancelled() => bail!(Failure::Shutdown),
                        () = self.state.space_released() => {},
                    }
                }
                other => return other.map(|()| (batch, applying)),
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
        let reclaimed = tokio::task::spawn_blocking(move || -> Result<(usize, u64)> {
            let manifests = state.gc_applied()?;
            let toast = state
                .toast_store()
                .gc_below(floor)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok((manifests, toast))
        })
        .await
        .context("Snowflake maintenance task")
        .and_then(|result| result);
        let (manifests, toast) = reclaimed.inspect_err(|_| {
            self.state.delivery.maintenance[1].fetch_add(1, Ordering::Relaxed);
        })?;
        if manifests > 0 || toast > 0 {
            tracing::debug!(
                target: "walshadow::snowflake",
                tenant = self.tenant(),
                manifests,
                toast_rows = toast,
                floor,
                "reclaimed Snowflake state",
            );
        }
        let success = self.clean_landing().await;
        let [completed, failed] = &self.state.delivery.maintenance;
        let result = if success { completed } else { failed };
        result.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Hourly: drop landing rows whose batch has an apply receipt (the
    /// receipt commits with the MERGE, and a retried batch checks its receipt
    /// before landing again), and receipts older than a week (only batches
    /// still unapplied locally are ever retried, and those are recent).
    /// Landing lookups filter by batch id, so an unpruned landing table makes
    /// every later batch scan the whole history
    async fn clean_landing(&self) -> bool {
        const EVERY: Duration = Duration::from_secs(3600);
        {
            let mut last = self.last_cleanup.lock().unwrap();
            match *last {
                Some(at) if at.elapsed() < EVERY => return true,
                None => {
                    *last = Some(std::time::Instant::now());
                    return true;
                }
                _ => *last = Some(std::time::Instant::now()),
            }
        }
        let mut success = true;
        let tables: Vec<_> = self.landed.lock().unwrap().drain().collect();
        let receipts: std::collections::BTreeSet<_> =
            tables.iter().map(|(_, r, _, _)| r.clone()).collect();
        for (landing, receipts_table, schema, table) in &tables {
            let sql = format!(
                "DELETE FROM {landing} l USING {receipts_table} r WHERE l._WS_BATCH_ID = r.BATCH_ID"
            );
            let tag = QueryTag {
                tenant: self.tenant(),
                schema: Some(schema),
                table: Some(table),
                kind: StatementKind::Cleanup,
            };
            if let Err(error) = self.prune_rows(&sql, tag).await {
                success = false;
                tracing::warn!(target: "walshadow::snowflake", tenant = self.tenant(), schema, table,
                    sanitized_error = %log_detail(&error), "landing cleanup failed; retried next hour");
                self.landed
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert((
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
            if let Err(error) = self
                .prune_rows(&sql, self.tag(StatementKind::Cleanup))
                .await
            {
                success = false;
                tracing::warn!(target: "walshadow::snowflake", tenant = self.tenant(),
                    sanitized_error = %log_detail(&error), "receipt pruning failed");
            }
        }
        if success && !tables.is_empty() {
            tracing::info!(target: "walshadow::snowflake", tenant = self.tenant(), tables = tables.len(), "landing tables pruned of applied batches");
        }
        success
    }

    async fn prune_rows(&self, sql: &str, tag: QueryTag<'_>) -> Result<()> {
        let result = self.http.execute_sql_once(sql, tag).await?;
        if let Some(count) = result
            .rows
            .first()
            .and_then(|row| row.first())
            .and_then(row_count)
        {
            self.state
                .delivery
                .pruned_rows
                .fetch_add(count, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn apply_saved(&self, id: &str, replay: Replay) -> Result<()> {
        let Some(bytes) = self.state.pending_payload_len(id)? else {
            return Ok(());
        };
        let charge = acquire_opt(self.output.get(), bytes.saturating_mul(2)).await;
        let Some(batch) = self.state.get_batch(id)? else {
            return Ok(());
        };
        let payload: Payload = decode_payload("batch", &batch.id, &batch.payload)?;
        if matches!(replay, Replay::Recovery)
            && let Some(queue) = self.appliers.get()
            && payload.snapshot.is_none()
            && payload.pending_generation.is_none()
        {
            return self.schedule(queue, batch.id, false);
        }
        self.ensure_schema_once(&payload.schema)
            .await
            .with_context(|| BatchTable(payload.schema.table.clone()))?;
        self.apply_once(batch, payload, charge, matches!(replay, Replay::Fresh))
            .await
    }

    /// `fresh`: enqueued by this process and never sent, so no earlier
    /// attempt can have landed or applied it and the receipt probe is skipped
    async fn apply_once(
        &self,
        batch: DurableBatch,
        payload: Payload,
        charge: Option<MemoryPermit>,
        fresh: bool,
    ) -> Result<()> {
        if self.state.phase(&batch.id)? == Some(super::state::BatchPhase::Applied) {
            return Ok(());
        }
        let plan = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
            .map_err(anyhow::Error::msg)?;
        let batch_id = tracing::enabled!(target: "walshadow::snowflake", tracing::Level::DEBUG)
            .then(|| batch.id.clone());
        self.apply_batch(batch, payload, charge, fresh, &plan)
            .await
            .with_context(|| BatchTable(plan.target_table.clone()))?;
        tracing::debug!(
            target: "walshadow::snowflake",
            tenant = self.tenant(),
            schema = %plan.target_schema,
            table = %plan.target_table,
            batch = batch_id.as_deref(),
            "Snowflake batch applied",
        );
        self.landed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((
                plan.landing_table,
                plan.receipts_table,
                plan.target_schema,
                plan.target_table,
            ));
        Ok(())
    }

    async fn apply_batch(
        &self,
        batch: DurableBatch,
        payload: Payload,
        charge: Option<MemoryPermit>,
        fresh: bool,
        plan: &TableSqlPlan,
    ) -> Result<()> {
        let _permit = self.in_flight.acquire().await?;
        if !fresh {
            let receipt = self
                .http
                .execute_sql_once(
                    &plan.receipt_sql(&batch.id),
                    self.plan_tag(plan, StatementKind::Receipt),
                )
                .await?;
            if self.check_receipts(receipt_exists(&receipt.rows, batch.expected_rows))? {
                crash_at!(ReceiptRead);
                self.mark_verified_or_applied(&batch.id, None)?;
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
        let transport = if ndjson.is_some() {
            Transport::Streaming
        } else {
            Transport::Copy
        };
        let result = async {
            self.land(&batch, &payload, fresh, plan, ndjson).await?;
            drop(_permit);
            self.materialize_landed(batch, payload, charge, transport)
                .await
        }
        .await;
        let transfers = self.state.delivery.transfer(transport);
        if result.is_ok() {
            transfers.succeeded.fetch_add(1, Ordering::Relaxed);
        } else {
            transfers.failed.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn land(
        &self,
        batch: &DurableBatch,
        payload: &Payload,
        fresh: bool,
        plan: &TableSqlPlan,
        ndjson: Option<Vec<u8>>,
    ) -> Result<()> {
        let Some(ndjson) = ndjson else {
            let stage = self
                .stage
                .get_or_try_init(|| async {
                    let mut writer = StageWriter::new(self.config.stage_writer_config()).await?;
                    writer.traffic = self.state.delivery.traffic.clone();
                    Ok::<_, anyhow::Error>(writer)
                })
                .await?;
            let file = stage
                .stage_batch(&batch.id, &payload.schema, &payload.rows)
                .await?;
            crash_at!(Staged);
            let sql = plan
                .copy_into_sql(
                    &payload.schema,
                    &self.config.stage.name,
                    &[file.relative_path],
                )
                .map_err(anyhow::Error::msg)?;
            let tag = self.plan_tag(plan, StatementKind::Copy);
            self.http
                .execute_sql(&sql, request_id(&batch.id, "copy"), tag)
                .await?;
            return Ok(());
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
                if status.last_committed_offset_token.as_deref() == Some(batch.id.as_str()) {
                    committed = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            ensure!(committed, Failure::CommitTimeout);
            // Kept only on success: any error above leaves it empty, forcing
            // the next append on this channel to reopen and reconcile
            *continuation = next_token;
        }
        Ok(())
    }

    /// Verify a batch whose rows reached the landing table, then merge it
    /// into the state its kind targets
    async fn materialize_landed(
        &self,
        mut batch: DurableBatch,
        mut payload: Payload,
        charge: Option<MemoryPermit>,
        transport: Transport,
    ) -> Result<()> {
        crash_at!(Landed);
        let (batch, payload) = (&mut batch, &mut payload);
        if payload.snapshot.is_none() && payload.pending_generation.is_none() {
            // The landing table holds the rows now, so free them and their
            // output charge before waiting for siblings to coalesce
            drop((
                charge,
                std::mem::take(&mut batch.payload),
                std::mem::take(&mut payload.rows),
            ));
            let landing_plan = TableSqlPlan::new(&payload.schema, &self.config.internal_schema)
                .map_err(anyhow::Error::msg)?;
            self.verify_batch(batch, &landing_plan, transport).await?;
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
            self.verify_batch(batch, &landing_plan, transport).await?;
            let lock = self.table_lock(&payload.schema).await;
            let _table_guard = lock.lock().await;
            if self.state.phase(&batch.id)? == Some(super::state::BatchPhase::Applied) {
                // A sibling's group committed and read back this receipt
                return Ok(());
            }
            let plan = self.generation_plan(&payload.schema, snapshot.generation_id)?;
            return self
                .merge_group(batch, &payload.schema, Some(snapshot), &plan)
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
        self.materialize(batch, &plan, transport).await
    }

    async fn materialize(
        &self,
        batch: &DurableBatch,
        plan: &TableSqlPlan,
        transport: Transport,
    ) -> Result<()> {
        self.verify_batch(batch, plan, transport).await?;
        let _merge_permit = self.merge_in_flight.acquire().await?;
        let _merge = self.state.delivery.merging(1, batch.expected_rows);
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
        crash_at!(Merged);
        let receipt = self
            .http
            .execute_sql_once(
                &plan.receipt_sql(&batch.id),
                self.plan_tag(plan, StatementKind::Receipt),
            )
            .await?;
        self.check_receipts(receipt_exists(&receipt.rows, batch.expected_rows).and_then(
            |found| {
                ensure!(found, Failure::ReceiptMissing);
                Ok(())
            },
        ))?;
        crash_at!(ReceiptRead);
        self.state.mark_applied(&batch.id)?;
        Ok(())
    }

    async fn verify_batch(
        &self,
        batch: &DurableBatch,
        plan: &TableSqlPlan,
        transport: Transport,
    ) -> Result<()> {
        let complete = self
            .http
            .execute_sql_once(
                &plan.batch_completeness_sql(&batch.id, batch.expected_rows),
                self.plan_tag(plan, StatementKind::Verify),
            )
            .await?;
        ensure!(
            receipt_exists(&complete.rows, batch.expected_rows)?,
            Failure::IncompleteBatch
        );
        self.mark_verified_or_applied(&batch.id, Some(transport))
    }

    fn mark_verified_or_applied(&self, id: &str, transport: Option<Transport>) -> Result<()> {
        if self.state.phase(id)? == Some(super::state::BatchPhase::Applied) {
            return Ok(());
        }
        let verified = match transport {
            Some(t) => self.state.mark_landed(id, t),
            None => self.state.mark_verified(id),
        };
        match verified {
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
        if self.check_receipts(receipt_exists(&receipt.rows, first.expected_rows))? {
            crash_at!(ReceiptRead);
            self.state.mark_applied(&first.id)?;
            return Ok(());
        }
        let deadline =
            tokio::time::Instant::now() + Duration::from_millis(self.config.merge_interval_ms);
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
        self.merge_group(first, schema, None, &plan).await
    }

    async fn merge_group(
        &self,
        first: &DurableBatch,
        schema: &TableSchema,
        snapshot: Option<&SnapshotTarget>,
        plan: &TableSqlPlan,
    ) -> Result<()> {
        let selected = merge_queue::select(self.state.clone(), first, schema, snapshot).await?;
        let _merge_permit = self.merge_in_flight.acquire().await?;
        let _merge = self.state.delivery.merging(
            selected.len(),
            selected.iter().map(|b| b.expected_rows).sum(),
        );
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

    fn check_receipts<T>(&self, result: Result<T>) -> Result<T> {
        result.inspect_err(|_| {
            self.state
                .delivery
                .receipt_failures
                .fetch_add(1, Ordering::Relaxed);
        })
    }

    /// Read every receipt of a committed group back in one statement before
    /// any batch is marked applied.
    async fn read_back_group(&self, plan: &TableSqlPlan, selected: &[VerifiedBatch]) -> Result<()> {
        crash_at!(Merged);
        let ids = selected.iter().map(|b| b.id.clone()).collect::<Vec<_>>();
        let result = self
            .http
            .execute_sql_once(
                &plan.receipts_sql_group(&ids).map_err(anyhow::Error::msg)?,
                self.plan_tag(plan, StatementKind::Receipt),
            )
            .await?;
        self.check_receipts(group_receipts(&result.rows).and_then(|counts| {
            for batch in selected {
                let count = counts
                    .get(batch.id.as_str())
                    .context(Failure::ReceiptMissing)?;
                ensure!(*count == batch.expected_rows, Failure::ReceiptMismatch);
            }
            Ok(())
        }))?;
        crash_at!(ReceiptRead);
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
/// Encoded rows at or past this size stage through S3 instead of streaming;
/// one streaming append carries at most 4 MB
const STREAMING_MAX_BYTES: usize = 3_500_000;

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
fn row_count(value: &serde_json::Value) -> Option<u64> {
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| value.as_u64())
}

fn receipt_exists(rows: &[Vec<serde_json::Value>], expected: u64) -> Result<bool> {
    let row = match rows {
        [] => return Ok(false),
        [row] => row,
        _ => bail!("duplicate Snowflake batch receipt"),
    };
    let [value] = row.as_slice() else {
        bail!("invalid Snowflake batch receipt");
    };
    let count = row_count(value).context("invalid Snowflake receipt count")?;
    ensure!(count == expected, Failure::ReceiptMismatch);
    Ok(true)
}

#[cfg(test)]
impl SnowflakeRuntime {
    pub(crate) async fn for_test(
        dir: &std::path::Path,
        responses: Vec<(u16, &'static str)>,
    ) -> (Self, tokio_util::task::AbortOnDropHandle<Vec<String>>) {
        Self::for_test_with_limit(dir, responses, 1_000_000).await
    }

    async fn for_test_with_limit(
        dir: &std::path::Path,
        responses: Vec<(u16, &'static str)>,
        limit: u64,
    ) -> (Self, tokio_util::task::AbortOnDropHandle<Vec<String>>) {
        let (url, requests) = super::http::tests::server(responses).await;
        let mut http = super::http::tests::client(url).await;
        let config: SnowflakeConfig = serde_json::from_value(serde_json::json!({
            "account_url": "https://test.snowflakecomputing.com",
            "user": "USER",
            "role": "ROLE",
            "warehouse": "WH",
            "database": "DB",
            "auth": {"method": "oauth", "token_file": "unused"},
            "state": {"directory": dir, "max_bytes": limit},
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
                limit,
            )
            .unwrap(),
        );
        http.traffic = state.delivery.traffic.clone();
        let runtime = Self {
            config,
            retries: Arc::new(Retries::new("acme", state.delivery.clone())),
            state,
            source_identity: "1".into(),
            http,
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            recovered: Default::default(),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            in_flight: Semaphore::new(1),
            merge_in_flight: Semaphore::new(4),
            merge_notifies: Mutex::new(HashMap::new()),
            appliers: std::sync::OnceLock::new(),
            output: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        };
        (runtime, requests)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;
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
        assert!(receipt_exists(&[vec![]], 2).is_err());
        assert!(receipt_exists(&[vec![json!(2), json!(2)]], 2).is_err());
        assert!(receipt_exists(&[vec![json!("2")]], 2).unwrap());
        assert!(receipt_exists(&[vec![json!("1")]], 2).is_err());
        assert!(receipt_exists(&[vec![json!(2)], vec![json!(2)]], 2).is_err());
        assert!(receipt_exists(&[vec![json!("2.0")]], 2).is_err());
    }
    #[test]
    fn retry_identifiers_are_stable_and_operation_scoped() {
        assert_eq!(request_id("a", "copy"), request_id("a", "copy"));
        assert_ne!(request_id("a", "copy"), request_id("a", "apply"));
    }

    pub(super) fn sql_result(rows: serde_json::Value) -> &'static str {
        statement(&["COUNT"], rows)
    }

    pub(super) fn statement(columns: &[&str], rows: serde_json::Value) -> &'static str {
        let fields: Vec<_> = columns.iter().map(|name| json!({"name":name})).collect();
        Box::leak(
            json!({"statementHandle":"00000000-0000-0000-0000-000000000001",
            "resultSetMetaData":{"rowType":fields,"partitionInfo":[{}]},"data":rows})
            .to_string()
            .into_boxed_str(),
        )
    }

    pub(super) fn child_result(id: u8) -> &'static str {
        Box::leak(
            sql_result(json!([]))
                .replace("000000000001", &format!("{id:012}"))
                .into_boxed_str(),
        )
    }

    pub(crate) async fn retrying_snapshot(
        dir: &std::path::Path,
        desc: &RelDescriptor,
    ) -> (
        Arc<SnowflakeRuntime>,
        TableSchema,
        [tokio_util::task::AbortOnDropHandle<Vec<String>>; 2],
    ) {
        let (runtime, requests) =
            SnowflakeRuntime::for_test(dir, vec![(200, SETUP), (200, sql_result(json!([["1"]])))])
                .await;
        let (stage, uploads) = stage::tests::local_stage(vec![(503, vec![])]).await;
        assert!(runtime.stage.set(stage).is_ok());
        let schema = runtime.schema(desc).unwrap();
        runtime
            .ready
            .lock()
            .await
            .insert(table_key(&schema), serde_json::to_vec(&schema).unwrap());
        (Arc::new(runtime), schema, [requests, uploads])
    }

    pub(crate) async fn test_outbox_runtime(
        dir: &std::path::Path,
        ready_schema: &TableSchema,
    ) -> (
        Arc<SnowflakeRuntime>,
        async_channel::Receiver<(String, bool)>,
    ) {
        test_outbox_runtime_with_limit(dir, ready_schema, 1_000_000).await
    }

    pub(crate) async fn test_outbox_runtime_with_limit(
        dir: &std::path::Path,
        ready_schema: &TableSchema,
        limit: u64,
    ) -> (
        Arc<SnowflakeRuntime>,
        async_channel::Receiver<(String, bool)>,
    ) {
        let (runtime, _) = SnowflakeRuntime::for_test_with_limit(dir, vec![], limit).await;
        runtime.ready.lock().await.insert(
            table_key(ready_schema),
            serde_json::to_vec(ready_schema).unwrap(),
        );
        let (tx, rx) = async_channel::unbounded();
        runtime.appliers.set(tx).unwrap();
        (Arc::new(runtime), rx)
    }

    async fn fixture(
        responses: Vec<(u16, &'static str)>,
    ) -> (
        tempfile::TempDir,
        SnowflakeRuntime,
        DurableBatch,
        TableSchema,
        TableSqlPlan,
        tokio_util::task::AbortOnDropHandle<Vec<String>>,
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
    pub(crate) const SETUP: &str = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","resultSetMetaData":{"rowType":[{"name":"name"},{"name":"comment"}],"partitionInfo":[{}]},"data":[["0"]]}"#;

    pub(crate) const STAGE_DESC: &str = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","resultSetMetaData":{"rowType":[{"name":"parent_property"},{"name":"property"},{"name":"property_value"}],"partitionInfo":[{}]},"data":[["STAGE_LOCATION","URL","[\"s3://test/test/\"]"]]}"#;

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
            let (tx, rx) = async_channel::unbounded();
            runtime.appliers.set(tx).unwrap();
            runtime.deliver(schema, vec![row]).await.unwrap();
            let (id, fresh) = rx.try_recv().unwrap();
            assert!(fresh);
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
        assert!(
            runtime
                .materialize(&batch, &plan, Transport::Streaming)
                .await
                .is_err()
        );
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
        assert!(
            runtime
                .materialize(&batch, &plan, Transport::Streaming)
                .await
                .is_err()
        );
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
            assert_eq!(
                runtime
                    .materialize(&batch, &plan, Transport::Streaming)
                    .await
                    .is_ok(),
                success
            );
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
    async fn recovered_receipt_probes_count_corruption_without_retiring_the_batch() {
        let responses = vec![
            (200, sql_result(json!([["wrong"]]))),
            (200, sql_result(json!([["3"]]))),
            (200, sql_result(json!([["1"]]))),
        ];
        let (_dir, runtime, _, schema, plan, requests) = fixture(responses).await;
        let batch = live_batch(&runtime, &schema, "recovery", 2);
        let probe = || {
            let payload = serde_json::from_slice(&batch.payload).unwrap();
            runtime.apply_batch(batch.clone(), payload, None, false, &plan)
        };
        probe().await.unwrap_err();
        assert_eq!(runtime.state.delivery.snapshot().receipt_failures, 1);
        runtime
            .materialize_live_group(&batch, &schema, &Notify::new())
            .await
            .unwrap_err();
        assert_eq!(runtime.state.delivery.snapshot().receipt_failures, 2);
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(super::super::state::BatchPhase::Verified)
        );
        probe().await.unwrap();
        assert_eq!(runtime.state.delivery.snapshot().receipt_failures, 2);
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(super::super::state::BatchPhase::Applied)
        );
        assert_eq!(requests.await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn verified_batch_with_receipt_skips_the_live_merge() {
        let (_dir, runtime, _, schema, _, requests) =
            fixture(vec![(200, sql_result(json!([["1"]])))]).await;
        let batch = live_batch(&runtime, &schema, "replayed", 2);
        runtime
            .materialize_live_group(&batch, &schema, &Notify::new())
            .await
            .unwrap();
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(super::super::state::BatchPhase::Applied)
        );
        let requests = requests.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].contains("SELECT EXPECTED_COUNT"));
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
        let stats = runtime.state.delivery.snapshot();
        assert_eq!(stats.receipt_failures, 0);
        assert_eq!(stats.merge_seconds.count, 1);
        assert_eq!(stats.merge_batches.sum, 2.0);
        assert_eq!(stats.merge_rows.sum, 2.0);
        assert_eq!(stats.merges, 0);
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
    async fn grouped_read_back_refuses_missing_and_corrupt_receipts() {
        for rows in [
            json!([["first", "1"]]),
            json!([["first", "1"], ["second", "2"]]),
            json!([["first", "not-a-count"]]),
        ] {
            let parent = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
            let (_dir, mut runtime, queued, _, _plan, _requests) = fixture(vec![
                (200, sql_result(json!([]))),
                (200, parent),
                (200, child_result(2)),
                (200, child_result(3)),
                (200, child_result(4)),
                (200, child_result(5)),
                (200, sql_result(rows)),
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
            let stats = runtime.state.delivery.snapshot();
            assert_eq!(stats.receipt_failures, 1);
            assert_eq!(stats.merge_seconds.count, 1);
            assert_eq!(stats.merges, 0);
            assert_eq!(stats.phases, [1, 2, 0]);
            assert_eq!(
                runtime.state.phase(&queued.id).unwrap(),
                Some(super::super::state::BatchPhase::Queued)
            );
            for id in [&first.id, &second.id] {
                assert_eq!(
                    runtime.state.phase(id).unwrap(),
                    Some(super::super::state::BatchPhase::Verified)
                );
            }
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
            .merge_group(&first, &schema, Some(&target), &plan)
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
    async fn delivery_scrapes_separate_tenants_and_retain_hard_errors_until_recovery() {
        use crate::ops::metrics::{MetricsSnapshot, render};

        let (_dir, runtime, batch, _, plan, requests) = fixture(vec![
            (429, "throttled"),
            (503, "unavailable"),
            (200, sql_result(json!([["2"]]))),
        ])
        .await;
        let idle_dir = tempfile::tempdir().unwrap();
        let (idle, idle_requests) = SnowflakeRuntime::for_test(idle_dir.path(), vec![]).await;
        let scrape = || {
            render(MetricsSnapshot {
                snowflake_retries: [
                    ("acme".into(), runtime.retry_status()),
                    ("quiet".into(), idle.retry_status()),
                ]
                .into(),
                ..Default::default()
            })
        };
        let queued = scrape();
        assert!(queued.contains(r#"walshadow_snowflake_batches{tenant="acme",phase="queued"} 1"#));
        assert!(queued.contains(r#"walshadow_snowflake_outbox_bytes{tenant="acme"} 3"#));
        runtime
            .verify_batch(&batch, &plan, Transport::Copy)
            .await
            .unwrap();
        let mut status = runtime.retry_status();
        let retries = runtime.retries.clone();
        let failure = crate::task_scope::spawn(async move {
            retries
                .run(Policy::Outbox("batch1"), |first| async move {
                    if first {
                        Err(Failure::ReceiptMismatch.into())
                    } else {
                        Ok(())
                    }
                })
                .await
        });
        status.wait_for(|s| s.failed == 1).await.unwrap();
        let merging = runtime.state.delivery.merging(1, 2);
        let busy = scrape();
        print!("{busy}");
        for sample in [
            r#"walshadow_snowflake_batches{tenant="acme",phase="verified"} 1"#,
            r#"walshadow_snowflake_batches{tenant="quiet",phase="verified"} 0"#,
            r#"walshadow_snowflake_apply_failed{tenant="acme"} 1"#,
            r#"walshadow_snowflake_apply_failed{tenant="quiet"} 0"#,
            r#"walshadow_snowflake_merges_in_flight{tenant="acme"} 1"#,
            r#"walshadow_snowflake_merges_in_flight{tenant="quiet"} 0"#,
            r#"walshadow_snowflake_merge_rows_sum{tenant="acme"} 2"#,
            r#"walshadow_snowflake_merge_batches_count{tenant="acme"} 1"#,
            r#"walshadow_snowflake_land_seconds_count{tenant="acme",transport="copy"} 1"#,
            r#"walshadow_snowflake_http_responses_total{tenant="acme",api="sql",code="503"} 1"#,
            r#"walshadow_snowflake_http_responses_total{tenant="acme",api="sql",code="429"} 1"#,
            r#"walshadow_snowflake_http_request_seconds_count{tenant="acme",api="sql"} 3"#,
            r#"walshadow_snowflake_http_request_seconds_sum{tenant="acme",api="sql"} "#,
            r#"walshadow_snowflake_credential_mtime_timestamp_seconds{tenant="quiet"} 0"#,
            r#"walshadow_snowflake_jwt_expiry_timestamp_seconds{tenant="quiet"} 0"#,
            r#"walshadow_snowflake_transport_retries_total{tenant="acme",op="submit",reason="server"} 1"#,
            r#"walshadow_snowflake_transport_retries_total{tenant="acme",op="submit",reason="throttled"} 1"#,
            r#"walshadow_snowflake_transport_retries_total{tenant="acme",op="batch",reason="hard"} 1"#,
            r#"walshadow_snowflake_s3_errors_total{tenant="quiet",op="put"} 0"#,
            r#"walshadow_snowflake_maintenance_runs_total{tenant="quiet",result="error"} 0"#,
            r#"walshadow_snowflake_generation_ops_total{tenant="quiet",op="drop",phase="retired"} 0"#,
            r#"walshadow_snowflake_batch_attempts_total{tenant="quiet",transport="streaming",result="success"} 0"#,
        ] {
            assert!(busy.contains(sample), "missing {sample}");
        }
        let mut descriptors = std::collections::HashSet::new();
        for line in busy
            .lines()
            .filter_map(|line| line.strip_prefix("# TYPE walshadow_snowflake_"))
        {
            assert!(
                descriptors.insert(line.split_once(' ').unwrap().0),
                "duplicate {line}"
            );
        }
        assert!(!busy.contains("batch1"));
        assert!(busy.lines().any(|line| {
            line.starts_with("walshadow_snowflake_http_request_seconds_bucket{")
                && line.contains(r#"le="+Inf""#)
                && line.ends_with(" 3")
        }));
        drop(merging);
        runtime.retries.wake.notify_waiters();
        failure.await.unwrap().unwrap();
        runtime.state.mark_applied(&batch.id).unwrap();
        let recovered = scrape();
        assert!(recovered.contains(r#"walshadow_snowflake_merges_in_flight{tenant="acme"} 0"#));
        assert!(recovered.contains(r#"walshadow_snowflake_apply_failed{tenant="acme"} 0"#));
        assert!(
            recovered.contains(r#"walshadow_snowflake_batches{tenant="acme",phase="applied"} 1"#)
        );
        assert_eq!(requests.await.unwrap().len(), 3);
        assert!(idle_requests.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_cleanup_is_reported_and_retried_without_counting_unconfirmed_rows() {
        let directory = tempfile::tempdir().unwrap();
        let (runtime, requests) = SnowflakeRuntime::for_test(
            directory.path(),
            vec![
                (403, "denied"),
                (200, sql_result(json!([["2"]]))),
                (200, sql_result(json!([[3]]))),
                (200, sql_result(json!([["0"]]))),
            ],
        )
        .await;
        let runtime = Arc::new(runtime);
        runtime.landed.lock().unwrap().insert((
            "LAND".into(),
            "RECEIPTS".into(),
            "PUBLIC".into(),
            "T".into(),
        ));
        for (counts, rows) in [([0, 1], 2), ([1, 1], 5)] {
            *runtime.last_cleanup.lock().unwrap() =
                Some(std::time::Instant::now() - Duration::from_secs(7200));
            runtime.maintain(10).await.unwrap();
            let stats = runtime.state.delivery.snapshot();
            assert_eq!(stats.maintenance, counts);
            assert_eq!(stats.pruned_rows, rows);
        }
        assert_eq!(requests.await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn preflight_and_cleanup_tag_statements_without_row_data() {
        let (_dir, runtime, batch, schema, _, requests) = fixture(vec![
            (200, sql_result(json!([]))),
            (200, STAGE_DESC),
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
        runtime
            .apply_once(batch, payload, None, false)
            .await
            .unwrap();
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
    async fn failed_cleanup_retains_the_table_for_the_next_pass() {
        let (_dir, runtime, batch, _, plan, requests) =
            fixture(vec![(403, "denied"), (403, "denied")]).await;
        let runtime = Arc::new(runtime);
        runtime.state.mark_verified(&batch.id).unwrap();
        runtime.state.mark_applied(&batch.id).unwrap();
        runtime.maintain(1).await.unwrap();
        let table = (
            plan.landing_table,
            plan.receipts_table,
            plan.target_schema,
            plan.target_table,
        );
        runtime.landed.lock().unwrap().insert(table.clone());
        *runtime.last_cleanup.lock().unwrap() =
            Some(std::time::Instant::now() - Duration::from_secs(7200));
        runtime.maintain(2).await.unwrap();
        assert!(runtime.landed.lock().unwrap().contains(&table));
        assert!(runtime.state.phase(&batch.id).unwrap().is_none());
        assert_eq!(requests.await.unwrap().len(), 2);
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
