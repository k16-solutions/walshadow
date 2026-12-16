//! One tenant's half of a session: everything bound to its source
//! databases. The pump, filter, shadow, slot and manifest stay shared in
//! `run_session`; each tenant brings its own shadow catalog and bridge
//! connections, descriptor logs, transaction buffer, pipeline, destination
//! and state directory, fed by the [`TenantRouter`](walshadow::tenant::router).
//!
//! The single-tenant layout is one tenant, [`LEGACY_TENANT`], whose
//! directory is the spill dir itself and which follows `[source] dbname`. A
//! declared tenant follows its own database. Either way a tenant follows
//! exactly one database

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use backon::{BackoffBuilder, ExponentialBuilder};
use foldhash::{HashMap, HashMapExt};
use tokio::sync::{Mutex, watch};
use tokio_postgres::types::Oid;
use tokio_util::task::AbortOnDropHandle;
use walrus::pg::backup::format_pg_lsn;
use walrus::pg::replication::conn::PgConfig;
use walshadow::boundary_hold::{
    BoundaryGateConfig, BoundaryHoldSink, BoundaryHoldStats, CatalogBoundaryGate, PendingDatabases,
};
use walshadow::config::ConfigResolver;
use walshadow::copy_backfill::BackfillTasks;
use walshadow::desc_log::DescriptorLog;
use walshadow::emit::pipeline::fatal::Fatal;
use walshadow::emit::stats::EmitterStats;
use walshadow::emitter_config::{EmitterConfig, SourceConn};
use walshadow::filter::shadow_relations::ShadowHeld;
use walshadow::manifest::SourceIdentity;
use walshadow::pg::socket_conninfo;
use walshadow::pipeline::ack::AckSnapshot;
use walshadow::pipeline::{PipelineConfig, PipelineHandle, TailKind};
use walshadow::pos::{Durable, EmitterAck, FilterDurable, Floor, Gate, Monotone, Pos, RawStart};
use walshadow::queueing_record_sink::QueueingRecordSink;
use walshadow::record::WAL_SEG_SIZE;
use walshadow::schema::RelName;
use walshadow::shadow_catalog::ShadowCatalog;
use walshadow::source_db::{DbLink, DbLinkConfig, SourceDb, SourceDbs};
use walshadow::task_scope::{self, TaskScope};
use walshadow::tenant::limits::LoadLimits;
use walshadow::tenant::reason::sanitized_detail;
use walshadow::tenant::router::{Eviction, RoutedTenant};
use walshadow::tenant::{DetachReason, LEGACY_TENANT, TenantDecl, TenantState, TenantsConfig};
use walshadow::timeline::TimelineHistory;
use walshadow::toastdb::ToastDb;
use walshadow::wal_stream::WalStream;
use walshadow::xact_buffer::{BufferingDecoderSink, SubxactTracker, XactBuffer};

use crate::args::{Args, TENANT_BRIDGES, build_emitter_config, positive_usize};
use crate::housekeeping::spawn_desc_log_gc;
use crate::metrics_publish::DbMetricSources;
use crate::session::{SessionTasks, temporary_slot::TenantWork};
use crate::shadow_proc::{ShadowOwner, open_shadow_sql_client};
use crate::sinks::DecoderXactPair;
use crate::source_db::{
    DescLogInputs, SourceDbInputs, build_source_db, metrics_only_db, open_db_desc_log,
};

/// One database a tenant follows
pub(crate) struct BootDb {
    pub name: String,
    /// Parsed config scoped to this database with its destination opened;
    /// `None` runs the metrics-only null tail
    pub emitter: Option<EmitterConfig>,
}

/// Everything a tenant needs from the session to open
pub(crate) struct TenantBoot<'a> {
    pub args: &'a Args,
    pub id: String,
    /// Followed databases in bridge socket order
    pub databases: Vec<BootDb>,
    /// Index into `databases` of the one whose settings the pipeline runs
    /// with and whose logs keep `dir` itself
    pub primary: usize,
    pub dir: PathBuf,
    pub emitter_stats: Arc<EmitterStats>,
    pub source_conn: SourceConn,
    /// Slot the pre-flight checks; the session's own, or none for a tenant
    pub preflight_slot: Option<String>,
    pub sysid: String,
    pub sysid_num: u64,
    pub source_major: u32,
    pub source_version_num: i32,
    pub start_timeline: u32,
    pub lineage: Vec<u32>,
    /// Where the pump resumes (boot) or the attachment position (attach)
    pub raw_start: Pos<RawStart>,
    pub aligned: Pos<Floor>,
    /// Prior progress exists, so the descriptor logs must too
    pub expect_log: bool,
    pub start_lsn_override: Option<Pos<RawStart>>,
    pub history_rx: watch::Receiver<Arc<TimelineHistory>>,
    pub shadow_state: Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
    pub smgr_markers: Arc<std::sync::Mutex<walshadow::filter::SmgrMarkers>>,
    pub xid_ceiling: Arc<walshadow::toast::xid_ceiling::XidCeiling>,
    /// Bridge socket base; database `i` of a multi-database tenant listens
    /// on its `i`th slice
    pub bridge_path: PathBuf,
    pub bridge_workers: usize,
    pub resume_floor: Arc<Monotone<Floor>>,
    pub shadow_toast_held: Option<ShadowHeld>,
    pub decoder_batch_size: usize,
    pub decoder_queue_capacity: usize,
    pub span_tracing: bool,
    /// Commits below this drain as nothing
    pub min_commit_lsn: u64,
    /// Attach with no table in scope; the table set arrives once the tenant
    /// is primed past every transaction it saw only part of
    pub priming: bool,
    /// Tables the tenant started with and their initial loads, re-applied
    /// so an unfinished load resumes
    pub activation_opt_ins: foldhash::HashMap<RelName, walshadow::runtime_config::TableRow>,
    /// Databases the shadow has yet to replay, attached by a session restart
    pub pending: PendingDatabases,
    /// Session I/O tracker, waited out before an attach restart reopens files
    pub io: tokio_util::task::TaskTracker,
    /// Session backfill scope; each tenant takes a child scope from it
    pub backfills: TaskScope,
    /// Registry the boundary gate publishes stalls to while the pump is parked
    pub metrics: walshadow::metrics::MetricsRegistry,
    /// Local TOAST store the session opened and the branch it resumed from,
    /// single-database layout only
    pub toastdb: Option<(ToastDb, SourceIdentity)>,
    pub limits: LoadLimits,
    /// Spill a full queue during destination retries. Only lag eviction
    /// bounds the spill, so this needs a lag limit
    pub retry_spill: bool,
}

/// Session parts every tenant shares, cloned into each [`TenantBoot`]
pub(crate) struct SessionShared {
    pub sysid: String,
    pub sysid_num: u64,
    pub source_conn: SourceConn,
    pub source_major: u32,
    pub source_version_num: i32,
    pub start_timeline: u32,
    pub lineage: Vec<u32>,
    pub history_rx: watch::Receiver<Arc<TimelineHistory>>,
    pub shadow_state: Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
    pub smgr_markers: Arc<std::sync::Mutex<walshadow::filter::SmgrMarkers>>,
    pub xid_ceiling: Arc<walshadow::toast::xid_ceiling::XidCeiling>,
    pub resume_floor: Arc<Monotone<Floor>>,
    pub decoder_batch_size: usize,
    pub decoder_queue_capacity: usize,
    pub span_tracing: bool,
    pub io: tokio_util::task::TaskTracker,
    pub backfills: TaskScope,
    pub metrics: walshadow::metrics::MetricsRegistry,
    pub limits: LoadLimits,
    pub shutdown: tokio_util::sync::CancellationToken,
}

pub(crate) async fn stream_emitter(
    args: &Args,
    merged: &toml::Table,
    sysid: u64,
    dbname: &str,
    tenant: Option<(&str, (usize, usize))>,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<Option<EmitterConfig>> {
    let config = crate::runtime_cfg::or_signal(
        shutdown,
        build_emitter_config(args, merged, sysid, dbname, tenant),
    )
    .await?;
    if let Some(runtime) = config.as_ref().and_then(|cfg| cfg.snowflake.get()) {
        runtime.stop_retries_on_shutdown(shutdown.clone());
    }
    Ok(config)
}

impl SessionShared {
    /// A boot with the session's defaults, following one database over a
    /// tenant bridge pool
    #[allow(clippy::too_many_arguments)]
    pub fn boot<'a>(
        &self,
        args: &'a Args,
        id: String,
        db: BootDb,
        dir: PathBuf,
        emitter_stats: Arc<EmitterStats>,
        raw_start: Pos<RawStart>,
        aligned: Pos<Floor>,
    ) -> TenantBoot<'a> {
        let tenant_workers = TENANT_BRIDGES.get().map_or(2, |&(w, _)| w);
        TenantBoot {
            args,
            bridge_path: walshadow::shadow::tenant_bridge_socket(
                &args.bridge_socket_path(),
                &db.name,
            ),
            bridge_workers: tenant_workers,
            id,
            databases: vec![db],
            primary: 0,
            dir,
            emitter_stats,
            source_conn: self.source_conn.clone(),
            preflight_slot: None,
            sysid: self.sysid.clone(),
            sysid_num: self.sysid_num,
            source_major: self.source_major,
            source_version_num: self.source_version_num,
            start_timeline: self.start_timeline,
            lineage: self.lineage.clone(),
            raw_start,
            aligned,
            expect_log: false,
            start_lsn_override: None,
            history_rx: self.history_rx.clone(),
            shadow_state: self.shadow_state.clone(),
            smgr_markers: self.smgr_markers.clone(),
            xid_ceiling: self.xid_ceiling.clone(),
            resume_floor: self.resume_floor.clone(),
            shadow_toast_held: None,
            decoder_batch_size: self.decoder_batch_size,
            decoder_queue_capacity: self.decoder_queue_capacity,
            span_tracing: self.span_tracing,
            min_commit_lsn: 0,
            priming: false,
            activation_opt_ins: Default::default(),
            pending: PendingDatabases::default(),
            io: self.io.clone(),
            backfills: self.backfills.clone(),
            metrics: self.metrics.clone(),
            toastdb: None,
            limits: self.limits.clone(),
            retry_spill: false,
        }
    }

    /// Parse a tenant's effective config and open its destination
    pub async fn tenant_emitter(
        &self,
        args: &Args,
        merged: &toml::Table,
        tenants: &walshadow::tenant::TenantsConfig,
        decl: &walshadow::tenant::TenantDecl,
    ) -> Result<BootDb> {
        let effective = decl.effective_table(merged);
        let mut cfg = stream_emitter(
            args,
            &effective,
            self.sysid_num,
            &decl.dbname,
            Some((
                decl.id.as_str(),
                (tenants.decoder_pool_size, tenants.inserter_pool_size),
            )),
            &self.shutdown,
        )
        .await
        .with_context(|| format!("tenant {}: config", decl.id))?;
        if let Some(cfg) = &mut cfg {
            self.limits.configure_emitter(cfg);
            anyhow::ensure!(
                !cfg.toast.mode.is_shadow(),
                "tenant {}: [toast] mode = shadow is single-database only",
                decl.id
            );
            anyhow::ensure!(
                cfg.databases.len() <= 1,
                "tenant {}: a tenant follows one database; `[database.*]` entries belong \
                 to the single-tenant layout",
                decl.id
            );
            if cfg.snowflake.is_none() {
                walshadow::ch_ddl::ensure_boot_database(cfg)
                    .await
                    .with_context(|| {
                        format!(
                            "tenant {}: reach ClickHouse {}:{}",
                            decl.id, cfg.conn.host, cfg.conn.port
                        )
                    })?;
            }
        }
        Ok(BootDb {
            name: decl.dbname.clone(),
            emitter: cfg,
        })
    }
}

/// Name every tenant database to shadow, whose launcher starts or stops their
/// bridge pools on reload
pub(crate) async fn publish_tenant_bridges(
    shadow_owner: &ShadowOwner,
    dbnames: Vec<String>,
) -> Result<()> {
    let shadow = shadow_owner.shadow().clone();
    tokio::task::spawn_blocking(move || shadow.set_tenant_databases(&dbnames))
        .await
        .context("tenant bridge list task")?
        .context("publish tenant databases to shadow")?;
    Ok(())
}

/// Start tables as the resolver's opt-in rows
pub(crate) fn start_opt_ins(
    tables: &[walshadow::tenant::StartTable],
) -> foldhash::HashMap<RelName, walshadow::runtime_config::TableRow> {
    tables
        .iter()
        .map(|t| {
            (
                RelName::new(&t.namespace, &t.name),
                walshadow::runtime_config::TableRow {
                    replicate: Some(true),
                    initial_load: Some(t.initial_load.clone()),
                    ..Default::default()
                },
            )
        })
        .collect()
}

pub(crate) struct Tenant {
    pub id: String,
    /// Primary database: the one a declared tenant follows
    pub dbname: String,
    pub db_oid: u32,
    /// Every followed database, primary included
    pub db_oids: Vec<u32>,
    pub dir: PathBuf,
    /// Shadow catalog session in the primary database
    pub catalog: Arc<Mutex<ShadowCatalog>>,
    /// Bridge pools, one per followed database, for the status line
    pub bridges: Vec<(String, Arc<walshadow::bridge::Bridge>)>,
    pub oracle: Option<Arc<walshadow::oracle::Oracle>>,
    pub xact_buffer: Arc<Mutex<XactBuffer>>,
    pub emitter_ack: Arc<Monotone<EmitterAck>>,
    /// Primary database's descriptor log
    pub desc_log: Arc<DescriptorLog>,
    pub decoder_stats: Arc<walshadow::decoder_sink::DecoderStats>,
    pub emitter_stats: Option<Arc<EmitterStats>>,
    pub boundary_hold_stats: Arc<BoundaryHoldStats>,
    /// `database=`-labelled metric sources, one per followed database
    pub metrics_dbs: Vec<DbMetricSources>,
    pub pipeline: Option<PipelineHandle>,
    pub backfills: BackfillTasks,
    pub ack_probe: watch::Receiver<AckSnapshot>,
    /// Primary database's resolver: pause, source endpoint, tenant reloads
    pub config_resolver: Option<Arc<ConfigResolver>>,
    /// Every followed database's resolver, primary first
    pub config_resolvers: Vec<Arc<ConfigResolver>>,
    pub snowflake: Option<Arc<walshadow::snowflake::runtime::SnowflakeRuntime>>,
    pub span_registry: Option<walshadow::trace::TxnSpanRegistry>,
    /// Reorder's TOAST resolver: its batched store mirror flushes before the
    /// session publishes a floor past the rows it holds
    pub mirror_resolver: walshadow::toast::ToastResolver,
    /// Pruners' floor: the session joins every persisted resume floor
    gc_floor: Option<Monotone<Floor>>,
    gc_tasks: Vec<tokio::task::JoinHandle<()>>,
    pub gc_fatal: Fatal,
    _snowflake_maintenance: Option<AbortOnDropHandle<()>>,
    ready: Option<Arc<AtomicBool>>,
}

pub(crate) async fn stop_while_parked(
    tenants: &[Tenant],
    shutdown: &tokio_util::sync::CancellationToken,
) -> &'static str {
    use futures::StreamExt;
    shutdown.cancelled().await;
    let mut parked: futures::stream::FuturesUnordered<_> = tenants
        .iter()
        .map(|t| async move {
            let mut hold = t.boundary_hold_stats.parked.subscribe();
            tokio::select! {
                _ = hold.wait_for(|&active| active) => "catalog boundary hold",
                () = t.backfills.stalled_seed() => "TOAST seed",
            }
        })
        .collect();
    let Some(reason) = parked.next().await else {
        return std::future::pending().await;
    };
    reason
}

impl Tenant {
    /// Lowest position a restart must replay from for this tenant
    pub async fn resume_safe(&self) -> Pos<walshadow::pos::ResumeSafe> {
        let mut b = self.xact_buffer.lock().await;
        b.resume_safe_lsn(self.emitter_ack.get())
    }

    /// Hand a persisted resume floor to this tenant's pruners
    pub fn publish_floor(&self, floor: Durable<Floor>) {
        if let Some(gc) = &self.gc_floor {
            gc.publish(floor);
        }
    }

    /// Floor this tenant's descriptor logs prune against, until detach
    pub fn gc_floor(&self) -> Option<&Monotone<Floor>> {
        self.gc_floor.as_ref()
    }

    /// First fatal error the tenant's pipeline or pruners raised
    pub fn fatal(&self) -> Option<String> {
        self.pipeline
            .as_ref()
            .and_then(|p| p.fatal.message())
            .or_else(|| self.gc_fatal.message())
    }

    /// Bridge status per followed database
    pub fn bridge_line(&self) -> String {
        self.bridges
            .iter()
            .map(|(name, bridge)| format!("{name}={}", bridge.stats.summary()))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Drain the tenant: its queue (when still attached), then the pipeline
    /// cascade, then its pruners. Returns the final resume-safe position
    pub async fn shutdown(
        mut self,
        sink: Option<BoundaryHoldSink>,
    ) -> Result<Pos<walshadow::pos::ResumeSafe>> {
        if let Some(sink) = sink {
            self.backfills
                .drain_queue(sink.close())
                .await
                .with_context(|| format!("tenant {}: drain queueing decoder sink", self.id))?;
        }
        if let Some(pipeline) = self.pipeline.take() {
            pipeline.join().await.map_err(|m| {
                anyhow::anyhow!(
                    "tenant {}: decode+insert pipeline drain failed: {m}",
                    self.id
                )
            })?;
        }
        let resume_safe = self.resume_safe().await;
        // Close the floor channel and join: nothing else may own a
        // desc_log.ckpt after the session returns
        drop(self.gc_floor.take());
        for task in self.gc_tasks.drain(..) {
            task.await.ok();
        }
        if let Some(msg) = self.gc_fatal.message() {
            anyhow::bail!("tenant {}: {msg}", self.id);
        }
        Ok(resume_safe)
    }

    /// Stop without draining: an evicted tenant's destination is what
    /// stalled, so waiting for it would stall the session too
    pub fn abandon(mut self) {
        if let Some(runtime) = &self.snowflake {
            runtime.stop_retries();
        }
        drop(self.gc_floor.take());
        for task in self.gc_tasks.drain(..) {
            task.abort();
        }
        drop(self.pipeline.take());
    }
}

/// Open a tenant: connect each database's catalog and bridge, open their
/// descriptor logs, the buffer and pipeline, and return the hold sink the
/// router feeds
pub(crate) async fn open_tenant(
    boot: TenantBoot<'_>,
    tasks: Option<&mut SessionTasks>,
) -> Result<(Tenant, BoundaryHoldSink)> {
    let TenantBoot {
        args,
        id,
        databases,
        primary,
        dir,
        emitter_stats,
        source_conn,
        preflight_slot,
        sysid,
        sysid_num,
        source_major,
        source_version_num,
        start_timeline,
        lineage,
        raw_start,
        aligned,
        expect_log,
        start_lsn_override,
        history_rx,
        shadow_state,
        smgr_markers,
        xid_ceiling,
        bridge_path,
        bridge_workers,
        resume_floor,
        shadow_toast_held,
        decoder_batch_size,
        decoder_queue_capacity,
        span_tracing,
        min_commit_lsn,
        priming,
        activation_opt_ins,
        pending,
        io,
        backfills,
        metrics,
        toastdb,
        limits,
        retry_spill,
    } = boot;
    let mut tasks = tasks;
    tokio::fs::create_dir_all(&dir)
        .await
        .with_context(|| format!("create tenant dir {}", dir.display()))?;
    let legacy = id == LEGACY_TENANT;
    // The database whose logs keep `dir` itself. A single-database layout
    // following a stand-in keeps the root for `[source] dbname`
    let root_db = if legacy {
        source_conn.dbname.clone()
    } else {
        databases[primary].name.clone()
    };

    // Connect bridge and shadow catalog before START_REPLICATION so the
    // tracker→drain wire is hot from the first record. One pair per followed
    // database: catalog reads and value conversion answer from the database
    // that wrote the bytes
    let connect_budget = Duration::from_secs(args.shadow_connect_timeout);
    let socket_dir = args
        .shadow_socket_dir
        .to_str()
        .context("shadow-socket-dir not UTF-8")?;
    let mut db_conns: Vec<DbLink> = Vec::with_capacity(databases.len());
    for (index, db) in databases.into_iter().enumerate() {
        let conninfo = socket_conninfo(socket_dir, args.shadow_port, &args.shadow_user, &db.name);
        db_conns.push(
            DbLink::connect(DbLinkConfig {
                name: &db.name,
                index,
                workers: bridge_workers,
                bridge_path: &bridge_path,
                shadow_conninfo: &conninfo,
                budget: connect_budget,
                emitter: db.emitter,
            })
            .await
            .with_context(|| format!("tenant {id}: connect database {}", db.name))?,
        );
    }
    let primary_oid = db_conns[primary].oid;
    let dbname = db_conns[primary].name.clone();

    // Every followed database's source SQL session: runtime-config seeds and
    // pre-flight read the tenant's database, not the admin one the pump
    // connects to
    if !args.skip_preflight {
        // The source holds the root database even while the shadow follows
        // a stand-in for it
        let mut primary_cfg = source_conn.to_pg_config();
        primary_cfg.database = root_db.clone();
        let source_sql = open_sql_client_waiting(&id, &primary_cfg, connect_budget)
            .await
            .with_context(|| format!("tenant {id}: source SQL session on database {root_db}"))?;
        let shadow_sql = open_shadow_sql_client(
            &args.shadow_socket_dir,
            args.shadow_port,
            &args.shadow_user,
            &dbname,
        )
        .await?;
        let mut report = walshadow::preflight::run(walshadow::preflight::Inputs {
            source_version_num,
            source_sql: &source_sql,
            shadow_sql: &shadow_sql,
            slot: preflight_slot.as_deref(),
            ch_config: db_conns[primary].emitter.as_ref(),
        })
        .await
        .with_context(|| format!("tenant {id}: pre-flight probe"))?;
        // Relations of another database resolve over a connection to it
        for (i, conn) in db_conns.iter().enumerate() {
            if i == primary {
                continue;
            }
            let Some(cfg) = &conn.emitter else {
                continue;
            };
            let client = crate::source_db::open_source_sql_client(&source_conn, &conn.name)
                .await
                .with_context(|| format!("source sql for database {}", conn.name))?;
            report.errors.extend(
                walshadow::preflight::mapped_relations(&client, cfg)
                    .await
                    .with_context(|| format!("pre-flight probe for database {}", conn.name))?,
            );
        }
        report
            .into_result()
            .with_context(|| format!("tenant {id}: pre-flight rejected"))?;
        tracing::info!(target: "walshadow::preflight", tenant = %id, "pre-flight passed");
    }

    let oracle = Some(Arc::new(
        walshadow::oracle::Oracle::per_database(
            db_conns
                .iter()
                .map(|conn| (conn.oid, conn.bridge.clone()))
                .collect(),
        )
        .with_xid_ceiling(xid_ceiling)
        .with_replay_wake(shadow_state.lock().await.applied()),
    ));

    // Cursor records completed drains atomically; replay WAL to rebuild
    // pending transactions after clearing scratch at startup. Each tenant
    // clears only its own scratch, laid out like its durable dir
    let scratch = walshadow::tenant::tenant_dir(&args.scratch_dir(), &id);
    let xact_buf_cfg = limits.xact_config(scratch.clone(), db_conns[primary].emitter.as_ref());
    // Txn-span registry, shared by pump + decoder + buffer; `Some` only with OTLP on
    let span_registry = span_tracing.then(walshadow::trace::TxnSpanRegistry::new);
    let mut xact_buffer = XactBuffer::new(xact_buf_cfg)
        .context("initialize transaction buffer and scratch directory")?;
    if let Some(reg) = &span_registry {
        xact_buffer = xact_buffer.with_span_registry(reg.clone());
    }
    xact_buffer
        .clear_scratch_dir()
        .context("clear scratch directory")?;
    xact_buffer.set_min_commit_lsn(min_commit_lsn);
    tracing::info!(
        target: "walshadow",
        tenant = %id,
        spill_dir = %dir.display(),
        scratch_dir = %xact_buffer.scratch_dir().display(),
        xact_buffer_max = limits.xact_buffer_max,
        min_commit_lsn = %format_pg_lsn(min_commit_lsn),
        "spill and scratch directories ready",
    );
    let xact_buffer = Arc::new(Mutex::new(xact_buffer));

    let pending_catalog = Arc::new(walshadow::pending::PendingCatalog::default());
    // One log per database, each in its own subdirectory; the root database
    // keeps the tenant dir so a single-database resume reads where it wrote
    let db_dir = |conn: &DbLink| {
        if conn.name == root_db {
            dir.clone()
        } else {
            dir.join(format!("db-{}", conn.oid))
        }
    };
    let mut desc_logs: Vec<Arc<DescriptorLog>> = Vec::with_capacity(db_conns.len());
    for conn in &db_conns {
        let log_dir = db_dir(conn);
        tokio::fs::create_dir_all(&log_dir)
            .await
            .with_context(|| format!("create descriptor log dir {}", log_dir.display()))?;
        desc_logs.push(
            open_db_desc_log(DescLogInputs {
                args,
                dir: &log_dir,
                dbname: &conn.name,
                catalog: &conn.catalog,
                identity: walshadow::desc_log::DescLogIdentity {
                    pg_major: source_major,
                    system_id: sysid.clone(),
                    // Resume branch, which a crossing moves without moving the
                    // log: the stored header names wherever the log last
                    // rewrote itself, so `lineage` is what places it
                    timeline: start_timeline,
                    db_oid: conn.oid,
                    wal_seg_size: WAL_SEG_SIZE as u32,
                },
                lineage: &lineage,
                manifest_present: expect_log,
                start_lsn_override,
                raw_start,
                aligned,
            })
            .await
            .with_context(|| format!("tenant {id}: descriptor log"))?,
        );
    }
    let desc_log = desc_logs[primary].clone();
    let all_desc_logs = walshadow::desc_log::DescriptorLogs::new(desc_logs.clone());

    let stash_live = xact_buffer.lock().await.stash_live();
    let mut decoder =
        BufferingDecoderSink::new(all_desc_logs, xact_buffer.clone()).with_stash_live(stash_live);
    if let Some(schema) = db_conns[primary]
        .emitter
        .as_ref()
        .and_then(|c| c.runtime_config_schema.as_deref())
    {
        decoder = decoder.with_config_schema(Arc::from(schema));
    }
    if let Some(reg) = &span_registry {
        decoder = decoder.with_span_registry(reg.clone());
    }
    let decoder_stats_handle = decoder.stats_handle();

    let mut emitter_stats_handle: Option<Arc<EmitterStats>> = None;
    // Seed at resume point so first status write cannot replace persisted ack
    // with zero before WAL re-read catches up
    let emitter_ack = Arc::new(Monotone::<EmitterAck>::new(raw_start.retag()));
    // Deferred retires queued before a stop; entries below `aligned` never
    // replay their drop, so the post-spawn flush below is their only route
    // to the wipe. Loaded in metrics-only runs too (inert without a chunk
    // store), preserved for a later CH run over the same spill dir.
    let retires = walshadow::toast_retire::RetireLedger::load(&dir, sysid_num)
        .await
        .context("load toast retire ledger")?;
    // Pending tables a bootstrap or backup pass left holding undecided rows.
    // Settling needs ClickHouse, so a metrics-only run leaves the ledger for
    // a later CH run over the same spill dir
    let pending_rows = walshadow::visibility_pending::PendingLedger::load(&dir, sysid_num)
        .await
        .context("load pending visibility ledger")?
        .shared();
    let mut config_resolvers: Vec<Arc<ConfigResolver>> = Vec::new();
    let mut resolvers_by_db: HashMap<Oid, Arc<ConfigResolver>> = HashMap::new();
    let mut copy_backfillers: HashMap<Oid, Arc<walshadow::copy_backfill::CopyBackfiller>> =
        HashMap::new();
    let backfills = BackfillTasks::new(&backfills);

    let snowflake = db_conns[primary]
        .emitter
        .as_ref()
        .and_then(|c| c.snowflake.get());
    let mut startup = None;
    if let Some(cfg) = db_conns[primary].emitter.as_ref() {
        emitter_stats.set_destination_from_config(cfg);
    }
    let pcfg = if db_conns[primary].emitter.is_some() {
        // Cluster-wide knobs come off the primary's copy: every database
        // parsed the same `[ch]`, `[memory]` and `[stream]` document
        let mut emitter_cfg = db_conns[primary]
            .emitter
            .clone()
            .expect("destination present");
        let addr = format!("{}:{}", emitter_cfg.conn.host, emitter_cfg.conn.port);
        let stats = emitter_stats.clone();
        emitter_stats_handle = Some(stats.clone());
        // One validated resident-payload pool for the pipeline and every
        // concurrent backup pass
        let pipeline_budget =
            limits.pipeline_budget(&emitter_cfg, emitter_cfg.decoder_pool_size)?;
        if let Some((store, resume_source)) = toastdb
            && emitter_cfg.toast.migrates_to_local()
        {
            use walshadow::backfill::toast_migration::{Migration, Seed, SeedDatabase};
            let seed = if emitter_cfg.toast.mode.is_shadow() {
                Seed::Shadow {
                    databases: db_conns
                        .iter()
                        .map(|conn| {
                            let mut source = source_conn.to_pg_config();
                            source.database = conn.name.clone();
                            SeedDatabase {
                                oid: conn.oid,
                                source,
                                copy_slots: limits.copy_slots.clone(),
                            }
                        })
                        .collect(),
                    held: shadow_toast_held
                        .clone()
                        .context("toast migration needs shadow replay eligibility")?,
                }
            } else {
                // Same destination the pipeline's mirror store writes
                let primary = db_conns[primary].emitter.clone();
                let dest = walshadow::config::DestEmitter::new(
                    Arc::new(primary.expect("destination present")),
                    None,
                );
                Seed::Clickhouse(walshadow::toast::ClickHouseChunkStore::new(dest))
            };
            let migration = Migration {
                store,
                stats: stats.clone(),
                seed,
                floor: resume_floor.watch(),
                source: resume_source,
                from: aligned,
            };
            migration.begin().await.context("begin toast migration")?;
            if let Some(tasks) = tasks.as_deref_mut() {
                tasks.spawn("toast migration", migration.run_retrying());
            }
        }
        let mut dbs: Vec<Arc<SourceDb>> = Vec::with_capacity(db_conns.len());
        let mut ddl: HashMap<Oid, walshadow::pipeline::reorder::DbDdl> = HashMap::new();
        let activation = walshadow::config::Activation {
            priming,
            opt_ins: activation_opt_ins,
        };
        for (i, conn) in db_conns.iter().enumerate() {
            let built = build_source_db(SourceDbInputs {
                args,
                conn,
                cfg: conn.emitter.clone().expect("destination present"),
                primary: i == primary,
                desc_log: &desc_logs[i],
                spill_dir: db_dir(conn),
                source: &source_conn,
                oracle: &oracle,
                history_rx: history_rx.clone(),
                budget: &pipeline_budget,
                stats: &stats,
                source_major,
                raw_start,
                shadow_toast_held: shadow_toast_held.as_ref(),
                system_id: sysid_num,
                pending_rows: &pending_rows,
                tasks: tasks.as_deref_mut(),
                tenant: (!legacy).then_some(id.as_str()),
                activation: activation.clone(),
                copy_slots: limits.copy_slots.clone(),
                backfills: &backfills,
            })
            .await
            .with_context(|| format!("tenant {id}: wire source database {}", conn.name))?;
            if i == primary {
                startup = built.startup;
                // Seeded + CLI values the initial batcher/inserter run with;
                // they track the watch channel live thereafter
                let rc = built.db.config_rx.as_ref().expect("resolver wired");
                let rc = rc.borrow();
                emitter_cfg.row_budget = rc.row_budget;
                emitter_cfg.byte_budget = rc.byte_budget;
                emitter_cfg.flush_timeout = rc.flush_timeout;
                emitter_cfg.compression = rc.compression;
                emitter_cfg.retry.max_attempts = rc.retry_max_attempts;
            }
            let db_ddl = walshadow::pipeline::reorder::DbDdl {
                applicator: built.applicator,
                backfiller: built.backfiller.clone(),
                resolver: built.resolver.clone(),
            };
            ddl.insert(conn.oid, db_ddl);
            copy_backfillers.insert(conn.oid, built.backfiller);
            if i == primary {
                config_resolvers.insert(0, built.resolver.clone());
            } else {
                config_resolvers.push(built.resolver.clone());
            }
            resolvers_by_db.insert(conn.oid, built.resolver);
            dbs.push(built.db);
        }
        let (decoders, inserters) = (
            emitter_cfg.decoder_pool_size,
            emitter_cfg.inserter_pool_size,
        );
        tracing::info!(
            target: "walshadow::pipeline",
            tenant = %id,
            addr = %addr,
            decoders,
            inserters,
            databases = dbs.len(),
            resolvers = db_conns[primary].bridge.pool_size(),
            "parallel decode+insert pipeline starting",
        );
        PipelineConfig {
            emitter: emitter_cfg,
            decoder_pool_size: decoders,
            inserter_pool_size: inserters,
            dbs: Arc::new(SourceDbs::new(dbs, primary)),
            oracle: oracle.clone(),
            ddl,
            tail: TailKind::ClickHouse,
            buffer: xact_buffer.clone(),
            subxact_tracker: Arc::new(Mutex::new(SubxactTracker::new())),
            pending: pending_catalog.clone(),
            stats: stats.clone(),
            span_registry: span_registry.clone(),
            retires,
            pending_rows,
            resume_floor: resume_floor.clone(),
            budget: Some(pipeline_budget),
        }
    } else {
        // Metrics-only (no destination): the identical pipeline with a null
        // tail — zero CH connections, no DDL applicator, no oracle (nothing
        // ships, PgPending stays raw). The empty mapping routes nothing, so
        // seqs complete at placement and the watermark + slot advance move
        // as in a CH run. Emitter stats stay unexported
        // (`emitter_stats_handle` None), matching the old serial surface.
        // No `[ch]` here, so the CLI layers straight onto the constants.
        let decoders = positive_usize(
            "decoder_pool_size",
            args.decoder_pool_size,
            walshadow::emitter_config::DEFAULT_DECODER_POOL,
        );
        let inserters = positive_usize(
            "inserter_pool_size",
            args.inserter_pool_size,
            walshadow::emitter_config::default_inserter_pool(),
        );
        tracing::info!(
            target: "walshadow::pipeline",
            tenant = %id,
            decoders,
            "metrics-only pipeline (null tail) starting",
        );
        let dbs: Vec<Arc<SourceDb>> = db_conns
            .iter()
            .zip(&desc_logs)
            .map(|(conn, desc_log)| Arc::new(metrics_only_db(conn, desc_log)))
            .collect();
        let mut emitter = EmitterConfig::default();
        limits.configure_emitter(&mut emitter);
        let budget = limits.pipeline_budget(&emitter, decoders)?;
        PipelineConfig {
            emitter,
            decoder_pool_size: decoders,
            inserter_pool_size: inserters,
            dbs: Arc::new(SourceDbs::new(dbs, primary)),
            oracle: None,
            ddl: HashMap::new(),
            tail: TailKind::Null,
            buffer: xact_buffer.clone(),
            subxact_tracker: Arc::new(Mutex::new(SubxactTracker::new())),
            pending: pending_catalog.clone(),
            stats: Arc::new(EmitterStats::default()),
            span_registry: span_registry.clone(),
            retires,
            pending_rows: walshadow::visibility_pending::PendingLedger::empty().shared(),
            resume_floor: resume_floor.clone(),
            budget: Some(budget),
        }
    };
    let (booting_reorder, pipeline_handle) = pcfg
        .spawn(emitter_ack.clone())
        .await
        .context("spawn decode+insert pipeline")?;
    let ack_probe = pipeline_handle.ack_probe.clone();
    let present = desc_logs
        .iter()
        .flat_map(|log| log.active_present_at(raw_start.get()))
        .collect();
    let shadow_dir = args.bootstrap_shadow_data_dir.clone();
    let mirror_resolver = booting_reorder.planning_resolver();
    let prescan = Arc::new(decoder.prescan(mirror_resolver.clone()));
    let ready = startup.as_ref().map(|_| Arc::new(AtomicBool::new(false)));
    let initialize = async move {
        if let Some(startup) = startup {
            startup
                .await
                .map_err(walshadow::record::SinkError::ctx("Snowflake recovery"))?;
        }
        let reorder_sink = booting_reorder
            .boot(&shadow_dir, present, raw_start.get())
            .await?;
        Ok::<_, walshadow::record::SinkError>(DecoderXactPair {
            decoder,
            xact_drain: reorder_sink,
        })
    };
    let mut decoder_xact = if ready.is_some() {
        QueueingRecordSink::spawn_after(
            Box::pin(initialize),
            ready.clone(),
            decoder_batch_size,
            decoder_queue_capacity,
            walshadow::queueing_record_sink::DEFAULT_QUEUEING_IDLE_INTERVAL,
            span_registry.clone(),
        )
    } else {
        QueueingRecordSink::spawn(
            initialize.await?,
            decoder_batch_size,
            decoder_queue_capacity,
            span_registry.clone(),
        )
    }
    .with_prescan(prescan);
    let pump_spans = if retry_spill
        && ready.is_some()
        && let Some(runtime) = &snowflake
    {
        decoder_xact.enable_retry_spill(scratch, runtime.retry_status());
        None
    } else {
        span_registry
    };
    decoder_xact
        .worker_clock()
        .watch_blocked(emitter_stats.queue_blocked_out_nanos.clone());
    let boundary_gate = CatalogBoundaryGate::new(
        shadow_state,
        BoundaryGateConfig {
            warn_after: Duration::from_secs(args.catalog_hold_timeout),
            ..BoundaryGateConfig::default()
        },
    )
    .with_local_shadow(db_conns[primary].bridge.clone(), metrics);
    let boundary_hold_stats = boundary_gate.stats.clone();
    // One capture per database: a boundary's catalog reads answer over the
    // connection to the database that wrote them
    let mut captures = walshadow::catalog_capture::CaptureSet::default();
    for (conn, log) in db_conns.iter().zip(&desc_logs) {
        captures.insert(
            conn.oid,
            walshadow::catalog_capture::CatalogCapture::new(
                log.clone(),
                conn.catalog.clone(),
                xact_buffer.clone(),
                smgr_markers.clone(),
                pending_catalog.clone(),
            ),
        );
    }
    let capture_stats: HashMap<Oid, Arc<walshadow::catalog_capture::CaptureStats>> =
        captures.stats_handles().collect();
    let metrics_dbs: Vec<DbMetricSources> = db_conns
        .iter()
        .zip(&desc_logs)
        .map(|(conn, log)| DbMetricSources {
            database: conn.name.clone(),
            bridge: [Some(conn.bridge.stats.clone()), None],
            desc_log: Some(log.clone()),
            capture: capture_stats.get(&conn.oid).cloned(),
            resolver: resolvers_by_db.get(&conn.oid).cloned(),
            backfiller: copy_backfillers.get(&conn.oid).cloned(),
        })
        .collect();
    let sink = BoundaryHoldSink::new(decoder_xact, boundary_gate)
        .with_capture(captures)
        .with_pending(pending);

    // Descriptor-log GC off the pump task: the session publishes each
    // persisted floor, the tasks compact
    let gc_fatal = walshadow::emit::pipeline::fatal::Fatal::new();
    let gc_floor = Monotone::<Floor>::default();
    let gc_tasks = desc_logs
        .iter()
        .map(|log| spawn_desc_log_gc(log.clone(), gc_floor.watch(), gc_fatal.clone(), &io))
        .collect();
    let snowflake_maintenance = snowflake
        .clone()
        .map(|runtime| spawn_snowflake_maintenance(runtime, gc_floor.watch()));
    // `[stream] skip_attribution` follows reloads; the watch ends with the
    // tenant's resolver
    if let Some(mut rx) = config_resolvers.first().map(|r| r.subscribe()) {
        let stats = decoder_stats_handle.clone();
        task_scope::detach(async move {
            loop {
                let on = rx.borrow_and_update().skip_attribution;
                stats.attribute_skips.store(on, Ordering::Relaxed);
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
    }

    Ok((
        Tenant {
            id,
            dbname,
            db_oid: primary_oid,
            db_oids: db_conns.iter().map(|conn| conn.oid).collect(),
            dir,
            catalog: db_conns[primary].catalog.clone(),
            bridges: db_conns
                .iter()
                .map(|conn| (conn.name.clone(), conn.bridge.clone()))
                .collect(),
            oracle,
            xact_buffer,
            emitter_ack,
            desc_log,
            decoder_stats: decoder_stats_handle,
            emitter_stats: emitter_stats_handle,
            boundary_hold_stats,
            metrics_dbs,
            pipeline: Some(pipeline_handle),
            backfills,
            ack_probe,
            config_resolver: config_resolvers.first().cloned(),
            config_resolvers,
            snowflake,
            span_registry: pump_spans,
            mirror_resolver,
            gc_floor: Some(gc_floor),
            gc_tasks,
            gc_fatal,
            _snowflake_maintenance: snowflake_maintenance,
            ready,
        },
        sink,
    ))
}

/// A tenant's SQL session can race the source becoming reachable after a
/// restart; retry within the shadow connect budget
async fn open_sql_client_waiting(
    tenant: &str,
    cfg: &PgConfig,
    budget: Duration,
) -> Result<tokio_postgres::Client> {
    let deadline = Instant::now() + budget;
    loop {
        match walshadow::source_feed::open_sql_client(cfg).await {
            Ok(client) => return Ok(client),
            Err(e) if Instant::now() < deadline => {
                tracing::warn!(
                    target: "walshadow::tenant",
                    tenant,
                    database = %cfg.database,
                    sanitized_error = %sanitized_detail(&format!("{e:#}")),
                    "source SQL session failed; retrying",
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Where a mid-stream attachment waits for every transaction older than it
struct Priming {
    attached_lsn: u64,
    start: tokio::sync::oneshot::Receiver<Result<u64>>,
    cfg: PgConfig,
    since: Instant,
    logged: Instant,
}

/// Tenant lifecycle the session drives between pump iterations: attaching
/// new tenants, priming them past partially seen transactions, activating
/// their table scope, detaching failed or unwanted ones
#[derive(Default)]
pub(crate) struct Supervisor {
    attach_queue: std::collections::VecDeque<String>,
    priming: std::collections::HashMap<String, Priming>,
    /// Attaches waiting on shadow replay, not retried before their instant
    retry_at: std::collections::HashMap<String, Instant>,
    pub tracker: walshadow::tenant::lifecycle::TenantTracker,
    metrics: walshadow::tenant::metrics::TenantAggregator,
    last_metrics: Option<Instant>,
    staged: Option<walshadow::metrics::MetricsRegistry>,
    pub status: StatusLines,
}

impl Supervisor {
    pub fn queue_attach(&mut self, id: &str) {
        if !self.attach_queue.iter().any(|q| q == id) {
            self.attach_queue.push_back(id.to_string());
        }
    }

    fn queue_attach_now(&mut self, id: &str) {
        self.retry_at.remove(id);
        self.queue_attach(id);
    }

    /// Queue `id` again once `after` passes: each attempt flushes the router
    /// and dials shadow, so a database replay has yet to create is not
    /// retried every chunk
    pub fn retry_attach(&mut self, id: &str, after: Duration) {
        self.retry_at.insert(id.to_string(), Instant::now() + after);
        self.queue_attach(id);
    }

    /// First queued tenant whose retry, if any, is due, or one due backoff retry
    pub fn next_attach(
        &mut self,
        tcfg: &walshadow::tenant::TenantsConfig,
        tenants: &[Tenant],
    ) -> Option<String> {
        let now = Instant::now();
        if let Some(at) = self.attach_queue.iter().position(|id| {
            self.tracker.can_attach(id) && self.retry_at.get(id).is_none_or(|t| *t <= now)
        }) {
            let id = self.attach_queue.remove(at)?;
            self.retry_at.remove(&id);
            return Some(id);
        }
        let id = self.tracker.next_due_retry(
            tcfg,
            tenants.iter().map(|t| t.id.as_str()),
            walshadow::tenant::now_unix_secs(),
        )?;
        self.retry_at.remove(&id);
        Some(id)
    }

    pub fn forget(&mut self, id: &str) {
        self.attach_queue.retain(|q| q != id);
        self.retry_at.remove(id);
        self.priming.remove(id);
    }

    /// Attach at `p0`, where the pump is paused and shadow has replayed:
    /// fresh state, descriptor history seeded from shadow at `p0`, nothing
    /// in scope until priming ends. Resolves the start point in the
    /// background
    async fn attach(
        &mut self,
        shared: &SessionShared,
        args: &Args,
        emitter: BootDb,
        decl: &TenantDecl,
        p0: u64,
        lag_limited: bool,
    ) -> Result<(Tenant, BoundaryHoldSink)> {
        use walshadow::tenant::{Phase, tenant_dir};
        let dir = tenant_dir(&args.spill_dir, &decl.id);
        self.tracker.prepare_attach_dir(&dir, decl).await?;
        // The tenant's descriptor history and floor both start at the attachment
        let mut boot = shared.boot(
            args,
            decl.id.clone(),
            emitter,
            dir.clone(),
            Arc::new(EmitterStats::default()),
            Pos::new(p0),
            Pos::new(p0),
        );
        boot.priming = true;
        boot.retry_spill = lag_limited;
        let mut cfg = boot.source_conn.to_pg_config();
        cfg.database = decl.dbname.clone();
        let (t, sink) = open_tenant(boot, None).await?;
        let mut state = TenantState::new(&decl.id, &decl.dbname, t.db_oid);
        state.phase = Phase::Priming;
        state.attached_lsn = p0;
        state.eviction_count = self.tracker.pending_eviction_count(&decl.id);
        state.store(&dir).await?;
        self.priming.insert(
            decl.id.clone(),
            Priming {
                attached_lsn: p0,
                start: spawn_start_resolution(cfg.clone()),
                cfg,
                since: Instant::now(),
                logged: Instant::now(),
            },
        );
        tracing::info!(
            target: "walshadow::tenant",
            tenant = %decl.id,
            dbname = %decl.dbname,
            db_oid = t.db_oid,
            attached = %format_pg_lsn(p0),
            "tenant attached; priming past transactions older than the attachment",
        );
        Ok((t, sink))
    }

    /// Tenants whose start point is known and which the pump has passed
    pub fn primed(&mut self, pump_lsn: u64) -> Vec<(String, u64)> {
        let mut out = Vec::new();
        for (id, p) in &mut self.priming {
            match p.start.try_recv() {
                Ok(Ok(s)) if pump_lsn >= s => out.push((id.clone(), s)),
                Ok(Ok(s)) => {
                    // Keep it until the pump passes: re-arm a resolved channel
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let _ = tx.send(Ok(s));
                    p.start = rx;
                }
                Ok(Err(e)) => {
                    tracing::warn!(
                        target: "walshadow::tenant",
                        tenant = %id,
                        sanitized_error = %sanitized_detail(&format!("{e:#}")),
                        "resolving the start point failed; retrying",
                    );
                    p.start = spawn_start_resolution(p.cfg.clone());
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    if p.logged.elapsed() >= Duration::from_secs(60) {
                        p.logged = Instant::now();
                        tracing::warn!(
                            target: "walshadow::tenant",
                            tenant = %id,
                            attached = %format_pg_lsn(p.attached_lsn),
                            waited = ?p.since.elapsed(),
                            "still waiting for transactions older than the attachment \
                             (long-running or prepared transactions hold it)",
                        );
                    }
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                    p.start = spawn_start_resolution(p.cfg.clone());
                }
            }
        }
        for (id, _) in &out {
            self.priming.remove(id);
        }
        out
    }

    /// Persist `ev` as the tenant's detached state
    pub async fn record_detached(
        &mut self,
        spill_dir: &Path,
        tcfg: &walshadow::tenant::TenantsConfig,
        decl: &walshadow::tenant::TenantDecl,
        ev: walshadow::tenant::router::Eviction,
    ) {
        use walshadow::tenant::{now_unix_secs, tenant_dir};
        self.forget(&decl.id);
        let dir = tenant_dir(spill_dir, &decl.id);
        let mut state = TenantState::load(&dir)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| TenantState::new(&decl.id, &decl.dbname, 0));
        self.tracker.record_detached(
            &decl.id,
            &mut state,
            ev,
            now_unix_secs(),
            tcfg.retry_backoff,
        );
        if let Err(e) = state.store(&dir).await {
            tracing::error!(
                target: "walshadow::tenant",
                tenant = %decl.id,
                sanitized_error = %sanitized_detail(&format!("{e:#}")),
                "could not persist detached state",
            );
        }
    }
}

/// `S`: once every transaction assigned before the attachment has finished,
/// the WAL insert position. Every commit after `S` belongs to a transaction
/// that started after routing began, so the tenant saw all of it
fn spawn_start_resolution(cfg: PgConfig) -> tokio::sync::oneshot::Receiver<Result<u64>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    task_scope::detach(async move {
        let _ = tx.send(resolve_start_lsn(&cfg).await);
    });
    rx
}

async fn resolve_start_lsn(cfg: &PgConfig) -> Result<u64> {
    let client = walshadow::source_feed::open_sql_client(cfg).await?;
    // xid8: 64-bit, so the comparison cannot wrap
    let horizon: i64 = client
        .query_one(
            "SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint",
            &[],
        )
        .await?
        .get(0);
    loop {
        let row = client
            .query_one(
                "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
                 pg_current_wal_lsn()::text",
                &[],
            )
            .await?;
        let xmin: i64 = row.get(0);
        if xmin >= horizon {
            let lsn: String = row.get(1);
            return walshadow::pg::parse_pg_lsn(&lsn).map_err(|e| anyhow::anyhow!("{e}"));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Decide a primed tenant's start scope from its full config and publish it:
/// every in-scope table opts in with its initial load, bounded at the next
/// barrier past `start`. Persisted before publication, so a restart resumes
/// unfinished loads
async fn activate(
    t: &Tenant,
    args: &Args,
    merged: &toml::Table,
    decl: &walshadow::tenant::TenantDecl,
    start: u64,
) -> Result<usize> {
    use walshadow::tenant::{Phase, StartTable};
    t.xact_buffer.lock().await.set_min_commit_lsn(start);
    let mut tables = Vec::new();
    if let Some(resolver) = &t.config_resolver {
        let full = EmitterConfig::from_table(&decl.effective_table(merged))
            .with_context(|| format!("tenant {}: config", t.id))?;
        let snap = resolver.preview(&full).await;
        let schema = full.runtime_config_schema.as_deref();
        for rel in t.desc_log.user_rel_names_at(start, schema) {
            let rule = snap.rules.settings(&rel);
            let explicit = snap.table_opt_ins.get(&rel);
            let replicate = explicit
                .and_then(|row| row.replicate)
                .or(rule.replicate)
                .unwrap_or(
                    snap.replicate_all
                        && !walshadow::pg::is_system_namespace(&rel.namespace, schema),
                );
            if !replicate {
                continue;
            }
            let initial_load = explicit
                .and_then(|row| row.initial_load.clone())
                .or(rule.initial_load)
                .unwrap_or_else(|| decl.initial_load.clone());
            tables.push(StartTable {
                namespace: rel.namespace.to_string(),
                name: rel.name.to_string(),
                initial_load,
            });
        }
        tables.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    }
    prewarm_start_tables(t, &tables).await;
    let mut state = TenantState::load(&t.dir)
        .await?
        .unwrap_or_else(|| TenantState::new(&t.id, &t.dbname, t.db_oid));
    state.phase = Phase::Active;
    state.start_lsn = start;
    state.start_tables = tables.clone();
    state.clear_detach();
    state.store(&t.dir).await?;
    if let Some(resolver) = &t.config_resolver {
        resolver.set_activation(walshadow::config::Activation {
            priming: false,
            opt_ins: start_opt_ins(&tables),
        });
        resolver
            .reload()
            .await
            .map_err(|e| anyhow::anyhow!("tenant {}: publish start scope: {e}", t.id))?;
    }
    let _ = args;
    tracing::info!(
        target: "walshadow::tenant",
        tenant = %t.id,
        start = %format_pg_lsn(start),
        tables = tables.len(),
        "tenant primed; start scope published",
    );
    Ok(tables.len())
}

/// Progress across every attached tenant: the session's floor is the least
/// any of them can resume from
pub(crate) struct Progress {
    pub drain: Pos<walshadow::pos::Drain>,
    pub resume_safe: Pos<walshadow::pos::ResumeSafe>,
    pub emitter_ack: Pos<EmitterAck>,
    pub open_xacts: usize,
}

/// With no tenant, nothing needs WAL past what the filter made durable
pub(crate) async fn aggregate(tenants: &[Tenant], durable: Pos<FilterDurable>) -> Progress {
    let mut out = Progress {
        drain: Pos::new(durable.get()),
        resume_safe: Pos::new(durable.get()),
        emitter_ack: Pos::new(durable.get()),
        open_xacts: 0,
    };
    let mut first = true;
    for t in tenants {
        let mut b = t.xact_buffer.lock().await;
        let ea = t.emitter_ack.get();
        // Read acknowledgment first so no transaction escapes floor
        let safe = b.resume_safe_lsn(ea);
        let stats = b.stats();
        if first {
            out.drain = stats.drain_lsn;
            out.resume_safe = safe;
            out.emitter_ack = ea;
            first = false;
        } else {
            out.drain = out.drain.min(stats.drain_lsn);
            out.resume_safe = out.resume_safe.min(safe);
            out.emitter_ack = out.emitter_ack.min(ea);
        }
        out.open_xacts += stats.xacts_active as usize;
    }
    out
}

pub(crate) async fn checkpoint_ready(
    tenants: &[Tenant],
    last: &mut Option<Instant>,
    interval: Duration,
) -> Result<bool> {
    use futures::FutureExt;
    if last.is_some_and(|at| at.elapsed() < interval) {
        return Ok(false);
    }
    for snowflake in [true, false] {
        for t in tenants
            .iter()
            .filter(|t| t.snowflake.is_some() == snowflake)
        {
            let flush = t.mirror_resolver.flush_mirror();
            let result = if snowflake {
                let Some(result) = tokio::task::unconstrained(flush).now_or_never() else {
                    return Ok(false);
                };
                result
            } else {
                flush.await
            };
            result.with_context(|| {
                format!(
                    "tenant {}: flush TOAST mirror before publishing the floor",
                    t.id
                )
            })?;
        }
    }
    *last = Some(Instant::now());
    Ok(true)
}

/// First tenant whose ack is held by buffered transactions or unfinished
/// pipeline work, with its ack snapshot
pub(crate) async fn pinning(tenants: &[Tenant]) -> Option<(&Tenant, AckSnapshot)> {
    for t in tenants {
        let ack = *t.ack_probe.borrow();
        let active = t.xact_buffer.lock().await.stats().xacts_active;
        if active > 0 || !ack.all_done() || ack.wedged != 0 {
            return Some((t, ack));
        }
    }
    None
}

pub(crate) struct SessionRefs<'a> {
    pub tenants: &'a mut Vec<Tenant>,
    pub router: &'a mut walshadow::tenant::router::TenantRouter,
    pub stream: &'a mut WalStream,
    pub supervisor: &'a mut Supervisor,
    pub reloader: &'a walshadow::control::Reloader,
    pub args: &'a Args,
    pub shared: &'a SessionShared,
    pub shadow_owner: &'a ShadowOwner,
}

struct ResumeRetries<'a> {
    pending: Vec<(&'a TenantDecl, TenantState)>,
    ready_since: Option<tokio::time::Instant>,
    budget: Duration,
}

impl<'a> ResumeRetries<'a> {
    fn remaining(&self) -> Duration {
        self.ready_since.map_or(Duration::MAX, |ready| {
            self.budget.saturating_sub(ready.elapsed())
        })
    }

    fn requeue(&mut self, decl: &'a TenantDecl, state: TenantState, error: &anyhow::Error) -> bool {
        if !transient_dependency(error) || self.remaining().is_zero() {
            return false;
        }
        self.pending.push((decl, state));
        true
    }
}

fn transient_dependency(error: &anyhow::Error) -> bool {
    use std::io::ErrorKind;
    use tokio_postgres::error::SqlState;

    error.chain().any(|cause| {
        if let Some(pg) = cause.downcast_ref::<tokio_postgres::Error>() {
            return pg.is_closed()
                || cause.source().is_some_and(|e| e.is::<std::io::Error>())
                || pg.code().is_some_and(|code| {
                    code.code().starts_with("08")
                        || matches!(
                            *code,
                            SqlState::ADMIN_SHUTDOWN
                                | SqlState::CRASH_SHUTDOWN
                                | SqlState::CANNOT_CONNECT_NOW
                                | SqlState::TOO_MANY_CONNECTIONS
                        )
                });
        }
        if let Some(shadow) = cause.downcast_ref::<walshadow::shadow::ShadowError>() {
            use walshadow::shadow::ShadowError;
            return matches!(
                shadow,
                ShadowError::Io(_) | ShadowError::Process { .. } | ShadowError::Timeout { .. }
            );
        }
        if let Some(ch) = cause.downcast_ref::<walshadow::ch::EmitterError>() {
            return walshadow::ch::is_retryable(ch);
        }
        matches!(
            cause.downcast_ref::<walshadow::bridge::BridgeError>(),
            Some(walshadow::bridge::BridgeError::Io(_))
        ) || cause.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::NotConnected
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::HostUnreachable
                    | ErrorKind::UnexpectedEof
            )
        })
    })
}

impl SessionRefs<'_> {
    pub(crate) async fn boot_tenants(
        &mut self,
        tcfg: &TenantsConfig,
        merged: &toml::Table,
        raw_start: Pos<RawStart>,
        aligned: Pos<Floor>,
    ) -> Result<()> {
        use walshadow::tenant::lifecycle::BootAction;
        let mut resume = Vec::new();
        for decl in &tcfg.decls {
            let (action, state) = self
                .supervisor
                .tracker
                .boot_persisted(
                    &self.args.spill_dir,
                    decl,
                    self.args.ignore_cursor,
                    tcfg.retry_backoff,
                )
                .await;
            match action {
                BootAction::Attach => self.supervisor.queue_attach(&decl.id),
                BootAction::Resume => {
                    resume.push((decl, state.context("missing tenant resume state")?))
                }
                BootAction::Detached { .. }
                | BootAction::Quarantined { .. }
                | BootAction::Unreadable => {}
            }
        }
        publish_tenant_bridges(
            self.shadow_owner,
            resume.iter().map(|(d, _)| d.dbname.clone()).collect(),
        )
        .await?;
        let mut failed = false;
        let mut retries = ResumeRetries {
            pending: resume,
            ready_since: None,
            budget: tcfg.stall_timeout,
        };
        let delays = ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(200))
            .with_max_delay(Duration::from_secs(10))
            .without_max_times()
            .build();
        for delay in delays {
            for (decl, state) in std::mem::take(&mut retries.pending) {
                match self
                    .resume(merged, tcfg, decl, &state, raw_start, aligned)
                    .await
                {
                    Ok((t, sink, from)) => {
                        self.route(t, sink, from);
                        retries
                            .ready_since
                            .get_or_insert_with(tokio::time::Instant::now);
                    }
                    Err(e) if self.shared.shutdown.is_cancelled() => return Err(e),
                    Err(e) => {
                        if retries.requeue(decl, state, &e) {
                            tracing::warn!(target: "walshadow::tenant", tenant = %decl.id,
                                sanitized_error = %sanitized_detail(&format!("{e:#}")),
                                "tenant resume waiting for a dependency");
                            continue;
                        }
                        failed = true;
                        let ev = Eviction::new(DetachReason::Open, format!("open failed: {e:#}"));
                        tracing::error!(target: "walshadow::tenant", tenant = %decl.id, sanitized_error = %ev.detail,
                            "tenant failed to open, other tenants continue");
                        self.supervisor
                            .record_detached(&self.args.spill_dir, tcfg, decl, ev)
                            .await;
                    }
                }
            }
            if retries.pending.is_empty() {
                break;
            }
            tokio::time::sleep(delay.min(retries.remaining())).await;
        }
        if failed {
            self.refresh_bridges().await;
        }
        Ok(())
    }

    async fn resume(
        &self,
        merged: &toml::Table,
        tenants: &TenantsConfig,
        decl: &TenantDecl,
        state: &TenantState,
        raw_start: Pos<RawStart>,
        aligned: Pos<Floor>,
    ) -> Result<(Tenant, BoundaryHoldSink, u64)> {
        let dir = walshadow::tenant::tenant_dir(&self.args.spill_dir, &decl.id);
        let emitter = self
            .shared
            .tenant_emitter(self.args, merged, tenants, decl)
            .await?;
        let from = state.attached_lsn;
        let mut boot = self.shared.boot(
            self.args,
            decl.id.clone(),
            emitter,
            dir,
            Arc::new(EmitterStats::default()),
            Pos::new(raw_start.get().max(from)),
            Pos::new(aligned.get().max(from)),
        );
        boot.expect_log = true;
        boot.min_commit_lsn = state.start_lsn;
        boot.activation_opt_ins = start_opt_ins(&state.start_tables);
        boot.retry_spill = tenants.lag_limit(&decl.id).is_some();
        let (t, sink) = open_tenant(boot, None).await?;
        if t.db_oid != state.db_oid {
            let (id, now, was) = (t.id.clone(), t.db_oid, state.db_oid);
            t.abandon();
            anyhow::bail!(
                "tenant {id}: database {} has oid {now}, not {was}: it was recreated; \
                 detach and re-attach the tenant",
                decl.dbname
            );
        }
        if let Some(r) = &t.config_resolver {
            self.reloader
                .set_tenant_resolver(&t.id, Some(r.clone()))
                .await;
        }
        tracing::info!(
            target: "walshadow::tenant",
            tenant = %t.id,
            dbname = %t.dbname,
            db_oid = t.db_oid,
            attached = %format_pg_lsn(from),
            start = %format_pg_lsn(state.start_lsn),
            "tenant resumed",
        );
        Ok((t, sink, from))
    }

    fn route(&mut self, t: Tenant, sink: BoundaryHoldSink, from: u64) {
        for db in &t.db_oids {
            self.stream.filter_mut().add_target_db(*db);
        }
        self.router.attach(RoutedTenant::new(
            t.id.clone(),
            t.db_oids.clone(),
            from,
            sink,
        ));
        self.tenants.push(t);
    }

    fn bridge_databases(&self) -> Vec<String> {
        self.tenants.iter().map(|t| t.dbname.clone()).collect()
    }

    async fn refresh_bridges(&self) {
        if let Err(e) = publish_tenant_bridges(self.shadow_owner, self.bridge_databases()).await {
            tracing::warn!(target: "walshadow::tenant", sanitized_error = %sanitized_detail(&format!("{e:#}")),
                "publishing tenant bridges failed");
        }
    }

    pub(crate) async fn attach_next(
        &mut self,
        tcfg: &TenantsConfig,
        merged: &toml::Table,
        primary_dbname: &str,
        cfg: &PgConfig,
        lifecycle: &mut TenantWork<'_>,
    ) -> Result<Option<()>> {
        let Some(id) = self.supervisor.next_attach(tcfg, self.tenants) else {
            return Ok(Some(()));
        };
        let Some(decl) = tcfg
            .get(&id)
            .filter(|d| d.desired == walshadow::tenant::Desired::Active)
        else {
            return Ok(Some(()));
        };
        if self.tenants.iter().any(|t| t.id == id) {
            return Ok(Some(()));
        }
        let shutdown = lifecycle.shutdown;
        let mut opening = false;
        let attach = lifecycle.run(tcfg.stall_timeout, async |cached| {
            self.router.flush().await?;
            let p0 = match self.router.last_record_end() {
                0 => self.stream.next_lsn().get(),
                end => end,
            };
            if !wait_shadow_replay(
                &self.shared.shadow_state,
                self.router.last_record_start(),
                Duration::from_secs(self.args.catalog_hold_timeout),
            )
            .await
            {
                return Ok(None);
            }
            let shadow_sql = open_shadow_sql_client(
                &self.args.shadow_socket_dir,
                self.args.shadow_port,
                &self.args.shadow_user,
                primary_dbname,
            )
            .await?;
            let source;
            let source_sql = if let Some(feed) = cached {
                feed.sql_client().await?
            } else {
                source = walshadow::source_feed::open_sql_client(cfg).await?;
                &source
            };
            if !attachment_ready(source_sql, &shadow_sql, &decl.dbname).await? {
                return Ok(None);
            }
            let emitter = self
                .shared
                .tenant_emitter(self.args, merged, tcfg, decl)
                .await?;
            let mut names = self.bridge_databases();
            names.push(decl.dbname.clone());
            opening = true;
            publish_tenant_bridges(self.shadow_owner, names).await?;
            let (t, sink) = self
                .supervisor
                .attach(
                    self.shared,
                    self.args,
                    emitter,
                    decl,
                    p0,
                    tcfg.lag_limit(&decl.id).is_some(),
                )
                .await?;
            if let Some(r) = &t.config_resolver {
                self.reloader
                    .set_tenant_resolver(&t.id, Some(r.clone()))
                    .await;
            }
            anyhow::Ok(Some((t, sink, p0)))
        });
        let result = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(None),
            out = attach => out?,
        };
        let Some(result) = result else {
            return Ok(None);
        };
        match result {
            Err(_) if shutdown.is_cancelled() => return Ok(None),
            Ok(None) => self.supervisor.retry_attach(&id, Duration::from_secs(1)),
            Ok(Some((t, sink, p0))) => self.route(t, sink, p0),
            Err(e) => {
                if opening {
                    self.refresh_bridges().await;
                }
                if transient_dependency(&e) {
                    tracing::warn!(target: "walshadow::tenant", tenant = %id,
                        sanitized_error = %sanitized_detail(&format!("{e:#}")),
                        "tenant attachment waiting for a dependency");
                    self.supervisor.retry_attach(&id, Duration::from_secs(5));
                } else {
                    let ev = Eviction::new(DetachReason::Attach, format!("attach failed: {e:#}"));
                    tracing::error!(target: "walshadow::tenant", tenant = %id,
                        sanitized_error = %ev.detail, "tenant attach failed; it stays detached");
                    self.supervisor
                        .record_detached(&self.args.spill_dir, tcfg, decl, ev)
                        .await;
                }
            }
        }
        Ok(Some(()))
    }
}

pub(crate) async fn apply_reconcile(
    tenants_cfg: &mut Option<walshadow::tenant::TenantsConfig>,
    merged: &mut toml::Table,
    next: walshadow::tenant::TenantsConfig,
    next_merged: toml::Table,
    lifecycle: &mut TenantWork<'_>,
    ctx: &mut SessionRefs<'_>,
    force_attach: &std::collections::BTreeSet<String>,
) -> Result<Option<()>> {
    use std::collections::BTreeMap;
    use walshadow::tenant::lifecycle::{PersistedState, ReconcileConfig};
    use walshadow::tenant::tenant_dir;
    let old = tenants_cfg.take().expect("tenants mode");
    let old_merged = std::mem::replace(merged, next_merged);
    let next = tenants_cfg.insert(next);
    let mut persisted = BTreeMap::new();
    for d in &next.decls {
        if ctx.tenants.iter().any(|t| t.id == d.id) {
            continue;
        }
        let dir = tenant_dir(&ctx.args.spill_dir, &d.id);
        let Some(saved) = lifecycle
            .run(next.stall_timeout, async |_| TenantState::load(&dir).await)
            .await?
        else {
            return Ok(None);
        };
        match saved {
            Ok(Some(state)) => {
                persisted.insert(d.id.clone(), PersistedState::Loaded(state));
            }
            Ok(None) => {}
            Err(e) => {
                tracing::error!(
                    target: "walshadow::tenant",
                    tenant = %d.id,
                    sanitized_error = %sanitized_detail(&format!("{e:#}")),
                    "could not load tenant state during reconcile; repair it or run `ctl tenant attach`",
                );
                persisted.insert(d.id.clone(), PersistedState::Unreadable);
            }
        }
    }
    let mut plan = ctx.supervisor.tracker.reconcile(
        ReconcileConfig {
            tenants: &old,
            root: &old_merged,
        },
        ReconcileConfig {
            tenants: next,
            root: merged,
        },
        ctx.tenants.iter().map(|t| t.id.as_str()),
        force_attach,
        &persisted,
    );
    for (id, ev) in std::mem::take(&mut plan.detach) {
        let Some(()) = lifecycle
            .run(next.stall_timeout, async |_| {
                detach(&id, ev, true, next, ctx).await
            })
            .await?
        else {
            return Ok(None);
        };
        if next.get(&id).is_none() {
            ctx.supervisor.tracker.forget_detached(&id);
        }
    }
    loop {
        let Some(wrote) = lifecycle
            .run(next.stall_timeout, async |_| {
                ctx.supervisor
                    .tracker
                    .persist_next_change(&ctx.args.spill_dir, &mut plan)
                    .await
            })
            .await?
        else {
            return Ok(None);
        };
        if !wrote {
            break;
        }
    }
    for id in &plan.clear_quarantine {
        if !plan.attach.contains(id) {
            ctx.supervisor.forget(id);
        }
    }
    for id in plan.attach {
        if force_attach.contains(&id) {
            ctx.supervisor.queue_attach_now(&id);
        } else {
            ctx.supervisor.queue_attach(&id);
        }
    }
    ctx.refresh_bridges().await;
    Ok(Some(()))
}

pub(crate) async fn evict_tenants(
    tcfg: &walshadow::tenant::TenantsConfig,
    ctx: &mut SessionRefs<'_>,
    lifecycle: &mut TenantWork<'_>,
) -> Result<Option<()>> {
    use walshadow::tenant::now_unix_secs;
    let now = now_unix_secs();
    let tracker = &mut ctx.supervisor.tracker;
    for id in tracker.healthy_retries(now, tcfg.retry_backoff) {
        let Some(_) = lifecycle
            .run(tcfg.stall_timeout, async |_| {
                tracker.settle_retry(&ctx.args.spill_dir, &id, now).await
            })
            .await?
        else {
            return Ok(None);
        };
    }
    let mut evict = ctx.router.evictions();
    let head = ctx.router.last_record_end();
    for t in ctx.tenants.iter() {
        if let Some(limit) = tcfg.lag_limit(&t.id)
            && !evict.iter().any(|(id, _)| id == &t.id)
            && let Some(reason) = Eviction::lag(head, t.resume_safe().await.get(), limit)
        {
            evict.push((t.id.clone(), reason));
        }
    }
    if evict.is_empty() {
        return Ok(Some(()));
    }
    for (id, ev) in evict {
        let Some(()) = lifecycle
            .run(tcfg.stall_timeout, async |_| {
                detach(&id, ev, false, tcfg, ctx).await
            })
            .await?
        else {
            return Ok(None);
        };
    }
    ctx.refresh_bridges().await;
    Ok(Some(()))
}

pub(crate) async fn activate_primed(
    supervisor: &mut Supervisor,
    tenants: &[Tenant],
    args: &Args,
    merged: &toml::Table,
    tcfg: &walshadow::tenant::TenantsConfig,
    router: &mut walshadow::tenant::router::TenantRouter,
    lifecycle: &mut TenantWork<'_>,
) -> Result<Option<()>> {
    use walshadow::tenant::now_unix_secs;
    let head = router.last_record_end();
    for (id, start) in supervisor.primed(head) {
        let Some(t) = tenants.iter().find(|t| t.id == id) else {
            continue;
        };
        let Some(decl) = tcfg.get(&id) else {
            continue;
        };
        let Some(result) = lifecycle
            .run(tcfg.stall_timeout, async |_| {
                activate(t, args, merged, decl, start).await
            })
            .await?
        else {
            return Ok(None);
        };
        match result {
            Ok(_) => supervisor.tracker.on_active(&id, now_unix_secs()),
            Err(e) => {
                tracing::error!(
                    target: "walshadow::tenant",
                    tenant = %id,
                    sanitized_error = %sanitized_detail(&format!("{e:#}")),
                    "tenant activation failed; evicting",
                );
                router.mark_evicted(
                    &id,
                    Eviction::new(DetachReason::Error, format!("activation failed: {e:#}")),
                );
            }
        }
    }
    Ok(Some(()))
}

/// Take a tenant out of the session: stop routing to it, stop following its
/// database, stop its pipeline (drained when `graceful` and it finishes
/// within `stall_timeout`), and persist it detached with `ev`
async fn detach(
    id: &str,
    ev: walshadow::tenant::router::Eviction,
    graceful: bool,
    tcfg: &walshadow::tenant::TenantsConfig,
    ctx: &mut SessionRefs<'_>,
) {
    let routed = ctx.router.detach(id);
    let queue_counters = routed.as_ref().map(|r| r.sink.inner.counters());
    ctx.reloader.set_tenant_resolver(id, None).await;
    let Some(at) = ctx.tenants.iter().position(|t| t.id == id) else {
        if let Some(counters) = &queue_counters {
            ctx.router.retire(counters.into());
        }
        ctx.supervisor.forget(id);
        return;
    };
    let db_names = database_names(ctx.tenants);
    let t = ctx.tenants.remove(at);
    t.backfills.shutdown().await;
    for db in &t.db_oids {
        ctx.stream.filter_mut().remove_target_db(*db);
    }
    let dbname = t.dbname.clone();
    let xact_buffer = t.xact_buffer.clone();
    let budget = t.pipeline.as_ref().map(|p| p.budget.clone());
    let oracle = t.oracle.clone();
    let decoder_stats = t.decoder_stats.clone();
    let emitter_stats = t.emitter_stats.clone();
    let boundary_hold_stats = t.boundary_hold_stats.clone();
    let sink = routed.map(|r| r.sink);
    let deadline = tokio::time::Instant::now() + tcfg.stall_timeout;
    let mut drained = false;
    if graceful {
        let snowflake = t.snowflake.clone();
        let drain = async {
            if let (Some(sink), Some(counters)) = (sink, queue_counters.as_ref()) {
                t.backfills
                    .drain_queue(sink.inner.close_reporting(counters))
                    .await
                    .with_context(|| format!("tenant {}: drain queueing decoder sink", t.id))?;
            }
            t.shutdown(None).await
        };
        match tokio::time::timeout_at(deadline, drain).await {
            Ok(Ok(_)) => drained = true,
            Ok(Err(e)) => tracing::warn!(
                target: "walshadow::tenant",
                tenant = %id,
                sanitized_error = %sanitized_detail(&format!("{e:#}")),
                "tenant drain failed while detaching",
            ),
            Err(_) => tracing::warn!(
                target: "walshadow::tenant",
                tenant = %id,
                "tenant drain exceeded the stall limit while detaching; abandoned",
            ),
        }
        if let Some(runtime) = snowflake {
            runtime.stop_retries();
        }
    } else {
        drop(sink);
        t.abandon();
    }
    if let Some(counters) = &queue_counters {
        ctx.router.retire(counters.into());
    }
    let xact_stats = if drained {
        tokio::time::timeout_at(deadline, xact_buffer.lock())
            .await
            .ok()
            .map(|b| b.stats().clone())
    } else {
        xact_buffer.try_lock().ok().map(|b| b.stats().clone())
    };
    {
        let db_name = |oid: u32| db_names.get(&oid).cloned().unwrap_or_default();
        ctx.supervisor.metrics.retire(
            id,
            &walshadow::tenant::metrics::RetiredTenant {
                xact_stats: xact_stats.as_ref(),
                budget: budget.as_ref(),
                oracle: oracle.as_ref().map(|o| o.stats.as_ref()),
                decoder: decoder_stats.as_ref(),
                emitter: emitter_stats.as_deref(),
                boundary_hold: boundary_hold_stats.as_ref(),
            },
            &db_name,
        );
    }
    let fallback;
    let decl = match tcfg.get(id) {
        Some(d) => d,
        None => {
            fallback = walshadow::tenant::TenantDecl {
                id: id.to_string(),
                dbname,
                desired: walshadow::tenant::Desired::Detached,
                max_lag_bytes: None,
                initial_load: "copy".into(),
                body: toml::Table::new(),
            };
            &fallback
        }
    };
    tracing::warn!(
        target: "walshadow::tenant",
        tenant = %id,
        reason_class = ev.reason.label(),
        reason = %ev.detail,
        "tenant detached; it no longer holds WAL, and re-attaching resyncs it",
    );
    ctx.supervisor
        .record_detached(&ctx.args.spill_dir, tcfg, decl, ev)
        .await;
}

/// A bridge cannot start until replay creates the source database. Refuse a
/// nonexistent source name, but let the pump advance while shadow catches up
pub(crate) async fn attachment_ready(
    source: &tokio_postgres::Client,
    shadow: &tokio_postgres::Client,
    dbname: &str,
) -> Result<bool> {
    let sql =
        "SELECT oid FROM pg_database WHERE datname = $1 AND datallowconn AND NOT datistemplate";
    let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&dbname];
    let (source, shadow) =
        tokio::try_join!(source.query_opt(sql, params), shadow.query_opt(sql, params),)?;
    let source =
        source.with_context(|| format!("database {dbname} is configured but not on the source"))?;
    Ok(shadow.is_some_and(|row| row.get::<_, u32>(0) == source.get::<_, u32>(0)))
}

/// Wait until shadow replayed through `lsn`: a tenant's descriptor history
/// is seeded from shadow's catalog, which must already show every catalog
/// change before the attachment
async fn wait_shadow_replay(
    shadow_state: &Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
    lsn: u64,
    limit: Duration,
) -> bool {
    let deadline = Instant::now() + limit;
    loop {
        {
            let mut state = shadow_state.lock().await;
            if state
                .aggregate()
                .min_apply_lsn
                .is_some_and(|applied| applied.get() >= lsn)
            {
                return true;
            }
            state.request_status();
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl Supervisor {
    pub fn is_priming(&self, id: &str) -> bool {
        self.priming.contains_key(id)
    }
}

pub(crate) fn single_primary<'a>(
    tenants_cfg: Option<&walshadow::tenant::TenantsConfig>,
    tenants: &'a [Tenant],
) -> Option<&'a Tenant> {
    if tenants_cfg.is_some() {
        return None;
    }
    tenants.first()
}

#[derive(Clone, Default)]
pub(crate) struct StatusLines {
    pub decoder: String,
    pub xact: String,
    pub oracle: String,
    pub bridge: String,
}

impl StatusLines {
    fn capture(
        entries: &[walshadow::tenant::metrics::TenantMetricsEntry<'_>],
        bridge: impl Fn(&str) -> String,
    ) -> Self {
        use std::cmp::Reverse;
        use walshadow::tenant::metrics::TenantMetricsEntry;

        let mut active: Vec<_> = entries
            .iter()
            .filter_map(|entry| {
                let TenantMetricsEntry::Attached(t) = entry else {
                    return None;
                };
                Some(((Reverse(t.lag_bytes), Reverse(t.queue_depth), t.id), t))
            })
            .collect();
        let count = active.len();
        if count > 3 {
            active.select_nth_unstable_by_key(3, |(key, _)| *key);
            active.truncate(3);
        }
        active.sort_unstable_by_key(|(key, _)| *key);
        let mut decoder = vec![format!("tenants={count}")];
        let mut xact = Vec::new();
        let mut oracle = Vec::new();
        let mut bridges = Vec::new();
        for (_, t) in active {
            decoder.push(format!("{}={}", t.id, t.decoder.summary()));
            xact.push(format!("{}={}", t.id, t.xact_stats.summary()));
            if let Some(stats) = t.oracle {
                oracle.push(format!("{}={}", t.id, stats.summary()));
            }
            bridges.push(bridge(t.id));
        }
        Self {
            decoder: decoder.join(" "),
            xact: xact.join(" "),
            oracle: oracle.join(" "),
            bridge: bridges.join(" "),
        }
    }
}

fn database_names(tenants: &[Tenant]) -> HashMap<u32, Arc<str>> {
    tenants
        .iter()
        .flat_map(|tenant| {
            let label = Arc::<str>::from(tenant.dbname.as_str());
            tenant.db_oids.iter().map(move |&oid| (oid, label.clone()))
        })
        .collect()
}

impl Supervisor {
    pub(crate) async fn stage_metrics(
        &mut self,
        metrics: &walshadow::metrics::MetricsRegistry,
        now: Instant,
    ) -> Option<walshadow::metrics::MetricsRegistry> {
        if self
            .last_metrics
            .is_some_and(|last| now.duration_since(last) < Duration::from_secs(1))
        {
            return None;
        }
        self.last_metrics = Some(now);
        let staged = self.staged.get_or_insert_default();
        staged.set(metrics.snapshot().await).await;
        Some(staged.clone())
    }
}

pub(crate) async fn publish_metrics(
    shared: &SessionShared,
    staged: Option<walshadow::metrics::MetricsRegistry>,
    tenants_cfg: Option<&walshadow::tenant::TenantsConfig>,
    tenants: &[Tenant],
    supervisor: &mut Supervisor,
    router: &walshadow::tenant::router::TenantRouter,
    bootstrap_oracle: Option<&walshadow::oracle::OracleStats>,
) {
    let (Some(config), Some(staged)) = (tenants_cfg, staged) else {
        return;
    };
    let mut snap = staged.snapshot().await;
    snap.snowflake_retries = tenants
        .iter()
        .filter_map(|t| Some((t.id.clone(), t.snowflake.as_ref()?.retry_status())))
        .collect();
    let head = router.last_record_end();
    let by_id: HashMap<_, _> = tenants.iter().map(|t| (t.id.as_str(), t)).collect();
    let queues: HashMap<_, _> = router
        .tenants()
        .iter()
        .map(|r| (r.id.as_str(), r.sink.in_flight()))
        .collect();
    let mut entries = Vec::with_capacity(config.decls.len());
    let mut lifecycle = Vec::with_capacity(config.decls.len());
    for decl in &config.decls {
        let destination = decl
            .destination_kind()
            .expect("tenant destination validated on load");
        let Some(&t) = by_id.get(decl.id.as_str()) else {
            let view = supervisor.tracker.unattached_metrics(decl);
            entries.push(walshadow::tenant::metrics::TenantMetricsEntry::Inactive {
                id: &decl.id,
                dbname: &decl.dbname,
                phase: view.phase,
                destination,
            });
            lifecycle.push(view);
            continue;
        };
        let sample =
            walshadow::tenant::metrics::BufferSample::capture(&t.ack_probe, &t.xact_buffer).await;
        let queue_depth = queues.get(t.id.as_str()).copied().unwrap_or_default();
        entries.push(walshadow::tenant::metrics::TenantMetricsEntry::Attached(
            Box::new(walshadow::tenant::metrics::AttachedTenantMetrics {
                id: &t.id,
                dbname: &t.dbname,
                phase: if supervisor.is_priming(&t.id) {
                    "priming"
                } else {
                    "active"
                },
                destination,
                ack: sample.ack,
                resume_safe_lsn: sample.resume_safe_lsn,
                lag_bytes: head.saturating_sub(sample.resume_safe_lsn),
                queue_depth,
                xact_stats: sample.xact_stats,
                drain_resident: sample.drain_resident,
                budget: t.pipeline.as_ref().map(|p| &p.budget),
                oracle: t.oracle.as_ref().map(|o| o.stats.as_ref()),
                decoder: t.decoder_stats.as_ref(),
                emitter: t.emitter_stats.as_deref(),
                boundary_hold: t.boundary_hold_stats.as_ref(),
            }),
        ));
        lifecycle.push(walshadow::metrics::TenantMetrics {
            id: t.id.clone(),
            evictions: supervisor.tracker.evictions(&t.id),
            ..Default::default()
        });
    }
    supervisor.status = StatusLines::capture(&entries, |id| by_id[id].bridge_line());
    let db_names = database_names(tenants);
    let db_name = |oid: u32| db_names.get(&oid).cloned().unwrap_or_default();
    supervisor
        .metrics
        .apply(&mut snap, &entries, bootstrap_oracle, &db_name);
    for view in &mut snap.tenants {
        let Some(l) = lifecycle.iter_mut().find(|l| l.id == view.id) else {
            continue;
        };
        view.detach_reason = l.detach_reason;
        view.detach_detail = l.detach_detail.take();
        view.detached_at = l.detached_at;
        view.next_retry_at = l.next_retry_at;
        view.evictions = l.evictions;
    }
    snap.tenant_load = Some(shared.limits.metrics(snap.xact_bytes_in_memory));
    shared.metrics.set(snap).await;
}

pub(crate) async fn boot_tenants(
    args: &Args,
    merged: &mut toml::Table,
    reloader: &walshadow::control::Reloader,
    metrics: &walshadow::metrics::MetricsRegistry,
) -> Result<Option<walshadow::tenant::TenantsConfig>> {
    use walshadow::tenant::{Registry, TenantsConfig, check, ctl};

    let Err(error) = check::validate_async(merged).await else {
        return TenantsConfig::from_table(merged);
    };
    let mut cluster = merged.clone();
    cluster.remove("tenant");
    let (Some(path), Some(Registry::Sql { schema, .. })) = (
        args.ch_config.as_deref(),
        TenantsConfig::from_table(&cluster)?.map(|t| t.registry),
    ) else {
        return Err(error);
    };
    if !tokio::fs::try_exists(ctl::registry_mirror_path(path)).await? {
        return Err(error);
    }
    check::validate_async(&cluster).await?;
    let base = crate::args::cli_base(args);
    reloader
        .mirror_registry(path, &base, &schema, metrics)
        .await?;
    let (next, tenants) = check::load_validated(path, base).await?;
    *merged = next;
    Ok(tenants)
}

/// Mirror the SQL registry into its config fragment every poll, reloading
/// when rows changed, so a row written straight into the table takes effect
pub(crate) fn spawn_registry_poller(
    config: PathBuf,
    cli_base: toml::Table,
    schema: String,
    poll: Duration,
    reloader: Arc<walshadow::control::Reloader>,
    metrics: walshadow::metrics::MetricsRegistry,
    io: &tokio_util::task::TaskTracker,
) -> tokio_util::sync::DropGuard {
    let stop = tokio_util::sync::CancellationToken::new();
    let guard = stop.clone().drop_guard();
    io.spawn(async move {
        while !stop.is_cancelled() {
            match reloader
                .mirror_registry(&config, &cli_base, &schema, &metrics)
                .await
            {
                Ok(true) => {
                    if let Err(e) = reloader.reload().await {
                        tracing::warn!(target: "walshadow::tenant", sanitized_error = %sanitized_detail(&format!("{e:#}")), "reload after registry change failed");
                    }
                }
                Ok(false) => {}
                Err(e) => tracing::warn!(
                    target: "walshadow::tenant",
                    sanitized_error = %sanitized_detail(&format!("{e:#}")),
                    "tenant registry poll failed; keeping the last mirror",
                ),
            }
            let _ = tokio::time::timeout(poll, stop.cancelled()).await;
        }
    });
    guard
}

/// Snowflake storage setup is metadata round trips; do it for every start
/// table concurrently rather than one per opt-in inside the coordinator. A
/// table loading its rows keeps its view unpublished until the load lands
async fn prewarm_start_tables(t: &Tenant, tables: &[walshadow::tenant::StartTable]) {
    use futures::StreamExt;
    let Some(runtime) = t.snowflake.clone() else {
        return;
    };
    let ready = t
        .ready
        .as_ref()
        .is_none_or(|flag| flag.load(Ordering::Acquire));
    let started = Instant::now();
    let mut descs = Vec::with_capacity(tables.len());
    for table in tables {
        let rel = RelName::new(&table.namespace, &table.name);
        if let Ok(Some(desc)) = t.catalog.lock().await.descriptor_by_name(&rel).await {
            descs.push((desc, table.initial_load.clone()));
        }
    }
    let total = descs.len();
    let failed = futures::stream::iter(descs)
        .map(|(desc, mode)| {
            let runtime = runtime.clone();
            async move {
                runtime
                    .prepare_start_table(&desc, &mode, ready)
                    .await
                    .is_err()
            }
        })
        .buffer_unordered(runtime.config.metadata_concurrency)
        .filter(|failed| std::future::ready(*failed))
        .count()
        .await;
    tracing::info!(
        target: "walshadow::tenant",
        tenant = %t.id,
        tables = total,
        failed,
        elapsed_secs = started.elapsed().as_secs_f64(),
        "start tables prewarmed",
    );
}

const SNOWFLAKE_MAINTENANCE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Reclaim Snowflake state below each persisted resume floor, at most once
/// per [`SNOWFLAKE_MAINTENANCE_INTERVAL`]. Failures only delay reclamation
fn spawn_snowflake_maintenance(
    runtime: Arc<walshadow::snowflake::runtime::SnowflakeRuntime>,
    floor: Gate<Floor>,
) -> AbortOnDropHandle<()> {
    task_scope::spawn(async move {
        let mut cut = floor.current();
        loop {
            tokio::time::sleep(SNOWFLAKE_MAINTENANCE_INTERVAL).await;
            let Ok(next) = floor.advance(cut).await else {
                return;
            };
            cut = next;
            if let Err(e) = runtime.maintain(cut.get()).await {
                tracing::warn!(
                    target: "walshadow::snowflake",
                    tenant = runtime.tenant(),
                    floor = %cut,
                    sanitized_error = %sanitized_detail(&format!("{e:#}")),
                    "Snowflake state maintenance failed; retrying next interval",
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use walshadow::tenant::lifecycle::{PersistedState, ReconcileConfig};

    #[tokio::test(start_paused = true)]
    async fn exhausted_resume_budget_requeues_original_cursors_until_a_peer_opens() {
        use walshadow::tenant::lifecycle::BootAction;
        use walshadow::tenant::{Phase, tenant_dir};

        let root: toml::Table =
            toml::from_str("[tenants]\n[tenant.a]\ndbname = 'a_db'\ninitial_load = 'none'\n[tenant.b]\ndbname = 'b_db'\n").unwrap();
        let cfg = TenantsConfig::from_table(&root).unwrap().unwrap();
        let spill = tempfile::tempdir().unwrap();
        let mut retries = ResumeRetries {
            pending: Vec::new(),
            ready_since: None,
            budget: cfg.stall_timeout,
        };
        for decl in &cfg.decls {
            let mut active = TenantState::new(&decl.id, &decl.dbname, 42);
            active.phase = Phase::Active;
            active.attached_lsn = 5;
            active.start_lsn = 10;
            active.eviction_count = 2;
            active
                .store(&tenant_dir(spill.path(), &decl.id))
                .await
                .unwrap();
            retries.pending.push((decl, active));
        }
        let refused =
            anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionRefused));
        for _ in 0..3 {
            tokio::time::advance(cfg.stall_timeout).await;
            for (decl, state) in std::mem::take(&mut retries.pending) {
                assert!(retries.requeue(decl, state, &refused));
            }
            assert_eq!(retries.pending.len(), 2);
        }
        let mut restarted = Supervisor::default();
        for (decl, state) in &retries.pending {
            let (action, saved) = restarted
                .tracker
                .boot_persisted(spill.path(), decl, false, None)
                .await;
            assert_eq!(action, BootAction::Resume);
            assert_eq!(saved.as_ref(), Some(state));
            assert_eq!(restarted.tracker.pending_eviction_count(&decl.id), 2);
        }
        let (decl, state) = retries.pending.pop().unwrap();
        let bad = anyhow::anyhow!("invalid destination database");
        assert!(!retries.requeue(decl, state, &bad));
        retries.ready_since = Some(tokio::time::Instant::now());
        tokio::time::advance(cfg.stall_timeout - Duration::from_secs(1)).await;
        let (decl, state) = retries.pending.pop().unwrap();
        assert!(retries.requeue(decl, state, &refused));
        assert_eq!(retries.remaining(), Duration::from_secs(1));
        tokio::time::advance(Duration::from_secs(1)).await;
        let (decl, state) = retries.pending.pop().unwrap();
        assert!(!retries.requeue(decl, state, &refused));
        assert!(retries.pending.is_empty());
    }

    #[tokio::test]
    async fn transient_tenant_dependencies_do_not_count_as_evictions() {
        use std::io::{Error, ErrorKind};
        let connection = Error::from(ErrorKind::ConnectionRefused);
        let ch = anyhow::Error::new(walshadow::ch::EmitterError::Io(connection))
            .context("reach ClickHouse");
        assert!(transient_dependency(&ch));
        let reload = walshadow::shadow::ShadowError::Process {
            cmd: "pg_ctl reload".into(),
            status: 1,
            stderr: "not running".into(),
        };
        assert!(transient_dependency(
            &anyhow::Error::new(reload).context("publish bridges")
        ));
        let cfg = walshadow::ch::EmitterError::Config("bad database".into());
        assert!(!transient_dependency(&cfg.into()));
        let socket = tempfile::tempdir().unwrap();
        let shadow = open_shadow_sql_client(socket.path(), 9, "nobody", "missing")
            .await
            .unwrap_err();
        assert!(transient_dependency(&shadow));
        assert!(!transient_dependency(&anyhow::anyhow!("database missing")));
        assert!(!transient_dependency(
            &Error::from(ErrorKind::NotFound).into()
        ));
        let root: toml::Table =
            toml::from_str("[tenants]\n[tenant.a]\ndbname = 'a_db'\n[tenant.b]\ndbname = 'b_db'\n")
                .unwrap();
        let cfg = TenantsConfig::from_table(&root).unwrap().unwrap();
        let mut supervisor = Supervisor::default();
        supervisor.retry_attach("a", Duration::from_secs(60));
        supervisor.queue_attach("b");
        assert_eq!(supervisor.next_attach(&cfg, &[]).as_deref(), Some("b"));
        assert_eq!(supervisor.next_attach(&cfg, &[]), None);
        assert_eq!(supervisor.tracker.evictions("a"), [0; DetachReason::COUNT]);
        assert_eq!(
            supervisor
                .tracker
                .unattached_metrics(cfg.get("a").unwrap())
                .phase,
            "pending"
        );
    }

    #[test]
    fn a_previously_queued_attach_cannot_skip_quarantine() {
        let root: toml::Table = toml::from_str("[tenants]\n[tenant.a]\ndbname = 'a_db'\n").unwrap();
        let cfg = TenantsConfig::from_table(&root).unwrap().unwrap();
        let mut supervisor = Supervisor::default();
        supervisor.queue_attach("a");
        let mut state = TenantState::new("a", "a_db", 1);
        supervisor.tracker.record_detached(
            "a",
            &mut state,
            Eviction::new(DetachReason::Lag, "lag"),
            1,
            None,
        );
        assert_eq!(supervisor.next_attach(&cfg, &[]), None);
        assert_eq!(
            supervisor
                .tracker
                .unattached_metrics(cfg.get("a").unwrap())
                .phase,
            "detached"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn maintenance_failure_identifies_the_tenant_and_floor() {
        let dir = tempfile::tempdir().unwrap();
        drop(crate::logging::snowflake_fixture(dir.path()).await);
        let db = rocksdb::DB::open_default(dir.path().join("index")).unwrap();
        db.put(b"toast-truncate/invalid", 1u64.to_le_bytes())
            .unwrap();
        drop(db);
        let runtime = crate::logging::snowflake_fixture(dir.path()).await;
        let (output, _guard) = crate::logging::capture_json();
        let floor = Monotone::default();
        let task = spawn_snowflake_maintenance(runtime, floor.watch());
        tokio::task::yield_now().await;
        floor.publish(Durable::assume_for_test(Pos::new(42)));
        drop(floor);
        task.await.unwrap();
        let log = std::fs::read_to_string(output.path()).unwrap();
        let event: serde_json::Value = serde_json::from_str(&log).unwrap();
        assert_eq!(event["fields"]["tenant"], "acme");
        assert_eq!(event["fields"]["floor"], "0/2A");
        assert!(
            event["fields"]["sanitized_error"]
                .as_str()
                .is_some_and(|s| s.contains("corrupt TOAST truncate key"))
        );
    }

    #[tokio::test]
    async fn shutdown_without_tenants_has_no_parked_worker() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        assert!(futures::poll!(std::pin::pin!(stop_while_parked(&[], &shutdown))).is_pending());
    }

    #[test]
    fn unreadable_reload_blocks_queued_attachment_until_forced() {
        let root: toml::Table =
            toml::from_str("[tenants]\n[tenant.a]\ndbname = 'a_db'\n[tenant.b]\ndbname = 'b_db'\n")
                .unwrap();
        let cfg = TenantsConfig::from_table(&root).unwrap().unwrap();
        let reconcile = ReconcileConfig {
            tenants: &cfg,
            root: &root,
        };
        let mut supervisor = Supervisor::default();
        supervisor.retry_attach("a", Duration::ZERO);
        supervisor.queue_attach("b");
        let unreadable = BTreeMap::from([("a".to_string(), PersistedState::Unreadable)]);
        let plan = supervisor.tracker.reconcile(
            reconcile,
            reconcile,
            std::iter::empty(),
            &BTreeSet::new(),
            &unreadable,
        );
        assert!(!plan.attach.iter().any(|id| id == "a"));
        assert_eq!(supervisor.next_attach(&cfg, &[]), Some("b".into()));
        assert_eq!(supervisor.next_attach(&cfg, &[]), None);

        let plan = supervisor.tracker.reconcile(
            reconcile,
            reconcile,
            std::iter::empty(),
            &BTreeSet::from(["a".to_string()]),
            &unreadable,
        );
        assert!(plan.attach.iter().any(|id| id == "a"));
        supervisor.queue_attach_now("a");
        assert_eq!(supervisor.next_attach(&cfg, &[]), Some("a".into()));
    }

    #[test]
    fn tenant_status_reports_the_three_largest_lags_from_one_sample() {
        use walshadow::tenant::metrics::{AttachedTenantMetrics, TenantMetricsEntry};
        let decoder = walshadow::decoder_sink::DecoderStats::default();
        let boundary = walshadow::boundary_hold::BoundaryHoldStats::default();
        let entries = [
            ("first", 11),
            ("z", 15),
            ("a", 15),
            ("third", 13),
            ("last", 10),
        ]
        .map(|(id, lag_bytes)| {
            TenantMetricsEntry::Attached(Box::new(AttachedTenantMetrics {
                id,
                dbname: id,
                phase: "active",
                destination: walshadow::snowflake::config::DestinationKind::ClickHouse,
                ack: Default::default(),
                resume_safe_lsn: 0,
                lag_bytes,
                queue_depth: 0,
                xact_stats: Default::default(),
                drain_resident: Default::default(),
                budget: None,
                oracle: None,
                decoder: &decoder,
                emitter: None,
                boundary_hold: &boundary,
            }))
        });
        let status = StatusLines::capture(&entries, |id| id.to_string());
        assert_eq!(status.bridge, "a z third");
        assert!(status.decoder.starts_with("tenants=5 a="));
        assert!(status.xact.contains("third="));
        assert!(!status.xact.contains("first="));
        assert!(!status.decoder.contains("last="));
        assert!(status.oracle.is_empty());
    }

    #[tokio::test]
    async fn tenant_staging_publishes_a_complete_sample_once_per_second() {
        let metrics = walshadow::metrics::MetricsRegistry::new();
        let mut supervisor = Supervisor::default();
        let start = Instant::now();
        let first = supervisor.stage_metrics(&metrics, start).await.unwrap();
        first.update(|s| s.emitter_rows_total = 99).await;
        assert_eq!(metrics.snapshot().await.emitter_rows_total, 0);
        metrics.update(|s| s.emitter_rows_total = 42).await;
        for millis in [0, 50, 250, 999] {
            assert!(
                supervisor
                    .stage_metrics(&metrics, start + Duration::from_millis(millis))
                    .await
                    .is_none()
            );
        }
        assert_eq!(first.snapshot().await.emitter_rows_total, 99);
        let second = supervisor
            .stage_metrics(&metrics, start + Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(second.snapshot().await.emitter_rows_total, 42);
        assert_eq!(first.snapshot().await.emitter_rows_total, 42);
    }

    #[tokio::test]
    async fn registry_boot_does_not_replace_bad_operator_input_without_a_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("walshadow.toml");
        let args = crate::args::args_from(&["--config", config.to_str().unwrap()]);
        for registry in ["config", "sql"] {
            let mut merged = toml::toml! {
                [tenants]
                registry = (registry)
                [tenant.acme]
            };
            let original = merged.clone();
            let error = boot_tenants(&args, &mut merged, &Default::default(), &Default::default())
                .await
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("requires dbname"),
                "{error:#}"
            );
            assert_eq!(merged, original);
        }
    }

    #[tokio::test]
    async fn registry_shutdown_drains_the_current_pass_and_skips_the_poll_interval() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let dir = tempfile::tempdir().unwrap();
        let io = tokio_util::task::TaskTracker::new();
        let poller = spawn_registry_poller(
            dir.path().join("walshadow.toml"),
            format!("[source]\nhost = '127.0.0.1'\nport = {port}\nsslmode = 'disable'\n")
                .parse()
                .unwrap(),
            "walshadow".into(),
            Duration::from_secs(60),
            Arc::default(),
            walshadow::metrics::MetricsRegistry::new(),
            &io,
        );
        let (source, _) = timeout(Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
        drop(poller);
        io.close();
        tokio::time::pause();
        assert!(
            timeout(Duration::from_millis(100), io.wait())
                .await
                .is_err()
        );
        tokio::time::resume();
        drop(source);
        timeout(Duration::from_secs(2), io.wait()).await.unwrap();
    }
}
