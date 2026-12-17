#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, watch};
use walshadow::copy_backfill::{BackfillTasks, CopyBackfiller};
use walshadow::desc_log::{DescLogIdentity, DescriptorLog};
use walshadow::emit::stats::EmitterStats;
use walshadow::emitter_config::{EmitterConfig, InstanceConfig};
use walshadow::mapping::{
    ColumnMapping, InitialLoadMode, MappingHandle, TableMapping, TableTarget, mapping_handle,
};
use walshadow::schema::{RelDescriptor, RelName};
use walshadow::shadow::Shadow;
use walshadow::shadow_catalog::ShadowCatalog;
use walshadow::task_scope::TaskScope;
use walshadow::timeline::TimelineHistory;
use walshadow::visibility_pending::PendingLedger;

struct Fixture {
    source: Shadow,
    ch: fx::ChServer,
    emitter: EmitterConfig,
    mapping: MappingHandle,
    catalog: Arc<Mutex<ShadowCatalog>>,
    log: Arc<DescriptorLog>,
    desc: Arc<RelDescriptor>,
    stats: Arc<EmitterStats>,
    _tmp: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let source = fx::start_bridged_source(&tmp);
        let stop = fx::StopOnDrop { sh: &source };
        source
            .psql_one(
                "CREATE TABLE public.t (id int PRIMARY KEY, name text NOT NULL); \
                 ALTER TABLE public.t REPLICA IDENTITY FULL; \
                 INSERT INTO public.t VALUES (1, 'one'), (2, 'two'), (3, 'three'); \
                 CHECKPOINT",
            )
            .unwrap();
        let (bridge, mut catalog) = fx::connect_catalog(&source, "tenant-backfill-cancel").await;
        let (_, descs) = catalog.fetch_all_descriptors().await.unwrap();
        let desc = Arc::new(
            descs
                .into_iter()
                .find(|d| d.rel_name == RelName::new("public", "t"))
                .unwrap(),
        );
        std::fs::create_dir_all(tmp.path().join("descriptors")).unwrap();
        let log = Arc::new(
            DescriptorLog::open(
                &tmp.path().join("descriptors"),
                DescLogIdentity {
                    pg_major: bridge.info().pg_version_num / 10000,
                    system_id: source
                        .psql_one("SELECT system_identifier FROM pg_control_system()")
                        .unwrap(),
                    timeline: 1,
                    db_oid: desc.rfn.db_node,
                    wal_seg_size: 16 << 20,
                },
            )
            .await
            .unwrap(),
        );
        let ports = fx::Ports::alloc();
        let ch =
            fx::ChServer::spawn(tempfile::tempdir().unwrap(), ports.ch_tcp, ports.ch_http).unwrap();
        fx::create_ch_dest_table(&ch, "default", "t").unwrap();
        let emitter = EmitterConfig {
            conn: InstanceConfig {
                port: ports.ch_tcp,
                ..Default::default()
            },
            inserter_pool_size: 4,
            byte_budget: 1 << 20,
            row_budget: 1,
            ..Default::default()
        };
        let mapping = mapping_handle(
            [(
                desc.rel_name.clone(),
                TableMapping {
                    target: TableTarget::new("default", "t"),
                    columns: vec![
                        ColumnMapping {
                            src_attnum: 1,
                            target_name: "id".into(),
                            target_type: "Int32".into(),
                            type_pinned: false,
                        },
                        ColumnMapping {
                            src_attnum: 2,
                            target_name: "name".into(),
                            target_type: "String".into(),
                            type_pinned: false,
                        },
                    ],
                    tees: Vec::new(),
                },
            )]
            .into_iter()
            .collect(),
        );
        std::mem::forget(stop);
        Self {
            source,
            ch,
            emitter,
            mapping,
            catalog: Arc::new(Mutex::new(catalog)),
            log,
            desc,
            stats: Arc::new(EmitterStats::default()),
            _tmp: tmp,
        }
    }

    fn system_id(&self) -> u64 {
        self.source
            .psql_one("SELECT system_identifier FROM pg_control_system()")
            .unwrap()
            .parse()
            .unwrap()
    }

    async fn backfiller(&self, dir: &Path, tasks: Option<&BackfillTasks>) -> Arc<CopyBackfiller> {
        let source_major: u32 = self
            .source
            .psql_one("SELECT current_setting('server_version_num')::int / 10000")
            .unwrap()
            .parse()
            .unwrap();
        let scope = tasks.map_or_else(TaskScope::default, |tasks| tasks.scope().clone());
        let mut backfiller = CopyBackfiller::new(
            fx::pg_cfg(&self.source, "tenant-backfill-cancel"),
            walshadow::config::DestEmitter::new(Arc::new(self.emitter.clone()), None),
            self.mapping.clone(),
            self.stats.clone(),
            self.catalog.clone(),
            self.log.clone(),
            dir,
            None,
            watch::channel(Arc::new(TimelineHistory::root(1))).1,
            None,
            None,
            source_major,
            self.system_id(),
            PendingLedger::load(dir, self.system_id())
                .await
                .unwrap()
                .shared(),
            scope,
        )
        .await
        .unwrap();
        if let Some(tasks) = tasks {
            backfiller = backfiller.with_backfill_tasks(tasks);
        }
        Arc::new(backfiller)
    }

    fn rows(&self) -> String {
        self.ch
            .query("SELECT id, name FROM default.t FINAL ORDER BY id")
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self.source.stop();
    }
}

struct ArchiveRoot {
    settings: walrus::config::Settings,
    storage: walrus::storage::DynStorage,
    _root: tempfile::TempDir,
}

fn archive_root() -> ArchiveRoot {
    let root = tempfile::tempdir().unwrap();
    let storage: walrus::storage::DynStorage =
        Arc::new(walrus::storage::fs::FsStorage::new(root.path()).unwrap());
    let settings = walrus::config::Settings {
        storage: walrus::config::StorageSettings::Fs {
            path: root.path().to_string_lossy().into_owned(),
        },
        compression: walrus::compression::Method::None,
        compression_level: 0,
        ..Default::default()
    };
    ArchiveRoot {
        settings,
        storage,
        _root: root,
    }
}

async fn push_backup(fx: &Fixture, archive: &ArchiveRoot) {
    walrus::pg::backup::push::handle(
        &archive.settings,
        archive.storage.clone(),
        walrus::pg::backup::push::PushArgs::default(),
        fx::pg_cfg(&fx.source, "tenant-backfill-push"),
    )
    .await
    .unwrap();
}

fn read_ledger(dir: &Path) -> toml::Value {
    toml::from_str(&std::fs::read_to_string(dir.join("backfills.toml")).unwrap()).unwrap()
}

async fn wait_done(backfiller: &CopyBackfiller, dir: &Path) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while backfiller.pending_count() != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("backfill completes");
    tokio::time::timeout(Duration::from_secs(30), async {
        while std::fs::read_to_string(walshadow::visibility_pending::ledger_path(dir))
            .is_ok_and(|l| l.contains("[[carry]]"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("pending visibility settles");
}

#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Logs;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl Logs {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let logs = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    async fn wait_for(&self, needle: &str) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !self.text().contains(needle) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("log {needle:?} never appeared:\n{}", self.text()));
    }
}

/// Closing a tenant's backfill scope cancels a sleeping backup retry task,
/// and the ledger resumes the object-store pass at its original boundary
#[tokio::test(flavor = "current_thread")]
async fn cancelled_delayed_backup_retry_resumes_at_its_original_boundary() {
    if !fx::tools::requirements_available() {
        return;
    }
    let (logs, _guard) = Logs::capture();
    let mut fx = Fixture::new().await;
    let archive = archive_root();
    fx.emitter.backup = Some(archive.settings.clone());
    let dir = tempfile::tempdir().unwrap();
    let parent = TaskScope::default();
    let tasks = BackfillTasks::new(&parent);
    let backfiller = fx.backfiller(dir.path(), Some(&tasks)).await;
    backfiller
        .note_opt_in(&fx.desc, InitialLoadMode::ObjectStore, 200)
        .await;
    logs.wait_for("backup backfill pass failed before reading the backup")
        .await;
    tasks.shutdown().await;
    assert!(parent.is_empty());
    assert_eq!(Arc::strong_count(&backfiller), 1);
    assert_eq!(backfiller.pending_by_mode(), [0, 0, 1]);
    drop(backfiller);
    push_backup(&fx, &archive).await;

    let restarted = fx.backfiller(dir.path(), None).await;
    assert_eq!(restarted.pending_by_mode(), [0, 0, 1]);
    restarted
        .note_opt_in(&fx.desc, InitialLoadMode::Copy, 300)
        .await;
    wait_done(&restarted, dir.path()).await;
    assert_eq!(fx.rows(), "1\tone\n2\ttwo\n3\tthree");
    let ledger = read_ledger(dir.path());
    let entry = ledger["backfill"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["relname"].as_str() == Some("t"))
        .unwrap();
    assert_eq!(entry["mode"].as_str(), Some("object_store"));
    assert_eq!(entry["s_lsn"].as_str(), Some("0/C8"));
    assert_eq!(entry["done"].as_bool(), Some(true));
}
