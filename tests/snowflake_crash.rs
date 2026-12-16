#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "snowflake_crash/journal.rs"]
mod journal;
#[path = "snowflake_crash/warehouse.rs"]
mod warehouse;

use std::{
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use tokio::sync::{Mutex, oneshot};
use tokio_postgres::{Client, NoTls};
use uuid::Uuid;
use walrus::{
    compression,
    config::{Settings, StorageSettings},
    pg::{backup::push, wal},
    storage::{DynStorage, fs::FsStorage},
};
use walshadow::{
    crash_test::Point,
    manifest::Manifest,
    pg::parse_pg_lsn,
    shadow::Shadow,
    snowflake::{config::AckAfter, crash::Step, state::BatchPhase},
};
use warehouse::{Event, Transport, Warehouse};

const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operation {
    Snapshot,
    Delivery,
    Stale,
    Group,
    Pending,
    Schema,
    Rename,
    Truncate,
    TruncateOptIn,
    Handoff,
    Drop,
}

fn acknowledged(manifest: &Path, cutoff: u64) -> Result<bool> {
    let saved: Manifest = toml::from_str(&fs::read_to_string(manifest)?)?;
    Ok(saved.lsn.emitter_ack.get() >= cutoff)
}

async fn connect(cluster: &Shadow) -> Result<Client> {
    let (client, connection) = tokio_postgres::Config::new()
        .host_path(&cluster.config().socket_dir)
        .port(cluster.config().port)
        .user("postgres")
        .dbname("postgres")
        .connect(NoTls)
        .await?;
    walshadow::task_scope::detach(connection);
    Ok(client)
}

async fn archive(source: &Shadow, path: &Path) -> Result<String> {
    let settings = Settings {
        storage: StorageSettings::Fs {
            path: path.display().to_string(),
        },
        compression: compression::Method::None,
        compression_level: 0,
        ..Default::default()
    };
    fs::create_dir(path)?;
    let storage: DynStorage = Arc::new(FsStorage::new(path)?);
    push::handle(
        &settings,
        storage.clone(),
        push::PushArgs::default(),
        fx::pg_cfg(source, "snapshot"),
    )
    .await?;
    source.psql_one("SELECT pg_switch_wal()")?;
    for entry in fs::read_dir(source.config().data_dir.join("pg_wal"))? {
        let entry = entry?;
        let name = entry.file_name();
        if name.len() == 24 && name.as_encoded_bytes().iter().all(u8::is_ascii_hexdigit) {
            wal::push::handle(&settings, storage.clone(), &entry.path()).await?;
        }
    }
    Ok(format!(
        "\n[backup]\narchive = \"file://{}\"\n",
        path.display()
    ))
}

struct Drill<'a> {
    source: &'a Shadow,
    destination: &'a Shadow,
    mock: Arc<Mutex<Warehouse>>,
    run: fx::DaemonRun,
    child: fx::ChildGuard,
    config: PathBuf,
    arm: PathBuf,
    port: u16,
    walsender: u16,
    operation: Operation,
    step: Step,
    deaths: usize,
    ack: AckAfter,
    state: PathBuf,
}

impl Drill<'_> {
    fn start(&mut self) -> Result<()> {
        let s3 = format!("http://127.0.0.1:{}", self.port);
        self.child.child = Some(self.run.spawn_mode(
            self.source,
            &self.config,
            self.walsender,
            if self.operation == Operation::Snapshot {
                "object-store"
            } else {
                "direct"
            },
            &[
                "--slot",
                "snowflake_crash",
                "--bootstrap-wind-down-secs",
                "0",
            ],
            &[
                ("WALSHADOW_TEST_CRASH", self.arm.display().to_string()),
                (
                    "PGHOST",
                    self.source.config().socket_dir.display().to_string(),
                ),
                ("PGPORT", self.source.config().port.to_string()),
                ("PGUSER", "postgres".into()),
                ("PGDATABASE", "postgres".into()),
                ("AWS_ENDPOINT_URL_S3", s3),
                ("AWS_ACCESS_KEY_ID", "fixture".into()),
                ("AWS_SECRET_ACCESS_KEY", "fixture".into()),
                ("AWS_CONFIG_FILE", "/dev/null".into()),
                ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null".into()),
                ("AWS_EC2_METADATA_DISABLED", "true".into()),
                ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "false".into()),
                ("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED".into()),
                ("NO_PROXY", "127.0.0.1".into()),
                ("TOKIO_WORKER_THREADS", "2".into()),
            ],
        )?);
        Ok(())
    }

    async fn wait(&mut self, label: &str, mut done: impl FnMut() -> Result<bool>) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(error) = &self.mock.lock().await.failure {
                bail!("mock failed during {label}: {error}");
            }
            let child = self.child.child.as_mut().context("missing daemon")?;
            if let Some(status) = child.try_wait()? {
                self.child.child = None;
                bail!("daemon exited during {label}: {status}");
            }
            if done()? {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "timed out during {label}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn ready(&mut self) -> Result<()> {
        let addr = self.run.metrics_addr;
        self.wait("WAL pump start", || {
            Ok(fx::http_get(addr, "/metrics")
                .ok()
                .and_then(|body| fx::parse_metric(&body, "walshadow_source_timeline"))
                .is_some_and(|timeline| timeline > 0))
        })
        .await
    }

    async fn arm(&self, step: Step) -> Result<()> {
        self.mock.lock().await.events.clear();
        fs::write(&self.arm, format!("{:?}", Point::Snowflake(step)))?;
        Ok(())
    }

    async fn killed(&mut self, step: Step) -> Result<Vec<Event>> {
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(error) = &self.mock.lock().await.failure {
                bail!("mock failed before {step:?}: {error}");
            }
            let child = self.child.child.as_mut().context("missing daemon")?;
            if let Some(status) = child.try_wait()? {
                self.child.child = None;
                break status;
            }
            ensure!(Instant::now() < deadline, "{step:?} never fired");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        ensure!(
            status.signal() == Some(libc::SIGKILL),
            "expected {step:?}, got {status}"
        );
        let hit = self.arm.with_extension("hit");
        ensure!(fs::read_to_string(&hit)? == "0", "unexpected crash marker");
        fs::remove_file(hit)?;
        fs::remove_file(&self.arm)?;
        self.deaths += 1;
        let events = std::mem::take(&mut self.mock.lock().await.events);
        eprintln!("SIGKILL {step:?} {events:?}");
        Ok(events)
    }

    async fn journal(&mut self, op: Operation, sql: &str) -> Result<()> {
        let (release, hold) = oneshot::channel();
        let table = if matches!(op, Operation::Truncate | Operation::Drop) {
            "discard"
        } else {
            "items"
        };
        let oid = if self.operation == op {
            let oid = self
                .source
                .psql_one(&format!("SELECT 'cdc.{table}'::regclass::oid"))?;
            self.arm(self.step).await?;
            if self.step == Step::LiveReplayed {
                self.mock.lock().await.hold_storage = Some(hold);
            }
            Some(oid.parse()?)
        } else {
            None
        };
        if op == Operation::Snapshot {
            self.start()?;
        } else {
            self.source.psql_one(sql)?;
        }
        if let Some(oid) = oid {
            if self.step == Step::LiveReplayed {
                let mock = self.mock.clone();
                self.wait("generation storage check", || {
                    Ok(mock.try_lock().is_ok_and(|m| m.hold_storage.is_none()))
                })
                .await?;
                self.seed_live_replay(op, oid)?;
                ensure!(
                    release.send(()).is_ok(),
                    "publication stopped before replay"
                );
            }
            self.killed(self.step).await?;
            self.check_phase(op, oid, self.step)?;
            let terminal = match (op, self.step) {
                (Operation::Drop, _) => Step::DropComplete,
                (Operation::Snapshot, Step::Prepared) => Step::Aborted,
                _ => Step::Replayed,
            };
            if self.step != terminal {
                self.arm(terminal).await?;
                self.start()?;
                self.killed(terminal).await?;
                self.check_phase(op, oid, terminal)?;
                if self.step == Step::LiveReplayed {
                    self.compare(table)?;
                }
            }
            self.start()?;
        }
        if op == Operation::Snapshot || self.operation == op {
            self.ready().await?;
        }
        Ok(())
    }

    async fn deliver(&mut self, transport: Transport) -> Result<()> {
        let step = self.step;
        let size = match transport {
            Transport::Stream => 5,
            Transport::Copy => 1200,
        };
        let sent = !matches!(step, Step::PayloadSynced | Step::Enqueued);
        let acked = self.ack == AckAfter::Outbox && sent;
        let (release, hold) = oneshot::channel();
        if self.operation == Operation::Delivery {
            self.arm(step).await?;
            if acked {
                self.mock.lock().await.hold = Some(hold);
            }
        }
        let before_commit = self.source.psql_one(&format!(
            "BEGIN;
             INSERT INTO cdc.items SELECT i, repeat('x', {size}) || i FROM generate_series(10, 3100) i;
             UPDATE cdc.items SET v = 'changed' WHERE id = 1;
             DELETE FROM cdc.items WHERE id = 2;
             UPDATE cdc.items SET v = 'intermediate' WHERE id = 10;
             UPDATE cdc.items SET v = 'final' WHERE id = 10;
             SELECT pg_current_wal_insert_lsn(); COMMIT"
        ))?;
        if self.operation != Operation::Delivery {
            return Ok(());
        }
        let cutoff = parse_pg_lsn(&before_commit).context("missing source LSN")?;
        let manifest = self.run.spill_dir.join("manifest.toml");
        if acked {
            self.wait("outbox acknowledgement", || acknowledged(&manifest, cutoff))
                .await?;
            ensure!(
                release.send(()).is_ok(),
                "landing stopped before acknowledgement"
            );
        }
        let events = self.killed(step).await?;
        ensure!(
            acknowledged(&manifest, cutoff)? == acked,
            "unexpected acknowledgement at {step:?}"
        );
        let id = self.check_delivery(step, &events)?;
        let applied = matches!(step, Step::Applied | Step::PayloadRemoved);
        let read_back = applied || step == Step::ReceiptRead;
        let merged = read_back || step == Step::Merged;
        let landed = sent && step != Step::Staged;
        ensure!(events.contains(&Event::Staged) == (transport == Transport::Copy && sent));
        ensure!(events.contains(&Event::Landed(transport, id.clone())) == landed);
        ensure!(events.contains(&Event::Merged) == merged);
        ensure!(events.contains(&Event::ReadBack) == read_back);
        if merged {
            self.compare("items")?;
        } else {
            ensure!(
                self.destination
                    .psql_one("SELECT string_agg(v, ',' ORDER BY id) FROM cdc.items")?
                    == "first,delete,seed"
            );
        }
        if step == Step::PayloadSynced {
            self.arm(Step::Enqueued).await?;
            self.start()?;
            let replay = self.killed(Step::Enqueued).await?;
            ensure!(replay.is_empty());
            self.check_delivery(Step::Enqueued, &replay)?;
        } else if !applied {
            self.arm(Step::ReceiptRead).await?;
            self.start()?;
            let replay = self.killed(Step::ReceiptRead).await?;
            ensure!(
                replay.first() == Some(&Event::Probe(id.clone(), merged)),
                "did not probe receipt for {id} first: {replay:?}"
            );
            if merged {
                ensure!(
                    replay.len() == 1,
                    "re-applied a batch with a receipt: {replay:?}"
                );
            } else {
                ensure!(replay.iter().filter(|e| **e == Event::Merged).count() == 1);
                ensure!(
                    replay.contains(&Event::Landed(transport, id.clone()))
                        == (!landed || transport == Transport::Copy)
                );
                ensure!(replay.contains(&Event::Reused) == (sent && transport == Transport::Copy));
            }
            self.compare("items")?;
        }
        self.start()?;
        self.ready().await?;
        Ok(())
    }

    async fn equal(&mut self, table: &str, marker: &str) -> Result<()> {
        let destination = self.destination;
        self.wait(table, || {
            Ok(destination
                .psql_one(&format!(
                    "SELECT EXISTS (SELECT FROM cdc.{table} WHERE {marker})"
                ))
                .is_ok_and(|present| present == "t"))
        })
        .await?;
        self.compare(table)
    }

    fn compare(&self, table: &str) -> Result<()> {
        let sql = format!("SELECT row_to_json(t)::text FROM cdc.{table} t ORDER BY id");
        let source = self.source.psql_one(&sql)?;
        let saved = self.destination.psql_one(&sql)?;
        ensure!(
            source == saved,
            "row mismatch in {table}: {} source, {} destination, first difference {:?}",
            source.lines().count(),
            saved.lines().count(),
            source.lines().zip(saved.lines()).position(|(a, b)| a != b)
        );
        Ok(())
    }

    async fn concurrent_deliveries(&mut self) -> Result<()> {
        let group = self.operation == Operation::Group;
        self.arm(self.step).await?;
        let (old, hold) = oneshot::channel();
        if group {
            self.mock.lock().await.hold_probe = Some(hold);
        } else {
            self.mock.lock().await.hold = Some(hold);
        }
        self.source.psql_one(
            "BEGIN; UPDATE cdc.items SET v = 'stale' WHERE id = 1;
             INSERT INTO cdc.items VALUES (9, 'resurrected'); COMMIT",
        )?;
        let mock = self.mock.clone();
        self.wait("first delivery", || {
            Ok(mock
                .try_lock()
                .is_ok_and(|m| m.hold.is_none() && m.hold_probe.is_none()))
        })
        .await?;
        let (new, hold) = oneshot::channel();
        if !group {
            self.mock.lock().await.hold = Some(hold);
        }
        let lsn = self.source.psql_one(
            "BEGIN; UPDATE cdc.items SET v = 'newest' WHERE id = 1;
             DELETE FROM cdc.items WHERE id = 9; SELECT pg_current_wal_insert_lsn(); COMMIT",
        )?;
        let manifest = self.run.spill_dir.join("manifest.toml");
        let cutoff = parse_pg_lsn(&lsn).context("missing update LSN")?;
        self.wait("both outbox acknowledgements", || {
            acknowledged(&manifest, cutoff)
        })
        .await?;
        if group {
            self.verified_pair().await?;
            ensure!(old.send(()).is_ok());
            let events = self.killed(Step::Applied).await?;
            let [
                Event::Landed(Transport::Stream, first),
                Event::Verified,
                Event::Probe(verified, false),
                Event::Landed(Transport::Stream, second),
                Event::Verified,
                Event::Merged,
                Event::ReadBack,
            ] = events.as_slice()
            else {
                bail!("expected a single grouped MERGE: {events:?}");
            };
            ensure!(first == verified && first != second);
            self.check_partial_group(first, second)?;
            self.compare("items")?;
            self.arm(Step::ReceiptRead).await?;
            self.start()?;
            let replay = self.killed(Step::ReceiptRead).await?;
            ensure!(replay == [Event::Probe(second.clone(), true)]);
            self.start()?;
            return self.ready().await;
        }
        ensure!(new.send(()).is_ok());
        let events = self.killed(Step::Merged).await?;
        drop(old);
        let [
            Event::Landed(Transport::Stream, first),
            Event::Landed(Transport::Stream, second),
            Event::Verified,
            Event::Probe(verified, false),
            Event::Merged,
        ] = events.as_slice()
        else {
            bail!("expected only the newer batch to merge: {events:?}");
        };
        ensure!(second == verified && first != second);
        self.compare("items")?;
        self.arm(Step::Merged).await?;
        self.start()?;
        let recovered = self.killed(Step::Merged).await?;
        ensure!(recovered.contains(&Event::Probe(first.clone(), false)));
        ensure!(recovered.contains(&Event::Verified));
        self.compare("items")?;
        self.start()?;
        self.ready().await
    }

    async fn workload(&mut self, transport: Transport, pending: Option<Client>) -> Result<()> {
        self.journal(Operation::Snapshot, "").await?;
        self.equal("items", "id = 3").await?;
        if let Some(client) = pending {
            if self.operation == Operation::Pending {
                self.arm(self.step).await?;
            }
            client.batch_execute("COMMIT").await?;
            if self.operation == Operation::Pending {
                let events = self.killed(self.step).await?;
                ensure!(
                    events
                        .iter()
                        .any(|e| matches!(e, Event::Landed(Transport::Stream, _)))
                );
                if self.step != Step::PendingRetired {
                    self.arm(Step::PendingRetired).await?;
                    self.start()?;
                    self.killed(Step::PendingRetired).await?;
                }
                self.start()?;
                self.ready().await?;
            }
            self.equal("items", "id = 8").await?;
        }
        if matches!(self.operation, Operation::Stale | Operation::Group) {
            self.concurrent_deliveries().await?;
        }
        self.deliver(transport).await?;
        self.source
            .psql_one("INSERT INTO cdc.items VALUES (4, 'after-restart')")?;
        self.equal("items", "id = 4").await?;
        self.journal(
            Operation::Schema,
            "BEGIN;
             INSERT INTO cdc.items VALUES (9, 'before alter');
             ALTER TABLE cdc.items ADD COLUMN extra text;
             INSERT INTO cdc.items VALUES (0, 'after alter', 'keep');
             COMMIT",
        )
        .await?;
        self.source
            .psql_one("INSERT INTO cdc.items VALUES (5, 'schema', 'new')")?;
        self.equal("items", "id = 5").await?;
        self.journal(
            Operation::Rename,
            "BEGIN; ALTER TABLE cdc.items RENAME COLUMN extra TO status;
             ALTER TABLE cdc.items RENAME TO renamed; COMMIT",
        )
        .await?;
        self.source
            .psql_one("INSERT INTO cdc.renamed VALUES (6, 'rename', NULL)")?;
        self.equal("renamed", "id = 6").await?;
        self.source.psql_one(
            "CREATE TABLE cdc.discard (id int PRIMARY KEY, v text);
             INSERT INTO cdc.discard VALUES (7, 'before'), (8, 'retired'),
                 (-1, 'old'), (-2, 'deleted'), (-3, 'stale')",
        )?;
        self.equal("discard", "id = 8").await?;
        self.journal(Operation::Truncate, "TRUNCATE cdc.discard")
            .await?;
        if self.operation == Operation::Handoff {
            self.arm(self.step).await?;
        }
        self.source
            .psql_one("INSERT INTO cdc.discard VALUES (7, 'resumed')")?;
        if self.operation == Operation::Handoff {
            self.killed(self.step).await?;
            self.arm(Step::Enqueued).await?;
            self.start()?;
            self.killed(Step::Enqueued).await?;
            self.start()?;
            self.ready().await?;
        }
        self.equal("discard", "v = 'resumed'").await?;
        self.journal(
            Operation::Drop,
            "BEGIN; INSERT INTO cdc.discard VALUES (9, 'x'); DROP TABLE cdc.discard; COMMIT",
        )
        .await?;
        let destination = self.destination;
        self.wait("DROP", || {
            Ok(destination.psql_one("SELECT to_regclass('cdc.discard') IS NULL")? == "t")
        })
        .await?;
        if self.deaths == 1 {
            self.arm(Step::Enqueued).await?;
        }
        self.source
            .psql_one("UPDATE cdc.renamed SET status = 'done' WHERE id = 6")?;
        if self.deaths == 1 {
            self.killed(Step::Enqueued).await?;
            self.start()?;
            self.ready().await?;
            self.source
                .psql_one("INSERT INTO cdc.renamed VALUES (3101, 'fresh', 'after-final-restart')")
                .context("commit new WAL after the final restart")?;
            self.equal("renamed", "id = 3101").await?;
        }
        ensure!(self.deaths == 2, "expected two daemon crashes");
        self.equal("renamed", "status = 'done'").await?;
        let mut child = self.child.child.take().context("missing daemon")?;
        fx::tools::stop_gracefully(&mut child);
        ensure!(child.wait()?.success(), "daemon shutdown failed");
        self.compare("renamed")?;
        ensure!(
            self.destination.psql_one(
                "SELECT to_regclass('cdc.items') IS NULL AND to_regclass('cdc.discard') IS NULL"
            )? == "t"
        );
        self.check_journals()
    }
}

async fn drill(
    operation: Operation,
    step: Step,
    ack: AckAfter,
    transport: Transport,
) -> Result<()> {
    if !fx::tools::pg_available() || !fx::tools::pg_basebackup_available() {
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let destination_root = tempfile::tempdir()?;
    let destination = fx::start_source(&destination_root);
    let _destination_stop = fx::StopOnDrop { sh: &destination };
    let source = fx::start_source(&root);
    let _source_stop = fx::StopOnDrop { sh: &source };
    source.apply_schema_dump(
        "CREATE SCHEMA cdc;
         CREATE TABLE cdc.items (id int PRIMARY KEY, v text);
         ALTER TABLE cdc.items REPLICA IDENTITY FULL;
         INSERT INTO cdc.items VALUES (1,'first'),(2,'delete'),(3,'seed');
         CHECKPOINT;
         SELECT pg_switch_wal();",
    )?;
    let token = Uuid::new_v4().to_string();
    let token_file = root.path().join("fixture");
    fs::write(&token_file, &token)?;
    let (port, mock, _server) = Warehouse::listen(connect(&destination).await?, token).await?;
    let config = root.path().join("config.toml");
    let state = root.path().join("state");
    let mode = match ack {
        AckAfter::Apply => "apply",
        AckAfter::Outbox => "outbox",
    };
    let pending = if operation == Operation::Pending || step == Step::PendingCaptured {
        let client = connect(&source).await?;
        client
            .batch_execute("BEGIN; INSERT INTO cdc.items VALUES (8, 'pending')")
            .await?;
        source.psql_one("CHECKPOINT")?;
        Some(client)
    } else {
        None
    };
    let backup = if operation == Operation::Snapshot {
        if step == Step::LiveReplayed {
            source
                .psql_one(
                    "INSERT INTO cdc.items VALUES (-1, 'old'), (-2, 'deleted'), (-3, 'snapshot');
                     CHECKPOINT",
                )
                .context("checkpoint the snapshot replay rows")?;
        }
        archive(&source, &root.path().join("backup")).await?
    } else {
        String::new()
    };
    let channels = if matches!(operation, Operation::Stale | Operation::Group) {
        2
    } else {
        1
    };
    let (operation, opt_in) = if operation == Operation::TruncateOptIn {
        (Operation::Truncate, "[table.cdc.discard]\nreplicate = true")
    } else {
        (operation, "")
    };
    fs::write(
        &config,
        format!(
            r#"
[destination]
kind = "snowflake"
[namespace.cdc]
drop_table_strategy = "drop"
{opt_in}
[snowflake_policy]
allowed_host_suffixes = ["walshadow.invalid"]
[snowflake]
account_url = "https://local.walshadow.invalid:{port}"
user = "TEST"
role = "TEST"
warehouse = "TEST"
database = "TEST"
max_in_flight = {channels}
channels_per_table = {channels}
merge_interval_ms = 1
flush_interval_ms = 50
ack_after = "{mode}"
[snowflake.auth]
method = "oauth"
token_file = "{}"
[snowflake.state]
directory = "{}"
max_bytes = 67108864
[snowflake.stage]
bucket = "test-bucket"
prefix = "stage"
region = "us-east-1"
name = "TEST.WALSHADOW_INTERNAL.STAGE"
{backup}
"#,
            token_file.display(),
            state.display()
        ),
    )?;
    let mut h = Drill {
        source: &source,
        destination: &destination,
        mock,
        run: fx::DaemonRun::prepare(root.path(), fx::reserve_port())?,
        child: fx::ChildGuard { child: None },
        config,
        arm: root.path().join("daemon.arm"),
        port,
        walsender: fx::reserve_port(),
        operation,
        step,
        deaths: 0,
        ack,
        state,
    };
    let result = h
        .workload(transport, pending)
        .await
        .with_context(|| format!("{operation:?} {step:?} {ack:?} {transport:?}"));
    fx::finish_daemon(h.child, &h.run, result);
    Ok(())
}

macro_rules! cases {
    ($suite:ident, $operation:ident, $ack:ident, $transport:ident, $($test:ident => $step:ident),+ $(,)?) => {
        mod $suite {
            use super::*;
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
                async fn $test() -> Result<()> {
                    drill(Operation::$operation, Step::$step, AckAfter::$ack, Transport::$transport).await
                }
            )+
        }
    };
}

macro_rules! delivery {
    ($suite:ident, $ack:ident, $transport:ident $(, $test:ident => $step:ident)?) => {
        cases!($suite, Delivery, $ack, $transport,
            synced => PayloadSynced,
            enqueued => Enqueued,
            $($test => $step,)?
            landed => Landed,
            verified => Verified,
            merged => Merged,
            read_back => ReceiptRead,
            applied => Applied,
            removed => PayloadRemoved,
        );
    };
}

delivery!(stream_apply, Apply, Stream);
delivery!(stream_outbox, Outbox, Stream);
delivery!(copy_apply, Apply, Copy, staged => Staged);
delivery!(copy_outbox, Outbox, Copy, staged => Staged);
cases!(stale, Stale, Outbox, Stream, older_batch_after_newer_delete => Merged);
cases!(group, Group, Outbox, Stream, partial_retirement => Applied);
cases!(pending, Pending, Apply, Stream,
    merged => Merged,
    read_back => ReceiptRead,
    promoted => PendingPromoted,
    retired => PendingRetired,
);

macro_rules! publication {
    ($suite:ident, $operation:ident, $ack:ident, $($test:ident => $step:ident),+) => {
        cases!($suite, $operation, $ack, Stream,
            $($test => $step,)+
            prepared => Prepared,
            sealed => SnapshotSealed,
            loaded => Loaded,
            live_replayed => LiveReplayed,
            switched => ViewSwitched,
            pointer => PointerAdvanced,
            published => Published,
            replayed => Replayed,
        );
    };
}

publication!(snapshot, Snapshot, Apply,
    captured => PendingCaptured,
    synced => PayloadSynced,
    removed => PayloadRemoved,
    enqueued => Enqueued,
    bound => SnapshotBound,
    registered => SnapshotRegistered,
    staged => Staged,
    landed => Landed,
    verified => Verified,
    merged => Merged,
    read_back => ReceiptRead,
    applied => Applied
);
publication!(truncate, Truncate, Outbox, registered => TruncateRegistered);
publication!(truncate_opt_in, TruncateOptIn, Outbox, registered => TruncateRegistered);
cases!(handoff, Handoff, Apply, Stream, rotated => TruncateRotated, completed => TruncateHandedOff);

macro_rules! schema {
    ($suite:ident, $operation:ident, $ack:ident $(, $test:ident => $step:ident)*) => {
        cases!($suite, $operation, $ack, Stream,
            registered => SchemaRegistered,
            prepared => Prepared,
            projected => SchemaProjected,
            loaded => Loaded,
            switched => SchemaViewSwitched,
            pointer => SchemaPointerAdvanced,
            published => Published,
            recorded => SchemaRecorded,
            replayed => Replayed,
            $($test => $step,)*
        );
    };
}

schema!(schema, Schema, Apply);
schema!(rename, Rename, Outbox, renamed => ViewRenamed, target => RenameTargetRecorded);
cases!(drop_table, Drop, Apply, Stream,
    registered => DropRegistered,
    dropped => ViewDropped,
    retired => DropRetired,
    complete => DropComplete,
);
