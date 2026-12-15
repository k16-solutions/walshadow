#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "common/standby.rs"]
mod standby;

use std::fs;
use std::io::Write;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use walrus::pg::replication::base_backup::BaseBackupOpts;
use walrus::pg::replication::conn::{ReplicationConn, SystemIdentity};
use walshadow::backup_source::{BackupSink, BackupSource, FileAction, FileMeta, PumpStats};
use walshadow::backup_source_direct::{DirectSource, WalLeg};
use walshadow::shadow::Shadow;
use walshadow::source_feed::{SourceFeed, open_sql_client};

const TIMEOUT: Duration = Duration::from_secs(15);

struct Skip;
#[async_trait::async_trait]
impl BackupSink for Skip {
    async fn begin(&self, _: &FileMeta) -> std::io::Result<FileAction> {
        Ok(FileAction::Skip)
    }
}

async fn rejected(
    server: &Shadow,
    expected: SystemIdentity,
    leg: Option<&Shadow>,
    reason: &str,
) -> Result<()> {
    let opts = BaseBackupOpts {
        label: "standby-check".into(),
        fast_checkpoint: true,
        no_verify_checksums: false,
        max_rate_kib: None,
        wal: false,
    };
    let mut backup =
        DirectSource::new(fx::pg_cfg(server, "standby-check"), opts).require_standby(expected);
    if let Some(wal) = leg {
        backup = backup.with_wal_leg(WalLeg {
            source: fx::pg_cfg(wal, "window-check"),
        });
    }
    let tmp = tempfile::tempdir()?;
    let err = Box::new(backup)
        .run(
            tmp.path().into(),
            Arc::new(Skip),
            Arc::new(PumpStats::default()),
        )
        .await
        .unwrap_err();
    ensure!(format!("{err:#}").contains(reason), "{err:#}");
    Ok(())
}

#[tokio::test]
async fn physical_reads_require_the_expected_hot_standby_and_wal_branch() -> Result<()> {
    if !fx::tools::pg_available() || !fx::tools::pg_basebackup_available() {
        return Ok(());
    }
    let temp = tempfile::tempdir()?;
    let primary = fx::start_source(&temp);
    let _stop = fx::StopOnDrop { sh: &primary };
    let mut feed = ReplicationConn::connect(&fx::pg_cfg(&primary, "identify")).await?;
    let id = feed.identify_system().await?;
    rejected(&primary, id, None, "not a hot standby").await?;
    let replica_dir = tempfile::tempdir()?;
    let replica = standby::start(&primary, &replica_dir)?;
    let _replica_stop = fx::StopOnDrop { sh: &replica };
    let other_dir = tempfile::tempdir()?;
    let other = fx::start_source(&other_dir);
    let _other_stop = fx::StopOnDrop { sh: &other };
    let different = "system ID or timeline differs from the primary";
    rejected(
        &replica,
        SystemIdentity {
            timeline: id.timeline + 1,
            ..id
        },
        None,
        different,
    )
    .await?;
    rejected(
        &replica,
        SystemIdentity {
            system_id: id.system_id + 1,
            ..id
        },
        None,
        different,
    )
    .await?;
    rejected(&replica, id, Some(&other), different).await?;
    Ok(())
}

#[tokio::test]
async fn idle_slot_survives_wal_sender_timeout_before_streaming() -> Result<()> {
    if !fx::tools::pg_available() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let primary = fx::make_source(&tmp);
    primary.initdb()?;
    primary.write_base_conf()?;
    fx::append_source_conf(&primary)?;
    let mut conf = fs::OpenOptions::new()
        .append(true)
        .open(primary.config().data_dir.join("postgresql.conf"))?;
    writeln!(conf, "wal_sender_timeout='100ms'")?;
    drop(conf);
    primary.start()?;
    let _stop = fx::StopOnDrop { sh: &primary };
    let cfg = fx::pg_cfg(&primary, "standby-timeout");
    let mut probe = ReplicationConn::connect(&cfg).await?;
    ensure!(probe.query_rows("SHOW wal_sender_timeout").await?[0][0].as_deref() == Some("100ms"));
    let mut feed = SourceFeed::connect(&cfg).await?;
    let id = feed.identify_system().await?;
    feed.create_temporary_slot("waiting_for_backup").await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    feed.start_physical_replication(Some("waiting_for_backup"), id.xlogpos, id.timeline)
        .await?;
    Ok(())
}

fn config(replica: &Shadow) -> String {
    format!(
        "[source]\nslot='ws_standby'\nreplica_host='{}'\n[tenants]\ncapacity=4\nbridge_workers=1\n",
        replica.config().socket_dir.display()
    )
}

fn tenant(id: &str, port: u16) -> String {
    format!(
        "[tenant.{id}]\ndbname='app_{id}'\n\
         [tenant.{id}.ch]\nhost='127.0.0.1'\nport={port}\ndatabase='tenant_{id}'\n\
         [tenant.{id}.stream]\nreplicate_all=false\n\
         [tenant.{id}.table.app.orders]\nreplicate=true\ninitial_load='copy'\n\
         [tenant.{id}.namespace.app]\ntarget_database='tenant_{id}'\nauto_create=true\n"
    )
}

fn reload(guard: &fx::ChildGuard) -> Result<()> {
    let pid = guard.child.as_ref().context("daemon missing")?.id();
    ensure!(
        Command::new("kill")
            .args(["-HUP", &pid.to_string()])
            .status()?
            .success()
    );
    Ok(())
}

fn wait_until(source: &Shadow, what: &str, mut ready: impl FnMut() -> bool) -> Result<()> {
    let deadline = Instant::now() + TIMEOUT;
    while !ready() {
        ensure!(Instant::now() < deadline, "timed out waiting for {what}");
        source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'advance')")?;
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

fn verify_standby_reads(log: &str) -> Result<()> {
    let (before, backup) = log
        .lines()
        .enumerate()
        .find(|(_, line)| line.contains("BASE_BACKUP") && line.contains("walshadow-bootstrap-"))
        .context("no BASE_BACKUP on standby")?;
    let (pid, _) = backup.split_once('|').context("backup pid")?;
    let mut commands = log
        .lines()
        .take(before)
        .filter(|line| line.starts_with(&format!("{pid}|")));
    ensure!(commands.any(|line| line.contains("IDENTIFY_SYSTEM")));
    ensure!(commands.any(|line| line.contains("SHOW in_hot_standby")));
    ensure!(backup.contains("MAX_RATE 32768"));
    for table in ["orders", "legacy"] {
        let (before, copy) = log
            .lines()
            .enumerate()
            .find(|(_, line)| line.contains("COPY (SELECT") && line.contains(table))
            .with_context(|| format!("no COPY of {table} on standby"))?;
        let (pid, _) = copy.split_once('|').context("missing COPY backend pid")?;
        ensure!(
            log.lines()
                .take(before)
                .any(|line| line.starts_with(&format!("{pid}|"))
                    && line.contains("pg_catalog.pg_is_in_recovery()"))
        );
    }
    Ok(())
}

#[tokio::test]
async fn tenant_copy_checks_the_actual_standby_after_reload() -> Result<()> {
    if !fx::tools::requirements_available() || !fx::tools::on_path("psql", "--version") {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::make_source(&tmp);
    source.initdb()?;
    source.write_base_conf()?;
    fx::append_source_conf(&source)?;
    let mut conf = fs::OpenOptions::new()
        .append(true)
        .open(source.config().data_dir.join("postgresql.conf"))?;
    writeln!(
        conf,
        "log_line_prefix='%p|'\nlog_statement='all'\nlog_replication_commands=on"
    )?;
    drop(conf);
    source.start()?;
    let _stop = fx::StopOnDrop { sh: &source };
    for id in ["a", "b", "c"] {
        let mut pg = fx::pg_cfg(&source, "prepare");
        pg.database = format!("app_{id}");
        source.psql_one(&format!("CREATE DATABASE app_{id}"))?;
        open_sql_client(&pg)
            .await?
            .batch_execute(
                "CREATE SCHEMA app; CREATE TABLE app.orders(id bigint PRIMARY KEY, note text);
                 INSERT INTO app.orders SELECT g, 'seed' FROM generate_series(1,20) g;
                 CREATE TABLE app.legacy(id bigint PRIMARY KEY);
                 INSERT INTO app.legacy VALUES (1);",
            )
            .await?;
    }
    source.psql_one("CHECKPOINT")?;
    let replica_dir = tempfile::tempdir()?;
    let replica = standby::start(&source, &replica_dir)?;
    let _replica_stop = fx::StopOnDrop { sh: &replica };
    let ports = fx::Ports::alloc();
    let ch = fx::ChServer::spawn(tempfile::tempdir()?, ports.ch_tcp, ports.ch_http)?;
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let file = tmp.path().join("ws.toml");
    fs::write(&file, config(&replica))?;
    let guard = fx::ChildGuard::new(run.spawn(
        &source,
        &file,
        ports.walsender,
        &["--bootstrap-max-rate-kib", "32768"],
    )?);
    let result = async {
        fx::wait_for_backup_streaming(&replica, TIMEOUT)?;
        wait_until(&source, "slot stream", || source.psql_one(
            "SELECT count(*) FROM pg_replication_slots s JOIN pg_stat_replication r ON s.active_pid=r.pid WHERE s.slot_name='ws_standby' AND r.state='streaming'"
        ).is_ok_and(|n| n=="1"))?;
        let a = format!("{}[tenant.a.table.app.legacy]\nreplicate=true\ninitial_load='base_backup'\n", tenant("a", ports.ch_tcp));
        fs::write(&file, format!("{}{a}", config(&replica)))?;
        reload(&guard)?;
        wait_until(&source, "standby COPY", || ch.query("SELECT count() FROM tenant_a.app_orders FINAL WHERE _is_deleted=0").is_ok_and(|n| n=="20"))?;
        wait_until(&source, "standby COPY fallback", || ch.query("SELECT count() FROM tenant_a.app_legacy FINAL WHERE _is_deleted=0").is_ok_and(|n| n=="1"))?;
        ensure!(run.stderr().contains("a base_backup initial load requires the primary"));
        ensure!(run.stderr().contains("retrying failed backup load through COPY"));
        ensure!(run.stderr().lines().any(|line| line.contains("BASE_BACKUP reads a standby") && !line.contains("user=")));
        verify_standby_reads(&fs::read_to_string(replica.config().data_dir.join("startup.log"))?)?;
        ensure!(replica.psql_one("SELECT pg_promote(true, 10)")? == "t");
        replica.psql_one("CHECKPOINT")?;
        let fork_dir = tempfile::tempdir()?;
        let fork = standby::start(&replica, &fork_dir)?;
        let _fork_stop = fx::StopOnDrop { sh: &fork };
        let identity = "SELECT system_identifier FROM pg_control_system()";
        let timeline = "SELECT timeline_id FROM pg_control_checkpoint()";
        ensure!(source.psql_one(identity)? == fork.psql_one(identity)?);
        ensure!(source.psql_one(timeline)? != fork.psql_one(timeline)?);
        ensure!(fork.psql_one("SELECT pg_is_in_recovery()")? == "t");
        let fork_log = fork.config().data_dir.join("startup.log");
        let before = fs::metadata(&fork_log)?.len() as usize;
        let b = tenant("b", ports.ch_tcp);
        fs::write(&file, format!("{}{a}{b}", config(&fork)))?;
        reload(&guard)?;
        wait_until(&source, "divergent standby rejection", || run.stderr().contains("COPY standby is outside the source timeline history"))?;
        ensure!(!fs::read_to_string(fork_log)?[before..].contains("COPY (SELECT"));
        fs::write(&file, format!("{}{a}{b}{}", config(&source), tenant("c", ports.ch_tcp)))?;
        reload(&guard)?;
        wait_until(&source, "misrouted COPY rejection", || run.stderr().contains("configured COPY replica is not a hot standby"))?;
        let primary_log = fs::read_to_string(source.config().data_dir.join("startup.log"))?;
        ensure!(!primary_log.lines().any(|line| line.contains("COPY (SELECT") && (line.contains("orders") || line.contains("legacy"))));
        ensure!(!primary_log.lines().any(|line| line.contains("BASE_BACKUP") && line.contains("walshadow-bootstrap-")));
        Ok(())
    }.await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}
