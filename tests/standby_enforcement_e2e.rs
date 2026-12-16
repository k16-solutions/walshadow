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
use tokio::net::{UnixListener, UnixStream};
use walrus::pg::backup::format_pg_lsn;
use walrus::pg::replication::base_backup::BaseBackupOpts;
use walrus::pg::replication::conn::{ReplicationConn, SystemIdentity};
use walshadow::backup_source::{BackupSink, BackupSource, FileAction, FileMeta, PumpStats};
use walshadow::backup_source_direct::{DirectSource, WalLeg};
use walshadow::shadow::Shadow;
use walshadow::source_feed::{SourceEvent, SourceFeed, StandbyStatus, open_sql_client};
use walshadow::timeline::TimelineHistory;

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
    history: Option<Vec<u8>>,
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
    let mut backup = DirectSource::new(fx::pg_cfg(server, "standby-check"), opts)
        .require_standby(expected, history);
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
    rejected(&primary, id, None, None, "not a hot standby").await?;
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
        None,
        different,
    )
    .await?;
    rejected(&replica, id, None, Some(&other), different).await?;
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
    let sql = open_sql_client(&cfg).await?;
    let mut probe = ReplicationConn::connect(&cfg).await?;
    ensure!(probe.query_rows("SHOW wal_sender_timeout").await?[0][0].as_deref() == Some("100ms"));
    let mut feed = SourceFeed::connect(&cfg).await?;
    let id = feed.identify_system().await?;
    feed.create_temporary_slot("waiting_for_backup").await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    feed.start_physical_replication(Some("waiting_for_backup"), id.xlogpos, id.timeline)
        .await?;
    ensure!(
        feed.parked_status_due().unwrap()
            <= tokio::time::Instant::now() + Duration::from_millis(34)
    );
    feed.with_temporary_slot_feedback(
        Duration::from_secs(2),
        tokio::time::sleep(Duration::from_millis(320)),
    )
    .await?;
    let mut buf = Vec::new();
    let status = StandbyStatus::collapsed(id.xlogpos);
    let until = tokio::time::Instant::now() + Duration::from_millis(320);
    while let Ok(event) = tokio::time::timeout_at(until, feed.next_event(status, &mut buf)).await {
        ensure!(matches!(event?, SourceEvent::Wal(_)));
    }
    feed.with_temporary_slot_feedback(
        TIMEOUT,
        sql.simple_query("SELECT pg_logical_emit_message(false, 'test', 'resumed')"),
    )
    .await??;
    let event = tokio::time::timeout(TIMEOUT, feed.next_event(status, &mut buf)).await??;
    ensure!(matches!(event, SourceEvent::Wal(_)));
    Ok(())
}

fn config(replica: &Shadow) -> String {
    format!(
        "[source]\nslot='ws_standby'\nreplica_host='{}'\nreplica_user='standby_copy'\n\
         [tenants]\ncapacity=4\nbridge_workers=1\n",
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
    ensure!(log.contains("walshadow-branch-") && !log.contains("TIMELINE_HISTORY"));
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
        ensure!(copy.contains("|standby_copy|"));
        ensure!(
            log.lines()
                .take(before)
                .any(|line| line.starts_with(&format!("{pid}|"))
                    && line.contains("pg_catalog.pg_is_in_recovery()"))
        );
    }
    Ok(())
}

fn logged_source(tmp: &tempfile::TempDir) -> Result<Shadow> {
    let source = fx::make_source(tmp);
    source.initdb()?;
    source.write_base_conf()?;
    fx::append_source_conf(&source)?;
    let mut conf = fs::OpenOptions::new()
        .append(true)
        .open(source.config().data_dir.join("postgresql.conf"))?;
    writeln!(
        conf,
        "log_line_prefix='%p|%u|'\nlog_statement='all'\nlog_replication_commands=on"
    )?;
    drop(conf);
    source.start()?;
    Ok(source)
}

async fn seed_databases(source: &Shadow, setup_a: &str) -> Result<()> {
    source.psql_one("CREATE ROLE standby_copy LOGIN REPLICATION")?;
    for id in ["a", "b", "c", "d"] {
        let mut pg = fx::pg_cfg(source, "prepare");
        pg.database = format!("app_{id}");
        source.psql_one(&format!("CREATE DATABASE app_{id}"))?;
        let client = open_sql_client(&pg).await?;
        client
            .batch_execute(
                "CREATE SCHEMA app; CREATE TABLE app.orders(id bigint PRIMARY KEY, note text);
                 INSERT INTO app.orders SELECT g, 'seed' FROM generate_series(1,20) g;
                 GRANT USAGE ON SCHEMA app TO standby_copy;
                 GRANT SELECT ON app.orders TO standby_copy;
                 REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system(),
                     pg_catalog.pg_control_checkpoint() FROM PUBLIC;",
            )
            .await?;
        if id == "a" {
            client.batch_execute(setup_a).await?;
        }
    }
    source.psql_one("CHECKPOINT")?;
    Ok(())
}

#[tokio::test]
async fn tenant_copy_checks_the_actual_standby_after_reload() -> Result<()> {
    if !fx::tools::requirements_available() || !fx::tools::on_path("psql", "--version") {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = logged_source(&tmp)?;
    let _stop = fx::StopOnDrop { sh: &source };
    seed_databases(
        &source,
        "CREATE TABLE app.legacy(id bigint PRIMARY KEY);
         INSERT INTO app.legacy VALUES (1);
         GRANT SELECT ON app.legacy TO standby_copy;",
    )
    .await?;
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
        let a = format!(
            "{}[tenant.a.toast]\nmode='disabled'\n\
             [tenant.a.table.app.legacy]\nreplicate=true\ninitial_load='base_backup'\n",
            tenant("a", ports.ch_tcp)
        );
        fs::write(&file, format!("{}{a}", config(&replica)))?;
        reload(&guard)?;
        wait_until(&source, "standby COPY", || ch.query("SELECT count() FROM tenant_a.app_orders FINAL WHERE _is_deleted=0").is_ok_and(|n| n=="20"))?;
        wait_until(&source, "standby COPY fallback", || ch.query("SELECT count() FROM tenant_a.app_legacy FINAL WHERE _is_deleted=0").is_ok_and(|n| n=="1"))?;
        ensure!(run.stderr().contains("a base_backup initial load requires the primary"));
        ensure!(run.stderr().contains("retrying failed backup load through COPY"));
        ensure!(run.stderr().lines().any(|line| line.contains("BASE_BACKUP reads a standby") && !line.contains("user=")));
        let replica_log = replica.config().data_dir.join("startup.log");
        verify_standby_reads(&fs::read_to_string(&replica_log)?)?;
        replica.psql_one("ALTER SYSTEM SET primary_conninfo = ''")?;
        ensure!(replica.psql_one("SELECT pg_reload_conf()")? == "t");
        wait_until(&source, "WAL receiver to disconnect", || {
            replica.psql_one("SELECT count(*) FROM pg_stat_wal_receiver").is_ok_and(|n| n == "0")
        })?;
        source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'after disconnect')")?;
        let before = fs::metadata(&replica_log)?.len() as usize;
        let d = tenant("d", ports.ch_tcp);
        fs::write(&file, format!("{}{a}{d}", config(&replica)))?;
        reload(&guard)?;
        wait_until(&source, "COPY replay wait", || {
            fs::read_to_string(&replica_log).is_ok_and(|log| {
                log[before..].matches("SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()").count() >= 2
            })
        })?;
        ensure!(replica.psql_one("SELECT pg_promote(true, 10)")? == "t");
        wait_until(&source, "promotion during COPY replay wait", || run.stderr().contains("COPY replica is no longer a hot standby"))?;
        ensure!(!fs::read_to_string(replica_log)?[before..].contains("COPY (SELECT"));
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
        fs::write(&file, format!("{}{a}{d}{b}", config(&fork)))?;
        reload(&guard)?;
        wait_until(&source, "divergent standby rejection", || run.stderr().contains("COPY standby is outside the source timeline history"))?;
        ensure!(!fs::read_to_string(fork_log)?[before..].contains("COPY (SELECT"));
        fs::write(&file, format!("{}{a}{d}{b}{}", config(&source), tenant("c", ports.ch_tcp)))?;
        reload(&guard)?;
        wait_until(&source, "misrouted COPY rejection", || run.stderr().contains("configured COPY replica is not a hot standby"))?;
        ensure!(!run.stderr().contains("source changed — swapping feed"));
        let primary_log = fs::read_to_string(source.config().data_dir.join("startup.log"))?;
        ensure!(!primary_log.lines().any(|line| line.contains("COPY (SELECT") && (line.contains("orders") || line.contains("legacy"))));
        ensure!(!primary_log.lines().any(|line| line.contains("BASE_BACKUP") && line.contains("walshadow-bootstrap-")));
        Ok(())
    }.await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standby_copy_rereads_credentials_while_the_temporary_slot_keeps_its_login() -> Result<()> {
    if !fx::tools::requirements_available() || !fx::tools::on_path("psql", "--version") {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = logged_source(&tmp)?;
    let _stop = fx::StopOnDrop { sh: &source };
    seed_databases(&source, "").await?;
    let credentials = tmp.path().join("source.json");
    let rotate = |id: &str| -> Result<()> {
        let next = credentials.with_extension("next");
        fs::write(
            &next,
            format!(r#"{{"username":"login_{id}","password":"fixture-{id}"}}"#),
        )?;
        fs::rename(next, &credentials)?;
        Ok(())
    };
    for id in ["a", "b", "c"] {
        for route in ["", "|replica"] {
            source.psql_one(&format!(
                r#"CREATE ROLE "login_{id}{route}" LOGIN SUPERUSER REPLICATION PASSWORD 'fixture-{id}'"#
            ))?;
        }
    }
    fs::write(
        source.config().data_dir.join("pg_hba.conf"),
        "local all postgres trust\nlocal replication postgres trust\n\
         local all all scram-sha-256\nlocal replication all scram-sha-256\n",
    )?;
    source.psql_one("SELECT pg_reload_conf()")?;
    source.psql_one("CHECKPOINT")?;
    let replica_dir = tempfile::tempdir()?;
    let replica = standby::start(&source, &replica_dir)?;
    let _replica_stop = fx::StopOnDrop { sh: &replica };
    let ports = fx::Ports::alloc();
    let ch = fx::ChServer::spawn(tempfile::tempdir()?, ports.ch_tcp, ports.ch_http)?;
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let file = tmp.path().join("ws.toml");
    let doc = format!(
        "[source]\nslot='ws_rotation'\ncredentials_file={credentials:?}\nreplica_host={:?}\n\
         replica_user='|replica'\n[tenants]\ncapacity=2\nbridge_workers=1\n",
        replica.config().socket_dir,
    );
    rotate("a")?;
    fs::write(&file, &doc)?;
    let guard = fx::ChildGuard::new(run.spawn(
        &source,
        &file,
        ports.walsender,
        &["--temporary-slot", "--bootstrap-max-rate-kib", "32768"],
    )?);
    let result = async {
        fx::wait_for_backup_streaming(&replica, TIMEOUT)?;
        let sender = "SELECT active_pid FROM pg_replication_slots WHERE slot_name='ws_rotation' AND temporary";
        let owner = source.psql_one(sender)?.parse::<u32>()?;
        let streaming = format!("SELECT count(*) FROM pg_stat_replication WHERE pid={owner} AND usename='login_a' AND state='streaming'");
        wait_until(&source, "original slot owner", || source.psql_one(&streaming).is_ok_and(|n| n == "1"))?;
        rotate("b")?;
        fs::write(&file, format!("{doc}{}", tenant("a", ports.ch_tcp)))?;
        reload(&guard)?;
        wait_until(&source, "rotated standby COPY", || ch.query(
            "SELECT count() FROM tenant_a.app_orders FINAL WHERE _is_deleted=0"
        ).is_ok_and(|n| n == "20"))?;
        let log = fs::read_to_string(replica.config().data_dir.join("startup.log"))?;
        for (user, command) in [
            ("login_a|replica", "BASE_BACKUP"),
            ("login_b|replica", "IDENTIFY_SYSTEM"),
            ("login_b|replica", "COPY (SELECT"),
        ] {
            ensure!(log.lines().any(|line| line.contains(&format!("|{user}|")) && line.contains(command)), "missing {command} by {user}");
        }
        let socket = format!(".s.PGSQL.{}", replica.config().port);
        let endpoint = tmp.path().join(&socket);
        let listener = UnixListener::bind(&endpoint)?;
        let next = doc.replace(
            &format!("{:?}", replica.config().socket_dir),
            &format!("{:?}", tmp.path()),
        );
        fs::write(&file, format!("{next}{}{}", tenant("a", ports.ch_tcp), tenant("b", ports.ch_tcp)))?;
        reload(&guard)?;
        let accept = tokio::spawn(async move { listener.accept().await });
        wait_until(&source, "standby history probe", || accept.is_finished())?;
        let (mut front, _) = accept.await??;
        rotate("c")?;
        let upstream = replica.config().socket_dir.join(socket);
        fs::remove_file(&endpoint)?;
        std::os::unix::fs::symlink(&upstream, &endpoint)?;
        let mut back = UnixStream::connect(upstream).await?;
        let relay = tokio::spawn(async move { tokio::io::copy_bidirectional(&mut front, &mut back).await });
        wait_until(&source, "rotation between standby probe and SQL", || ch.query(
            "SELECT count() FROM tenant_b.app_orders FINAL WHERE _is_deleted=0"
        ).is_ok_and(|n| n == "20"))?;
        relay.await??;
        let after = fs::read_to_string(replica.config().data_dir.join("startup.log"))?;
        let attempts = &after[log.len()..];
        for (role, query) in [("login_b|replica", "IDENTIFY_SYSTEM"), ("login_c|replica", "IDENTIFY_SYSTEM"), ("login_c|replica", "COPY (SELECT")] {
            ensure!(attempts.lines().any(|line| line.contains(role) && line.contains(query)), "missing {query} by {role}");
        }
        ensure!(!run.stderr().contains("login_c"));
        ensure!(source.psql_one(sender)? == owner.to_string());
        ensure!(source.psql_one(&streaming)? == "1");
        ensure!(!run.stderr().contains("fixture-") && !run.stderr().contains("login_b"));
        Ok(())
    }.await;
    fx::finish_daemon(guard, &run, result);
    ensure!(source.psql_one("SELECT count(*) FROM pg_replication_slots WHERE temporary")? == "0");
    Ok(())
}

fn route_connections(
    endpoint: &Shadow,
    nodes: &[&Shadow],
) -> Result<tokio::task::JoinHandle<Result<()>>> {
    let socket = |node: &Shadow| {
        node.config()
            .socket_dir
            .join(format!(".s.PGSQL.{}", node.config().port))
    };
    let listener = UnixListener::bind(socket(endpoint))?;
    let destinations = nodes.iter().copied().map(socket).collect::<Vec<_>>();
    Ok(tokio::spawn(async move {
        for destination in destinations {
            let (mut front, _) = listener.accept().await?;
            let mut back = UnixStream::connect(destination).await?;
            tokio::spawn(async move { tokio::io::copy_bidirectional(&mut front, &mut back).await });
        }
        Ok(())
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_rejects_an_independently_promoted_sibling_on_the_same_timeline() -> Result<()> {
    if !fx::tools::requirements_available() || !fx::tools::on_path("psql", "--version") {
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let ancestor = logged_source(&root)?;
    let _ancestor_stop = fx::StopOnDrop { sh: &ancestor };
    seed_databases(
        &ancestor,
        "GRANT USAGE ON SCHEMA pg_toast TO standby_copy;
         DO $$ BEGIN
             EXECUTE format('GRANT SELECT ON %s TO standby_copy',
                 (SELECT reltoastrelid::regclass FROM pg_class WHERE oid = 'app.orders'::regclass));
         END $$;",
    )
    .await?;
    let tmp = tempfile::tempdir()?;
    let source = standby::start(&ancestor, &tmp)?;
    let _stop = fx::StopOnDrop { sh: &source };
    let cascade_dir = tempfile::tempdir()?;
    let cascade = standby::start(&source, &cascade_dir)?;
    let _cascade_stop = fx::StopOnDrop { sh: &cascade };
    ensure!(source.psql_one("SELECT pg_promote(true, 10)")? == "t");
    source.psql_one("CHECKPOINT")?;
    ancestor.psql_one("SELECT pg_switch_wal()")?;
    let other_dir = tempfile::tempdir()?;
    let other = standby::start(&ancestor, &other_dir)?;
    let _other_stop = fx::StopOnDrop { sh: &other };
    ensure!(other.psql_one("SELECT pg_promote(true, 10)")? == "t");
    other.psql_one("CHECKPOINT")?;
    let replica_dir = tempfile::tempdir()?;
    let replica = standby::start(&source, &replica_dir)?;
    let _replica_stop = fx::StopOnDrop { sh: &replica };
    let sibling_dir = tempfile::tempdir()?;
    let sibling = standby::start(&other, &sibling_dir)?;
    let _sibling_stop = fx::StopOnDrop { sh: &sibling };
    let identity = "SELECT system_identifier FROM pg_control_system()";
    let timeline = "SELECT timeline_id FROM pg_control_checkpoint()";
    ensure!(source.psql_one(identity)? == sibling.psql_one(identity)?);
    ensure!(source.psql_one(timeline)? == "2" && sibling.psql_one(timeline)? == "2");
    let mut primary = ReplicationConn::connect(&fx::pg_cfg(&source, "identity")).await?;
    let expected = primary.identify_system().await?;
    let (_, raw) = primary
        .timeline_history(2)
        .await?
        .context("missing primary history")?;
    let mut fork = ReplicationConn::connect(&fx::pg_cfg(&other, "sibling")).await?;
    let (_, sibling_raw) = fork
        .timeline_history(2)
        .await?
        .context("missing sibling history")?;
    let switch = TimelineHistory::parse(2, &raw)?
        .begin_of(2)
        .context("missing switchpoint")?;
    ensure!(Some(switch) != TimelineHistory::parse(2, &sibling_raw)?.begin_of(2));
    drop((primary, fork));
    let sibling_log = sibling.config().data_dir.join("startup.log");
    let before = fs::metadata(&sibling_log)?.len() as usize;
    rejected(
        &sibling,
        expected,
        Some(raw),
        Some(&source),
        "backup source timeline history differs from the primary",
    )
    .await?;
    let log = fs::read_to_string(&sibling_log)?;
    ensure!(log[before..].contains("TIMELINE_HISTORY 2") && !log[before..].contains("BASE_BACKUP"));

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
        let replica_log = replica.config().data_dir.join("startup.log");
        let backup = fs::read_to_string(&replica_log)?;
        ensure!(backup.contains("TIMELINE_HISTORY 2") && backup.contains("BASE_BACKUP"));
        let replayed = format!("SELECT pg_last_wal_replay_lsn() > '{}'::pg_lsn", format_pg_lsn(switch));
        wait_until(&source, "replay past promotion", || cascade.psql_one(&replayed).is_ok_and(|v| v=="t"))?;
        ensure!(cascade.psql_one(timeline)? == "1");
        let cascade_log = cascade.config().data_dir.join("startup.log");
        let start = fs::metadata(&cascade_log)?.len() as usize;
        let endpoint_dir = tempfile::tempdir()?;
        let endpoint = fx::make_source(&endpoint_dir);
        let route = route_connections(&endpoint, &[&cascade, &sibling, &cascade].repeat(2))?;
        let before = fs::metadata(&sibling_log)?.len() as usize;
        let a = tenant("a", ports.ch_tcp);
        fs::write(&file, format!("{}{a}", config(&endpoint)))?;
        reload(&guard)?;
        wait_until(&source, "promoted branch COPY", || ch.query("SELECT count() FROM tenant_a.app_orders FINAL WHERE _is_deleted=0").is_ok_and(|n| n=="20"))?;
        ensure!(route.is_finished());
        route.await??;
        ensure!(cascade.psql_one(timeline)? == "1");
        let log = fs::read_to_string(cascade_log)?;
        ensure!(log[start..].contains("TIMELINE_HISTORY 2"));
        for table in ["pg_toast", "orders"] {
            ensure!(log[start..].lines().any(|line| {
                line.contains("|standby_copy|") && line.contains("COPY (SELECT") && line.contains(table)
            }));
        }
        let log = fs::read_to_string(&sibling_log)?;
        ensure!(log[before..].contains("walshadow-branch-") && !log[before..].contains("COPY (SELECT"));

        let split_dir = tempfile::tempdir()?;
        let split = fx::make_source(&split_dir);
        let mut nodes = vec![&replica];
        nodes.extend([&sibling; 20]);
        let route = route_connections(&split, &nodes)?;
        let before = fs::metadata(&sibling_log)?.len() as usize;
        let b = tenant("b", ports.ch_tcp);
        fs::write(&file, format!("{}{a}{b}", config(&split)))?;
        reload(&guard)?;
        wait_until(&source, "unpaired COPY rejection", || run.stderr().contains("COPY could not pair SQL and history connections on the same standby"))?;
        ensure!(route.is_finished());
        route.await??;
        let log = fs::read_to_string(&sibling_log)?;
        ensure!(log[before..].matches("walshadow-branch-").count() == 20 && !log[before..].contains("COPY (SELECT"));

        let before = log.len();
        fs::write(&file, format!("{}{a}{b}{}", config(&sibling), tenant("c", ports.ch_tcp)))?;
        reload(&guard)?;
        wait_until(&source, "same-timeline sibling rejection", || run.stderr().contains("COPY standby is outside the source timeline history"))?;
        let log = fs::read_to_string(sibling_log)?;
        ensure!(log[before..].contains("TIMELINE_HISTORY 2") && !log[before..].contains("COPY (SELECT"));
        Ok(())
    }.await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}
