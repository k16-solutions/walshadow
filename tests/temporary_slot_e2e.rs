#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "common/standby.rs"]
mod standby;

use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use walshadow::shadow::Shadow;
use walshadow::source_feed::SourceFeed;

const TIMEOUT: Duration = Duration::from_secs(12);
const TENANTS: &str = "[tenants]\ncapacity=2\nbridge_workers=1\n";
const SLOT: &str = "[source]\nslot='ws_trial'\n";
const FLAGS: &[&str] = &["--temporary-slot", "--bootstrap-max-rate-kib", "32768"];
const STREAMING: &str = "SELECT count(*) FROM pg_replication_slots s
    JOIN pg_stat_replication r ON r.pid=s.active_pid
    WHERE temporary AND slot_name='ws_trial' AND state='streaming'";
const DISCONNECT: &str = "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
    WHERE temporary AND slot_name='ws_trial'";

fn ready() -> bool {
    fx::tools::pg_available() && fx::tools::on_path("psql", "--version")
}

fn wait_for(source: &Shadow, sql: &str, expected: &str) -> Result<()> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let got = source.psql_one(sql)?;
        if got == expected {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "{sql} returned {got:?}, expected {expected:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn no_slots(source: &Shadow) -> Result<()> {
    wait_for(source, "SELECT count(*) FROM pg_replication_slots", "0")
}

fn signal(child: &fx::ChildGuard, sig: &str) -> Result<()> {
    let pid = child.child.as_ref().context("missing daemon")?.id();
    ensure!(
        Command::new("kill")
            .args([sig, &pid.to_string()])
            .status()?
            .success(),
        "kill {sig} failed"
    );
    Ok(())
}

fn exit(guard: &mut fx::ChildGuard, success: bool) -> Result<()> {
    let mut child = guard.child.take().context("missing daemon")?;
    let status = fx::wait_with_timeout(&mut child, TIMEOUT)?;
    ensure!(
        status.success() == success,
        "unexpected daemon status {status}"
    );
    Ok(())
}

#[tokio::test]
async fn replication_socket_owns_the_reservation_and_drops_it_on_disconnect() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let cfg = fx::pg_cfg(&source, "temporary-slot-test");
    let mut feed = SourceFeed::connect(&cfg).await?;
    for name in ["", "UPPER", "bad-name", "bad\"name", &"x".repeat(64)] {
        ensure!(feed.create_temporary_slot(name).await.is_err());
    }
    feed.sql_client().await?;
    feed.create_temporary_slot("123").await?;
    feed.drop_sql_client();
    let owner = source
        .psql_one(
            "SELECT active_pid FROM pg_replication_slots WHERE slot_name='123' AND temporary
         AND slot_type='physical' AND restart_lsn IS NOT NULL",
        )?
        .parse::<u32>()?;
    let mut other = SourceFeed::connect(&cfg).await?;
    ensure!(other.create_temporary_slot("123").await.is_err());
    drop(other);
    let ident = feed.identify_system().await?;
    feed.start_physical_replication(Some("123"), ident.xlogpos, ident.timeline)
        .await?;
    wait_for(
        &source,
        &format!(
            "SELECT count(*) FROM pg_stat_replication WHERE pid={owner} AND state='streaming'"
        ),
        "1",
    )?;
    drop(feed);
    no_slots(&source)
}

#[tokio::test]
async fn refuses_unowned_slots_flags_and_stale_state_before_bootstrap() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    let doc = format!("{SLOT}{TENANTS}");
    let reject = |body: &str, mode: &str, extra: &[&str], message: &str| -> Result<()> {
        fs::write(&config, body)?;
        let mut args = FLAGS.to_vec();
        args.extend_from_slice(extra);
        let mut guard = fx::ChildGuard::new(run.spawn_mode(
            &source,
            &config,
            ports.walsender,
            mode,
            &args,
            &[],
        )?);
        let result = (|| {
            exit(&mut guard, false)?;
            let log = run.stderr();
            ensure!(log.contains(message), "missing {message:?}");
            ensure!(!log.contains("temporary physical replication slot ready"));
            Ok(())
        })();
        fx::finish_daemon(guard, &run, result);
        Ok(())
    };
    reject(SLOT, "direct", &[], "requires the [tenants] layout")?;
    reject(TENANTS, "direct", &[], "requires --slot")?;
    reject(
        &doc,
        "object_store",
        &[],
        "requires a fresh direct bootstrap",
    )?;
    for flag in [
        "--skip-preflight",
        "--ignore-cursor",
        "--bootstrap-wal-from-archive",
        "--keep-shadow-running",
    ] {
        reject(&doc, "direct", &[flag], "cannot be used with")?;
    }
    reject(
        &doc,
        "direct",
        &["--start-lsn", "0/0"],
        "cannot be used with",
    )?;
    for dir in [&run.spill_dir, &run.filter_dir, &run.shadow_data_dir] {
        fs::create_dir_all(dir)?;
        let file = dir.join("stale");
        fs::write(&file, b"preserve")?;
        reject(&doc, "direct", &[], "requires an empty directory")?;
        ensure!(fs::read(&file)? == b"preserve");
        fs::remove_file(file)?;
    }
    no_slots(&source)?;
    source.psql_one("SELECT pg_create_physical_replication_slot('ws_trial', true)")?;
    reject(&doc, "direct", &[], "already exists")?;
    source.psql_one("ALTER SYSTEM SET wal_level = 'replica'")?;
    source.stop()?;
    source.start()?;
    reject(
        &doc,
        "direct",
        &[],
        "pre-flight rejected temporary slot source",
    )?;
    ensure!(
        source.psql_one(
            "SELECT slot_name FROM pg_replication_slots WHERE NOT temporary AND NOT active"
        )? == "ws_trial"
    );
    Ok(())
}

#[tokio::test]
async fn bootstrap_failure_releases_the_slot() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    fs::write(
        &config,
        format!(
            "{SLOT}replica_host='{}/missing'\n{TENANTS}",
            tmp.path().display()
        ),
    )?;
    let mut guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, FLAGS)?);
    let result = async {
        exit(&mut guard, false)?;
        ensure!(
            run.stderr()
                .contains("temporary physical replication slot ready")
        );
        ensure!(run.stderr().contains("BASE_BACKUP reads a standby"));
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn disconnect_ends_the_run_and_restart_refuses_its_manifest() -> Result<()> {
    interrupted_stream(
        |source| {
            ensure!(source.psql_one(DISCONNECT)? == "t");
            Ok(())
        },
        "temporary slot source stream interrupted",
    )
    .await
}

#[tokio::test]
async fn clean_source_shutdown_also_ends_the_run() -> Result<()> {
    interrupted_stream(
        |source| source.stop().context("stop primary"),
        "temporary slot source stream ended",
    )
    .await
}

async fn interrupted_stream(interrupt: fn(&Shadow) -> Result<()>, reason: &str) -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    fs::write(&config, TENANTS)?;
    let flags = ["--temporary-slot", "--slot", "ws_trial"];
    let mut guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, &flags)?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        interrupt(&source)?;
        exit(&mut guard, false)?;
        ensure!(run.stderr().contains(reason));
        if !source.is_running()? {
            source.start()?;
        }
        no_slots(&source)?;
        guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, &flags)?);
        exit(&mut guard, false)?;
        ensure!(run.stderr().contains("cannot resume"));
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn losing_the_reservation_during_base_backup_prevents_streaming() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    fs::write(&config, format!("{SLOT}{TENANTS}"))?;
    let mut guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, FLAGS)?);
    let result = async {
        fx::wait_for_backup_streaming(&source, TIMEOUT)?;
        ensure!(source.psql_one(DISCONNECT)? == "t");
        exit(&mut guard, false)?;
        ensure!(
            run.stderr()
                .contains("cannot start replication on the temporary slot")
        );
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn graceful_shutdown_releases_the_slot() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    fs::write(&config, format!("{SLOT}{TENANTS}"))?;
    let mut guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, FLAGS)?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        signal(&guard, "-TERM")?;
        exit(&mut guard, true)?;
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn standby_backup_and_live_attach_keep_the_primary_slot_until_rotation() -> Result<()> {
    if !ready() || !fx::tools::pg_basebackup_available() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("CREATE DATABASE app_a")?;
    source.psql_one("CHECKPOINT")?;
    let replica_dir = tempfile::tempdir()?;
    let standby = standby::start(&source, &replica_dir)?;
    let sc = standby.config();
    let _stop_standby = fx::StopOnDrop { sh: &standby };
    ensure!(standby.psql_one("SELECT pg_is_in_recovery()")? == "t");
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    let doc = format!(
        "{SLOT}replica_host='{}'\n{TENANTS}",
        sc.socket_dir.display()
    );
    fs::write(&config, &doc)?;
    let mut guard = fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, FLAGS)?);
    let result = async {
        fx::wait_for_backup_streaming(&standby, TIMEOUT)?;
        let owner = source.psql_one("SELECT active_pid FROM pg_replication_slots WHERE temporary AND slot_name='ws_trial' AND restart_lsn IS NOT NULL")?.parse::<u32>()?;
        ensure!(source.psql_one("SELECT count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()")? == "0", "source SQL sidecar left idle during backup");
        no_slots(&standby)?;
        let streaming = format!("SELECT count(*) FROM pg_stat_replication WHERE pid={owner} AND state='streaming'");
        wait_for(&source, &streaming, "1")?;
        fs::write(&config, format!("{doc}[tenant.a]\ndbname='app_a'\n"))?;
        signal(&guard, "-HUP")?;
        let deadline = Instant::now() + TIMEOUT;
        while !run.stderr().contains("tenant primed; start scope published") {
            ensure!(Instant::now() < deadline, "tenant did not activate");
            source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'advance')")?;
            std::thread::sleep(Duration::from_millis(100));
        }
        ensure!(source.psql_one(&streaming)? == "1");
        fs::write(&config, doc.replace("ws_trial", "ws_new"))?;
        signal(&guard, "-HUP")?;
        exit(&mut guard, false)?;
        ensure!(run.stderr().contains("cannot switch sources or slots"));
        no_slots(&source)
    }.await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}
