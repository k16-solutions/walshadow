#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "common/standby.rs"]
mod standby;

use std::fs;
use std::process::Command;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use walshadow::shadow::{Shadow, ShadowConfig};
use walshadow::source_feed::{SourceEvent, SourceFeed, StandbyStatus, open_sql_client};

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
async fn a_long_attachment_resumes_the_idle_source_on_its_original_socket() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    let mut feed = SourceFeed::connect(&fx::pg_cfg(&source, "parked-attach")).await?;
    let id = feed.identify_system().await?;
    feed.create_temporary_slot("ws_trial").await?;
    feed.start_physical_replication(Some("ws_trial"), id.xlogpos, id.timeline)
        .await?;
    let mut buf = Vec::new();
    let status = StandbyStatus::collapsed(id.xlogpos);
    while let Ok(event) =
        tokio::time::timeout(Duration::from_millis(50), feed.next_event(status, &mut buf)).await
    {
        ensure!(matches!(event?, SourceEvent::Wal(_)));
    }
    tokio::time::pause();
    feed.with_temporary_slot_feedback(
        Duration::from_secs(80),
        tokio::time::sleep(Duration::from_secs(65)),
    )
    .await?;
    tokio::time::resume();
    source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'resumed')")?;
    let next = tokio::time::timeout(TIMEOUT, feed.next_event(status, &mut buf)).await??;
    ensure!(matches!(next, SourceEvent::Wal(_)));
    drop(feed);
    no_slots(&source)
}

#[tokio::test]
async fn lost_feedback_aborts_a_parked_catalog_boundary() -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("CREATE DATABASE app_a")?;
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    fs::write(
        &config,
        format!("{SLOT}{TENANTS}[tenant.a]\ndbname='app_a'\n"),
    )?;
    let mut guard = fx::ChildGuard::new(run.spawn(
        &source,
        &config,
        ports.walsender,
        &["--temporary-slot", "--catalog-hold-timeout", "1"],
    )?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        run.wait_for_log("tenant attached; priming", TIMEOUT)?;
        let deadline = Instant::now() + TIMEOUT;
        while !run
            .stderr()
            .contains("tenant primed; start scope published")
        {
            ensure!(Instant::now() < deadline, "tenant did not activate");
            source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'advance')")?;
            std::thread::sleep(Duration::from_millis(100));
        }
        let mut shadow = ShadowConfig::new(run.shadow_data_dir.clone(), run.filter_dir.clone());
        shadow.socket_dir = run.shadow_sock.clone();
        shadow.port = ports.shadow;
        Shadow::new(shadow).psql_one("SELECT pg_wal_replay_pause()")?;
        let mut cfg = fx::pg_cfg(&source, "parked-ddl");
        cfg.database = "app_a".into();
        open_sql_client(&cfg)
            .await?
            .batch_execute("CREATE TABLE parked(id integer)")
            .await?;
        run.wait_for_log(
            "catalog boundary stalled waiting for shadow replay",
            TIMEOUT,
        )?;
        ensure!(source.psql_one(DISCONNECT)? == "t");
        exit(&mut guard, false)?;
        ensure!(
            run.stderr()
                .contains("temporary slot feedback failed while WAL was parked")
        );
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn temporary_attach_keeps_feedback_alive_and_times_out() -> Result<()> {
    blocked_attach(false).await
}

#[tokio::test]
async fn lost_feedback_aborts_temporary_attach() -> Result<()> {
    blocked_attach(true).await
}

async fn blocked_attach(disconnect: bool) -> Result<()> {
    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("ALTER SYSTEM SET wal_sender_timeout = '3s'")?;
    source.psql_one("SELECT pg_reload_conf()")?;
    wait_for(&source, "SHOW wal_sender_timeout", "3s")?;
    source.psql_one("CREATE DATABASE app_a")?;
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    let base = format!("{SLOT}{TENANTS}stall_timeout_secs=5\n");
    fs::write(&config, &base)?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", ports.ch_tcp)).await?;
    let mut guard =
        fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, &["--temporary-slot"])?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        fs::write(&config, format!("{base}[tenant.a]\ndbname='app_a'\n[tenant.a.ch]\nhost='127.0.0.1'\nport={}\ndatabase='tenant_a'\n", ports.ch_tcp))?;
        signal(&guard, "-HUP")?;
        let (_blocked, _) = tokio::time::timeout(TIMEOUT, listener.accept()).await??;
        let owner = "SELECT active_pid || '/' || restart_lsn::text FROM pg_replication_slots WHERE temporary AND slot_name='ws_trial'";
        let reply = "SELECT reply_time FROM pg_stat_replication WHERE application_name='ws_trial'";
        let before = source.psql_one(owner)?;
        let first = source.psql_one(reply)?;
        let reason = if disconnect {
            ensure!(source.psql_one(DISCONNECT)? == "t");
            "temporary slot feedback failed while WAL was parked"
        } else {
            tokio::time::sleep(Duration::from_millis(3300)).await;
            ensure!(source.psql_one(STREAMING)? == "1");
            ensure!(source.psql_one(owner)? == before);
            ensure!(source.psql_one(reply)? != first);
            "temporary slot tenant operation timed out"
        };
        exit(&mut guard, false)?;
        ensure!(run.stderr().contains(reason), "missing {reason}");
        no_slots(&source)
    }.await;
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

#[tokio::test]
async fn delayed_quarantine_reads_each_keep_the_original_sender() -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    use walshadow::tenant::{DetachReason, TenantState};

    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("ALTER SYSTEM SET wal_sender_timeout = '3s'")?;
    source.psql_one("SELECT pg_reload_conf()")?;
    wait_for(&source, "SHOW wal_sender_timeout", "3s")?;
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    let base = format!("{SLOT}{TENANTS}stall_timeout_secs=5\n");
    fs::write(&config, &base)?;
    let mut guard =
        fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, &["--temporary-slot"])?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        let owner =
            "SELECT active_pid FROM pg_replication_slots WHERE temporary AND slot_name='ws_trial'";
        let before = source.psql_one(owner)?;
        ensure!(!before.is_empty());
        let dir = run.spill_dir.join("tenants/a");
        fs::create_dir_all(&dir)?;
        let path = dir.join("tenant.toml");
        let mut state = TenantState::new("a", "app_a", 10);
        state.mark_detached(DetachReason::Lag, "lag".into(), 1000, 0, None);
        let quarantined = toml::to_string(&state)?;
        ensure!(Command::new("mkfifo").arg(&path).status()?.success());
        fs::write(
            &config,
            format!("{base}[tenant.a]\ndbname='app_a'\nstate='detached'\n"),
        )?;
        signal(&guard, "-HUP")?;
        for read in ["reconcile", "clear"] {
            let deadline = Instant::now() + TIMEOUT;
            let mut writer = loop {
                match fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&path)
                {
                    Ok(writer) => break writer,
                    Err(e) if e.raw_os_error() == Some(libc::ENXIO) => {}
                    Err(e) => return Err(e.into()),
                }
                ensure!(Instant::now() < deadline, "missing {read} read");
                tokio::time::sleep(Duration::from_millis(25)).await;
            };
            if read == "reconcile" {
                fs::remove_file(&path)?;
                ensure!(Command::new("mkfifo").arg(&path).status()?.success());
            }
            tokio::time::sleep(Duration::from_millis(3300)).await;
            writer.write_all(quarantined.as_bytes())?;
            drop(writer);
            ensure!(
                source.psql_one(owner)? == before,
                "sender lost during {read}"
            );
        }
        let deadline = Instant::now() + TIMEOUT;
        while !path.is_file() {
            ensure!(Instant::now() < deadline, "quarantine never cleared");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let cleared = TenantState::load(&dir).await?.context("missing state")?;
        ensure!(!cleared.quarantined && cleared.eviction_count == 0);
        signal(&guard, "-TERM")?;
        exit(&mut guard, true)?;
        no_slots(&source)
    }
    .await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}

#[tokio::test]
async fn delayed_activation_retains_the_same_sender_until_publication() -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    if !ready() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("ALTER SYSTEM SET wal_sender_timeout = '3s'")?;
    source.psql_one("SELECT pg_reload_conf()")?;
    wait_for(&source, "SHOW wal_sender_timeout", "3s")?;
    source.psql_one("CREATE DATABASE app_a")?;
    let ports = fx::Ports::alloc();
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    let config = tmp.path().join("ws.toml");
    let base = format!("{SLOT}{TENANTS}stall_timeout_secs=8\n");
    fs::write(&config, &base)?;
    let mut guard =
        fx::ChildGuard::new(run.spawn(&source, &config, ports.walsender, &["--temporary-slot"])?);
    let result = async {
        wait_for(&source, STREAMING, "1")?;
        let sql = open_sql_client(&fx::pg_cfg(&source, "hold-activation")).await?;
        sql.batch_execute("BEGIN; SELECT pg_current_xact_id()").await?;
        fs::write(&config, format!("{base}[tenant.a]\ndbname='app_a'\n"))?;
        signal(&guard, "-HUP")?;
        let deadline = Instant::now() + TIMEOUT;
        while !run.stderr().contains("tenant attached; priming") {
            ensure!(Instant::now() < deadline, "tenant did not attach");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let state = run.spill_dir.join("tenants/a/tenant.toml");
        let priming = fs::read(&state)?;
        fs::remove_file(&state)?;
        ensure!(Command::new("mkfifo").arg(&state).status()?.success());
        sql.batch_execute("COMMIT").await?;
        let mut blocked = loop {
            match fs::OpenOptions::new().write(true).custom_flags(libc::O_NONBLOCK).open(&state) {
                Ok(writer) => break writer,
                Err(e) if e.raw_os_error()==Some(libc::ENXIO) => {}
                Err(e) => return Err(e.into()),
            }
            ensure!(Instant::now() < deadline, "activation never reached publication");
            source.psql_one("SELECT pg_logical_emit_message(false, 'test', 'advance')")?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let owner = "SELECT r.pid FROM pg_stat_replication r JOIN pg_replication_slots s ON r.pid=s.active_pid WHERE s.slot_name='ws_trial' AND s.temporary AND r.state='streaming'";
        let before = source.psql_one(owner)?;
        ensure!(!before.is_empty());
        tokio::time::sleep(Duration::from_millis(3300)).await;
        blocked.write_all(&priming)?;
        drop(blocked);
        ensure!(source.psql_one(owner)? == before, "sender lost during activation");
        run.wait_for_log("tenant primed; start scope published", TIMEOUT)?;
        ensure!(source.psql_one("SELECT application_name FROM pg_stat_replication WHERE pid=(SELECT active_pid FROM pg_replication_slots WHERE slot_name='ws_trial')")? == "ws_trial");
        fs::write(&config, base)?;
        signal(&guard, "-HUP")?;
        run.wait_for_log("tenant detached; it no longer holds WAL", TIMEOUT)?;
        ensure!(source.psql_one(owner)? == before);
        signal(&guard, "-TERM")?;
        exit(&mut guard,true)?;
        no_slots(&source)
    }.await;
    fx::finish_daemon(guard, &run, result);
    Ok(())
}
