//! Many client databases on one cluster, one daemon, one physical slot.
//!
//! Each tenant replicates its own database into its own ClickHouse
//! database. Drives the `walshadow-stream` binary through: first attach of
//! two tenants with existing rows (priming, then COPY initial loads), live
//! changes in both with no cross-talk, a third tenant added by config
//! fragment + SIGHUP while the others stream, detaching one by config, and a
//! restart that resumes the active tenants from their durable state.
//!
//! Skipped silently when `initdb`, `pg_basebackup`, or `clickhouse` is
//! absent. Linux only

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "tenant_e2e/snowflake.rs"]
mod snowflake;

use std::fs;
use std::net::SocketAddr;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use walshadow::shadow::{Shadow, ShadowConfig};

const TENANT_DBS: [&str; 3] = ["app_a", "app_b", "app_c"];

#[derive(Clone, Copy)]
enum Registry {
    Config,
    Limited,
    Sql,
}

struct Harness {
    tmp: tempfile::TempDir,
    source: Shadow,
    shadow: Shadow,
    ch: fx::ChServer,
    child: Option<Child>,
    bin: String,
    args: Vec<String>,
    config_path: PathBuf,
    frag_dir: PathBuf,
    spill_dir: PathBuf,
    metrics_addr: SocketAddr,
    stderr_path: PathBuf,
    ch_tcp: u16,
    control_socket: PathBuf,
}

impl Harness {
    async fn up(ports: &fx::Ports) -> Result<Self> {
        Self::up_with(ports, Registry::Config).await
    }

    async fn up_with(ports: &fx::Ports, registry: Registry) -> Result<Self> {
        let tmp = tempfile::tempdir().unwrap();
        let mut scfg = ShadowConfig::new(
            tmp.path().join("source-data"),
            tmp.path().join("source-filtered"),
        );
        scfg.port = ports.source;
        scfg.socket_dir = tmp.path().join("source-sock");
        scfg.ctl_timeout = Duration::from_secs(60);
        fs::create_dir_all(&scfg.filter_out_dir).unwrap();
        fs::create_dir_all(&scfg.socket_dir).unwrap();
        let source = Shadow::new(scfg);
        source.initdb().context("initdb source")?;
        source.write_base_conf().context("source base conf")?;
        fx::append_source_conf(&source).context("append source conf")?;
        source.start().context("start source")?;
        for db in TENANT_DBS {
            source.psql_one(&format!("CREATE DATABASE {db}"))?;
        }
        let h_source = &source;
        for db in TENANT_DBS {
            let c = connect(h_source, db).await?;
            c.batch_execute(&format!(
                "CREATE SCHEMA app;\n\
                 CREATE TABLE app.orders (id bigint PRIMARY KEY, note text NOT NULL) \
                 WITH (autovacuum_enabled = false);\n\
                 INSERT INTO app.orders SELECT g, '{db}-seed-' || g FROM generate_series(1, 50) g;\n"
            ))
            .await?;
            if matches!(registry, Registry::Limited) && db == "app_a" {
                c.batch_execute(
                    "ALTER DATABASE app_a SET client_connection_check_interval = '100ms';
                     CREATE TABLE app.blocked (id bigint PRIMARY KEY);
                     INSERT INTO app.blocked VALUES (1);",
                )
                .await?;
            }
            if matches!(registry, Registry::Limited) && db == "app_b" {
                c.batch_execute(
                    "ALTER DATABASE app_b SET client_connection_check_interval = '100ms';
                     CREATE TABLE app.large (id bigint PRIMARY KEY, rev integer, body text);
                     ALTER TABLE app.large ALTER COLUMN body SET STORAGE EXTERNAL;
                     INSERT INTO app.large VALUES (1, 1, repeat('x', 16000));",
                )
                .await?;
            }
        }
        source.psql_one("CHECKPOINT")?;

        let ch_tmp = tempfile::tempdir().unwrap();
        let ch = fx::ChServer::spawn(ch_tmp, ports.ch_tcp, ports.ch_http).context("spawn ch")?;

        let config_path = tmp.path().join("walshadow.toml");
        fs::write(
            &config_path,
            match registry {
                Registry::Config => {
                    "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 8\n"
                }
                Registry::Limited => {
                    "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 64\n\
                     max_resident_bytes = 603979776\n[bootstrap]\ncopy_concurrency = 1\n"
                }
                Registry::Sql => {
                    "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 8\n\
                     registry = \"sql\"\nregistry_schema = \"walshadow\"\nregistry_poll_secs = 1\n\
                     [snowflake_policy]\ncredential_dir = '/run/secrets/walshadow'\n"
                }
            },
        )?;
        let frag_dir = config_path.with_extension("d");
        fs::create_dir_all(&frag_dir)?;
        let initial: &[(&str, &str)] = match registry {
            Registry::Config | Registry::Limited => &[("a", "app_a"), ("b", "app_b")],
            Registry::Sql => &[],
        };
        if matches!(registry, Registry::Limited) {
            fs::write(
                frag_dir.join("70-blocked.toml"),
                "[tenant.a.table.app.blocked]\nreplicate = false\n",
            )?;
        }
        for &(id, db) in initial {
            fs::write(
                frag_dir.join(format!("60-tenant-{id}.toml")),
                tenant_fragment(id, db, ports.ch_tcp, "active"),
            )?;
        }

        let shadow_data = tmp.path().join("shadow-data");
        let shadow_sock = tmp.path().join("shadow-sock");
        fs::create_dir_all(&shadow_sock).unwrap();
        let shadow_filter_dir = tmp.path().join("filtered");
        fs::create_dir_all(&shadow_filter_dir).unwrap();
        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).unwrap();
        let control_socket = tmp.path().join("control.sock");
        // Read at runtime: nextest points this at the binary extracted from its
        // archive, while env!() would bake in the build job's path
        let bin = std::env::var("CARGO_BIN_EXE_walshadow-stream").unwrap();
        let pgext_dir = fx::pgext_dir();
        let stderr_path = tmp.path().join("daemon.stderr.log");
        let metrics_addr: SocketAddr = format!("127.0.0.1:{}", ports.metrics).parse().unwrap();
        let args: Vec<String> = [
            "--host",
            source.config().socket_dir.to_str().unwrap(),
            "--port",
            &ports.source.to_string(),
            "--user",
            "postgres",
            "--dbname",
            "postgres",
            "--sslmode",
            "disable",
            "--slot",
            "walshadow_tenants",
            "--out-dir",
            shadow_filter_dir.to_str().unwrap(),
            "--shadow-socket-dir",
            shadow_sock.to_str().unwrap(),
            "--shadow-port",
            &ports.shadow.to_string(),
            "--shadow-user",
            "postgres",
            "--shadow-dbname",
            "postgres",
            "--spill-dir",
            spill_dir.to_str().unwrap(),
            "--status-interval",
            "1",
            "--metrics-bind",
            &metrics_addr.to_string(),
            "--walsender-bind",
            &format!("127.0.0.1:{}", ports.walsender),
            "--retention-bytes",
            "0",
            "--ch-config",
            config_path.to_str().unwrap(),
            "--control-socket",
            control_socket.to_str().unwrap(),
            "--bootstrap-mode",
            "direct",
            "--bootstrap-shadow-data-dir",
            shadow_data.to_str().unwrap(),
            "--bridge-lib-dir",
            pgext_dir.to_str().unwrap(),
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let child = daemon_command(&bin, &args, &stderr_path)?.spawn()?;
        let mut shadow = ShadowConfig::new(shadow_data, shadow_filter_dir);
        shadow.socket_dir = shadow_sock;
        shadow.port = ports.shadow;
        let h = Self {
            tmp,
            source,
            shadow: Shadow::new(shadow),
            ch,
            child: Some(child),
            bin,
            args,
            config_path,
            frag_dir,
            spill_dir,
            metrics_addr,
            stderr_path,
            ch_tcp: ports.ch_tcp,
            control_socket,
        };
        fx::wait_for_listen(h.metrics_addr, Duration::from_secs(120))
            .with_context(|| format!("daemon metrics endpoint never came up\n{}", h.stderr()))?;
        Ok(h)
    }

    async fn wait_registry(&self) -> Result<PathBuf> {
        use tokio::time::{sleep, timeout};

        let mirror = self.frag_dir.join("70-registry.toml");
        let tick = Duration::from_millis(25);
        timeout(Duration::from_secs(120), async {
            while !mirror.exists() {
                sleep(tick).await;
            }
        })
        .await
        .context(tail(&self.stderr()))?;
        Ok(mirror)
    }

    fn ctl(&self, words: &[&str], stdin: &str) -> Result<String> {
        use std::io::Write;
        let mut child = Command::new(&self.bin)
            .arg("ctl")
            .arg("--socket")
            .arg(&self.control_socket)
            .args(words)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        child.stdin.take().unwrap().write_all(stdin.as_bytes())?;
        let out = child.wait_with_output()?;
        anyhow::ensure!(
            out.status.success(),
            "ctl {words:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    fn stderr(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

    fn sighup(&self) -> Result<()> {
        let pid = self.child.as_ref().context("daemon gone")?.id();
        let ok = Command::new("kill")
            .args(["-HUP", &pid.to_string()])
            .status()?
            .success();
        anyhow::ensure!(ok, "kill -HUP {pid} failed");
        Ok(())
    }

    fn stop(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            let pid = child.id();
            Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()?;
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                if child.try_wait()?.is_some() {
                    break;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    bail!("daemon did not stop\n{}", self.stderr());
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        Ok(())
    }

    fn start(&mut self) -> Result<()> {
        self.child = Some(daemon_command(&self.bin, &self.args, &self.stderr_path)?.spawn()?);
        fx::wait_for_listen(self.metrics_addr, Duration::from_secs(120))
            .with_context(|| format!("daemon did not come back\n{}", self.stderr()))
    }

    /// Wait until `tenant_<id>.app_orders`, the default `$schema$_$table$`
    /// name, holds exactly `rows` live rows, all
    /// from `db`
    async fn wait_rows(&self, id: &str, db: &str, rows: u64, timeout: Duration) -> Result<()> {
        let sql = format!(
            "SELECT count(), countIf(startsWith(note, '{db}-')) \
             FROM tenant_{id}.app_orders FINAL WHERE _is_deleted = 0"
        );
        self.wait_query(&sql, &format!("{rows}\t{rows}"), timeout)
            .await
    }

    async fn wait_query(&self, sql: &str, want: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let got = self.ch.query(sql).unwrap_or_default();
            if got.trim() == want {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "{sql}: want {want:?}, have {:?}\n{}",
                    got.trim(),
                    tail(&self.stderr())
                );
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    fn state(&self, id: &str) -> Result<toml::Table> {
        let path = self.spill_dir.join("tenants").join(id).join("tenant.toml");
        let text = fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        Ok(toml::from_str(&text)?)
    }

    fn backfill(&self, id: &str, name: &str) -> Result<toml::Value> {
        let path = self
            .spill_dir
            .join("tenants")
            .join(id)
            .join("backfills.toml");
        let ledger: toml::Table = toml::from_str(&fs::read_to_string(path)?)?;
        ledger
            .get("backfill")
            .and_then(toml::Value::as_array)
            .and_then(|entries| {
                entries
                    .iter()
                    .find(|entry| entry["relname"].as_str() == Some(name))
            })
            .cloned()
            .with_context(|| format!("tenant {id} missing {name} backfill"))
    }

    fn opt_in_large(&self) -> Result<()> {
        fs::write(
            self.frag_dir.join("71-large.toml"),
            "[tenant.b.table.app.large]\nreplicate = true\ninitial_load = 'copy'\n",
        )?;
        self.ctl(&["reload"], "")?;
        Ok(())
    }

    async fn advance_after_priming(&self, id: &str, timeout: Duration) -> Result<()> {
        self.wait_phase(id, "active", timeout).await?;
        self.source
            .psql_one("SELECT pg_logical_emit_message(false, 'test', 'initial load')")?;
        Ok(())
    }

    async fn wait_phase(&self, id: &str, phase: &str, timeout: Duration) -> Result<toml::Table> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(state) = self.state(id)
                && state.get("phase").and_then(|v| v.as_str()) == Some(phase)
            {
                return Ok(state);
            }
            if Instant::now() >= deadline {
                bail!(
                    "tenant {id} never reached {phase}: {:?}\n{}",
                    self.state(id).ok(),
                    tail(&self.stderr())
                );
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn wait_metrics(
        &self,
        timeout: Duration,
        mut ready: impl FnMut(&str) -> bool,
    ) -> Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            let last = match fx::http_get(self.metrics_addr, "/metrics") {
                Ok(body) if ready(&body) => return Ok(body),
                Ok(body) => body,
                Err(e) => format!("scrape error: {e:#}"),
            };
            if Instant::now() >= deadline {
                bail!(
                    "metrics never met condition:\n{last}\n{}",
                    tail(&self.stderr())
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_for_pending_c(&self) -> Result<()> {
        self.wait_stderr_count(
            |line| {
                line.contains("tenant=c")
                    && line.contains("tenant attachment waiting for a dependency")
            },
            1,
            "transient ClickHouse outage",
            Duration::from_secs(15),
        )
        .await?;
        let pending = self
            .wait_metrics(Duration::from_secs(15), |m| {
                m.lines().any(|line| {
                    line.starts_with("walshadow_tenant_info{")
                        && line.contains("tenant=\"c\"")
                        && line.contains("phase=\"pending\"")
                })
            })
            .await?;
        ensure!(!pending.contains("walshadow_tenant_detach_reason{tenant=\"c\""));
        Ok(())
    }

    async fn wait_stderr_count(
        &self,
        pred: impl Fn(&str) -> bool,
        want: usize,
        label: &str,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let got = self.stderr().lines().filter(|l| pred(l)).count();
            if got >= want {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "stderr never had {want} lines matching {label} (got {got})\n{}",
                    tail(&self.stderr())
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if self
            .shadow
            .config()
            .data_dir
            .join("postmaster.pid")
            .is_file()
        {
            let _ = self.shadow.stop();
        }
        let _ = self.source.stop();
        let _ = &self.tmp;
    }
}

fn tail(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

/// Tenant `b` names its table explicitly, the others replicate everything,
/// so both scope paths attach through priming
fn tenant_fragment(id: &str, db: &str, ch_port: u16, state: &str) -> String {
    let scope = if id == "b" {
        format!(
            "[tenant.{id}.stream]\nreplicate_all = false\n\
             [tenant.{id}.table.app.orders]\nreplicate = true\ninitial_load = \"copy\"\n"
        )
    } else {
        format!("[tenant.{id}.stream]\nreplicate_all = true\n")
    };
    format!(
        "[tenant.{id}]\n\
         dbname = \"{db}\"\n\
         state = \"{state}\"\n\
         [tenant.{id}.ch]\n\
         host = \"127.0.0.1\"\n\
         port = {ch_port}\n\
         database = \"tenant_{id}\"\n\
         {scope}\
         [tenant.{id}.namespace.app]\n\
         target_database = \"tenant_{id}\"\n\
         auto_create = true\n"
    )
}

async fn connect(source: &Shadow, db: &str) -> Result<tokio_postgres::Client> {
    let cfg = source.config();
    let conninfo =
        walshadow::pg::socket_conninfo(cfg.socket_dir.to_str().unwrap(), cfg.port, "postgres", db);
    let (client, conn) = tokio_postgres::connect(&conninfo, tokio_postgres::NoTls).await?;
    walshadow::task_scope::detach(conn);
    Ok(client)
}

fn daemon_command(bin: &str, args: &[String], stderr_path: &Path) -> Result<Command> {
    let stderr_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(stderr_path)?;
    let mut command = Command::new(bin);
    command
        .args(args)
        .env("RUST_LOG", "warn,walshadow=info")
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .process_group(0);
    Ok(command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn toast_seed_and_live_wal_progress_while_the_only_row_copy_slot_is_busy() {
    exercise_shared_copy_slot(CopyRelease::Unlock).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eviction_releases_copy_slot_before_source_unlocks() {
    exercise_shared_copy_slot(CopyRelease::Evict).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_detach_releases_copy_slot_before_source_unlocks() {
    exercise_shared_copy_slot(CopyRelease::Detach).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_releases_copy_before_draining_queued_seeds_and_resumes_both_loads() {
    exercise_shared_copy_slot(CopyRelease::Restart).await;
}

async fn locked_seed(db: &tokio_postgres::Client, timeout: Duration) -> Result<i32> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(row) = db.query_opt(
            "SELECT pid FROM pg_locks l JOIN pg_stat_activity a USING (pid)
             WHERE l.database = a.datid AND a.datname = current_database()
               AND l.relation = (SELECT reltoastrelid FROM pg_class WHERE oid = 'app.large'::regclass)
               AND NOT l.granted AND a.query LIKE 'COPY (SELECT ctid, chunk_id,%'",
            &[],
        ).await? {
            return Ok(row.get(0));
        }
        ensure!(
            Instant::now() < deadline,
            "TOAST COPY never waited on the heap"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn stop_at_seed(
    child: &mut Option<Child>,
    db: &tokio_postgres::Client,
    pid: i32,
) -> Result<()> {
    let mut daemon = child.take().context("daemon gone")?;
    ensure!(
        Command::new("kill")
            .args(["-TERM", &daemon.id().to_string()])
            .status()?
            .success()
    );
    let status = fx::wait_with_timeout(&mut daemon, Duration::from_secs(10))
        .context("shutdown waited for the TOAST heap lock")?;
    ensure!(status.success(), "shutdown exited with {status}");
    let deadline = Instant::now() + Duration::from_secs(5);
    while db
        .query_opt("SELECT FROM pg_stat_activity WHERE pid = $1", &[&pid])
        .await?
        .is_some()
    {
        ensure!(
            Instant::now() < deadline,
            "TOAST COPY connection remains open"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_single_database_boot_at_locked_toast_seed() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            "ALTER DATABASE postgres SET client_connection_check_interval = '100ms';
             CREATE SCHEMA app;
             CREATE TABLE app.large (id int PRIMARY KEY, body text);
             INSERT INTO app.large VALUES (1, 'seed');
             CHECKPOINT;",
        )
        .unwrap();
    let _ch =
        fx::ChServer::spawn(tempfile::tempdir().unwrap(), ports.ch_tcp, ports.ch_http).unwrap();
    let config = tmp.path().join("walshadow.toml");
    let base = format!(
        "[ch]\nhost = '127.0.0.1'\nport = {}\ndatabase = 'default'\n\
         [stream]\nreplicate_all = false\n",
        ports.ch_tcp
    );
    fs::write(&config, &base).unwrap();
    let db = connect(&source, "postgres").await.unwrap();
    let lock = connect(&source, "postgres").await.unwrap();
    let daemon = fx::DaemonRun::prepare(tmp.path(), ports.metrics).unwrap();
    let start = || {
        daemon.spawn(
            &source,
            &config,
            ports.walsender,
            &["--bootstrap-wind-down-secs", "0"],
        )
    };
    let mut guard = fx::ChildGuard::new(start().unwrap());
    let result = async {
        daemon.wait_for_log("walsender connected", Duration::from_secs(15))?;
        fx::tools::stop_gracefully(guard.child.as_mut().context("daemon gone")?);
        fs::write(
            &config,
            format!("{base}[table.app.large]\nreplicate = true\ninitial_load = 'copy'\n"),
        )?;
        lock.batch_execute("BEGIN; TRUNCATE app.large").await?;
        guard.child = Some(start()?);
        let pid = locked_seed(&db, Duration::from_secs(15)).await?;
        stop_at_seed(&mut guard.child, &db, pid).await?;
        lock.batch_execute("ROLLBACK").await?;
        Ok(())
    }
    .await;
    fx::finish_daemon(guard, &daemon, result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_locked_toast_seed_with_a_full_decoder_queue() {
    exercise_full_queue(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_locked_toast_seed_during_queue_flush() {
    exercise_full_queue(4096).await;
}

async fn exercise_full_queue(batch: usize) {
    exercise_limited(false, async |h, t| {
        h.stop()?;
        h.args.extend([
            "--decoder-batch-size".into(),
            batch.to_string(),
            "--decoder-queue-capacity".into(),
            batch.max(128).to_string(),
        ]);
        h.start()?;
        let b = connect(&h.source, "app_b").await?;
        let lock = connect(&h.source, "app_b").await?;
        lock.batch_execute("BEGIN; TRUNCATE app.large").await?;
        b.batch_execute("INSERT INTO app.orders VALUES (51, 'app_b-before-seed')")
            .await?;
        h.wait_rows("b", "app_b", 51, t).await?;
        h.opt_in_large()?;
        b.batch_execute("INSERT INTO app.orders VALUES (52, 'app_b-at-seed')")
            .await?;
        let pid = locked_seed(&b, t).await?;
        let flush_lsn = async || -> Result<u64> {
            let lsn: tokio_postgres::types::PgLsn = b
                .query_one("SELECT pg_current_wal_flush_lsn()", &[])
                .await?
                .get(0);
            Ok(lsn.into())
        };
        let stage = if batch == 1 {
            "stopping during TOAST seed\n"
        } else {
            b.batch_execute("UPDATE app.orders SET note = note WHERE id = 1")
                .await?;
            h.shadow.wait_for_replay(flush_lsn().await?, t)?;
            "stopping during TOAST seed at queue flush"
        };
        let before = flush_lsn().await?;
        b.batch_execute(
            "INSERT INTO app.orders SELECT g, 'app_b-overflow'
             FROM generate_series(53, 1052) g",
        )
        .await?;
        h.shadow.wait_for_replay(before + 1, t)?;
        stop_at_seed(&mut h.child, &b, pid).await?;
        ensure!(h.stderr().contains(stage), "did not stop at {stage}");
        let pending = h.backfill("b", "large")?;
        ensure!(pending["done"].as_bool() == Some(false), "{pending}");
        ensure!(
            pending["toast_seeded"].as_bool() == Some(false),
            "{pending}"
        );
        lock.batch_execute("ROLLBACK").await?;
        h.start()?;
        h.wait_rows("b", "app_b", 1052, t).await
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_interrupts_locked_toast_seed_without_passing_its_barrier() {
    exercise_limited(true, async |h, t| {
        let b = connect(&h.source, "app_b").await?;
        let lock = connect(&h.source, "app_b").await?;
        lock.batch_execute("BEGIN; TRUNCATE app.large").await?;
        h.opt_in_large()?;
        b.batch_execute("INSERT INTO app.orders VALUES (51, 'app_b-at-seed')")
            .await?;
        let pid = locked_seed(&b, t).await?;
        b.batch_execute("INSERT INTO app.orders VALUES (52, 'app_b-behind-seed')")
            .await?;
        let a = connect(&h.source, "app_a").await?;
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-during-seed')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        stop_at_seed(&mut h.child, &b, pid).await?;
        let pending = h.backfill("b", "large")?;
        ensure!(pending["done"].as_bool() == Some(false), "{pending}");
        ensure!(
            pending["toast_seeded"].as_bool() == Some(false),
            "{pending}"
        );
        let boundary: walshadow::pos::Pos<walshadow::pos::Snapshot> =
            pending["s_lsn"].clone().try_into()?;
        let path = h.spill_dir.join("manifest.toml");
        let saved = fs::read_to_string(&path)?;
        let manifest: walshadow::manifest::Manifest = toml::from_str(&saved)?;
        ensure!(
            manifest.lsn.emitter_ack.get() <= boundary.get(),
            "ack passed {boundary}"
        );
        ensure!(
            h.ch.query("SELECT count() FROM tenant_b.app_orders FINAL WHERE id = 52")?
                .trim()
                == "0"
        );
        h.start()?;
        stop_at_seed(&mut h.child, &b, locked_seed(&b, t).await?).await?;
        ensure!(
            !h.shadow.is_running()?,
            "shadow survived interrupted resume"
        );
        ensure!(
            fs::read_to_string(path)? == saved,
            "resume rewrote the manifest"
        );
        ensure!(
            h.backfill("b", "large")? == pending,
            "restart passed the blocked seed"
        );
        lock.batch_execute("ROLLBACK").await?;
        h.start()?;
        h.wait_rows("b", "app_b", 52, t).await?;
        let query = "SELECT rev, length(body) FROM tenant_b.app_large FINAL WHERE id = 1";
        h.wait_query(query, "1\t16000", t).await?;
        let resumed = h.backfill("b", "large")?;
        ensure!(resumed["s_lsn"] == pending["s_lsn"], "{resumed}");
        ensure!(resumed["toast_seeded"].as_bool() == Some(true), "{resumed}");
        b.batch_execute("UPDATE app.large SET rev = 2 WHERE id = 1")
            .await?;
        h.wait_query(query, "2\t16000", t).await
    })
    .await;
}

enum CopyRelease {
    Unlock,
    Evict,
    Detach,
    Restart,
}

async fn exercise_limited(
    background_writes: bool,
    run: impl AsyncFnOnce(&mut Harness, Duration) -> Result<()>,
) {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Limited)
        .await
        .expect("harness");
    let t = Duration::from_secs(30);
    let writer = connect(&h.source, "app_c").await;
    let source_writes = async {
        let c = writer?;
        loop {
            c.batch_execute("UPDATE app.orders SET note = note WHERE id = 1")
                .await?;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    };
    tokio::pin!(source_writes);
    let result: Result<()> = async {
        let activate = async {
            for (id, db) in [("a", "app_a"), ("b", "app_b")] {
                h.wait_phase(id, "active", t).await?;
                h.wait_rows(id, db, 50, t).await?;
            }
            anyhow::Ok(())
        };
        tokio::select! {
            result = &mut source_writes => return result,
            result = activate => result?,
        }
        tokio::select! {
            result = source_writes, if background_writes => result,
            result = run(&mut h, t) => result,
        }
    }
    .await;
    let _ = h.stop();
    if let Err(e) = result {
        panic!("{e:#}\n{}", h.stderr());
    }
}

async fn exercise_shared_copy_slot(release: CopyRelease) {
    exercise_limited(true, async |h, t| {
        let a = connect(&h.source, "app_a").await?;
        let b = connect(&h.source, "app_b").await?;
        let lock = connect(&h.source, "app_a").await?;
        lock.batch_execute("BEGIN; LOCK TABLE app.blocked IN ACCESS EXCLUSIVE MODE")
            .await?;
        fs::write(
            h.frag_dir.join("70-blocked.toml"),
            "[tenant.a.table.app.blocked]\nreplicate = true\ninitial_load = 'copy'\n",
        )?;
        h.ctl(&["reload"], "")?;
        let deadline = Instant::now() + t;
        let blocked_pid: i32 = loop {
            if let Some(row) = a.query_opt(
                "SELECT pid FROM pg_stat_activity WHERE datname = current_database()
                   AND wait_event_type = 'Lock' AND query LIKE 'SELECT EXISTS (SELECT 1 FROM ONLY %blocked%'",
                &[],
            ).await? {
                break row.get(0);
            }
            ensure!(
                Instant::now() < deadline,
                "COPY never waited on app.blocked"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let before = h
            .wait_metrics(t, |m| {
                fx::parse_metric(m, "walshadow_tenants_copy_active") == Some(1)
            })
            .await?;
        ensure!(fx::parse_metric(&before, "walshadow_tenants_copy_limit") == Some(1));
        let waits = fx::parse_metric(&before, "walshadow_tenants_copy_waits_total")
            .context("wait counter")?;
        h.opt_in_large()?;
        let pending = h
            .wait_metrics(t, |m| {
                fx::parse_metric(m, "walshadow_tenants_copy_waits_total").is_some_and(|n| n > waits)
            })
            .await?;
        ensure!(fx::parse_metric(&pending, "walshadow_tenants_copy_active") == Some(1));
        ensure!(
            h.backfill("b", "large")?["toast_seeded"].as_bool() == Some(true),
            "TOAST seed waited for the busy row COPY slot"
        );
        b.batch_execute("INSERT INTO app.orders VALUES (51, 'app_b-during-copy')")
            .await?;
        h.wait_rows("b", "app_b", 51, t).await?;
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-during-copy')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        match release {
            CopyRelease::Unlock => {
                lock.batch_execute("COMMIT").await?;
                h.wait_query("SELECT count() FROM tenant_a.app_blocked FINAL", "1", t)
                    .await?;
            }
            CopyRelease::Evict => {
                fs::write(
                    h.frag_dir.join("72-lag.toml"),
                    "[tenant.a]\nmax_lag_bytes = 1\n",
                )?;
                h.ctl(&["reload"], "")?;
                a.batch_execute("BEGIN; INSERT INTO app.orders VALUES (52, 'app_a-pin')")
                    .await?;
                let state = h.wait_phase("a", "detached", t).await?;
                ensure!(state["reason_class"].as_str() == Some("lag"), "{state:?}");
                ensure!(state["quarantined"].as_bool() == Some(true), "{state:?}");
                a.batch_execute("ROLLBACK").await?;
                fs::remove_file(h.frag_dir.join("72-lag.toml"))?;
            }
            CopyRelease::Detach => {
                h.ctl(&["tenant", "detach", "a"], "")?;
                let state = h.wait_phase("a", "detached", t).await?;
                ensure!(
                    state["reason"].as_str() == Some("detached by operator"),
                    "{state:?}"
                );
            }
            CopyRelease::Restart => {
                h.stop()?;
                ensure!(h.backfill("b", "large")?["toast_seeded"].as_bool() == Some(true), "shutdown did not drain the queued TOAST seed");
                lock.batch_execute("COMMIT").await?;
                h.start()?;
            }
        }
        let query = "SELECT rev, length(body) FROM tenant_b.app_large FINAL WHERE id = 1";
        h.wait_query(query, "1\t16000", t).await?;
        ensure!(h.backfill("b", "large")?["toast_seeded"].as_bool() == Some(true), "row COPY finished before TOAST seed");
        b.batch_execute("UPDATE app.large SET rev = 2 WHERE id = 1")
            .await?;
        h.wait_query(query, "2\t16000", t).await?;

        if matches!(release, CopyRelease::Restart) {
            h.wait_query("SELECT count() FROM tenant_a.app_blocked FINAL", "1", t)
                .await?;
            return Ok(());
        }
        if !matches!(release, CopyRelease::Unlock) {
            h.wait_metrics(t, |m| {
                fx::parse_metric(m, "walshadow_tenants_copy_active") == Some(0)
            })
            .await?;
            let blocked = h.backfill("a", "blocked")?;
            ensure!(blocked["done"].as_bool() == Some(false), "{blocked:?}");
            let deadline = Instant::now() + Duration::from_secs(5);
            while a
                .query_opt(
                    "SELECT FROM pg_stat_activity WHERE pid = $1",
                    &[&blocked_pid],
                )
                .await?
                .is_some()
            {
                ensure!(
                    Instant::now() < deadline,
                    "detached COPY connection remains open"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            lock.batch_execute("COMMIT").await?;
            h.ctl(&["tenant", "attach", "a"], "")?;
            h.wait_phase("a", "active", t).await?;
            h.wait_query("SELECT count() FROM tenant_a.app_blocked FINAL", "1", t)
                .await?;
            return Ok(());
        }

        for client in [&a, &b] {
            client
                .batch_execute(
                    "BEGIN; INSERT INTO app.orders
                 SELECT g, current_database() || '-' || repeat('y', 1000)
                 FROM generate_series(1000, 7000) g",
                )
                .await?;
        }
        let sample = h
            .wait_metrics(t, |m| {
                ["a", "b"].iter().all(|id| {
                    fx::parse_metric(
                        m,
                        &format!("walshadow_tenant_spill_bytes_active{{tenant=\"{id}\"}}"),
                    )
                    .is_some_and(|n| n > 0)
                })
            })
            .await?;
        let cap = fx::parse_metric(&sample, "walshadow_tenants_max_resident_bytes")
            .context("cluster limit")?;
        let share = fx::parse_metric(&sample, "walshadow_tenants_xact_buffer_max_bytes")
            .context("xact share")?;
        ensure!(cap == 576 << 20 && share == 3 << 20);
        ensure!(
            fx::parse_metric(&sample, "walshadow_tenants_resident_bytes").is_some_and(|n| n <= cap)
        );
        for id in ["a", "b"] {
            let name = format!("walshadow_tenant_xact_bytes_in_memory{{tenant=\"{id}\"}}");
            ensure!(
                fx::parse_metric(&sample, &name).is_some_and(|n| n <= share),
                "{name}"
            );
        }
        a.batch_execute("COMMIT").await?;
        b.batch_execute("COMMIT").await?;
        h.wait_rows("a", "app_a", 6052, t).await?;
        h.wait_rows("b", "app_b", 6052, t).await?;
        let drained = h
            .wait_metrics(t, |m| {
                fx::parse_metric(m, "walshadow_tenants_resident_bytes") == Some(0)
                    && fx::parse_metric(m, "walshadow_spill_bytes_active") == Some(0)
            })
            .await?;
        ensure!(fx::parse_metric(&drained, "walshadow_tenants_memory_overshoots_total") == Some(0));
        let root = fs::read_to_string(&h.config_path)?;
        fs::write(
            &h.config_path,
            root.replace("capacity = 64", "capacity = 65"),
        )?;
        let Err(error) = h.ctl(&["reload"], "") else {
            bail!("changing capped capacity should require a restart");
        };
        ensure!(error.to_string().contains("restart"), "{error}");
        fs::write(&h.config_path, root)?;
        h.ctl(&["reload"], "")?;
        Ok(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_share_one_slot_attach_live_detach_and_resume() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up(&ports).await.expect("harness");
    let t = Duration::from_secs(120);

    // First attach: existing rows arrive through each tenant's initial load
    h.wait_phase("a", "active", t).await.unwrap();
    h.advance_after_priming("b", t).await.unwrap();
    h.wait_rows("a", "app_a", 50, t).await.unwrap();
    h.wait_rows("b", "app_b", 50, t).await.unwrap();
    let b_state = h.state("b").unwrap();
    let start = b_state["start_tables"].as_array().unwrap();
    assert_eq!(start.len(), 1, "{b_state:?}");
    assert_eq!(start[0]["initial_load"].as_str(), Some("copy"));
    assert!(
        !h.stderr()
            .lines()
            .any(|l| l.contains("tenant=b") && l.contains("ensure CH dest")),
        "explicit tables stay out of scope while priming"
    );
    let idle_metrics = h
        .wait_metrics(t, |m| {
            m.contains("walshadow_tenant_info{tenant=\"a\",dbname=\"app_a\",phase=\"active\",destination=\"clickhouse\"} 1")
        })
        .await
        .unwrap();
    assert!(
        !idle_metrics.contains("walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"a\"}"),
        "{idle_metrics}"
    );
    assert_eq!(
        fx::parse_metric(
            &idle_metrics,
            "walshadow_tenant_replication_latency_seconds_count{tenant=\"a\"}",
        ),
        Some(0),
        "{idle_metrics}"
    );

    // Live changes stay in their own tenant
    let a = connect(&h.source, "app_a").await.unwrap();
    let b = connect(&h.source, "app_b").await.unwrap();
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    a.batch_execute(
        "INSERT INTO app.orders SELECT g, 'app_a-live-' || g FROM generate_series(51, 80) g;\n\
         DELETE FROM app.orders WHERE id <= 10;\n",
    )
    .await
    .unwrap();
    b.batch_execute(
        "INSERT INTO app.orders SELECT g, 'app_b-live-' || g FROM generate_series(51, 60) g;",
    )
    .await
    .unwrap();
    h.wait_rows("a", "app_a", 70, t).await.unwrap();
    h.wait_rows("b", "app_b", 60, t).await.unwrap();

    // One slot for all of them
    let slots = h
        .source
        .psql_one("SELECT count(*) FROM pg_replication_slots")
        .unwrap();
    assert_eq!(slots, "1", "one physical slot serves every tenant");

    // A third tenant attaches through ctl while the others keep streaming
    let c = connect(&h.source, "app_c").await.unwrap();
    let spec = tenant_fragment("c", "app_c", h.ch_tcp, "active")
        .lines()
        .filter(|l| {
            !l.starts_with("[tenant.c]") && !l.starts_with("dbname") && !l.starts_with("state")
        })
        .map(|l| l.replace("[tenant.c.", "["))
        .collect::<Vec<_>>()
        .join("\n");
    h.ctl(
        &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
        &spec,
    )
    .unwrap();
    assert!(h.frag_dir.join("60-tenant-c.toml").exists());
    a.batch_execute("INSERT INTO app.orders VALUES (81, 'app_a-during-attach')")
        .await
        .unwrap();
    c.batch_execute("INSERT INTO app.orders VALUES (51, 'app_c-during-attach')")
        .await
        .unwrap();
    h.advance_after_priming("c", t).await.unwrap();
    h.wait_rows("c", "app_c", 51, t).await.unwrap();
    h.wait_rows("a", "app_a", 71, t).await.unwrap();

    let listed = h.ctl(&["tenant", "list"], "").unwrap();
    for id in ["a", "b", "c"] {
        assert!(listed.lines().any(|l| l.starts_with(id)), "{listed}");
    }
    let metrics = h
        .wait_metrics(Duration::from_secs(10), |body| {
            body.contains(
                "walshadow_tenant_info{tenant=\"a\",dbname=\"app_a\",phase=\"active\",destination=\"clickhouse\"} 1",
            )
                && fx::parse_metric(body, "walshadow_tenant_rows_emitted_total{tenant=\"a\"}")
                    .is_some_and(|n| n >= 81)
                && fx::parse_metric(body, "walshadow_tenant_rows_emitted_total{tenant=\"b\"}")
                    .is_some_and(|n| n >= 60)
                && fx::parse_metric(body, "walshadow_tenant_rows_emitted_total{tenant=\"c\"}")
                    .is_some_and(|n| n >= 51)
        })
        .await
        .unwrap();
    let rows_a = fx::parse_metric(
        &metrics,
        "walshadow_tenant_rows_emitted_total{tenant=\"a\"}",
    )
    .unwrap();
    let rows_b = fx::parse_metric(
        &metrics,
        "walshadow_tenant_rows_emitted_total{tenant=\"b\"}",
    )
    .unwrap();
    let rows_c = fx::parse_metric(
        &metrics,
        "walshadow_tenant_rows_emitted_total{tenant=\"c\"}",
    )
    .unwrap();
    let rows_total = fx::parse_metric(
        &metrics,
        "walshadow_emitter_rows_total{destination=\"clickhouse\"}",
    )
    .unwrap();
    assert_ne!(rows_a, rows_c, "{metrics}");
    assert_eq!(rows_total, rows_a + rows_b + rows_c, "{metrics}");
    let mut min_commit = u64::MAX;
    for id in ["a", "b", "c"] {
        let commit = fx::parse_metric(
            &metrics,
            &format!("walshadow_tenant_decoder_commit_lsn{{tenant=\"{id}\"}}"),
        )
        .unwrap();
        assert!(
            commit > 0,
            "tenant {id} decoder_commit_lsn zero:\n{metrics}"
        );
        min_commit = min_commit.min(commit);
        assert!(
            fx::parse_metric(
                &metrics,
                &format!("walshadow_tenant_xact_bytes_in_memory{{tenant=\"{id}\"}}"),
            )
            .is_some(),
            "tenant {id} missing xact_bytes_in_memory:\n{metrics}"
        );
        assert!(
            fx::parse_metric(
                &metrics,
                &format!("walshadow_tenant_resident_payload_bytes{{tenant=\"{id}\"}}"),
            )
            .is_some(),
            "tenant {id} missing resident_payload_bytes:\n{metrics}"
        );
    }
    assert_eq!(
        fx::parse_metric(&metrics, "walshadow_position_lsn{at=\"decoder_commit\"}"),
        Some(min_commit),
        "{metrics}"
    );
    let metrics = h
        .wait_metrics(t, |m| {
            fx::parse_metric(
                m,
                "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"a\"}",
            )
            .is_some()
                && fx::parse_metric(
                    m,
                    "walshadow_tenant_replication_latency_seconds_count{tenant=\"a\"}",
                )
                .is_some_and(|n| n > 0)
        })
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(
        metrics.contains("walshadow_tenant_info{tenant=\"a\",dbname=\"app_a\",phase=\"active\",destination=\"clickhouse\"} 1"),
        "{metrics}"
    );
    let ts = fx::parse_metric(
        &metrics,
        "walshadow_tenant_ack_commit_timestamp_seconds{tenant=\"a\"}",
    )
    .unwrap();
    assert!(
        (before - 1..=now + 1).contains(&ts),
        "ts={ts} outside {}..={}\n{metrics}",
        before - 1,
        now + 1
    );
    assert!(
        fx::parse_metric(
            &metrics,
            "walshadow_tenant_replication_latency_seconds_count{tenant=\"a\"}",
        )
        .is_some_and(|n| n > 0),
        "{metrics}"
    );
    // A spec that fails validation is refused and changes nothing
    assert!(
        h.ctl(&["tenant", "add", "bad", "--dbname", "app_a"], "")
            .is_err(),
        "two tenants may not follow one database"
    );

    // Detach b through ctl: it stops receiving and stops holding WAL
    h.ctl(&["tenant", "detach", "b"], "").unwrap();
    let detached = h.wait_phase("b", "detached", t).await.unwrap();
    assert_eq!(
        detached.get("reason").and_then(|v| v.as_str()),
        Some("detached by operator")
    );
    b.batch_execute("INSERT INTO app.orders VALUES (61, 'app_b-after-detach')")
        .await
        .unwrap();
    c.batch_execute("INSERT INTO app.orders VALUES (52, 'app_c-after-detach')")
        .await
        .unwrap();
    h.wait_rows("c", "app_c", 52, t).await.unwrap();
    h.wait_rows("b", "app_b", 60, Duration::from_secs(1))
        .await
        .unwrap();
    let after = h
        .wait_metrics(Duration::from_secs(10), |body| {
            body.contains(
                "walshadow_tenant_info{tenant=\"b\",dbname=\"app_b\",phase=\"detached\",destination=\"clickhouse\"} 1",
            ) && fx::parse_metric(body, "walshadow_tenant_rows_emitted_total{tenant=\"c\"}")
                .is_some_and(|n| n > rows_c)
        })
        .await
        .unwrap();
    let rows_a_after =
        fx::parse_metric(&after, "walshadow_tenant_rows_emitted_total{tenant=\"a\"}").unwrap();
    let rows_c_after =
        fx::parse_metric(&after, "walshadow_tenant_rows_emitted_total{tenant=\"c\"}").unwrap();
    let rows_total_after = fx::parse_metric(
        &after,
        "walshadow_emitter_rows_total{destination=\"clickhouse\"}",
    )
    .unwrap();
    assert_ne!(rows_a_after, rows_c_after, "{after}");
    assert_eq!(
        rows_total_after,
        rows_a_after + rows_c_after + rows_b,
        "{after}"
    );
    assert!(rows_total_after > rows_total, "{after}");
    assert!(
        !after.contains("walshadow_tenant_xact_bytes_in_memory{tenant=\"b\"}"),
        "{after}"
    );
    let mut min_commit_after = u64::MAX;
    for id in ["a", "c"] {
        let commit = fx::parse_metric(
            &after,
            &format!("walshadow_tenant_decoder_commit_lsn{{tenant=\"{id}\"}}"),
        )
        .unwrap();
        assert!(commit > 0, "tenant {id} decoder_commit_lsn zero:\n{after}");
        min_commit_after = min_commit_after.min(commit);
        assert!(
            fx::parse_metric(
                &after,
                &format!("walshadow_tenant_xact_bytes_in_memory{{tenant=\"{id}\"}}"),
            )
            .is_some(),
            "tenant {id} missing xact_bytes_in_memory:\n{after}"
        );
        assert!(
            fx::parse_metric(
                &after,
                &format!("walshadow_tenant_resident_payload_bytes{{tenant=\"{id}\"}}"),
            )
            .is_some(),
            "tenant {id} missing resident_payload_bytes:\n{after}"
        );
    }
    assert_eq!(
        fx::parse_metric(&after, "walshadow_position_lsn{at=\"decoder_commit\"}"),
        Some(min_commit_after),
        "{after}"
    );
    // A reload with nothing changed reconciles to the same tenant set
    h.sighup().unwrap();
    c.batch_execute("INSERT INTO app.orders VALUES (53, 'app_c-after-reload')")
        .await
        .unwrap();
    h.wait_rows("c", "app_c", 53, t).await.unwrap();

    // Restart: active tenants resume from their state, nothing re-primes
    h.stop().unwrap();
    a.batch_execute("INSERT INTO app.orders VALUES (82, 'app_a-while-down')")
        .await
        .unwrap();
    c.batch_execute("UPDATE app.orders SET note = 'app_c-updated' WHERE id = 1")
        .await
        .unwrap();
    h.start().unwrap();
    h.wait_rows("a", "app_a", 72, t).await.unwrap();
    h.wait_rows("c", "app_c", 53, t).await.unwrap();
    h.wait_query(
        "SELECT note FROM tenant_c.app_orders FINAL WHERE _is_deleted = 0 AND id = 1",
        "app_c-updated",
        t,
    )
    .await
    .unwrap();
    assert_eq!(
        h.state("a").unwrap().get("phase").and_then(|v| v.as_str()),
        Some("active")
    );
    assert!(
        !h.stderr().contains("tenant attached; priming")
            || h.stderr().matches("tenant attached; priming").count() == 3,
        "restart must resume active tenants rather than re-attach them"
    );
    h.stop().unwrap();
}

/// Tenant spec without the `[tenant.<id>]` prefix, for `ctl tenant add`
fn spec_of(id: &str, db: &str, ch_port: u16) -> String {
    tenant_fragment(id, db, ch_port, "active")
        .lines()
        .filter(|l| {
            !l.starts_with(&format!("[tenant.{id}]"))
                && !l.starts_with("dbname")
                && !l.starts_with("state")
        })
        .map(|l| l.replace(&format!("[tenant.{id}."), "["))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn registry_validation_can_outlast_a_statement_but_not_the_transaction() -> Result<()> {
    use anyhow::ensure;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::unix::pipe;
    use tokio::time::{sleep, timeout};

    if fx::tools::requirements_available() {
        let ports = fx::Ports::alloc();
        let mut h = Harness::up_with(&ports, Registry::Sql).await?;
        let mirror = h.wait_registry().await?;
        let result = async {
            let tick = Duration::from_millis(25);
            let mut db = connect(&h.source, "postgres").await?;
            for stall in [false, true] {
                db.batch_execute(
                    "INSERT INTO walshadow.tenant (id, dbname, state) \
                     VALUES ('a', 'app_a', 'detached')",
                )
                .await?;
                while !fs::read_to_string(&mirror)?.contains("[tenant.a]") {
                    sleep(tick).await;
                }
                let prior = fs::read(&mirror)?;
                let tx = db.transaction().await?;
                tx.query_one("SELECT id FROM walshadow.tenant FOR UPDATE", &[])
                    .await?;
                let mut socket = tokio::net::UnixStream::connect(&h.control_socket).await?;
                socket.write_all(b"tenant-remove\nid = 'a'\n").await?;
                socket.shutdown().await?;
                let blocked = "SELECT 1 FROM pg_locks WHERE NOT granted \
                               AND pg_backend_pid() = ANY(pg_blocking_pids(pid))";
                while tx.query_opt(blocked, &[]).await?.is_none() {
                    sleep(tick).await;
                }
                let fragment = h.frag_dir.join("90-slow.toml");
                ensure!(Command::new("mkfifo").arg(&fragment).status()?.success());
                let open = || pipe::OpenOptions::new().open_sender(&fragment);
                let mut writer = open();
                tx.commit().await?;
                while let Err(error) = writer {
                    ensure!(error.raw_os_error() == Some(libc::ENXIO), "{error}");
                    sleep(tick).await;
                    writer = open();
                }
                fs::remove_file(&fragment)?;
                let mut response = String::new();
                if stall {
                    timeout(Duration::from_secs(7), socket.read_to_string(&mut response)).await??;
                    ensure!(
                        response.starts_with("ERR tenant registry SQL timed out"),
                        "{response}"
                    );
                    db.query_one("SELECT id FROM walshadow.tenant FOR UPDATE NOWAIT", &[])
                        .await?;
                    ensure!(fs::read(&mirror)? == prior);
                } else {
                    sleep(Duration::from_millis(2500)).await;
                    drop(writer);
                    socket.read_to_string(&mut response).await?;
                    ensure!(response.starts_with("OK"), "{response}");
                    ensure!(
                        db.query("SELECT id FROM walshadow.tenant", &[])
                            .await?
                            .is_empty()
                    );
                    ensure!(!fs::read_to_string(&mirror)?.contains("[tenant.a]"));
                }
            }
            Ok(())
        };
        let result = timeout(Duration::from_secs(20), result)
            .await
            .context("registry validation stalled")
            .and_then(|r| r);
        h.stop()?;
        result.context(tail(&h.stderr()))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn locked_registry_releases_control_and_recovers() -> Result<()> {
    use anyhow::ensure;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{sleep, timeout};

    if fx::tools::requirements_available() {
        let ports = fx::Ports::alloc();
        let mut h = Harness::up_with(&ports, Registry::Sql).await?;
        let mirror = h.wait_registry().await?;
        let tick = Duration::from_millis(25);
        let result = async {
            let request = async |doc: &str| -> Result<String> {
                let mut socket = tokio::net::UnixStream::connect(&h.control_socket).await?;
                socket.write_all(doc.as_bytes()).await?;
                socket.shutdown().await?;
                let mut response = String::new();
                socket.read_to_string(&mut response).await?;
                Ok(response)
            };
            let mut db = connect(&h.source, "postgres").await?;
            db.execute(
                "INSERT INTO walshadow.tenant (id, dbname, spec, state) \
                 VALUES ('a', 'app_a', $1, 'detached')",
                &[&spec_of("a", "app_a", h.ch_tcp)],
            )
            .await?;
            while !fs::read_to_string(&mirror)?.contains("[tenant.a]") {
                sleep(tick).await;
            }
            let prior = fs::read(&mirror)?;
            let txn = db.transaction().await?;
            txn.batch_execute("LOCK TABLE walshadow.tenant IN ACCESS EXCLUSIVE MODE")
                .await?;
            let waiting = "SELECT pid FROM pg_locks WHERE relation = 'walshadow.tenant'::regclass AND NOT granted";
            let pid: i32 = loop {
                if let Some(row) = txn.query_opt(waiting, &[]).await? {
                    break row.get(0);
                }
                sleep(tick).await;
            };
            let apply = timeout(
                Duration::from_secs(8),
                request("apply\n[source]\ndbname = 'postgres'\n"),
            )
            .await
            .context("stalled registry poll blocked apply")??;
            ensure!(apply.starts_with("OK"), "{apply}");
            let api = h.frag_dir.join("50-api.toml");
            ensure!(fs::read_to_string(&api)?.contains("postgres"));
            let pending = txn
                .query(
                    "SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted",
                    &[&pid],
                )
                .await?;
            ensure!(pending.is_empty(), "timed-out poll left a lock waiter");
            txn.commit().await?;

            let txn = db.transaction().await?;
            txn.query_one("SELECT id FROM walshadow.tenant FOR UPDATE", &[])
                .await?;
            let remove = "tenant-remove\nid = 'a'\n";
            let failure = timeout(Duration::from_secs(8), request(remove))
                .await
                .context("blocked tenant mutation exceeded its SQL deadline")??;
            ensure!(
                failure.starts_with("ERR tenant registry SQL timed out"),
                "{failure}"
            );
            let unset = request("unset\n[source]\ndbname = true\n").await?;
            ensure!(unset.starts_with("OK"), "{unset}");
            ensure!(!fs::read_to_string(&api)?.contains("dbname"));
            ensure!(fs::read(&mirror)? == prior && !mirror.with_extension("tmp").exists());
            txn.commit().await?;
            db.batch_execute(
                "CREATE FUNCTION reject_delete() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN RAISE EXCEPTION 'PRIVATE_ROW_DETAIL'; END $$; \
                 CREATE CONSTRAINT TRIGGER reject_delete AFTER DELETE ON walshadow.tenant \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_delete()",
            )
            .await?;
            let rejected = request(remove).await?;
            ensure!(
                rejected.contains("SQLSTATE P0001") && !rejected.contains("PRIVATE_ROW_DETAIL"),
                "{rejected}"
            );
            ensure!(fs::read(&mirror)? == prior);
            db.batch_execute(
                "CREATE OR REPLACE FUNCTION reject_delete() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN PERFORM pg_advisory_xact_lock(1); RETURN OLD; END $$",
            )
            .await?;
            let txn = db.transaction().await?;
            txn.query_one("SELECT pg_advisory_xact_lock(1)", &[])
                .await?;
            let blocked = timeout(Duration::from_secs(8), request(remove))
                .await
                .context("deferred registry trigger blocked control")??;
            ensure!(
                blocked.starts_with("ERR tenant registry SQL timed out"),
                "{blocked}"
            );
            txn.query_one(
                "SELECT id FROM walshadow.tenant WHERE id = 'a' FOR UPDATE NOWAIT",
                &[],
            )
            .await
            .context("timed-out deletion left the row locked or committed")?;
            ensure!(fs::read(&mirror)? == prior);
            txn.commit().await?;
            db.batch_execute(
                "DROP TRIGGER reject_delete ON walshadow.tenant; \
                 UPDATE walshadow.tenant SET dbname = 'app_b' WHERE id = 'a'",
            )
            .await?;
            while !fs::read_to_string(&mirror)?.contains("app_b") {
                sleep(tick).await;
            }
            let retry = request(remove).await?;
            ensure!(retry.starts_with("OK"), "{retry}");
            ensure!(!fs::read_to_string(&mirror)?.contains("[tenant.a]"));
            ensure!(
                db.query("SELECT id FROM walshadow.tenant", &[])
                    .await?
                    .is_empty()
            );
            Ok(())
        };
        let result = timeout(Duration::from_secs(20), result)
            .await
            .context("registry blocked control or failed to recover")
            .and_then(|r| r);
        h.stop()?;
        result.context(tail(&h.stderr()))?;
        let log = h.stderr();
        ensure!(
            log.contains("tenant registry SQL timed out") && !log.contains("PRIVATE_ROW_DETAIL")
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_registry_manages_tenants_and_a_broken_tenant_stays_isolated() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Sql)
        .await
        .expect("harness");
    let t = Duration::from_secs(120);

    // Tenants arrive as registry rows through ctl
    h.ctl(
        &["tenant", "add", "a", "--dbname", "app_a", "--spec", "-"],
        &spec_of("a", "app_a", h.ch_tcp),
    )
    .unwrap();
    let rows = h
        .source
        .psql_one(
            "SELECT string_agg(id || ':' || dbname || ':' || state, ',') FROM walshadow.tenant",
        )
        .unwrap();
    assert_eq!(rows, "a:app_a:active");
    h.advance_after_priming("a", t).await.unwrap();
    h.wait_rows("a", "app_a", 50, t).await.unwrap();

    h.ctl(
        &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
        &spec_of("c", "app_c", fx::reserve_port()),
    )
    .unwrap();
    h.wait_for_pending_c().await.unwrap();
    let a = connect(&h.source, "app_a").await.unwrap();
    a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-beside-pending')")
        .await
        .unwrap();
    h.wait_rows("a", "app_a", 51, t).await.unwrap();

    h.ctl(
        &[
            "tenant", "update", "c", "--dbname", "absent_c", "--spec", "-",
        ],
        &spec_of("c", "absent_c", h.ch_tcp),
    )
    .unwrap();
    let state = h.wait_phase("c", "detached", t).await.unwrap();
    assert!(
        state["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("attach failed"),
        "{state:?}"
    );
    assert_eq!(state["reason_class"].as_str(), Some("attach"));
    assert_eq!(state["quarantined"].as_bool(), Some(true));
    a.batch_execute("INSERT INTO app.orders VALUES (52, 'app_a-beside-broken')")
        .await
        .unwrap();
    h.wait_rows("a", "app_a", 52, t).await.unwrap();

    // Rows edited straight in SQL take effect within a poll
    h.source
        .psql_one("UPDATE walshadow.tenant SET state = 'detached' WHERE id = 'a'")
        .unwrap();
    h.wait_phase("a", "detached", t).await.unwrap();
    a.batch_execute("INSERT INTO app.orders VALUES (53, 'app_a-after-detach')")
        .await
        .unwrap();
    h.wait_rows("a", "app_a", 52, Duration::from_secs(2))
        .await
        .unwrap();
    // Re-attaching resyncs every table, catching the row written meanwhile
    h.source
        .psql_one("UPDATE walshadow.tenant SET state = 'active' WHERE id = 'a'")
        .unwrap();
    h.wait_rows("a", "app_a", 53, t).await.unwrap();
    h.ctl(&["tenant", "detach", "c"], "").unwrap();
    let mirror = h.frag_dir.join("70-registry.toml");
    let read_mirror = || {
        fs::read_to_string(&mirror)
            .unwrap()
            .parse::<toml::Table>()
            .unwrap()
    };
    assert_eq!(
        read_mirror()["tenant"]["c"]["state"].as_str(),
        Some("detached")
    );
    h.ctl(&["tenant", "remove", "c"], "").unwrap();
    let current = read_mirror();
    assert!(current["tenant"].get("c").is_none());
    assert_eq!(current["tenant"]["a"]["dbname"].as_str(), Some("app_a"));
    h.stop().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn evicted_tenant_quarantines_exposes_reason_and_retries_with_backoff() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let dead_port = fx::reserve_port();
    let mut h = Harness::up(&ports).await.expect("harness");
    let t = Duration::from_secs(120);

    let result: Result<()> = async {
        h.wait_phase("a", "active", t).await?;
        h.wait_phase("b", "active", t).await?;
        h.wait_rows("a", "app_a", 50, t).await?;
        h.wait_rows("b", "app_b", 50, t).await?;

        let bridge_conf = h.tmp.path().join("shadow-data").join(walshadow::shadow::TENANT_CONF_FILE);
        let bridges = || fs::read_to_string(&bridge_conf);
        h.ctl(
            &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
            &spec_of("c", "app_c", dead_port),
        )?;
        h.wait_for_pending_c().await?;
        ensure!(!bridges()?.contains("app_c"), "pending tenant retained bridge workers");
        let broken_c = spec_of("c", "absent_c", h.ch_tcp);
        h.ctl(
            &["tenant", "update", "c", "--dbname", "absent_c", "--spec", "-"],
            &broken_c,
        )?;
        let state_c = h.wait_phase("c", "detached", t).await?;
        ensure!(
            state_c.get("quarantined").and_then(|v| v.as_bool()) == Some(true),
            "expected quarantined = true: {state_c:?}"
        );
        ensure!(
            state_c.get("reason_class").and_then(|v| v.as_str()) == Some("attach"),
            "expected reason_class = attach: {state_c:?}"
        );
        ensure!(
            state_c.get("eviction_count").and_then(|v| v.as_integer()) == Some(1),
            "expected eviction_count = 1: {state_c:?}"
        );
        let detached_at = state_c
            .get("detached_at")
            .and_then(|v| v.as_integer())
            .context("detached_at missing")? as u64;
        ensure!(
            state_c.get("next_retry_at").is_none(),
            "unconfigured retries must stay disabled: {state_c:?}"
        );
        let attach_failures = h
            .stderr()
            .matches("tenant attach failed; it stays detached")
            .count();
        ensure!(
            attach_failures == 1,
            "expected 1 attach failure, got {attach_failures}"
        );

        let metrics = h
            .wait_metrics(Duration::from_secs(15), |m| {
                m.contains("walshadow_tenant_evictions_total{tenant=\"c\",reason=\"attach\"} 1")
            })
            .await?;
        ensure!(
            metrics.contains("walshadow_tenant_detach_reason{tenant=\"c\",reason=\"attach\"} 1"),
            "missing detach_reason gauge in metrics:\n{metrics}"
        );
        let listed = h.ctl(&["tenant", "list"], "")?;
        let mut lines = listed.lines();
        let header = lines.next().context("empty tenant list")?;
        ensure!(
            header.contains("DETACHED_AT") && header.contains("REASON"),
            "missing detach columns in header: {header}"
        );
        let c_line = lines
            .find(|l| l.split_whitespace().next() == Some("c"))
            .with_context(|| format!("tenant c missing from list:\n{listed}"))?;
        let ts = walshadow::tenant::format_utc_secs(detached_at);
        ensure!(
            c_line.contains("detached") && c_line.contains(&ts) && c_line.contains("attach:"),
            "unexpected tenant list row for c: {c_line}"
        );

        let reload_skip = |l: &str| {
            l.contains("tenant=c") && l.contains("skipping re-attach") && l.contains("(reload)")
        };
        h.sighup()?;
        h.wait_stderr_count(
            reload_skip,
            1,
            "tenant=c reload skip after SIGHUP",
            Duration::from_secs(15),
        )
        .await?;
        h.ctl(&["reload"], "")?;
        h.wait_stderr_count(
            reload_skip,
            2,
            "tenant=c reload skip after ctl reload",
            Duration::from_secs(15),
        )
        .await?;
        let a = connect(&h.source, "app_a").await?;
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-after-reloads')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        ensure!(!bridges()?.contains("absent_c"), "reload admitted a quarantined tenant");
        let after_reloads = h.state("c")?;
        ensure!(
            after_reloads.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && after_reloads.get("quarantined").and_then(|v| v.as_bool()) == Some(true)
                && after_reloads.get("eviction_count").and_then(|v| v.as_integer()) == Some(1),
            "quarantined tenant changed across reloads: {after_reloads:?}"
        );
        ensure!(
            h.stderr()
                .matches("tenant attach failed; it stays detached")
                .count()
                == attach_failures,
            "reloads triggered an unexpected attach attempt"
        );

        h.stop()?;
        h.start()?;
        h.wait_stderr_count(
            |l| l.contains("tenant=c") && l.contains("skipping re-attach") && l.contains("(boot)"),
            1,
            "tenant=c boot skip",
            Duration::from_secs(15),
        )
        .await?;
        a.batch_execute("INSERT INTO app.orders VALUES (52, 'app_a-after-restart')")
            .await?;
        h.wait_rows("a", "app_a", 52, t).await?;
        ensure!(!bridges()?.contains("absent_c"), "restart admitted a quarantined tenant");
        let after_restart = h.state("c")?;
        ensure!(
            after_restart.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && after_restart.get("quarantined").and_then(|v| v.as_bool()) == Some(true),
            "quarantined tenant did not stay detached across restart: {after_restart:?}"
        );
        ensure!(
            h.stderr()
                .matches("tenant attach failed; it stays detached")
                .count()
                == attach_failures,
            "restart triggered an unexpected attach attempt"
        );

        h.ctl(&["tenant", "remove", "c"], "")?;
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let st = h.state("c")?;
            if !st
                .get("quarantined")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
                && st
                    .get("eviction_count")
                    .and_then(|v| v.as_integer())
                    .unwrap_or(0)
                    == 0
            {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "remove did not clear c quarantine: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        fs::write(
            &h.config_path,
            "[tenants]\n\
             stall_timeout_secs = 120\n\
             bridge_workers = 1\n\
             capacity = 8\n\
             retry_initial_backoff_secs = 2\n\
             retry_max_backoff_secs = 6\n",
        )?;
        h.ctl(&["reload"], "")?;
        h.ctl(
            &["tenant", "add", "c", "--dbname", "absent_c", "--spec", "-"],
            &broken_c,
        )?;

        let deadline = Instant::now() + Duration::from_secs(60);
        let state_c1 = loop {
            if let Ok(state) = h.state("c")
                && state.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && state.get("eviction_count").and_then(|v| v.as_integer()) == Some(1)
                && state.get("next_retry_at").is_some()
            {
                break state;
            }
            ensure!(
                Instant::now() < deadline,
                "tenant c never recorded first backoff eviction: {:?}",
                h.state("c").ok()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let det_at_1 = state_c1["detached_at"]
            .as_integer()
            .context("detached_at at count 1")? as u64;
        let first_next_retry = state_c1["next_retry_at"]
            .as_integer()
            .context("next_retry_at at count 1")? as u64;
        ensure!(
            first_next_retry == det_at_1.saturating_add(2),
            "expected 2s initial backoff at count 1: detached_at={det_at_1} next_retry_at={first_next_retry}"
        );

        let deadline = Instant::now() + Duration::from_secs(60);
        let state_c2 = loop {
            if let Ok(state) = h.state("c")
                && state.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && state.get("eviction_count").and_then(|v| v.as_integer()) == Some(2)
                && state.get("next_retry_at").is_some()
            {
                break state;
            }
            ensure!(
                Instant::now() < deadline,
                "tenant c never recorded second backoff eviction: {:?}",
                h.state("c").ok()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let det_at_2 = state_c2["detached_at"]
            .as_integer()
            .context("detached_at at count 2")? as u64;
        let next_retry_2 = state_c2["next_retry_at"]
            .as_integer()
            .context("next_retry_at at count 2")? as u64;
        ensure!(
            det_at_2 >= first_next_retry,
            "second retry ran before count 1 deadline: detached_at={det_at_2} first_next_retry={first_next_retry}"
        );
        ensure!(
            next_retry_2.saturating_sub(det_at_2) == 4,
            "expected 2 * initial (4s) backoff at count 2: detached_at={det_at_2} next_retry_at={next_retry_2}"
        );

        let fixed_c = spec_of("c", "app_c", h.ch_tcp);
        h.ctl(
            &["tenant", "update", "c", "--dbname", "app_c", "--spec", "-"],
            &fixed_c,
        )?;
        let active_c = h.wait_phase("c", "active", t).await?;
        ensure!(
            active_c
                .get("eviction_count")
                .and_then(|v| v.as_integer())
                .is_some_and(|n| n >= 1),
            "expected eviction_count >= 1 after scheduled retry activation: {active_c:?}"
        );
        h.wait_rows("c", "app_c", 50, t).await?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let st = h.state("c")?;
            if st
                .get("eviction_count")
                .and_then(|v| v.as_integer())
                .unwrap_or(0)
                == 0
            {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "healthy active tenant c never cleared eviction_count: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        fs::write(
            &h.config_path,
            "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 8\n",
        )?;
        let b_lag_frag = tenant_fragment("b", "app_b", h.ch_tcp, "active").replacen(
            "state = \"active\"\n",
            "state = \"active\"\nmax_lag_bytes = 1\n",
            1,
        );
        fs::write(h.frag_dir.join("60-tenant-b.toml"), b_lag_frag)?;
        h.ctl(&["reload"], "")?;
        a.batch_execute("INSERT INTO app.orders VALUES (53, 'app_a-after-lag-config')")
            .await?;
        h.wait_rows("a", "app_a", 53, t).await?;

        let b = connect(&h.source, "app_b").await?;
        b.batch_execute("BEGIN; INSERT INTO app.orders VALUES (999, 'app_b-lag-pin');")
            .await?;
        a.batch_execute("INSERT INTO app.orders VALUES (54, 'app_a-advance-head')")
            .await?;
        let state_b = h.wait_phase("b", "detached", t).await?;
        let _ = b.batch_execute("ROLLBACK").await;
        ensure!(
            state_b.get("quarantined").and_then(|v| v.as_bool()) == Some(true),
            "expected lag-evicted tenant b quarantined: {state_b:?}"
        );
        ensure!(
            state_b.get("reason_class").and_then(|v| v.as_str()) == Some("lag"),
            "expected reason_class = lag: {state_b:?}"
        );
        let b_detached_at = state_b
            .get("detached_at")
            .and_then(|v| v.as_integer())
            .context("b detached_at missing")? as u64;
        let metrics = h
            .wait_metrics(Duration::from_secs(15), |m| {
                m.contains("walshadow_tenant_evictions_total{tenant=\"b\",reason=\"lag\"} 1")
            })
            .await?;
        ensure!(
            metrics.contains("walshadow_tenant_detach_reason{tenant=\"b\",reason=\"lag\"} 1"),
            "missing lag detach_reason gauge:\n{metrics}"
        );
        let active = bridges()?;
        ensure!(active.contains("app_a") && active.contains("app_c") && !active.contains("app_b"), "{active}");
        let listed = h.ctl(&["tenant", "list"], "")?;
        let b_line = listed
            .lines()
            .find(|l| l.split_whitespace().next() == Some("b"))
            .with_context(|| format!("tenant b missing from list:\n{listed}"))?;
        let b_ts = walshadow::tenant::format_utc_secs(b_detached_at);
        ensure!(
            b_line.contains("detached") && b_line.contains(&b_ts) && b_line.contains("lag:"),
            "unexpected tenant list row for b: {b_line}"
        );

        h.stop()?;
        ensure!(
            h.state("b")?.get("quarantined").and_then(|v| v.as_bool()) == Some(true),
            "expected b quarantined on disk before boot clear"
        );
        fs::write(
            h.frag_dir.join("60-tenant-b.toml"),
            tenant_fragment("b", "app_b", h.ch_tcp, "detached"),
        )?;
        h.start()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        let cleared_b = loop {
            let st = h.state("b")?;
            if !st
                .get("quarantined")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
                && st
                    .get("eviction_count")
                    .and_then(|v| v.as_integer())
                    .unwrap_or(0)
                    == 0
                && st.get("next_retry_at").is_none()
            {
                break st;
            }
            ensure!(
                Instant::now() < deadline,
                "boot clear path never cleared quarantine for b: {st:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        ensure!(
            cleared_b.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && cleared_b.get("reason_class").and_then(|v| v.as_str()) == Some("lag"),
            "unexpected cleared state for b: {cleared_b:?}"
        );
        let shown = h.wait_metrics(Duration::from_secs(15), |m| {
            m.contains("walshadow_tenant_detach_reason{tenant=\"b\",reason=\"operator\"} 1")
        }).await?;
        ensure!(!shown.contains("walshadow_tenant_detach_reason{tenant=\"b\",reason=\"lag\"}"));
        ensure!(!bridges()?.contains("app_b"), "detached tenant requested a bridge");
        a.batch_execute("INSERT INTO app.orders VALUES (55, 'app_a-final')")
            .await?;
        h.wait_rows("a", "app_a", 55, t).await?;

        Ok(())
    }
    .await;

    let _ = h.stop();
    if let Err(e) = result {
        panic!("{e:#}\n{}", h.stderr());
    }
}

async fn wait_rejections(h: &Harness, count: usize) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    let expected = format!("walshadow_tenant_registry_rejected_rows {count}");
    loop {
        let metrics = fx::http_get(h.metrics_addr, "/metrics")?;
        if metrics.lines().any(|line| line == expected) {
            return Ok(());
        }
        anyhow::ensure!(Instant::now() < deadline, "missing {expected}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn config_cannot_reassign_a_running_tenants_clickhouse_database() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up(&ports).await.expect("harness");
    let t = Duration::from_secs(120);
    let result: Result<()> = async {
        h.wait_phase("a", "active", t).await?;
        let a_path = h.frag_dir.join("60-tenant-a.toml");
        let original = fs::read_to_string(&a_path)?;
        fs::write(&a_path, original.replace("tenant_a", "tenant_next"))?;
        let err = h.ctl(&["reload"], "").err().context("accepted a's move")?;
        anyhow::ensure!(
            err.to_string()
                .contains("outside this tenant's reserved destinations"),
            "{err}"
        );
        let c = h.frag_dir.join("60-tenant-c.toml");
        let claim = spec_of("c", "app_c", h.ch_tcp).replace("tenant_c", "tenant_a");
        let conflict = h
            .ctl(
                &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
                &claim,
            )
            .err()
            .context("accepted c's claim to a's live destination")?;
        anyhow::ensure!(
            conflict
                .to_string()
                .contains("both reach ClickHouse database tenant_a"),
            "{conflict}"
        );
        anyhow::ensure!(!c.exists(), "persisted c's claim to a's live destination");
        let fragment = tenant_fragment("c", "app_c", h.ch_tcp, "active");
        fs::write(&c, fragment.replace("tenant_c", "tenant_a"))?;
        h.sighup()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while !h
            .stderr()
            .lines()
            .any(|l| l.contains("tenant reconcile skipped") && l.contains("tenant_a"))
        {
            anyhow::ensure!(
                h.state("c").is_err() && Instant::now() < deadline,
                "did not reject c's claim on SIGHUP"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        fs::write(&a_path, original)?;
        fs::write(&c, fragment)?;
        h.ctl(&["reload"], "")?;
        h.wait_phase("c", "active", t).await?;
        for (id, db) in [("a", "app_a"), ("c", "app_c")] {
            connect(&h.source, db)
                .await?
                .batch_execute(&format!(
                    "INSERT INTO app.orders VALUES (51, '{db}-after-reload')"
                ))
                .await?;
            h.wait_rows(id, db, 51, t).await?;
        }
        h.ctl(&["tenant", "remove", "c"], "")?;
        h.wait_phase("c", "detached", t).await?;
        anyhow::ensure!(!c.exists());
        h.stop()?;
        Ok(())
    }
    .await;
    result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn registry_keeps_live_clickhouse_reservations_after_a_rejected_move() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Sql)
        .await
        .expect("harness");
    let t = Duration::from_secs(120);
    let result: Result<()> = async {
        let admin = connect(&h.source, "postgres").await?;
        let original = spec_of("a", "app_a", h.ch_tcp);
        h.ctl(
            &["tenant", "add", "a", "--dbname", "app_a", "--spec", "-"],
            &original,
        )?;
        h.wait_rows("a", "app_a", 50, t).await?;
        let before = h.state("a")?;
        let moved = original.replace("tenant_a", "tenant_next");
        let independent = spec_of("c", "app_c", h.ch_tcp);
        admin
            .execute(
                "WITH moved AS (UPDATE walshadow.tenant SET spec = $1 WHERE id = 'a') \
                 INSERT INTO walshadow.tenant (id, dbname, spec, state) VALUES \
                 ('b', 'app_b', $2, 'active'), ('c', 'app_c', $3, 'active')",
                &[&moved, &original, &independent],
            )
            .await?;
        h.wait_rows("c", "app_c", 50, t).await?;
        let mirror = h.frag_dir.join("70-registry.toml");
        anyhow::ensure!(
            !fs::read_to_string(&mirror)?.contains("[tenant.b]"),
            "b took a's live destination"
        );
        wait_rejections(&h, 1).await?;
        let conflict = h.ctl(
            &["tenant", "add", "b", "--dbname", "app_b", "--spec", "-"],
            &original,
        );
        let err = conflict
            .err()
            .context("b took a's reservation on the next poll")?;
        anyhow::ensure!(
            err.to_string().contains("rejected registry tenant b"),
            "{err}"
        );
        let a = connect(&h.source, "app_a").await?;
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-still-owned')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        anyhow::ensure!(h.state("a")?["start_lsn"] == before["start_lsn"]);
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = CASE id WHEN 'a' THEN $1 ELSE $2 END \
                 WHERE id IN ('a', 'b')",
                &[&original, &spec_of("b", "app_b", h.ch_tcp)],
            )
            .await?;
        wait_rejections(&h, 0).await?;
        h.wait_rows("b", "app_b", 50, t).await?;
        h.stop()?;
        Ok(())
    }
    .await;
    result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_registry_rows_do_not_block_changes_or_restart() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Sql)
        .await
        .expect("harness");
    let t = Duration::from_secs(120);
    let result: Result<()> = async {
        let admin = connect(&h.source, "postgres").await?;
        let a = connect(&h.source, "app_a").await?;
        let spec = spec_of("a", "app_a", h.ch_tcp);
        h.ctl(
            &["tenant", "add", "a", "--dbname", "app_a", "--spec", "-"],
            &spec,
        )?;
        h.wait_rows("a", "app_a", 50, t).await?;
        let before = h.state("a")?;
        let mut snowflake: toml::Table = toml::from_str(include_str!("../config/snowflake.toml"))?;
        snowflake.remove("source");
        snowflake.remove("bootstrap");
        let valid = toml::to_string(&snowflake)?;
        let host = valid.replace(
            "org-account.snowflakecomputing.com",
            "acct.proxy.example.internal",
        );
        let path = valid.replace("/run/secrets/walshadow/", "/outside/");
        admin
            .execute(
                "INSERT INTO walshadow.tenant (id, dbname, spec, state) VALUES \
                ('bad_host', 'host_db', $1, 'detached'), ('bad_path', 'path_db', $2, 'detached')",
                &[&host, &path],
            )
            .await?;
        admin
            .batch_execute(
                "UPDATE walshadow.tenant SET spec = 'invalid = [DO_NOT_LOG' WHERE id = 'a'; \
                 CREATE ROLE tenant_provisioner; \
                 GRANT USAGE ON SCHEMA walshadow TO tenant_provisioner; \
                 GRANT INSERT ON walshadow.tenant TO tenant_provisioner; \
                 GRANT INSERT ON walshadow.tenant TO PUBLIC",
            )
            .await?;
        h.ctl(
            &["tenant", "add", "b", "--dbname", "app_b", "--spec", "-"],
            &spec_of("b", "app_b", h.ch_tcp),
        )?;
        h.wait_rows("b", "app_b", 50, t).await?;
        wait_rejections(&h, 3).await?;
        let privileges = admin
            .query_one(
                "SELECT has_table_privilege('public', 'walshadow.tenant', 'INSERT'), \
                        has_table_privilege('tenant_provisioner', 'walshadow.tenant', 'INSERT')",
                &[],
            )
            .await?;
        anyhow::ensure!(!privileges.get::<_, bool>(0) && privileges.get::<_, bool>(1));
        let catalog_version =
            "SELECT xmin::text FROM pg_catalog.pg_class WHERE oid = 'walshadow.tenant'::regclass";
        admin
            .batch_execute(
                "GRANT SELECT, UPDATE (spec) ON walshadow.tenant TO tenant_provisioner WITH GRANT OPTION; \
                 SET ROLE tenant_provisioner; \
                 GRANT SELECT, UPDATE (spec) ON walshadow.tenant TO PUBLIC; \
                 RESET ROLE",
            )
            .await?;
        let before_detach: String = admin.query_one(catalog_version, &[]).await?.get(0);
        let listed = h.ctl(&["tenant", "list"], "")?;
        for diagnostic in ["invalid TOML", "invalid account_url", "invalid token_file"] {
            anyhow::ensure!(listed.contains(diagnostic), "{listed}");
        }
        let log = h.stderr();
        anyhow::ensure!(log.contains("rejected tenant registry row"));
        anyhow::ensure!(!log.contains("DO_NOT_LOG") && !listed.contains("DO_NOT_LOG"));
        let mirror = fs::read_to_string(h.frag_dir.join("70-registry.toml"))?;
        anyhow::ensure!(mirror.contains("tenant.a") && mirror.contains("tenant.b"));
        anyhow::ensure!(!mirror.contains("bad_") && !mirror.contains("DO_NOT_LOG"));

        let conflict = h.ctl(
            &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
            &spec,
        );
        let conflict = conflict.err().context("accepted conflicting tenant c")?;
        anyhow::ensure!(
            conflict.to_string().contains("rejected registry tenant c"),
            "{conflict}"
        );
        anyhow::ensure!(
            admin
                .query_opt("SELECT 1 FROM walshadow.tenant WHERE id = 'c'", &[])
                .await?
                .is_none()
        );
        anyhow::ensure!(h.ctl(&["tenant", "detach", "a"], "").is_err());
        let state: String = admin
            .query_one("SELECT state FROM walshadow.tenant WHERE id = 'a'", &[])
            .await?
            .get(0);
        anyhow::ensure!(state == "active");
        h.ctl(&["tenant", "detach", "b"], "")?;
        h.wait_phase("b", "detached", t).await?;
        let after_detach: String = admin.query_one(catalog_version, &[]).await?.get(0);
        anyhow::ensure!(
            before_detach == after_detach,
            "unchanged registry ACL rewrote pg_class"
        );
        let delegated: bool = admin
            .query_one(
                "SELECT has_table_privilege('public', 'walshadow.tenant', 'SELECT') \
                    AND has_column_privilege('public', 'walshadow.tenant', 'spec', 'UPDATE')",
                &[],
            )
            .await?
            .get(0);
        anyhow::ensure!(delegated, "lost grants from a different grantor");
        admin
            .batch_execute(
                "REVOKE SELECT, UPDATE (spec) ON walshadow.tenant FROM tenant_provisioner CASCADE",
            )
            .await?;
        let blocked = h.frag_dir.join("70-registry.toml.tmp");
        fs::create_dir(&blocked)?;
        let failed = h
            .ctl(&["tenant", "remove", "b"], "")
            .err()
            .context("mirror write succeeded with a directory at its temporary path")?;
        anyhow::ensure!(failed.to_string().contains("saved in SQL"), "{failed}");
        anyhow::ensure!(
            admin
                .query_opt("SELECT 1 FROM walshadow.tenant WHERE id = 'b'", &[])
                .await?
                .is_none()
        );
        fs::remove_dir(blocked)?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while fs::read_to_string(h.frag_dir.join("70-registry.toml"))?.contains("[tenant.b]") {
            anyhow::ensure!(
                Instant::now() < deadline,
                "mirror did not recover after failed write"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-rejected-update')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        let policy = h.frag_dir.join("90-policy.toml");
        fs::write(
            &policy,
            "[snowflake_policy]\nallowed_host_suffixes=['proxy.example.internal']\n",
        )?;
        wait_rejections(&h, 2).await?;
        let mirror_path = h.frag_dir.join("70-registry.toml");
        anyhow::ensure!(fs::read_to_string(&mirror_path)?.contains("tenant.bad_host"));
        h.stop()?;
        fs::remove_file(policy)?;
        a.batch_execute("INSERT INTO app.orders VALUES (52, 'app_a-during-restart')")
            .await?;
        h.start()?;
        h.wait_rows("a", "app_a", 52, t).await?;
        wait_rejections(&h, 3).await?;
        anyhow::ensure!(!fs::read_to_string(&mirror_path)?.contains("tenant.bad_host"));
        anyhow::ensure!(h.state("a")?["start_lsn"] == before["start_lsn"]);
        h.ctl(&["tenant", "remove", "bad_host"], "")?;
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1 WHERE id = 'a'",
                &[&spec],
            )
            .await?;
        admin
            .batch_execute("DELETE FROM walshadow.tenant WHERE id = 'bad_path'")
            .await?;
        wait_rejections(&h, 0).await?;
        anyhow::ensure!(!h.ctl(&["tenant", "list"], "")?.contains("REGISTRY_ERROR"));
        h.stop()?;
        admin
            .batch_execute("GRANT SELECT (spec) ON walshadow.tenant TO PUBLIC")
            .await?;
        let config = h.tmp.path().join("invalid-policy.toml");
        fs::write(
            &config,
            format!(
                "[source]\nhost = '{}'\nport = {}\nuser = 'postgres'\ndbname = 'postgres'\n\
                 sslmode = 'disable'\n[tenants]\nregistry = 'sql'\n\
                 [snowflake_policy]\ncredential_dir = 'relative'\n",
                h.source.config().socket_dir.display(),
                h.source.config().port
            ),
        )?;
        let error = walshadow::control::Reloader::default()
            .poll_registry(&config, &toml::Table::new(), "walshadow")
            .await
            .err()
            .context("invalid credential policy accepted")?;
        anyhow::ensure!(format!("{error:#}").contains("absolute path"), "{error:#}");
        let public_spec: bool = admin
            .query_one(
                "SELECT has_column_privilege('public', 'walshadow.tenant', 'spec', 'SELECT')",
                &[],
            )
            .await?
            .get(0);
        anyhow::ensure!(!public_spec, "poll rolled back SQL after validation failed");
        Ok(())
    }
    .await;
    result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
}
