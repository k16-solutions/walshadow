//! Quarantine of evicted tenants, detach reasons and exponential backoff retries.
//!
//! Skipped silently when `initdb`, `pg_basebackup`, or `clickhouse` is absent.
//! Linux only.

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::net::SocketAddr;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walshadow::shadow::{Shadow, ShadowConfig};

const TENANT_DBS: [&str; 3] = ["app_a", "app_b", "app_c"];

struct Harness {
    tmp: tempfile::TempDir,
    source: Shadow,
    ch: fx::ChServer,
    child: Option<Child>,
    bin: String,
    args: Vec<String>,
    config_path: PathBuf,
    spill_dir: PathBuf,
    metrics_addr: SocketAddr,
    stderr_path: PathBuf,
    ch_tcp: u16,
    control_socket: PathBuf,
}

impl Harness {
    async fn up(ports: &fx::Ports) -> Result<Self> {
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
        for db in TENANT_DBS {
            let c = connect(&source, db).await?;
            c.batch_execute(&format!(
                "CREATE SCHEMA app;\n\
                 CREATE TABLE app.orders (id bigint PRIMARY KEY, note text NOT NULL);\n\
                 INSERT INTO app.orders SELECT g, '{db}-seed-' || g FROM generate_series(1, 50) g;\n"
            ))
            .await?;
        }
        source.psql_one("CHECKPOINT")?;

        let ch_tmp = tempfile::tempdir().unwrap();
        let ch = fx::ChServer::spawn(ch_tmp, ports.ch_tcp, ports.ch_http).context("spawn ch")?;

        let config_path = tmp.path().join("walshadow.toml");
        fs::write(
            &config_path,
            "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 8\n",
        )?;
        let frag_dir = config_path.with_extension("d");
        fs::create_dir_all(&frag_dir)?;
        fs::write(
            frag_dir.join("60-tenant-a.toml"),
            tenant_fragment("a", "app_a", ports.ch_tcp, "active"),
        )?;

        let shadow_data = tmp.path().join("shadow-data");
        let shadow_sock = tmp.path().join("shadow-sock");
        fs::create_dir_all(&shadow_sock).unwrap();
        let shadow_filter_dir = tmp.path().join("filtered");
        fs::create_dir_all(&shadow_filter_dir).unwrap();
        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).unwrap();
        let control_socket = tmp.path().join("control.sock");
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
            "walshadow_quarantine",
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
        let child = spawn_daemon(&bin, &args, &stderr_path)?;
        let h = Self {
            tmp,
            source,
            ch,
            child: Some(child),
            bin,
            args,
            config_path,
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
        ensure!(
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
        ensure!(ok, "kill -HUP {pid} failed");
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
        self.child = Some(spawn_daemon(&self.bin, &self.args, &self.stderr_path)?);
        fx::wait_for_listen(self.metrics_addr, Duration::from_secs(120))
            .with_context(|| format!("daemon did not come back\n{}", self.stderr()))
    }

    async fn wait_rows(&self, id: &str, db: &str, rows: u64, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let sql = format!(
            "SELECT count(), countIf(startsWith(note, '{db}-')) \
             FROM tenant_{id}.app_orders FINAL WHERE _is_deleted = 0"
        );
        loop {
            let got = self.ch.query(&sql).unwrap_or_default();
            if got.trim() == format!("{rows}\t{rows}") {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "tenant {id}: want {rows} rows from {db}, have {:?}\n{}",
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

    async fn wait_metrics(&self, needle: &str, timeout: Duration) -> Result<String> {
        let deadline = Instant::now() + timeout;
        let mut last = String::new();
        loop {
            if let Ok(body) = fx::http_get(self.metrics_addr, "/metrics") {
                if body.contains(needle) {
                    return Ok(body);
                }
                last = body;
            }
            if Instant::now() >= deadline {
                bail!("metrics never contained {needle:?}\n{last}");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = self.source.stop();
        let _ = &self.tmp;
    }
}

fn tail(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

fn tenant_fragment(id: &str, db: &str, ch_port: u16, state: &str) -> String {
    format!(
        "[tenant.{id}]\n\
         dbname = \"{db}\"\n\
         state = \"{state}\"\n\
         [tenant.{id}.ch]\n\
         host = \"127.0.0.1\"\n\
         port = {ch_port}\n\
         database = \"tenant_{id}\"\n\
         [tenant.{id}.stream]\n\
         replicate_all = true\n\
         [tenant.{id}.namespace.app]\n\
         target_database = \"tenant_{id}\"\n\
         auto_create = true\n"
    )
}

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

async fn connect(source: &Shadow, db: &str) -> Result<tokio_postgres::Client> {
    let cfg = source.config();
    let conninfo =
        walshadow::pg::socket_conninfo(cfg.socket_dir.to_str().unwrap(), cfg.port, "postgres", db);
    let (client, conn) = tokio_postgres::connect(&conninfo, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

fn spawn_daemon(bin: &str, args: &[String], stderr_path: &Path) -> Result<Child> {
    let stderr_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(stderr_path)?;
    Command::new(bin)
        .args(args)
        .env("RUST_LOG", "warn,walshadow=info")
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .process_group(0)
        .spawn()
        .context("spawn daemon")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn evicted_tenant_quarantines_exposes_reason_and_retries_with_backoff() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up(&ports).await.expect("harness");
    let t = Duration::from_secs(120);

    let result: Result<()> = async {
        h.wait_phase("a", "active", t).await?;
        h.wait_rows("a", "app_a", 50, t).await?;

        let broken_b = spec_of("b", "app_b", 1);
        h.ctl(
            &["tenant", "add", "b", "--dbname", "app_b", "--spec", "-"],
            &broken_b,
        )?;
        let state_b = h.wait_phase("b", "detached", t).await?;
        ensure!(
            state_b.get("quarantined").and_then(|v| v.as_bool()) == Some(true),
            "expected quarantined = true: {state_b:?}"
        );
        ensure!(
            state_b.get("reason_class").and_then(|v| v.as_str()) == Some("attach"),
            "expected reason_class = attach: {state_b:?}"
        );
        ensure!(
            state_b.get("eviction_count").and_then(|v| v.as_integer()) == Some(1),
            "expected eviction_count = 1: {state_b:?}"
        );
        let detached_at = state_b
            .get("detached_at")
            .and_then(|v| v.as_integer())
            .context("detached_at missing")? as u64;
        ensure!(
            state_b.get("next_retry_at").is_none(),
            "auto-retry should be off by default: {state_b:?}"
        );
        let attach_failures = h
            .stderr()
            .matches("tenant attach failed; it stays detached")
            .count();
        ensure!(attach_failures == 1, "expected 1 attach failure, got {attach_failures}");

        let metrics = h
            .wait_metrics(
                "walshadow_tenant_evictions_total{tenant=\"b\",reason=\"attach\"} 1",
                Duration::from_secs(15),
            )
            .await?;
        ensure!(
            metrics.contains("walshadow_tenant_detach_reason{tenant=\"b\",reason=\"attach\"} 1"),
            "missing detach_reason gauge in metrics:\n{metrics}"
        );
        let listed = h.ctl(&["tenant", "list"], "")?;
        let mut lines = listed.lines();
        let header = lines.next().context("empty tenant list")?;
        ensure!(
            header.contains("DETACHED_AT") && header.contains("REASON"),
            "missing detach columns in header: {header}"
        );
        let b_line = lines
            .find(|l| l.split_whitespace().next() == Some("b"))
            .with_context(|| format!("tenant b missing from list:\n{listed}"))?;
        let ts = walshadow::tenant::format_utc_secs(detached_at);
        ensure!(
            b_line.contains("detached") && b_line.contains(&ts) && b_line.contains("attach:"),
            "unexpected tenant list row for b: {b_line}"
        );

        h.sighup()?;
        h.ctl(&["reload"], "")?;
        h.ctl(&["reload"], "")?;
        let a = connect(&h.source, "app_a").await?;
        a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-after-reloads')")
            .await?;
        h.wait_rows("a", "app_a", 51, t).await?;
        let after_reloads = h.state("b")?;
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
        a.batch_execute("INSERT INTO app.orders VALUES (52, 'app_a-after-restart')")
            .await?;
        h.wait_rows("a", "app_a", 52, t).await?;
        let after_restart = h.state("b")?;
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

        let fixed_b = spec_of("b", "app_b", h.ch_tcp);
        h.ctl(
            &["tenant", "update", "b", "--dbname", "app_b", "--spec", "-"],
            &fixed_b,
        )?;
        h.ctl(&["tenant", "attach", "b"], "")?;
        h.wait_phase("b", "active", t).await?;
        h.wait_rows("b", "app_b", 50, t).await?;

        fs::write(
            &h.config_path,
            "[tenants]\n\
             stall_timeout_secs = 120\n\
             bridge_workers = 1\n\
             capacity = 8\n\
             retry_initial_backoff_secs = 2\n\
             retry_max_backoff_secs = 16\n",
        )?;
        h.ctl(&["reload"], "")?;
        let broken_c = spec_of("c", "app_c", 1);
        h.ctl(
            &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
            &broken_c,
        )?;
        let deadline = Instant::now() + Duration::from_secs(60);
        let state_c = loop {
            if let Ok(state) = h.state("c")
                && state.get("phase").and_then(|v| v.as_str()) == Some("detached")
                && state
                    .get("eviction_count")
                    .and_then(|v| v.as_integer())
                    .is_some_and(|n| n >= 2)
                && state.get("next_retry_at").is_some()
            {
                break state;
            }
            ensure!(
                Instant::now() < deadline,
                "tenant c never recorded a second backoff retry: {:?}",
                h.state("c").ok()
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        let count = state_c["eviction_count"]
            .as_integer()
            .context("eviction_count")? as u32;
        let det_at = state_c["detached_at"]
            .as_integer()
            .context("detached_at")? as u64;
        let next_retry = state_c["next_retry_at"]
            .as_integer()
            .context("next_retry_at")? as u64;
        let expected_delay = 2u64
            .saturating_mul(1u64 << count.saturating_sub(1).min(63))
            .min(16);
        ensure!(
            next_retry == det_at.saturating_add(expected_delay),
            "unexpected backoff schedule: count={count} detached_at={det_at} next_retry_at={next_retry} expected_delay={expected_delay}"
        );

        Ok(())
    }
    .await;

    let _ = h.stop();
    if let Err(e) = result {
        panic!("{e:#}\n{}", h.stderr());
    }
}
