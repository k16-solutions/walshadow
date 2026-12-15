//! k16 fork: the metrics port's `/healthz`, `/readyz` and `/status` against a
//! live daemon, real PostgreSQL and ClickHouse. See FORK.md.
//!
//! Skipped silently when `initdb`, `pg_basebackup`, or `clickhouse` is
//! absent. Linux only because tests use Unix sockets and POSIX data dirs

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walshadow::shadow::{Shadow, ShadowConfig};

struct Harness<'a> {
    source: fx::StopOnDrop<'a>,
    ch: fx::ChServer,
    child: Child,
    run: &'a fx::DaemonRun,
    control_socket: PathBuf,
}

impl Drop for Harness<'_> {
    fn drop(&mut self) {
        fx::tools::stop_gracefully(&mut self.child);
        self.run.stop_shadow();
    }
}

impl<'a> Harness<'a> {
    async fn up(
        tmp: &tempfile::TempDir,
        source: &'a Shadow,
        run: &'a fx::DaemonRun,
        ports: &fx::Ports,
    ) -> Result<Self> {
        source.initdb().context("initdb source")?;
        source.write_base_conf().context("source base conf")?;
        fx::append_source_conf(source).context("append source conf")?;
        let guard = fx::StopOnDrop { sh: source };
        source.start().context("start source")?;
        source
            .apply_schema_dump(
                "CREATE SCHEMA demo;\n\
                 CREATE TABLE demo.users (id bigint PRIMARY KEY, name text NOT NULL, email text NOT NULL);\n\
                 ALTER TABLE demo.users REPLICA IDENTITY FULL;\n\
                 INSERT INTO demo.users VALUES (1, 'alice', 'alice@seed');\n\
                 CHECKPOINT;\n\
                 SELECT pg_switch_wal();\n",
            )
            .context("source schema")?;

        let ch_tmp = tempfile::tempdir().unwrap();
        let ch = fx::ChServer::spawn(ch_tmp, ports.ch_tcp, ports.ch_http).context("spawn ch")?;
        ch.query("CREATE DATABASE IF NOT EXISTS demo")?;
        ch.query(
            "CREATE OR REPLACE TABLE demo.demo_users (\
                id Int64, name String, email String,\
                _lsn UInt64, _xid UInt32,\
                _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
             ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
        )?;

        let ch_config_path = tmp.path().join("ch-config.toml");
        fs::write(
            &ch_config_path,
            format!(
                "[ch]\n\
                 host = \"127.0.0.1\"\n\
                 port = {}\n\
                 database = \"demo\"\n\
                 compression = \"lz4\"\n\
                 \n\
                 [stream]\n\
                 replicate_all = false\n\
                 \n\
                 [table.demo.users]\n\
                 columns = [\n  \
                   {{ attnum = 1, target = \"id\",    type = \"Int64\"  }},\n  \
                   {{ attnum = 2, target = \"name\",  type = \"String\" }},\n  \
                   {{ attnum = 3, target = \"email\", type = \"String\" }},\n\
                 ]\n",
                ports.ch_tcp,
            ),
        )
        .context("write base ch-config")?;
        fs::create_dir_all(ch_config_path.with_extension("d")).context("create conf.d dir")?;

        let control_socket = tmp.path().join("control.sock");
        let child = run.spawn(
            source,
            &ch_config_path,
            ports.walsender,
            &[
                "--metrics-status",
                "--control-socket",
                control_socket.to_str().unwrap(),
            ],
        )?;
        let mut h = Harness {
            source: guard,
            ch,
            child,
            run,
            control_socket,
        };

        let started = async {
            fx::wait_for_listen(h.run.metrics_addr, Duration::from_secs(60))
                .context("daemon metrics endpoint never came up")?;
            h.wait_ch(USER_EMAIL, "alice@seed", Duration::from_secs(30))
                .await
                .context("seed row never reached CH")?;
            h.wait_ready(Duration::from_secs(60))
                .await
                .context("bootstrap never handed off to the pump")
        }
        .await;
        if let Err(e) = started {
            drop(h);
            bail!("{e:#}\n--- daemon stderr ---\n{}", run.stderr());
        }
        Ok(h)
    }

    /// One `ctl status` field, as text
    fn status_field(&self, key: &str) -> Result<String> {
        let out = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream")?)
            .arg("ctl")
            .arg("--socket")
            .arg(&self.control_socket)
            .arg("status")
            .stdin(Stdio::null())
            .output()
            .context("ctl status")?;
        ensure!(
            out.status.success(),
            "ctl status failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let body = String::from_utf8_lossy(&out.stdout);
        let t: toml::Table = body
            .trim()
            .parse()
            .with_context(|| format!("parse status toml: {body}"))?;
        let v = t
            .get(key)
            .with_context(|| format!("no {key} in status: {body}"))?;
        Ok(match v {
            toml::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
    }

    fn psql(&self, sql: &str) -> Result<String> {
        Ok(self.source.sh.psql_one(sql)?)
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    /// Wait until the pump loop has run once: `walshadow_source_timeline` is
    /// only published from inside it
    async fn wait_ready(&mut self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if !self.alive() {
                bail!("daemon exited before the pump resumed");
            }
            let body = fx::http_get(self.run.metrics_addr, "/metrics").unwrap_or_default();
            if fx::parse_metric(&body, "walshadow_source_timeline").unwrap_or(0) > 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("pump never resumed within {timeout:?}");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Poll a path on the metrics port until it answers `want`; returns the
    /// body that did
    async fn wait_http(&self, path: &str, want: u16, timeout: Duration) -> Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            let last = http_request(self.run.metrics_addr, "GET", path);
            if let Ok((status, body)) = &last
                && *status == want
            {
                return Ok(body.clone());
            }
            if Instant::now() >= deadline {
                bail!("timeout: GET {path} never answered {want}, last {last:?}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Poll the daemon's stderr until `needle` shows up
    async fn wait_log(&self, needle: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.run.stderr().contains(needle) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("timeout: {needle:?} never logged");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Handle on the daemon-owned shadow
    fn shadow(&self) -> Shadow {
        let mut cfg = ShadowConfig::new(
            self.run.shadow_data_dir.clone(),
            self.run.filter_dir.clone(),
        );
        cfg.port = fx::PG_SHADOW_PORT;
        cfg.socket_dir = self.run.shadow_sock.clone();
        cfg.ctl_timeout = Duration::from_secs(60);
        Shadow::new(cfg)
    }

    /// Shadow's own `pg_ctl -l` log
    fn shadow_log(&self) -> String {
        fs::read_to_string(self.run.shadow_data_dir.join("startup.log")).unwrap_or_default()
    }

    /// Poll `sql` until it equals `want` or the deadline passes
    async fn wait_ch(&self, sql: &str, want: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let last = self
                .ch
                .query(sql)
                .unwrap_or_else(|_| "<query failed>".into());
            if last == want {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("timeout: want {want:?}, last {last:?} for `{sql}`");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

/// Any method against the metrics port, with the status code: what a probe
/// or a non-scrape request sees
fn http_request(addr: SocketAddr, method: &str, path: &str) -> Result<(u16, String)> {
    use std::io::{Read as _, Write as _};
    let mut sock = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
        .with_context(|| format!("connect {addr}"))?;
    sock.set_read_timeout(Some(Duration::from_secs(5)))?;
    sock.write_all(format!("{method} {path} HTTP/1.0\r\nHost: localhost\r\n\r\n").as_bytes())?;
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf)?;
    let txt = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = txt
        .split_once("\r\n\r\n")
        .with_context(|| format!("{method} {path}: no response head in {txt:?}"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .with_context(|| format!("{method} {path}: no status in {head:?}"))?;
    Ok((status, body.to_string()))
}

fn gated() -> bool {
    fx::tools::requirements_available()
}

const USER_EMAIL: &str =
    "SELECT argMax(email, _lsn) FROM demo.demo_users WHERE _is_deleted = 0 AND id = 1";

#[tokio::test]
async fn failed_health_setup_stops_the_source() -> Result<()> {
    if !gated() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let ports = fx::Ports::alloc();
    let source = fx::make_source(&tmp);
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    fs::create_dir(tmp.path().join("ch-config.toml"))?;
    let error = Harness::up(&tmp, &source, &run, &ports)
        .await
        .err()
        .context("expected setup to reject the config directory")?;
    ensure!(error.to_string() == "write base ch-config", "{error:#}");
    ensure!(!source.is_running()?, "source survived failed setup");
    Ok(())
}

/// `/healthz` answers while the daemon does; `/readyz` once the pump runs,
/// failing while the shadow postmaster is down and recovering after the
/// supervisor restarts it; `/status` is `ctl status` as JSON; no other path
/// is the scrape
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn probes_follow_the_pump_and_the_shadow_postmaster() {
    if !gated() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let ports = fx::Ports::alloc();
    let source = fx::make_source(&tmp);
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics).unwrap();
    let mut h = Harness::up(&tmp, &source, &run, &ports)
        .await
        .expect("bring up harness");

    const SECRET: &str = "status-test-password";
    let result = async {
        let addr = h.run.metrics_addr;
        ensure!(
            http_request(addr, "GET", "/healthz")? == (200, "ok\n".into()),
            "liveness"
        );
        h.wait_http("/readyz", 200, Duration::from_secs(30)).await?;
        let (status, body) = http_request(addr, "GET", "/")?;
        ensure!(
            status == 404 && !body.contains("walshadow_"),
            "GET / answered {status}: {body}"
        );
        ensure!(http_request(addr, "POST", "/metrics")?.0 == 405);

        let fragment = tmp.path().join("ch-config.d/credentials.toml");
        fs::write(&fragment, format!("[ch]\npassword = \"{SECRET}\"\n"))?;
        let (status, body) = http_request(addr, "GET", "/status")?;
        ensure!(!body.contains(SECRET), "/status exposed the password");
        ensure!(status == 200, "/status answered {status}: {body}");
        let json: serde_json::Value = serde_json::from_str(&body).context("parse /status")?;
        for key in [
            "dbname",
            "ch_database",
            "source_system_id",
            "floor_timeline",
        ] {
            let ctl = h.status_field(key)?;
            let http = match &json[key] {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            ensure!(http == ctl, "{key}: /status says {http}, ctl status {ctl}");
        }

        fs::write(&fragment, format!("[ch]\npassword = \"{SECRET}\n"))?;
        let (status, body) = http_request(addr, "GET", "/status")?;
        ensure!(!body.contains(SECRET), "/status exposed the invalid TOML");
        ensure!(status == 500 && body == "status unavailable\n");
        for path in ["/healthz", "/readyz"] {
            ensure!(http_request(addr, "GET", path)? == (200, "ok\n".into()));
        }
        fs::remove_file(&fragment)?;
        ensure!(http_request(addr, "GET", "/status")?.0 == 200);

        // Down and held down: restart needs the socket directory, and only
        // initdb creates one, so every supervisor attempt fails until it is
        // back. Hidden before the stop, so no attempt can slip in between
        let held = tmp.path().join("shadow-sock.held");
        fs::rename(&run.shadow_sock, &held).context("hide shadow socket dir")?;
        h.shadow().stop().context("stop shadow")?;
        let down = h.wait_http("/readyz", 503, Duration::from_secs(30)).await?;
        ensure!(down.contains("shadow postmaster is down"), "{down}");
        h.wait_log(
            "shadow postmaster stopped, restarting",
            Duration::from_secs(10),
        )
        .await?;
        // Failed restarts retry; the daemon stays up and live, and not ready
        tokio::time::sleep(Duration::from_secs(5)).await;
        ensure!(h.alive(), "daemon exited while its shadow was down");
        ensure!(
            http_request(addr, "GET", "/healthz")?.0 == 200,
            "liveness must not follow the shadow"
        );
        let (status, body) = http_request(addr, "GET", "/readyz")?;
        if status != 503 {
            let log = h.shadow_log();
            let tail: Vec<&str> = log.lines().rev().take(30).collect();
            bail!(
                "/readyz answered {status} {body:?} with the socket dir hidden; \
                 socket dir exists: {}, held exists: {}, shadow log tail:\n{}",
                run.shadow_sock.exists(),
                held.exists(),
                tail.into_iter().rev().collect::<Vec<_>>().join("\n"),
            );
        }

        fs::rename(&held, &run.shadow_sock).context("restore shadow socket dir")?;
        h.wait_http("/readyz", 200, Duration::from_secs(90))
            .await
            .context("the supervisor never brought the shadow back")?;

        // Replication resumes through the restarted shadow
        h.psql("UPDATE demo.users SET email = 'after-shadow-restart@x' WHERE id = 1")?;
        h.wait_ch(
            USER_EMAIL,
            "after-shadow-restart@x",
            Duration::from_secs(60),
        )
        .await?;
        ensure!(http_request(addr, "GET", "/readyz")?.0 == 200);
        Ok::<(), anyhow::Error>(())
    }
    .await;

    let daemon_pid = h.child.id();
    drop(h);
    let stderr = run.stderr();
    if let Err(e) = result {
        panic!("{e:#}\n--- daemon stderr ---\n{stderr}");
    }
    assert!(!source.is_running().unwrap(), "source survived harness");
    assert!(!run.shadow_data_dir.join("postmaster.pid").exists());
    assert!(!PathBuf::from(format!("/proc/{daemon_pid}")).exists());
    assert!(!stderr.contains(SECRET), "daemon logged the password");
}
