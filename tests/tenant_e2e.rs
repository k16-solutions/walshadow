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

use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use walshadow::shadow::{Shadow, ShadowConfig};

const TENANT_DBS: [&str; 3] = ["app_a", "app_b", "app_c"];

#[derive(Clone, Copy)]
enum Registry {
    Config,
    Sql { poll_secs: u64 },
}

struct Harness {
    tmp: tempfile::TempDir,
    source: Shadow,
    ch: fx::ChServer,
    child: Option<Child>,
    bin: String,
    args: Vec<String>,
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
                        .to_owned()
                }
                Registry::Sql { poll_secs } => format!(
                    "[tenants]\nstall_timeout_secs = 120\nbridge_workers = 1\ncapacity = 8\n\
                     registry = \"sql\"\nregistry_schema = \"walshadow\"\nregistry_poll_secs = {poll_secs}\n\
                     [snowflake_policy]\ncredential_dir = '/run/secrets/walshadow'\n"
                ),
            },
        )?;
        let frag_dir = config_path.with_extension("d");
        fs::create_dir_all(&frag_dir)?;
        let initial: &[(&str, &str)] = match registry {
            Registry::Config => &[("a", "app_a"), ("b", "app_b")],
            Registry::Sql { .. } => &[],
        };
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
        let child = spawn_daemon(&bin, &args, &stderr_path)?;
        let h = Self {
            tmp,
            source,
            ch,
            child: Some(child),
            bin,
            args,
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

    fn put_spec(&self, action: &str, id: &str, spec: &str) -> Result<String> {
        let db = format!("app_{id}");
        self.ctl(
            &["tenant", action, id, "--dbname", &db, "--spec", "-"],
            spec,
        )
    }

    fn registry_ack(&self, id: &str) -> Result<String> {
        let sql = format!(
            "SELECT concat(xmin, ':', extract(epoch FROM updated_at)) FROM walshadow.tenant WHERE id='{id}'"
        );
        let revision = self.source.psql_one(&sql)?;
        Ok(format!(
            r#"walshadow_tenant_registry_applied{{tenant="{id}",registry_schema="walshadow",revision="{revision}"}} 1"#
        ))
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
        self.child = Some(spawn_daemon(&self.bin, &self.args, &self.stderr_path)?);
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
        pred: impl Fn(&str) -> bool,
        what: &str,
        timeout: Duration,
    ) -> Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            let body = fx::http_get(self.metrics_addr, "/metrics").unwrap_or_default();
            if pred(&body) {
                return Ok(body);
            }
            if Instant::now() >= deadline {
                bail!(
                    "metrics never satisfied {what}\n{body}\n{}",
                    tail(&self.stderr())
                );
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn wait_registry_failures(&self, error: &str, count: usize) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(15);
        while self
            .stderr()
            .lines()
            .filter(|line| line.contains("tenant registry poll failed") && line.contains(error))
            .count()
            < count
        {
            anyhow::ensure!(
                Instant::now() < deadline,
                "missing {count} polls with {error}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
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
        .wait_metrics(
            |m| {
                m.contains(
                    "walshadow_tenant_info{tenant=\"a\",dbname=\"app_a\",phase=\"active\"} 1",
                )
            },
            "tenant a active",
            t,
        )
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
        .wait_metrics(
            |m| {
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
            },
            "tenant a ack_commit_timestamp_seconds and replication_latency_seconds_count",
            t,
        )
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(
        metrics.contains("walshadow_tenant_info{tenant=\"a\",dbname=\"app_a\",phase=\"active\"} 1"),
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
    use tokio::time::{Instant, sleep, timeout, timeout_at};

    if fx::tools::requirements_available() {
        let ports = fx::Ports::alloc();
        let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 }).await?;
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
                let mut response = String::new();
                if stall {
                    let deadline = Instant::now() + Duration::from_secs(7);
                    timeout_at(deadline, socket.read_to_string(&mut response)).await??;
                    fs::remove_file(&fragment)?;
                    ensure!(
                        response.starts_with("ERR tenant registry SQL timed out"),
                        "{response}"
                    );
                    timeout_at(
                        deadline,
                        db.query_one("SELECT id FROM walshadow.tenant FOR UPDATE", &[]),
                    )
                    .await
                    .context("timed-out registry transaction left the row locked")??;
                    ensure!(fs::read(&mirror)? == prior);
                } else {
                    sleep(Duration::from_millis(2500)).await;
                    fs::remove_file(&fragment)?;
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

async fn with_sql_registry(run: impl AsyncFnOnce(&mut Harness) -> Result<()>) {
    if fx::tools::requirements_available() {
        let ports = fx::Ports::alloc();
        let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 })
            .await
            .unwrap();
        let result = run(&mut h).await;
        result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_waits_for_transactions_older_than_the_attachment() {
    with_sql_registry(async |h| {
        let t = Duration::from_secs(30);
        let spec = spec_of("a", "app_a", h.ch_tcp);
        h.put_spec("add", "a", &format!("state='detached'\n{spec}"))?;
        let detached = h.registry_ack("a")?;
        h.wait_metrics(|m| m.contains(&detached), "initial detach", t)
            .await?;
        let db = connect(&h.source, "app_a").await?;
        db.batch_execute("BEGIN; INSERT INTO app.orders VALUES (51, 'app_a-before')")
            .await?;
        h.ctl(&["tenant", "attach", "a"], "")?;
        let active = h.registry_ack("a")?;
        let priming = h
            .wait_metrics(
                |m| m.contains(r#"tenant="a",dbname="app_a",phase="priming""#),
                "waiting for the open transaction",
                t,
            )
            .await?;
        anyhow::ensure!(
            !priming.contains(&active) && !priming.contains(&detached),
            "acknowledged while priming"
        );
        db.batch_execute("COMMIT").await?;
        h.advance_after_priming("a", t).await?;
        let applied = h
            .wait_metrics(|m| m.contains(&active), "published start scope", t)
            .await?;
        anyhow::ensure!(applied.contains(r#"tenant="a",dbname="app_a",phase="active""#));
        h.wait_rows("a", "app_a", 51, t).await?;
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_waits_for_durable_detach_across_restart() {
    with_sql_registry(async |h| {
        let t = Duration::from_secs(30);
        h.put_spec("add", "a", &spec_of("a", "app_a", h.ch_tcp))?;
        h.wait_rows("a", "app_a", 50, t).await?;
        let dir = walshadow::tenant::tenant_dir(&h.spill_dir, "a");
        let permissions = fs::metadata(&dir)?.permissions();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o300))?;
        h.ctl(&["tenant", "detach", "a"], "")?;
        let ack = h.registry_ack("a")?;
        let detached = r#"tenant="a",dbname="app_a",phase="detached""#;
        let blocked = h
            .wait_metrics(|m| m.contains(detached), "renamed marker", t)
            .await?;
        anyhow::ensure!(h.state("a")?["drained"].as_bool() == Some(true));
        anyhow::ensure!(h.stderr().contains("could not persist detached state"));
        h.stop()?;
        h.start()?;
        let restarted = h
            .wait_metrics(|m| m.contains(detached), "unsynced marker on restart", t)
            .await?;
        fs::set_permissions(&dir, permissions)?;
        anyhow::ensure!(
            !blocked.contains(&ack),
            "acknowledged before directory sync"
        );
        anyhow::ensure!(
            !restarted.contains(&ack),
            "trusted unsynced marker after restart"
        );
        h.wait_metrics(|m| m.contains(&ack), "directory sync retry", t)
            .await?;
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_registry_polls_keep_unchanged_acknowledgments() {
    with_sql_registry(async |h| {
        let t = Duration::from_secs(30);
        for id in ["a", "b"] {
            let spec = spec_of(id, &format!("app_{id}"), h.ch_tcp);
            h.put_spec("add", id, &format!("state='detached'\n{spec}"))?;
        }
        let old = h.registry_ack("a")?;
        let b = h.registry_ack("b")?;
        h.wait_metrics(|m| m.contains(&old) && m.contains(&b), "both revisions", t)
            .await?;
        let blocked = h.frag_dir.join("70-registry.toml.tmp");
        fs::create_dir(&blocked)?;
        let failure = h
            .ctl(&["tenant", "attach", "a"], "")
            .err()
            .context("mirror write succeeded")?;
        anyhow::ensure!(failure.to_string().contains("saved in SQL"), "{failure}");
        let new = h.registry_ack("a")?;
        anyhow::ensure!(new != old);
        h.wait_registry_failures("Is a directory", 2).await?;
        let metrics = fx::http_get(h.metrics_addr, "/metrics")?;
        anyhow::ensure!(!metrics.contains(&old) && !metrics.contains(&new));
        anyhow::ensure!(metrics.contains(&b), "failed polls lost b's acknowledgment");
        fs::remove_dir(blocked)?;
        h.wait_metrics(
            |m| m.contains(&new) && m.contains(&b),
            "recovered revisions",
            t,
        )
        .await?;
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_retries_directory_sync_before_auditing_and_reloading() {
    with_sql_registry(async |h| {
        let t = Duration::from_secs(30);
        let b = spec_of("b", "app_b", h.ch_tcp);
        h.put_spec("add", "b", &format!("state='detached'\n{b}"))?;
        let ack = h.registry_ack("b")?;
        h.wait_metrics(|m| m.contains(&ack), "original revision", t)
            .await?;
        let db = connect(&h.source, "postgres").await?;
        let spec = spec_of("a", "app_a", h.ch_tcp).replace("[ch]", "[ch]\npassword='CANARY_SYNC'");
        let dir = &h.frag_dir;
        let permissions = fs::metadata(dir)?.permissions();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o300))?;
        db.execute(
            "INSERT INTO walshadow.tenant (id, dbname, spec, state) \
             VALUES ('a', 'app_a', $1, 'detached')",
            &[&spec],
        )
        .await?;
        let a = h.registry_ack("a")?;
        h.wait_registry_failures("Permission denied", 1).await?;
        let blocked = fx::http_get(h.metrics_addr, "/metrics")?;
        let renamed = fs::read_to_string(dir.join("70-registry.toml"))?;
        let log = h.stderr();
        fs::set_permissions(dir, permissions)?;
        anyhow::ensure!(renamed.contains("[tenant.a]"));
        anyhow::ensure!(!blocked.contains(&a));
        anyhow::ensure!(!log.contains(r#"command="registry-sync""#));
        let metrics = h
            .wait_metrics(|m| m.contains(&a), "reload after directory sync", t)
            .await?;
        anyhow::ensure!(blocked.contains(&ack) && metrics.contains(&ack));
        anyhow::ensure!(metrics.contains(r#"tenant="a",dbname="app_a",phase="detached""#));
        db.execute(
            "UPDATE walshadow.tenant SET updated_at = now() WHERE id = 'a'",
            &[],
        )
        .await?;
        let next = h.registry_ack("a")?;
        anyhow::ensure!(next != a);
        h.wait_metrics(|m| m.contains(&next), "unchanged follow-up poll", t)
            .await?;
        h.stop()?;
        let log = h.stderr();
        anyhow::ensure!(log.matches(r#"command="registry-sync""#).count() == 1);
        anyhow::ensure!(
            log.contains(r#"command="registry-sync" tenant="a" outcome="ok" diff="create""#)
        );
        anyhow::ensure!(!log.contains("CANARY_SYNC"));
        Ok(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_attach_with_no_mirror_keeps_unrecovered_work_unacknowledged() {
    use walshadow::snowflake::state::{DurableBatch, StateIdentity, StateStore};
    use walshadow::tenant::{Phase, TenantState, tenant_dir};

    with_sql_registry(async |h| {
        let dir = tenant_dir(&h.spill_dir, "a");
        let mut state = TenantState::new("a", "app_a", 42);
        state.phase = Phase::Active;
        state.attached_lsn = 100;
        state.store(&dir).await?;
        let ledger = dir.join(walshadow::desc_log::TAIL_FILE);
        fs::write(&ledger, b"old descriptor history")?;
        let outbox = h.tmp.path().join("snowflake");
        let open = || {
            StateStore::open(
                &outbox,
                StateIdentity {
                    source_system_id: 1,
                    destination_fingerprint: "prior".into(),
                },
                1024,
            )
        };
        let batch = DurableBatch {
            id: "pending".into(),
            channel: "orders".into(),
            sequence: 1,
            expected_rows: 1,
            payload: b"unapplied".to_vec(),
        };
        open()?.enqueue(&batch)?;
        let mut spec: toml::Table = toml::from_str(include_str!("../config/snowflake.toml"))?;
        spec.remove("source");
        spec.remove("bootstrap");
        spec["snowflake"]["state"]["directory"] = outbox.to_str().unwrap().into();
        let t = Duration::from_secs(30);
        h.put_spec("add", "a", &toml::to_string(&spec)?)?;
        let failed = h.wait_phase("a", "detached", t).await?;
        anyhow::ensure!(
            failed["reason"]
                .as_str()
                .unwrap()
                .contains("ownership identity mismatch")
        );
        anyhow::ensure!(failed["drained"].as_bool() == Some(false), "{failed:?}");
        anyhow::ensure!(failed["attached_lsn"].as_integer() == Some(100));
        h.ctl(&["tenant", "detach", "a"], "")?;
        let detached = r#"walshadow_tenant_info{tenant="a",dbname="app_a",phase="detached"} 1"#;
        for restart in [false, true] {
            if restart {
                h.stop()?;
                fs::remove_file(h.frag_dir.join("70-registry.toml"))?;
                h.start()?;
            }
            let metrics = h
                .wait_metrics(|body| body.contains(detached), "detached", t)
                .await?;
            anyhow::ensure!(!metrics.contains(r#"walshadow_tenant_registry_applied{tenant="a""#));
            anyhow::ensure!(fs::read(&ledger)? == b"old descriptor history");
            anyhow::ensure!(open()?.pending()?.as_slice() == std::slice::from_ref(&batch));
        }
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_registry_attach_discards_only_its_unpublished_history() {
    use walshadow::tenant::{Phase, TenantState, tenant_dir};

    with_sql_registry(async |h| {
        let dir = tenant_dir(&h.spill_dir, "a");
        let mut old = TenantState::new("a", "app_a", 42);
        old.phase = Phase::Active;
        old.attachment = Some(uuid::Uuid::new_v4());
        let data = old.data_dir(&dir);
        fs::create_dir_all(&data)?;
        let ledger = data.join(walshadow::desc_log::TAIL_FILE);
        fs::write(&ledger, b"prior history")?;
        old.store(&dir).await?;
        let spec = format!(
            "{}\n[runtime_config]\nschema = 'unavailable'\n",
            spec_of("a", "app_a", h.ch_tcp)
        );
        h.put_spec("add", "a", &spec)?;
        let failed = h
            .wait_phase("a", "detached", Duration::from_secs(30))
            .await?;
        anyhow::ensure!(
            failed["reason"]
                .as_str()
                .unwrap()
                .contains("seed runtime config"),
            "{failed:?}"
        );
        anyhow::ensure!(failed["drained"].as_bool() == Some(false));
        anyhow::ensure!(TenantState::load(&dir).await?.unwrap().attachment == old.attachment);
        anyhow::ensure!(fs::read_dir(&dir)?.count() == 2);
        fs::create_dir(dir.join("tenant.toml.tmp"))?;
        h.put_spec("update", "a", &spec_of("a", "app_a", h.ch_tcp))?;
        h.wait_metrics(
            |_| h.stderr().contains("could not persist detached state"),
            "failed attachment publication",
            Duration::from_secs(30),
        )
        .await?;
        let saved = TenantState::load(&dir).await?.unwrap();
        anyhow::ensure!(saved.attachment == old.attachment && !saved.drained);
        anyhow::ensure!(fs::read_dir(&dir)?.count() == 3);
        anyhow::ensure!(fs::read(ledger)? == b"prior history");
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_registry_reopen_requires_reattach_and_drain_before_acknowledging_detach() {
    use walshadow::tenant::{TenantState, tenant_dir};

    with_sql_registry(async |h| {
        let t = Duration::from_secs(30);
        let dir = tenant_dir(&h.spill_dir, "a");
        h.put_spec("add", "a", &spec_of("a", "app_a", h.ch_tcp))?;
        h.wait_rows("a", "app_a", 50, t).await?;
        h.stop()?;
        let state = TenantState::load(&dir)
            .await?
            .context("missing active state")?;
        let prior = state.data_dir(&dir);
        let unavailable = h.tmp.path().join("unavailable");
        fs::rename(&prior, &unavailable)?;
        h.start()?;
        let failed = h.wait_phase("a", "detached", t).await?;
        anyhow::ensure!(
            failed["reason"]
                .as_str()
                .unwrap()
                .contains("descriptor log missing")
        );
        anyhow::ensure!(failed["drained"].as_bool() == Some(false));
        h.ctl(&["tenant", "detach", "a"], "")?;
        let detached = r#"walshadow_tenant_info{tenant="a",dbname="app_a",phase="detached"} 1"#;
        let metrics = h
            .wait_metrics(|body| body.contains(detached), "failed reopen", t)
            .await?;
        anyhow::ensure!(!metrics.contains(r#"walshadow_tenant_registry_applied{tenant="a""#));
        fs::rename(unavailable, &prior)?;
        connect(&h.source, "app_a")
            .await?
            .batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-pending')")
            .await?;
        h.ctl(&["tenant", "attach", "a"], "")?;
        h.wait_rows("a", "app_a", 51, t).await?;
        anyhow::ensure!(!prior.exists());
        h.ctl(&["tenant", "detach", "a"], "")?;
        let ack = h.registry_ack("a")?;
        let metrics = h
            .wait_metrics(|body| body.contains(&ack), "drained detach", t)
            .await?;
        anyhow::ensure!(metrics.contains(detached));
        anyhow::ensure!(h.state("a")?["drained"].as_bool() == Some(true));
        h.stop()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_reload_narrows_an_active_tenant_across_restart() {
    with_sql_registry(async |h| {
        let db = connect(&h.source, "app_b").await?;
        db.batch_execute(
            "CREATE TABLE app.lines (id bigint PRIMARY KEY); INSERT INTO app.lines VALUES (1)",
        )
        .await?;
        let one =
            spec_of("b", "app_b", h.ch_tcp).replace("auto_create = true", "auto_create = false");
        let all = format!("{one}\n[table.app.lines]\nreplicate = true\ninitial_load = 'copy'\n")
            .replace("replicate_all = false", "replicate_all = true");
        h.put_spec("add", "b", &all)?;
        let t = Duration::from_secs(30);
        let lines = "SELECT count() FROM tenant_b.app_lines FINAL WHERE _is_deleted = 0";
        h.wait_rows("b", "app_b", 50, t).await?;
        h.wait_query(lines, "1", t).await?;
        db.batch_execute(
            "CREATE TABLE app.late (id bigint PRIMARY KEY); INSERT INTO app.late VALUES (1)",
        )
        .await?;
        let late = "SELECT count() FROM tenant_b.app_late FINAL WHERE _is_deleted = 0";
        h.wait_query(late, "1", t).await?;
        h.put_spec("update", "b", &one)?;
        let ack = h.registry_ack("b")?;
        for id in [51, 52] {
            if id == 52 {
                h.start()?;
            }
            h.wait_metrics(|body| body.contains(&ack), "narrowed selection", t)
                .await?;
            db.batch_execute(&format!(
                "INSERT INTO app.lines VALUES ({id}); INSERT INTO app.late VALUES ({id}); \
                 INSERT INTO app.orders VALUES ({id}, 'app_b-kept')"
            ))
            .await?;
            h.wait_rows("b", "app_b", id, t).await?;
            h.stop()?;
            for query in [lines, late] {
                let count = h.ch.query(query)?;
                anyhow::ensure!(
                    count.trim() == "1",
                    "deselected table received writes: {query}: {count}"
                );
            }
        }
        Ok(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn locked_registry_releases_control_and_recovers() -> Result<()> {
    use anyhow::ensure;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{sleep, timeout};

    if fx::tools::requirements_available() {
        let ports = fx::Ports::alloc();
        let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 }).await?;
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
        let removals = log
            .lines()
            .filter(|l| l.contains(r#"command="tenant-remove" tenant="a""#))
            .collect::<Vec<_>>();
        ensure!(removals.len() == 4, "{removals:?}");
        ensure!(
            removals[..3]
                .iter()
                .all(|line| line.contains(r#"outcome="rejected" diff="none""#))
        );
        ensure!(removals[3].contains(r#"outcome="ok" diff="remove""#));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_registry_manages_tenants_and_a_broken_tenant_stays_isolated() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 })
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

    // A tenant whose destination is unreachable fails alone
    let broken =
        spec_of("c", "app_c", h.ch_tcp).replace(&format!("port = {}", h.ch_tcp), "port = 1");
    h.ctl(
        &["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"],
        &broken,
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
    let a = connect(&h.source, "app_a").await.unwrap();
    a.batch_execute("INSERT INTO app.orders VALUES (51, 'app_a-beside-broken')")
        .await
        .unwrap();
    h.wait_rows("a", "app_a", 51, t).await.unwrap();

    // Rows edited straight in SQL take effect within a poll
    h.source
        .psql_one("UPDATE walshadow.tenant SET state = 'detached' WHERE id = 'a'")
        .unwrap();
    h.wait_phase("a", "detached", t).await.unwrap();
    a.batch_execute("INSERT INTO app.orders VALUES (52, 'app_a-after-detach')")
        .await
        .unwrap();
    h.wait_rows("a", "app_a", 51, Duration::from_secs(2))
        .await
        .unwrap();
    // Re-attaching resyncs every table, catching the row written meanwhile
    h.source
        .psql_one("UPDATE walshadow.tenant SET state = 'active' WHERE id = 'a'")
        .unwrap();
    h.wait_rows("a", "app_a", 52, t).await.unwrap();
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
    let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 })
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
    let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 1 })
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
        let log = h.stderr();
        let events = log
            .lines()
            .filter(|l| l.contains("walshadow::audit:"))
            .collect::<Vec<_>>();
        anyhow::ensure!(events.len() == 9, "{events:#?}");
        let sql = events
            .iter()
            .filter(|l| l.contains("command=\"registry-sync\""))
            .collect::<Vec<_>>();
        anyhow::ensure!(sql.len() == 2, "{sql:#?}");
        for (event, id, diff) in [
            (sql[0], "bad_host", "create"),
            (sql[1], "bad_host", "remove"),
        ] {
            anyhow::ensure!(
                event.contains(&format!(r#"tenant="{id}" outcome="ok" diff="{diff}""#))
            );
            anyhow::ensure!(!event.contains("uid="));
        }
        anyhow::ensure!(
            events
                .iter()
                .filter(|l| l.contains(r#"outcome="rejected""#))
                .count()
                == 2
        );
        anyhow::ensure!(
            events
                .iter()
                .any(|l| l.contains(r#"tenant="b" outcome="saved_error" diff="remove""#))
        );
        anyhow::ensure!(!events.iter().any(|l| l.contains("/run/secrets")
            || l.contains("proxy.example")
            || l.contains("DO_NOT_LOG")));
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

async fn ctl_behind_writer(
    h: &Harness,
    writer: tokio_postgres::Client,
    words: &[&str],
    spec: &str,
) -> Result<tokio_postgres::Client> {
    let commit = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let waiting = writer
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted \
                     AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
                    &[],
                )
                .await?;
            if waiting.get::<_, bool>(0) {
                break;
            }
            anyhow::ensure!(Instant::now() < deadline, "ctl never waited for writer");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        writer.batch_execute("COMMIT").await?;
        Ok::<_, anyhow::Error>(writer)
    });
    let reply = tokio::task::block_in_place(|| h.ctl(words, spec));
    let writer = commit.await??;
    reply?;
    Ok(writer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn audit_separates_committed_sql_edits_from_the_command_that_publishes_them() {
    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up_with(&ports, Registry::Sql { poll_secs: 3600 })
        .await
        .expect("harness");
    let result: Result<()> = async {
        let admin = connect(&h.source, "postgres").await?;
        let spec = spec_of("a", "app_a", h.ch_tcp);
        let secret = spec.replace("[ch]", "[ch]\npassword='CANARY_SQL'");
        let put = ["tenant", "add", "a", "--dbname", "app_a", "--spec", "-"];
        let detach = ["tenant", "detach", "a"];
        h.ctl(&put, &spec)?;
        let t = Duration::from_secs(120);
        h.advance_after_priming("a", t).await?;
        h.wait_rows("a", "app_a", 50, t).await?;
        admin.batch_execute("BEGIN").await?;
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1 WHERE id = 'a'",
                &[&secret],
            )
            .await?;
        let admin = ctl_behind_writer(&h, admin, &detach, "").await?;

        let b = spec_of("b", "app_b", h.ch_tcp);
        admin.batch_execute("BEGIN").await?;
        admin
            .execute(
                "INSERT INTO walshadow.tenant (id, dbname, spec, state) \
                 VALUES ('b', 'app_b', $1, 'detached')",
                &[&b],
            )
            .await?;
        let admin = ctl_behind_writer(
            &h,
            admin,
            &["tenant", "add", "b", "--dbname", "app_b", "--spec", "-"],
            &format!("state='detached'\n{b}"),
        )
        .await?;

        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1 WHERE id = 'a'",
                &[&spec],
            )
            .await?;
        h.ctl(
            &put,
            &format!("state='detached'\nmax_lag_bytes=1000\n{spec}"),
        )?;
        let prior = h.registry_ack("a")?;
        let independent = h.registry_ack("b")?;
        h.wait_metrics(
            |m| m.contains(&prior) && m.contains(&independent),
            "both detached revisions",
            t,
        )
        .await?;
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1, state = 'active' WHERE id = 'a'",
                &[&format!("max_lag_bytes=1000\n{secret}")],
            )
            .await?;
        let blocked = h.frag_dir.join("70-registry.toml.tmp");
        fs::create_dir(&blocked)?;
        let failed = h.ctl(&detach, "").err().context("mirror write succeeded")?;
        anyhow::ensure!(failed.to_string().contains("saved in SQL"), "{failed}");
        anyhow::ensure!(h.stderr().matches(r#"command="registry-sync""#).count() == 3);
        let metrics = fx::http_get(h.metrics_addr, "/metrics")?;
        anyhow::ensure!(!metrics.contains(&prior), "published a stale revision after a failed mirror write");
        anyhow::ensure!(metrics.contains(&independent), "lost an unrelated revision");
        fs::remove_dir(blocked)?;
        h.ctl(&detach, "")?;
        h.ctl(&detach, "")?;
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1 WHERE id = 'a'",
                &[&format!("max_lag_bytes=1000\n{spec}")],
            )
            .await?;
        admin
            .execute(
                "UPDATE walshadow.tenant SET spec = $1 WHERE id = 'b'",
                &[&format!("max_lag_bytes=500\n{b}")],
            )
            .await?;
        let permissions = fs::metadata(&h.frag_dir)?.permissions();
        fs::set_permissions(&h.frag_dir, fs::Permissions::from_mode(0o300))?;
        let saved = h.ctl(&put, &format!("state='detached'\nmax_lag_bytes=2000\n{spec}"));
        admin
            .execute("UPDATE walshadow.tenant SET spec = $1 WHERE id = 'b'", &[&b])
            .await?;
        let superseded = h.ctl(&detach, "");
        let retry = h.ctl(&detach, "");
        fs::set_permissions(&h.frag_dir, permissions)?;
        for reply in [saved, superseded, retry] {
            let failure = reply.err().context("unsynced mirror reported success")?;
            anyhow::ensure!(failure.to_string().contains("saved in SQL"), "{failure}");
        }
        anyhow::ensure!(h.stderr().matches(r#"command="registry-sync""#).count() == 4);
        h.ctl(&detach, "")?;
        for state in ["active", "detached"] {
            admin
                .execute(
                    "UPDATE walshadow.tenant SET state = $1, spec = 'invalid = [CANARY' WHERE id = 'b'",
                    &[&state],
                )
                .await?;
            h.ctl(
                &["tenant", "add", "b", "--dbname", "app_b", "--spec", "-"],
                &format!("state='{state}'\n{b}"),
            )?;
        }
        admin
            .batch_execute(
                "CREATE FUNCTION refuse_attach() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN RAISE EXCEPTION 'CANARY_COMMIT'; END $$; \
                 CREATE CONSTRAINT TRIGGER refuse_attach AFTER UPDATE ON walshadow.tenant \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.state = 'active') \
                 EXECUTE FUNCTION refuse_attach()",
            )
            .await?;
        let refused = h
            .ctl(&["tenant", "attach", "a"], "")
            .err()
            .context("commit succeeded")?;
        anyhow::ensure!(
            refused.to_string().contains("SQLSTATE P0001")
                && !refused.to_string().contains("CANARY_COMMIT")
                && !refused.to_string().contains("saved in SQL"),
            "{refused}"
        );
        anyhow::ensure!(
            h.source
                .psql_one("SELECT state FROM walshadow.tenant WHERE id = 'a'")?
                == "detached"
        );
        admin
            .batch_execute("UPDATE walshadow.tenant SET spec = 'invalid = [CANARY' WHERE id = 'b'")
            .await?;
        anyhow::ensure!(h.ctl(&["tenant", "detach", "b"], "").is_err());
        h.ctl(&["tenant", "remove", "b"], "")?;
        anyhow::ensure!(h.ctl(&["tenant", "remove", "b"], "").is_err());
        h.stop()?;

        let log = h.stderr();
        let events = log
            .lines()
            .filter(|l| l.contains("walshadow::audit:"))
            .collect::<Vec<_>>();
        let expected = [
            ("tenant-put", "a", "ok", "create"),
            ("registry-sync", "a", "ok", "~ch"),
            ("tenant-state", "a", "ok", "+state"),
            ("registry-sync", "b", "ok", "create"),
            ("tenant-put", "b", "ok", "none"),
            ("registry-sync", "a", "ok", "~ch"),
            ("tenant-put", "a", "ok", "+max_lag_bytes"),
            ("tenant-state", "a", "saved_error", "+state"),
            ("registry-sync", "a", "ok", "~ch"),
            ("tenant-state", "a", "ok", "none"),
            ("tenant-state", "a", "ok", "none"),
            ("tenant-put", "a", "saved_error", "~max_lag_bytes"),
            ("tenant-state", "a", "saved_error", "none"),
            ("tenant-state", "a", "saved_error", "none"),
            ("registry-sync", "a", "ok", "~ch"),
            ("tenant-state", "a", "ok", "none"),
            ("registry-sync", "b", "ok", "-state"),
            ("tenant-put", "b", "ok", "~other"),
            ("registry-sync", "b", "ok", "+state"),
            ("tenant-put", "b", "ok", "~other"),
            ("tenant-state", "a", "rejected", "none"),
            ("tenant-state", "b", "rejected", "none"),
            ("tenant-remove", "b", "ok", "remove"),
            ("tenant-remove", "b", "rejected", "none"),
        ];
        anyhow::ensure!(events.len() == expected.len(), "{events:#?}");
        for (event, (cmd, id, outcome, diff)) in events.iter().zip(expected) {
            let fields =
                format!(r#"command="{cmd}" tenant="{id}" outcome="{outcome}" diff="{diff}""#);
            anyhow::ensure!(event.contains(&fields), "{event}");
            anyhow::ensure!(!event.contains("CANARY") && !event.contains("password"));
            for field in ["uid=", "gid=", "pid="] {
                anyhow::ensure!(event.contains(field) == (cmd != "registry-sync"), "{event}");
            }
        }
        Ok(())
    }
    .await;
    result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn audit_records_each_control_mutation_once_without_request_data() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    if !fx::tools::requirements_available() {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up(&ports).await.expect("harness");
    let result: Result<()> = async {
        h.ctl(&["tenant", "list"], "")?;
        h.ctl(&["tenant", "show", "a"], "")?;
        h.ctl(&["reload"], "")?;
        let body = "[tenants]\nstall_timeout_secs=121";
        h.ctl(&["apply"], body)?;
        h.ctl(&["apply"], body)?;
        h.ctl(&["unset"], "tenants = ''")?;
        h.ctl(&["--tenant", "a", "add", "app", "orders"], "")?;
        let detached = format!(
            "state='detached'\n{}",
            spec_of("c", "app_c", h.ch_tcp).replace(
                "[ch]",
                "[ch]\npassword='postgresql://test:CANARY@invalid/db'"
            )
        );
        let add = ["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"];
        h.ctl(&add, &detached)?;
        h.ctl(&["tenant", "detach", "c"], "")?;
        let path = h.frag_dir.join("60-tenant-c.toml");
        let before = fs::read(&path)?;
        let permissions = h.frag_dir.metadata()?.permissions();
        fs::set_permissions(&h.frag_dir, fs::Permissions::from_mode(0o555))?;
        let refused = h.ctl(&["tenant", "remove", "c"], "");
        fs::set_permissions(&h.frag_dir, permissions)?;
        anyhow::ensure!(fs::read(&path)? == before);
        let refused = refused
            .err()
            .context("reported removal of a readable fragment")?;
        anyhow::ensure!(
            refused
                .to_string()
                .contains(&format!("remove {}", path.display()))
        );
        h.ctl(&["tenant", "remove", "c"], "")?;
        anyhow::ensure!(!path.exists());
        anyhow::ensure!(h.ctl(&add, "CANARY_KEY='CANARY_VALUE'").is_err());
        let mut socket = tokio::net::UnixStream::connect(&h.control_socket).await?;
        socket.write_all(b"apply\ninvalid = [CANARY_ERROR").await?;
        socket.shutdown().await?;
        let mut reply = String::new();
        socket.read_to_string(&mut reply).await?;
        anyhow::ensure!(reply.starts_with("ERR"));
        h.stop()?;

        let log = h.stderr();
        let events = log
            .lines()
            .filter(|l| l.contains("walshadow::audit:"))
            .collect::<Vec<_>>();
        let expected = [
            r#"command="reload" outcome="ok" diff="none""#,
            r#"command="apply" outcome="ok" diff="+tenants""#,
            r#"command="apply" outcome="ok" diff="none""#,
            r#"command="unset" outcome="ok" diff="-tenants""#,
            r#"command="apply" tenant="a" outcome="ok" diff="+tenant""#,
            r#"command="tenant-put" tenant="c" outcome="ok" diff="create""#,
            r#"command="tenant-state" tenant="c" outcome="ok" diff="none""#,
            r#"command="tenant-remove" tenant="c" outcome="rejected" diff="none""#,
            r#"command="tenant-remove" tenant="c" outcome="ok" diff="remove""#,
            r#"command="tenant-put" tenant="c" outcome="rejected" diff="none""#,
            r#"command="apply" outcome="rejected" diff="none""#,
        ];
        anyhow::ensure!(events.len() == expected.len(), "{events:#?}");
        for (event, expected) in events.iter().zip(expected) {
            anyhow::ensure!(event.contains(expected), "{event}");
            anyhow::ensure!(
                event.contains("timestamp_ms=")
                    && event.contains("uid=")
                    && event.contains("gid=")
                    && event.contains("pid=")
            );
            anyhow::ensure!(
                !event.contains("CANARY")
                    && !event.contains("postgresql://")
                    && !event.contains("orders")
            );
        }
        anyhow::ensure!(
            events
                .last()
                .unwrap()
                .contains(&format!("pid={}", std::process::id()))
        );
        Ok(())
    }
    .await;
    result.unwrap_or_else(|e| panic!("{e:#}\n{}", tail(&h.stderr())));
}
