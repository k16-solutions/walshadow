#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "common/source_proxy.rs"]
mod source_proxy;

use std::fs;
use std::net::SocketAddr;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walrus::pg::wal::segment::SegmentName;
use walshadow::pg::parse_pg_lsn;
use walshadow::record::WAL_SEG_SIZE;
use walshadow::shadow::{Shadow, ShadowConfig};

use source_proxy::{Faults, SourceProxy};

struct Cluster(Shadow);

impl std::ops::Deref for Cluster {
    type Target = Shadow;

    fn deref(&self) -> &Shadow {
        &self.0
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.config().data_dir.join("postmaster.pid").exists() {
            let _ = self.stop();
        }
    }
}

#[test]
fn a_failed_setup_stops_the_cluster_before_removing_its_files() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir()?;
    let ctl = dir.path().join("pg_ctl");
    fs::write(
        &ctl,
        "#!/bin/sh\nfor action do :; done\ntest -f \"$2/postmaster.pid\" && echo \"$action\" > \"$2/../stopped\"\n",
    )?;
    fs::set_permissions(ctl, fs::Permissions::from_mode(0o700))?;
    let setup = || -> Result<()> {
        let data = tempfile::tempdir_in(dir.path())?;
        fs::write(data.path().join("postmaster.pid"), "")?;
        let mut config = ShadowConfig::new(data.path().to_owned(), dir.path().join("wal"));
        config.pg_bin_dir = Some(dir.path().to_owned());
        let _source = Cluster(Shadow::new(config));
        bail!("schema setup failed")
    };
    assert_eq!(setup().unwrap_err().to_string(), "schema setup failed");
    assert_eq!(fs::read_to_string(dir.path().join("stopped"))?, "stop\n");
    Ok(())
}

struct Harness {
    shadow: Cluster,
    source: Cluster,
    tmp: tempfile::TempDir,
    ch: fx::ChServer,
    child: Option<Child>,
    bin: String,
    args: Vec<String>,
    control_socket: PathBuf,
    frag_path: PathBuf,
    metrics_addr: SocketAddr,
    stderr_path: PathBuf,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stop_daemon();
    }
}

impl Harness {
    fn prepare(ports: &fx::Ports, archive: bool) -> Result<Self> {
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
        let source = Cluster(Shadow::new(scfg));
        source.initdb().context("initdb source")?;
        source.write_base_conf().context("source base conf")?;
        fx::append_source_conf(&source).context("append source conf")?;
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
        let backup_section = if archive {
            let dir = tmp.path().join("archive");
            fs::create_dir_all(dir.join("wal_005")).context("create archive dir")?;
            format!("\n[backup]\narchive = \"file://{}\"\n", dir.display())
        } else {
            String::new()
        };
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
                 ]\n\
                 {backup_section}",
                ports.ch_tcp,
            ),
        )
        .context("write base ch-config")?;
        let frag_dir = ch_config_path.with_extension("d");
        fs::create_dir_all(&frag_dir).context("create conf.d dir")?;
        let frag_path = frag_dir.join("50-api.toml");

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
            ch_config_path.to_str().unwrap(),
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
        let mut shadow = ShadowConfig::new(shadow_data, shadow_filter_dir);
        shadow.port = ports.shadow;
        shadow.socket_dir = shadow_sock;
        shadow.ctl_timeout = Duration::from_secs(60);
        Ok(Harness {
            shadow: Cluster(Shadow::new(shadow)),
            source,
            tmp,
            ch,
            child: None,
            bin,
            args,
            control_socket,
            frag_path,
            metrics_addr,
            stderr_path,
        })
    }

    async fn up(ports: &fx::Ports, archive: bool) -> Result<Self> {
        let mut h = Self::prepare(ports, archive)?;
        h.child =
            Some(spawn_daemon(&h.bin, &h.args, &h.stderr_path).context("spawn walshadow-stream")?);
        fx::wait_for_listen(h.metrics_addr, Duration::from_secs(60))
            .context("daemon metrics endpoint never came up")?;
        h.wait_ch(
            "SELECT email FROM demo.demo_users FINAL WHERE _is_deleted = 0 AND id = 1",
            "alice@seed",
            Duration::from_secs(30),
        )
        .await
        .context("seed row never reached CH")?;
        h.wait_ready(Duration::from_secs(60))
            .await
            .context("bootstrap never handed off to the pump")?;
        Ok(h)
    }

    fn ctl(&self, words: &[&str]) -> Result<String> {
        self.ctl_body(words, "")
    }

    fn ctl_body(&self, words: &[&str], body: &str) -> Result<String> {
        use std::io::Write;
        let mut child = Command::new(&self.bin)
            .arg("ctl")
            .arg("--socket")
            .arg(&self.control_socket)
            .args(words)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("spawn ctl")?;
        child
            .stdin
            .take()
            .context("ctl stdin")?
            .write_all(body.as_bytes())
            .context("write ctl body")?;
        let out = child.wait_with_output().context("ctl output")?;
        if !out.status.success() {
            bail!(
                "ctl {:?} failed: {}",
                words,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    fn status_field(&self, key: &str) -> Result<String> {
        let body = self.ctl(&["status"])?;
        let t: toml::Table = body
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

    fn rotated_credentials(&self) -> Result<PathBuf> {
        self.psql(&format!(
            "CREATE ROLE rotated LOGIN REPLICATION PASSWORD '{ROTATED_PASSWORD}'"
        ))?;
        let hba = self.source.config().data_dir.join("pg_hba.conf");
        let rest = fs::read_to_string(&hba)?;
        let rules = format!(
            "local all rotated scram-sha-256\nlocal replication rotated scram-sha-256\n{rest}"
        );
        fs::write(hba, rules)?;
        self.psql("SELECT pg_reload_conf()")?;
        let file = self.tmp.path().join("source.json");
        let json = format!(r#"{{"username":"rotated","password":"{ROTATED_PASSWORD}"}}"#);
        fs::write(&file, json)?;
        Ok(file)
    }

    fn check_source_roles(&self, accepted: &[&str]) -> Result<()> {
        let status = self.ctl(&["status"])?;
        let metrics = fx::http_get(self.metrics_addr, "/metrics")?;
        let log = self.daemon_log();
        for text in [&status, &metrics, &log] {
            ensure!(!text.contains(ROTATED_PASSWORD), "password leaked");
        }
        let parsed: toml::Table = status.parse()?;
        let role = parsed.get("source_replication_role");
        let samples: Vec<_> = metrics
            .lines()
            .filter(|line| line.starts_with("walshadow_source_replication_role_info{"))
            .collect();
        let events: Vec<_> = log
            .lines()
            .filter(|line| line.contains("source replication role active"))
            .collect();
        let expected = accepted.last().copied();
        let sample =
            expected.map(|r| format!(r#"walshadow_source_replication_role_info{{role="{r}"}} 1"#));
        let logged = events.len() == accepted.len()
            && events
                .iter()
                .zip(accepted)
                .all(|(line, r)| line.contains("INFO") && line.contains(&format!("role={r:?}")));
        ensure!(
            role == expected.map(toml::Value::from).as_ref()
                && samples.iter().copied().eq(sample.as_deref())
                && logged,
            "accepted {accepted:?}, status {role:?}, samples {samples:?}, events {events:?}"
        );
        Ok(())
    }

    async fn wait_metric(&self, name: &str, want: u64, timeout: Duration) -> Result<u64> {
        let deadline = Instant::now() + timeout;
        loop {
            let got = self.metric(name)?;
            if got >= want {
                return Ok(got);
            }
            if Instant::now() >= deadline {
                bail!("timeout: {name} stayed at {got}, want >= {want}");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    fn metric(&self, name: &str) -> Result<u64> {
        let body = fx::http_get(self.metrics_addr, "/metrics").context("metrics scrape")?;
        Ok(fx::parse_metric(&body, name).unwrap_or(0))
    }

    fn psql(&self, sql: &str) -> Result<String> {
        Ok(self.source.psql_one(sql)?)
    }

    fn promotion_target(&self) -> Result<Cluster> {
        self.promotion_target_named("target", TARGET_PORT)
    }

    fn promotion_target_named(&self, name: &str, port: u16) -> Result<Cluster> {
        let data_dir = self.tmp.path().join(format!("{name}-data"));
        let socket_dir = self.tmp.path().join(format!("{name}-sock"));
        let filtered = self.tmp.path().join(format!("{name}-filtered"));
        fs::create_dir_all(&socket_dir).context("create target socket dir")?;
        fs::create_dir_all(&filtered).context("create target filter dir")?;

        let src = self.source.config();
        let out = Command::new("pg_basebackup")
            .args([
                "-h",
                src.socket_dir.to_str().unwrap(),
                "-p",
                &src.port.to_string(),
                "-U",
                "postgres",
                "-D",
                data_dir.to_str().unwrap(),
                "-X",
                "stream",
                "-c",
                "fast",
                "--no-password",
            ])
            .output()
            .context("spawn pg_basebackup")?;
        if !out.status.success() {
            bail!("pg_basebackup: {}", String::from_utf8_lossy(&out.stderr));
        }
        {
            use std::io::Write as _;
            let conf = data_dir.join("postgresql.conf");
            let mut f = fs::OpenOptions::new()
                .append(true)
                .open(&conf)
                .context("open target postgresql.conf")?;
            writeln!(
                f,
                "\n# promotion target\n\
                 port = {port}\n\
                 unix_socket_directories = '{sock}'\n\
                 hot_standby = on\n\
                 primary_conninfo = 'host={src_sock} port={src_port} user=postgres \
                 application_name={name}'",
                port = port,
                sock = socket_dir.display(),
                src_sock = src.socket_dir.display(),
                src_port = src.port,
            )?;
        }

        let mut cfg = ShadowConfig::new(data_dir, filtered);
        cfg.port = port;
        cfg.socket_dir = socket_dir;
        cfg.ctl_timeout = Duration::from_secs(60);
        let target = Cluster(Shadow::new(cfg));
        target
            .write_standby_signal()
            .context("target standby.signal")?;
        target.start().context("start promotion target")?;
        Ok(target)
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.as_mut().map(|c| c.try_wait()), Some(Ok(None)))
    }

    async fn wait_ready(&mut self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if !self.alive() {
                bail!("daemon exited before the pump resumed");
            }
            if self.metric("walshadow_source_timeline").unwrap_or(0) > 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("pump never resumed within {timeout:?}");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn start_daemon(&mut self, ready: Duration) -> Result<()> {
        self.child =
            Some(spawn_daemon(&self.bin, &self.args, &self.stderr_path).context("respawn daemon")?);
        self.wait_ready(ready).await
    }

    async fn wait_log(&self, needle: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.daemon_log().contains(needle) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("timeout: {needle:?} never logged");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn stop_daemon(&mut self) {
        if let Some(mut c) = self.child.take()
            && !matches!(c.try_wait(), Ok(Some(_)))
        {
            fx::tools::stop_gracefully(&mut c);
        }
    }

    fn shadow_log(&self) -> String {
        fs::read_to_string(self.shadow.config().data_dir.join("startup.log")).unwrap_or_default()
    }

    fn daemon_log(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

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

    fn finish(&mut self, result: Result<()>) {
        self.stop_daemon();
        if let Err(e) = result {
            panic!("{e:#}\n--- daemon stderr ---\n{}", self.daemon_log());
        }
    }
}

fn spawn_daemon(bin: &str, args: &[String], stderr_path: &Path) -> Result<Child> {
    let stderr_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(stderr_path)
        .context("open daemon stderr")?;
    Command::new(bin)
        .args(args)
        .env("RUST_LOG", "warn,walshadow=info")
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file))
        .process_group(0)
        .spawn()
        .context("spawn daemon")
}

fn gated() -> bool {
    fx::tools::requirements_available()
}

const USER_EMAIL: &str =
    "SELECT argMax(email, _lsn) FROM demo.demo_users WHERE _is_deleted = 0 AND id = 1";

const SECOND_EMAIL: &str =
    "SELECT argMax(email, _lsn) FROM demo.demo_users WHERE _is_deleted = 0 AND id = 2";

const ROTATED_PASSWORD: &str = "fixture-rotation-password";

const TARGET_PORT: u16 = 5434;

const SIBLING_PORT: u16 = 5435;

fn controldata_checkpoint_lsn(data_dir: &Path) -> Result<u64> {
    let out = Command::new("pg_controldata")
        .args(["-D", data_dir.to_str().unwrap()])
        .env("LC_ALL", "C")
        .output()
        .context("spawn pg_controldata")?;
    if !out.status.success() {
        bail!("pg_controldata: {}", String::from_utf8_lossy(&out.stderr));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let raw = text
        .lines()
        .find_map(|l| l.strip_prefix("Latest checkpoint location:"))
        .context("no Latest checkpoint location in pg_controldata")?
        .trim();
    parse_pg_lsn(raw).with_context(|| format!("parse checkpoint location {raw:?}"))
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boot_redials_while_another_consumer_holds_the_slot() {
    if !gated() {
        return;
    }
    let mut h = Harness::up(&fx::Ports::alloc(), false)
        .await
        .expect("bring up harness");
    h.stop_daemon();
    h.stderr_path = h.tmp.path().join("restart.stderr.log");
    check_held_slot(h).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstrap_window_replacement_waits_for_the_slot_before_reporting_its_role() {
    if gated() {
        let h = Harness::prepare(&fx::Ports::alloc(), false).expect("prepare harness");
        check_held_slot(h).await;
    }
}

async fn check_held_slot(mut h: Harness) {
    let result = async {
        let credentials = h.rotated_credentials()?;
        let config = format!("[source]\ncredentials_file = {credentials:?}\n");
        fs::write(&h.frag_path, config)?;
        h.psql("SELECT pg_create_physical_replication_slot('held')")?;
        let head = parse_pg_lsn(&h.psql("SELECT pg_current_wal_lsn()")?)?;
        let cfg = fx::pg_cfg(&h.source, "slot-holder");
        let mut holder = walshadow::source_feed::SourceFeed::connect(&cfg).await?;
        holder
            .start_physical_replication(Some("held"), head, 1)
            .await?;
        h.args.extend(["--slot".into(), "held".into()]);
        h.start_daemon(Duration::from_secs(60)).await?;
        h.wait_log("is active for PID", Duration::from_secs(30))
            .await?;
        h.check_source_roles(&[])?;
        drop(holder);
        h.psql("UPDATE demo.users SET email = 'slot-freed@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "slot-freed@x", Duration::from_secs(30))
            .await?;
        h.check_source_roles(&["rotated"])?;
        ensure!(h.alive(), "daemon exited");
        Ok::<(), anyhow::Error>(())
    }
    .await;

    h.finish(result);
}
async fn pause_and_stop_writes(h: &Harness, target: &Shadow) -> Result<()> {
    ensure!(
        target.psql_one("SELECT pg_is_in_recovery()")? == "t",
        "promotion target is not a standby",
    );
    h.psql("UPDATE demo.users SET email = 'pre-switchover@x' WHERE id = 1")?;
    h.wait_ch(USER_EMAIL, "pre-switchover@x", Duration::from_secs(30))
        .await
        .context("pump never streamed a WAL-delivered row")?;

    h.ctl_body(&["apply"], "[stream]\npaused = true")?;
    ensure!(h.status_field("paused")? == "true");
    h.wait_metric(
        "walshadow_position_lsn{at=\"pause_consumed\"}",
        1,
        Duration::from_secs(15),
    )
    .await
    .context("pump did not publish a frozen pause frontier")?;

    h.psql("INSERT INTO demo.users VALUES (2, 'bob', 'below-fork@x')")?;
    h.psql("ALTER SYSTEM SET wal_sender_timeout = '1s'")?;
    h.psql("SELECT pg_reload_conf()")?;
    h.source.stop().context("stop source primary")?;

    let checkpoint = controldata_checkpoint_lsn(&h.source.config().data_dir)?;
    let replayed = target
        .wait_for_replay(checkpoint, Duration::from_secs(30))
        .context("target never replayed the shutdown checkpoint")?;
    let received = parse_pg_lsn(&target.psql_one("SELECT pg_last_wal_receive_lsn()")?)
        .context("target receive lsn")?;
    ensure!(
        received == replayed,
        "target received {received:X} but replayed {replayed:X}",
    );
    Ok(())
}

fn point_source_at(h: &Harness, socket_dir: &Path, port: u16) -> Result<()> {
    let host = socket_dir.display();
    h.ctl_body(
        &["apply"],
        &format!("[source]\nhost = \"{host}\"\nport = {port}"),
    )?;
    Ok(())
}

fn fork_switch_lsn(target: &Shadow, timeline: u32) -> Result<String> {
    let file = format!("pg_wal/{timeline:08X}.history");
    let lsn = target.psql_one(&format!(
        "SELECT split_part(pg_read_file('{file}'), E'\\t', 2)"
    ))?;
    parse_pg_lsn(&lsn).with_context(|| format!("switchpoint in {file}: {lsn:?}"))?;
    Ok(lsn)
}

fn promote(target: &Shadow) -> Result<()> {
    ensure!(
        target.psql_one("SELECT pg_promote(true, 60)")? == "t",
        "pg_promote",
    );
    ensure!(
        target.psql_one("SELECT pg_is_in_recovery()")? == "f",
        "target still in recovery after promote",
    );
    Ok(())
}

async fn verify_role_during_slot_repair(h: &Harness) -> Result<()> {
    h.wait_metric("walshadow_crossing_wedged", 1, Duration::from_secs(30))
        .await?;
    ensure!(h.status_field("crossing_blocked_on")? == "slot_missing");
    ensure!(h.metric("walshadow_timeline_switches_total")? == 0);
    ensure!(h.status_field("floor_timeline")? == "1");
    h.check_source_roles(&["postgres"])?;
    h.ctl_body(&["apply"], "[source]\nslot = ''")?;
    h.ctl_body(&["apply"], "[stream]\npaused = true")?;
    h.wait_log("pause clears the parked crossing", Duration::from_secs(30))
        .await?;
    h.ctl_body(&["apply"], "[stream]\npaused = false")?;
    h.wait_metric(
        "walshadow_timeline_switches_total",
        1,
        Duration::from_secs(60),
    )
    .await?;
    h.check_source_roles(&["postgres", "rotated"])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_publishes_role_after_slot_repair() {
    if !gated() {
        return;
    }
    let mut h = Harness::up(&fx::Ports::alloc(), false)
        .await
        .expect("bring up harness");
    let mut target = None;
    let result = async {
        let credentials = h.tmp.path().join("source.json");
        h.psql("CREATE ROLE rotated LOGIN REPLICATION")?;
        h.psql("SELECT pg_create_physical_replication_slot('before_promotion', true)")?;
        fs::write(&credentials, r#"{"username":"postgres","password":""}"#)?;
        h.ctl_body(
            &["apply"],
            &format!("[source]\ncredentials_file = {credentials:?}\nslot = 'before_promotion'"),
        )?;
        h.wait_metric(
            "walshadow_source_endpoint_swaps_total",
            1,
            Duration::from_secs(30),
        )
        .await?;
        let promoted = target.insert(h.promotion_target()?);
        h.psql("UPDATE demo.users SET email = 'pre-switchover@x' WHERE id = 1")?;
        h.psql("INSERT INTO demo.users VALUES (2, 'bob', 'below-fork@x')")?;
        h.wait_ch(SECOND_EMAIL, "below-fork@x", Duration::from_secs(60))
            .await
            .context("row sent through WAL never reached ClickHouse")?;

        h.source.stop().context("stop source primary")?;
        let checkpoint = controldata_checkpoint_lsn(&h.source.config().data_dir)?;
        promoted
            .wait_for_replay(checkpoint + 1, Duration::from_secs(30))
            .context("target never replayed the shutdown checkpoint")?;
        promote(promoted)?;
        let next = credentials.with_extension("next");
        fs::write(&next, r#"{"username":"rotated","password":""}"#)?;
        fs::rename(next, credentials)?;
        take_over_source_address(&h, promoted)?;
        verify_role_during_slot_repair(&h).await?;
        ensure!(
            h.daemon_log()
                .lines()
                .any(|line| line.contains("source reconnected")
                    && line.contains("resume_point=AtSwitchpoint")),
            "reconnect did not reach branch end:\n{}",
            h.daemon_log(),
        );
        ensure!(
            !h.daemon_log().contains("sits past the fork"),
            "reconnect rejected branch end:\n{}",
            h.daemon_log(),
        );
        promoted.psql_one("UPDATE demo.users SET email = 'after-promote@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "after-promote@x", Duration::from_secs(60))
            .await
            .context("write after promotion never reached ClickHouse")?;
        ensure!(
            h.metric("walshadow_source_timeline")? == 2,
            "still reading previous timeline"
        );
        let log = h.shadow_log();
        ensure!(
            !log.contains("PANIC"),
            "shadow log contains a PANIC:\n{log}"
        );
        ensure!(h.alive(), "daemon exited while switching timelines");
        Ok::<(), anyhow::Error>(())
    }
    .await;

    h.finish(result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crossing_redials_when_ending_the_historic_stream_fails() {
    if !gated() {
        return;
    }
    let mut h = Harness::up(&fx::Ports::alloc(), false)
        .await
        .expect("bring up harness");
    h.source
        .apply_schema_dump("CREATE ROLE rotated LOGIN REPLICATION;")
        .expect("create replacement replication role");
    let target = h.promotion_target().expect("build promotion target");
    let standby = h
        .promotion_target_named("sibling", SIBLING_PORT)
        .expect("build a standby left unpromoted");
    let proxy = SourceProxy::spawn(
        &h.tmp.path().join("target-proxy"),
        TARGET_PORT,
        &target.config().socket_dir,
    );

    let result = async {
        pause_and_stop_writes(&h, &target).await?;
        let credentials = h.tmp.path().join("source.json");
        fs::write(&credentials, r#"{"username":"postgres","password":""}"#)?;
        h.ctl_body(
            &["apply"],
            &format!(
                "[source]\nhost = {:?}\nport = {TARGET_PORT}\ncredentials_file = {credentials:?}",
                proxy.dir
            ),
        )?;
        h.wait_metric(
            "walshadow_source_endpoint_swaps_total",
            1,
            Duration::from_secs(30),
        )
        .await
        .context("pump never swapped onto the proxied target")?;
        let next = credentials.with_extension("next");
        fs::write(&next, r#"{"username":"rotated","password":""}"#)?;
        fs::rename(next, credentials)?;
        promote(&target)?;
        proxy.arm(|f| f.drop_client_copy_done = 1);
        proxy.reroute(&standby.config().socket_dir, SIBLING_PORT);
        h.ctl_body(&["apply"], "[stream]\npaused = false")?;
        h.wait_metric("walshadow_crossing_wedged", 1, Duration::from_secs(60))
            .await
            .context("probe against the unpromoted standby never parked")?;
        ensure!(
            proxy.pending() == Faults::default(),
            "{:?} never fired",
            proxy.pending()
        );
        ensure!(
            h.daemon_log()
                .contains("ending the historic stream failed — reconnecting to cross"),
            "crossing never saw the CopyDone answer fail",
        );
        let blocked = h.status_field("crossing_blocked_on")?;
        ensure!(
            blocked == "timeline_not_descendant",
            "parked crossing read as {blocked:?}"
        );
        h.check_source_roles(&["postgres"])?;
        proxy.reroute(&target.config().socket_dir, TARGET_PORT);
        h.ctl_body(&["apply"], "[stream]\npaused = true")?;
        h.wait_log("pause clears the parked crossing", Duration::from_secs(30))
            .await?;
        h.ctl_body(&["apply"], "[stream]\npaused = false")?;
        h.wait_metric(
            "walshadow_timeline_switches_total",
            1,
            Duration::from_secs(60),
        )
        .await
        .context("re-proved crossing never ran")?;
        h.check_source_roles(&["postgres", "rotated"])?;
        h.wait_ch(SECOND_EMAIL, "below-fork@x", Duration::from_secs(60))
            .await
            .context("row committed below the fork never reached CH")?;
        target.psql_one("UPDATE demo.users SET email = 'after-promote@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "after-promote@x", Duration::from_secs(60))
            .await
            .context("write on the descendant timeline never reached CH")?;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    h.finish(result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repoint_at_the_switchpoint_crosses_from_the_swap() {
    check_repoint_at_switchpoint(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn archived_fork_keeps_the_previous_role_until_live_redial() {
    check_repoint_at_switchpoint(true).await;
}

async fn check_repoint_at_switchpoint(archive: bool) {
    if !gated() {
        return;
    }
    let mut h = Harness::up(&fx::Ports::alloc(), archive)
        .await
        .expect("bring up harness");
    let credentials = h.rotated_credentials().expect("prepare rotated login");
    let target = h.promotion_target().expect("build promotion target");
    let source_port = h.source.config().port;
    let proxy = SourceProxy::spawn(
        &h.tmp.path().join("source-proxy"),
        source_port,
        &h.source.config().socket_dir,
    );

    let result = async {
        point_source_at(&h, &proxy.dir, source_port)?;
        h.wait_metric(
            "walshadow_source_endpoint_swaps_total",
            1,
            Duration::from_secs(30),
        )
        .await
        .context("pump never swapped onto the proxied primary")?;
        proxy.arm(|f| f.hold_shutdown = 1);
        h.psql("INSERT INTO demo.users VALUES (2, 'bob', 'below-fork@x')")?;
        h.wait_ch(SECOND_EMAIL, "below-fork@x", Duration::from_secs(60))
            .await
            .context("row sent through WAL never reached ClickHouse")?;
        h.source.stop().context("stop source primary")?;
        ensure!(
            proxy.pending() == Faults::default(),
            "walsender never shut down"
        );
        let checkpoint = controldata_checkpoint_lsn(&h.source.config().data_dir)?;
        target
            .wait_for_replay(checkpoint + 1, Duration::from_secs(30))
            .context("target never replayed the shutdown checkpoint")?;
        promote(&target)?;
        let withheld = if archive {
            let wal = h.tmp.path().join("archive/wal_005");
            let pg_wal = target.config().data_dir.join("pg_wal");
            let fork = parse_pg_lsn(&fork_switch_lsn(&target, 2)?)?;
            let segment = SegmentName::from_lsn(2, fork, WAL_SEG_SIZE);
            let next = segment.start_lsn(WAL_SEG_SIZE) + WAL_SEG_SIZE;
            target.psql_one("UPDATE demo.users SET email = 'from-archive@x' WHERE id = 1")?;
            target.psql_one("SELECT pg_switch_wal()")?;
            fs::copy(pg_wal.join(segment.format()), wal.join(segment.format()))?;
            target.psql_one("CHECKPOINT")?;
            let reserve = "SELECT lsn FROM pg_create_physical_replication_slot('before_promotion', true)";
            let retained = parse_pg_lsn(&target.psql_one(reserve)?)?;
            ensure!(retained > next, "slot must reject the first redial");
            target.psql_one("SELECT pg_switch_wal()")?;
            let name = SegmentName::from_lsn(2, next, WAL_SEG_SIZE).format();
            let pending = h.tmp.path().join(&name);
            fs::copy(pg_wal.join(&name), &pending)?;
            Some((pending, wal.join(name)))
        } else {
            None
        };
        h.ctl_body(
            &["apply"],
            &format!(
                "[source]\nhost = {:?}\nport = {TARGET_PORT}\ncredentials_file = {credentials:?}\nslot = 'before_promotion'",
                target.config().socket_dir
            ),
        )?;
        if withheld.is_none() {
            verify_role_during_slot_repair(&h).await?;
        }
        h.wait_metric(
            "walshadow_timeline_switches_total",
            1,
            Duration::from_secs(60),
        )
        .await
        .context("swap at the switchpoint never crossed")?;
        let log = h.daemon_log();
        ensure!(
            log.lines()
                .any(|l| l.contains("source feed swapped")
                    && l.contains("resume_point=AtSwitchpoint")),
            "swap did not land on the switchpoint",
        );
        ensure!(
            !log.contains("source reconnected"),
            "pump noticed the primary go and redialed",
        );
        if let Some((pending, ready)) = withheld {
            ensure!(log.contains("crossing source timeline through archive"));
            h.wait_log("source cannot serve the resume point", Duration::from_secs(30))
                .await?;
            h.wait_ch(USER_EMAIL, "from-archive@x", Duration::from_secs(30))
                .await?;
            h.check_source_roles(&["postgres"])?;
            fs::rename(pending, ready)?;
            h.wait_log("source reconnected", Duration::from_secs(30)).await?;
        }
        target.psql_one("UPDATE demo.users SET email = 'after-promote@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "after-promote@x", Duration::from_secs(60))
            .await
            .context("write on the descendant timeline never reached CH")?;
        h.check_source_roles(&["postgres", "rotated"])?;
        ensure!(h.alive(), "daemon exited crossing from the swap");
        Ok::<(), anyhow::Error>(())
    }
    .await;

    h.finish(result);
}

fn take_over_source_address(h: &Harness, target: &mut Cluster) -> Result<()> {
    use std::io::Write as _;
    target.stop().context("stop target before it moves")?;
    let src = h.source.config();
    let data_dir = target.config().data_dir.clone();
    {
        let conf = data_dir.join("postgresql.conf");
        let mut f = fs::OpenOptions::new().append(true).open(&conf)?;
        writeln!(
            f,
            "\n# stable endpoint: the address the old primary answered on\n\
             port = {port}\n\
             unix_socket_directories = '{sock}'",
            port = src.port,
            sock = src.socket_dir.display(),
        )?;
    }
    let mut cfg = ShadowConfig::new(data_dir, target.config().filter_out_dir.clone());
    cfg.port = src.port;
    cfg.socket_dir = src.socket_dir.clone();
    cfg.ctl_timeout = Duration::from_secs(60);
    target.0 = Shadow::new(cfg);
    target.start().context("start target at the source address")
}
