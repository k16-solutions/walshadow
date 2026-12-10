//! k16 fork: `[source] credentials_file` rotated underneath a running daemon,
//! against real PostgreSQL and ClickHouse. See FORK.md
//!
//! The harness is a trimmed copy of `control_plane_e2e.rs`'s, so this file
//! never edits an upstream test file.
//!
//! Skipped silently when `initdb`, `pg_basebackup`, or `clickhouse` is
//! absent. Linux only because tests use Unix sockets and POSIX data dirs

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

/// Two login roles a rotation alternates between, as on PlanetScale, with
/// their passwords. Names no other harness string contains, so a log or
/// `ctl show` search for them is exact
const ROTATION_ROLES: [(&str, &str); 2] = [
    ("rot_role_a", "rot-pw-a-4c1d"),
    ("rot_role_b", "rot-pw-b-93fe"),
];

const USER_EMAIL: &str =
    "SELECT argMax(email, _lsn) FROM demo.demo_users WHERE _is_deleted = 0 AND id = 1";

/// Roles of the walsenders streaming to the daemon
const WALSENDER_ROLES: &str = "SELECT coalesce(string_agg(usename::text, ',' \
     ORDER BY usename::text), '') FROM pg_stat_replication";

/// Daemon authenticating to its source as [`ROTATION_ROLES`]`[0]` from a
/// credentials file, under scram, so a drill can rotate the file underneath
/// it. `--user postgres` stays on the command line, as a deployment's flag
/// defaults would
struct Harness {
    _tmp: tempfile::TempDir,
    source: Shadow,
    ch: fx::ChServer,
    child: Option<Child>,
    bin: String,
    control_socket: PathBuf,
    metrics_addr: SocketAddr,
    stderr_path: PathBuf,
    shadow_data: PathBuf,
    shadow_sock: PathBuf,
    shadow_filter_dir: PathBuf,
    shadow_port: u16,
    credentials: PathBuf,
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
        // First match wins: the rotation roles need their password, the
        // harness's own `postgres` sessions stay on trust
        let roles = ROTATION_ROLES.map(|(role, _)| role).join(",");
        let hba = source.config().data_dir.join("pg_hba.conf");
        let rest = fs::read_to_string(&hba).context("read source pg_hba")?;
        fs::write(
            &hba,
            format!(
                "local all {roles} scram-sha-256\n\
                 local replication {roles} scram-sha-256\n{rest}"
            ),
        )
        .context("write source pg_hba")?;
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
        for (role, password) in ROTATION_ROLES {
            source
                .apply_schema_dump(&format!(
                    "CREATE ROLE {role} LOGIN SUPERUSER REPLICATION PASSWORD '{password}';\n"
                ))
                .with_context(|| format!("create role {role}"))?;
        }
        let secrets = tmp.path().join("secrets");
        fs::create_dir_all(&secrets).context("create secrets dir")?;
        let credentials = secrets.join("source.json");
        let (role, password) = ROTATION_ROLES[0];
        write_credentials(&credentials, role, password)?;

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
                 [source]\n\
                 credentials_file = {:?}\n\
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
                credentials.display().to_string(),
            ),
        )
        .context("write base ch-config")?;
        fs::create_dir_all(ch_config_path.with_extension("d")).context("create conf.d dir")?;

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
        let child = spawn_daemon(&bin, &args, &stderr_path).context("spawn walshadow-stream")?;

        let mut h = Harness {
            _tmp: tmp,
            source,
            ch,
            child: Some(child),
            bin,
            control_socket,
            metrics_addr,
            stderr_path,
            shadow_data,
            shadow_sock,
            shadow_filter_dir,
            shadow_port: ports.shadow,
            credentials,
        };

        fx::wait_for_listen(h.metrics_addr, Duration::from_secs(60))
            .context("daemon metrics endpoint never came up")?;
        h.wait_ch(USER_EMAIL, "alice@seed", Duration::from_secs(30))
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

    /// One counter/gauge off the daemon's `/metrics`; 0 when absent
    fn metric(&self, name: &str) -> Result<u64> {
        let body = fx::http_get(self.metrics_addr, "/metrics").context("metrics scrape")?;
        Ok(fx::parse_metric(&body, name).unwrap_or(0))
    }

    fn psql(&self, sql: &str) -> Result<String> {
        Ok(self.source.psql_one(sql)?)
    }

    fn ch_get(&self, sql: &str) -> Result<String> {
        self.ch.query(sql)
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.as_mut().map(|c| c.try_wait()), Some(Ok(None)))
    }

    /// `walshadow_source_timeline` is only published from inside the pump
    /// loop, so it proves bootstrap handed off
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

    fn daemon_log(&self) -> String {
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
    }

    async fn wait_ch(&self, sql: &str, want: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let last = self.ch_get(sql).unwrap_or_else(|_| "<query failed>".into());
            if last == want {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("timeout: want {want:?}, last {last:?} for `{sql}`");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn wait_walsenders(&self, want: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let last = self.psql(WALSENDER_ROLES)?;
            if last == want {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("walsenders stream as {last:?}, want {want:?}");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Stop the daemon, its shadow and the source, then return the daemon's
    /// stderr for the caller to fold into a panic on failure
    fn teardown(mut self) -> String {
        if let Some(mut c) = self.child.take() {
            fx::tools::stop_gracefully(&mut c);
        }
        if self.shadow_data.join("postmaster.pid").exists() {
            let mut cfg =
                ShadowConfig::new(self.shadow_data.clone(), self.shadow_filter_dir.clone());
            cfg.port = self.shadow_port;
            cfg.socket_dir = self.shadow_sock.clone();
            cfg.ctl_timeout = Duration::from_secs(60);
            let _ = Shadow::new(cfg).stop();
        }
        let _ = self.source.stop();
        fs::read_to_string(&self.stderr_path).unwrap_or_default()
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

/// Replace the file whole, as a projected Secret volume's symlink swap does:
/// a reader sees the old secret or the new one, never half of each
fn write_credentials(path: &Path, role: &str, password: &str) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    fs::write(
        &tmp,
        format!(r#"{{"engine":"postgres","username":"{role}","password":"{password}"}}"#),
    )
    .context("write source credentials")?;
    fs::rename(&tmp, path).context("swap in source credentials")
}

/// Rotating `[source] credentials_file` underneath the daemon, the way a
/// two-role rotation does: open connections keep the role they authenticated
/// as, every connection after reads the file's new role, and the pump keeps
/// its feed because `[source]` itself never changed
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rotation_reaches_the_next_connection_without_swapping_the_feed() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut h = Harness::up(&fx::Ports::alloc())
        .await
        .expect("bring up harness");

    let result = async {
        let [(role_a, _), (role_b, password_b)] = ROTATION_ROLES;
        // Boot read the file: BASE_BACKUP and the stream both
        h.wait_walsenders(role_a, Duration::from_secs(10))
            .await
            .context("boot streams from the file's role")?;

        // New role into the file, then the old role's password retired: from
        // here a dial with the old login fails
        write_credentials(&h.credentials, role_b, password_b)?;
        h.psql(&format!("ALTER ROLE {role_a} PASSWORD 'retired'"))?;
        h.psql("UPDATE demo.users SET email = 'rotated@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "rotated@x", Duration::from_secs(30))
            .await
            .context("the open stream stalled on the rotation")?;
        ensure!(
            h.psql(WALSENDER_ROLES)? == role_a,
            "the open stream keeps the role it started with"
        );

        let shown = h.ctl(&["show"])?;
        ensure!(
            shown.contains(&format!(
                "credentials_file = {:?}",
                h.credentials.display().to_string()
            )),
            "show names the file: {shown}"
        );
        ensure!(
            !shown.contains("user ="),
            "the CLI's --user yields to the file: {shown}"
        );
        for (role, password) in ROTATION_ROLES {
            ensure!(
                !shown.contains(role) && !shown.contains(password),
                "show leaks the file's contents: {shown}"
            );
        }

        // Lose the stream: the redial reads the file again
        h.psql("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_replication")?;
        h.wait_walsenders(role_b, Duration::from_secs(60))
            .await
            .context("redial after the rotation")?;
        h.psql("UPDATE demo.users SET email = 'redialed@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "redialed@x", Duration::from_secs(60))
            .await
            .context("no rows after the redial")?;

        // A COPY initial load opens its own session, which only the new
        // role can now authenticate
        h.psql(
            "CREATE TABLE demo.gizmos (id bigint PRIMARY KEY, label text);\
             ALTER TABLE demo.gizmos REPLICA IDENTITY FULL;\
             INSERT INTO demo.gizmos VALUES (1, 'alpha');",
        )?;
        h.ctl_body(
            &["apply"],
            "[table.demo.gizmos]\nreplicate = true\ninitial_load = \"copy\"",
        )?;
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            h.psql("UPDATE demo.users SET email = 'tick@x' WHERE id = 1")?;
            let copied = h
                .ch_get(
                    "SELECT argMax(label, _lsn) FROM demo.demo_gizmos \
                     WHERE _is_deleted = 0 AND id = 1",
                )
                .unwrap_or_default();
            if copied == "alpha" {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "COPY initial load never landed the pre-opt-in row"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }

        // `ctl apply` refuses a second login beside the file
        let refused = h.ctl_body(&["apply"], "[source]\nuser = \"repl\"");
        ensure!(
            refused
                .as_ref()
                .is_err_and(|e| e.to_string().contains("credentials_file")),
            "apply of [source] user beside the file: {refused:?}"
        );

        ensure!(
            h.metric("walshadow_source_endpoint_swaps_total")? == 0,
            "a rotated secret swapped the feed"
        );
        let log = h.daemon_log();
        ensure!(
            !log.contains("source changed"),
            "a rotated secret read as a [source] change"
        );
        for (_, password) in ROTATION_ROLES {
            ensure!(!log.contains(password), "the daemon logged a password");
        }
        ensure!(h.alive(), "daemon exited across the rotation");
        Ok::<(), anyhow::Error>(())
    }
    .await;

    let stderr = h.teardown();
    if let Err(e) = result {
        panic!("{e:#}\n--- daemon stderr ---\n{stderr}");
    }
}
