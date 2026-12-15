//! k16 fork: `[source] credentials_file` rotated underneath a running daemon,
//! against real PostgreSQL and ClickHouse. See FORK.md

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walshadow::shadow::Shadow;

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
struct Harness<'a> {
    source: fx::StopOnDrop<'a>,
    ch: fx::ChServer,
    child: Child,
    run: &'a fx::DaemonRun,
    control_socket: PathBuf,
    credentials: PathBuf,
}

impl Drop for Harness<'_> {
    fn drop(&mut self) {
        fx::tools::stop_gracefully(&mut self.child);
        self.run.stop_shadow();
    }
}

impl<'a> Harness<'a> {
    async fn up(
        tmp: &'a tempfile::TempDir,
        source: &'a Shadow,
        run: &'a fx::DaemonRun,
        ports: &fx::Ports,
    ) -> Result<Self> {
        source.initdb().context("initdb source")?;
        source.write_base_conf().context("source base conf")?;
        fx::append_source_conf(source).context("append source conf")?;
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
        let stop_source = fx::StopOnDrop { sh: source };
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
                 [toast]\n\
                 mode = \"shadow\"\n\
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

        let control_socket = tmp.path().join("control.sock");
        let child = run.spawn(
            source,
            &ch_config_path,
            ports.walsender,
            &["--control-socket", control_socket.to_str().unwrap()],
        )?;
        let mut h = Harness {
            source: stop_source,
            ch,
            child,
            run,
            control_socket,
            credentials,
        };

        fx::wait_for_listen(run.metrics_addr, Duration::from_secs(60))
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
        let mut child = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-stream")?)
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
        let body = fx::http_get(self.run.metrics_addr, "/metrics").context("metrics scrape")?;
        Ok(fx::parse_metric(&body, name).unwrap_or(0))
    }

    fn check_identity(&self, expected: &str) -> Result<()> {
        let status = self.ctl(&["status"])?;
        let parsed: toml::Table = status.parse()?;
        ensure!(parsed["source_replication_role"].as_str() == Some(expected));
        let metrics = fx::http_get(self.run.metrics_addr, "/metrics")?;
        let sample = format!(r#"walshadow_source_replication_role_info{{role="{expected}"}} 1"#);
        ensure!(
            metrics
                .lines()
                .filter(|line| line.starts_with("walshadow_source_replication_role_info{"))
                .eq([sample.as_str()])
        );
        for (_, password) in ROTATION_ROLES {
            ensure!(!status.contains(password) && !metrics.contains(password));
        }
        for secret in [
            "source.json",
            "SQLSTATE 28P01",
            "postgres://",
            "postgresql://",
        ] {
            ensure!(!status.contains(secret) && !metrics.contains(secret));
        }
        Ok(())
    }

    fn psql(&self, sql: &str) -> Result<String> {
        Ok(self.source.sh.psql_one(sql)?)
    }

    fn ch_get(&self, sql: &str) -> Result<String> {
        self.ch.query(sql)
    }

    fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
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

#[tokio::test]
async fn setup_error_before_daemon_spawn_stops_the_source() -> Result<()> {
    if !fx::tools::pg_available() {
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let ports = fx::Ports::alloc();
    let source = fx::make_source(&tmp);
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics)?;
    fs::write(tmp.path().join("secrets"), "")?;
    let err = Harness::up(&tmp, &source, &run, &ports)
        .await
        .err()
        .context("expected a secrets directory error")?;
    ensure!(err.to_string() == "create secrets dir", "{err:#}");
    ensure!(!source.is_running()?, "source survived failed setup");
    Ok(())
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
    let tmp = tempfile::tempdir().unwrap();
    let ports = fx::Ports::alloc();
    let source = fx::make_source(&tmp);
    let run = fx::DaemonRun::prepare(tmp.path(), ports.metrics).unwrap();
    let result = async {
        let mut h = Harness::up(&tmp, &source, &run, &ports).await?;
        let [(role_a, password_a), (role_b, password_b)] = ROTATION_ROLES;
        // Boot read the file: BASE_BACKUP and the stream both
        h.wait_walsenders(role_a, Duration::from_secs(10))
            .await
            .context("boot streams from the file's role")?;
        h.check_identity(role_a)?;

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

        h.ctl(&["schemas"])?;
        h.check_identity(role_a)?;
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

        write_credentials(&h.credentials, role_a, password_a)?;
        let rejected = h
            .ctl(&["schemas"])
            .err()
            .context("retired login accepted")?
            .to_string();
        ensure!(
            rejected.contains("SQLSTATE 28P01")
                && rejected.contains(h.credentials.to_str().unwrap()),
            "failed login lost its SQLSTATE or credentials file"
        );
        ensure!(
            !rejected.contains(role_a) && !rejected.contains(password_a),
            "failed login disclosed the file's contents"
        );
        run.wait_for_log("horizon sampler failed", Duration::from_secs(10))?;
        write_credentials(&h.credentials, role_b, password_a)?;
        h.psql("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_replication")?;
        run.wait_for_log(
            "source cannot serve the resume point",
            Duration::from_secs(10),
        )?;
        h.check_identity(role_a)?;
        write_credentials(&h.credentials, role_b, password_b)?;
        h.wait_walsenders(role_b, Duration::from_secs(60))
            .await
            .context("redial after the rotation")?;
        h.psql("UPDATE demo.users SET email = 'redialed@x' WHERE id = 1")?;
        h.wait_ch(USER_EMAIL, "redialed@x", Duration::from_secs(60))
            .await
            .context("no rows after the redial")?;
        h.check_identity(role_b)?;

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
        let log = run.stderr();
        for failure in [
            "horizon sampler failed",
            "source cannot serve the resume point",
        ] {
            ensure!(
                log.lines().any(|line| line.contains(failure)
                    && line.contains("SQLSTATE 28P01")
                    && line.contains(h.credentials.to_str().unwrap())),
                "{failure} lost its SQLSTATE or credentials file"
            );
        }
        ensure!(
            !log.contains("source changed"),
            "a rotated secret read as a [source] change"
        );
        for (role, password) in ROTATION_ROLES {
            ensure!(!log.contains(password), "the daemon logged a password");
            let mut occurrences = log.lines().filter(|line| line.contains(role));
            let event = occurrences
                .next()
                .context("missing replication role change")?;
            ensure!(event.contains("source replication role active") && event.contains("INFO"));
            ensure!(occurrences.next().is_none(), "unexpected role disclosure");
        }
        ensure!(h.alive(), "daemon exited across the rotation");
        Ok::<_, anyhow::Error>(h.child.id())
    }
    .await;

    let pid = result.unwrap_or_else(|e| panic!("{e:#}\n--- daemon stderr ---\n{}", run.stderr()));
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert!(!source.is_running().unwrap());
    assert!(!run.shadow_data_dir.join("postmaster.pid").exists());
}
