mod identity;
pub mod scrape;

use rustls::{
    ServerConfig, ServerConnection, StreamOwned,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use uuid::Uuid;

pub const HANDLE: &str = "10000000-1111-4222-8333-444444444444";
pub const SENTINEL: &str = "synthetic-row-never-print";
pub use identity::ACTIVE;
pub type Reply = (u16, String);

pub fn page(rows: Value) -> Reply {
    let count = rows.as_array().unwrap().len();
    (
        200,
        json!({
            "statementHandle": HANDLE,
            "resultSetMetaData": {"numRows": count, "partitionInfo": [{"rowCount": count}]},
            "data": rows
        })
        .to_string(),
    )
}

fn command(program: &str, root: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.current_dir(root)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("TMPDIR", root)
        .env("HOME", root)
        .env("LC_ALL", "C")
        .env("PGPASSFILE", "/dev/null");
    cmd
}

fn run(root: &Path, program: &str, args: &[&str]) -> String {
    let out = command(program, root).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{program} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn certificates(root: &Path) -> Arc<ServerConfig> {
    run(
        root,
        "openssl",
        &[
            "req",
            "-new",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=synthetic-ca",
            "-days",
            "1",
            "-keyout",
            "ca.key",
            "-out",
            "ca.crt",
        ],
    );
    run(
        root,
        "openssl",
        &[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=synthetic",
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        ],
    );
    fs::write(
        root.join("extensions"),
        "subjectAltName=IP:127.0.0.1,DNS:fixture.snowflakecomputing.com\nbasicConstraints=CA:FALSE\n",
    )
    .unwrap();
    run(
        root,
        "openssl",
        &[
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "ca.crt",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-extfile",
            "extensions",
            "-days",
            "1",
            "-out",
            "server.crt",
        ],
    );
    Arc::new(
        ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_file(root.join("server.crt")).unwrap()],
                PrivateKeyDer::from_pem_file(root.join("server.key")).unwrap(),
            )
            .unwrap(),
    )
}

struct Cluster<'a> {
    root: &'a Path,
    name: &'static str,
    port: String,
}

impl<'a> Cluster<'a> {
    fn start(root: &'a Path, name: &'static str) -> Self {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
            .to_string();
        let dir = root.to_str().unwrap();
        let opts = format!(
            "-k {dir} -h 127.0.0.1 -p {port} -c shared_buffers=16MB \
            -c ssl=on -c ssl_cert_file={dir}/server.crt -c ssl_key_file={dir}/server.key \
            -c fsync=off -c max_connections=12"
        );
        run(
            root,
            "pg_ctl",
            &[
                "-D",
                name,
                "-w",
                "-t",
                "10",
                "-l",
                &format!("{name}.log"),
                "-o",
                &opts,
                "start",
            ],
        );
        Self { root, name, port }
    }
}

impl Drop for Cluster<'_> {
    fn drop(&mut self) {
        run(
            self.root,
            "pg_ctl",
            &["-D", self.name, "-m", "immediate", "-w", "stop"],
        );
    }
}

pub struct Fixture<'a> {
    pub root: &'a Path,
    pub primary: String,
    pub standby: String,
    pub trust_https_ca: bool,
    pub metrics: String,
    tls: Arc<ServerConfig>,
    password: String,
}

pub fn with_standby(test: impl FnOnce(&mut Fixture)) {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    for tool in ["openssl", "pg_ctl", "pg_basebackup", "psql", "initdb"] {
        if command(tool, root).arg("--version").output().is_err() {
            assert!(
                std::env::var_os("WALSHADOW_REQUIRE_TOOLS").is_none(),
                "missing {tool}"
            );
            eprintln!("skipped, missing {tool}");
            return;
        }
    }
    let tls = certificates(root);
    fs::copy(root.join("ca.crt"), root.join("pg-ca.crt")).unwrap();
    run(
        root,
        "initdb",
        &[
            "-D",
            "primary",
            "-U",
            "postgres",
            "--no-locale",
            "--encoding=UTF8",
            "--auth-local=trust",
            "--auth-host=scram-sha-256",
            "--no-sync",
        ],
    );
    let primary = Cluster::start(root, "primary");
    let password = Uuid::new_v4().to_string();
    fs::write(root.join("password"), &password).unwrap();
    fs::write(root.join("token"), Uuid::new_v4().to_string()).unwrap();
    let socket = root.to_str().unwrap();
    let sql = include_str!("fixture.sql").replace("PASSWORD_HERE", &password);
    fs::write(root.join("setup.sql"), sql).unwrap();
    run(
        root,
        "psql",
        &[
            "-X",
            "-U",
            "postgres",
            "-h",
            socket,
            "-p",
            &primary.port,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            "setup.sql",
        ],
    );
    run(
        root,
        "pg_basebackup",
        &[
            "-h",
            socket,
            "-p",
            &primary.port,
            "-U",
            "postgres",
            "-R",
            "-D",
            "standby",
            "--checkpoint=fast",
            "--no-sync",
        ],
    );
    let standby = Cluster::start(root, "standby");
    let mut fixture = Fixture {
        root,
        primary: primary.port.clone(),
        standby: standby.port.clone(),
        trust_https_ca: true,
        metrics: String::new(),
        tls,
        password,
    };
    let system = fixture.sql(
        &fixture.primary,
        "SELECT system_identifier FROM pg_control_system()",
    );
    fixture.metrics = identity::active_scrape(system.trim());
    test(&mut fixture);
}

impl Fixture<'_> {
    pub fn sql(&self, port: &str, query: &str) -> String {
        run(
            self.root,
            "psql",
            &[
                "-XAt",
                "-U",
                "postgres",
                "-h",
                self.root.to_str().unwrap(),
                "-p",
                port,
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                query,
            ],
        )
    }

    pub fn wait_for_replay(&self, lsn: &str) {
        let check = format!("SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn");
        let start = Instant::now();
        while self.sql(&self.standby, &check).trim() != "t" {
            assert!(start.elapsed().as_secs() < 5, "standby did not replay WAL");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn run(
        &self,
        port: &str,
        name: &str,
        flags: &[&str],
        replies: impl IntoIterator<Item = Reply>,
        expected: i32,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let host = listener.local_addr().unwrap();
        let auth = if flags.contains(&"--oracle") {
            "method = \"jwt\"\naccount = \"TEST\"\nuser = \"READER\"\nprivate_key_file = \"server.key\""
        } else {
            "method = \"oauth\"\ntoken_file = \"token\""
        };
        let trust = if self.trust_https_ca {
            "https_ca_file = \"ca.crt\""
        } else {
            ""
        };
        let config = format!(
            r#"
            {trust}
            tenant = "fixture"
            metrics_url = "https://{host}/metrics"
            [postgres]
            host = "127.0.0.1"
            port = {port}
            database = "postgres"
            namespace = "public"
            role = "reader"
            password_file = "password"
            sslrootcert = "pg-ca.crt"

            [snowflake]
            account_url = "https://fixture.snowflakecomputing.com/"
            database = "TRIAL_DB"
            schema = "TrialSchema"
            role = "TEST_READER"
            warehouse = "TEST_XS"
            query_tag = "trial-compare"

            [snowflake.auth]
            {auth}
        "#
        );
        fs::write(self.root.join("trial.toml"), config).unwrap();
        let mut cmd = command(env!("CARGO_BIN_EXE_walshadow-reconcile"), self.root);
        cmd.env("HTTPS_PROXY", format!("http://{host}"))
            .env("NO_PROXY", "127.0.0.1");
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            cmd.env("LLVM_PROFILE_FILE", profile);
        }
        cmd.args([
            "--config",
            "trial.toml",
            "--tenant",
            "fixture",
            "--table",
            name,
            "--snowflake-database",
            "TRIAL_DB",
            "--snowflake-schema",
            "TrialSchema",
            "--read-timeout-secs",
            "4",
        ])
        .args(flags);
        if flags.contains(&"--oracle") {
            cmd.args(["--metrics-url", &format!("https://{host}/metrics")]);
        }
        let mut replies = replies.into_iter();
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        while child.try_wait().unwrap().is_none() {
            if started.elapsed() > Duration::from_secs(10) {
                child.kill().unwrap();
                panic!("hung reconciliation");
            }
            match listener.accept() {
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                    let mut byte = [0];
                    assert_eq!(socket.peek(&mut byte).unwrap(), 1);
                    if byte[0] == b'C' {
                        let mut proxy = BufReader::new(&socket);
                        let mut connect = String::new();
                        while !connect.ends_with("\r\n\r\n") {
                            assert!(proxy.read_line(&mut connect).unwrap() > 0);
                        }
                        assert!(connect.starts_with("CONNECT fixture.snowflakecomputing.com:443 "));
                        assert!(!connect.to_ascii_lowercase().contains("authorization:"));
                        socket.write_all(b"HTTP/1.1 200 OK\r\n\r\n").unwrap();
                    }
                    if self.trust_https_ca {
                        let reply = if byte[0] != b'C' && !flags.contains(&"--oracle") {
                            (200, self.metrics.clone())
                        } else {
                            replies.next().expect("unexpected request")
                        };
                        self.serve(socket, reply, flags.contains(&"--oracle"));
                    } else {
                        let tls = ServerConnection::new(self.tls.clone()).unwrap();
                        let mut stream = StreamOwned::new(tls, socket);
                        assert!(stream.read(&mut [0u8; 1]).is_err());
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(e) => panic!("{e}"),
            }
        }
        let output = child.wait_with_output().unwrap();
        let out = String::from_utf8(output.stdout).unwrap();
        let err = String::from_utf8(output.stderr).unwrap();
        for secret in [
            SENTINEL,
            &self.password,
            &fs::read_to_string(self.root.join("token")).unwrap(),
            "9223372036854775807",
        ] {
            assert!(
                !out.contains(secret) && !err.contains(secret),
                "redaction failure"
            );
        }
        assert_eq!(output.status.code(), Some(expected), "{out} {err}");
        if replies.size_hint().1.is_some() {
            assert!(replies.next().is_none(), "missing requests: {out}");
        }
        let message = if flags.contains(&"--prometheus") && expected == 2 {
            assert!(out.is_empty());
            err
        } else {
            assert!(err.is_empty(), "{err}");
            out
        };
        println!("walshadow-reconcile {name} {flags:?} exit {expected} {message}");
        message
    }

    fn serve(&self, socket: TcpStream, (status, mut body): Reply, jwt: bool) {
        let tls = ServerConnection::new(self.tls.clone()).unwrap();
        let mut stream = BufReader::new(StreamOwned::new(tls, socket));
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert!(stream.read_line(&mut headers).unwrap() > 0);
        }
        if headers.starts_with("GET /metrics ") {
            assert!(!headers.contains("authorization:"));
            assert!(headers.contains("cache-control: no-cache, no-store"));
        } else {
            let method = if jwt { "KEYPAIR_JWT" } else { "OAUTH" };
            assert!(headers.contains("host: fixture.snowflakecomputing.com\r\n"));
            assert!(headers.contains(&format!("x-snowflake-authorization-token-type: {method}")));
            assert!(headers.contains("authorization: Bearer "));
            if headers.starts_with("POST /api/v2/statements?requestId=") {
                let length = headers
                    .lines()
                    .find_map(|s| s.strip_prefix("content-length: "))
                    .unwrap();
                let mut bytes = vec![0; length.parse().unwrap()];
                stream.read_exact(&mut bytes).unwrap();
                let req: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(req["database"], "TRIAL_DB");
                assert_eq!(req["schema"], "TrialSchema");
                assert_eq!(req["warehouse"], "TEST_XS");
                assert_eq!(req["role"], "TEST_READER");
                assert_eq!(req["timeout"], 4);
                assert_eq!(req["parameters"]["QUERY_TAG"], "trial-compare");
                let sql = req["statement"].as_str().unwrap();
                assert!(
                    sql.starts_with("SELECT ") && !sql.contains(';') && sql.contains(" LIMIT ")
                );
                if sql.contains("INFORMATION_SCHEMA") {
                    assert!(sql.contains("\"TRIAL_DB\".INFORMATION_SCHEMA.VIEWS"));
                } else {
                    assert!(sql.contains("\"TRIAL_DB\".\"TrialSchema\"."));
                    assert!(!sql.contains("_WS_"));
                    if sql.contains("\"types\"") {
                        assert!(sql.contains("ORDER BY \"part\", \"id\", \"raw\" LIMIT "));
                        assert!(sql.contains("\"Quote\"\"Here\""));
                        for (name, value) in [("f4", f64::from(0.1f32)), ("f8", 1.0f64.next_up())] {
                            let projection =
                                format!("TO_CHAR(\"{name}\", 'FM0.0000000000000000EE')");
                            let digits = if sql.contains(&projection) { 16 } else { 14 };
                            body = body
                                .replace(&format!("\"{name}\""), &format!("\"{value:.digits$E}\""));
                        }
                    } else {
                        assert!(sql.contains("ORDER BY \"id\" LIMIT "));
                    }
                }
            } else {
                assert!(headers.starts_with(&format!("GET /api/v2/statements/{HANDLE}")));
            }
        }
        let location = if status == 307 {
            "Location: https://other.snowflakecomputing.com/collect\r\n"
        } else {
            ""
        };
        write!(
            stream.get_mut(),
            "HTTP/1.1 {status} test\r\n{location}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        stream.get_mut().flush().unwrap();
    }
}
