use super::*;

use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};
use walshadow::snowflake::config::DestinationConfig;
use walshadow::snowflake::state::{DurableBatch, StateIdentity, StateStore};

const WAIT: Duration = Duration::from_secs(15);

struct Mock {
    proxy: SocketAddr,
    cert: PathBuf,
    accept_preflight: Arc<AtomicBool>,
    preflight_blocked: Arc<Notify>,
    accept_prior: Arc<AtomicBool>,
    accept_live: Arc<AtomicBool>,
    orders_setup: Arc<AtomicBool>,
    receipts: mpsc::UnboundedReceiver<(bool, String)>,
    server: tokio_util::task::AbortOnDropHandle<Result<()>>,
}

impl Mock {
    async fn listen(dir: &Path) -> Result<Self> {
        let cert = dir.join("server.pem");
        let key = dir.join("server.key");
        let status = Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=mock.walshadow.invalid",
                "-addext",
                "subjectAltName=DNS:mock.walshadow.invalid",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-keyout",
            ])
            .arg(&key)
            .arg("-out")
            .arg(&cert)
            .stderr(Stdio::null())
            .status()?;
        ensure!(status.success(), "generate loopback certificate");
        let chain = vec![CertificateDer::from_pem_file(&cert)?];
        let key = PrivateKeyDer::from_pem_file(key)?;
        let tls = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(chain, key)?;
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = listener.local_addr()?;
        let (tx, receipts) = mpsc::unbounded_channel();
        let accept_preflight = Arc::new(AtomicBool::new(false));
        let preflight = accept_preflight.clone();
        let preflight_blocked = Arc::new(Notify::new());
        let blocked = preflight_blocked.clone();
        let accept_prior = Arc::new(AtomicBool::new(false));
        let prior = accept_prior.clone();
        let accept_live = Arc::new(AtomicBool::new(false));
        let live = accept_live.clone();
        let orders_setup = Arc::new(AtomicBool::new(false));
        let setup = orders_setup.clone();
        let server = walshadow::task_scope::spawn(async move {
            loop {
                let (socket, _) = tokio::select! {
                    () = tx.closed() => break,
                    accepted = listener.accept() => accepted?,
                };
                let connection = async {
                    let mut socket = BufReader::new(socket);
                    let line = request_line(&mut socket).await?;
                    ensure!(line.starts_with("CONNECT mock.walshadow.invalid:443 "));
                    headers(&mut socket).await?;
                    socket.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await?;
                    let mut tls = BufReader::new(acceptor.accept(socket).await?);
                    let line = request_line(&mut tls).await?;
                    let len = headers(&mut tls).await?;
                    if line.starts_with("GET /v2/streaming/hostname ") {
                        let _ = tls.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                        let _ = tls.shutdown().await;
                        return Ok(None);
                    }
                    let mut body = vec![0; len];
                    tls.read_exact(&mut body).await?;
                    Ok::<_, anyhow::Error>(Some((tls, body)))
                }.await;
                let (mut tls, body) = match connection {
                    Ok(Some(request)) => request,
                    Ok(None) => continue,
                    Err(e)
                        if e.downcast_ref::<std::io::Error>().is_some_and(|io| {
                            use std::io::ErrorKind;
                            matches!(
                                io.kind(),
                                ErrorKind::ConnectionReset
                                    | ErrorKind::BrokenPipe
                                    | ErrorKind::UnexpectedEof
                            )
                        }) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let request: serde_json::Value = serde_json::from_slice(&body)?;
                let sql = request["statement"].as_str().context("SQL statement")?;
                let mut status = "200 OK";
                let (columns, rows) = if sql.starts_with("DESC STAGE") {
                    if !preflight.load(Ordering::Acquire) {
                        status = "503 Unavailable";
                        blocked.notify_one();
                    }
                    (
                        vec!["parent_property", "property", "property_value"],
                        json!([["STAGE_LOCATION", "URL", r#"["s3://test/wal/"]"#]]),
                    )
                } else if sql.starts_with("SELECT EXPECTED_COUNT") {
                    let available = if sql.contains("prior_batch") {
                        prior.load(Ordering::Acquire)
                    } else {
                        live.load(Ordering::Acquire)
                    };
                    tx.send((available, sql.to_owned()))?;
                    if !available {
                        status = "503 Unavailable";
                    }
                    (vec!["EXPECTED_COUNT"], json!([["1"]]))
                } else {
                    if sql.starts_with("SHOW VIEWS LIKE 'orders'") {
                        setup.store(true, Ordering::Release);
                    }
                    (vec!["name", "comment"], json!([["0"]]))
                };
                let columns: Vec<_> = columns
                    .into_iter()
                    .map(|name| json!({"name":name}))
                    .collect();
                let reply = json!({
                    "statementHandle":"00000000-0000-0000-0000-000000000001",
                    "resultSetMetaData":{"rowType":columns, "partitionInfo":[{}]}, "data":rows
                })
                .to_string();
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                let _ = tls.write_all(response.as_bytes()).await;
                let _ = tls.shutdown().await;
            }
            Ok(())
        });
        Ok(Self {
            proxy,
            cert,
            accept_preflight,
            preflight_blocked,
            accept_prior,
            accept_live,
            orders_setup,
            receipts,
            server,
        })
    }

    fn restart(&mut self, h: &mut Harness, segments: u64) -> Result<()> {
        while self.receipts.try_recv().is_ok() {}
        let child = daemon_command(&h.bin, &h.args, &h.stderr_path)?
            .env("RUST_LOG", "warn,walshadow=info,walshadow::snowflake=debug")
            .env("HTTPS_PROXY", format!("http://{}", self.proxy))
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("SSL_CERT_FILE", &self.cert)
            .arg("--max-segments")
            .arg(segments.to_string())
            .spawn()?;
        h.child = Some(child);
        fx::wait_for_listen(h.metrics_addr, WAIT)
    }

    async fn receipt(&mut self, expected: bool) -> Result<String> {
        let Some((available, sql)) = tokio::time::timeout(WAIT, self.receipts.recv())
            .await
            .context("no Snowflake receipt check")?
        else {
            (&mut self.server).await??;
            anyhow::bail!("mock stopped");
        };
        ensure!(
            available == expected,
            "unexpected receipt response to {sql}"
        );
        Ok(sql)
    }
}

async fn request_line(socket: &mut (impl tokio::io::AsyncBufRead + Unpin)) -> Result<String> {
    let mut line = String::new();
    if socket.read_line(&mut line).await? == 0 {
        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
    }
    Ok(line)
}

async fn headers(socket: &mut (impl tokio::io::AsyncBufRead + Unpin)) -> Result<usize> {
    let mut length = 0;
    loop {
        let line = request_line(socket).await?;
        if line == "\r\n" {
            return Ok(length);
        }
        if let Some(n) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = n.trim().parse()?;
        }
    }
}

#[tokio::test]
async fn recovery_proxy_accepts_a_new_daemon_after_a_cancelled_handshake() -> Result<()> {
    if !fx::tools::on_path("openssl", "version") {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let mock = Mock::listen(dir.path()).await?;
    tokio::time::timeout(WAIT, async {
        for reset in [true, false] {
            let mut socket = tokio::net::TcpStream::connect(mock.proxy).await?;
            socket
                .write_all(b"CONNECT mock.walshadow.invalid:443 HTTP/1.1\r\n\r\n")
                .await?;
            const OK: &[u8] = b"HTTP/1.1 200 OK\r\n\r\n";
            let mut response = [0; OK.len()];
            socket.read_exact(&mut response).await?;
            ensure!(response == OK);
            if reset {
                socket2::SockRef::from(&socket).set_linger(Some(Duration::ZERO))?;
            }
        }
        let mut invalid = tokio::net::TcpStream::connect(mock.proxy).await?;
        invalid
            .write_all(b"CONNECT wrong.example:443 HTTP/1.1\r\n\r\n")
            .await?;
        let error = mock.server.await?.unwrap_err();
        ensure!(
            error.to_string().contains("mock.walshadow.invalid"),
            "{error:#}"
        );
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_does_not_stop_live_attach_resume_or_segment_shutdown() {
    if !fx::tools::requirements_available() || !fx::tools::on_path("openssl", "version") {
        return;
    }
    let ports = fx::Ports::alloc();
    let mut h = Harness::up(&ports).await.expect("harness");
    let b = connect(&h.source, "app_b").await.unwrap();
    let finished = tokio_util::sync::CancellationToken::new();
    let writes = async {
        while !finished.is_cancelled() {
            b.batch_execute("UPDATE app.orders SET note = note WHERE id = 1")
                .await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let exercise = async {
        let _stop = finished.clone().drop_guard();
        h.wait_rows("a", "app_a", 50, WAIT).await?;
        h.wait_rows("b", "app_b", 50, WAIT).await?;
        h.stop()?;
        let mut mock = Mock::listen(h.tmp.path()).await?;
        let state = h.tmp.path().join("outbox");
        let fixture = h.tmp.path().join("mock-auth");
        fs::write(&fixture, "local-fixture")?;
        let policy = "[snowflake_policy]\nallowed_host_suffixes = ['walshadow.invalid']\n";
        let root = fs::read_to_string(&h.config_path)?;
        let root =
            format!("{root}max_resident_bytes = 201326592\nmax_lag_bytes = 134217728\n{policy}");
        fs::write(&h.config_path, root)?;
        let spec = format!(
            r#"
initial_load = "none"
[destination]
kind = "snowflake"
[snowflake]
account_url = "https://mock.walshadow.invalid"
user = "TEST"
role = "TEST"
warehouse = "TEST"
database = "TEST"
batch_rows = 1
[snowflake.auth]
method = "oauth"
token_file = {fixture:?}
[snowflake.state]
directory = {state:?}
max_bytes = 1048576
[snowflake.stage]
bucket = "test"
prefix = "wal/"
region = "us-east-1"
name = "TEST.INTERNAL.STAGE"
[table.app.orders]
replicate = true
"#
        );
        let cfg = DestinationConfig::parse(&format!("{spec}\n{policy}"))?
            .snowflake
            .unwrap();
        let identity = StateIdentity {
            source_system_id: h
                .source
                .psql_one("SELECT system_identifier FROM pg_control_system()")?
                .parse()?,
            destination_fingerprint: cfg.fingerprint(),
        };
        let open = || StateStore::open(&state, identity.clone(), cfg.state.max_bytes);
        let batch = DurableBatch {
            id: "prior_batch".into(),
            channel: "previous".into(),
            sequence: 1,
            expected_rows: 1,
            payload: serde_json::to_vec(&json!({
                "schema": {"database":"app", "table":"prior", "columns":[{
                    "attnum":1, "source_name":"id", "name":"id", "type_oid":25,
                    "data_type":"Text", "not_null":true
                }], "key_indexes":[0], "relation_oid":9000},
                "rows":[{"values":[{"Text":"1"}], "key":"1", "source_identity":"fixture",
                    "relation_incarnation":1, "load_generation":0, "commit_lsn":1,
                    "record_lsn":1, "row_ordinal":0, "event_id":"one","deleted":false}]
            }))?,
        };
        open()?.enqueue(&batch)?;
        let a = connect(&h.source, "app_a").await?;
        let c = connect(&h.source, "app_c").await?;
        for n in [51, 52] {
            mock.restart(&mut h, if n == 52 { 3 } else { 0 })?;
            if n == 51 {
                h.wait_metrics(WAIT, |m| m.contains("walshadow_tenant_info{tenant=\"a\""))
                    .await?;
                let add = ["tenant", "add", "c", "--dbname", "app_c", "--spec", "-"];
                h.ctl(&add, &spec)?;
                tokio::time::timeout(WAIT, mock.preflight_blocked.notified())
                    .await
                    .context("no Snowflake preflight")?;
                a.batch_execute("UPDATE app.orders SET note = 'app_a-preflight' WHERE id = 1")
                    .await?;
                h.wait_query(
                    "SELECT note FROM tenant_a.app_orders FINAL WHERE id = 1",
                    "app_a-preflight",
                    WAIT,
                )
                .await?;
                h.wait_phase("c", "active", WAIT).await?;
                let limit = h.frag_dir.join("72-detach.toml");
                fs::write(&limit, "[tenants]\nstall_timeout_secs = 1\n")?;
                h.ctl(&["tenant", "detach", "c"], "")?;
                h.wait_phase("c", "detached", WAIT).await?;
                ensure!(h.stderr().contains("tenant drain exceeded the stall limit"));
                fs::remove_file(limit)?;
                h.ctl(&["tenant", "attach", "c"], "")?;
            }
            let tenant = h.wait_phase("c", "active", WAIT).await?;
            c.batch_execute(&format!("INSERT INTO app.orders VALUES ({n}, 'app_c-{n}')"))
                .await?;
            if n == 51 {
                let attached = tenant["attached_lsn"]
                    .as_integer()
                    .context("attachment LSN")? as u64;
                let head = h.source.psql_one("SELECT pg_current_wal_lsn()")?;
                let head = walshadow::pg::parse_pg_lsn(&head)?;
                let body = h
                    .wait_metrics(WAIT, |body| {
                        fx::parse_metric(body, "walshadow_snowflake_retries_total{tenant=\"c\"}")
                            .is_some_and(|retries| retries >= 2)
                            && fx::parse_metric(body, "walshadow_position_lsn{at=\"received\"}")
                                .is_some_and(|received| received >= head)
                            && fx::parse_metric(body, "walshadow_tenant_queue_depth{tenant=\"c\"}")
                                .is_some_and(|queued| queued > 0)
                    })
                    .await?;
                ensure!(
                    fx::parse_metric(&body, "walshadow_snowflake_apply_failed{tenant=\"c\"}")
                        == Some(0)
                );
                ensure!(
                    fx::parse_metric(&body, "walshadow_tenant_ack_lsn{tenant=\"c\"}")
                        == Some(attached)
                );
                ensure!(
                    fx::parse_metric(&body, "walshadow_tenant_resume_safe_lsn{tenant=\"c\"}")
                        == Some(attached)
                );
                ensure!(open().is_err_and(|e| e.to_string().contains("already owned")));
                ensure!(mock.receipts.is_empty(), "recovery overtook preflight");
                ensure!(
                    !mock.orders_setup.load(Ordering::Acquire),
                    "DDL overtook preflight"
                );
                mock.accept_preflight.store(true, Ordering::Release);
            }
            for _ in 0..2 {
                ensure!(mock.receipt(false).await?.contains(&batch.id));
            }
            a.batch_execute(&format!(
                "INSERT INTO app.orders VALUES ({n}, 'app_a-during-replay')"
            ))
            .await?;
            h.wait_rows("a", "app_a", n, WAIT).await?;
            if n == 51 {
                h.stop()?;
            } else {
                for _ in 0..3 {
                    h.source.psql_one("SELECT pg_switch_wal()")?;
                    b.batch_execute("UPDATE app.orders SET note = note WHERE id = 1")
                        .await?;
                }
                let status = fx::wait_with_timeout(&mut h.child.take().unwrap(), WAIT)?;
                ensure!(
                    !status.success(),
                    "successful shutdown with unresolved recovery"
                );
                let log = h.stderr();
                let after = log.rsplit_once("max-segments").context("segment cap")?.1;
                ensure!(after.contains("interrupted by shutdown"));
            }
            ensure!(open()?.pending()? == std::slice::from_ref(&batch));
            ensure!(
                !mock.orders_setup.load(Ordering::Acquire),
                "DDL overtook replay"
            );
        }
        let json_start = h.stderr().len();
        h.args.extend(["--log-format".into(), "json".into()]);
        mock.accept_prior.store(true, Ordering::Release);
        mock.restart(&mut h, 0)?;
        ensure!(mock.receipt(true).await?.contains(&batch.id));
        h.wait_stderr_count(
            |s| s.contains("replayed or scheduled durable batches"),
            1,
            "recovery",
            WAIT,
        )
        .await?;
        a.batch_execute("INSERT INTO app.orders VALUES (53, 'app_a-after-replay')")
            .await?;
        h.wait_rows("a", "app_a", 53, WAIT).await?;
        let mut probes = std::collections::BTreeSet::new();
        tokio::time::timeout(WAIT, async {
            while probes.len() != 2 {
                let sql = mock.receipt(false).await?;
                ensure!(!sql.contains(&batch.id));
                probes.insert(sql);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("missing replayed WAL")??;
        h.wait_stderr_count(
            |s| s.contains(r#""table":"orders""#) && s.contains("transient destination failure"),
            2,
            "live batch retries",
            WAIT,
        )
        .await?;
        h.stop()?;
        ensure!(
            mock.orders_setup.load(Ordering::Acquire),
            "missing deferred DDL"
        );
        let pending = open()?.pending()?;
        ensure!(pending.len() == 2);
        let mut rows = Vec::new();
        for live in &pending {
            ensure!(probes.iter().any(|sql| sql.contains(&live.id)));
            let payload: serde_json::Value = serde_json::from_slice(&live.payload)?;
            ensure!(payload["schema"]["table"] == "orders" && live.expected_rows == 1);
            let row = &payload["rows"][0];
            rows.push((
                row["record_lsn"].as_u64().context("WAL position")?,
                row["values"][1]["Text"].clone(),
            ));
        }
        rows.sort_by_key(|r| r.0);
        ensure!(rows[0].0 < rows[1].0 && rows[0].1 == "app_c-51" && rows[1].1 == "app_c-52");
        mock.accept_live.store(true, Ordering::Release);
        mock.restart(&mut h, 0)?;
        h.wait_metrics(WAIT, |body| {
            fx::parse_metric(body, "walshadow_tenant_rows_emitted_total{tenant=\"c\"}") == Some(2)
        })
        .await?;
        h.stop()?;
        ensure!(open()?.pending_ids()?.is_empty());
        let log = h.stderr();
        let log = &log[json_start..];
        for private in [
            "app_c-51",
            "app_c-52",
            "app_a-after-replay",
            "local-fixture",
            "mock.walshadow.invalid",
            "s3://",
            "SELECT EXPECTED_COUNT",
            "DESC STAGE",
            "00000000-0000-0000-0000-000000000001",
            "requestId",
            "\x1b",
        ] {
            ensure!(!log.contains(private), "private data or ANSI in JSON log");
        }
        let events = log
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<serde_json::Result<Vec<_>>>()?;
        for id in ["a", "b", "c"] {
            ensure!(
                events.iter().any(|e| {
                    let f = &e["fields"];
                    f["message"] == "tenant resumed"
                        && f["tenant"] == id
                        && f["dbname"] == format!("app_{id}")
                }),
                "missing resume for tenant {id}"
            );
        }
        for e in &events {
            let f = &e["fields"];
            if e["target"] == "walshadow::snowflake" {
                ensure!(f["tenant"] == "c", "wrong Snowflake tenant");
            }
            if f["status"] == 503 {
                ensure!(
                    f["sanitized_error"]
                        .as_str()
                        .is_some_and(|s| s.contains("Snowflake HTTP 503"))
                );
            }
            if let Some(id) = f["batch"].as_str() {
                ensure!(f["tenant"] == "c");
                ensure!(f["table"] == if id == batch.id { "prior" } else { "orders" });
            }
        }
        for live in &pending {
            for (level, message) in [
                ("WARN", "transient destination failure, retrying"),
                ("DEBUG", "Snowflake batch applied"),
            ] {
                ensure!(
                    events.iter().any(|e| e["level"] == level
                        && e["fields"]["batch"] == live.id
                        && e["fields"]["message"] == message),
                    "missing {message} for {}",
                    live.id
                );
            }
        }
        mock.accept_live.store(false, Ordering::Release);
        mock.restart(&mut h, 0)?;
        for i in 0..320 {
            let start = 1000 + i * 128;
            c.batch_execute(&format!(
                "INSERT INTO app.orders SELECT g, repeat('c', 1536) FROM generate_series({start}, {}) g",
                start + 127
            ))
            .await?;
        }
        mock.receipt(false).await?;
        let head = walshadow::pg::parse_pg_lsn(&h.source.psql_one("SELECT pg_current_wal_lsn()")?)?;
        h.wait_metrics(WAIT, |body| {
            fx::parse_metric(body, "walshadow_position_lsn{at=\"received\"}")
                .is_some_and(|received| received >= head)
        })
        .await?;
        for i in 0..8 {
            let start = 1000 + i * 256;
            a.batch_execute(&format!(
                "INSERT INTO app.orders SELECT g, 'app_a-' || repeat('a', 1536) FROM generate_series({start}, {}) g",
                start + 255
            ))
            .await?;
        }
        h.wait_rows("a", "app_a", 53 + 8 * 256, WAIT).await?;
        let body = fx::http_get(h.metrics_addr, "/metrics")?;
        let held = fx::parse_metric(
            &body,
            "walshadow_tenant_resident_payload_bytes{tenant=\"c\"}",
        )
        .context("offline tenant payload gauge")?;
        let payload = fx::parse_metric(&body, "walshadow_tenants_payload_limit_bytes")
            .context("shared payload limit")?;
        ensure!(
            payload == 64 << 20,
            "unexpected payload pool of {payload} bytes"
        );
        let admission = payload / 2;
        ensure!(
            held <= admission / 2,
            "offline tenant held {held} decoded bytes of {admission} admission bytes"
        );
        h.stop()?;
        ensure!(!open()?.pending_ids()?.is_empty());
        let single = h.tmp.path().join("single.toml");
        let single_outbox = h.tmp.path().join("single-outbox");
        let mut config: toml::Table = format!("{spec}\n{policy}").parse()?;
        config.remove("initial_load");
        config["snowflake"]["state"]["directory"] = single_outbox.display().to_string().into();
        fs::write(&single, toml::to_string(&config)?)?;
        fs::create_dir(h.tmp.path().join("single-spill"))?;
        for (flag, value) in [
            ("--ch-config", single.display().to_string()),
            ("--slot", "walshadow_single".to_owned()),
            (
                "--spill-dir",
                h.tmp.path().join("single-spill").display().to_string(),
            ),
            (
                "--out-dir",
                h.tmp.path().join("single-out").display().to_string(),
            ),
            (
                "--bootstrap-shadow-data-dir",
                h.tmp.path().join("single-shadow").display().to_string(),
            ),
        ] {
            let arg = h
                .args
                .iter()
                .position(|arg| arg == flag)
                .context("daemon option")?;
            h.args[arg + 1] = value;
        }
        let legacy = || StateStore::open(&single_outbox, identity.clone(), cfg.state.max_bytes);
        legacy()?.enqueue(&batch)?;
        mock.accept_prior.store(false, Ordering::Release);
        mock.restart(&mut h, 0)?;
        ensure!(mock.receipt(false).await?.contains(&batch.id));
        h.stop()?;
        ensure!(legacy()?.pending()? == std::slice::from_ref(&batch));
        mock.accept_prior.store(true, Ordering::Release);
        mock.restart(&mut h, 0)?;
        ensure!(mock.receipt(true).await?.contains(&batch.id));
        h.wait_stderr_count(
            |s| s.contains("replayed or scheduled durable batches"),
            3,
            "single destination recovery",
            WAIT,
        )
        .await?;
        h.wait_stderr_count(
            |s| s.contains("Snowflake opt-in storage prewarmed"),
            1,
            "single destination setup after recovery",
            WAIT,
        )
        .await?;
        h.stop()?;
        ensure!(legacy()?.pending_ids()?.is_empty());
        drop(mock.receipts);
        mock.server.await??;
        Ok(())
    };
    let result = tokio::try_join!(exercise, writes);
    let _ = h.stop();
    if let Err(e) = result {
        panic!("{e:#}\n{}", h.stderr());
    }
}
