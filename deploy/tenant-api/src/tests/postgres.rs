use std::fs;
use std::process::{Command, Output};

use crate::registry::{self, Change};

use super::*;

pub struct Source(TempDir);

impl Drop for Source {
    fn drop(&mut self) {
        let _ = Command::new("pg_ctl")
            .arg("-D")
            .arg(self.0.path().join("pg"))
            .args(["stop", "-m", "immediate", "-w"])
            .output();
    }
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

impl Source {
    pub fn start(cfg: &mut Config) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("ws-api-")
            .tempdir_in("/dev/shm")
            .unwrap();
        let data = dir.path().join("pg");
        success(
            Command::new("initdb")
                .args([
                    "--locale=C",
                    "--encoding=UTF8",
                    "-A",
                    "trust",
                    "-U",
                    "fixture",
                    "-D",
                ])
                .arg(&data)
                .output()
                .expect("install PostgreSQL on PATH"),
        );
        let options = format!(
            "-F -c listen_addresses='' -k {} -c wal_level=logical -c shared_buffers=16MB",
            dir.path().display()
        );
        success(
            Command::new("pg_ctl")
                .arg("-D")
                .arg(&data)
                .arg("-l")
                .arg(dir.path().join("log"))
                .args(["start", "-o", &options, "-w"])
                .output()
                .unwrap(),
        );
        let source = Self(dir);
        let schema = &cfg.inventory.clusters["east"].registry_schema;
        source.sql(&walshadow::tenant::registry_ddl(schema));
        source.sql(
            "CREATE ROLE inspector LOGIN; CREATE ROLE registry_writer LOGIN;
            CREATE TABLE forbidden(id bigint);",
        );
        source.sql("CREATE DATABASE finance");
        success(source.run(
            "fixture",
            "finance",
            "CREATE TABLE orders (id bigint PRIMARY KEY, quantity int, description text);
             INSERT INTO orders VALUES (1,10,repeat('private-sample',10000));
             CREATE TABLE missing_key(id bigint);
             CREATE TABLE restricted(id bigint PRIMARY KEY, content text);
             ALTER TABLE restricted ENABLE ROW LEVEL SECURITY;
             CREATE SCHEMA unrelated;
             CREATE TABLE unrelated.payments(id bigint PRIMARY KEY, content text);",
        ));
        for (db, script) in [("postgres", "registry"), ("finance", "preflight")] {
            let mut psql = Command::new("psql");
            if schema != "walshadow" {
                psql.arg("-v").arg(format!("registry_schema={schema}"));
            }
            success(
                psql.env_clear()
                    .env("PATH", std::env::var_os("PATH").unwrap())
                    .args(["-X", "-qAt", "-h"])
                    .arg(source.0.path())
                    .args([
                        "-U",
                        "fixture",
                        "-d",
                        db,
                        "-v",
                        "writer=registry_writer",
                        "-v",
                        "inspector=inspector",
                        "-v",
                        "schema=public",
                        "-f",
                    ])
                    .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("sql/{script}.sql")))
                    .output()
                    .unwrap(),
            );
        }
        let cluster = cfg.inventory.clusters.get_mut("east").unwrap();
        cluster.host = source.0.path().display().to_string();
        cluster.pg_major = source
            .sql("SHOW server_version_num")
            .parse::<u32>()
            .unwrap()
            / 10000;
        for (kind, role) in [("registry", "registry_writer"), ("preflight", "inspector")] {
            let path = cfg.credentials.join(format!("east-{kind}.json"));
            fs::write(
                path,
                json!({"username":role,"password":"private-fixture-only"}).to_string(),
            )
            .unwrap();
        }
        source
    }

    fn run(&self, role: &str, db: &str, sql: &str) -> Output {
        Command::new("psql")
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .args(["-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h"])
            .arg(self.0.path())
            .args(["-U", role, "-d", db, "-c", sql])
            .output()
            .unwrap()
    }

    pub fn sql(&self, sql: &str) -> String {
        success(self.run("fixture", "postgres", sql))
    }
}

#[tokio::test]
async fn admission_rejects_failed_validation_and_inconsistent_preflight_output() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;

    let invalid = toml::toml! { [tenants] registry = "unknown" };
    let error = registry::validate(&invalid).await.unwrap_err();
    assert_eq!(error.to_string(), "daemon validation failed");
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let p = cfg.place("finance").unwrap();
    let report = |status, tenant: &str, major, count| Output {
        status: ExitStatus::from_raw(status << 8),
        stdout: serde_json::to_vec(&json!({
            "ok":true,
            "tenants":[{"tenant":tenant,"database":"finance","server_version_num":major*10000,
                "selected_tables":count,"copy_tables":1,"sampled_tables":1,"sampled_rows":1,
                "toast_copy_tables":0,"toast_copy_denied":0,"findings":[]}]
        }))
        .unwrap(),
        stderr: vec![],
    };
    let major = p.source.pg_major;
    let valid = report(0, "acme", major, 1);
    assert_eq!(
        registry::parse_report(&p, &valid).unwrap().selected_tables,
        1
    );
    for output in [
        report(1, "acme", major, 1),
        report(0, "other", major, 1),
        report(0, "acme", major + 1, 1),
        report(0, "acme", major, 0),
        report(0, "acme", major, p.source.max_tables + 1),
    ] {
        assert!(registry::parse_report(&p, &output).is_err());
    }
}

#[tokio::test]
async fn registry_writer_uses_the_approved_quoted_schema() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .registry_schema = "order".into();
    cfg.validate().unwrap();
    let source = Source::start(&mut cfg);
    source.sql(&walshadow::tenant::registry_ddl("walshadow"));
    let p = cfg.place("finance").unwrap();
    let mut job = new_job(&cfg);
    assert!(
        !registry::check_source(&p, &job, &[])
            .await
            .unwrap()
            .blocked()
    );
    job.registry_revision = registry::change(&p, &job, Change::Register, &[])
        .await
        .unwrap();
    job.applied = Some(job.plan.clone());
    let revision = || {
        source
            .sql(r#"SELECT concat(xmin, ':', extract(epoch FROM updated_at)) FROM "order".tenant"#)
    };
    assert_eq!(job.registry_revision.as_deref(), Some(revision().as_str()));
    let initial = job.registry_revision.clone();
    for change in [Change::Activate, Change::Update, Change::Detach] {
        let previous = job.registry_revision.clone();
        job.registry_revision = registry::change(&p, &job, change, &[]).await.unwrap();
        assert_ne!(job.registry_revision, previous);
        assert_eq!(job.registry_revision.as_deref(), Some(revision().as_str()));
    }
    let last = job.registry_revision.replace(initial.unwrap());
    assert_eq!(
        registry::change(&p, &job, Change::Remove, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    job.registry_revision = last;
    registry::change(&p, &job, Change::Remove, &[])
        .await
        .unwrap();
    registry::change(&p, &job, Change::VerifyAbsent, &[])
        .await
        .unwrap();
    assert_eq!(source.sql("SELECT count(*) FROM walshadow.tenant"), "0");
    assert!(
        !source
            .run(
                "registry_writer",
                "postgres",
                "SELECT * FROM walshadow.tenant"
            )
            .status
            .success()
    );
}

#[tokio::test]
async fn daemon_validation_preflight_and_conditional_writes() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let source = Source::start(&mut cfg);
    let actual_major = cfg.inventory.clusters["east"].pg_major;
    cfg.inventory.clusters.get_mut("east").unwrap().pg_major = actual_major + 1;
    assert_eq!(
        registry::change(
            &cfg.place("finance").unwrap(),
            &new_job(&cfg),
            Change::Check,
            &[]
        )
        .await,
        Err(Failure::Retry("source_unavailable"))
    );
    cfg.inventory.clusters.get_mut("east").unwrap().pg_major = actual_major;
    let mut job = new_job(&cfg);
    let p = cfg.place("finance").unwrap();
    source.sql("ALTER ROLE registry_writer NOLOGIN");
    assert_eq!(
        registry::change(&p, &job, Change::Check, &[]).await,
        Err(Failure::Retry("source_unavailable"))
    );
    source.sql("ALTER ROLE registry_writer LOGIN");
    let creds = dir.path().join("east-preflight.json");
    let data = fs::read(&creds).unwrap();
    fs::remove_file(&creds).unwrap();
    assert!(matches!(
        registry::check_source(&p, &job, &[]).await,
        Err(Failure::Retry("preflight_unavailable"))
    ));
    fs::write(&creds, data).unwrap();
    assert!(
        !source
            .run("registry_writer", "postgres", "DELETE FROM forbidden")
            .status
            .success()
    );
    assert!(
        !source
            .run("inspector", "postgres", "SELECT * FROM walshadow.tenant")
            .status
            .success()
    );
    assert!(
        !source
            .run("inspector", "finance", "DELETE FROM orders")
            .status
            .success()
    );
    assert!(
        !source
            .run("registry_writer", "finance", "SELECT * FROM orders")
            .status
            .success()
    );
    let report = registry::check_source(&p, &job, &[]).await.unwrap();
    assert!(
        !report.blocked(),
        "{}",
        serde_json::to_string(&report).unwrap()
    );
    assert_eq!(report.selected_tables, 1);
    assert_eq!(report.toast_copy_tables, 1);
    assert_eq!(report.toast_copy_denied, 0);
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("private-sample")
    );
    assert_eq!(
        success(source.run("inspector", "finance", "SELECT has_table_privilege(reltoastrelid,'SELECT') FROM pg_class WHERE oid='orders'::regclass")),
        "t"
    );
    let denied = source.run(
        "inspector",
        "finance",
        "SELECT has_table_privilege(oid,'SELECT'),has_table_privilege(reltoastrelid,'SELECT')
         FROM pg_class WHERE relname IN ('payments','restricted') AND reltoastrelid <> 0",
    );
    assert_eq!(success(denied), "f|f\nf|f");
    let mut all = job.clone();
    all.plan = p
        .plan(
            Selection {
                tier: "standard".into(),
                tables: None,
            },
            None,
        )
        .unwrap();
    let blocked = registry::check_source(&p, &all, &[]).await.unwrap();
    assert!(blocked.blocked());
    assert!(
        blocked
            .findings
            .iter()
            .any(|f| f.code == "missing_key" && f.table.as_deref() == Some("missing_key"))
    );
    assert_eq!(source.sql("SELECT count(*) FROM pg_replication_slots"), "0");
    for (from, to) in [
        (
            "https://example-staging.snowflakecomputing.com/",
            "https://example-staging.snowflakecomputing.com.bad.test/",
        ),
        (
            "/run/secrets/walshadow/acme.p8",
            "/run/secrets/walshadow/../other",
        ),
        ("WS_STANDARD", ""),
    ] {
        let mut bad = job.clone();
        bad.plan.spec = bad.plan.spec.replace(from, to);
        assert_eq!(
            registry::change(&p, &bad, Change::Register, &[]).await,
            Err(Failure::Stop("invalid_registry_spec"))
        );
    }
    assert_eq!(source.sql("SELECT count(*) FROM walshadow.tenant"), "0");
    assert_eq!(
        registry::change(&p, &job, Change::Check, &["other".into(), "third".into()]).await,
        Err(Failure::Stop("capacity_exceeded"))
    );
    for _ in 0..2 {
        registry::change(&p, &job, Change::Register, &[])
            .await
            .unwrap();
    }
    assert_eq!(source.sql("SELECT state FROM walshadow.tenant"), "detached");
    job.applied = Some(job.plan.clone());
    registry::change(&p, &job, Change::Activate, &[])
        .await
        .unwrap();
    registry::change(&p, &job, Change::Activate, &[])
        .await
        .unwrap();
    assert_eq!(source.sql("SELECT state FROM walshadow.tenant"), "active");
    assert_eq!(
        registry::change(&p, &job, Change::Remove, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    job.plan = p
        .plan(
            Selection {
                tier: "large".into(),
                tables: selection().tables,
            },
            None,
        )
        .unwrap();
    job.registry_revision = registry::change(&p, &job, Change::Update, &[])
        .await
        .unwrap();
    let (mut db, connection) = tokio_postgres::Config::new()
        .host_path(source.0.path())
        .user("fixture")
        .dbname("postgres")
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let driver = tokio::spawn(connection);
    let writer = db.transaction().await.unwrap();
    writer
        .batch_execute("LOCK TABLE walshadow.tenant IN ROW EXCLUSIVE MODE")
        .await
        .unwrap();
    registry::change(&p, &job, Change::VerifyApplied, &[])
        .await
        .unwrap();
    assert_eq!(
        registry::change(&p, &job, Change::VerifyAbsent, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    writer.commit().await.unwrap();
    drop(db);
    driver.await.unwrap().unwrap();
    source.sql("UPDATE walshadow.tenant SET state = state");
    assert_eq!(
        registry::change(&p, &job, Change::VerifyApplied, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    assert_eq!(source.sql("SELECT state FROM walshadow.tenant"), "active");
    assert!(
        source
            .sql("SELECT spec FROM walshadow.tenant")
            .contains("WS_LARGE")
    );
    job.registry_revision = registry::change(&p, &job, Change::Detach, &[])
        .await
        .unwrap();
    let stored = source.sql("SELECT spec FROM walshadow.tenant");
    source.sql("UPDATE walshadow.tenant SET spec='foreign'");
    for change in [
        Change::Detach,
        Change::Remove,
        Change::Update,
        Change::VerifyAbsent,
    ] {
        assert_eq!(
            registry::change(&p, &job, change, &[]).await,
            Err(Failure::Stop("registry_conflict"))
        );
    }
    assert_eq!(source.sql("SELECT spec FROM walshadow.tenant"), "foreign");
    source.sql(&format!(
        "UPDATE walshadow.tenant SET spec=$txt${stored}$txt$"
    ));
    job.plan.spec = stored;
    assert_eq!(
        registry::change(&p, &job, Change::Remove, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    job.registry_revision = registry::change(&p, &job, Change::Detach, &[])
        .await
        .unwrap();
    registry::change(&p, &job, Change::Remove, &[])
        .await
        .unwrap();
    registry::change(&p, &job, Change::Remove, &[])
        .await
        .unwrap();
    registry::change(&p, &job, Change::VerifyAbsent, &[])
        .await
        .unwrap();
    assert_eq!(source.sql("SELECT count(*) FROM walshadow.tenant"), "0");
    let missing = cfg.place("billing").unwrap();
    let candidate = Job::new(
        &missing,
        OPS,
        missing.plan(selection(), None).unwrap(),
        1002,
    );
    assert_eq!(
        registry::change(&missing, &candidate, Change::Check, &[]).await,
        Err(Failure::Stop("database_not_found"))
    );
    assert_eq!(
        registry::change(&missing, &job, Change::VerifyAbsent, &[]).await,
        Err(Failure::Stop("placement_changed"))
    );
    let insert = |body: &str| {
        source.sql(&format!(
        "INSERT INTO walshadow.tenant(id,dbname,spec,state) VALUES ('acme-2','billing',$txt${body}$txt$,'active')
         ON CONFLICT (id) DO UPDATE SET spec=excluded.spec"
    ))
    };
    insert(&candidate.plan.spec);
    let pending = new_job(&cfg);
    assert_eq!(
        registry::change(&p, &pending, Change::Check, &["other".into()]).await,
        Err(Failure::Stop("capacity_exceeded"))
    );
    assert_eq!(
        registry::change(&p, &pending, Change::Check, &["acme-2".into()]).await,
        Ok(None)
    );
    registry::change(&p, &job, Change::VerifyAbsent, &[])
        .await
        .unwrap();
    let mut oauth = candidate.plan.spec.parse::<toml::Table>().unwrap();
    oauth["snowflake"]["auth"] =
        toml::Value::try_from(json!({"method":"oauth","token_file":p.key_path()})).unwrap();
    insert(&toml::to_string(&oauth).unwrap());
    assert_eq!(
        registry::change(&p, &job, Change::VerifyAbsent, &[]).await,
        Err(Failure::Stop("registry_conflict"))
    );
    for (from, to) in [
        (missing.object("USER"), p.object("USER")),
        (missing.object("ROLE"), p.object("ROLE")),
        (missing.object("DB"), p.object("DB")),
        (missing.key_path(), p.key_path()),
        (missing.prefix(), p.prefix()),
        (missing.prefix(), format!("{}/nested", p.prefix())),
        (missing.prefix(), p.release.prefix.clone()),
    ] {
        insert(&candidate.plan.spec.replace(&from, &to));
        assert_eq!(
            registry::change(&p, &job, Change::VerifyAbsent, &[]).await,
            Err(Failure::Stop("registry_conflict"))
        );
        assert_eq!(
            registry::change(&p, &job, Change::Register, &[]).await,
            Err(Failure::Stop("registry_conflict"))
        );
    }
}

#[tokio::test]
async fn concurrent_changes_skips_and_writer_denials_never_report_success() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let source = Source::start(&mut cfg);
    let job = new_job(&cfg);
    let p = cfg.place("finance").unwrap();
    let conflict = Err(Failure::Stop("registry_conflict"));
    for change in [Change::Activate, Change::Update, Change::Detach] {
        assert_eq!(registry::change(&p, &job, change, &[]).await, conflict);
    }
    source.sql("INSERT INTO walshadow.tenant(id,dbname) VALUES ('manual','finance')");
    assert_eq!(
        registry::change(&p, &job, Change::Register, &[]).await,
        conflict
    );
    source.sql(
        "UPDATE walshadow.tenant SET dbname='unrelated' WHERE id='manual';
                INSERT INTO walshadow.tenant(id,dbname) VALUES ('another','other')",
    );
    for count in [2, 3] {
        if count == 3 {
            source.sql("INSERT INTO walshadow.tenant(id,dbname) VALUES ('third','third')");
        }
        assert_eq!(
            registry::change(&p, &job, Change::Register, &[]).await,
            Err(Failure::Stop("capacity_exceeded"))
        );
    }
    source.sql("DELETE FROM walshadow.tenant WHERE id IN ('third','manual','another');
                CREATE FUNCTION ignore_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
                CREATE TRIGGER ignore_change BEFORE INSERT OR UPDATE ON walshadow.tenant FOR EACH ROW EXECUTE FUNCTION ignore_change()");
    assert_eq!(
        registry::change(&p, &job, Change::Register, &[]).await,
        conflict
    );
    source.sql("ALTER TABLE walshadow.tenant DISABLE TRIGGER ignore_change");
    source.sql(
        "CREATE FUNCTION rewrite_change() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN NEW.state := 'active'; RETURN NEW; END $$;
                CREATE TRIGGER rewrite_change BEFORE INSERT ON walshadow.tenant
                FOR EACH ROW EXECUTE FUNCTION rewrite_change()",
    );
    assert_eq!(
        registry::change(&p, &job, Change::Register, &[]).await,
        conflict
    );
    assert_eq!(source.sql("SELECT count(*) FROM walshadow.tenant"), "0");
    source.sql("DROP TRIGGER rewrite_change ON walshadow.tenant");
    registry::change(&p, &job, Change::Register, &[])
        .await
        .unwrap();
    source.sql("ALTER TABLE walshadow.tenant ENABLE TRIGGER ignore_change");
    assert_eq!(
        registry::change(&p, &job, Change::Activate, &[]).await,
        conflict
    );
    assert_eq!(
        registry::change(&p, &job, Change::Update, &[]).await,
        conflict
    );
    source.sql("ALTER TABLE walshadow.tenant DISABLE TRIGGER ignore_change");
    registry::change(&p, &job, Change::Activate, &[])
        .await
        .unwrap();
    assert_eq!(
        registry::change(&p, &job, Change::Register, &[]).await,
        conflict
    );
    source.sql(
        "ALTER TABLE walshadow.tenant ALTER COLUMN spec DROP NOT NULL;
                UPDATE walshadow.tenant SET spec = NULL",
    );
    assert_eq!(
        registry::change(&p, &job, Change::Check, &[]).await,
        Err(Failure::Retry("registry_unavailable"))
    );
    source.sql("REVOKE SELECT ON walshadow.tenant FROM registry_writer");
    assert_eq!(
        registry::change(&p, &job, Change::Check, &[]).await,
        Err(Failure::Retry("registry_unavailable"))
    );
    assert_eq!(
        source.sql("SELECT state FROM walshadow.tenant WHERE id='acme'"),
        "active"
    );
}

#[tokio::test]
async fn registry_and_preflight_verify_the_private_source_ca() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let ca = dir.path().join("postgres-ca.crt");
    let cert = |args: &[&str]| {
        success(
            Command::new("openssl")
                .env_clear()
                .current_dir(dir.path())
                .args(args)
                .output()
                .unwrap(),
        );
    };
    cert(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=Fixture CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-keyout",
        "ca.key",
        "-out",
        "postgres-ca.crt",
    ]);
    cert(&[
        "req",
        "-new",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    ]);
    fs::write(
        dir.path().join("extensions"),
        "subjectAltName=IP:127.0.0.1\n",
    )
    .unwrap();
    cert(&[
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-days",
        "1",
        "-CA",
        "postgres-ca.crt",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-extfile",
        "extensions",
        "-out",
        "server.crt",
    ]);
    let mut cfg = config(dir.path());
    let source = Source::start(&mut cfg);
    let data = source.0.path().join("pg");
    for (name, user) in [("registry", "registry_writer"), ("preflight", "inspector")] {
        let password = Uuid::new_v4().to_string();
        source.sql(&format!("ALTER ROLE {user} PASSWORD '{password}'"));
        fs::write(
            dir.path().join(format!("east-{name}.json")),
            json!({"username":user, "password":password}).to_string(),
        )
        .unwrap();
    }
    fs::write(
        data.join("pg_hba.conf"),
        "local all fixture trust\n\
         hostssl postgres registry_writer 127.0.0.1/32 scram-sha-256\n\
         hostssl finance inspector 127.0.0.1/32 scram-sha-256\n",
    )
    .unwrap();
    for file in ["server.crt", "server.key"] {
        fs::copy(dir.path().join(file), data.join(file)).unwrap();
    }
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let options = format!(
        "-F -c listen_addresses=127.0.0.1 -k {} -p {port} -c ssl=on -c wal_level=logical -c shared_buffers=16MB",
        source.0.path().display()
    );
    success(
        Command::new("pg_ctl")
            .arg("-D")
            .arg(&data)
            .arg("-l")
            .arg(source.0.path().join("log"))
            .args(["restart", "-m", "fast", "-o", &options, "-w"])
            .output()
            .unwrap(),
    );
    let cluster = cfg.inventory.clusters.get_mut("east").unwrap();
    cluster.host = "127.0.0.1".into();
    cluster.port = port;
    cfg.validate().unwrap();
    let job = new_job(&cfg);
    let p = cfg.place("finance").unwrap();
    let report = registry::check_source(&p, &job, &[]).await.unwrap();
    assert!(!report.blocked());
    assert_eq!(report.selected_tables, 1);
    registry::change(&p, &job, Change::Register, &[])
        .await
        .unwrap();
    fs::remove_file(ca).unwrap();
    assert_eq!(
        registry::change(&p, &job, Change::Activate, &[]).await,
        Err(Failure::Retry("source_unavailable"))
    );
}
