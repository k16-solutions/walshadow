mod cloud;
mod postgres;

use std::path::Path;

use axum::http::StatusCode;
use serde_json::{Value, json};
use tempfile::TempDir;
use uuid::Uuid;

use crate::config::{Config, Selection, Table};
use crate::model::{Command, Create, Failure, Job, State, Step, Update};
use crate::store::{Call, Error, Request, Store};

const OPS: &str = "system:serviceaccount:data:operations";
const PRODUCT: &str = "system:serviceaccount:product:backend";

fn config(dir: &Path) -> Config {
    Config::load(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures")
            .as_path(),
        dir.into(),
    )
    .unwrap()
}

fn selection() -> Selection {
    Selection {
        tier: "standard".into(),
        tables: Some(vec![Table {
            schema: "public".into(),
            name: "orders".into(),
        }]),
    }
}

fn create(key: Uuid, db: &str, tier: &str) -> Request {
    Request::Write(
        key,
        Command::Create(Create {
            dbname: db.into(),
            tier: tier.into(),
            tables: selection().tables,
        }),
    )
}

fn call(
    store: &Store,
    cfg: &Config,
    actor: &str,
    tenant: &str,
    request: Request,
) -> Result<Value, Error> {
    let call = Call {
        actor,
        target: Some(tenant),
        action: "test",
        request: Ok(request),
    };
    store.call(cfg, call, 1000).map(|(_, value)| value)
}

fn new_job(cfg: &Config) -> Job {
    let p = cfg.place("finance").unwrap();
    Job::new(&p, OPS, p.plan(selection(), None).unwrap(), 1000)
}

#[test]
fn shared_contract_and_inventory_are_one_approved_placement() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let p = cfg.place("finance").unwrap();
    assert!(cfg.place("postgres").is_none());
    assert_eq!(p.cluster, "east");
    assert_eq!(cfg.place("support").unwrap().cluster, "west");
    assert_ne!(
        cfg.place("billing").unwrap().object("DB"),
        cfg.place("analytics").unwrap().object("DB")
    );
    assert_eq!(
        p.key_name(),
        "walshadow/staging/ws-east/tenant/acme/snowflake-key"
    );
    let plan = p.plan(selection(), None).unwrap();
    let spec: toml::Table = toml::from_str(&plan.spec).unwrap();
    assert!(
        spec.get("dbname").is_none()
            && spec.get("state").is_none()
            && spec.get("snowflake_policy").is_none()
    );
    let row = (
        p.id.to_string(),
        p.dbname.to_string(),
        plan.spec,
        "detached".to_string(),
    );
    let decls = walshadow::tenant::decls_from_rows(&[row]).unwrap();
    assert_eq!(decls[0].desired, walshadow::tenant::Desired::Detached);
    let root = decls[0].to_fragment();
    walshadow::tenant::check::validate(&root).unwrap();
    assert_eq!(
        spec["snowflake"]["auth"]["private_key_file"].as_str(),
        Some("/run/secrets/walshadow/acme.p8")
    );
    assert_eq!(
        spec["snowflake"]["account_url"].as_str(),
        Some("https://example-staging.snowflakecomputing.com/")
    );
    assert_eq!(
        spec["snowflake"]["stage"]["prefix"].as_str(),
        Some("walshadow/ws-east/acme")
    );
    assert_eq!(spec["snowflake"]["warehouse"].as_str(), Some("WS_STANDARD"));
    assert_eq!(
        spec["table"]["public"]["orders"]["replicate"].as_bool(),
        Some(true)
    );
    assert_eq!(spec["stream"]["replicate_all"].as_bool(), Some(false));
    assert!(!p.validate_selection(&Selection {
        tier: "standard".into(),
        tables: Some(vec![])
    }));
    let mut bad = selection();
    bad.tables.as_mut().unwrap()[0].name = "*".into();
    assert!(!p.validate_selection(&bad));
    let mut shared: Value =
        serde_json::from_str(include_str!("../../fixtures/tenant-api.json")).unwrap();
    shared["stage"]["secret"] = json!("forbidden");
    assert!(serde_json::from_value::<crate::config::Shared>(shared).is_err());
}

#[test]
fn approved_key_and_registry_schema_are_required_for_the_same_placement() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let job = new_job(&cfg);
    let mut shared: Value =
        serde_json::from_str(include_str!("../../fixtures/tenant-api.json")).unwrap();
    shared.as_object_mut().unwrap().remove("tenant_key_arn");
    assert!(serde_json::from_value::<crate::config::Shared>(shared.clone()).is_err());
    shared["tenant_key_arn"] = json!(42);
    assert!(serde_json::from_value::<crate::config::Shared>(shared).is_err());
    let arn = cfg.shared.tenant_key_arn.clone();
    for invalid in [
        cfg.shared.stage.kms_key_arn.clone(),
        arn.replace("us-east-2", "us-east-1"),
        arn.replace("123456789012", "999999999999"),
        arn.replace("123456789012", "bad"),
        arn.replace("key/", "alias/"),
        format!("{arn}/extra"),
        "arn:aws:kms:us-east-2:123456789012:key/mrk-xyz".into(),
    ] {
        cfg.shared.tenant_key_arn = invalid;
        assert!(cfg.validate().is_err());
    }
    cfg.shared.tenant_key_arn = format!(
        "arn:aws:kms:us-east-2:123456789012:key/mrk-{}",
        "a".repeat(32)
    );
    cfg.validate().unwrap();
    assert!(!job.matches(&cfg.place("finance").unwrap()));
    cfg.shared.tenant_key_arn = arn;
    assert_eq!(cfg.inventory.clusters["east"].registry_schema, "walshadow");
    for invalid in [
        "",
        "MixedCase",
        "pg_registry",
        "1schema",
        "public.tenant",
        "one\";DROP",
        &"a".repeat(64),
    ] {
        cfg.inventory
            .clusters
            .get_mut("east")
            .unwrap()
            .registry_schema = invalid.into();
        assert!(cfg.validate().is_err());
    }
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .registry_schema = "order".into();
    cfg.validate().unwrap();
    assert!(!job.matches(&cfg.place("finance").unwrap()));
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .external_secret = "ws-east-walshadow-source".into();
    assert!(cfg.validate().is_err());
}

#[test]
fn ambiguous_inventory_and_untrusted_names_fail_closed() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cases: Vec<fn(&mut Config)> = vec![
        |c| c.shared.environment = "production".into(),
        |c| c.inventory.tiers.clear(),
        |c| c.inventory.prometheus_url.push_str("#fragment"),
        |c| c.inventory.tiers.get_mut("standard").unwrap().max_bytes = 0,
        |c| {
            let grant = c.inventory.callers.remove(OPS).unwrap();
            c.inventory.callers.insert("operations".into(), grant);
        },
        |c| c.shared.clusters.get_mut("east").unwrap().prefix = "walshadow/ws-west".into(),
        |c| c.shared.stage.root_prefix = "../".into(),
        |c| c.shared.snowflake.account = "valid.bad-host.net".into(),
        |c| c.shared.snowflake.provisioner_role = "ACCOUNTADMIN".into(),
        |c| c.shared.snowflake.network_policy = "POLICY; DROP ROLE X".into(),
        |c| {
            c.shared.snowflake.provisioner_secret_name =
                "walshadow/staging/ws-east/tenant/acme/snowflake-key".into()
        },
        |c| c.inventory.clusters.get_mut("east").unwrap().tenant_limit = 0,
        |c| c.inventory.clusters.get_mut("east").unwrap().capacity = 501,
        |c| c.inventory.clusters.get_mut("east").unwrap().pg_major = 15,
        |c| {
            c.inventory
                .clusters
                .get_mut("east")
                .unwrap()
                .registry_secret_name = "walshadow/staging/ws-west/api/registry-east".into()
        },
        |c| {
            c.inventory
                .clusters
                .get_mut("east")
                .unwrap()
                .preflight_secret_name = "walshadow/staging/ws-east/source/postgres".into()
        },
        |c| {
            c.shared.clusters.get_mut("east").unwrap().namespace =
                "walshadow-tenant-api-staging".into()
        },
        |c| {
            c.shared.clusters.get_mut("east").unwrap().namespace = "ws-west".into();
            c.inventory
                .clusters
                .get_mut("east")
                .unwrap()
                .external_secret = "ws-west-walshadow-keys".into();
        },
        |c| {
            c.inventory
                .clusters
                .get_mut("west")
                .unwrap()
                .clients
                .get_mut("support")
                .unwrap()
                .tenant = "acme".into()
        },
        |c| {
            c.inventory
                .clusters
                .get_mut("west")
                .unwrap()
                .clients
                .get_mut("support")
                .unwrap()
                .tenant = "../".into()
        },
        |c| {
            c.inventory
                .clusters
                .get_mut("west")
                .unwrap()
                .clients
                .get_mut("support")
                .unwrap()
                .secondary_public_key = Some("invalid".into())
        },
        |c| {
            let clients = &mut c.inventory.clusters.get_mut("west").unwrap().clients;
            let entry = clients.remove("support").unwrap();
            clients.insert("finance".into(), entry);
        },
        |c| {
            c.inventory
                .callers
                .get_mut(OPS)
                .unwrap()
                .tenants
                .insert("*".into());
        },
        |c| {
            c.shared.clusters.remove("west");
        },
    ];
    for (i, case) in cases.iter().enumerate() {
        let mut cfg = config(dir.path());
        case(&mut cfg);
        assert!(cfg.validate().is_err(), "accepted case {i}");
    }
}

#[test]
fn journal_replays_without_double_charge_or_scope_leaks() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let path = dir.path().join("journal");
    let key = Uuid::new_v4();
    let db = Store::open(&path, "staging").unwrap();
    assert!(Store::open(&path, "staging").is_err());
    let first = call(
        &db,
        &cfg,
        PRODUCT,
        "acme",
        create(key, "finance", "standard"),
    )
    .unwrap();
    assert_eq!(first["state"], "provisioning");
    assert_eq!(
        first,
        call(
            &db,
            &cfg,
            PRODUCT,
            "acme",
            create(key, "finance", "standard")
        )
        .unwrap()
    );
    assert_eq!(
        call(&db, &cfg, PRODUCT, "acme", create(key, "finance", "large")),
        Err(Error(StatusCode::CONFLICT, "idempotency_conflict"))
    );
    assert_eq!(
        call(&db, &cfg, PRODUCT, "acme-2", Request::Get),
        Err(crate::store::DENIED)
    );
    assert_eq!(
        call(
            &db,
            &cfg,
            PRODUCT,
            "acme",
            Request::Write(Uuid::new_v4(), Command::Offboard)
        ),
        Err(crate::store::DENIED)
    );
    call(&db, &cfg, OPS, "acme-2", create(key, "billing", "standard")).unwrap();
    assert_eq!(
        call(
            &db,
            &cfg,
            OPS,
            "acme_2",
            create(Uuid::new_v4(), "analytics", "standard")
        ),
        Err(Error(StatusCode::CONFLICT, "capacity_exceeded"))
    );
    call(
        &db,
        &cfg,
        OPS,
        "west",
        create(Uuid::new_v4(), "support", "large"),
    )
    .unwrap();
    let list = call(&db, &cfg, PRODUCT, "", Request::List).unwrap();
    assert_eq!(list["tenants"], json!([first]));
    let all = call(&db, &cfg, OPS, "", Request::List).unwrap();
    assert_eq!(all["tenants"].as_array().unwrap().len(), 3);
    assert_eq!(
        call(&db, &cfg, OPS, "acme_2", Request::Get),
        Err(Error(StatusCode::NOT_FOUND, "not_found"))
    );
    assert!(!list.to_string().contains("snowflake-key"));
    let (job, _) = db.take(1000).unwrap().unwrap();
    drop(db);
    assert!(Store::open(&path, "production").is_err());
    let db = Store::open(&path, "staging").unwrap();
    let (mut resumed, seats) = db.take(1000).unwrap().unwrap();
    assert_eq!(resumed.owner, job.owner);
    assert_eq!(seats.len(), 2);
    resumed.fail(Failure::Stop("preflight_blocked"), 1001);
    db.checkpoint(resumed, 1001).unwrap();
    assert!(
        db.metrics(1100)
            .unwrap()
            .contains("walshadow_tenant_api_failed 1")
    );
    let view = call(
        &db,
        &cfg,
        PRODUCT,
        "acme",
        Request::Write(Uuid::new_v4(), Command::Retry),
    )
    .unwrap();
    assert_eq!(view["step"], "preflight");
    let audit = rusqlite::Connection::open(&path).unwrap();
    let denied: i64 = audit
        .query_row(
            "SELECT count(*) FROM audit WHERE actor=? AND result='denied'",
            [PRODUCT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(denied, 2);
    assert!(audit.execute("DELETE FROM audit", []).is_err());
    assert!(audit.execute("UPDATE audit SET actor='other'", []).is_err());
}

#[test]
fn inventory_drift_cannot_redirect_cleanup_or_rebind_an_update() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let mut job = new_job(&cfg);
    job.state = State::Active;
    job.step = Step::Monitor;
    job.applied = Some(job.plan.clone());
    cfg.inventory.tiers.get_mut("large").unwrap().ack_after = "outbox".into();
    let command = Command::Update(Update {
        tier: Some("large".into()),
        tables: None,
    });
    assert_eq!(
        job.request(&cfg.place("finance").unwrap(), OPS, &command, 5),
        Err("restart_or_resync_required")
    );
    cfg.shared.stage.bucket = "other-bucket".into();
    assert_eq!(
        job.request(&cfg.place("finance").unwrap(), OPS, &Command::Offboard, 6),
        Err("placement_changed")
    );
}

#[test]
fn failures_back_off_then_resume_at_the_same_step() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let mut job = new_job(&cfg);
    job.step = Step::WriteKey;
    for wait in [5, 10, 20, 40] {
        job.fail(Failure::Retry("timeout"), 100);
        assert_eq!(job.due, Some(100 + wait));
    }
    job.fail(Failure::Retry("timeout"), 200);
    assert_eq!(job.due, None);
    assert_eq!(job.state, State::Failed);
    job.request(&cfg.place("finance").unwrap(), OPS, &Command::Retry, 201)
        .unwrap();
    assert_eq!(job.step, Step::WriteKey);
    assert_eq!(job.attempts, 0);
    assert_eq!(job.due, Some(201));
}

#[test]
fn refused_operations_and_interrupted_creates_have_safe_exits() {
    use crate::config::Action;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let p = cfg.place("finance").unwrap();
    for (step, cleanup) in [
        (Step::Preflight, Some(Step::Idle)),
        (Step::CheckStage, Some(Step::Idle)),
        (Step::WriteKey, Some(Step::DeleteKey)),
        (Step::Provision, Some(Step::Drop)),
        (Step::Register, Some(Step::Remove)),
        (Step::Activate, None),
    ] {
        let mut job = new_job(&cfg);
        job.step = step;
        job.fail(Failure::Stop("interrupted"), 1010);
        let res = job.request(&p, OPS, &Command::Offboard, 1011);
        if let Some(cleanup) = cleanup {
            res.unwrap();
            assert_eq!(job.step, cleanup);
            if cleanup == Step::Idle {
                assert_eq!(job.state, State::Offboarded);
            } else {
                job.fail(Failure::Stop("interrupted"), 1012);
                assert_eq!(
                    job.request(&p, OPS, &Command::Detach, 1013),
                    Err("offboarding_in_progress")
                );
            }
        } else {
            assert_eq!(res, Err("invalid_transition"));
        }
    }
    for (step, resume) in [
        (Step::AwaitSync, Step::Refresh),
        (Step::AwaitPurge, Step::AwaitDeletion),
    ] {
        let mut job = new_job(&cfg);
        job.step = step;
        job.fail(Failure::Stop("timeout"), 1010);
        job.request(&p, OPS, &Command::Retry, 1011).unwrap();
        assert_eq!(job.step, resume);
    }
    let mut job = new_job(&cfg);
    job.state = State::Active;
    job.step = Step::Monitor;
    job.applied = Some(job.plan.clone());
    let update = Command::Update(Update {
        tables: None,
        tier: None,
    });
    assert_eq!(job.request(&p, OPS, &update, 1020), Err("empty_update"));
    assert_eq!(
        job.request(&p, OPS, &Command::Attach, 1021),
        Err("invalid_transition")
    );
    job.fail(Failure::Retry("metrics_unavailable"), 1022);
    assert_eq!(job.due, Some(1052));
    assert_eq!(job.state, State::Registered);
    job.fail(Failure::Stop("placement_changed"), 1023);
    assert_eq!(job.state, State::Failed);
    assert_eq!(job.action, Action::Create);
    let mut all = Job::new(
        &p,
        OPS,
        p.plan(
            Selection {
                tier: "standard".into(),
                tables: None,
            },
            None,
        )
        .unwrap(),
        1000,
    );
    all.applied = Some(all.plan.clone());
    all.state = State::Active;
    all.step = Step::Monitor;
    all.request(
        &p,
        OPS,
        &Command::Update(Update {
            tables: selection().tables,
            tier: None,
        }),
        1024,
    )
    .unwrap();
    assert!(all.plan.spec.contains("replicate_all = false"));
}

#[test]
fn journal_conflicts_and_corrupt_records_fail_closed() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let path = dir.path().join("jobs.db");
    let db = Store::open(&path, "staging").unwrap();
    let op = || create(Uuid::new_v4(), "finance", "standard");
    call(&db, &cfg, PRODUCT, "acme", op()).unwrap();
    assert_eq!(
        call(&db, &cfg, PRODUCT, "acme", op()),
        Err(Error(StatusCode::CONFLICT, "tenant_exists"))
    );
    cfg.inventory
        .callers
        .get_mut(PRODUCT)
        .unwrap()
        .actions
        .remove(&crate::config::Action::Read);
    for req in [Request::Get, Request::List] {
        assert_eq!(
            call(&db, &cfg, PRODUCT, "acme", req),
            Err(crate::store::DENIED)
        );
    }
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.step = Step::Monitor;
    job.state = State::Active;
    job.applied = Some(job.plan.clone());
    db.checkpoint(job, 1001).unwrap();
    let (mut observed, _) = db.take(1001).unwrap().unwrap();
    call(
        &db,
        &cfg,
        OPS,
        "acme",
        Request::Write(Uuid::new_v4(), Command::Detach),
    )
    .unwrap();
    observed.fail(Failure::Retry("timeout"), 1001);
    db.checkpoint(observed, 1001).unwrap();
    assert_eq!(
        call(&db, &cfg, OPS, "acme", Request::Get).unwrap()["step"],
        "detach"
    );
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE jobs SET body=json_remove(body,'$.plan') WHERE id='acme'",
        [],
    )
    .unwrap();
    assert_eq!(
        call(&db, &cfg, OPS, "acme", Request::Get),
        Err(crate::store::UNAVAILABLE)
    );
    conn.execute("DROP TABLE audit", []).unwrap();
    assert_eq!(
        call(
            &db,
            &cfg,
            OPS,
            "west",
            create(Uuid::new_v4(), "support", "standard")
        ),
        Err(crate::store::UNAVAILABLE)
    );
    let count: i64 = conn
        .query_row("SELECT count(*) FROM jobs WHERE id='west'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn invalid_selections_and_corrupt_applied_plans_never_reach_preflight() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    let key = Uuid::new_v4();
    let bad = Command::Create(Create {
        dbname: "finance".into(),
        tier: "standard".into(),
        tables: Some(vec![]),
    });
    assert_eq!(
        call(&db, &cfg, OPS, "acme", Request::Write(key, bad)),
        Err(Error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_selection"))
    );
    assert!(db.take(1000).unwrap().is_none());
    call(&db, &cfg, OPS, "acme", create(key, "finance", "standard")).unwrap();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.step = Step::Monitor;
    job.state = State::Active;
    job.applied = Some(job.plan.clone());
    let p = cfg.place("finance").unwrap();
    let update = |tables| {
        Command::Update(Update {
            tier: None,
            tables: Some(tables),
        })
    };
    assert_eq!(
        job.request(&p, OPS, &update(vec![]), 1001),
        Err("invalid_selection")
    );
    job.applied.as_mut().unwrap().spec = "[invalid".into();
    assert_eq!(
        job.request(&p, OPS, &update(selection().tables.unwrap()), 1001),
        Err("invalid_spec")
    );
    assert_eq!(job.step, Step::Monitor);
}

#[test]
fn journal_read_failures_cannot_bypass_capacity_or_idempotency() {
    use crate::store::UNAVAILABLE;

    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let path = dir.path().join("jobs.db");
    let db = Store::open(&path, "staging").unwrap();
    let con = rusqlite::Connection::open(&path).unwrap();
    let key = Uuid::new_v4();
    let submit = || call(&db, &cfg, OPS, "acme", create(key, "finance", "standard"));
    submit().unwrap();
    con.execute_batch(
        "ALTER TABLE jobs RENAME TO saved_jobs;
         CREATE VIEW jobs AS SELECT CAST(id AS BLOB) AS id,body,busy,cluster,dbname,state,due FROM saved_jobs;"
    ).unwrap();
    assert!(matches!(db.take(1000), Err(UNAVAILABLE)));
    con.execute_batch(
        "DROP VIEW jobs;
         ALTER TABLE saved_jobs RENAME TO jobs;
         DROP TABLE requests;",
    )
    .unwrap();
    assert_eq!(submit(), Err(UNAVAILABLE));
    assert_eq!(db.take(1000).unwrap().unwrap().0.revision, 1);
    con.execute_batch("DROP TABLE jobs").unwrap();
    assert_eq!(call(&db, &cfg, OPS, "acme", Request::Get), Err(UNAVAILABLE));
}

#[test]
fn reject_unapproved_table_rules() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let p = cfg.place("finance").unwrap();
    for (schema, name) in [
        ("information_schema", "columns"),
        ("WALSHADOW_INTERNAL", "own"),
        ("pg_catalog", "pg_authid"),
        ("public", "orders;"),
        ("public", "%"),
        ("public", "*"),
    ] {
        let mut s = selection();
        s.tables = Some(vec![Table {
            schema: schema.into(),
            name: name.into(),
        }]);
        assert!(p.plan(s, None).is_err());
    }
    let mut s = selection();
    let tables = s.tables.as_mut().unwrap();
    tables.push(tables[0].clone());
    assert!(p.plan(s, None).is_err());
}

#[test]
fn journal_rolls_back_claims_and_writes_when_audit_or_storage_fails() {
    use crate::store::UNAVAILABLE;

    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let path = dir.path().join("jobs.db");
    let db = Store::open(&path, "staging").unwrap();
    let con = rusqlite::Connection::open(&path).unwrap();
    let deny_insert = |table| {
        con.execute_batch(&format!(
        "CREATE TRIGGER fault BEFORE INSERT ON {table} BEGIN SELECT raise(ABORT, 'denied'); END;"
    )).unwrap()
    };
    let recover = || con.execute_batch("DROP TRIGGER fault").unwrap();
    let key = Uuid::new_v4();
    let write = || {
        call(
            &db,
            &cfg,
            PRODUCT,
            "acme",
            create(key, "finance", "standard"),
        )
    };
    for table in ["jobs", "requests", "audit"] {
        deny_insert(table);
        assert_eq!(write(), Err(UNAVAILABLE));
        recover();
        let rows: i64 = con.query_row(
            "SELECT (SELECT count(*) FROM requests) + (SELECT count(*) FROM jobs) + (SELECT count(*) FROM audit)",
            [], |row| row.get(0)
        ).unwrap();
        assert_eq!(rows, 0);
    }
    write().unwrap();
    deny_insert("audit");
    assert!(matches!(db.take(1000), Err(UNAVAILABLE)));
    recover();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.step = Step::Monitor;
    job.state = State::Registered;
    deny_insert("audit");
    assert_eq!(db.checkpoint(job.clone(), 1001), Err(UNAVAILABLE));
    assert_eq!(call(&db, &cfg, OPS, "acme", Request::Get), Err(UNAVAILABLE));
    recover();
    assert_eq!(
        call(&db, &cfg, OPS, "acme", Request::Get).unwrap()["step"],
        "preflight"
    );
    db.checkpoint(job, 1001).unwrap();
    let (mut monitor, _) = db.take(1002).unwrap().unwrap();
    monitor.due = Some(1017);
    db.checkpoint(monitor, 1002).unwrap();
    let events: i64 = con
        .query_row("SELECT count(*) FROM audit WHERE action='step'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(events, 2);
    con.execute("ALTER TABLE jobs DROP COLUMN cluster", [])
        .unwrap();
    assert!(matches!(db.take(1017), Err(UNAVAILABLE)));
    drop(db);
    deny_insert("settings");
    assert!(Store::open(&path, "staging").is_err());
    recover();
    con.execute_batch(
        "DELETE FROM settings;
         CREATE TRIGGER ignore_environment BEFORE INSERT ON settings BEGIN SELECT raise(IGNORE); END;"
    ).unwrap();
    assert!(Store::open(&path, "staging").is_err());
}

#[test]
fn replays_and_retries_recheck_the_callers_scope() {
    use crate::store::DENIED;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    let key = Uuid::new_v4();
    let op = || create(key, "finance", "standard");
    call(&db, &cfg, PRODUCT, "acme", op()).unwrap();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.fail(Failure::Stop("preflight_blocked"), 1000);
    db.checkpoint(job, 1000).unwrap();
    cfg.inventory
        .callers
        .get_mut(PRODUCT)
        .unwrap()
        .tiers
        .clear();
    for command in [op(), Request::Write(Uuid::new_v4(), Command::Retry)] {
        assert_eq!(call(&db, &cfg, PRODUCT, "acme", command), Err(DENIED));
    }
    assert!(db.take(1001).unwrap().is_none());
    cfg.inventory
        .callers
        .get_mut(PRODUCT)
        .unwrap()
        .actions
        .remove(&crate::config::Action::Read);
    assert!(cfg.validate().is_err());
    assert_eq!(call(&db, &cfg, PRODUCT, "acme", op()), Err(DENIED));
}

#[test]
fn audit_retention_expires_only_old_rows_after_upgrading_the_journal() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let path = dir.path().join("jobs.db");
    drop(Store::open(&path, "staging").unwrap());
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "DROP TRIGGER audit_retain; DROP TRIGGER audit_delete;
        CREATE TRIGGER audit_delete BEFORE DELETE ON audit
        BEGIN SELECT raise(ABORT,'audit is append only'); END;",
    )
    .unwrap();
    let insert = "INSERT INTO audit(seq,at,actor,action,result,details) VALUES(?,1,'actor','list','ok','null')";
    for seq in [1, 2, 100000] {
        conn.execute(insert, [seq]).unwrap();
    }
    drop(Store::open(&path, "staging").unwrap());
    conn.execute(insert, [100001]).unwrap();
    let kept: i64 = conn
        .query_row("SELECT min(seq) FROM audit", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kept, 2);
    assert!(conn.execute("DELETE FROM audit", []).is_err());
    assert!(conn.execute("UPDATE audit SET result='bad'", []).is_err());
}

#[test]
fn repeated_update_and_detach_keep_the_current_operation() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    call(
        &db,
        &cfg,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.applied = Some(job.plan.clone());
    job.state = State::Priming;
    job.step = Step::Monitor;
    db.checkpoint(job, 1000).unwrap();
    assert!(
        db.metrics(2000)
            .unwrap()
            .contains("oldest_operation_seconds 0")
    );
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.fail(Failure::Retry("metrics_unavailable"), 1001);
    db.checkpoint(job, 1001).unwrap();
    assert!(
        db.metrics(2001)
            .unwrap()
            .contains("oldest_operation_seconds 1001")
    );
    let (mut job, _) = db.take(1031).unwrap().unwrap();
    job.state = State::Active;
    job.error = None;
    db.checkpoint(job, 1031).unwrap();
    assert!(
        db.metrics(2001)
            .unwrap()
            .contains("oldest_operation_seconds 0")
    );
    let key = Uuid::new_v4();
    let change = || {
        Request::Write(
            key,
            Command::Update(Update {
                tier: Some("large".into()),
                tables: None,
            }),
        )
    };
    let view = call(&db, &cfg, OPS, "acme", change()).unwrap();
    assert_eq!(view, call(&db, &cfg, OPS, "acme", change()).unwrap());
    cfg.inventory
        .callers
        .get_mut(OPS)
        .unwrap()
        .tiers
        .remove("large");
    assert_eq!(
        call(&db, &cfg, OPS, "acme", change()),
        Err(crate::store::DENIED)
    );
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.fail(Failure::Stop("preflight_blocked"), 1001);
    db.checkpoint(job, 1001).unwrap();
    let key = Uuid::new_v4();
    let detach = || Request::Write(key, Command::Detach);
    let view = call(&db, &cfg, OPS, "acme", detach()).unwrap();
    assert_eq!(view, call(&db, &cfg, OPS, "acme", detach()).unwrap());
    assert_eq!(view["operation"], "detach");
    assert_eq!(view["selection"]["tier"], "standard");
}

#[test]
fn preflight_rejection_does_not_hold_the_last_seat_and_retries_recheck_capacity() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    cfg.inventory.clusters.get_mut("east").unwrap().capacity = 1;
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    call(
        &db,
        &cfg,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.fail(Failure::Stop("preflight_blocked"), 1000);
    db.checkpoint(job, 1000).unwrap();
    call(
        &db,
        &cfg,
        OPS,
        "acme-2",
        create(Uuid::new_v4(), "billing", "standard"),
    )
    .unwrap();
    for op in [
        create(Uuid::new_v4(), "finance", "standard"),
        Request::Write(Uuid::new_v4(), Command::Retry),
    ] {
        assert_eq!(
            call(&db, &cfg, OPS, "acme", op),
            Err(Error(StatusCode::CONFLICT, "capacity_exceeded"))
        );
    }
    let (mut job, seats) = db.take(1000).unwrap().unwrap();
    assert_eq!(seats, vec!["acme-2"]);
    job.action = crate::config::Action::Offboard;
    job.state = State::Offboarding;
    job.step = Step::AwaitDeletion;
    job.due = Some(4600);
    db.checkpoint(job, 1001).unwrap();
    let resumed = call(
        &db,
        &cfg,
        OPS,
        "acme",
        Request::Write(Uuid::new_v4(), Command::Retry),
    )
    .unwrap();
    assert_eq!(resumed["step"], "preflight");
}

#[test]
fn journal_reserves_installed_keys_even_when_inventory_forgets_their_owner() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let path = dir.path().join("api.db");
    let (secondary, _) = crate::key::key_pair().unwrap();
    let (primary, _) = crate::key::key_pair().unwrap();
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .get_mut("finance")
        .unwrap()
        .secondary_public_key = Some(secondary.clone());
    cfg.validate().unwrap();
    let db = Store::open(&path, "staging").unwrap();
    let view = call(
        &db,
        &cfg,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    assert!(!view.to_string().contains("fingerprint"));
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    assert_eq!(
        job.secondary_fingerprint,
        Some(crate::key::public_fingerprint(&secondary).unwrap())
    );
    job.public_key = Some(primary.clone());
    job.step = Step::Provision;
    job.fail(Failure::Stop("interrupted"), 1001);
    db.checkpoint(job, 1001).unwrap();
    drop(db);
    let db = Store::open(&path, "staging").unwrap();
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .remove("finance");
    for grant in cfg.inventory.callers.values_mut() {
        grant.tenants.remove("acme");
    }
    cfg.inventory.callers.remove(PRODUCT);
    for key in [secondary, primary] {
        cfg.inventory
            .clusters
            .get_mut("west")
            .unwrap()
            .clients
            .get_mut("support")
            .unwrap()
            .secondary_public_key = Some(key);
        cfg.validate().unwrap();
        assert_eq!(
            call(
                &db,
                &cfg,
                OPS,
                "west",
                create(Uuid::new_v4(), "support", "standard")
            ),
            Err(Error(StatusCode::CONFLICT, "key_reserved"))
        );
    }
    let con = rusqlite::Connection::open(&path).unwrap();
    con.execute(
        "UPDATE jobs SET body=json_remove(body,'$.secondary_fingerprint','$.public_key')",
        [],
    )
    .unwrap();
    assert_eq!(
        call(&db, &config(dir.path()), OPS, "acme", Request::Get),
        Err(crate::store::UNAVAILABLE)
    );
    assert_eq!(
        call(
            &db,
            &cfg,
            OPS,
            "west",
            create(Uuid::new_v4(), "support", "standard")
        ),
        Err(Error(StatusCode::CONFLICT, "key_reserved"))
    );
    con.execute_batch("DROP INDEX live_database; ALTER TABLE jobs DROP COLUMN state")
        .unwrap();
    assert_eq!(
        call(
            &db,
            &cfg,
            OPS,
            "west",
            create(Uuid::new_v4(), "support", "standard")
        ),
        Err(crate::store::UNAVAILABLE)
    );
}

#[test]
fn only_canonical_subject_public_key_info_is_accepted() {
    use aws_lc_rs::rsa::PublicKey;
    use base64::{Engine, engine::general_purpose::STANDARD};

    let (public, _) = crate::key::key_pair().unwrap();
    crate::key::validate_public_key(&public).unwrap();
    let key = PublicKey::from_der(&STANDARD.decode(&public).unwrap()).unwrap();
    let pkcs1 = STANDARD.encode(key.as_ref());
    assert_ne!(pkcs1, public);
    assert_eq!(
        crate::key::validate_public_key(&pkcs1)
            .unwrap_err()
            .to_string(),
        "invalid RSA public key"
    );
}

#[test]
fn rotation_material_is_not_shared_between_tenants() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let (secondary, _) = crate::key::key_pair().unwrap();
    let clients = &mut cfg.inventory.clusters.get_mut("east").unwrap().clients;
    for name in ["finance", "billing"] {
        clients.get_mut(name).unwrap().secondary_public_key = Some(secondary.clone());
    }
    assert!(cfg.validate().is_err());
}

#[test]
fn authorized_detach_remains_available_after_attach_observation_failed() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let mut job = new_job(&cfg);
    job.applied = Some(job.plan.clone());
    job.step = Step::ConfirmActive;
    job.fail(Failure::Stop("attachment_not_observed"), 1800);
    job.request(&cfg.place("finance").unwrap(), OPS, &Command::Detach, 1801)
        .unwrap();
    assert_eq!(job.step, Step::Detach);
}

#[test]
fn reassigning_an_id_neither_discloses_the_old_view_nor_frees_the_database() {
    use crate::store::DENIED;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    let key = Uuid::new_v4();
    let create_first = || create(key, "finance", "standard");
    call(&db, &cfg, PRODUCT, "acme", create_first()).unwrap();
    let clients = &mut cfg.inventory.clusters.get_mut("east").unwrap().clients;
    clients.get_mut("finance").unwrap().tenant = "acme-2".into();
    clients.get_mut("billing").unwrap().tenant = "acme".into();
    cfg.validate().unwrap();
    for req in [
        Request::Get,
        create_first(),
        create(key, "billing", "standard"),
    ] {
        assert_eq!(call(&db, &cfg, PRODUCT, "acme", req), Err(DENIED));
    }
    let list = call(&db, &cfg, OPS, "", Request::List).unwrap();
    assert_eq!(list, json!({"tenants":[]}));
    assert_eq!(
        call(
            &db,
            &cfg,
            OPS,
            "acme-2",
            create(Uuid::new_v4(), "finance", "standard")
        ),
        Err(Error(StatusCode::CONFLICT, "database_reserved"))
    );
}

#[test]
fn attach_and_replay_require_the_destination_tier() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let db = Store::open(&dir.path().join("jobs.db"), "staging").unwrap();
    call(
        &db,
        &cfg,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "large"),
    )
    .unwrap();
    let (mut job, _) = db.take(1000).unwrap().unwrap();
    job.applied = Some(job.plan.clone());
    job.step = Step::Idle;
    job.state = State::Detached;
    job.detached = true;
    job.due = None;
    db.checkpoint(job, 1001).unwrap();
    let key = Uuid::new_v4();
    let attach = || Request::Write(key, Command::Attach);
    assert_eq!(
        call(&db, &cfg, PRODUCT, "acme", attach()),
        Err(crate::store::DENIED)
    );
    let accepted = call(&db, &cfg, OPS, "acme", attach()).unwrap();
    assert_eq!(accepted, call(&db, &cfg, OPS, "acme", attach()).unwrap());
    cfg.inventory.callers.get_mut(OPS).unwrap().tiers.clear();
    assert_eq!(
        call(&db, &cfg, OPS, "acme", attach()),
        Err(crate::store::DENIED)
    );
}
