#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::time::{Duration, Instant};

use anyhow::{Result, ensure};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_registry_acknowledges_only_the_current_row_after_detach() {
    if !fx::tools::pg_available() || !fx::tools::pg_basebackup_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.psql_one("CREATE DATABASE finance").unwrap();
    source
        .psql_one(&walshadow::tenant::registry_ddl("order"))
        .unwrap();
    source
        .psql_one(
            r#"INSERT INTO "order".tenant(id,dbname,state) VALUES ('acme','finance','detached')"#,
        )
        .unwrap();
    source.psql_one("CHECKPOINT").unwrap();
    let config = tmp.path().join("registry.toml");
    std::fs::write(
        &config,
        "[tenants]\nregistry='sql'\nregistry_schema='order'\nregistry_poll_secs=1\ncapacity=2\n",
    )
    .unwrap();
    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).unwrap();
    let child = daemon
        .spawn(
            &source,
            &config,
            slot.walsender,
            &["--bootstrap-wind-down-secs", "0"],
        )
        .unwrap();
    let mut guard = fx::ChildGuard::new(child);
    let result: Result<()> = async {
        fx::wait_for_listen(daemon.metrics_addr, Duration::from_secs(30))?;
        let revision = || source.psql_one(
            r#"SELECT concat(xmin, ':', extract(epoch FROM updated_at)) FROM "order".tenant"#,
        );
        let ack = |revision: &str| format!(
            r#"walshadow_tenant_registry_applied{{tenant="acme",registry_schema="order",revision="{revision}"}} 1"#
        );
        let mut wait = |needle: &str| -> Result<String> {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let exited = guard.child.as_mut().unwrap().try_wait()?;
                ensure!(exited.is_none(), "daemon exited: {exited:?}");
                let body = fx::http_get(daemon.metrics_addr, "/metrics")?;
                if body.contains(needle) {
                    return Ok(body);
                }
                ensure!(Instant::now() < deadline, "missing {needle}");
                std::thread::sleep(Duration::from_millis(100));
            }
        };
        let first = revision()?;
        let detached = r#"walshadow_tenant_info{tenant="acme",dbname="finance",phase="detached"} 1"#;
        ensure!(wait(&ack(&first))?.contains(detached));
        source.psql_one(r#"UPDATE "order".tenant SET state='active'"#)?;
        let active = wait(r#"walshadow_tenant_info{tenant="acme",dbname="finance",phase="active"} 1"#)?;
        ensure!(!active.contains(&ack(&first)));
        source.psql_one(r#"UPDATE "order".tenant SET state='detached'"#)?;
        let drained = revision()?;
        ensure!(first != drained);
        ensure!(wait(&ack(&drained))?.contains(detached));
        ensure!(daemon.stderr().contains("tenant detached"));
        source.psql_one(r#"UPDATE "order".tenant SET spec='['"#)?;
        let rejected = wait("walshadow_tenant_registry_rejected_rows 1")?;
        ensure!(rejected.contains(detached));
        ensure!(!rejected.contains("walshadow_tenant_registry_applied{"));
        source.psql_one(r#"UPDATE "order".tenant SET spec=''"#)?;
        ensure!(wait(&ack(&revision()?))?.contains(detached));
        Ok(())
    }.await;
    fx::finish_daemon(guard, &daemon, result);
}
