#![cfg(target_os = "linux")]

#[path = "common/inproc_harness.rs"]
mod fx;

const INSTALL_SQL: &str = include_str!("../sql/runtime_config_install.sql");

#[test]
fn config_writer_report_includes_indirect_logins() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let ports = fx::Ports::alloc();
    let source = fx::make_pg(&tmp, "source", ports.source);
    source.initdb().unwrap();
    source.write_base_conf().unwrap();
    source.start().unwrap();
    let _stop = fx::StopOnDrop { sh: &source };
    let registry = walshadow::tenant::registry_ddl("Config.Case");
    source
        .apply_schema_dump(&format!(
            r#"\set walshadow_schema 'Config.Case'
{INSTALL_SQL}
{registry}
CREATE ROLE app_login LOGIN;
CREATE ROLE walshadow_reader LOGIN;
CREATE ROLE provisioner LOGIN;
CREATE ROLE writer_group NOLOGIN;
CREATE ROLE switcher LOGIN NOINHERIT;
CREATE ROLE isolated LOGIN;
CREATE ROLE unsafe_owner NOLOGIN;
CREATE ROLE parent_login LOGIN;
CREATE ROLE delegate LOGIN;
CREATE ROLE wrapper NOLOGIN;
CREATE ROLE wrapper_admin LOGIN;
GRANT writer_group TO app_login WITH INHERIT TRUE, SET FALSE;
GRANT writer_group TO switcher WITH INHERIT FALSE, SET TRUE;
GRANT writer_group TO isolated WITH INHERIT FALSE, SET FALSE;
GRANT writer_group TO delegate WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;
GRANT writer_group TO wrapper WITH INHERIT FALSE, SET TRUE;
GRANT wrapper TO wrapper_admin WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;
GRANT unsafe_owner TO parent_login WITH INHERIT FALSE, SET TRUE;
GRANT USAGE ON SCHEMA "Config.Case" TO PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA "Config.Case" TO walshadow_reader;
GRANT CREATE ON SCHEMA "Config.Case" TO app_login;
GRANT UPDATE (initial_load) ON "Config.Case".config_table TO writer_group;
GRANT INSERT (target_type) ON "Config.Case".config_column TO app_login;
GRANT TRUNCATE ON "Config.Case".config_global TO app_login;
GRANT SELECT, INSERT, UPDATE, DELETE ON "Config.Case".tenant TO provisioner;
ALTER TABLE "Config.Case".config_namespace OWNER TO unsafe_owner;
REVOKE ALL ON "Config.Case".config_namespace FROM unsafe_owner;
"#
        ))
        .unwrap();
    let cfg = source.config();
    let audit = tmp.path().join("config_writers.sql");
    std::fs::write(&audit, include_str!("../sql/config_writers.sql")).unwrap();
    let psql = |user: &str, args: &[&str]| {
        let result = std::process::Command::new("psql")
            .args(["-XqAt", "-h"])
            .arg(&cfg.socket_dir)
            .args(["-p", &cfg.port.to_string(), "-U", user, "-d", &cfg.dbname])
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    let report = || {
        psql(
            &cfg.user,
            &[
                "-v",
                "walshadow_schema=Config.Case",
                "-f",
                audit.to_str().unwrap(),
            ],
        )
    };
    assert_eq!(
        report(),
        "config_column|postgres|{app_login,postgres}\n\
         config_global|postgres|{app_login,postgres}\n\
         config_namespace|unsafe_owner|{parent_login,postgres}\n\
         config_table|postgres|{app_login,delegate,postgres,switcher,wrapper_admin}\n\
         schema|postgres|{app_login,postgres}\n\
         tenant|postgres|{postgres,provisioner}\n"
    );
    for (login, grant, chain) in [
        ("delegate", "writer_group", "SET ROLE writer_group;"),
        (
            "wrapper_admin",
            "wrapper",
            "SET ROLE wrapper; SET ROLE writer_group;",
        ),
    ] {
        psql(
            login,
            &[
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                &format!("GRANT {grant} TO CURRENT_USER WITH SET TRUE"),
                "-c",
                &format!(r#"{chain} UPDATE "Config.Case".config_table SET initial_load = NULL"#),
            ],
        );
    }
    source
        .apply_schema_dump(r#"GRANT UPDATE (replicate) ON "Config.Case".config_table TO PUBLIC;"#)
        .unwrap();
    assert!(report().contains(
        "config_table|postgres|{app_login,delegate,isolated,parent_login,postgres,provisioner,\
         switcher,walshadow_reader,wrapper_admin}"
    ));
    source
        .apply_schema_dump(r#"REVOKE ALL ON "Config.Case".config_table FROM PUBLIC, writer_group;"#)
        .unwrap();
    assert!(report().contains("config_table|postgres|{postgres}"));
}
