#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;
#[path = "common/standby.rs"]
mod standby;

use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::Command;

#[test]
fn version_names_the_preflight_executable() {
    let output = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-preflight").unwrap())
        .arg("--version")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        format!("walshadow-preflight {}", walshadow::VERSION)
    );
}

#[test]
fn example_key_hashes_require_a_nonzero_sample_before_reading_config() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("absent.toml");
    for args in [
        &["--example-key-hashes"][..],
        &["--example-key-hashes", "--sample-rows", "0"],
    ] {
        let failed = check(&config, args, 2);
        assert_eq!(
            failed["error"],
            "Set --sample-rows above zero to include example key hashes"
        );
    }
}

fn check(path: &Path, args: &[&str], code: i32) -> Value {
    let output = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-preflight").unwrap())
        .arg("--config")
        .arg(path)
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains("hidden-value") && !stderr.contains("hidden-value"));
    assert_eq!(output.status.code(), Some(code), "{stdout}\n{stderr}");
    let value: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(value["ok"], code == 0);
    value
}

#[test]
fn preflight_checks_every_selected_table_without_replication_privileges() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
        CREATE ROLE inspector LOGIN;
        CREATE TABLE missing_key (id integer);
        ALTER TABLE missing_key REPLICA IDENTITY FULL;
        CREATE TABLE no_log_key (id integer PRIMARY KEY);
        ALTER TABLE no_log_key REPLICA IDENTITY NOTHING;
        CREATE TABLE bad_key (id inet PRIMARY KEY, "A" integer, a integer, "_ws_reserved" bytea);
        CREATE UNLOGGED TABLE unlogged_data (id bigint PRIMARY KEY);
        CREATE TABLE partition_root (id integer PRIMARY KEY) PARTITION BY RANGE (id);
        CREATE TABLE leaf PARTITION OF partition_root DEFAULT;
        CREATE TABLE valid (id integer NOT NULL);
        CREATE UNIQUE INDEX key_index ON valid (id);
        ALTER TABLE valid REPLICA IDENTITY USING INDEX key_index;
        CREATE TABLE covered (id integer, k inet, PRIMARY KEY (id) INCLUDE (k));
        CREATE TYPE test_color AS ENUM ('green');
        ALTER EXTENSION plpgsql ADD TYPE test_color;
        CREATE DOMAIN shade AS test_color;
        CREATE TABLE colors (id integer PRIMARY KEY, shades shade[]);
        CREATE TABLE skip_me (n float);
        CREATE TABLE "skip_keep" (id integer PRIMARY KEY);
        CREATE TABLE empty ();
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO inspector;
    "#,
        )
        .unwrap();
    let config = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    fs::write(
        &config,
        format!(
            r#"
        [source]
        host = "{host}"
        user = "inspector"
        dbname = "postgres"
        password = "hidden-value"
        [tenants]
        capacity = 2
        [tenant.app]
        dbname = "postgres"
        initial_load = "none"
        [tenant.app.stream]
        replicate_all = false
        [tenant.app.table.public."*"]
        match = "glob"
        replicate = true
        [tenant.app.table.public."skip_*"]
        match = "glob"
        replicate = false
        [tenant.app.table.public.skip_keep]
        replicate = true
        [tenant.app.table.public.missing]
        replicate = true
        [tenant.app.table.public.valid]
        target_table = "wrong"
        [tenant.other]
        dbname = "not_installed"
    "#
        ),
    )
    .unwrap();
    let all = check(&config, &[], 1);
    let reports = all["tenants"].as_array().unwrap();
    assert_eq!(reports.len(), 2);
    let app = reports.iter().find(|r| r["tenant"] == "app").unwrap();
    assert_eq!(app["selected_tables"], 11, "{app}");
    assert_eq!(app["sampled_rows"], 0);
    let findings = app["findings"].as_array().unwrap();
    for (table, code) in [
        ("missing_key", "missing_key"),
        ("no_log_key", "missing_key"),
        ("bad_key", "key_type"),
        ("bad_key", "duplicate_column"),
        ("bad_key", "reserved_column"),
        ("unlogged_data", "unlogged"),
        ("partition_root", "partition_root"),
        ("leaf", "partition"),
        ("covered", "included_columns"),
        ("colors", "extension"),
        ("empty", "missing_key"),
        ("missing", "missing_table"),
        ("valid", "target_override"),
    ] {
        assert!(
            findings
                .iter()
                .any(|f| f["table"] == table && f["code"] == code),
            "{table} {code}: {app}"
        );
    }
    assert_eq!(findings.len(), 13, "{app}");
    let single = check(
        &config,
        &["--tenant", "app", "--shadow-extension", "plpgsql"],
        1,
    );
    assert_eq!(single["tenants"].as_array().unwrap().len(), 1);
    assert!(
        !single["tenants"][0]["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["code"] == "extension")
    );
    check(&config, &["--tenant", "unknown"], 2);
    let standby = check(&config, &["--tenant", "app", "--require-standby"], 1);
    assert!(
        standby["tenants"][0]["findings"][0]["fix"]
            .as_str()
            .unwrap()
            .contains("standby")
    );
    assert_eq!(
        source
            .psql_one("SELECT count(*) FROM pg_replication_slots")
            .unwrap(),
        "0"
    );
}

#[test]
fn extension_requirements_follow_nested_type_dependencies_once_per_column() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
            CREATE ROLE inspector LOGIN;
            CREATE TYPE color AS ENUM ('red', 'blue');
            ALTER EXTENSION plpgsql ADD TYPE color;
            CREATE DOMAIN shade AS color;
            CREATE TYPE colors AS RANGE (subtype = color, multirange_type_name = palettes);
            CREATE TYPE wrapper AS (value color, shades shade[], other palettes);
            CREATE DOMAIN wrapped AS wrapper[];
            CREATE TYPE partial AS (retained integer, removed color);
            ALTER TYPE partial DROP ATTRIBUTE removed;
            CREATE TABLE nested (
                id integer PRIMARY KEY, one wrapper, many wrapped,
                span colors, spans palettes, dropped partial
            );
            "#,
        )
        .unwrap();
    let path = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    fs::write(
        &path,
        format!("[source]\nhost = '{host}'\nuser = 'inspector'\ndbname = 'postgres'\n"),
    )
    .unwrap();
    let blocked = check(&path, &[], 1);
    let issues = blocked["tenants"][0]["findings"].as_array().unwrap();
    let columns: Vec<_> = issues
        .iter()
        .map(|i| i["column"].as_str().unwrap())
        .collect();
    assert_eq!(columns, ["one", "many", "span", "spans"]);
    assert!(issues.iter().all(|i| i["code"] == "extension"));
    let ready = check(&path, &["--shadow-extension", "plpgsql"], 0);
    assert_eq!(ready["tenants"][0]["selected_tables"], 1);
}

#[test]
fn namespace_scope_checks_partition_roots_and_materialized_views_without_reading_them() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
            CREATE ROLE inspector LOGIN;
            CREATE SCHEMA app;
            CREATE TABLE app.events (id integer, value float) PARTITION BY RANGE (id);
            CREATE TABLE app.events_leaf PARTITION OF app.events DEFAULT;
            ALTER TABLE app.events_leaf ADD PRIMARY KEY (id);
            INSERT INTO app.events VALUES (1, 1.5);
            CREATE MATERIALIZED VIEW app.totals AS SELECT sum(value) FROM app.events;
            CREATE MATERIALIZED VIEW app.excluded_view AS SELECT 1;
            CREATE TABLE app.auto_created (id integer);
            CREATE TABLE app.excluded (id integer);
            CREATE TABLE public.unselected (id integer);
            GRANT USAGE ON SCHEMA app TO inspector;
            GRANT SELECT ON app.events_leaf TO inspector;
            "#,
        )
        .unwrap();
    let path = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    let config = format!(
        r#"
        [source]
        host = '{host}'
        user = 'inspector'
        dbname = 'postgres'
        [tenant.app]
        dbname = 'postgres'
        [tenant.app.stream]
        replicate_all = false
        [tenant.app.namespace.app]
        auto_create = true
        [tenant.app.table.app.events]
        replicate = true
        target_table = 'wrong'
        [tenant.app.table.app.events_leaf]
        replicate = true
        [tenant.app.table.app.excluded]
        replicate = false
        [tenant.app.table.app.excluded_view]
        replicate = false
        "#
    );
    fs::write(&path, &config).unwrap();
    let report = check(&path, &["--sample-rows", "1"], 1);
    let app = &report["tenants"][0];
    assert_eq!(app["selected_tables"], 4, "{app}");
    assert_eq!(app["copy_tables"], 1, "{app}");
    assert_eq!(app["sampled_tables"], 1, "{app}");
    assert_eq!(app["sampled_rows"], 1, "{app}");
    let blocked: Vec<_> = app["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|f| f["severity"] == "blocker")
        .map(|f| (f["table"].as_str().unwrap(), f["code"].as_str().unwrap()))
        .collect();
    assert_eq!(
        blocked,
        [
            ("events", "target_override"),
            ("events", "missing_key"),
            ("totals", "materialized_view"),
            ("auto_created", "missing_key"),
        ]
    );
    let dir = path.with_extension("d");
    fs::create_dir(&dir).unwrap();
    fs::write(
        dir.join("exclusions.toml"),
        "[tenant.app.table.app.events]\nreplicate = false\n\
         [tenant.app.table.app.totals]\nreplicate = false\n\
         [tenant.app.table.app.auto_created]\nreplicate = false",
    )
    .unwrap();
    let clean = check(&path, &["--sample-rows", "1"], 0);
    assert_eq!(clean["tenants"][0]["selected_tables"], 1);
}

#[test]
fn standby_backup_checks_the_effective_copy_fallback_before_reserving_wal() {
    if !fx::tools::pg_available() || !fx::tools::pg_basebackup_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            "CREATE ROLE inspector LOGIN;
             CREATE TABLE posts (id integer PRIMARY KEY, body text);
             CREATE TABLE live_only (id integer PRIMARY KEY);
             REVOKE EXECUTE ON FUNCTION pg_last_wal_replay_lsn() FROM PUBLIC",
        )
        .unwrap();
    let replica_dir = tempfile::tempdir().unwrap();
    let replica = standby::start(&source, &replica_dir).unwrap();
    let _replica_stop = fx::StopOnDrop { sh: &replica };
    let primary = source.config().socket_dir.display();
    let standby = replica.config().socket_dir.display();
    let path = tmp.path().join("source.toml");
    let config = |route: &str| {
        format!(
            "[source]
             host = '{primary}'
             user = 'inspector'
             dbname = 'postgres'
             {route}
             [tenant.app]
             dbname = 'postgres'
             initial_load = 'base_backup'
             [tenant.app.table.public.live_only]
             initial_load = 'none'"
        )
    };
    fs::write(&path, config("")).unwrap();
    assert_eq!(check(&path, &[], 0)["tenants"][0]["copy_tables"], 0);
    fs::write(&path, config(&format!("replica_host = '{standby}'"))).unwrap();
    let report = check(&path, &[], 1);
    let app = &report["tenants"][0];
    assert_eq!(app["standby"], true);
    assert_eq!(app["copy_tables"], 1);
    assert_eq!(app["toast_copy_denied"], 1);
    for code in ["copy_access", "toast_access", "copy_lsn_access"] {
        assert!(
            app["findings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["code"] == code),
            "{app}"
        );
    }
    fs::write(
        &path,
        format!(
            "[source]
             host = '{standby}'
             user = 'postgres'
             replica_user = 'inspector'
             dbname = 'postgres'
             [tenant.app]
             dbname = 'postgres'
             initial_load = 'none'
             [tenant.app.table.public.posts]
             initial_load = 'base_backup'
             [bootstrap]
             copy_fallback = false"
        ),
    )
    .unwrap();
    let blocked = check(&path, &[], 1);
    let app = &blocked["tenants"][0];
    assert_eq!(app["copy_tables"], 0);
    assert_eq!(app["findings"][0]["code"], "standby_base_backup");
    assert_eq!(app["findings"][0]["table"], "posts");
}

#[test]
fn copy_checks_toast_access_for_each_selected_heap_before_reading_rows() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
        CREATE ROLE inspector LOGIN;
        CREATE TABLE plain (id integer PRIMARY KEY);
        CREATE TABLE posts (id integer PRIMARY KEY, body text);
        INSERT INTO posts VALUES (1, repeat('hidden-value', 100000));
        CREATE TABLE empty_posts (id integer PRIMARY KEY, body text);
        CREATE TABLE excluded (id integer PRIMARY KEY, body text);
        CREATE TABLE stream_only (id integer PRIMARY KEY, body text);
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO inspector;
        "#,
        )
        .unwrap();
    let path = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    let config = format!(
        r#"
        [source]
        host = '{host}'
        dbname = 'postgres'
        user = 'inspector'
        [tenant.app]
        dbname = 'postgres'
        [tenant.app.table.public.excluded]
        replicate = false
        [tenant.app.table.public.stream_only]
        initial_load = 'none'
        "#
    );
    fs::write(&path, &config).unwrap();
    let heap = source
        .psql_one("SELECT reltoastrelid::regclass FROM pg_class WHERE oid = 'posts'::regclass")
        .unwrap();
    let copy = format!(
        "SET ROLE inspector; COPY (SELECT ctid, chunk_id, chunk_seq, chunk_data
         FROM {heap}) TO STDOUT (FORMAT binary)"
    );
    for (missing, grant) in [
        (
            "schema pg_toast",
            "GRANT USAGE ON SCHEMA pg_toast TO inspector".to_owned(),
        ),
        (
            "table pg_toast_",
            format!("GRANT SELECT ON {heap} TO inspector"),
        ),
    ] {
        let error = source.apply_schema_dump(&copy).unwrap_err().to_string();
        assert!(error.contains(missing), "{error}");
        let report = check(&path, &[], 1);
        let app = &report["tenants"][0];
        assert_eq!(app["selected_tables"], 4);
        assert_eq!(app["copy_tables"], 3);
        assert_eq!(app["toast_copy_tables"], 2);
        assert_eq!(app["toast_copy_denied"], 2);
        assert_eq!(app["sampled_rows"], 0);
        let findings = app["findings"].as_array().unwrap();
        assert_eq!(findings.len(), 1, "{app}");
        assert_eq!(findings[0]["code"], "toast_access");
        assert!(!app.to_string().contains(&heap));
        source.psql_one(&grant).unwrap();
    }
    source.apply_schema_dump(&copy).unwrap();
    let partial = check(&path, &[], 1);
    assert_eq!(partial["tenants"][0]["toast_copy_denied"], 1);
    source
        .psql_one("REVOKE USAGE ON SCHEMA pg_toast FROM inspector")
        .unwrap();
    let no_usage = check(&path, &[], 1);
    assert_eq!(no_usage["tenants"][0]["toast_copy_denied"], 2);
    fs::write(
        &path,
        format!("{config}\n[tenant.app.toast]\nmode = 'disabled'"),
    )
    .unwrap();
    let disabled = check(&path, &[], 0);
    assert_eq!(disabled["tenants"][0]["toast_copy_tables"], 0);
    fs::write(
        &path,
        format!("{config}\n[tenant.app.toast]\nmode = 'shadow'"),
    )
    .unwrap();
    let shadow = check(&path, &[], 2);
    assert!(
        shadow["error"]
            .as_str()
            .unwrap()
            .contains("single-database")
    );
    fs::write(&path, &config).unwrap();
    source
        .psql_one("GRANT pg_read_all_data TO inspector")
        .unwrap();
    source.apply_schema_dump(&copy).unwrap();
    let app = &check(&path, &[], 0)["tenants"][0];
    assert_eq!(app["toast_copy_tables"], 2);
    assert_eq!(app["toast_copy_denied"], 0);
    for sql in [
        "REVOKE EXECUTE ON FUNCTION pg_last_wal_replay_lsn() FROM PUBLIC",
        "GRANT EXECUTE ON FUNCTION pg_last_wal_replay_lsn() TO PUBLIC;
         REVOKE EXECUTE ON FUNCTION pg_current_wal_lsn() FROM PUBLIC",
    ] {
        source.psql_one(sql).unwrap();
        let denied = check(&path, &[], 1);
        let issues = denied["tenants"][0]["findings"].as_array().unwrap();
        assert_eq!(issues.len(), 1, "{denied}");
        assert_eq!(issues[0]["code"], "copy_lsn_access");
    }
    fs::write(
        &path,
        format!("{config}\n[tenant.app.table.public.'*']\nmatch = 'glob'\ninitial_load = 'none'"),
    )
    .unwrap();
    let skipped = check(&path, &[], 0);
    assert_eq!(skipped["tenants"][0]["copy_tables"], 0);
}

#[test]
fn sampling_refuses_a_sequential_scan_of_a_sparse_heap() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
            CREATE ROLE inspector LOGIN;
            ALTER ROLE inspector SET enable_tidscan = off;
            ALTER ROLE inspector SET random_page_cost = 100000;
            CREATE TABLE sparse (id integer PRIMARY KEY, value float, pad char(1024))
                WITH (autovacuum_enabled = false);
            INSERT INTO sparse SELECT n, 'NaN', 'x' FROM generate_series(1,5000) n;
            DELETE FROM sparse WHERE id < 4999;
            ANALYZE sparse;
            GRANT SELECT ON sparse TO inspector;
            "#,
        )
        .unwrap();
    assert_eq!(
        source
            .psql_one("SELECT bool_and(ctid > '(127,65534)'::tid) FROM sparse")
            .unwrap(),
        "t"
    );
    source
        .psql_one("SELECT pg_stat_reset_single_table_counters('sparse'::regclass)")
        .unwrap();
    let path = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    fs::write(
        &path,
        format!("[source]\nhost = '{host}'\nuser = 'inspector'\ndbname = 'postgres'\n"),
    )
    .unwrap();
    let refused = check(&path, &["--sample-rows", "10"], 1);
    let app = &refused["tenants"][0];
    assert_eq!(app["sampled_tables"], 0, "{app}");
    assert_eq!(app["findings"][0]["code"], "sample_failed");
    assert!(
        app["findings"][0]["fix"]
            .as_str()
            .unwrap()
            .contains("Tid Range Scan")
    );
    assert_eq!(
        source
            .psql_one("SELECT seq_scan FROM pg_stat_user_tables WHERE relname = 'sparse'")
            .unwrap(),
        "0"
    );
    source.psql_one("ALTER ROLE inspector RESET ALL").unwrap();
    let bounded = check(&path, &["--sample-rows", "10"], 0);
    assert_eq!(bounded["tenants"][0]["sampled_tables"], 1);
    assert_eq!(bounded["tenants"][0]["sampled_rows"], 0);
}

#[test]
fn sampling_is_bounded_opt_in_and_reports_columns_without_customer_values() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source.apply_schema_dump(r#"
        CREATE ROLE inspector LOGIN;
        CREATE DOMAIN amount AS numeric(6,2);
        CREATE DOMAIN total AS amount;
        CREATE TABLE "strange""table" (
            "id""code" text, "a""b" float8, b float4, c total, d numeric,
            e date, f timestamp, g timestamptz, h time, i timetz, j numeric(38,0),
            shard integer DEFAULT 7, PRIMARY KEY (shard, "id""code")
        );
        INSERT INTO "strange""table" VALUES
            ('good', 1, 0, -9999.99, NULL, '0001-01-01', '9999-12-31', '2025-01-01 00:00Z', '23:59:59.999999', '00:00+00', 1234),
            ('hidden-value', 'NaN', 'Infinity', 'NaN', '-Infinity', '-infinity', '10000-01-01', 'infinity', '24:00', '24:00+03', NULL);
        GRANT SELECT ON ALL TABLES IN SCHEMA public TO inspector;
    "#).unwrap();
    let config = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    fs::write(
        &config,
        format!("[source]\nhost = '{host}'\nuser = 'inspector'\ndbname = 'postgres'\n"),
    )
    .unwrap();
    let metadata = check(&config, &[], 0);
    assert_eq!(metadata["tenants"][0]["sampled_tables"], 0);
    let first = check(&config, &["--sample-rows", "1"], 0);
    assert_eq!(first["tenants"][0]["sampled_rows"], 1);
    let both = check(&config, &["--sample-rows", "100"], 1);
    let app = &both["tenants"][0];
    assert_eq!(app["sampled_tables"], 1, "{app}");
    assert_eq!(app["sampled_rows"], 2);
    let findings = app["findings"].as_array().unwrap();
    assert_eq!(findings.len(), 9, "{app}");
    for (i, (column, code)) in [
        ("a\"b", "nonfinite_float"),
        ("b", "nonfinite_float"),
        ("c", "number_range"),
        ("d", "nonfinite_numeric_text"),
        ("e", "date_range"),
        ("f", "date_range"),
        ("g", "date_range"),
        ("h", "time_range"),
        ("i", "time_range"),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(findings[i]["column"], *column);
        assert_eq!(findings[i]["code"], *code);
        assert_eq!(
            findings[i]["severity"],
            if *column == "d" { "warning" } else { "blocker" }
        );
    }
    assert!(findings.iter().all(|f| f.get("example_key").is_none()));
    let flags = &["--sample-rows", "100", "--example-key-hashes"];
    let keyed = check(&config, flags, 1);
    let examples = keyed["tenants"][0]["findings"].as_array().unwrap();
    assert_eq!(examples.len(), findings.len());
    let digest = source
        .psql_one(
            "SELECT encode(sha256(record_send(ROW('hidden-value'::text, 7::integer))), 'hex')",
        )
        .unwrap();
    for (original, item) in findings.iter().zip(examples) {
        let mut item = item.clone();
        let example = item.as_object_mut().unwrap().remove("example_key").unwrap();
        assert_eq!(item, *original);
        assert_eq!(example["columns"], serde_json::json!(["id\"code", "shard"]));
        assert_eq!(example["sha256"], digest.trim());
    }
    let limited = check(&config, &["--sample-rows", "50", "--max-tables", "0"], 1);
    assert_eq!(limited["tenants"][0]["sampled_tables"], 0);
    source
        .psql_one(
            "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM inspector;
             CREATE TABLE later (id integer PRIMARY KEY, f float);
             GRANT SELECT ON later TO inspector",
        )
        .unwrap();
    let refused = check(&config, &["--sample-rows", "1"], 1);
    assert_eq!(refused["tenants"][0]["selected_tables"], 2);
    assert_eq!(refused["tenants"][0]["sampled_tables"], 0);
    assert_eq!(
        refused["tenants"][0]["findings"][0]["code"],
        "sample_failed"
    );
    source
        .psql_one(
            r#"
        DROP TABLE "strange""table";
        CREATE TABLE unkeyed (v float8);
        INSERT INTO unkeyed VALUES ('Infinity');
        GRANT SELECT ON unkeyed TO inspector;
        CREATE TABLE partial_access (id integer, shard integer, v float8, PRIMARY KEY (id, shard));
        INSERT INTO partial_access VALUES (1, 2, 'Infinity');
        GRANT SELECT (ctid, id, v) ON partial_access TO inspector;
        CREATE TABLE repeated (id integer NOT NULL, v float8);
        CREATE UNIQUE INDEX repeated_key ON repeated (id, id);
        ALTER TABLE repeated REPLICA IDENTITY USING INDEX repeated_key;
        INSERT INTO repeated VALUES (1, 'NaN');
        GRANT SELECT ON repeated TO inspector
    "#,
        )
        .unwrap();
    let report = check(&config, flags, 1);
    let app = &report["tenants"][0];
    assert_eq!(app["sampled_tables"], 4, "{app}");
    let findings = app["findings"].as_array().unwrap();
    assert!(findings.iter().any(|f| f["code"] == "missing_key"));
    assert!(findings.iter().any(|f| f["code"] == "duplicate_key_column"
        && f["column"] == "id"
        && f["table"] == "repeated"));
    for table in ["unkeyed", "partial_access", "repeated"] {
        assert!(
            findings
                .iter()
                .any(|f| f["table"] == table && f["code"] == "nonfinite_float"),
            "{app}"
        );
    }
    assert!(findings.iter().all(|f| f.get("example_key").is_none()));
}

#[test]
fn destination_checks_use_the_configured_mapping_without_opening_snowflake() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(
            r#"
            CREATE ROLE inspector LOGIN;
            CREATE SCHEMA app;
            CREATE TABLE app.events (id integer PRIMARY KEY);
            CREATE TABLE public.events (id integer PRIMARY KEY);
            CREATE SCHEMA "WS_INTERNAL";
            CREATE TABLE "WS_INTERNAL".history (id integer PRIMARY KEY);
            "#,
        )
        .unwrap();
    let config = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    let text = format!(
        r#"
        [source]
        host = '{host}'
        user = 'inspector'
        dbname = 'postgres'
        [destination]
        kind = 'snowflake'
        [snowflake]
        account_url = 'https://test.snowflakecomputing.com'
        user = 'REPLICATOR'
        role = 'REPLICATION'
        warehouse = 'INGEST'
        database = 'TEST'
        internal_schema = 'WS_INTERNAL'
        [snowflake.auth]
        method = 'oauth'
        token_file = '/missing/hidden-value'
        [snowflake.state]
        directory = '/var/lib/walshadow/test'
        max_bytes = 1073741824
        [snowflake.stage]
        bucket = 'replication'
        prefix = 'test/'
        region = 'us-east-2'
        name = 'TEST.WS_INTERNAL.LOAD_STAGE'
        [snowflake.schema_mapping]
        app = 'public'
        "#
    );
    fs::write(&config, &text).unwrap();
    let report = check(&config, &[], 1);
    let issues = report["tenants"][0]["findings"].as_array().unwrap();
    assert_eq!(issues.len(), 2, "{report}");
    assert!(issues.iter().all(|i| i["code"] == "destination_collision"));
    fs::write(
        &config,
        text.replace("app = 'public'", "WS_INTERNAL = 'history'"),
    )
    .unwrap();
    check(&config, &[], 0);
    let version: u32 = source
        .psql_one("SHOW server_version_num")
        .unwrap()
        .parse()
        .unwrap();
    if version >= 180000 {
        source
            .psql_one("ALTER TABLE app.events ADD COLUMN next_id integer GENERATED ALWAYS AS (id + 1) VIRTUAL")
            .unwrap();
        let report = check(&config, &[], 1);
        assert_eq!(
            report["tenants"][0]["findings"][0]["code"],
            "virtual_column"
        );
    }
}

#[test]
fn registry_read_uses_live_rows_and_never_creates_or_writes_the_mirror() {
    if !fx::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(&walshadow::tenant::registry_ddl("admin"))
        .unwrap();
    source
        .apply_schema_dump(
            r#"
        CREATE ROLE inspector LOGIN;
        CREATE SCHEMA app;
        CREATE TABLE app.events (id bigint PRIMARY KEY);
        CREATE TABLE app.private (id bigint PRIMARY KEY);
        ALTER TABLE app.private ENABLE ROW LEVEL SECURITY;
        GRANT USAGE ON SCHEMA admin, app TO inspector;
        GRANT SELECT ON admin.tenant, app.private TO inspector;
        INSERT INTO admin.tenant (id,dbname,spec) VALUES ('candidate','postgres',
          $spec$[stream]
          replicate_all = false
          [table.app."*"]
          match = 'glob'
          replicate = true$spec$);
    "#,
        )
        .unwrap();
    let path = tmp.path().join("source.toml");
    let host = source.config().socket_dir.display();
    fs::write(
        &path,
        format!(
            r#"
        [source]
        host = '{host}'
        dbname = 'postgres'
        user = 'inspector'
        [tenants]
        registry = 'sql'
        registry_schema = 'admin'
        capacity = 1
    "#
        ),
    )
    .unwrap();
    let mirror = walshadow::tenant::ctl::registry_mirror_path(&path);
    let report = check(&path, &[], 1);
    assert!(!mirror.exists());
    let issues = report["tenants"][0]["findings"].as_array().unwrap();
    assert_eq!(issues.len(), 2, "{report}");
    assert!(issues.iter().all(|i| i["code"] == "copy_access"));
    fs::create_dir(path.with_extension("d")).unwrap();
    let stale = "[tenant.candidate]\ndbname = 'postgres'\n[tenant.removed]\ndbname = 'missing'\n";
    fs::write(&mirror, stale).unwrap();
    source.psql_one("GRANT SELECT ON app.events TO inspector; ALTER TABLE app.private DISABLE ROW LEVEL SECURITY").unwrap();
    let report = check(&path, &[], 0);
    assert_eq!(report["tenants"].as_array().unwrap().len(), 1);
    assert_eq!(report["tenants"][0]["tenant"], "candidate");
    assert_eq!(report["tenants"][0]["selected_tables"], 2);
    assert_eq!(report["tenants"][0]["copy_tables"], 2);
    assert_eq!(fs::read_to_string(&mirror).unwrap(), stale);
    let overrides = path.with_extension("d").join("80-override.toml");
    fs::write(&overrides, "[tenants]\nregistry = 'config'").unwrap();
    let configured = check(&path, &[], 2);
    assert!(configured["error"].as_str().unwrap().contains("capacity"));
    fs::write(&mirror, "[tenant.broken").unwrap();
    fs::write(&overrides, "[tenant.candidate]\ninitial_load = 'none'").unwrap();
    assert_eq!(check(&path, &[], 0)["tenants"][0]["copy_tables"], 0);
    source
        .psql_one("INSERT INTO admin.tenant(id, dbname) VALUES ('second', 'test_db')")
        .unwrap();
    let full = check(&path, &[], 2);
    assert_eq!(full["error"], "Registry exceeds tenants.capacity");
    source
        .psql_one(
            "DELETE FROM admin.tenant WHERE id = 'second';
             ALTER TABLE admin.tenant ALTER COLUMN spec DROP NOT NULL;
             UPDATE admin.tenant SET spec = NULL",
        )
        .unwrap();
    let malformed = check(&path, &[], 2);
    assert!(malformed["error"].as_str().unwrap().contains("nulls"));
    assert_eq!(fs::read_to_string(mirror).unwrap(), "[tenant.broken");
}

#[test]
fn unsafe_or_invalid_input_fails_without_disclosing_credentials() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("source.toml");
    check(&config, &[], 2);
    for bad in [
        "[source]\npassword = 'hidden-value",
        "[tenants]\ncapacity = 1\n[tenant.a]\ndbname = 'first'\n[tenant.b]\ndbname = 'second'",
        "[ch]\nhost = 'localhost'",
    ] {
        fs::write(&config, bad).unwrap();
        check(&config, &[], 2);
    }
    for (bad, hint) in [
        (
            "[source]\nhost = 'db.example'\ndbname = 'app'\nsslmode = 'prefer'\npassword = 'hidden-value'",
            "verify-full",
        ),
        ("[source]\nhost = ''", "host"),
        ("[runtime_config]\nschema='admin'", "runtime"),
        (
            "[table.public.'(']\nmatch='regex'\nreplicate=true",
            "patterns",
        ),
    ] {
        fs::write(&config, bad).unwrap();
        let value = check(&config, &[], 1);
        assert!(
            value["tenants"][0]["findings"][0]["fix"]
                .as_str()
                .unwrap()
                .contains(hint),
            "{value}"
        );
    }
}
