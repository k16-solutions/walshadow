mod common;
use common::{Fixture, HANDLE, Reply, SENTINEL, page, with_standby};
use serde_json::{Value, json};

const TABLE: &str = "public.airbyte_heartbeat";
const ORACLE: &[&str] = &["--oracle", "--target-lsn", "0/1"];

fn metadata() -> Reply {
    page(json!([
        ["id", "NUMBER", "19", "0"],
        ["text", "TEXT", null, null]
    ]))
}

fn heartbeat() -> Value {
    json!([["-7", null], ["0", ""], ["9223372036854775807", SENTINEL]])
}

fn metrics(pg: &Fixture) -> impl Fn(u64) -> Reply + use<> {
    let marker = pg.sql(
        &pg.primary,
        "
        SELECT system_identifier FROM pg_control_system();
        SELECT pg_create_restore_point('before') - '0/0'::pg_lsn;
        SELECT pg_create_restore_point('after')",
    );
    let mut lines = marker.lines();
    let system = lines.next().unwrap().parse::<u64>().unwrap();
    let ack = lines.next().unwrap().parse::<u64>().unwrap();
    let end = lines.next().unwrap();
    pg.wait_for_replay(end);
    let replay = u64::from(end.parse::<tokio_postgres::types::PgLsn>().unwrap());
    move |tick| (200, common::scrape::quiet_scrape(system, ack, replay, tick))
}

fn report(output: String) -> Value {
    serde_json::from_str(&output).unwrap()
}

fn set_gauge(text: &str, name: &str, value: &str) -> String {
    let prefix = format!("walshadow_{name}{{tenant=\"fixture\"}} ");
    let line = text.lines().find(|line| line.starts_with(&prefix)).unwrap();
    text.replace(line, &format!("{prefix}{value}"))
}

#[test]
fn outbox_ack_is_not_an_apply_receipt() {
    with_standby(|pg| {
        let (_, text) = metrics(pg)(1);
        for dirty in [
            text.replace("phase=\"queued\"} 0", "phase=\"queued\"} 1"),
            text.replace("phase=\"verified\"} 0", "phase=\"verified\"} 1"),
            text.replace("# EOF", "# EOF\n# EOF"),
            text.replace(
                "tenant_ack_lsn{tenant=\"fixture\"}",
                "tenant_ack_lsn{tenant=\"fixture\",other=\"x\"}",
            ),
            text.replace(
                "tenant=\"another\",phase=\"queued\"",
                "phase=\"queued\",tenant=\"fixture\"",
            ),
            text.replace("system_id=\"", "other_id=\""),
            text.replace("# EOF", "walshadow_source_info{system_id=\"42\"} 1\n# EOF"),
            set_gauge(&text, "tenant_ack_lsn", "1e12"),
            text.replace("oldest_unapplied_seconds", "unavailable"),
            set_gauge(&text, "snowflake_oldest_unapplied_seconds", "1e-400"),
            set_gauge(&text, "snowflake_merges_in_flight", "1"),
            set_gauge(&text, "snowflake_open_snapshots", "1"),
            set_gauge(&text, "snowflake_schema_barrier_blocked", "1"),
            set_gauge(&text, "snowflake_apply_failed", "1"),
            set_gauge(&text, "snowflake_backoff_seconds", "0.1"),
            set_gauge(&text, "tenant_queue_depth", "1"),
            set_gauge(&text, "tenant_xacts_active", "1"),
            set_gauge(&text, "tenant_lag_bytes", "0"),
            set_gauge(&text, "tenant_lag_bytes", "18446744073709551615"),
            set_gauge(&text, "tenant_decoder_commit_lsn", "999"),
            set_gauge(&text, "tenant_resume_safe_lsn", "999"),
            text.replace("phase=\"verified\"", "phase=\"other\""),
            text.replace("phase=\"retired\"", "phase=\"other\""),
            text.replace("pending_outstanding_xids 0", "pending_outstanding_xids 1"),
            text.replace("pending_undecidable_xids 0", "pending_undecidable_xids 1"),
            text.replace("mode=\"copy\"} 0", "mode=\"copy\"} 1"),
            text.replace("mode=\"object_store\"", "mode=\"other\""),
            text.replace("mode=\"archive\"} 0", "mode=\"archive\"} 1"),
            text.replace("mode=\"streaming\"} 1", "mode=\"streaming\"} 0"),
            text.replace("source_timeline 1", "source_timeline 4294967296"),
            text.replace("tenant_decoder_commit_lsn", "unknown"),
            text.replace("source_head", "received"),
        ] {
            assert_ne!(dirty, text);
            let out = pg.run(&pg.standby, TABLE, ORACLE, [(200, dirty)], 2);
            assert!(out.contains("apply") || out.contains("invalid Walshadow"));
            assert!(!out.contains("mismatched_rows"));
        }
        let old = format!(
            "{}\nwalshadow_tenant_ack_lsn{{tenant=\"fixture\"}} 100\n# EOF\n",
            common::ACTIVE
        );
        let out = pg.run(&pg.standby, TABLE, ORACLE, [(200, old)], 2);
        assert_eq!(report(out)["status"], "error");
    });
}

#[test]
fn reject_ack_from_a_different_database() {
    with_standby(|pg| {
        let (_, text) = metrics(pg)(1);
        for wrong in [
            text.replace("dbname=\"postgres\"", "dbname=\"other\""),
            text.replace("phase=\"active\"", "phase=\"priming\""),
            text.replace("phase=\"active\"", "phase=\"detached\""),
            text.replace("destination=\"snowflake\"", "destination=\"clickhouse\""),
            text.replace(
                "destination=\"snowflake\"} 1",
                "destination=\"snowflake\"} 0",
            ),
            text.replace(r#",destination="snowflake""#, ""),
        ] {
            let out = pg.run(&pg.standby, TABLE, ORACLE, [(200, wrong)], 2);
            assert!(out.contains("active Snowflake tenant"));
            assert!(!out.contains("last_success"));
        }
        pg.metrics = pg
            .metrics
            .replace("dbname=\"postgres\"", "dbname=\"wrong\"");
        let out = pg.run(&pg.standby, TABLE, &[], [], 2);
        assert!(out.contains("active Snowflake tenant"));
    });
}

#[test]
fn ordinary_comparisons_require_the_same_source_and_destination_kind() {
    with_standby(|pg| {
        let valid = pg.metrics.clone();
        let system = pg.sql(
            &pg.standby,
            "SELECT system_identifier FROM pg_control_system()",
        );
        for (from, to, reason) in [
            (system.trim(), "1", "differs from the Walshadow source"),
            (
                "source_timeline 1",
                "source_timeline 2",
                "differs from the Walshadow source",
            ),
            ("source_info", "unknown", "invalid Walshadow metrics"),
            ("source_timeline", "unknown", "invalid Walshadow metrics"),
            (r#",destination="snowflake""#, "", "active Snowflake tenant"),
            ("snowflake", "clickhouse", "active Snowflake tenant"),
        ] {
            pg.metrics = valid.replace(from, to);
            assert_ne!(pg.metrics, valid);
            let out = pg.run(&pg.standby, TABLE, &[], [], 2);
            assert!(out.contains(reason), "{out}");
            assert!(!out.contains("last_success"));
        }
    });
}

#[test]
fn withhold_results_when_progress_changes_during_reads() {
    with_standby(|pg| {
        let tick = metrics(pg);
        let (_, text) = tick(3);
        for changed in [
            tick(1).1,
            text.replace("source_timeline 1", "source_timeline 2"),
            set_gauge(&text, "tenant_ack_lsn", "0"),
            set_gauge(&text, "tenant_rows_emitted_total", "5"),
            set_gauge(&text, "snowflake_merge_seconds_count", "3"),
            text.replace("phase=\"published\"} 1", "phase=\"published\"} 2"),
            text.replace("phase=\"published\"} 0", "phase=\"published\"} 1"),
            text.replace("phase=\"retired\"} 0", "phase=\"retired\"} 1"),
            text.replace("phase=\"verified\"} 0", "phase=\"verified\"} 1"),
            text.replace("phase=\"active\"", "phase=\"detached\""),
        ] {
            let out = pg.run(
                &pg.standby,
                TABLE,
                ORACLE,
                [
                    tick(1),
                    tick(2),
                    metadata(),
                    page(json!([])),
                    (200, changed),
                ],
                2,
            );
            assert_eq!(report(out)["status"], "error");
        }
        let replies = [
            tick(1),
            tick(2),
            metadata(),
            page(heartbeat()),
            tick(3),
            tick(4),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, reply)| {
            if index == 3 {
                pg.sql(
                    &pg.primary,
                    "UPDATE public.airbyte_heartbeat SET text = 'moved' WHERE id = 0",
                );
                let lsn = pg.sql(&pg.primary, "SELECT pg_current_wal_flush_lsn()");
                pg.wait_for_replay(lsn.trim());
            }
            reply
        });
        let out = pg.run(&pg.standby, TABLE, ORACLE, replies, 2);
        assert!(out.contains("advanced"));
        assert!(!out.contains("tables"));
    });
}

#[test]
fn require_the_same_cluster_and_replayed_record_end() {
    with_standby(|pg| {
        let tick = metrics(pg);
        let system = pg.sql(
            &pg.standby,
            "SELECT system_identifier FROM pg_control_system()",
        );
        for (from, to) in [
            ("source_timeline 1", "source_timeline 2"),
            (system.trim(), "1"),
        ] {
            let wrong = |n| (200, tick(n).1.replace(from, to));
            let out = pg.run(&pg.standby, TABLE, ORACLE, [wrong(1), wrong(2)], 2);
            assert!(out.contains("differs from the Walshadow source"));
        }

        let ahead = |n| {
            (
                200,
                tick(n)
                    .1
                    .lines()
                    .map(|line| {
                        if line.starts_with("walshadow_position_lsn{")
                            || line.starts_with("walshadow_tenant_lag_bytes{")
                        {
                            let (labels, value) = line.rsplit_once(' ').unwrap();
                            format!("{labels} {}\n", value.parse::<u64>().unwrap() + 8)
                        } else {
                            format!("{line}\n")
                        }
                    })
                    .collect(),
            )
        };
        let mut flags = ORACLE.to_owned();
        flags.extend(["--timeout-secs", "1"]);
        let out = pg.run(&pg.standby, TABLE, &flags, [ahead(1), ahead(2)], 2);
        assert!(out.contains("run timeout"));
    });
}

#[test]
fn never_follow_a_redirect_to_another_account() {
    with_standby(|pg| {
        let out = pg.run(&pg.standby, TABLE, &[], [(307, SENTINEL.into())], 2);
        assert!(out.contains("Snowflake rejected request"));
        let tick = metrics(pg);
        let out = pg.run(
            &pg.standby,
            TABLE,
            ORACLE,
            [
                tick(1),
                tick(2),
                metadata(),
                (202, json!({"statementHandle":HANDLE}).to_string()),
                (307, SENTINEL.into()),
            ],
            2,
        );
        assert!(out.contains("Snowflake rejected request"));
        let out = pg.run(&pg.standby, TABLE, ORACLE, [(307, SENTINEL.into())], 2);
        assert!(out.contains("metrics unavailable"));
    });
}

#[test]
fn compare_only_the_parent_heap() {
    with_standby(|pg| {
        let out = pg.run(
            &pg.standby,
            "public.inherited",
            &["--max-rows", "3"],
            vec![metadata(), page(heartbeat())],
            0,
        );
        assert_eq!(report(out)["tables"][0]["source_rows"], 3);
    });
}

#[test]
fn reject_partitioned_roots_before_reading_a_view() {
    with_standby(|pg| {
        let out = pg.run(&pg.standby, "public.partitioned", &[], vec![], 2);
        assert!(out.contains("table"));
        let out = pg.run(
            &pg.standby,
            "public.leaf",
            &[],
            [metadata(), page(json!([["1", "partition only"]]))],
            0,
        );
        assert_eq!(report(out)["tables"][0]["source_rows"], 1);
    });
}

#[test]
fn compare_public_views_after_replay() {
    with_standby(|pg| {
        let target = pg.sql(&pg.primary, "SELECT pg_current_wal_flush_lsn()");
        let tick = metrics(pg);
        let out = pg.run(
            &pg.standby,
            TABLE,
            &[],
            vec![metadata(), page(heartbeat())],
            0,
        );
        let result = report(out);
        assert_eq!(result["status"], "equal");
        let table = &result["tables"][0];
        assert_eq!(table["passes"], 1);
        assert_eq!(table["source_rows"], 3);
        assert_eq!(table["view_rows"], 3);
        assert_eq!(table["sampled_rows"], 3);
        assert_eq!(table["mismatched_buckets"], 0);
        assert_eq!(table["walshadow_reconcile_mismatched_rows"], 0);
        assert!(
            table["walshadow_reconcile_last_success_timestamp"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert!(
            table["walshadow_reconcile_duration_seconds"]
                .as_f64()
                .unwrap()
                > 0.0
        );

        let pending = (202, json!({"statementHandle": HANDLE, "statementStatusUrl":"https://other.snowflakecomputing.com/collect"}).to_string());
        let first = (200, json!({
            "statementHandle": HANDLE,
            "resultSetMetaData": {"numRows": 3, "partitionInfo": [{"rowCount":1}, {"rowCount":2}]},
            "data":[["-7", null]]
        }).to_string());
        let second = (
            200,
            json!({"data":[["0",""], ["9223372036854775807",SENTINEL]]}).to_string(),
        );
        let behind = (200, set_gauge(&tick(1).1, "tenant_ack_lsn", "0"));
        let out = pg.run(
            &pg.standby,
            TABLE,
            &["--oracle", "--target-lsn", target.trim()],
            vec![
                behind,
                tick(1),
                tick(1),
                tick(2),
                metadata(),
                pending,
                first,
                second,
                tick(2),
                tick(2),
                tick(3),
            ],
            0,
        );
        assert_eq!(serde_json::from_str::<Value>(&out).unwrap()["oracle"], true);

        let mut changed = heartbeat();
        changed[0][1] = json!("");
        let mut missing = heartbeat();
        missing.as_array_mut().unwrap().remove(0);
        let mut extra = heartbeat();
        extra.as_array_mut().unwrap().push(json!(["100", "extra"]));
        for (data, field) in [
            (changed, "changed_rows"),
            (extra, "extra_rows"),
            (missing, "missing_rows"),
        ] {
            let out = pg.run(
                &pg.standby,
                TABLE,
                ORACLE,
                vec![tick(1), tick(2), metadata(), page(data), tick(3), tick(4)],
                1,
            );
            let oracle: Value = serde_json::from_str(&out).unwrap();
            assert_eq!(oracle["status"], "mismatch");
            assert_eq!(oracle["tables"][0][field], 1);
            assert_eq!(
                oracle["tables"][0]["walshadow_reconcile_mismatched_rows"],
                1
            );
        }

        let meta = page(json!([
            ["id", "NUMBER", "10", "0"],
            ["part", "TEXT", null, null],
            ["flag", "BOOLEAN", null, null],
            ["balance", "NUMBER", "38", "5"],
            ["raw", "TEXT", null, null],
            ["payload", "BINARY", null, null],
            ["f4", "FLOAT", null, null],
            ["f8", "FLOAT", null, null],
            ["d", "DATE", null, null],
            ["t", "TIME", null, null],
            ["ts", "TIMESTAMP_NTZ", null, null],
            ["tz", "TIMESTAMP_TZ", null, null],
            ["z", "TEXT", null, null],
            ["net", "TEXT", null, null],
            ["info", "TEXT", null, null],
            ["labels", "TEXT", null, null],
            ["Quote\"Here", "TEXT", null, null],
            ["big", "TEXT", null, null],
            ["ch", "NUMBER", "10", "0"]
        ]));
        let data = json!([[
            "-12",
            "a  ",
            "true",
            "123456789012345678901234567890.00001",
            "1.2300",
            "0012ABFF",
            "f4",
            "f8",
            "2000-02-29",
            "03:04:05.100000",
            "1990-01-01 23:59:59.000001",
            "2020-01-01 00:00:00.000000",
            "04:00:00.500000-07:00",
            "192.0.2.1",
            "{\"a\": true, \"b\": 1}",
            "{\"x,y\",p}",
            "a|b",
            "123456789012345678901234567890123456789.0",
            "65"
        ]]);
        pg.run(
            &pg.standby,
            TABLE,
            &["--table", "public.types", "--oracle", "--target-lsn", "0/1"],
            vec![
                tick(1),
                tick(2),
                metadata(),
                page(heartbeat()),
                meta.clone(),
                page(data.clone()),
                tick(3),
                tick(4),
            ],
            0,
        );
        for (index, bad) in [
            (0, "10000000000"),
            (2, "invalid"),
            (6, "NaN"),
            (8, "0000-05-01"),
            (10, "0000-01-01 12:13:00"),
            (11, "2020-01-01 12:13:00.000000001"),
        ] {
            let mut invalid = data.clone();
            invalid[0][index] = json!(bad);
            pg.run(
                &pg.standby,
                "public.types",
                &[],
                vec![meta.clone(), page(invalid)],
                2,
            );
        }
        for (index, replacement) in [(2, "false"), (7, "1.0000000000000000E0")] {
            let mut changed = data.clone();
            changed[0][index] = json!(replacement);
            let out = pg.run(
                &pg.standby,
                "public.types",
                ORACLE,
                vec![
                    tick(1),
                    tick(2),
                    meta.clone(),
                    page(changed),
                    tick(3),
                    tick(4),
                ],
                1,
            );
            assert_eq!(report(out)["tables"][0]["changed_rows"], 1);
        }
    });
}

#[test]
fn require_stable_differences_for_a_second_pass() {
    with_standby(|pg| {
        let mut changed = heartbeat();
        changed[1][1] = json!("changed");
        let mut moving = changed.clone();
        moving[1][1] = json!("changed-again");
        for (data, code, status) in [
            (heartbeat(), 0, "equal"),
            (changed.clone(), 1, "mismatch"),
            (moving, 3, "unsettled"),
        ] {
            let out = pg.run(
                &pg.standby,
                TABLE,
                &["--settle-secs", "1"],
                vec![metadata(), page(changed.clone()), metadata(), page(data)],
                code,
            );
            let result = report(out);
            let table = &result["tables"][0];
            assert_eq!(result["status"], status);
            assert_eq!(table["passes"], 2);
            assert_eq!(table["changed_rows"], u32::from(code == 1));
            assert_eq!(table["unsettled_rows"], u32::from(code == 3));
            assert!(
                table["walshadow_reconcile_duration_seconds"]
                    .as_f64()
                    .unwrap()
                    >= 1.0
            );
        }
        let out = pg.run(
            &pg.standby,
            TABLE,
            &["--rows-per-second", "2"],
            vec![metadata(), page(heartbeat())],
            0,
        );
        let result = report(out);
        let table = &result["tables"][0];
        assert_eq!(table["tenant"], "fixture");
        assert_eq!(table["schema"], "public");
        assert_eq!(table["table"], "airbyte_heartbeat");
        assert_eq!(table["walshadow_reconcile_mismatched_rows"], 0);
        assert!(
            table["walshadow_reconcile_last_success_timestamp"]
                .as_u64()
                .unwrap()
                > 0
        );
        assert!(
            table["walshadow_reconcile_duration_seconds"]
                .as_f64()
                .unwrap()
                >= 1.0
        );

        let drift = [metadata(), page(changed), metadata(), page(heartbeat())]
            .into_iter()
            .enumerate()
            .map(|(index, reply)| {
                if index == 1 {
                    pg.sql(
                        &pg.primary,
                        "ALTER TABLE public.airbyte_heartbeat ALTER COLUMN text TYPE varchar(50)",
                    );
                    let lsn = pg.sql(&pg.primary, "SELECT pg_current_wal_flush_lsn()");
                    pg.wait_for_replay(lsn.trim());
                }
                reply
            });
        let out = pg.run(&pg.standby, TABLE, &["--settle-secs", "1"], drift, 2);
        assert!(out.contains("schema changed"));
    });
}

#[test]
fn reject_incomplete_reads_and_never_echo_diagnostics() {
    with_standby(|pg| {
        let primary = pg.run(&pg.primary, TABLE, &[], vec![], 2);
        assert!(primary.contains("standby"));
        let no_key = pg.run(&pg.standby, "public.no_key", &[], vec![], 2);
        assert!(no_key.contains("primary key"));
        let unsupported = pg.run(&pg.standby, "public.unsupported", &[], vec![], 2);
        assert!(unsupported.contains("unsupported primary key type"));
        let wide = pg.run(&pg.standby, "public.wide", &["--max-mib", "1"], vec![], 2);
        assert!(wide.contains("byte limit"));
        let too_many = pg.run(&pg.standby, TABLE, &["--max-rows", "2"], vec![], 2);
        assert!(too_many.contains("row limit"));
        let truncated = (
            200,
            json!({
                "statementHandle": HANDLE, "data": heartbeat(),
                "resultSetMetaData":{"numRows":4,"partitionInfo":[{"rowCount":4}]}
            })
            .to_string(),
        );
        let wrong_type = page(json!([
            ["id", "NUMBER", "10", "0"],
            ["text", "TEXT", null, null]
        ]));
        let no_parts = (
            200,
            json!({"statementHandle":HANDLE,
            "resultSetMetaData":{"numRows":0,"partitionInfo":[]}, "data":[]})
            .to_string(),
        );
        let short = (
            200,
            json!({"statementHandle":HANDLE,
            "resultSetMetaData":{"numRows":1,"partitionInfo":[{"rowCount":0}]}, "data":[]})
            .to_string(),
        );
        let pending = (202, json!({"statementHandle":HANDLE}).to_string());
        let mismatch = (
            200,
            json!({"statementHandle":"20000000-1111-4222-8333-444444444444"}).to_string(),
        );
        let partitioned = (
            200,
            json!({"statementHandle":HANDLE, "data":[],
            "resultSetMetaData":{"numRows":1,"partitionInfo":[{"rowCount":0},{"rowCount":1}]}})
            .to_string(),
        );
        for (replies, error) in [
            (vec![metadata(), truncated], "incomplete Snowflake"),
            (vec![metadata(), no_parts], "incomplete Snowflake"),
            (vec![metadata(), short], "incomplete Snowflake"),
            (
                vec![metadata(), pending, mismatch.clone()],
                "incomplete Snowflake",
            ),
            (
                vec![metadata(), partitioned, mismatch],
                "incomplete Snowflake",
            ),
            (
                vec![metadata(), page(json!([["1", "one"], ["1", "two"]]))],
                "duplicate primary key",
            ),
            (
                vec![metadata(), page(json!([[null, SENTINEL]]))],
                "null primary key",
            ),
            (
                vec![metadata(), page(json!([[SENTINEL, null]]))],
                "invalid number",
            ),
            (
                vec![metadata(), page(json!([[SENTINEL]]))],
                "unexpected result width",
            ),
            (vec![wrong_type], "schema differs"),
            (vec![page(json!([[null]]))], "schema differs"),
            (vec![page(json!([]))], "view missing"),
            (vec![(422, SENTINEL.into())], "Snowflake rejected"),
            (vec![(200, SENTINEL.into())], "invalid Snowflake response"),
        ] {
            let out = pg.run(&pg.standby, TABLE, &[], replies, 2);
            assert!(out.contains(error), "{out}");
            assert!(!out.contains("last_success"));
        }
        let mut data = heartbeat();
        data.as_array_mut().unwrap().push(json!(["100", null]));
        let out = pg.run(
            &pg.standby,
            TABLE,
            &["--max-rows", "3"],
            vec![metadata(), page(data)],
            2,
        );
        assert!(out.contains("Snowflake row limit"));

        let other = (
            200,
            "walshadow_tenant_ack_lsn{tenant=\"another\"} 10\n# EOF\n".to_owned(),
        );
        let out = pg.run(&pg.standby, TABLE, ORACLE, vec![other], 2);
        assert!(out.contains("missing or invalid Walshadow"));
        let tick = metrics(pg);
        let out = pg.run(
            &pg.standby,
            TABLE,
            &[
                "--oracle",
                "--target-lsn",
                "FFFFFFFF/FFFFFFFF",
                "--timeout-secs",
                "1",
            ],
            std::iter::repeat(tick(1)),
            2,
        );
        assert!(out.contains("run timeout"));
        let out = pg.run(
            &pg.standby,
            TABLE,
            &["--oracle", "--target-lsn", "0/1", "--timeout-secs", "1"],
            [tick(1), tick(2), metadata(), page(json!([]))]
                .into_iter()
                .chain(std::iter::repeat(tick(2))),
            2,
        );
        assert!(out.contains("run timeout"));
        assert!(!out.contains("tables"));
        let duplicate = (
            200,
            tick(1).1.replace(
                "# EOF",
                "walshadow_tenant_ack_lsn{tenant=\"fixture\"} 1\n# EOF",
            ),
        );
        for (bad, reason) in [
            (duplicate, "ambiguous Walshadow"),
            ((403, SENTINEL.into()), "metrics unavailable"),
        ] {
            let out = pg.run(&pg.standby, TABLE, ORACLE, vec![bad], 2);
            assert!(out.contains(reason));
        }
        pg.trust_https_ca = false;
        let untrusted = pg.run(&pg.standby, TABLE, &[], vec![], 2);
        assert!(untrusted.contains("metrics read failed"));
        pg.trust_https_ca = true;
        std::fs::write(pg.root.join("token"), "token with spaces").unwrap();
        assert!(
            pg.run(&pg.standby, TABLE, &[], vec![], 2)
                .contains("credential file")
        );
        let password = std::fs::read(pg.root.join("password")).unwrap();
        std::fs::write(pg.root.join("password"), "").unwrap();
        assert!(
            pg.run(&pg.standby, TABLE, &[], vec![], 2)
                .contains("password file")
        );
        std::fs::write(pg.root.join("password"), password).unwrap();
        std::fs::write(pg.root.join("pg-ca.crt"), b"invalid test certificate").unwrap();
        let out = pg.run(&pg.standby, TABLE, &[], vec![], 2);
        assert!(
            out.contains("TLS connection failed") || out.contains("CA file"),
            "{out}"
        );
    });
}

#[test]
fn reject_missing_context_without_showing_supplied_arguments() {
    let cli = || std::process::Command::new(env!("CARGO_BIN_EXE_walshadow-reconcile"));
    let help = cli().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("public.airbyte_heartbeat")
    );
    let args = [
        "--config", SENTINEL, "--tenant", "fixture", "--table", TABLE,
    ];
    let context = [
        "--snowflake-database",
        "TRIAL",
        "--snowflake-schema",
        "TEST",
    ];
    let removed = [context.as_slice(), &["--prometheus"]].concat();
    for extra in [&[][..], &context[..2], &removed] {
        let out = cli().args(args).args(extra).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        let message = String::from_utf8(out.stderr).unwrap();
        assert!(!message.contains(SENTINEL));
        assert_eq!(report(message)["error"], "invalid arguments, see --help");
    }
    let missing = cli().args(args).args(context).output().unwrap();
    assert_eq!(missing.status.code(), Some(2));
    assert!(missing.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&missing.stdout).unwrap(),
        json!({"status": "error", "error": "cannot read config"})
    );
}
