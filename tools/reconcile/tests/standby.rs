mod common;
use common::{HANDLE, Reply, SENTINEL, page, with_standby};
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

fn ack(lsn: u64) -> Reply {
    (
        200,
        format!(
            "walshadow_tenant_ack_lsn{{tenant=\"another\"}} 999\nwalshadow_tenant_ack_lsn{{tenant=\"fixture\"}} {lsn}\n"
        ),
    )
}

fn report(output: String) -> Value {
    serde_json::from_str(&output).unwrap()
}

#[test]
fn compare_public_views_after_replay() {
    with_standby(|pg| {
        let out = pg.run(
            &pg.standby,
            TABLE,
            &[],
            vec![metadata(), page(heartbeat())],
            0,
        );
        let report = report(out);
        assert_eq!(report["status"], "equal");
        let table = &report["tables"][0];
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

        let pending = (202, json!({"statementHandle": HANDLE}).to_string());
        let first = (200, json!({
            "statementHandle": HANDLE,
            "resultSetMetaData": {"numRows": 3, "partitionInfo": [{"rowCount":1}, {"rowCount":2}]},
            "data":[["-7", null]]
        }).to_string());
        let second = (
            200,
            json!({"data":[["0",""], ["9223372036854775807",SENTINEL]]}).to_string(),
        );
        let out = pg.run(
            &pg.standby,
            TABLE,
            ORACLE,
            vec![ack(0), ack(1), metadata(), pending, first, second],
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
                vec![ack(1), metadata(), page(data)],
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
            "0.10000000149011612",
            "0.0",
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
                ack(1),
                metadata(),
                page(heartbeat()),
                meta.clone(),
                page(data.clone()),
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
        let mut changed = data;
        changed[0][2] = json!("false");
        pg.run(
            &pg.standby,
            "public.types",
            ORACLE,
            vec![ack(1), meta, page(changed)],
            1,
        );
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
            &["--prometheus", "--rows-per-second", "2"],
            vec![metadata(), page(heartbeat())],
            0,
        );
        let labels = r#"{tenant="fixture",schema="public",table="airbyte_heartbeat"}"#;
        assert!(out.contains(&format!("walshadow_reconcile_mismatched_rows{labels} 0")));
        assert!(out.contains(&format!(
            "walshadow_reconcile_last_success_timestamp{labels} "
        )));
        let duration = out
            .lines()
            .find_map(|line| {
                line.strip_prefix(&format!("walshadow_reconcile_duration_seconds{labels} "))
            })
            .unwrap();
        assert!(duration.parse::<f64>().unwrap() >= 1.0);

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
                    let check = format!(
                        "SELECT pg_last_wal_replay_lsn() >= '{}'::pg_lsn",
                        lsn.trim()
                    );
                    let start = std::time::Instant::now();
                    while pg.sql(&pg.standby, &check).trim() != "t" {
                        assert!(start.elapsed().as_secs() < 5, "standby did not replay DDL");
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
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
            "walshadow_tenant_ack_lsn{tenant=\"another\"} 10\n".to_owned(),
        );
        let out = pg.run(&pg.standby, TABLE, ORACLE, vec![other], 2);
        assert!(out.contains("missing or invalid tenant"));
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
            vec![ack(u64::MAX)],
            2,
        );
        assert!(out.contains("run timeout"));
        let duplicate = (200, ack(1).1.repeat(2));
        for (bad, reason) in [
            (duplicate, "ambiguous tenant"),
            ((403, SENTINEL.into()), "metrics unavailable"),
        ] {
            let out = pg.run(&pg.standby, TABLE, ORACLE, vec![bad], 2);
            assert!(out.contains(reason));
        }
        pg.trust_https_ca = false;
        let untrusted = pg.run(&pg.standby, TABLE, &[], vec![], 2);
        assert!(untrusted.contains("HTTPS request failed"));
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
        std::fs::write(pg.root.join("ca.crt"), b"invalid test certificate").unwrap();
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
        "--config",
        SENTINEL,
        "--tenant",
        "fixture",
        "--table",
        TABLE,
        "--prometheus",
    ];
    for extra in [
        &[][..],
        &["--snowflake-database", "TRIAL"],
        &[
            "--snowflake-database",
            "TRIAL",
            "--snowflake-schema",
            "TEST",
        ],
    ] {
        let out = cli().args(args).args(extra).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        let message = String::from_utf8(out.stderr).unwrap();
        assert!(!message.contains(SENTINEL));
        assert_eq!(report(message)["status"], "error");
    }
}
