use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        bytes.extend_from_slice(&buf[..n]);
        let Some(split) = bytes.windows(4).position(|x| x == b"\r\n\r\n") else {
            continue;
        };
        let header = String::from_utf8_lossy(&bytes[..split]);
        let length = header
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length: ")
                    .and_then(|n| n.parse::<usize>().ok())
            })
            .unwrap_or(0);
        if bytes.len() >= split + 4 + length {
            break;
        }
    }
    String::from_utf8_lossy(&bytes).to_string()
}

pub(crate) async fn server(
    responses: Vec<(u16, &'static str)>,
) -> (Url, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut stream).await);
            let reason = match status {
                200 => "OK",
                202 => "Accepted",
                302 => "Found",
                503 => "Unavailable",
                _ => "Error",
            };
            let reply = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        requests
    });
    (url, task)
}

pub(crate) async fn client(url: Url) -> SnowflakeHttp {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.keep().join("token");
    tokio::fs::write(&path, "test-token\n").await.unwrap();
    SnowflakeHttp::for_test(HttpConfig {
        account_url: url,
        auth: AuthConfig::OAuthTokenFile { path },
        user_agent: "walshadow/test".into(),
        database: Some("DB".into()),
        schema: Some("PUBLIC".into()),
        warehouse: Some("WH".into()),
        role: None,
        statement_timeout: std::time::Duration::from_secs(60),
        sql_async: false,
        primary_role_only: false,
        run_prefix: None,
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    })
    .unwrap()
}

pub(crate) fn request_json(request: &str) -> Value {
    let (_, body) = request.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(body).unwrap()
}

pub(crate) fn request_query_tag(request: &str) -> Value {
    let body = request_json(request);
    let raw = body["parameters"]["query_tag"].as_str().unwrap();
    serde_json::from_str(raw).unwrap()
}

const TEST_TAG: QueryTag<'static> = QueryTag {
    tenant: "acme",
    schema: Some("public"),
    table: Some("orders"),
    kind: StatementKind::Verify,
};

#[test]
fn query_tag_serializes_all_kinds_escapes_identifiers_and_omits_absent_table() -> Result<()> {
    for (kind, expected) in [
        (StatementKind::Merge, "merge"),
        (StatementKind::Copy, "copy"),
        (StatementKind::Ddl, "ddl"),
        (StatementKind::Receipt, "receipt"),
        (StatementKind::Verify, "verify"),
        (StatementKind::Cleanup, "cleanup"),
    ] {
        let encoded = QueryTag {
            tenant: "acme",
            schema: None,
            table: None,
            kind,
        }
        .encode()?;
        let parsed: Value = serde_json::from_str(&encoded).unwrap();
        assert_eq!(parsed, json!({"tenant": "acme", "kind": expected}));
        assert!(parsed.get("schema").is_none());
        assert!(parsed.get("table").is_none());
    }
    let escaped = QueryTag {
        tenant: "acme",
        schema: Some("my\"ns"),
        table: Some("t\\1\n"),
        kind: StatementKind::Ddl,
    }
    .encode()?;
    let parsed: Value = serde_json::from_str(&escaped).unwrap();
    assert_eq!(
        parsed,
        json!({"tenant": "acme", "schema": "my\"ns", "table": "t\\1\n", "kind": "ddl"})
    );
    Ok(())
}

#[test]
fn query_tag_distinguishes_dotted_schema_and_table_identifiers() -> Result<()> {
    let a = QueryTag {
        tenant: "acme",
        schema: Some("sales.eu"),
        table: Some("orders"),
        kind: StatementKind::Merge,
    }
    .encode()?;
    let b = QueryTag {
        tenant: "acme",
        schema: Some("sales"),
        table: Some("eu.orders"),
        kind: StatementKind::Merge,
    }
    .encode()?;
    assert_ne!(a, b);
    assert_eq!(
        serde_json::from_str::<Value>(&a).unwrap(),
        json!({"tenant": "acme", "schema": "sales.eu", "table": "orders", "kind": "merge"})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&b).unwrap(),
        json!({"tenant": "acme", "schema": "sales", "table": "eu.orders", "kind": "merge"})
    );
    Ok(())
}

#[test]
fn rejects_non_https_and_credential_urls() {
    let config = |url: &str| HttpConfig {
        account_url: Url::parse(url).unwrap(),
        auth: AuthConfig::OAuthTokenFile {
            path: "token".into(),
        },
        user_agent: "walshadow/test".into(),
        database: None,
        schema: None,
        warehouse: None,
        role: None,
        statement_timeout: std::time::Duration::from_secs(60),
        sql_async: false,
        primary_role_only: false,
        run_prefix: None,
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    };
    assert!(SnowflakeHttp::new(config("http://example.snowflakecomputing.com/")).is_err());
    assert!(SnowflakeHttp::new(config("https://u:p@example.snowflakecomputing.com/")).is_err());
    assert!(SnowflakeHttp::new(config("https://example.snowflakecomputing.com/path")).is_err());
}

#[tokio::test]
async fn sql_retry_receipts_are_stable_within_a_destination_and_isolated_between_destinations()
-> Result<()> {
    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let first = client(url.clone()).await;
    let restarted = client(url).await;
    let operation = Uuid::new_v4();
    let receipt = first.sql_request_id(operation)?;
    assert_eq!(receipt, restarted.sql_request_id(operation)?);
    first.edit_config(|c| c.database = Some("OTHER_DB".into()));
    assert_ne!(receipt, first.sql_request_id(operation)?);
    first.edit_config(|c| c.database = Some("DB".into()));
    first.edit_config(|c| c.schema = Some("OTHER_SCHEMA".into()));
    assert_ne!(receipt, first.sql_request_id(operation)?);
    assert_ne!(receipt, restarted.sql_request_id(Uuid::new_v4())?);
    Ok(())
}

#[tokio::test]
async fn run_prefix_separates_sql_retries_and_refuses_live_toggles() -> Result<()> {
    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let original = client(url.clone()).await;
    let operation = Uuid::parse_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").unwrap();
    let legacy = original.sql_request_id(operation)?;
    assert_eq!(legacy.to_string(), "c17317fd-ed50-0827-9fdf-98739f13fce4");
    let first = client(url.clone()).await;
    first.edit_config(|c| c.run_prefix = Some("trial_a".into()));
    let restarted = client(url.clone()).await;
    restarted.edit_config(|c| c.run_prefix = Some("trial_a".into()));
    let next = client(url).await;
    next.edit_config(|c| c.run_prefix = Some("trial_b".into()));
    let receipt = first.sql_request_id(operation)?;
    assert_ne!(legacy, receipt);
    assert_eq!(receipt, restarted.sql_request_id(operation)?);
    assert_ne!(receipt, next.sql_request_id(operation)?);
    assert!(first.update_config((*next.cfg()).clone()).is_err());
    assert!(original.update_config((*first.cfg()).clone()).is_err());
    assert_eq!(first.sql_request_id(operation)?, receipt);
    Ok(())
}

#[tokio::test]
async fn primary_role_only_separates_request_ids_and_refuses_live_toggles() -> Result<()> {
    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let default = client(url.clone()).await;
    let operation = Uuid::parse_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").unwrap();
    let original = default.sql_request_id(operation)?;
    assert_eq!(original.to_string(), "c17317fd-ed50-0827-9fdf-98739f13fce4");
    let mut next = (*default.cfg()).clone();
    next.primary_role_only = true;
    assert!(default.update_config(next).is_err());
    assert_eq!(default.sql_request_id(operation)?, original);
    let restricted = client(url.clone()).await;
    restricted.edit_config(|c| c.primary_role_only = true);
    let restarted = client(url).await;
    restarted.edit_config(|c| c.primary_role_only = true);
    let scoped = restricted.sql_request_id(operation)?;
    assert_ne!(scoped, original);
    assert_eq!(restarted.sql_request_id(operation)?, scoped);
    assert!(restricted.update_config((*default.cfg()).clone()).is_err());
    assert_eq!(restricted.sql_request_id(operation)?, scoped);
    Ok(())
}

const ROLE_PARENT: &str = r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","33333333-3333-4333-8333-333333333333"]}"#;
const ROLE_PREFIX: &str = r#"{"statementHandle":"22222222-2222-4222-8222-222222222222","resultSetMetaData":{"rowType":[{"name":"status"}],"partitionInfo":[{}]},"data":[["Statement executed successfully."]]}"#;
const ROLE_QUERY: &str = r#"{"statementHandle":"33333333-3333-4333-8333-333333333333","resultSetMetaData":{"rowType":[{"name":"VALUE"}],"partitionInfo":[{}]},"data":[["result"]]}"#;

#[tokio::test]
async fn primary_role_only_returns_the_query_for_one_shot_and_durable_sql() -> Result<()> {
    for one_shot in [true, false] {
        let (url, task) = server(vec![
            (503, "unavailable"),
            (200, ROLE_PARENT),
            (200, ROLE_PREFIX),
            (200, ROLE_QUERY),
        ])
        .await;
        let client = client(url).await;
        client.edit_config(|c| {
            c.primary_role_only = true;
            c.role = Some("REPLICATION".into());
        });
        let operation = Uuid::new_v4();
        let sql = "SELECT ';' AS VALUE";
        let query = if one_shot {
            client.execute_sql_once(sql, TEST_TAG).await
        } else {
            client.execute_sql(sql, operation, TEST_TAG).await
        }
        .unwrap();
        assert_eq!(
            query.statement_handle,
            "33333333-3333-4333-8333-333333333333"
        );
        assert_eq!(query.rows, vec![vec![json!("result")]]);
        assert_eq!(query.row_type, json!([{"name":"VALUE"}]));
        let requests = task.await.unwrap();
        assert_eq!(requests.len(), 4);
        for request in &requests {
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("x-snowflake-role: replication\r\n")
            );
        }
        let first_id = requests[0]
            .split("requestId=")
            .nth(1)
            .unwrap()
            .split(['&', ' '])
            .next()
            .unwrap();
        if !one_shot {
            assert_eq!(first_id, client.sql_request_id(operation)?.to_string());
        }
        for (attempt, request) in requests[..2].iter().enumerate() {
            assert!(request.starts_with("POST /api/v2/statements?"));
            assert!(request.contains(&format!("requestId={first_id}")));
            assert_eq!(request.contains("async=true"), !one_shot);
            assert_eq!(request.contains("retry=true"), !one_shot || attempt > 0);
            let body = request_json(request);
            assert_eq!(
                body["statement"],
                format!("USE SECONDARY ROLES NONE;\n{sql}")
            );
            assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "2");
            assert_eq!(body["parameters"]["query_tag"], TEST_TAG.encode()?);
            assert_eq!(body["role"], "REPLICATION");
            assert_eq!(body["warehouse"], "WH");
        }
        assert!(
            requests[2].starts_with("GET /api/v2/statements/22222222-2222-4222-8222-222222222222")
        );
        assert!(
            requests[3].starts_with("GET /api/v2/statements/33333333-3333-4333-8333-333333333333")
        );
    }
    Ok(())
}

#[tokio::test]
async fn primary_role_only_polls_one_transaction_and_keeps_its_result_order() -> Result<()> {
    let (url, task) = server(vec![
        (202, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","33333333-3333-4333-8333-333333333333","44444444-4444-4444-8444-444444444444"]}"#),
        (202, r#"{"statementHandle":"22222222-2222-4222-8222-222222222222"}"#),
        (200, ROLE_PREFIX),
        (200, ROLE_QUERY),
        (200, r#"{"statementHandle":"44444444-4444-4444-8444-444444444444","resultSetMetaData":{"rowType":[],"partitionInfo":[{},{}]},"data":[["commit"]]}"#),
        (200, r#"{"data":[["second partition"]]}"#),
    ]).await;
    let client = client(url).await;
    client.edit_config(|c| c.primary_role_only = true);
    let id = Uuid::new_v4();
    let tag = QueryTag {
        kind: StatementKind::Merge,
        ..TEST_TAG
    };
    let results = client
        .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], id, tag)
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].rows, vec![vec![json!("result")]]);
    assert_eq!(
        results[1].rows,
        vec![vec![json!("commit")], vec![json!("second partition")]]
    );
    let requests = task.await.unwrap();
    assert_eq!(
        requests.iter().filter(|r| r.starts_with("POST ")).count(),
        1
    );
    let body = request_json(&requests[0]);
    assert_eq!(
        body["statement"],
        "USE SECONDARY ROLES NONE;\nBEGIN;\nCOMMIT"
    );
    assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "3");
    assert_eq!(body["parameters"]["query_tag"], tag.encode()?);
    assert!(requests[0].contains(&format!("requestId={}", client.sql_request_id(id)?)));
    assert!(requests[0].contains("async=true"));
    assert!(requests[0].contains("retry=true"));
    assert!(requests[6].contains("partition=1"));
    Ok(())
}

#[tokio::test]
async fn primary_role_only_rejects_incomplete_mismatched_and_failed_statements() {
    let failure = (422, r#"{"code":"003001","message":"redacted field"}"#);
    for (responses, reason) in [
        (
            vec![(200, DONE)],
            "missing individual SQL statement handles",
        ),
        (
            vec![(
                200,
                r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["33333333-3333-4333-8333-333333333333"]}"#,
            )],
            "handle count mismatch",
        ),
        (
            vec![(
                200,
                r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["11111111-1111-4111-8111-111111111111","33333333-3333-4333-8333-333333333333"]}"#,
            )],
            "duplicate parent",
        ),
        (
            vec![(
                200,
                r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA"]}"#,
            )],
            "duplicate individual",
        ),
        (
            vec![(
                200,
                r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["bad","33333333-3333-4333-8333-333333333333"]}"#,
            )],
            "invalid individual statement UUID",
        ),
        (
            vec![
                (
                    202,
                    r#"{"statementHandle":"55555555-5555-4555-8555-555555555555"}"#,
                ),
                (200, ROLE_PARENT),
            ],
            "parent statement handle mismatch",
        ),
        (
            vec![(200, ROLE_PARENT), (200, ROLE_QUERY)],
            "result handle mismatch",
        ),
        (
            vec![(200, ROLE_PARENT), (202, ROLE_QUERY)],
            "result handle mismatch",
        ),
        (
            vec![
                (200, ROLE_PARENT),
                (
                    200,
                    r#"{"statementHandle":"22222222-2222-4222-8222-222222222222","statementHandles":[]}"#,
                ),
            ],
            "unexpected nested SQL statement handles",
        ),
        (
            vec![
                (200, ROLE_PARENT),
                (200, ROLE_PREFIX),
                (
                    200,
                    r#"{"statementHandle":"33333333-3333-4333-8333-333333333333","resultSetMetaData":{"rowType":[],"partitionInfo":[{},{}]},"data":[]}"#,
                ),
                (200, ROLE_PREFIX),
            ],
            "partition handle mismatch",
        ),
        (
            vec![(200, ROLE_PARENT), (200, ROLE_PREFIX), (200, ROLE_PREFIX)],
            "result handle mismatch",
        ),
        (vec![(200, ROLE_PARENT), failure], "HTTP 422"),
        (
            vec![(200, ROLE_PARENT), (200, ROLE_PREFIX), failure],
            "HTTP 422",
        ),
    ] {
        let expected = responses.len();
        let (url, task) = server(responses).await;
        let client = client(url).await;
        client.edit_config(|c| c.primary_role_only = true);
        let error = client
            .execute_sql_once("SELECT 1", TEST_TAG)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(reason), "{error}");
        assert!(!error.contains("redacted field"));
        assert_eq!(task.await.unwrap().len(), expected);
    }
}

#[tokio::test]
async fn sql_polls_and_reads_all_partitions_with_context() -> Result<()> {
    let handle = "11111111-1111-4111-8111-111111111111";
    let (url, task) = server(vec![
        (202, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{},{}]},"data":[["1"]]}"#),
        (200, r#"{"data":[["2"]]}"#),
    ]).await;
    let client = client(url).await;
    let id = Uuid::new_v4();
    let result = client.execute_sql("SELECT 1", id, TEST_TAG).await.unwrap();
    assert_eq!(result.statement_handle, handle);
    assert_eq!(result.rows.len(), 2);
    let requests = task.await.unwrap();
    assert!(requests[0].contains(&format!("requestId={}", client.sql_request_id(id)?)));
    assert!(requests[0].contains("\"warehouse\":\"WH\""));
    let body = request_json(&requests[0]);
    assert!(body["parameters"].get("MULTI_STATEMENT_COUNT").is_none());
    assert_eq!(
        request_query_tag(&requests[0]),
        json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "verify"})
    );
    assert!(requests[2].contains("partition=1"));
    Ok(())
}

#[tokio::test]
async fn retry_keeps_request_id_and_restart_safe_retry_flag() -> Result<()> {
    let (url, task) = server(vec![
        (503, "upstream unavailable"),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
    ]).await;
    let client = client(url).await;
    let id = Uuid::new_v4();
    client.execute_sql("SELECT 1", id, TEST_TAG).await.unwrap();
    let requests = task.await.unwrap();
    let expected = format!("requestId={}", client.sql_request_id(id)?);
    assert!(requests.iter().all(|request| request.contains(&expected)));
    assert!(requests[0].contains("retry=true"));
    assert!(requests[1].contains("retry=true"));
    for request in &requests {
        assert_eq!(
            request_query_tag(request),
            json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "verify"})
        );
    }
    Ok(())
}

#[tokio::test]
async fn multi_statement_requires_and_checks_each_individual_result() {
    let (url, task) = server(vec![
        (202, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","33333333-3333-4333-8333-333333333333"]}"#),
        (200, r#"{"statementHandle":"22222222-2222-4222-8222-222222222222","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
        (200, r#"{"statementHandle":"33333333-3333-4333-8333-333333333333","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
    ]).await;
    let client = client(url).await;
    let merge_tag = QueryTag {
        tenant: "acme",
        schema: Some("public"),
        table: Some("orders"),
        kind: StatementKind::Merge,
    };
    let results = client
        .execute_sql_multi(
            &["BEGIN".into(), "COMMIT".into()],
            Uuid::new_v4(),
            merge_tag,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let requests = task.await.unwrap();
    let body = request_json(&requests[0]);
    assert_eq!(body["parameters"]["MULTI_STATEMENT_COUNT"], "2");
    assert_eq!(
        request_query_tag(&requests[0]),
        json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "merge"})
    );
    assert!(requests[0].contains("BEGIN;\\nCOMMIT"));
    assert!(requests[2].contains("/api/v2/statements/22222222-2222-4222-8222-222222222222"));
    assert!(requests[3].contains("/api/v2/statements/33333333-3333-4333-8333-333333333333"));
}

#[tokio::test]
async fn multi_statement_fails_if_any_individual_statement_fails() {
    let (url, task) = server(vec![
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","33333333-3333-4333-8333-333333333333"]}"#),
        (200, r#"{"statementHandle":"22222222-2222-4222-8222-222222222222","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
        (422, r#"{"code":"100183","message":"statement failed"}"#),
    ]).await;
    let client = client(url).await;
    assert!(
        client
            .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4(), TEST_TAG)
            .await
            .is_err()
    );
    assert_eq!(task.await.unwrap().len(), 3);
}

#[tokio::test]
async fn multi_statement_rejects_duplicate_child_handles() {
    let (url, task) = server(vec![(200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","22222222-2222-4222-8222-222222222222"]}"#)]).await;
    let client = client(url).await;
    assert!(
        client
            .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4(), TEST_TAG)
            .await
            .is_err()
    );
    assert_eq!(task.await.unwrap().len(), 1);
}

#[tokio::test]
async fn redirect_is_not_followed_with_bearer_token() {
    let (url, task) = server(vec![(302, r#"{"code":"redirect"}"#)]).await;
    let client = client(url).await;
    assert!(
        client
            .execute_sql("SELECT 1", Uuid::new_v4(), TEST_TAG)
            .await
            .is_err()
    );
    assert_eq!(task.await.unwrap().len(), 1);
}

#[tokio::test]
async fn named_channel_open_append_and_status_use_scoped_token() {
    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (200, "scoped-token"),
        (200, r#"{"next_continuation_token":"cont-1","channel_status":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_error_count":0}}"#),
        (200, r#"{"next_continuation_token":"cont-2"}"#),
        // Host and scoped token are cached across ingest calls
        (200, r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","last_committed_offset_token":"7","rows_inserted":1,"rows_parsed":1,"rows_errors":0}}}"#),
    ]).await;
    let client = client(url).await;
    client.edit_config(|c| c.role = Some("STREAMING_ROLE".into()));
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };
    let opened = client.open_channel(&channel, Some("6")).await.unwrap();
    assert_eq!(opened.continuation_token, "cont-1");
    let next = client
        .append_rows(
            &channel,
            &opened.continuation_token,
            "7",
            "7",
            &[json!({"A":1})],
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    assert_eq!(next, "cont-2");
    assert_eq!(
        client
            .channel_status(&channel)
            .await
            .unwrap()
            .last_committed_offset_token
            .as_deref(),
        Some("7")
    );
    let requests = task.await.unwrap();
    assert!(requests.iter().all(|request| {
        request
            .to_ascii_lowercase()
            .contains("x-snowflake-role: streaming_role")
    }));
    assert!(requests[1].contains("POST /oauth/token"));
    assert!(requests[1].contains("scope=127.0.0.1+session%3Arole%3ASTREAMING_ROLE"));
    assert!(
        requests[1].contains("Authorization: Bearer test-token")
            || requests[1].contains("authorization: Bearer test-token")
    );
    assert!(
        requests[2]
            .contains("PUT /v2/streaming/databases/DB/schemas/PUBLIC/pipes/PIPE/channels/CH")
    );
    assert!(requests[2].contains("scoped-token"));
    assert!(
        requests[3].contains(
            "/v2/streaming/data/databases/DB/schemas/PUBLIC/pipes/PIPE/channels/CH/rows?"
        )
    );
    assert!(requests[3].contains("{\"A\":1}\n"));
    assert!(
        requests[4]
            .contains("/v2/streaming/databases/DB/schemas/PUBLIC/pipes/PIPE:bulk-channel-status")
    );
}

#[tokio::test]
async fn explicit_reopen_with_durable_replay_allows_uncommitted_discard() {
    let (url, task) = server(vec![
        (200, r#"{"hostname":"127.0.0.1"}"#),
        (200, r#"{"token":"scoped-token"}"#),
        (200, r#"{"next_continuation_token":"next","channel_status":{"channel_status_code":"ACTIVE","last_committed_offset_token":"prior","rows_inserted":1,"rows_parsed":1,"rows_error_count":0}}"#),
    ]).await;
    let client = client(url).await;
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };
    let opened = client
        .reopen_channel_with_durable_replay(&channel, None)
        .await
        .unwrap();
    assert_eq!(
        opened.status.last_committed_offset_token.as_deref(),
        Some("prior")
    );
    let requests = task.await.unwrap();
    assert!(requests[2].contains("\"fail_on_uncommitted_rows\":false"));
}

#[test]
fn rejected_rows_are_never_success() {
    let status = json!({"channel_status_code":"ACTIVE","rows_inserted":4,"rows_parsed":5,"rows_error_count":1,"last_committed_offset_token":"5"});
    assert!(parse_status(&status).is_err());
    let missing = json!({"channel_status_code":"ACTIVE","rows_inserted":4,"rows_parsed":5});
    assert!(parse_status(&missing).is_err());
}

#[test]
fn hostname_cannot_escape_account_domain() {
    let account = Url::parse("https://acct.us-east-2.snowflakecomputing.com/").unwrap();
    assert!(
        validate_ingest_host("ingest.snowflakecomputing.com.evil.test", &account, &[]).is_err()
    );
    assert!(
        validate_ingest_host(
            "acct.us-east-2.ingest.snowflakecomputing.com",
            &account,
            &[]
        )
        .is_ok()
    );
    assert!(
        validate_ingest_host(
            "AB12345.ingest.xyzabc.snowflakecomputing.com",
            &account,
            &[]
        )
        .is_ok()
    );
    assert!(
        validate_ingest_host(
            "acct.ingest.privatelink.snowflakecomputing.com",
            &account,
            &[]
        )
        .is_ok()
    );
    assert!(validate_ingest_host("acct.ingest.evil.test", &account, &[]).is_err());
    assert!(validate_ingest_host("acct.ingest.snowflakecomputing.cn", &account, &[]).is_err());
    assert!(validate_ingest_host("acct.ingest..snowflakecomputing.com", &account, &[]).is_err());
    assert!(validate_ingest_host("ingest.snowflakecomputing.com", &account, &[]).is_err());

    let cn_account = Url::parse("https://acct.cn-northwest-1.snowflakecomputing.cn/").unwrap();
    assert!(validate_ingest_host("acct.ingest.snowflakecomputing.cn", &cn_account, &[]).is_ok());
    assert!(validate_ingest_host("acct.ingest.snowflakecomputing.com", &cn_account, &[]).is_err());

    let custom_account = Url::parse("https://acct.snowflake-proxy.example.internal/").unwrap();
    let extra = vec!["snowflake-proxy.example.internal".to_owned()];
    assert!(
        validate_ingest_host(
            "acct.ingest.snowflake-proxy.example.internal",
            &custom_account,
            &extra
        )
        .is_ok()
    );
    assert!(
        validate_ingest_host(
            "acct.ingest.snowflake-proxy.example.internal",
            &custom_account,
            &[]
        )
        .is_err()
    );
    assert!(
        validate_ingest_host(
            "acct.ingest.snowflakecomputing.com",
            &custom_account,
            &extra
        )
        .is_err()
    );
    assert!(
        validate_ingest_host(
            "ingest.snowflake-proxy.example.internal",
            &custom_account,
            &extra
        )
        .is_err()
    );
}

#[test]
fn deployed_success_status_still_requires_zero_rejected_rows() {
    let mut status = json!({"channel_status_code":"SUCCESS","rows_inserted":1,"rows_parsed":1,"rows_error_count":0});
    assert!(parse_status(&status).is_ok());
    status["rows_error_count"] = json!(1);
    assert!(parse_status(&status).is_err());
    status["rows_error_count"] = json!(0);
    status["channel_status_code"] = json!("FAILED");
    assert!(parse_status(&status).is_err());
}

#[test]
fn streaming_scalar_accepts_deployed_and_documented_encodings() {
    assert_eq!(
        streaming_scalar(b"token-value\n", "token").unwrap(),
        "token-value"
    );
    assert_eq!(
        streaming_scalar(br#""token-value""#, "token").unwrap(),
        "token-value"
    );
    assert_eq!(
        streaming_scalar(br#"{"token":"token-value"}"#, "token").unwrap(),
        "token-value"
    );
    assert!(streaming_scalar(b"{}", "token").is_err());
    assert!(streaming_scalar(b"<html>bad response</html>", "token").is_err());
    assert!(streaming_scalar(b"", "token").is_err());
}

const DONE: &str = r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#;

#[tokio::test]
async fn one_shot_statement_marks_only_its_own_retries_as_resubmissions() {
    let (url, task) = server(vec![(503, "upstream unavailable"), (200, DONE)]).await;
    let client = client(url).await;
    let tag = QueryTag {
        tenant: "acme",
        schema: None,
        table: None,
        kind: StatementKind::Ddl,
    };
    client.execute_sql_once("SHOW VIEWS", tag).await.unwrap();
    let requests = task.await.unwrap();
    assert!(!requests[0].contains("retry=true"));
    assert!(requests[1].contains("retry=true"));
    for request in &requests {
        assert_eq!(
            request_query_tag(request),
            json!({"tenant": "acme", "kind": "ddl"})
        );
    }
    let id = |request: &str| {
        let at = request.find("requestId=").unwrap();
        request[at..at + 46].to_owned()
    };
    assert_eq!(id(&requests[0]), id(&requests[1]));
}

#[tokio::test]
async fn failure_keeps_code_state_and_query_id_but_not_the_message() {
    let (url, _task) = server(vec![(
        422,
        r#"{"code":"100038","sqlState":"22018","statementHandle":"11111111-1111-4111-8111-111111111111","message":"Numeric value 'secret' is not recognized"}"#,
    )])
    .await;
    let error = client(url)
        .await
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("HTTP 422"), "{error}");
    assert!(error.contains("100038 sqlState 22018"), "{error}");
    assert!(
        error.contains("statement 11111111-1111-4111-8111-111111111111"),
        "{error}"
    );
    assert!(!error.contains("secret"), "{error}");
    assert_eq!(
        safe_error(&json!({"sqlState":"22018 'x'","statementHandle":""})),
        "unknown"
    );
}

#[tokio::test]
async fn swapped_settings_mint_new_ingest_credentials() {
    let status = r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}}"#;
    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (200, "token-one"),
        (200, status),
        // Same settings: host and token are reused
        (200, status),
        (200, "127.0.0.1"),
        (200, "token-two"),
        (200, status),
    ])
    .await;
    let client = client(url).await;
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };
    client.channel_status(&channel).await.unwrap();
    client.channel_status(&channel).await.unwrap();
    let mut next = (*client.cfg()).clone();
    next.role = Some("NEXT_ROLE".into());
    client.update_config(next).unwrap();
    client.channel_status(&channel).await.unwrap();
    let requests = task.await.unwrap();
    assert!(requests[3].contains("token-one"));
    assert!(requests[5].contains("session%3Arole%3ANEXT_ROLE"));
    assert!(requests[6].contains("token-two"));
}

/// Snowflake returns every result partition after the first gzip-compressed
#[tokio::test]
async fn later_result_partitions_are_decompressed() {
    // gzip of `{"data":[["2"]]}`
    const PARTITION: &[u8] = &[
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xab, 0x56, 0x4a, 0x49, 0x2c,
        0x49, 0x54, 0xb2, 0x8a, 0x8e, 0x56, 0x32, 0x52, 0x8a, 0x8d, 0xad, 0x05, 0x00, 0x0d, 0xdc,
        0x15, 0xbe, 0x10, 0x00, 0x00, 0x00,
    ];
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let first = r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{},{}]},"data":[["1"]]}"#;
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (encoding, body) in [
            ("", first.as_bytes()),
            ("Content-Encoding: gzip\r\n", PARTITION),
        ] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buf = [0u8; 8192];
            // The submission carries a body; reading its headers is enough here
            while !bytes.windows(4).any(|x| x == b"\r\n\r\n") {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0);
                bytes.extend_from_slice(&buf[..n]);
            }
            requests.push(String::from_utf8_lossy(&bytes).to_string());
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n{encoding}Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        }
        requests
    });
    let result = client(url)
        .await
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap();
    assert_eq!(result.rows, vec![vec![json!("1")], vec![json!("2")]]);
    let requests = task.await.unwrap();
    assert!(requests[1].contains("partition=1"));
    assert!(
        requests[1]
            .to_ascii_lowercase()
            .contains("accept-encoding: gzip")
    );
}

#[tokio::test]
async fn fast_statement_is_answered_by_its_own_submission() {
    let (url, task) = server(vec![(200, DONE)]).await;
    client(url)
        .await
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap();
    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 1, "no status poll for a finished statement");
    assert!(requests[0].starts_with("POST /api/v2/statements?"));
    assert!(!requests[0].contains("async="));
    assert_eq!(
        request_query_tag(&requests[0]),
        json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "verify"})
    );
}

#[tokio::test]
async fn slow_statement_still_polls_after_a_synchronous_submission() {
    let (url, task) = server(vec![
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (200, DONE),
    ])
    .await;
    client(url)
        .await
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap();
    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(!requests[0].contains("async="));
    for poll in &requests[1..] {
        assert!(poll.starts_with("GET /api/v2/statements/11111111-1111-4111-8111-111111111111"));
    }
}

#[tokio::test]
async fn sql_async_setting_restores_asynchronous_submission() {
    let (url, task) = server(vec![
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (200, DONE),
    ])
    .await;
    let client = client(url).await;
    client.edit_config(|c| c.sql_async = true);
    client.execute_sql_once("SELECT 1", TEST_TAG).await.unwrap();
    let requests = task.await.unwrap();
    assert!(requests[0].contains("async=true"));
    assert!(!requests[0].contains("retry=true"));
}

/// Writes keep the submission that returns at once: nothing can drop the
/// request while the write runs and cause a resubmission
#[tokio::test]
async fn durable_statements_and_transactions_stay_asynchronous() {
    let (url, task) = server(vec![
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","statementHandles":["22222222-2222-4222-8222-222222222222","33333333-3333-4333-8333-333333333333"]}"#),
        (200, r#"{"statementHandle":"22222222-2222-4222-8222-222222222222","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
        (200, r#"{"statementHandle":"33333333-3333-4333-8333-333333333333","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
    ]).await;
    let results = client(url)
        .await
        .execute_sql_multi(
            &["BEGIN".into(), "COMMIT".into()],
            Uuid::new_v4(),
            QueryTag {
                tenant: "acme",
                schema: Some("public"),
                table: Some("orders"),
                kind: StatementKind::Merge,
            },
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].contains("async=true"));
    assert!(requests[0].contains("retry=true"));
    assert_eq!(
        request_query_tag(&requests[0]),
        json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "merge"})
    );

    let (url, task) = server(vec![(200, DONE)]).await;
    client(url)
        .await
        .execute_sql(
            "COPY INTO T",
            Uuid::new_v4(),
            QueryTag {
                tenant: "acme",
                schema: Some("public"),
                table: Some("orders"),
                kind: StatementKind::Copy,
            },
        )
        .await
        .unwrap();
    let requests = task.await.unwrap();
    assert!(requests[0].contains("async=true"));
    assert!(requests[0].contains("retry=true"));
    assert_eq!(
        request_query_tag(&requests[0]),
        json!({"tenant": "acme", "schema": "public", "table": "orders", "kind": "copy"})
    );
}

#[test]
fn a_held_submission_starts_polling_at_a_slower_step() {
    let fast = first_poll_after(Duration::from_millis(40));
    let held = first_poll_after(Duration::from_secs(45));
    assert_eq!(poll_delay(fast), Duration::from_millis(50));
    assert_eq!(poll_delay(held), Duration::from_millis(1_600));
    assert_eq!(first_poll_after(Duration::from_secs(5)), held);
    // Either way the wait between polls only grows, up to ten seconds
    for start in [fast, held] {
        let delays: Vec<_> = (start..start + 12).map(poll_delay).collect();
        assert!(delays.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(delays[11], Duration::from_secs(10));
    }
}

#[tokio::test]
async fn discover_ingest_host_accepts_configured_suffix_through_transport() {
    let (url, task) = server(vec![
        (200, "acct.ingest.snowflake-proxy.example.internal"),
        (200, "acct.ingest.evil.example"),
        (200, "acct.ingest.snowflake-proxy.example.internal"),
    ])
    .await;
    let addr = url.socket_addrs(|| None).unwrap()[0];
    let dir = tempfile::tempdir().unwrap();
    let tok = dir.path().join("token");
    tokio::fs::write(&tok, "test-token\n").await.unwrap();
    let account_url = Url::parse(&format!(
        "http://acct.snowflake-proxy.example.internal:{}/",
        addr.port()
    ))
    .unwrap();
    let client = SnowflakeHttp {
        client: Client::builder()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(5))
            .resolve("acct.snowflake-proxy.example.internal", addr)
            .build()
            .unwrap(),
        config: std::sync::Arc::new(std::sync::RwLock::new(std::sync::Arc::new(HttpConfig {
            account_url,
            auth: AuthConfig::OAuthTokenFile { path: tok },
            user_agent: "walshadow/test".into(),
            database: Some("DB".into()),
            schema: Some("PUBLIC".into()),
            warehouse: Some("WH".into()),
            role: None,
            statement_timeout: Duration::from_secs(5),
            sql_async: false,
            primary_role_only: false,
            run_prefix: None,
            credential_dir: None,
            allowed_host_suffixes: vec!["snowflake-proxy.example.internal".into()],
        }))),
        cache: Default::default(),
    };

    assert_eq!(
        client.discover_ingest_host().await.unwrap(),
        "acct.ingest.snowflake-proxy.example.internal"
    );
    assert!(client.discover_ingest_host().await.is_err());
    client.edit_config(|c| c.allowed_host_suffixes.clear());
    assert!(client.discover_ingest_host().await.is_err());
    assert_eq!(task.await.unwrap().len(), 3);
}

#[tokio::test]
async fn token_rechecks_credential_dir_before_reading() {
    let root = tempfile::tempdir().unwrap();
    let allowed = root.path().join("secrets");
    let nested = allowed.join("nested");
    let k8s_data = allowed.join("..2026_12_07");
    let outside = root.path().join("outside");
    for dir in [&allowed, &nested, &k8s_data, &outside] {
        std::fs::create_dir_all(dir).unwrap();
    }

    let inside_tok = allowed.join("oauth.tok");
    let k8s_real = k8s_data.join("k8s.tok");
    let k8s_link = allowed.join("k8s.tok");
    let outside_secret = outside.join("super-secret.txt");
    std::fs::write(&inside_tok, "valid-oauth-token\n").unwrap();
    std::fs::write(&k8s_real, "k8s-oauth-token\n").unwrap();
    std::fs::write(&outside_secret, "TOP_SECRET_VALUE_DO_NOT_LEAK\n").unwrap();
    std::os::unix::fs::symlink(&k8s_real, &k8s_link).unwrap();

    let make_client = |auth: AuthConfig, cred_dir: PathBuf| {
        SnowflakeHttp::for_test(HttpConfig {
            account_url: Url::parse("http://127.0.0.1:1/").unwrap(),
            auth,
            user_agent: "walshadow/test".into(),
            database: Some("DB".into()),
            schema: Some("PUBLIC".into()),
            warehouse: Some("WH".into()),
            role: None,
            statement_timeout: Duration::from_secs(5),
            sql_async: false,
            primary_role_only: false,
            run_prefix: None,
            credential_dir: Some(cred_dir),
            allowed_host_suffixes: Vec::new(),
        })
        .unwrap()
    };

    let ok_client = make_client(
        AuthConfig::OAuthTokenFile {
            path: inside_tok.clone(),
        },
        allowed.clone(),
    );
    assert_eq!(
        ok_client.token().await.unwrap(),
        ("valid-oauth-token".to_owned(), "OAUTH")
    );
    let k8s_client = make_client(
        AuthConfig::OAuthTokenFile {
            path: k8s_link.clone(),
        },
        allowed.clone(),
    );
    assert_eq!(
        k8s_client.token().await.unwrap(),
        ("k8s-oauth-token".to_owned(), "OAUTH")
    );

    let post_load_link = allowed.join("created-after-load.tok");
    let post_load_client = make_client(
        AuthConfig::OAuthTokenFile {
            path: post_load_link.clone(),
        },
        allowed.clone(),
    );
    let missing_err = format!("{:#}", post_load_client.token().await.unwrap_err());
    assert!(
        missing_err.contains(&post_load_link.display().to_string()),
        "{missing_err}"
    );
    std::os::unix::fs::symlink(&outside_secret, &post_load_link).unwrap();
    let escape_err = format!("{:#}", post_load_client.token().await.unwrap_err());
    assert!(
        escape_err.contains(&post_load_link.display().to_string()),
        "{escape_err}"
    );
    assert!(
        !escape_err.contains("TOP_SECRET_VALUE_DO_NOT_LEAK"),
        "{escape_err}"
    );

    let bad_jwt = make_client(
        AuthConfig::JwtKeyFile {
            account: "ACCT".into(),
            user: "USER".into(),
            private_key_path: post_load_link.clone(),
            public_key_fingerprint: Some("SHA256:abc".into()),
        },
        allowed.clone(),
    );
    let err = format!("{:#}", bad_jwt.token().await.unwrap_err());
    assert!(err.contains(&post_load_link.display().to_string()), "{err}");
    assert!(!err.contains("TOP_SECRET_VALUE_DO_NOT_LEAK"), "{err}");
    assert!(err.contains("outside allowed"), "{err}");
    std::fs::remove_file(&outside_secret).unwrap();
    assert_eq!(err, format!("{:#}", bad_jwt.token().await.unwrap_err()));
    assert_eq!(
        escape_err,
        format!("{:#}", post_load_client.token().await.unwrap_err())
    );

    let dir_target = make_client(
        AuthConfig::OAuthTokenFile {
            path: nested.clone(),
        },
        allowed.clone(),
    );
    let err = format!("{:#}", dir_target.token().await.unwrap_err());
    assert!(err.contains("not a regular file"), "{err}");

    let missing_dir = make_client(
        AuthConfig::OAuthTokenFile {
            path: root.path().join("no-dir").join("tok"),
        },
        root.path().join("no-dir"),
    );
    assert!(missing_dir.token().await.is_err());

    let file_as_dir = make_client(
        AuthConfig::OAuthTokenFile {
            path: inside_tok.clone(),
        },
        inside_tok.clone(),
    );
    assert!(file_as_dir.token().await.is_err());
}

#[tokio::test]
async fn credential_dir_with_symlinked_parent_and_dotdot_matches_load_and_read() {
    let root = tempfile::tempdir().unwrap();
    let real_parent = root.path().join("real").join("sub");
    let real_secrets = root.path().join("real").join("secrets");
    let decoy_secrets = root.path().join("secrets");
    for dir in [&real_parent, &real_secrets, &decoy_secrets] {
        std::fs::create_dir_all(dir).unwrap();
    }
    let link = root.path().join("link");
    std::os::unix::fs::symlink(&real_parent, &link).unwrap();
    let configured_dir = link.join("..").join("secrets");

    let real_tok = real_secrets.join("ok.tok");
    let via_configured_tok = configured_dir.join("ok.tok");
    let late_tok = configured_dir.join("late.tok");
    let decoy_tok = decoy_secrets.join("decoy.tok");
    std::fs::write(&real_tok, "real-token\n").unwrap();
    std::fs::write(&decoy_tok, "DECOY_SECRET_VALUE\n").unwrap();

    let dir = credential::directory(&configured_dir).unwrap();
    let resolve = |path: &std::path::Path| credential::resolve(path, &configured_dir, dir.as_ref());
    assert!(resolve(&real_tok).unwrap().is_some());
    assert!(resolve(&via_configured_tok).unwrap().is_some());
    assert!(resolve(&late_tok).unwrap().is_none());
    assert!(resolve(&decoy_tok).is_err());

    let make_client = |path: PathBuf| {
        SnowflakeHttp::for_test(HttpConfig {
            account_url: Url::parse("http://127.0.0.1:1/").unwrap(),
            auth: AuthConfig::OAuthTokenFile { path },
            user_agent: "walshadow/test".into(),
            database: Some("DB".into()),
            schema: Some("PUBLIC".into()),
            warehouse: Some("WH".into()),
            role: None,
            statement_timeout: Duration::from_secs(5),
            sql_async: false,
            primary_role_only: false,
            run_prefix: None,
            credential_dir: Some(configured_dir.clone()),
            allowed_host_suffixes: Vec::new(),
        })
        .unwrap()
    };

    assert_eq!(
        make_client(real_tok).token().await.unwrap(),
        ("real-token".to_owned(), "OAUTH")
    );
    assert_eq!(
        make_client(via_configured_tok).token().await.unwrap(),
        ("real-token".to_owned(), "OAUTH")
    );
    let err = format!(
        "{:#}",
        make_client(decoy_tok.clone()).token().await.unwrap_err()
    );
    assert!(err.contains(&decoy_tok.display().to_string()), "{err}");
    assert!(!err.contains("DECOY_SECRET_VALUE"), "{err}");
}

#[tokio::test]
async fn token_read_and_parse_errors_name_configured_path_without_leaking_contents() {
    use std::os::unix::fs::PermissionsExt;

    let root = tempfile::tempdir().unwrap();
    let allowed = root.path().join("secrets");
    std::fs::create_dir_all(&allowed).unwrap();

    let make_client = |auth: AuthConfig, credential_dir: Option<PathBuf>| {
        SnowflakeHttp::for_test(HttpConfig {
            account_url: Url::parse("http://127.0.0.1:1/").unwrap(),
            auth,
            user_agent: "walshadow/test".into(),
            database: Some("DB".into()),
            schema: Some("PUBLIC".into()),
            warehouse: Some("WH".into()),
            role: None,
            statement_timeout: Duration::from_secs(5),
            sql_async: false,
            primary_role_only: false,
            run_prefix: None,
            credential_dir,
            allowed_host_suffixes: Vec::new(),
        })
        .unwrap()
    };

    let bad_utf8_oauth = allowed.join("non-utf8.tok");
    std::fs::write(&bad_utf8_oauth, b"\xff\xfeOAUTH_RAW_BYTES").unwrap();
    let err = format!(
        "{:#}",
        make_client(
            AuthConfig::OAuthTokenFile {
                path: bad_utf8_oauth.clone(),
            },
            Some(allowed.clone()),
        )
        .token()
        .await
        .unwrap_err()
    );
    assert!(err.contains(&bad_utf8_oauth.display().to_string()), "{err}");
    assert!(!err.contains("OAUTH_RAW_BYTES"), "{err}");

    let bad_oauth = allowed.join("whitespace.tok");
    std::fs::write(&bad_oauth, "SECRET_OAUTH_TOKEN with space\n").unwrap();
    let err = format!(
        "{:#}",
        make_client(
            AuthConfig::OAuthTokenFile {
                path: bad_oauth.clone(),
            },
            Some(allowed.clone()),
        )
        .token()
        .await
        .unwrap_err()
    );
    assert!(err.contains(&bad_oauth.display().to_string()), "{err}");
    assert!(!err.contains("SECRET_OAUTH_TOKEN"), "{err}");

    let bad_pem = allowed.join("bad-key.p8");
    std::fs::write(&bad_pem, "SECRET_RSA_PEM_BODY_DO_NOT_LEAK").unwrap();
    let err = format!(
        "{:#}",
        make_client(
            AuthConfig::JwtKeyFile {
                account: "ACCT".into(),
                user: "USER".into(),
                private_key_path: bad_pem.clone(),
                public_key_fingerprint: Some("SHA256:abc".into()),
            },
            Some(allowed.clone()),
        )
        .token()
        .await
        .unwrap_err()
    );
    assert!(err.contains(&bad_pem.display().to_string()), "{err}");
    assert!(!err.contains("SECRET_RSA_PEM_BODY_DO_NOT_LEAK"), "{err}");

    let missing_key = allowed.join("missing-key.p8");
    let err = format!(
        "{:#}",
        make_client(
            AuthConfig::JwtKeyFile {
                account: "ACCT".into(),
                user: "USER".into(),
                private_key_path: missing_key.clone(),
                public_key_fingerprint: Some("SHA256:abc".into()),
            },
            None,
        )
        .token()
        .await
        .unwrap_err()
    );
    assert!(err.contains(&missing_key.display().to_string()), "{err}");

    let unreadable = allowed.join("unreadable.cred");
    std::fs::write(&unreadable, "UNREADABLE_SECRET_DATA").unwrap();
    std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&unreadable).is_err() {
        for auth in [
            AuthConfig::OAuthTokenFile {
                path: unreadable.clone(),
            },
            AuthConfig::JwtKeyFile {
                account: "ACCT".into(),
                user: "USER".into(),
                private_key_path: unreadable.clone(),
                public_key_fingerprint: Some("SHA256:abc".into()),
            },
        ] {
            let err = format!(
                "{:#}",
                make_client(auth, Some(allowed.clone()))
                    .token()
                    .await
                    .unwrap_err()
            );
            assert!(err.contains(&unreadable.display().to_string()), "{err}");
            assert!(!err.contains("UNREADABLE_SECRET_DATA"), "{err}");
        }
    }
}

// Computed with:
// openssl rsa -in key.p8 -pubout -outform DER | openssl dgst -sha256 -binary | openssl enc -base64
const KEY_1_FP: &str = "SHA256:k0Zle3BhS3HGVKiKcUs4GumNsOCDSEmvTmU0xTot/to=";
const KEY_2_FP: &str = "SHA256:PGVeSs9SPZr6jz9n8X5LBjSjE4GgiNVuU0JgLi/CbgI=";

const KEY_1_PKCS8: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC3Trr67BI/hEYt
KoxYfaDBQlq7vluaYULx+afWT20veOrId6TyXjpauZsorqZEOGs7XJu7iOilceVW
LpxeAuRQCdQdGJ452g5RVhIjFjRysmbN7n5gako3o7RPQMz5G1gdRR75FscgJ2cH
xdmrmbwfl07SPXNvfbM2y3PyN9x/ZOPXbq3nRh3oU5bfW6Orhgguuw+nv1q3Us6w
F+sO75xQKYGrOT3T4Dz1V1jz9YFbT8xde4JRN9B6vuYvCS2uAg/A9XYZ7jYzuzUM
HXHKlmnOxsd8UrXL46A/RRLZxGR5fOvpl9uzdhjPbnvDXXHibVF+oaM1V6DOm+7q
NnsBB57BAgMBAAECggEAKz9/xX5HkuVMIlFg0er378jOO+/eUGbkos8Gfn14UwQ6
DoiN6eH57hhO53MHRt6xzAxeMMmNLCWaWHJAUbzobYrYGPJLOHZ+PMnsFwug3bPC
JhGADxLcxlJREwbEpXxCVouNknLBkdBCEncnU0F+/UwXXGqDrvkO/J1VUn9D/mki
zpSGQ7VuqV6H1TcsjYL0oFOqUhGSL4+sA0OcEOMt1h/bfhmQuCR9Rdkw0L9Ie/yl
1G0fDxpoyZnyNVy9aYAwrP4iO96QKTP+1WFJflusAhO4fzGkPKCj8KcC3q0yTVX6
af5osILKAsN96jgyCQ4yIX7JyZc1RWEpmwkRy7rx7QKBgQDbuUGtPNyg+k8dVkDV
GqAlM2y00a45jjA4pJ2WlkB1HxK2AUCLYZgjKJuWFZx4yjnYG5gyh0dd1CrHCOtQ
HGYvYv4hlFH+yNeamliK7plTW//4bH9AAdIRWqxVlLSMaiJfYInE0AvXYo1IG1L0
sI+FFRt9tXB0dzpKWMVV+ibrJQKBgQDVklOD9ncKpvIbLSAPIyH526ZCRVULRVdk
RedOrkxXKcaymSMBhD7/AovxhpFng3Y1RflbWYvaSA/uCY/QnAAhkDbHbYLzaWE9
x67GtEzRR5bluqDcUJmeM+xtfUlYSxWx3/EstxgC0xH5YNrMUF0bMnI4Yl7ak2qM
6wjIqWeAbQKBgH7zuRjJM4jnV1LSBT+b1K/p2INZK1sh5oazxkG9qpyBSaRTcOGX
j/mwesTq06+O2IEe4H9BXmC+N8EsTBnLbtcuUTtBoWae0MQJLeOIHJrnayw0NAnd
g2x3gV8pPnBq2lVVSASpWE4oKQ1ijDnI0gPIwEuPy9vfD5TpWYtlr5rpAoGBALEU
YWDCQ1O2tnkoAjPq2mnz4DeEiw4MUXiXqUEIrc17mv9Mj8TbJOyF7Qi2nespCiMD
wMwoRBgZtfOVRAQgxM8PZwwV1gUC9Biob1bb+fFwHUKfam8h+S0+OiNSRTULFJLm
bm635RW6cmXGE8RiQcCiJChyD9nFbwwmeKMAKwxFAoGAXQOpuO5w8fyT2J81e1Oi
dbhr65Do+1qk9L24e81rFxy5abxkI9QDCmf3e5blckXlGGc71zQbpXhgh/rso2T5
dz1ZGta/JB388geXuxcVSLot0vlI6A9AKSUpr6pcPf5tOyOU4yU/7MR9GJw7he/L
fZpS9T8hIWFHUCiLSa64n0k=
-----END PRIVATE KEY-----
";

const KEY_1_PKCS1: &str = "-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEAt066+uwSP4RGLSqMWH2gwUJau75bmmFC8fmn1k9tL3jqyHek
8l46WrmbKK6mRDhrO1ybu4jopXHlVi6cXgLkUAnUHRieOdoOUVYSIxY0crJmze5+
YGpKN6O0T0DM+RtYHUUe+RbHICdnB8XZq5m8H5dO0j1zb32zNstz8jfcf2Tj126t
50Yd6FOW31ujq4YILrsPp79at1LOsBfrDu+cUCmBqzk90+A89VdY8/WBW0/MXXuC
UTfQer7mLwktrgIPwPV2Ge42M7s1DB1xypZpzsbHfFK1y+OgP0US2cRkeXzr6Zfb
s3YYz257w11x4m1RfqGjNVegzpvu6jZ7AQeewQIDAQABAoIBACs/f8V+R5LlTCJR
YNHq9+/Izjvv3lBm5KLPBn59eFMEOg6Ijenh+e4YTudzB0bescwMXjDJjSwlmlhy
QFG86G2K2BjySzh2fjzJ7BcLoN2zwiYRgA8S3MZSURMGxKV8QlaLjZJywZHQQhJ3
J1NBfv1MF1xqg675DvydVVJ/Q/5pIs6UhkO1bqleh9U3LI2C9KBTqlIRki+PrAND
nBDjLdYf234ZkLgkfUXZMNC/SHv8pdRtHw8aaMmZ8jVcvWmAMKz+IjvekCkz/tVh
SX5brAITuH8xpDygo/CnAt6tMk1V+mn+aLCCygLDfeo4MgkOMiF+ycmXNUVhKZsJ
Ecu68e0CgYEA27lBrTzcoPpPHVZA1RqgJTNstNGuOY4wOKSdlpZAdR8StgFAi2GY
IyiblhWceMo52BuYModHXdQqxwjrUBxmL2L+IZRR/sjXmppYiu6ZU1v/+Gx/QAHS
EVqsVZS0jGoiX2CJxNAL12KNSBtS9LCPhRUbfbVwdHc6SljFVfom6yUCgYEA1ZJT
g/Z3CqbyGy0gDyMh+dumQkVVC0VXZEXnTq5MVynGspkjAYQ+/wKL8YaRZ4N2NUX5
W1mL2kgP7gmP0JwAIZA2x22C82lhPceuxrRM0UeW5bqg3FCZnjPsbX1JWEsVsd/x
LLcYAtMR+WDazFBdGzJyOGJe2pNqjOsIyKlngG0CgYB+87kYyTOI51dS0gU/m9Sv
6diDWStbIeaGs8ZBvaqcgUmkU3Dhl4/5sHrE6tOvjtiBHuB/QV5gvjfBLEwZy27X
LlE7QaFmntDECS3jiBya52ssNDQJ3YNsd4FfKT5watpVVUgEqVhOKCkNYow5yNID
yMBLj8vb3w+U6VmLZa+a6QKBgQCxFGFgwkNTtrZ5KAIz6tpp8+A3hIsODFF4l6lB
CK3Ne5r/TI/E2yTshe0Itp3rKQojA8DMKEQYGbXzlUQEIMTPD2cMFdYFAvQYqG9W
2/nxcB1Cn2pvIfktPjojUkU1CxSS5m5ut+UVunJlxhPEYkHAoiQocg/ZxW8MJnij
ACsMRQKBgF0DqbjucPH8k9ifNXtTonW4a+uQ6PtapPS9uHvNaxccuWm8ZCPUAwpn
93uW5XJF5RhnO9c0G6V4YIf67KNk+Xc9WRrWvyQd/PIHl7sXFUi6LdL5SOgPQCkl
Ka+qXD3+bTsjlOMlP+zEfRicO4Xvy32aUvU/ISFhR1Aoi0muuJ9J
-----END RSA PRIVATE KEY-----
";

const KEY_1_PUB: &str = "-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAt066+uwSP4RGLSqMWH2g
wUJau75bmmFC8fmn1k9tL3jqyHek8l46WrmbKK6mRDhrO1ybu4jopXHlVi6cXgLk
UAnUHRieOdoOUVYSIxY0crJmze5+YGpKN6O0T0DM+RtYHUUe+RbHICdnB8XZq5m8
H5dO0j1zb32zNstz8jfcf2Tj126t50Yd6FOW31ujq4YILrsPp79at1LOsBfrDu+c
UCmBqzk90+A89VdY8/WBW0/MXXuCUTfQer7mLwktrgIPwPV2Ge42M7s1DB1xypZp
zsbHfFK1y+OgP0US2cRkeXzr6Zfbs3YYz257w11x4m1RfqGjNVegzpvu6jZ7AQee
wQIDAQAB
-----END PUBLIC KEY-----
";

const KEY_2_PKCS8: &str = "-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDKiu9Elhn6mtDm
fGCmq4O+HI47pNYXcHHqrupDz9nExnlETPLB5x6Xbk4B58IZqsfvcxe+dAQIbmuc
ZaVItSQd+7qDFUfjx9s8bFRqoeUTZz3/wjnh1M70B+Tu+Wien3FTBB+0FOQU/veL
ZtjvEsC8N26lts7bNzvHUveHKQq++WaanLE5aWCA2eyRRxKGlghNJtrVsNdb4VhF
WFwfIuGaIu8/HXGsjyrUaRBFBa3TvOT4gT4BtKP+ZatwxRrvI6geaEjiQpMppDEr
Tz8e1zMU29K4x6TgvjU0zV9H5v+Kq7BG/UMs30aCzrwVPlKm0/+Sn1P/ABh/regq
w5IFo/xRAgMBAAECggEAAIjqm2JB3L+2dkgDPf1tLQUsLBZ6880A7x1vBCa2ohvi
8qUq7WFfd5WteyqVqyB10iPhRgEVbBZHAFs5BclnxoJ+RPo7Pd2uoCHU4FhRbdCF
XasGy4vPlvpf6f6+RXq8MULCeKv8Vt0v8AqTURJL4hp2QfJSBS5HxKFAn0xbY/Z7
FrxbHuKEhnOJz8GvQzly8r0zF5WHUU6YjFSLE4V2G48Vo3ZXAID2WA0OZYi/nRbW
9i8aAIIvrcSHy2gAu3WMKPrZG7jN4yjMgA1HELBuNLN6y7LuibZG9EYDV04oKhVh
TFSImtxNJKhdvHHuSkvr7wYMEBxNxa1gWWv2++w9qQKBgQD9kettJcWJKjH0TC9f
d84q1Vt+deI//giMYR/X8/mLjYv+oJVfD7Zd2VrtRsL4T/Pxl963zxmjpBMbhoXx
QRJsEnp5OamNw9JR51BZgjyoK3utwxmqyR3g6MlVt66tSt1aMa+yDn7YMwiyfqBe
hgFMLqCyXJ3A8WnkPYabTwTpnQKBgQDMe9SSCno5rNqy4dI5+O+M+qhao8IUnC/1
1Pa+bEblQ51N/fpcJrh7RWoDOBEuPDDBNfh1hBleRh/tc2GOkxu97/mD3VMBA4AH
Q1aTzn7Bc2pB890g1ZQApFQpJM9WFb6mZMa35raNmg2ckHPwVxRFWK6KD6NbnFiF
lNZ03byJRQKBgCkOHjMe4XvS5CGs0CLB8BSJVPYFuisoQ1QPSauaafYJZfhFIcox
bhKF5a3zPhAcSd/8+eeC1aDkKN/VCQzFv2jWGRRVnLlCUmRGcoD7kDyeRbkdlKNN
StQmfKqvQc33CB3ZW5wVsr3ojWjxDaAgTEd8aTJXwocBz2ZP++Jbie0VAoGBAIyy
I1f8945Znfz5HjIfU4w4J8B97ptJwEIwrznkvH8hH8o7F5lyVvsSjtf6KvAaIB3A
6dzJ8L6KF4vFGPoFxE/TH2aY0XTgGKZmsdpveY3XwOPyTFM8QWKTrwjEOBjuS0io
DIcaqr8RoY35Ypya/eqdEzMRgYAWOl5nQ4wTyZbVAoGBAJKnDeuSRdAUMRxs0c6F
LYslQ7r6s58LDU3JUK7Z/Ey5Yv0OFgjL5oF2GqUJwDSxZUiQuyFAml8eZ75jHLfx
PZXbK836xZoMG6wLSrt+eSjN0MQ0ST8T0OyV34nqa60pyevYrZOBNrN5/AEWfIVK
DwwtSHR8RKf9F78feGi7pfcY
-----END PRIVATE KEY-----
";

const KEY_2_PUB: &str = "-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyorvRJYZ+prQ5nxgpquD
vhyOO6TWF3Bx6q7qQ8/ZxMZ5REzywecel25OAefCGarH73MXvnQECG5rnGWlSLUk
Hfu6gxVH48fbPGxUaqHlE2c9/8I54dTO9Afk7vlonp9xUwQftBTkFP73i2bY7xLA
vDdupbbO2zc7x1L3hykKvvlmmpyxOWlggNnskUcShpYITSba1bDXW+FYRVhcHyLh
miLvPx1xrI8q1GkQRQWt07zk+IE+AbSj/mWrcMUa7yOoHmhI4kKTKaQxK08/Htcz
FNvSuMek4L41NM1fR+b/iquwRv1DLN9Ggs68FT5SptP/kp9T/wAYf63oKsOSBaP8
UQIDAQAB
-----END PUBLIC KEY-----
";

fn jwt_client(url: Url, key_path: PathBuf, fingerprint: Option<&str>) -> SnowflakeHttp {
    SnowflakeHttp::for_test(HttpConfig {
        account_url: url,
        auth: AuthConfig::JwtKeyFile {
            account: "org-acct".into(),
            user: "replicator".into(),
            private_key_path: key_path,
            public_key_fingerprint: fingerprint.map(str::to_owned),
        },
        user_agent: "walshadow/test".into(),
        database: Some("DB".into()),
        schema: Some("PUBLIC".into()),
        warehouse: Some("WH".into()),
        role: None,
        statement_timeout: std::time::Duration::from_secs(60),
        sql_async: false,
        primary_role_only: false,
        run_prefix: None,
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    })
    .unwrap()
}

fn test_channel() -> ChannelRef {
    ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    }
}

const CHANNEL_STATUS_OK: &str = r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}}"#;

fn bearer_token(request: &str) -> String {
    request
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("authorization")
                .then(|| value.trim().strip_prefix("Bearer ").map(str::to_owned))?
        })
        .expect("missing Bearer header")
}

#[derive(serde::Deserialize)]
struct DecodedClaims {
    iat: u64,
    iss: String,
    sub: String,
}

fn verify_jwt(token: &str, public_pem: &str) -> DecodedClaims {
    let key = jsonwebtoken::DecodingKey::from_rsa_pem(public_pem.as_bytes()).unwrap();
    let validation = jsonwebtoken::Validation::new(Algorithm::RS256);
    jsonwebtoken::decode::<DecodedClaims>(token, &key, &validation)
        .unwrap()
        .claims
}

#[test]
fn derives_fingerprint_matching_openssl_for_pkcs8_and_pkcs1() {
    let (_, fp1_pkcs8) = parse_rsa_key_and_fingerprint(KEY_1_PKCS8.as_bytes()).unwrap();
    let (_, fp1_pkcs1) = parse_rsa_key_and_fingerprint(KEY_1_PKCS1.as_bytes()).unwrap();
    let (_, fp2) = parse_rsa_key_and_fingerprint(KEY_2_PKCS8.as_bytes()).unwrap();
    assert_eq!(fp1_pkcs8, KEY_1_FP);
    assert_eq!(fp1_pkcs1, KEY_1_FP);
    assert_eq!(fp2, KEY_2_FP);

    let err = parse_rsa_key_and_fingerprint(b"not a pem").unwrap_err();
    assert!(!err.to_string().contains("not a pem"));
    let err = parse_rsa_key_and_fingerprint(KEY_1_PUB.as_bytes()).unwrap_err();
    assert!(!err.to_string().contains("MIIBIj"));
}

#[tokio::test]
async fn jwt_accepts_matching_fingerprint_and_rejects_mismatch_with_identity_and_both_fingerprints()
{
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS1).unwrap();

    let (url, task) = server(vec![(200, DONE), (200, DONE)]).await;
    let client = jwt_client(url, key_path.clone(), Some(KEY_1_FP));
    client.execute_sql_once("SELECT 1", TEST_TAG).await.unwrap();
    let mut next = (*client.cfg()).clone();
    if let AuthConfig::JwtKeyFile { user, .. } = &mut next.auth {
        *user = "rotator".into();
    }
    client.update_config(next).unwrap();
    client.execute_sql_once("SELECT 2", TEST_TAG).await.unwrap();
    let requests = task.await.unwrap();
    let first = bearer_token(&requests[0]);
    let second = bearer_token(&requests[1]);
    assert_ne!(first, second);
    let claims = verify_jwt(&first, KEY_1_PUB);
    assert_eq!(claims.sub, "ORG-ACCT.REPLICATOR");
    assert_eq!(claims.iss, format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}"));
    let updated = verify_jwt(&second, KEY_1_PUB);
    assert_eq!(updated.sub, "ORG-ACCT.ROTATOR");
    assert_eq!(updated.iss, format!("ORG-ACCT.ROTATOR.{KEY_1_FP}"));

    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let client = jwt_client(url.clone(), key_path.clone(), Some(KEY_2_FP));
    let err = client
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("ORG-ACCT.REPLICATOR"), "{msg}");
    assert!(msg.contains(KEY_2_FP), "{msg}");
    assert!(msg.contains(KEY_1_FP), "{msg}");
    assert!(!msg.contains("PRIVATE KEY"), "{msg}");
    assert!(!msg.contains("MIIEow"), "{msg}");

    let bad_identity = jwt_client(url.clone(), key_path, None);
    bad_identity.edit_config(|c| {
        if let AuthConfig::JwtKeyFile { account, .. } = &mut c.auth {
            account.clear();
        }
    });
    assert!(
        bad_identity
            .execute_sql_once("SELECT 1", TEST_TAG)
            .await
            .is_err()
    );

    let missing = jwt_client(url, dir.path().join("missing.p8"), None);
    assert!(
        missing
            .execute_sql_once("SELECT 1", TEST_TAG)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn concurrent_requests_share_one_signature_per_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("key.p8");
    let client = jwt_client(Url::parse("http://127.0.0.1:1/")?, path.clone(), None);
    let observer = client.jwt_source("acme");
    for (key, fingerprint) in [(KEY_1_PKCS8, KEY_1_FP), (KEY_2_PKCS8, KEY_2_FP)] {
        let next = dir.path().join("next.p8");
        std::fs::write(&next, key)?;
        std::fs::rename(next, &path)?;
        let issued = futures::future::try_join_all((0..8).map(|_| async {
            client.token().await?;
            Ok::<_, anyhow::Error>(client.cache.jwt().current.as_ref().unwrap().minted)
        }))
        .await?;
        assert!(
            issued.windows(2).all(|pair| pair[0] == pair[1]),
            "{issued:?}"
        );
        assert_eq!(observer.current().unwrap().fingerprint, fingerprint);
    }
    Ok(())
}

#[tokio::test]
async fn signing_under_superseded_settings_cannot_publish_a_stale_identity() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("key.p8");
    std::fs::write(&path, KEY_1_PKCS8)?;
    let client = jwt_client(Url::parse("http://127.0.0.1:1/")?, path, None);
    let source = client.jwt_source("acme");
    let signing = client.cache.signing.lock().await;
    let mut pending = std::pin::pin!(client.token());
    assert!(futures::poll!(&mut pending).is_pending());
    let next = dir.path().join("rotated.p8");
    std::fs::write(&next, KEY_2_PKCS8)?;
    client.edit_config(|cfg| {
        if let AuthConfig::JwtKeyFile {
            private_key_path, ..
        } = &mut cfg.auth
        {
            *private_key_path = next;
        }
    });
    drop(signing);
    let (stale, _) = pending.await?;
    assert!(verify_jwt(&stale, KEY_1_PUB).iss.ends_with(KEY_1_FP));
    assert!(source.current().is_none());
    client.token().await?;
    assert_eq!(source.current().unwrap().fingerprint, KEY_2_FP);
    Ok(())
}

#[tokio::test]
async fn active_jwt_follows_signed_requests_and_is_scoped_to_the_attachment() -> Result<()> {
    use crate::control::{DEFAULT_FRAGMENT, SharedCtx, fragment_path};
    use crate::metrics::{MetricsRegistry, render};
    use std::fs;

    let dir = tempfile::tempdir()?;
    let log = dir.path().join("events");
    let _trace = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(fs::File::create(&log)?)
            .finish(),
    );
    let key = dir.path().join("key.p8");
    let staged = dir.path().join("next");
    fs::write(&key, KEY_1_PKCS8)?;
    let (url, requests) = server(vec![(200, DONE); 4]).await;
    let first = jwt_client(url.clone(), key.clone(), None);
    let other = jwt_client(url, key.clone(), None);
    let metrics = MetricsRegistry::new();
    let a = metrics.observe_jwt("acme", &first);
    assert!(metrics.snapshot().await.snowflake_jwts.is_empty());
    first.execute_sql_once("SELECT 1", TEST_TAG).await?;
    other.execute_sql_once("SELECT 2", TEST_TAG).await?;
    let b = metrics.observe_jwt("beta", &other);
    let before = metrics.snapshot().await.snowflake_jwts;
    assert_eq!(before["acme"].fingerprint, KEY_1_FP);

    fs::write(&staged, "invalid-key-material")?;
    fs::rename(&staged, &key)?;
    assert!(first.execute_sql_once("SELECT 3", TEST_TAG).await.is_err());
    assert_eq!(metrics.snapshot().await.snowflake_jwts, before);
    fs::write(&staged, KEY_2_PKCS8)?;
    fs::rename(&staged, &key)?;
    assert_eq!(metrics.snapshot().await.snowflake_jwts, before);
    first.execute_sql_once("SELECT 4", TEST_TAG).await?;
    metrics.set(Default::default()).await;
    let snap = metrics.snapshot().await;
    let active = &snap.snowflake_jwts["acme"];
    assert_eq!(active.fingerprint, KEY_2_FP);
    assert_eq!(snap.snowflake_jwts["beta"], before["beta"]);
    first.execute_sql_once("SELECT 5", TEST_TAG).await?;
    let requests = requests.await?;
    let issued = verify_jwt(&bearer_token(&requests[2]), KEY_2_PUB);
    assert_eq!(issued.iat, active.signed_at_seconds);
    assert_eq!(
        issued.iss,
        format!("ORG-ACCT.REPLICATOR.{}", active.fingerprint)
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[0]), KEY_1_PUB).iat,
        before["acme"].signed_at_seconds
    );
    assert_eq!(metrics.snapshot().await.snowflake_jwts, snap.snowflake_jwts);

    let mut status = toml::Table::new();
    snap.credential_status(&mut status)?;
    assert_eq!(
        status["snowflake_jwt"]["beta"]["fingerprint"].as_str(),
        Some(KEY_1_FP)
    );
    let ch_config = dir.path().join("stream.toml");
    let tenants = "[tenant.acme]\ndbname='one'\n[tenant.beta]\ndbname='two'\n";
    fs::write(&ch_config, tenants)?;
    let ctx = SharedCtx {
        fragment: fragment_path(&ch_config, DEFAULT_FRAGMENT)?,
        ch_config,
        cli_base: Default::default(),
        metrics: metrics.clone(),
        reloader: Default::default(),
    };
    let cmd = crate::ctl::parse(&["tenant", "show", "acme"])?;
    let reply = ctx.tenant_show(&cmd.body).await?;
    let shown: toml::Table =
        crate::ctl::render(&cmd.verb, reply.strip_prefix("OK\n").unwrap()).parse()?;
    assert_eq!(shown["snowflake_jwt"], status["snowflake_jwt"]["acme"]);
    assert!(!reply.contains(KEY_1_FP));
    let body = render(snap.clone());
    assert!(body.contains(&format!(
        r#"walshadow_snowflake_jwt_key_info{{tenant="acme",fingerprint="{KEY_2_FP}"}} 1"#
    )));
    assert!(!body.contains(&format!(r#"tenant="acme",fingerprint="{KEY_1_FP}""#)));
    assert!(body.contains(&format!(
        r#"walshadow_snowflake_jwt_signed_at_timestamp_seconds{{tenant="acme"}} {}"#,
        active.signed_at_seconds
    )));
    let logs = fs::read_to_string(log)?;
    assert_eq!(logs.matches("Snowflake JWT signed").count(), 3);
    assert!(
        logs.lines()
            .any(|l| l.contains("INFO") && l.contains("acme") && l.contains(KEY_2_FP))
    );
    for output in [&body, &logs, &reply, &toml::to_string(&status)?] {
        assert!(!output.contains("PRIVATE KEY") && !output.contains("invalid-key-material"));
        assert!(!requests.iter().any(|r| output.contains(&bearer_token(r))));
    }
    let replacement = jwt_client(other.cfg().account_url.clone(), key.clone(), None);
    let next = metrics.observe_jwt("acme", &replacement);
    drop(a);
    assert!(!metrics.snapshot().await.snowflake_jwts.contains_key("acme"));
    replacement.token().await?;
    assert_eq!(
        metrics.snapshot().await.snowflake_jwts["acme"].fingerprint,
        KEY_2_FP
    );
    let oauth = dir.path().join("oauth");
    fs::write(&oauth, "local-oauth-token")?;
    replacement.edit_config(|cfg| cfg.auth = AuthConfig::OAuthTokenFile { path: oauth });
    assert!(next.current().is_some());
    replacement.token().await?;
    assert!(next.current().is_none());
    drop(next);
    assert_eq!(
        metrics.snapshot().await.snowflake_jwts["beta"],
        before["beta"]
    );
    drop(b);
    assert!(metrics.snapshot().await.snowflake_jwts.is_empty());
    assert!(!ctx.tenant_show(&cmd.body).await?.contains("snowflake_jwt"));
    Ok(())
}

#[tokio::test]
async fn key_file_rename_rotates_jwt_and_drops_cached_ingest_token() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (200, DONE),
        (200, "127.0.0.1"),
        (200, "scoped-one"),
        (200, CHANNEL_STATUS_OK),
        (200, CHANNEL_STATUS_OK),
        (200, DONE),
        (200, "127.0.0.1"),
        (200, "scoped-two"),
        (200, CHANNEL_STATUS_OK),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    let channel = test_channel();

    client.execute_sql_once("SELECT 1", TEST_TAG).await.unwrap();
    client.channel_status(&channel).await.unwrap();
    client.channel_status(&channel).await.unwrap();

    let staged = dir.path().join("key.p8.next");
    std::fs::write(&staged, KEY_2_PKCS8).unwrap();
    std::fs::rename(&staged, &key_path).unwrap();

    client.execute_sql_once("SELECT 2", TEST_TAG).await.unwrap();
    client.channel_status(&channel).await.unwrap();

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 9);
    assert_eq!(
        verify_jwt(&bearer_token(&requests[0]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[3]), "scoped-one");
    assert_eq!(bearer_token(&requests[4]), "scoped-one");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[5]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[6]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[7]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(bearer_token(&requests[8]), "scoped-two");
}

#[tokio::test]
async fn cached_jwt_rejects_an_outside_link_even_if_the_inode_matches() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("credentials");
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("key.p8");
    let outside = root.path().join("outside");
    std::fs::write(&path, KEY_1_PKCS8).unwrap();
    std::fs::hard_link(&path, &outside).unwrap();
    let client = jwt_client(
        "https://acct.snowflakecomputing.com".parse().unwrap(),
        path.clone(),
        None,
    );
    client.edit_config(|config| config.credential_dir = Some(dir));
    client.token().await.unwrap();
    std::fs::remove_file(&path).unwrap();
    symlink(outside, &path).unwrap();
    let err = format!("{:#}", client.token().await.unwrap_err());
    assert!(err.contains("outside allowed"), "{err}");
}

#[tokio::test]
async fn key_file_symlink_swap_rotates_jwt_and_ingest_token_directly() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let v1 = dir.path().join("v1");
    let v2 = dir.path().join("v2");
    std::fs::create_dir(&v1).unwrap();
    std::fs::create_dir(&v2).unwrap();
    std::fs::write(v1.join("key.p8"), KEY_1_PKCS8).unwrap();
    std::fs::write(v2.join("key.p8"), KEY_2_PKCS8).unwrap();
    let current = dir.path().join("..data");
    symlink(&v1, &current).unwrap();
    let key_path = dir.path().join("key.p8");
    symlink(current.join("key.p8"), &key_path).unwrap();

    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (200, "scoped-v1"),
        (200, CHANNEL_STATUS_OK),
        (200, "127.0.0.1"),
        (200, "scoped-v2"),
        (200, CHANNEL_STATUS_OK),
    ])
    .await;
    let client = jwt_client(url, key_path, None);
    client.edit_config(|config| config.credential_dir = Some(dir.path().to_owned()));
    let channel = test_channel();

    client.channel_status(&channel).await.unwrap();

    // Kubernetes Secret updates swap the `..data` symlink atomically
    let next_link = dir.path().join("..data_tmp");
    symlink(&v2, &next_link).unwrap();
    std::fs::rename(&next_link, &current).unwrap();

    client.channel_status(&channel).await.unwrap();

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 6);
    assert_eq!(
        verify_jwt(&bearer_token(&requests[0]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[2]), "scoped-v1");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[3]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[4]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(bearer_token(&requests[5]), "scoped-v2");
}

#[tokio::test]
async fn key_rotation_during_scoped_token_exchange_re_exchanges_on_next_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let rotate_dir = dir.path().to_path_buf();
    let rotate_path = key_path.clone();
    let task = tokio::spawn(async move {
        let responses = [
            "127.0.0.1",
            "scoped-from-key-1",
            CHANNEL_STATUS_OK,
            "127.0.0.1",
            "scoped-from-key-2",
            CHANNEL_STATUS_OK,
        ];
        let mut requests = Vec::new();
        for (index, body) in responses.into_iter().enumerate() {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut stream).await);
            if index == 1 {
                let staged = rotate_dir.join("key.p8.next");
                std::fs::write(&staged, KEY_2_PKCS8).unwrap();
                std::fs::rename(&staged, &rotate_path).unwrap();
            }
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        requests
    });

    let client = jwt_client(url, key_path, None);
    let channel = test_channel();
    client.channel_status(&channel).await.unwrap();
    client.channel_status(&channel).await.unwrap();

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 6);
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[2]), "scoped-from-key-1");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[3]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[4]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(bearer_token(&requests[5]), "scoped-from-key-2");
}

async fn seed_stale_jwt(client: &SnowflakeHttp, key_path: &std::path::Path) {
    let config = client.cfg();
    let stamp = KeyFileStamp::from_metadata(&tokio::fs::metadata(key_path).await.unwrap());
    client.cache.jwt.lock().unwrap().current = Some(CachedJwt {
        identity: JwtIdentity {
            fingerprint: KEY_2_FP.into(),
            signed_at_seconds: 1,
        },
        token: "stale-jwt".into(),
        minted: std::time::Instant::now(),
        config,
        stamp,
    });
}

async fn seed_stale_credentials(client: &SnowflakeHttp, key_path: &std::path::Path) {
    seed_stale_jwt(client, key_path).await;
    let config = client.cfg();
    *client.cache.ingest.lock().await = Some(IngestCredentials {
        host: "127.0.0.1".into(),
        token: "stale-scoped".into(),
        auth_token: "stale-jwt".into(),
        minted: std::time::Instant::now(),
        config,
    });
}

#[tokio::test]
async fn sql_submit_401_and_jwt_code_retry_preserving_durable_request_id() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (200, DONE),
        (400, r#"{"code":"390144"}"#),
        (200, DONE),
        (400, r#"{"code":"3901440"}"#),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    let op_id = Uuid::new_v4();
    let expected_request_id = format!("requestId={}", client.sql_request_id(op_id)?);

    seed_stale_credentials(&client, &key_path).await;
    let source = client.jwt_source("acme");
    assert_eq!(source.current().unwrap().signed_at_seconds, 1);
    client
        .execute_sql("SELECT 1", op_id, TEST_TAG)
        .await
        .unwrap();
    let refreshed = source.current().unwrap();
    assert_eq!(refreshed.fingerprint, KEY_1_FP);
    assert!(refreshed.signed_at_seconds > 1);
    assert!(client.cache.ingest.lock().await.is_none());

    seed_stale_credentials(&client, &key_path).await;
    client.execute_sql_once("SELECT 2", TEST_TAG).await.unwrap();

    let err = client
        .execute_sql_once("SELECT 3", TEST_TAG)
        .await
        .unwrap_err();
    let status_err = err.downcast_ref::<HttpStatusError>().unwrap();
    assert_eq!(status_err.status, StatusCode::BAD_REQUEST);
    assert_eq!(status_err.code.as_deref(), Some("3901440"));

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert!(requests[0].contains(&expected_request_id));
    assert!(requests[0].contains("retry=true"));
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert!(requests[1].contains(&expected_request_id));
    assert!(requests[1].contains("retry=true"));
    assert_eq!(bearer_token(&requests[2]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[3]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    Ok(())
}

#[tokio::test]
async fn sql_poll_401_drops_stale_jwt_and_retries_once() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (401, r#"{"code":"390114"}"#),
        (200, DONE),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    seed_stale_jwt(&client, &key_path).await;
    client.execute_sql_once("SELECT 1", TEST_TAG).await.unwrap();

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert_eq!(bearer_token(&requests[1]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[2]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
}

#[tokio::test]
async fn sql_persistent_401_retries_once_and_fails() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
    ])
    .await;
    let client = jwt_client(url, key_path, None);
    let err = client
        .execute_sql_once("SELECT 1", TEST_TAG)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("HTTP 401 Unauthorized: 390144"), "{err}");
    let source = client.jwt_source("rejected");
    assert!(source.current().is_none());
    assert!(client.execute_sql_once("SELECT 2", TEST_TAG).await.is_err());
    assert!(source.current().is_none());
    assert_eq!(task.await.unwrap().len(), 5);
}

#[tokio::test]
async fn truncated_401_body_still_invalidates_and_retries() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        let (mut first, _) = listener.accept().await.unwrap();
        requests.push(read_http_request(&mut first).await);
        first
            .write_all(
                b"HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"code\":",
            )
            .await
            .unwrap();
        drop(first);

        let (mut second, _) = listener.accept().await.unwrap();
        requests.push(read_http_request(&mut second).await);
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{DONE}",
            DONE.len()
        );
        second.write_all(reply.as_bytes()).await.unwrap();
        requests
    });

    let client = jwt_client(url, key_path.clone(), None);
    seed_stale_credentials(&client, &key_path).await;
    client.execute_sql_once("SELECT 1", TEST_TAG).await.unwrap();
    assert!(client.cache.ingest.lock().await.is_none());

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
}

#[tokio::test]
async fn ingest_channel_status_401_refreshes_and_fails_on_persistent_401() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-1"),
        (200, CHANNEL_STATUS_OK),
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-2"),
        (401, r#"{"code":"390144"}"#),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    let channel = test_channel();

    seed_stale_credentials(&client, &key_path).await;
    client.channel_status(&channel).await.unwrap();
    assert!(client.channel_status(&channel).await.is_err());

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 8);
    assert_eq!(bearer_token(&requests[0]), "stale-scoped");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[3]), "fresh-scoped-1");
}

#[tokio::test]
async fn ingest_append_401_retries_preserving_request_id_offsets_and_continuation() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-1"),
        (200, r#"{"next_continuation_token":"cont-2"}"#),
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-2"),
        (401, "not json"),
        (400, "not json"),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    let channel = test_channel();
    let request_id = Uuid::new_v4();

    seed_stale_credentials(&client, &key_path).await;
    let next = client
        .append_rows(
            &channel,
            "cont-1",
            "10",
            "15",
            &[json!({"A":1})],
            request_id,
        )
        .await
        .unwrap();
    assert_eq!(next, "cont-2");

    seed_stale_credentials(&client, &key_path).await;
    let err = client
        .append_rows(
            &channel,
            "cont-2",
            "16",
            "16",
            &[json!({"A":2})],
            Uuid::new_v4(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("401"), "{err}");

    seed_stale_credentials(&client, &key_path).await;
    assert!(
        client
            .append_rows(
                &channel,
                "cont-2",
                "16",
                "16",
                &[json!({"A":2})],
                Uuid::new_v4(),
            )
            .await
            .is_err()
    );

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 9);
    assert_eq!(bearer_token(&requests[0]), "stale-scoped");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[3]), "fresh-scoped-1");
    for attempt in [&requests[0], &requests[3]] {
        assert!(attempt.contains(&format!("requestId={request_id}")));
        assert!(attempt.contains("continuationToken=cont-1"));
        assert!(attempt.contains("startOffsetToken=10"));
        assert!(attempt.contains("endOffsetToken=15"));
    }
}

#[tokio::test]
async fn discover_ingest_host_401_retries_once_and_does_not_retry_500() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
        (500, "server error"),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);

    seed_stale_jwt(&client, &key_path).await;
    assert_eq!(client.discover_ingest_host().await.unwrap(), "127.0.0.1");
    assert!(client.discover_ingest_host().await.is_err());
    assert!(client.discover_ingest_host().await.is_err());

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
}

#[tokio::test]
async fn scoped_token_jwt_error_retries_with_fresh_jwt_and_stops_on_persistent_failure() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (400, r#"{"code":"390114"}"#),
        (200, "fresh-scoped"),
        (200, CHANNEL_STATUS_OK),
        (200, "127.0.0.1"),
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (500, "not json"),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None);
    let channel = test_channel();

    seed_stale_jwt(&client, &key_path).await;
    client.channel_status(&channel).await.unwrap();

    *client.cache.ingest.lock().await = None;
    assert!(client.channel_status(&channel).await.is_err());
    assert!(client.channel_status(&channel).await.is_err());

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 9);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert_eq!(bearer_token(&requests[1]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[2]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[3]), "fresh-scoped");
}

#[tokio::test]
async fn queued_ingest_observes_key_rotation_after_in_flight_exchange() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let (at_exchange_tx, at_exchange_rx) = tokio::sync::oneshot::channel();
    let (release_exchange_tx, release_exchange_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut at_exchange_tx = Some(at_exchange_tx);
        let mut release_exchange_rx = Some(release_exchange_rx);
        let mut oauth_calls = 0usize;
        let mut requests = Vec::new();
        for _ in 0..6 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req = read_http_request(&mut stream).await;
            let body = if req.starts_with("GET /v2/streaming/hostname") {
                "127.0.0.1"
            } else if req.starts_with("POST /oauth/token") {
                oauth_calls += 1;
                if oauth_calls == 1 {
                    at_exchange_tx.take().unwrap().send(()).unwrap();
                    release_exchange_rx.take().unwrap().await.unwrap();
                    "scoped-from-key-1"
                } else {
                    "scoped-from-key-2"
                }
            } else {
                CHANNEL_STATUS_OK
            };
            requests.push(req);
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        requests
    });

    let client = jwt_client(url, key_path.clone(), None);
    let channel = test_channel();
    let first = tokio::spawn({
        let client = client.clone();
        let channel = channel.clone();
        async move { client.channel_status(&channel).await }
    });
    at_exchange_rx.await.unwrap();

    let (second_started_tx, second_started_rx) = tokio::sync::oneshot::channel();
    let second = tokio::spawn({
        let client = client.clone();
        let channel = channel.clone();
        async move {
            second_started_tx.send(()).unwrap();
            client.channel_status(&channel).await
        }
    });
    second_started_rx.await.unwrap();
    tokio::task::yield_now().await;

    let staged = dir.path().join("key.p8.next");
    std::fs::write(&staged, KEY_2_PKCS8).unwrap();
    std::fs::rename(&staged, &key_path).unwrap();
    release_exchange_tx.send(()).unwrap();

    let (first_res, second_res) = tokio::join!(first, second);
    first_res.unwrap().unwrap();
    second_res.unwrap().unwrap();

    let requests = task.await.unwrap();
    let host_reqs: Vec<&String> = requests
        .iter()
        .filter(|req| req.starts_with("GET /v2/streaming/hostname"))
        .collect();
    let oauth_reqs: Vec<&String> = requests
        .iter()
        .filter(|req| req.starts_with("POST /oauth/token"))
        .collect();
    let mut status_tokens: Vec<String> = requests
        .iter()
        .filter(|req| req.starts_with("POST /v2/streaming/databases/"))
        .map(|req| bearer_token(req))
        .collect();
    status_tokens.sort();

    assert_eq!(host_reqs.len(), 2);
    assert_eq!(oauth_reqs.len(), 2);
    assert_eq!(
        verify_jwt(&bearer_token(host_reqs[0]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(host_reqs[1]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(oauth_reqs[0]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(oauth_reqs[1]), KEY_2_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_2_FP}")
    );
    assert_eq!(
        status_tokens,
        vec!["scoped-from-key-1", "scoped-from-key-2"]
    );
}

#[tokio::test]
async fn oauth_token_file_rewrite_re_exchanges_ingest_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "oauth-one\n").unwrap();

    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (200, "scoped-one"),
        (200, CHANNEL_STATUS_OK),
        (200, "127.0.0.1"),
        (200, "scoped-two"),
        (200, CHANNEL_STATUS_OK),
    ])
    .await;
    let client = SnowflakeHttp::for_test(HttpConfig {
        account_url: url,
        auth: AuthConfig::OAuthTokenFile {
            path: token_path.clone(),
        },
        user_agent: "walshadow/test".into(),
        database: Some("DB".into()),
        schema: Some("PUBLIC".into()),
        warehouse: Some("WH".into()),
        role: None,
        statement_timeout: std::time::Duration::from_secs(60),
        sql_async: false,
        primary_role_only: false,
        run_prefix: None,
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    })
    .unwrap();
    let channel = test_channel();

    client.channel_status(&channel).await.unwrap();
    let staged = dir.path().join("token.next");
    std::fs::write(&staged, "oauth-two\n").unwrap();
    std::fs::rename(&staged, &token_path).unwrap();
    client.channel_status(&channel).await.unwrap();

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 6);
    assert_eq!(bearer_token(&requests[0]), "oauth-one");
    assert_eq!(bearer_token(&requests[1]), "oauth-one");
    assert_eq!(bearer_token(&requests[2]), "scoped-one");
    assert_eq!(bearer_token(&requests[3]), "oauth-two");
    assert_eq!(bearer_token(&requests[4]), "oauth-two");
    assert_eq!(bearer_token(&requests[5]), "scoped-two");
}
