use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

pub(crate) async fn server(
    responses: Vec<(u16, &'static str)>,
) -> (Url, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (status, body) in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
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
            requests.push(String::from_utf8_lossy(&bytes).to_string());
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
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    })
    .unwrap()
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
        credential_dir: None,
        allowed_host_suffixes: Vec::new(),
    };
    assert!(SnowflakeHttp::new(config("http://example.snowflakecomputing.com/")).is_err());
    assert!(SnowflakeHttp::new(config("https://u:p@example.snowflakecomputing.com/")).is_err());
    assert!(SnowflakeHttp::new(config("https://example.snowflakecomputing.com/path")).is_err());
}

#[tokio::test]
async fn sql_retry_receipts_are_stable_within_a_destination_and_isolated_between_destinations() {
    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let first = client(url.clone()).await;
    let restarted = client(url).await;
    let operation = Uuid::new_v4();
    let receipt = first.sql_request_id(operation);
    assert_eq!(receipt, restarted.sql_request_id(operation));
    first.edit_config(|c| c.database = Some("OTHER_DB".into()));
    assert_ne!(receipt, first.sql_request_id(operation));
    first.edit_config(|c| c.database = Some("DB".into()));
    first.edit_config(|c| c.schema = Some("OTHER_SCHEMA".into()));
    assert_ne!(receipt, first.sql_request_id(operation));
    assert_ne!(receipt, restarted.sql_request_id(Uuid::new_v4()));
}

#[tokio::test]
async fn sql_polls_and_reads_all_partitions_with_context() {
    let handle = "11111111-1111-4111-8111-111111111111";
    let (url, task) = server(vec![
        (202, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{},{}]},"data":[["1"]]}"#),
        (200, r#"{"data":[["2"]]}"#),
    ]).await;
    let client = client(url).await;
    let id = Uuid::new_v4();
    let result = client.execute_sql("SELECT 1", id).await.unwrap();
    assert_eq!(result.statement_handle, handle);
    assert_eq!(result.rows.len(), 2);
    let requests = task.await.unwrap();
    assert!(requests[0].contains(&format!("requestId={}", client.sql_request_id(id))));
    assert!(requests[0].contains("\"warehouse\":\"WH\""));
    assert!(requests[2].contains("partition=1"));
}

#[tokio::test]
async fn retry_keeps_request_id_and_restart_safe_retry_flag() {
    let (url, task) = server(vec![
        (503, "upstream unavailable"),
        (200, r#"{"statementHandle":"11111111-1111-4111-8111-111111111111","resultSetMetaData":{"rowType":[],"partitionInfo":[{}]},"data":[]}"#),
    ]).await;
    let client = client(url).await;
    let id = Uuid::new_v4();
    client.execute_sql("SELECT 1", id).await.unwrap();
    let requests = task.await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| request.contains(&format!("requestId={}", client.sql_request_id(id))))
    );
    assert!(requests[0].contains("retry=true"));
    assert!(requests[1].contains("retry=true"));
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
    let results = client
        .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let requests = task.await.unwrap();
    assert!(requests[0].contains("MULTI_STATEMENT_COUNT"));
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
            .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4())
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
            .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4())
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
            .execute_sql("SELECT 1", Uuid::new_v4())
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
    client.execute_sql_once("SHOW VIEWS").await.unwrap();
    let requests = task.await.unwrap();
    assert!(!requests[0].contains("retry=true"));
    assert!(requests[1].contains("retry=true"));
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
        .execute_sql_once("SELECT 1")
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
        .execute_sql_once("SELECT 1")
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
        .execute_sql_once("SELECT 1")
        .await
        .unwrap();
    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 1, "no status poll for a finished statement");
    assert!(requests[0].starts_with("POST /api/v2/statements?"));
    assert!(!requests[0].contains("async="));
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
        .execute_sql_once("SELECT 1")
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
    client.execute_sql_once("SELECT 1").await.unwrap();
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
        .execute_sql_multi(&["BEGIN".into(), "COMMIT".into()], Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].contains("async=true"));
    assert!(requests[0].contains("retry=true"));

    let (url, task) = server(vec![(200, DONE)]).await;
    client(url)
        .await
        .execute_sql("COPY INTO T", Uuid::new_v4())
        .await
        .unwrap();
    let requests = task.await.unwrap();
    assert!(requests[0].contains("async=true"));
    assert!(requests[0].contains("retry=true"));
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
            public_key_fingerprint: "SHA256:abc".into(),
        },
        allowed.clone(),
    );
    let err = format!("{:#}", bad_jwt.token().await.unwrap_err());
    assert!(err.contains(&post_load_link.display().to_string()), "{err}");
    assert!(!err.contains("TOP_SECRET_VALUE_DO_NOT_LEAK"), "{err}");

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

    assert_eq!(
        resolve_credential_dir_lexical(&configured_dir).unwrap(),
        std::fs::canonicalize(&real_secrets).unwrap()
    );
    validate_credential_path_lexical(&real_tok, &configured_dir).unwrap();
    validate_credential_path_lexical(&via_configured_tok, &configured_dir).unwrap();
    validate_credential_path_lexical(&late_tok, &configured_dir).unwrap();
    assert!(validate_credential_path_lexical(&decoy_tok, &configured_dir).is_err());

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
                public_key_fingerprint: "SHA256:abc".into(),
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
                public_key_fingerprint: "SHA256:abc".into(),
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
                public_key_fingerprint: "SHA256:abc".into(),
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
