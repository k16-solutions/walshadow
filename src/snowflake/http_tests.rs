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
        tenant: None,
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
        tenant: None,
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
    assert!(validate_ingest_host("ingest.snowflakecomputing.com.evil.test", &account).is_err());
    assert!(validate_ingest_host("acct.us-east-2.ingest.snowflakecomputing.com", &account).is_ok());
    assert!(validate_ingest_host("AB12345.ingest.xyzabc.snowflakecomputing.com", &account).is_ok());
    assert!(
        validate_ingest_host("acct.ingest.privatelink.snowflakecomputing.com", &account).is_ok()
    );
    assert!(validate_ingest_host("acct.ingest.evil.test", &account).is_err());
    assert!(validate_ingest_host("acct.ingest.snowflakecomputing.cn", &account).is_err());
    assert!(validate_ingest_host("acct.ingest..snowflakecomputing.com", &account).is_err());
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

fn jwt_client(
    url: Url,
    key_path: PathBuf,
    fingerprint: Option<&str>,
    tenant: Option<&str>,
) -> SnowflakeHttp {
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
        tenant: tenant.map(str::to_owned),
    })
    .unwrap()
}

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
async fn jwt_accepts_matching_fingerprint_and_rejects_mismatch_with_tenant_and_both_fingerprints() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS1).unwrap();

    let (url, task) = server(vec![(200, DONE), (200, DONE)]).await;
    let client = jwt_client(url, key_path.clone(), Some(KEY_1_FP), Some("acme"));
    client.execute_sql_once("SELECT 1").await.unwrap();
    // Swapping config with the same key file forces a re-sign under the new config
    let mut next = (*client.cfg()).clone();
    next.role = Some("NEXT_ROLE".into());
    client.update_config(next).unwrap();
    client.execute_sql_once("SELECT 2").await.unwrap();
    let requests = task.await.unwrap();
    let claims = verify_jwt(&bearer_token(&requests[0]), KEY_1_PUB);
    assert_eq!(claims.sub, "ORG-ACCT.REPLICATOR");
    assert_eq!(claims.iss, format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}"));
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );

    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    let client = jwt_client(url.clone(), key_path.clone(), Some(KEY_2_FP), None);
    client.set_tenant("acme".into());
    // Live config reloads without a tenant keep the tenant label
    let mut next = (*client.cfg()).clone();
    next.tenant = None;
    client.update_config(next).unwrap();
    let err = client.execute_sql_once("SELECT 1").await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("acme"), "{msg}");
    assert!(msg.contains(KEY_2_FP), "{msg}");
    assert!(msg.contains(KEY_1_FP), "{msg}");
    assert!(!msg.contains("PRIVATE KEY"), "{msg}");
    assert!(!msg.contains("MIIEow"), "{msg}");

    let bad_fp = jwt_client(url.clone(), key_path.clone(), Some("MD5:bad"), Some("acme"));
    assert!(bad_fp.execute_sql_once("SELECT 1").await.is_err());

    let bad_identity = jwt_client(url.clone(), key_path, None, Some("acme"));
    bad_identity.edit_config(|c| {
        if let AuthConfig::JwtKeyFile { account, .. } = &mut c.auth {
            account.clear();
        }
    });
    assert!(bad_identity.execute_sql_once("SELECT 1").await.is_err());

    let missing = jwt_client(url, dir.path().join("missing.p8"), None, Some("acme"));
    assert!(missing.execute_sql_once("SELECT 1").await.is_err());
}

#[tokio::test]
async fn key_file_rename_rotates_jwt_and_drops_cached_ingest_token() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let status = r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}}"#;
    let (url, task) = server(vec![
        (200, DONE),
        (200, "127.0.0.1"),
        (200, "scoped-one"),
        (200, status),
        (200, status),
        (200, DONE),
        (200, "127.0.0.1"),
        (200, "scoped-two"),
        (200, status),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None, Some("acme"));
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };

    client.execute_sql_once("SELECT 1").await.unwrap();
    client.channel_status(&channel).await.unwrap();
    client.channel_status(&channel).await.unwrap();

    let staged = dir.path().join("key.p8.next");
    std::fs::write(&staged, KEY_2_PKCS8).unwrap();
    std::fs::rename(&staged, &key_path).unwrap();

    client.execute_sql_once("SELECT 2").await.unwrap();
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

    let status = r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}}"#;
    let (url, task) = server(vec![
        (200, "127.0.0.1"),
        (200, "scoped-v1"),
        (200, status),
        (200, "127.0.0.1"),
        (200, "scoped-v2"),
        (200, status),
    ])
    .await;
    let client = jwt_client(url, key_path, None, Some("acme"));
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };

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

async fn seed_stale_credentials(client: &SnowflakeHttp, key_path: &std::path::Path) {
    let config = client.cfg();
    let stamp = KeyFileStamp::read(key_path).await.unwrap();
    let jwt_gen = client
        .cache
        .jwt_gen
        .load(std::sync::atomic::Ordering::Acquire);
    *client.cache.jwt.lock().unwrap() = Some(CachedJwt {
        token: "stale-jwt".into(),
        minted: std::time::Instant::now(),
        config: config.clone(),
        stamp,
    });
    *client.cache.ingest.lock().await = Some(IngestCredentials {
        host: "127.0.0.1".into(),
        token: "stale-scoped".into(),
        minted: std::time::Instant::now(),
        config,
        key_stamp: Some(stamp),
        jwt_gen,
    });
}

#[tokio::test]
async fn unauthorized_and_jwt_error_drop_cached_tokens_and_retry_sql() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let (url, task) = server(vec![
        (401, r#"{"code":"390144"}"#),
        (200, DONE),
        (400, r#"{"code":"390144"}"#),
        (200, DONE),
        (
            202,
            r#"{"statementHandle":"11111111-1111-4111-8111-111111111111"}"#,
        ),
        (401, r#"{"code":"390114"}"#),
        (200, DONE),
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
    let client = jwt_client(url, key_path.clone(), None, Some("acme"));

    // 401 on SQL submit drops both cached JWT and cached ingest token
    seed_stale_credentials(&client, &key_path).await;
    client.execute_sql_once("SELECT 1").await.unwrap();
    assert!(client.cache.ingest.lock().await.is_none());

    // Snowflake JWT error code (390144) drops cached JWT and retries
    seed_stale_credentials(&client, &key_path).await;
    client.execute_sql_once("SELECT 2").await.unwrap();

    // 401 during SQL status poll drops cached JWT and retries with a new one
    client.execute_sql_once("SELECT 3").await.unwrap();

    // Persistent 401 retries once and fails
    assert!(client.execute_sql_once("SELECT 4").await.is_err());
    assert!(client.execute_sql_once("SELECT 5").await.is_err());

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 12);
    assert_eq!(bearer_token(&requests[0]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[2]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[3]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[6]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
}

#[tokio::test]
async fn unauthorized_and_jwt_error_drop_cached_tokens_and_retry_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("key.p8");
    std::fs::write(&key_path, KEY_1_PKCS8).unwrap();

    let status = r#"{"channel_statuses":{"CH":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}}"#;
    let (url, task) = server(vec![
        // channel_status 401 -> drop JWT + ingest -> discover + oauth + retry
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-1"),
        (200, status),
        // append_ndjson 401 -> drop JWT + ingest -> discover + oauth + retry
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-2"),
        (200, r#"{"next_continuation_token":"cont-2"}"#),
        // discover_ingest_host 401 + scoped_token 400/390114 both retry once
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (400, r#"{"code":"390114"}"#),
        (200, "fresh-scoped-3"),
        (200, status),
        // Persistent 401 on channel_status (with fresh-scoped-3 cached): 401 -> discover + oauth -> 401 -> Err
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-4"),
        (401, r#"{"code":"390144"}"#),
        // Persistent 401 on append_rows (with stale creds seeded): 401 -> discover + oauth -> 401 (non-JSON) -> Err
        (401, r#"{"code":"390144"}"#),
        (200, "127.0.0.1"),
        (200, "fresh-scoped-5"),
        (401, "not json"),
        // Persistent 401 on discover_ingest_host: 401 -> 401 -> Err
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
        // Non-auth 500 on discover_ingest_host -> Err immediately
        (500, "server error"),
        // Persistent 401 on scoped_token: discover -> 401 -> 401 -> Err
        (200, "127.0.0.1"),
        (401, r#"{"code":"390144"}"#),
        (401, r#"{"code":"390144"}"#),
        // Non-auth 500 (non-JSON) on scoped_token -> Err without auth retry
        (200, "127.0.0.1"),
        (500, "not json"),
        // Non-auth 400 (non-JSON) on append_rows -> Err without auth retry
        (400, "not json"),
    ])
    .await;
    let client = jwt_client(url, key_path.clone(), None, Some("acme"));
    let channel = ChannelRef {
        database: "DB".into(),
        schema: "PUBLIC".into(),
        pipe: "PIPE".into(),
        channel: "CH".into(),
    };

    seed_stale_credentials(&client, &key_path).await;
    client.channel_status(&channel).await.unwrap();

    seed_stale_credentials(&client, &key_path).await;
    let next = client
        .append_rows(
            &channel,
            "cont-1",
            "1",
            "1",
            &[json!({"A":1})],
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    assert_eq!(next, "cont-2");

    // Invalidate ingest so discover_ingest_host and scoped_token run with stale JWT
    seed_stale_credentials(&client, &key_path).await;
    *client.cache.ingest.lock().await = None;
    client.channel_status(&channel).await.unwrap();

    // Persistent 401 on channel_status
    assert!(client.channel_status(&channel).await.is_err());
    // Persistent 401 on append_rows (second reply is non-JSON to cover jwt_error_body fallback)
    seed_stale_credentials(&client, &key_path).await;
    let err = client
        .append_rows(
            &channel,
            "cont-2",
            "2",
            "2",
            &[json!({"A":2})],
            Uuid::new_v4(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("401"), "{err}");
    // Persistent 401 and non-auth 500 on discover_ingest_host
    assert!(client.discover_ingest_host().await.is_err());
    assert!(client.discover_ingest_host().await.is_err());
    // Persistent 401 and non-auth 500 on scoped_token
    assert!(client.channel_status(&channel).await.is_err());
    assert!(client.channel_status(&channel).await.is_err());
    // Non-auth 400 on append_rows
    seed_stale_credentials(&client, &key_path).await;
    assert!(
        client
            .append_rows(
                &channel,
                "cont-2",
                "2",
                "2",
                &[json!({"A":2})],
                Uuid::new_v4(),
            )
            .await
            .is_err()
    );

    let requests = task.await.unwrap();
    assert_eq!(requests.len(), 30);
    assert_eq!(bearer_token(&requests[0]), "stale-scoped");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[1]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[3]), "fresh-scoped-1");
    assert_eq!(bearer_token(&requests[4]), "stale-scoped");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[5]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[7]), "fresh-scoped-2");
    assert_eq!(bearer_token(&requests[8]), "stale-jwt");
    assert_eq!(
        verify_jwt(&bearer_token(&requests[9]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(
        verify_jwt(&bearer_token(&requests[11]), KEY_1_PUB).iss,
        format!("ORG-ACCT.REPLICATOR.{KEY_1_FP}")
    );
    assert_eq!(bearer_token(&requests[12]), "fresh-scoped-3");
}
