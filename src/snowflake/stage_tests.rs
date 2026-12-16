use super::super::types::SnowflakeColumn;
use super::*;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn config() -> StageConfig {
    StageConfig {
        bucket: "test-bucket".into(),
        prefix: "walshadow/stage".into(),
        run_prefix: None,
        region: "us-east-2".into(),
        stage_name: "DB.PUBLIC.STAGE".into(),
        max_file_bytes: 1024 * 1024,
    }
}
pub(crate) fn schema() -> TableSchema {
    TableSchema {
        database: "DB".into(),
        table: "T".into(),
        columns: vec![
            SnowflakeColumn {
                attnum: 1,
                source_name: "id".into(),
                name: "ID".into(),
                type_oid: 1700,
                data_type: SnowflakeType::Number {
                    precision: 38,
                    scale: 10,
                },
                not_null: true,
            },
            SnowflakeColumn {
                attnum: 2,
                source_name: "active".into(),
                name: "ACTIVE".into(),
                type_oid: 16,
                data_type: SnowflakeType::Boolean,
                not_null: false,
            },
            SnowflakeColumn {
                attnum: 3,
                source_name: "payload".into(),
                name: "PAYLOAD".into(),
                type_oid: 17,
                data_type: SnowflakeType::Binary,
                not_null: false,
            },
        ],
        key_indexes: vec![0],
        relation_oid: 42,
    }
}
pub(crate) fn row() -> SnowflakeRow {
    SnowflakeRow {
        values: vec![
            SnowflakeValue::Number("1234567890123456789012345678.1234567890".into()),
            SnowflakeValue::Boolean(true),
            SnowflakeValue::Binary(vec![0, 255]),
        ],
        key: "key".into(),
        source_identity: "source".into(),
        relation_incarnation: u64::MAX,
        load_generation: 7,
        commit_lsn: u64::MAX,
        record_lsn: 8,
        row_ordinal: 1,
        event_id: "event".into(),
        deleted: false,
    }
}

#[test]
fn json_preserves_decimal_and_unsigned_lineage() {
    let value = to_json(&schema(), &row(), "batch").unwrap();
    assert_eq!(value["ID"], "1234567890123456789012345678.1234567890");
    assert_eq!(value["_WS_COMMIT_LSN"], u64::MAX.to_string());
    assert_eq!(value["_WS_RELATION_INCARNATION"], u64::MAX.to_string());
    assert_eq!(value["PAYLOAD"], "00ff");
    assert_eq!(value["ACTIVE"], true);
}

#[test]
fn parquet_roundtrip_is_deterministic_and_has_all_fields() {
    let (first, descriptor) = encode_batch(&config(), "batch-1", &schema(), &[row()]).unwrap();
    let (second, other) = encode_batch(&config(), "batch-1", &schema(), &[row()]).unwrap();
    assert_eq!(first, second);
    assert_eq!(descriptor.key, other.key);
    assert_eq!(descriptor.sha256, hex::encode(Sha256::digest(&first)));
    assert!(descriptor.key.starts_with("walshadow/stage/42/batch-1-"));
    assert_eq!(descriptor.rows, 1);
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(first))
        .unwrap()
        .build()
        .unwrap();
    let record = reader.next().unwrap().unwrap();
    let names: Vec<_> = record
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    assert!(names.contains(&"_WS_BATCH_ID".into()));
    let id = record
        .column(names.iter().position(|n| n == "ID").unwrap())
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(id.value(0), "1234567890123456789012345678.1234567890");
    let batch = record
        .column(names.iter().position(|n| n == "_WS_BATCH_ID").unwrap())
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(batch.value(0), "batch-1");
    let active = record
        .column(names.iter().position(|n| n == "ACTIVE").unwrap())
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(active.value(0));
}

#[test]
fn stage_run_prefix_is_shared_by_the_object_key_and_copy_path() {
    let mut cfg = config();
    let (_, original) = encode_batch(&cfg, "batch-1", &schema(), &[row()]).unwrap();
    cfg.run_prefix = Some("trial_c2-1".into());
    let (_, isolated) = encode_batch(&cfg, "batch-1", &schema(), &[row()]).unwrap();
    assert_eq!(isolated.sha256, original.sha256);
    assert_eq!(
        isolated.relative_path,
        format!("trial_c2-1/{}", original.relative_path)
    );
    assert_eq!(
        isolated.key,
        format!("walshadow/stage/{}", isolated.relative_path)
    );
}

#[test]
fn stage_rejects_oversized_rows_and_unsafe_paths() {
    let mut cfg = config();
    cfg.max_file_bytes = 20;
    assert!(encode_batch(&cfg, "batch", &schema(), &[row()]).is_err());
    let cfg = config();
    assert!(encode_batch(&cfg, "../escape", &schema(), &[row()]).is_err());
}

#[test]
fn row_type_mismatch_fails_closed() {
    let secret = "secret-ssn-123-45-6789";
    let mut invalid = row();
    invalid.values[0] = SnowflakeValue::Text(secret.into());
    let err = to_json(&schema(), &invalid, "batch")
        .unwrap_err()
        .to_string();
    assert!(!err.contains(secret), "{err}");
    assert_eq!(
        err,
        "DB.T at 0x8: column id (OID 1700) Text(len=22) does not match NUMBER(38,10)"
    );

    let big = "987654321098765432109876543210.1234567890";
    invalid.values[0] = SnowflakeValue::Number(big.into());
    let err = to_json(&schema(), &invalid, "batch")
        .unwrap_err()
        .to_string();
    assert!(!err.contains(big), "{err}");
    assert_eq!(
        err,
        "DB.T at 0x8: column id (OID 1700) numeric(len=41) exceeds NUMBER(38,10)"
    );
}

#[test]
fn ndjson_is_one_object_per_row_and_stops_at_the_streaming_limit() {
    let rows = [row(), row()];
    let body = to_ndjson(&schema(), &rows, "batch", usize::MAX)
        .unwrap()
        .unwrap();
    let lines: Vec<_> = body.split(|b| *b == b'\n').collect();
    assert_eq!(lines.len(), 3);
    assert!(lines[2].is_empty());
    let expected = to_json(&schema(), &row(), "batch").unwrap();
    for line in &lines[..2] {
        assert_eq!(serde_json::from_slice::<Value>(line).unwrap(), expected);
    }
    // At or past the limit the batch stages instead
    assert!(
        to_ndjson(&schema(), &rows, "batch", body.len())
            .unwrap()
            .is_none()
    );
    assert!(
        to_ndjson(&schema(), &rows, "batch", body.len() + 1)
            .unwrap()
            .is_some()
    );
    let mut invalid = row();
    invalid.values[0] = SnowflakeValue::Text("123".into());
    assert!(to_ndjson(&schema(), &[invalid], "batch", usize::MAX).is_err());
}

/// Doubles whose shortest text has 16 or 17 digits, or an exponent no
/// 38-digit decimal can hold
const FLOATS: [f64; 12] = [
    0.0,
    -0.0,
    1.0,
    0.1,
    0.30000000000000004,
    1.7976931348623157e308,
    -1.7976931348623157e308,
    2.2250738585072014e-308,
    5e-324,
    1.2345678901234568e20,
    9007199254740993.0,
    123456.78900000002,
];

fn float_schema() -> TableSchema {
    TableSchema {
        database: "DB".into(),
        table: "F".into(),
        columns: vec![
            SnowflakeColumn {
                attnum: 1,
                source_name: "id".into(),
                name: "ID".into(),
                type_oid: 23,
                data_type: SnowflakeType::Number {
                    precision: 10,
                    scale: 0,
                },
                not_null: true,
            },
            SnowflakeColumn {
                attnum: 2,
                source_name: "reading".into(),
                name: "READING".into(),
                type_oid: 701,
                data_type: SnowflakeType::Float,
                not_null: false,
            },
        ],
        key_indexes: vec![0],
        relation_oid: 43,
    }
}

fn float_rows() -> Vec<SnowflakeRow> {
    FLOATS
        .iter()
        .enumerate()
        .map(|(i, value)| SnowflakeRow {
            values: vec![
                SnowflakeValue::Number(i.to_string()),
                SnowflakeValue::Float(*value),
            ],
            key: format!("key-{i}"),
            event_id: format!("event-{i}"),
            ..row()
        })
        .chain(std::iter::once(SnowflakeRow {
            values: vec![SnowflakeValue::Number("99".into()), SnowflakeValue::Null],
            key: "key-null".into(),
            event_id: "event-null".into(),
            ..row()
        }))
        .collect()
}

/// Streaming and staging must hand Snowflake the same float text. A JSON
/// number would reach the load projection through a double-to-VARCHAR cast
#[test]
fn floats_travel_as_shortest_round_trip_text_on_both_paths() {
    let rows = float_rows();
    let (file, _) = encode_batch(&config(), "batch-f", &float_schema(), &rows).unwrap();
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(file))
        .unwrap()
        .build()
        .unwrap();
    let record = reader.next().unwrap().unwrap();
    let at = record.schema().index_of("READING").unwrap();
    let staged = record
        .column(at)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let ndjson = to_ndjson(&float_schema(), &rows, "batch-f", usize::MAX)
        .unwrap()
        .unwrap();
    let streamed: Vec<Value> = ndjson
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(streamed.len(), rows.len());
    for (i, value) in FLOATS.iter().enumerate() {
        let text = streamed[i]["READING"]
            .as_str()
            .unwrap_or_else(|| panic!("{value:e} streamed as a JSON number"));
        assert_eq!(text, staged.value(i), "{value:e}");
        assert_eq!(
            text.parse::<f64>().unwrap().to_bits(),
            value.to_bits(),
            "{text} does not parse back to {value:e}"
        );
    }
    assert_eq!(staged.value(5), "1.7976931348623157e+308");
    assert_eq!(staged.value(8), "5e-324");
    // NULL stays NULL on both paths
    assert!(arrow_array::Array::is_null(staged, FLOATS.len()));
    assert!(streamed[FLOATS.len()]["READING"].is_null());
    let mut nonfinite = rows[0].clone();
    nonfinite.values[1] = SnowflakeValue::Float(f64::NAN);
    assert!(to_json(&float_schema(), &nonfinite, "batch-f").is_err());
}

pub(crate) async fn local_stage(
    responses: Vec<(u16, Vec<u8>)>,
) -> (
    StageWriter,
    tokio_util::task::AbortOnDropHandle<Vec<String>>,
) {
    use aws_sdk_s3::config::{Credentials, retry::RetryConfig};
    let (endpoint, requests) = crate::snowflake::http::tests::server_bytes(responses).await;
    let config = config();
    let client = Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new(config.region.clone()))
            .endpoint_url(endpoint.as_str())
            .force_path_style(true)
            .credentials_provider(Credentials::new(
                "fixture", "fixture", None, None, "loopback",
            ))
            .retry_config(RetryConfig::disabled())
            .build(),
    );
    (
        StageWriter {
            client,
            config,
            traffic: Default::default(),
        },
        requests,
    )
}

#[tokio::test]
async fn s3_retry_reuses_the_conditional_put_and_verifies_the_existing_bytes() {
    use crate::snowflake::retry::{Policy, Retries};
    let schema = schema();
    let rows = [row()];
    let (bytes, expected) = encode_batch(&config(), "batch", &schema, &rows).unwrap();
    let (stage, requests) = local_stage(vec![
        (503, b"Unavailable".to_vec()),
        (412, vec![]),
        (429, vec![]),
        (412, vec![]),
        (200, bytes),
    ])
    .await;
    let retries = Retries::default();
    let file = tokio::time::timeout(
        std::time::Duration::from_secs(6),
        retries.run(Policy::Transport, |_| {
            stage.stage_batch("batch", &schema, &rows)
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(file.key, expected.key);
    assert_eq!(file.sha256, expected.sha256);
    assert_eq!(retries.subscribe().borrow().retries, 2);
    let traffic = stage.traffic.snapshot();
    assert_eq!(traffic.s3_bytes, 0);
    assert_eq!(traffic.s3_put_errors, 1);
    assert_eq!(traffic.s3_get_errors, 1);
    let requests = requests.await.unwrap();
    for (index, request) in requests.iter().enumerate() {
        let method = if matches!(index, 2 | 4) { "GET" } else { "PUT" };
        assert!(request.starts_with(&format!("{method} /test-bucket/{}", expected.key)));
        if method == "PUT" {
            assert!(request.to_ascii_lowercase().contains("if-none-match: *"));
            assert!(request.contains(&expected.sha256));
        }
    }
}

#[tokio::test]
async fn s3_bytes_count_only_newly_uploaded_parquet() {
    let (stage, requests) = local_stage(vec![(200, vec![])]).await;
    let (bytes, _) = encode_batch(&config(), "batch", &schema(), &[row()]).unwrap();
    stage
        .stage_batch("batch", &schema(), &[row()])
        .await
        .unwrap();
    let traffic = stage.traffic.snapshot();
    assert_eq!(traffic.s3_bytes, bytes.len() as u64);
    assert_eq!(traffic.s3_put_errors + traffic.s3_get_errors, 0);
    assert_eq!(requests.await.unwrap().len(), 1);
}

#[tokio::test]
async fn s3_access_errors_and_collisions_are_not_transient() {
    use crate::snowflake::retry::transient;
    for (collision, responses) in [
        (
            false,
            vec![(403, b"<Error><Code>AccessDenied</Code></Error>".to_vec())],
        ),
        (false, vec![(412, vec![]), (401, vec![])]),
        (
            true,
            vec![(412, vec![]), (200, b"different bytes".to_vec())],
        ),
    ] {
        let (stage, requests) = local_stage(responses).await;
        let error = stage
            .stage_batch("batch", &schema(), &[row()])
            .await
            .unwrap_err();
        assert!(!transient(&error));
        assert_eq!(error.is::<StageCollision>(), collision);
        requests.await.unwrap();
    }
}
