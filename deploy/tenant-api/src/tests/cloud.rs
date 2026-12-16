use std::fs;
use std::sync::{Arc, Mutex};

use aws_lc_rs::encoding::{AsDer, PublicKeyX509Der};
use aws_lc_rs::signature::{KeyPair, RsaKeyPair};
use aws_sdk_s3::config::{Credentials, Region};
use axum::body::{Body, to_bytes};
use axum::extract::State as AppState;
use axum::http::{Method, Request as HttpRequest};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use base64::{Engine, engine::general_purpose::STANDARD};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Validation, decode};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tower::ServiceExt;

use super::*;
use crate::api::{self, App};
use crate::aws::Aws;
use crate::key;
use crate::lifecycle::Services;
use crate::observe::Kubernetes;
use crate::snowflake;

const KEY: &str = "walshadow/staging/ws-east/tenant/acme/snowflake-key";
const ARN: &str = "arn:aws:secretsmanager:us-east-2:123456789012:secret:walshadow/staging/ws-east/tenant/acme/snowflake-key-ABCDEf";
const SAMPLE_REVISION: &str = "42:1700000000.000000";

#[derive(Default)]
struct Cloud {
    provisioner: Option<String>,
    owner: Option<String>,
    metadata: Option<Value>,
    secret_requests: usize,
    creates: usize,
    scheduled: bool,
    prefix_keys: Vec<String>,
    next_keys: Vec<String>,
    deletes: Vec<String>,
    delete_error: bool,
    truncate: bool,
    wrong_prefix: bool,
    deny_secret: Option<&'static str>,
    deny_stage: Option<Method>,
    deny_sync: bool,
    metrics_warning: bool,
    incomplete_statement: bool,
    wrong_version: bool,
    wrong_secret_arn: bool,
    syncs: usize,
    ready: Option<i64>,
    wrong_key_path: bool,
    flat_key_layout: bool,
    metrics: Vec<Value>,
    metrics_authorization: Option<String>,
    sql: Vec<String>,
    foreign: Option<String>,
    dropped: Vec<String>,
    fail_sql: Option<String>,
    second_key: Option<String>,
    wrong_type: bool,
    wrong_key: bool,
    unexpected_key: bool,
    wrong_network_policy: bool,
    ignore_drop: bool,
    wrong_stage: bool,
    async_statement: bool,
}

impl Cloud {
    fn secret(&mut self, op: &str, body: Value) -> Response {
        self.secret_requests += 1;
        if self.deny_secret == Some(op) {
            return (
                StatusCode::BAD_REQUEST,
                [("x-amzn-errortype", "AccessDeniedException")],
                Json(json!({"__type":"AccessDeniedException","Message":"no access"})),
            )
                .into_response();
        }
        match op {
            "secretsmanager.DescribeSecret" => {
                assert_eq!(body["SecretId"], KEY);
                if let Some(metadata) = &self.metadata {
                    Json(metadata.clone()).into_response()
                } else {
                    (
                        StatusCode::BAD_REQUEST,
                        [("x-amzn-errortype", "ResourceNotFoundException")],
                        Json(json!({"__type":"ResourceNotFoundException","Message":"absent"})),
                    )
                        .into_response()
                }
            }
            "secretsmanager.CreateSecret" => {
                assert_eq!(body["Name"], KEY);
                assert_eq!(
                    body["KmsKeyId"],
                    "arn:aws:kms:us-east-2:123456789012:key/22222222-2222-2222-2222-222222222222"
                );
                assert!(self.metadata.is_none());
                let pem = body["SecretString"].as_str().unwrap();
                assert!(pem.starts_with("-----BEGIN PRIVATE KEY-----"));
                let key = EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
                let pair = RsaKeyPair::from_der(key.inner()).unwrap();
                let der = AsDer::<PublicKeyX509Der>::as_der(pair.public_key()).unwrap();
                assert!(body["Description"] == STANDARD.encode(der.as_ref()));
                let version = body["ClientRequestToken"].as_str().unwrap();
                self.owner = Some(version.into());
                assert_eq!(body["Tags"].as_array().unwrap().len(), 4);
                self.metadata = Some(
                    json!({"Name":KEY,"ARN":ARN,"KmsKeyId":body["KmsKeyId"],"Description":body["Description"],
                    "Tags":body["Tags"],"VersionIdsToStages":{version:["AWSCURRENT"]}}),
                );
                self.creates += 1;
                let returned = if self.wrong_version { "wrong" } else { version };
                let arn = if self.wrong_secret_arn {
                    "another"
                } else {
                    ARN
                };
                Json(json!({"Name":KEY,"ARN":arn,"VersionId":returned})).into_response()
            }
            "secretsmanager.DeleteSecret" => {
                assert_eq!(body["SecretId"], ARN);
                assert_eq!(body["RecoveryWindowInDays"], 7);
                assert!(body.get("ForceDeleteWithoutRecovery").is_none());
                self.metadata.as_mut().unwrap()["DeletedDate"] = json!(1900000000);
                self.scheduled = true;
                Json(json!({"Name":KEY,"ARN":ARN,"DeletionDate":1900000000})).into_response()
            }
            _ => panic!("unexpected secret operation"),
        }
    }

    fn stage(&mut self, method: Method, query: &str, body: &[u8]) -> Response {
        if self.deny_stage.as_ref() == Some(&method) {
            return (
                StatusCode::FORBIDDEN,
                "<Error><Code>AccessDenied</Code></Error>",
            )
                .into_response();
        }
        if method == Method::GET {
            assert!(query.contains("versions"));
            let params = reqwest::Url::parse(&format!("http://localhost/?{query}")).unwrap();
            assert!(
                params
                    .query_pairs()
                    .any(|(k, v)| k == "prefix" && v == "walshadow/ws-east/acme/")
            );
            let mut versions = String::new();
            for (index, key) in self.prefix_keys.iter().enumerate() {
                let tag = if index == 0 {
                    "Version"
                } else {
                    "DeleteMarker"
                };
                versions.push_str(&format!(
                    "<{tag}><Key>{key}</Key><VersionId>v{index}</VersionId></{tag}>"
                ));
            }
            let prefix = if self.wrong_prefix {
                "other/"
            } else {
                "walshadow/ws-east/acme/"
            };
            return format!(
                "<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <Name>walshadow-staging-example</Name><Prefix>{prefix}</Prefix>\
                 <IsTruncated>{}</IsTruncated>{versions}</ListVersionsResult>",
                self.truncate
            )
            .into_response();
        }
        assert_eq!(method, Method::POST);
        assert!(query.contains("delete"));
        let xml = String::from_utf8(body.to_owned()).unwrap();
        for (index, k) in self.prefix_keys.iter().enumerate() {
            assert!(xml.contains(&format!("<Key>{k}</Key>")));
            assert!(xml.contains(&format!("<VersionId>v{index}</VersionId>")));
        }
        self.deletes.push(xml);
        let response = if self.delete_error {
            "<Error><Key>refused</Key><Code>AccessDenied</Code></Error>"
        } else {
            self.prefix_keys = std::mem::take(&mut self.next_keys);
            ""
        };
        format!(
            "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{response}</DeleteResult>"
        )
        .into_response()
    }

    fn statement(&mut self, body: Value) -> Response {
        assert_eq!(body["role"], "WS_STAGING_PROVISIONER");
        let tag: Value =
            serde_json::from_str(body["parameters"]["query_tag"].as_str().unwrap()).unwrap();
        assert_eq!(tag["tenant"], "acme");
        let sql = body["statement"].as_str().unwrap();
        self.sql.push(sql.to_owned());
        if self
            .fail_sql
            .as_ref()
            .is_some_and(|prefix| sql.starts_with(prefix))
        {
            self.fail_sql = None;
            return (StatusCode::SERVICE_UNAVAILABLE, "provider-error-private").into_response();
        }
        let owner = self.owner.as_deref().unwrap();
        let mut columns = vec![];
        let mut rows = vec![];
        if sql.starts_with("CREATE USER") {
            self.second_key = sql
                .split_once("RSA_PUBLIC_KEY_2 = '")
                .map(|(_, rest)| rest.split_once('\'').unwrap().0.into());
        } else if sql.starts_with("DESC STAGE") {
            columns = vec!["parent_property", "property", "property_value"];
            rows.push(json!([
                "STAGE_FILE_FORMAT",
                "TYPE",
                if self.wrong_stage { "CSV" } else { "PARQUET" }
            ]));
        } else if sql.starts_with("SHOW STAGES") {
            columns = vec!["name", "owner", "comment", "url", "storage_integration"];
            rows.push(json!([
                "WALSHADOW_STAGE",
                "WS_STAGING_PROVISIONER",
                format!("walshadow:{owner}"),
                "s3://walshadow-staging-example/walshadow/ws-east/acme/",
                "WS_STAGING_S3"
            ]));
        } else if sql.starts_with("SHOW PARAMETERS IN USER") {
            columns = vec!["key", "value"];
            rows.push(json!(["AUTOCOMMIT", "true"]));
            rows.push(json!([
                "NETWORK_POLICY",
                if self.wrong_network_policy {
                    "OTHER"
                } else {
                    "WS_STAGING_SERVICES"
                }
            ]));
        } else if sql.starts_with("SHOW ") {
            let name = sql.split('\'').nth(1).unwrap();
            if !self.dropped.iter().any(|d| d == name) {
                let marker = if self
                    .foreign
                    .as_ref()
                    .is_some_and(|suffix| name.ends_with(suffix))
                {
                    "other".into()
                } else {
                    format!("walshadow:{owner}")
                };
                columns = vec!["name", "owner", "comment", "type"];
                rows.push(json!([format!("{name}_OTHER"), "OTHER", "other", "PERSON"]));
                rows.push(json!([
                    name,
                    "WS_STAGING_PROVISIONER",
                    marker,
                    if self.wrong_type { "PERSON" } else { "SERVICE" }
                ]));
            }
        } else if sql.starts_with("DESC USER") {
            let secret = self.metadata.as_ref().unwrap();
            let key = STANDARD
                .decode(secret["Description"].as_str().unwrap())
                .unwrap();
            let fp = STANDARD.encode(Sha256::digest(key));
            columns = vec!["property", "value"];
            rows.push(json!([
                "RSA_PUBLIC_KEY_FP",
                if self.wrong_key {
                    String::from("SHA256:other")
                } else {
                    format!("SHA256:{fp}")
                }
            ]));
            if let Some(key) = &self.second_key {
                let fp = STANDARD.encode(Sha256::digest(STANDARD.decode(key).unwrap()));
                rows.push(json!(["RSA_PUBLIC_KEY_2_FP", format!("SHA256:{fp}")]));
            } else if self.unexpected_key {
                rows.push(json!(["RSA_PUBLIC_KEY_2_FP", "SHA256:other"]));
            } else {
                rows.push(json!(["RSA_PUBLIC_KEY_2_FP", null]));
            }
        } else if sql.starts_with("DROP ") && !self.ignore_drop {
            self.dropped
                .push(sql.split_whitespace().last().unwrap().to_owned());
        }
        let columns = columns
            .iter()
            .map(|name| json!({"name":name}))
            .collect::<Vec<_>>();
        let count = rows.len() + usize::from(self.incomplete_statement);
        Json(json!({"data":rows,"resultSetMetaData":{"rowType":columns,"numRows":count}}))
            .into_response()
    }
}

type Remote = Arc<Mutex<Cloud>>;

async fn endpoint(AppState(state): AppState<Remote>, request: HttpRequest<Body>) -> Response {
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    let body = || serde_json::from_slice::<Value>(&bytes).unwrap();
    let mut cloud = state.lock().unwrap();
    let path = parts.uri.path();
    if let Some(target) = parts.headers.get("x-amz-target") {
        return cloud.secret(target.to_str().unwrap(), body());
    }
    if path.starts_with("/walshadow-staging-example") {
        assert_eq!(parts.headers["x-amz-expected-bucket-owner"], "123456789012");
        return cloud.stage(parts.method, parts.uri.query().unwrap(), &bytes);
    }
    if path == "/api/v2/statements/00000000-0000-4000-b000-000000000001" {
        assert_eq!(parts.method, Method::GET);
        return Json(json!({"data":[],"resultSetMetaData":{"rowType":[],"numRows":0}}))
            .into_response();
    }
    if path == "/api/v2/statements" {
        assert!(
            parts.headers["authorization"]
                .to_str()
                .unwrap()
                .starts_with("Bearer ey")
        );
        assert_eq!(
            parts.headers["x-snowflake-authorization-token-type"],
            "KEYPAIR_JWT"
        );
        if let Some(public) = &cloud.provisioner {
            let der = STANDARD.decode(public).unwrap();
            let token = parts.headers["authorization"]
                .to_str()
                .unwrap()
                .strip_prefix("Bearer ")
                .unwrap();
            let pem = format!("-----BEGIN PUBLIC KEY-----\n{public}\n-----END PUBLIC KEY-----\n");
            let verification = DecodingKey::from_rsa_pem(pem.as_bytes()).unwrap();
            let claims = decode::<Value>(token, &verification, &Validation::new(Algorithm::RS256))
                .unwrap()
                .claims;
            assert_eq!(claims["sub"], "EXAMPLE-STAGING.FIXTURE_USER");
            assert_eq!(
                claims["iss"],
                format!(
                    "EXAMPLE-STAGING.FIXTURE_USER.SHA256:{}",
                    STANDARD.encode(Sha256::digest(der))
                )
            );
            assert_eq!(
                claims["exp"].as_i64().unwrap() - claims["iat"].as_i64().unwrap(),
                600
            );
        }
        if cloud.async_statement {
            cloud.async_statement = false;
            return (
                StatusCode::ACCEPTED,
                Json(json!({"statementHandle":"00000000-0000-4000-b000-000000000001"})),
            )
                .into_response();
        }
        return cloud.statement(body());
    }
    if path == "/api/v1/query" {
        cloud.metrics_authorization = parts
            .headers
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_owned());
        let url = reqwest::Url::parse(&format!("http://localhost{}", parts.uri)).unwrap();
        let query = url
            .query_pairs()
            .find(|(name, _)| name == "query")
            .unwrap()
            .1;
        assert!(query.contains(r#"namespace="ws-east",walshadow_release="ws-east",tenant="acme""#));
        assert!(query.contains("registry_applied"));
        if cloud.metrics_warning {
            return Json(json!({"status":"success", "warnings":["partial result"],
                "data":{"resultType":"matrix", "result":cloud.metrics}}))
            .into_response();
        }
        return Json(
            json!({"status":"success","data":{"resultType":"matrix","result":cloud.metrics}}),
        )
        .into_response();
    }
    assert!(parts.headers["authorization"] == "Bearer service-fixture");
    if path == "/apis/authentication.k8s.io/v1/tokenreviews" {
        let input = body();
        let audiences = &input["spec"]["audiences"];
        assert_eq!(*audiences, json!(["walshadow-tenant-api.staging"]));
        let user = match input["spec"]["token"].as_str().unwrap() {
            "ops-fixture" => OPS,
            "product-fixture" => PRODUCT,
            "unknown-fixture" => "system:serviceaccount:other:app",
            "offline" => return (StatusCode::SERVICE_UNAVAILABLE, "must-not-leak").into_response(),
            "wrong-audience" => {
                return Json(json!({"status": {
                    "authenticated": true, "audiences": ["other"], "user": {"username": OPS}
                }}))
                .into_response();
            }
            _ => {
                return Json(json!({"status": {"authenticated": false, "error": "must-not-leak"}}))
                    .into_response();
            }
        };
        return Json(
            json!({"status":{"authenticated":true,"audiences":audiences,"user":{"username":user}}}),
        )
        .into_response();
    }
    assert_eq!(
        path,
        "/apis/external-secrets.io/v1/namespaces/ws-east/externalsecrets/ws-east-walshadow-keys"
    );
    if cloud.deny_sync {
        return (StatusCode::FORBIDDEN, "access denied").into_response();
    }
    if parts.method == Method::PATCH {
        let patch = body();
        assert!(
            Uuid::parse_str(
                patch["metadata"]["annotations"]["force-sync"]
                    .as_str()
                    .unwrap()
            )
            .is_ok()
        );
        assert!(patch.get("spec").is_none());
        cloud.syncs += 1;
    }
    let time = cloud
        .ready
        .map(|s| chrono::DateTime::from_timestamp(s, 0).unwrap().to_rfc3339());
    let prefix = if cloud.wrong_key_path {
        "walshadow/staging/ws-west/tenant/"
    } else {
        "walshadow/staging/ws-east/tenant/"
    };
    let suffix = if cloud.flat_key_layout {
        ""
    } else {
        "/snowflake-key"
    };
    let find = format!("^{prefix}[a-z0-9_-]{{1,63}}{suffix}$");
    let rewrite = format!("^{prefix}([a-z0-9_-]{{1,63}}){suffix}$");
    Json(json!({
        "metadata":{"name":"ws-east-walshadow-keys","labels":{"app.kubernetes.io/instance":"ws-east"}},
        "spec":{"target":{"name":"ws-east-walshadow-keys"},"dataFrom":[{
            "find":{"path":prefix, "name":{"regexp":find}},
            "rewrite":[{"regexp":{"source":rewrite,"target":"${1}.p8"}}]
        }]},
        "status":{"refreshTime":time,"conditions":[{"type":"Ready","status":"True"}]}
    })).into_response()
}

struct Fixture {
    services: Services,
    remote: Remote,
    url: String,
}

async fn fixture(dir: &Path) -> Fixture {
    let remote = Remote::default();
    let router = Router::new().fallback(endpoint).with_state(remote.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let token = dir.join("token");
    fs::write(&token, "service-fixture").unwrap();
    let kube = Kubernetes {
        http: reqwest::Client::new(),
        endpoint: url.clone(),
        token,
        audience: "walshadow-tenant-api.staging".into(),
    };
    let region = Region::new("us-east-2");
    let creds = Credentials::new("local", "local", None, None, "loopback");
    let secrets = aws_sdk_secretsmanager::Client::from_conf(
        aws_sdk_secretsmanager::Config::builder()
            .behavior_version_latest()
            .region(region.clone())
            .credentials_provider(creds.clone())
            .endpoint_url(&url)
            .build(),
    );
    let s3 = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(region)
            .credentials_provider(creds)
            .force_path_style(true)
            .endpoint_url(&url)
            .build(),
    );
    Fixture {
        services: Services {
            kube,
            aws: Aws { secrets, s3 },
            http: reqwest::Client::new(),
        },
        remote,
        url,
    }
}

async fn api_request(
    router: &Router,
    method: Method,
    path: &str,
    token: &str,
    key: Option<Uuid>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = HttpRequest::builder()
        .method(method)
        .uri(path)
        .header("Content-Type", "application/json");
    if !token.is_empty() {
        req = req.header("Authorization", format!("Bearer {token}"));
    }
    if let Some(key) = key {
        req = req.header("Idempotency-Key", key.to_string());
    }
    let body = body.map_or_else(Body::empty, |v| Body::from(v.to_string()));
    let resp = router
        .clone()
        .oneshot(req.body(body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    (status, value)
}

#[tokio::test]
async fn http_auth_scope_confirmations_and_redaction() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let path = dir.path().join("api.db");
    let store = Store::open(&path, "staging").unwrap();
    let router = api::router(Arc::new(App {
        config: cfg,
        services: f.services,
        store,
    }));
    let key = Some(Uuid::new_v4());
    let (code, value) = api_request(&router, Method::GET, "/tenants", "offline", None, None).await;
    assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(value, json!({"error":"service_unavailable"}));
    for token in ["", "invalid-bearer", "wrong-audience"] {
        let (code, value) = api_request(&router, Method::GET, "/tenants", token, None, None).await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
        assert_eq!(value, json!({"error":"unauthenticated"}));
    }
    let metrics = router
        .clone()
        .oneshot(HttpRequest::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let body = to_bytes(metrics.into_body(), 4096).await.unwrap();
    assert!(
        String::from_utf8_lossy(&body).contains("walshadow_tenant_api_unauthenticated_total 3\n")
    );
    let db = rusqlite::Connection::open(&path).unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM audit", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    drop(db);
    let actor = "product-fixture";
    for (path, expected) in [
        ("/other", StatusCode::NOT_FOUND),
        ("/tenants/..", StatusCode::BAD_REQUEST),
        ("/tenants?all=true", StatusCode::BAD_REQUEST),
    ] {
        assert_eq!(
            api_request(&router, Method::GET, path, actor, None, None)
                .await
                .0,
            expected
        );
    }
    for input in [
        HttpRequest::post("/tenants")
            .header("Authorization", "Bearer product-fixture")
            .header("Authorization", "Bearer ops-fixture")
            .body(Body::empty())
            .unwrap(),
        HttpRequest::post("/tenants")
            .header("Authorization", "Bearer product-fixture")
            .header("Idempotency-Key", Uuid::new_v4().to_string())
            .body(Body::from("{}"))
            .unwrap(),
    ] {
        let expected = if input.headers().contains_key("Idempotency-Key") {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::UNAUTHORIZED
        };
        assert_eq!(
            router.clone().oneshot(input).await.unwrap().status(),
            expected
        );
    }
    assert_eq!(
        api_request(
            &router,
            Method::POST,
            "/tenants",
            actor,
            key,
            Some(json!("x".repeat(65536)))
        )
        .await
        .0,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let (code, _) = api_request(
        &router,
        Method::GET,
        "/tenants",
        "unknown-fixture",
        None,
        None,
    )
    .await;
    assert_eq!(code, StatusCode::FORBIDDEN);
    for body in [
        json!({"dbname":"support","tier":"standard"}),
        json!({"dbname":"finance","tier":"large"}),
        json!({"dbname":"unapproved","tier":"standard"}),
    ] {
        let (code, _) =
            api_request(&router, Method::POST, "/tenants", actor, key, Some(body)).await;
        assert_eq!(code, StatusCode::FORBIDDEN);
    }
    for input in [
        json!(["finance", "standard"]),
        json!({"spec":"private-user-value","dbname":"finance","tier":"standard"}),
        json!({"id":"west","dbname":"finance","tier":"standard"}),
        json!({"dbname":"finance","tier":"standard","tables":null}),
    ] {
        let (code, value) =
            api_request(&router, Method::POST, "/tenants", actor, key, Some(input)).await;
        assert_eq!(code, StatusCode::BAD_REQUEST);
        assert_eq!(value, json!({"error":"invalid_request"}));
    }
    let body = Some(json!({"dbname":"finance","tier":"standard"}));
    assert_eq!(
        api_request(&router, Method::POST, "/tenants", actor, None, body.clone())
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (code, first) =
        api_request(&router, Method::POST, "/tenants", actor, key, body.clone()).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    assert_eq!(first["id"], "acme");
    for (verb, confirmation, expected) in [
        ("detach", Some(json!({})), StatusCode::BAD_REQUEST),
        ("detach", None, StatusCode::CONFLICT),
        ("retry", None, StatusCode::CONFLICT),
        (
            "attach",
            Some(json!({"confirm_resync":"acme"})),
            StatusCode::CONFLICT,
        ),
    ] {
        let path = format!("/tenants/acme/{verb}");
        assert_eq!(
            api_request(
                &router,
                Method::POST,
                &path,
                actor,
                Some(Uuid::new_v4()),
                confirmation
            )
            .await
            .0,
            expected
        );
    }
    assert_eq!(
        api_request(&router, Method::POST, "/tenants", actor, key, body)
            .await
            .1,
        first
    );
    assert_eq!(
        api_request(&router, Method::GET, "/tenants/acme", actor, None, None)
            .await
            .1,
        first
    );
    assert_eq!(
        api_request(&router, Method::GET, "/tenants", actor, None, None)
            .await
            .1["tenants"],
        json!([first])
    );
    assert_eq!(
        api_request(&router, Method::GET, "/tenants/west", actor, None, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    for (method, path, body, code) in [
        (
            Method::DELETE,
            "/tenants/acme",
            json!(["acme"]),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::POST,
            "/tenants/acme/attach",
            json!(["acme"]),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::DELETE,
            "/tenants/acme",
            json!({"confirm_offboard":"acme"}),
            StatusCode::FORBIDDEN,
        ),
        (
            Method::DELETE,
            "/tenants/acme",
            json!({"confirm_offboard":"other"}),
            StatusCode::CONFLICT,
        ),
        (
            Method::POST,
            "/tenants/acme/attach",
            json!({"confirm_resync":"other"}),
            StatusCode::CONFLICT,
        ),
        (
            Method::PATCH,
            "/tenants/acme",
            json!({"account_url":"https://other/"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::PATCH,
            "/tenants/acme",
            json!({"dbname":"support"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            Method::PATCH,
            "/tenants/acme",
            json!({"private_key_file":"/outside"}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(
            api_request(
                &router,
                method,
                path,
                actor,
                Some(Uuid::new_v4()),
                Some(body)
            )
            .await
            .0,
            code
        );
    }
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute("DROP TABLE jobs", [])
        .unwrap();
    assert_eq!(
        api_request(&router, Method::GET, "/metrics", "", None, None).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"service_unavailable"})
        )
    );
    drop(router);
    let bytes = fs::read(&path).unwrap();
    let journal = String::from_utf8_lossy(&bytes);
    assert!(
        journal.contains(PRODUCT)
            && !journal.contains("unauthenticated")
            && !journal.contains("service_unavailable")
    );
    for secret in [
        "invalid-bearer",
        "product-fixture",
        "private-user-value",
        "must-not-leak",
        "service-fixture",
        "PRIVATE KEY",
    ] {
        assert!(!journal.contains(secret));
    }
}

fn sample(metric: &str, at: i64, value: &str, labels: Value) -> Value {
    let mut item = json!({"metric":{"__name__":metric,"namespace":"ws-east","walshadow_release":"ws-east","tenant":"acme",
                              "instance":"127.0.0.1:9187", "pod":"ws-east-walshadow-0"},
                   "values":[[at,value]]});
    for (key, val) in labels.as_object().unwrap() {
        item["metric"][key] = val.clone();
    }
    item
}

impl Fixture {
    fn phase(&self, phase: &str, at: i64) {
        self.revision(phase, at, SAMPLE_REVISION);
    }

    fn revision(&self, phase: &str, at: i64, revision: &str) {
        self.remote.lock().unwrap().metrics = vec![
            sample(
                "walshadow_tenant_info",
                at,
                "1",
                json!({"dbname":"finance","phase":phase}),
            ),
            sample("walshadow_tenant_lag_bytes", at, "80", json!({})),
            sample("walshadow_tenant_backfill_copy_rows", at, "64", json!({})),
            sample("heartbeat_freshness_seconds", at, "2.5", json!({})),
            sample(
                "walshadow_tenant_registry_applied",
                at,
                "1",
                json!({"registry_schema":"walshadow","revision":revision}),
            ),
        ];
    }

    async fn advance(
        &self,
        cfg: &Config,
        job: &mut Job,
        step: Step,
        at: i64,
    ) -> Result<(), Failure> {
        assert_eq!(job.step, step);
        let p = cfg.place(&job.dbname).unwrap();
        self.services
            .advance(&p, job, &[], at, |p, j| {
                let mut sql = snowflake::connect(p, j)?;
                sql.endpoint = format!("{}/api/v2/statements", self.url);
                Ok(sql)
            })
            .await
    }
}

#[tokio::test]
async fn interrupted_flat_key_write_stops_before_aws_access() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let mut job = new_job(&cfg);
    job.step = Step::WriteKey;
    const FLAT_KEY_BINDING: &str =
        "3ba3fe063dd4d92098b3aba43623bc290dbe7e6a66116460d1c28d6b944a61cc";
    job.binding = FLAT_KEY_BINDING.into();
    assert_eq!(
        f.advance(&cfg, &mut job, Step::WriteKey, 1000).await,
        Err(Failure::Stop("placement_changed"))
    );
    assert_eq!(f.remote.lock().unwrap().secret_requests, 0);
}

#[tokio::test]
async fn secret_lost_response_and_unrelated_objects_are_safe() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let p = cfg.place("finance").unwrap();
    let owner = Uuid::new_v4();
    let api = &f.services.aws;
    for operation in [
        "secretsmanager.DescribeSecret",
        "secretsmanager.CreateSecret",
    ] {
        f.remote.lock().unwrap().deny_secret = Some(operation);
        assert_eq!(
            api.create_key(&p, owner).await,
            Err(Failure::Retry("secret_unavailable"))
        );
        assert_eq!(f.remote.lock().unwrap().creates, 0);
    }
    f.remote.lock().unwrap().deny_secret = None;
    f.remote.lock().unwrap().wrong_version = true;
    assert_eq!(
        api.create_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );
    let public = api.create_key(&p, owner).await.unwrap();
    assert_eq!(api.create_key(&p, owner).await.unwrap(), public);
    assert_eq!(f.remote.lock().unwrap().creates, 1);
    f.remote.lock().unwrap().deny_secret = Some("secretsmanager.DeleteSecret");
    assert_eq!(
        api.delete_key(&p, owner).await,
        Err(Failure::Retry("secret_unavailable"))
    );
    assert!(!f.remote.lock().unwrap().scheduled);
    f.remote.lock().unwrap().deny_secret = None;
    f.remote.lock().unwrap().metadata.as_mut().unwrap()["ARN"] =
        json!(ARN.replace("/acme/", "/acme-2/"));
    assert_eq!(
        api.delete_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );
    f.remote.lock().unwrap().metadata.as_mut().unwrap()["ARN"] = json!(ARN);
    f.remote.lock().unwrap().metadata.as_mut().unwrap()["KmsKeyId"] =
        json!(cfg.shared.stage.kms_key_arn);
    assert_eq!(
        api.create_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );
    assert_eq!(
        api.delete_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );
    f.remote.lock().unwrap().metadata.as_mut().unwrap()["KmsKeyId"] =
        json!(cfg.shared.tenant_key_arn);
    assert!(matches!(
        api.create_key(&p, Uuid::new_v4()).await,
        Err(Failure::Stop("secret_conflict"))
    ));
    assert_eq!(
        api.delete_key(&p, Uuid::new_v4()).await,
        Err(Failure::Stop("secret_conflict"))
    );
    assert!(!f.remote.lock().unwrap().scheduled);
    assert!(!api.delete_key(&p, owner).await.unwrap());
    assert!(f.remote.lock().unwrap().scheduled);
    assert_eq!(
        api.create_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );
    assert!(!api.delete_key(&p, owner).await.unwrap());
    f.remote.lock().unwrap().metadata = None;
    assert!(api.delete_key(&p, owner).await.unwrap());
    f.remote.lock().unwrap().wrong_version = false;
    f.remote.lock().unwrap().wrong_secret_arn = true;
    assert_eq!(
        api.create_key(&p, owner).await,
        Err(Failure::Stop("secret_conflict"))
    );

    assert!(api.stage_empty(&p, false).await.unwrap());
    f.remote.lock().unwrap().wrong_prefix = true;
    assert_eq!(
        api.stage_empty(&p, true).await,
        Err(Failure::Retry("stage_unavailable"))
    );
    f.remote.lock().unwrap().wrong_prefix = false;
    f.remote.lock().unwrap().truncate = true;
    assert_eq!(
        api.stage_empty(&p, true).await,
        Err(Failure::Retry("stage_unavailable"))
    );
    f.remote.lock().unwrap().truncate = false;
    for key in [
        "walshadow/ws-east/acme-2/part.parquet",
        "walshadow/ws-west/acme/part.parquet",
        "walshadow/ws-east/acme/../other",
        "outside",
    ] {
        f.remote.lock().unwrap().prefix_keys =
            vec!["walshadow/ws-east/acme/good".into(), key.into()];
        assert_eq!(
            api.stage_empty(&p, true).await,
            Err(Failure::Stop("unsafe_stage_object"))
        );
    }
    assert!(f.remote.lock().unwrap().deletes.is_empty());
    f.remote.lock().unwrap().prefix_keys = vec![
        "walshadow/ws-east/acme/part.parquet".into(),
        "walshadow/ws-east/acme/marker".into(),
    ];
    assert_eq!(
        api.stage_empty(&p, false).await,
        Err(Failure::Stop("stage_not_empty"))
    );
    f.remote.lock().unwrap().delete_error = true;
    assert_eq!(
        api.stage_empty(&p, true).await,
        Err(Failure::Retry("stage_unavailable"))
    );
    f.remote.lock().unwrap().delete_error = false;
    assert!(!api.stage_empty(&p, true).await.unwrap());
    assert!(api.stage_empty(&p, true).await.unwrap());
    let deletes = f.remote.lock().unwrap().deletes.clone();
    assert_eq!(deletes.len(), 2);
    f.remote.lock().unwrap().prefix_keys = vec!["walshadow/ws-east/acme/late.parquet".into()];
    assert_eq!(
        api.stage_empty(&p, false).await,
        Err(Failure::Stop("stage_not_empty"))
    );
    assert_eq!(f.remote.lock().unwrap().deletes, deletes);
}

#[tokio::test]
async fn denied_cleanup_and_sync_requests_cannot_confirm_progress() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let p = cfg.place("finance").unwrap();
    let key = format!("{}/payload", p.prefix());
    f.remote.lock().unwrap().prefix_keys = vec![key.clone()];
    for method in [Method::GET, Method::POST] {
        f.remote.lock().unwrap().deny_stage = Some(method);
        assert_eq!(
            f.services.aws.stage_empty(&p, true).await,
            Err(Failure::Retry("stage_unavailable"))
        );
        let remote = f.remote.lock().unwrap();
        assert!(remote.deletes.is_empty());
        assert_eq!(remote.prefix_keys, std::slice::from_ref(&key));
    }
    f.remote.lock().unwrap().deny_sync = true;
    let mut job = new_job(&cfg);
    for step in [Step::Refresh, Step::AwaitSync] {
        job.step = step;
        assert_eq!(
            f.advance(&cfg, &mut job, step, 1001).await,
            Err(Failure::Retry("external_secret_unavailable"))
        );
        assert_eq!(job.step, step);
        assert_eq!(job.after, 1000);
    }
    assert_eq!(f.remote.lock().unwrap().syncs, 0);
}

#[tokio::test]
async fn metrics_tokens_rotate_without_restarting_or_changing_kubernetes_auth() {
    let dir = TempDir::new().unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    cfg.inventory.prometheus_url = f.url.clone();
    let p = cfg.place("finance").unwrap();
    let token = dir.path().join("prometheus-token");
    let client = crate::observe::prometheus_client(dir.path()).unwrap();
    for value in [None, Some("first"), Some("rotated")] {
        if let Some(value) = value {
            fs::write(&token, format!("{value}\n")).unwrap();
        }
        crate::observe::observe(&client, &p, 1000, None)
            .await
            .unwrap();
        assert_eq!(
            f.remote.lock().unwrap().metrics_authorization,
            value.map(|v| format!("Bearer {v}"))
        );
    }
    f.phase("active", 1000);
    f.remote.lock().unwrap().metrics_warning = true;
    let error = crate::observe::observe(&client, &p, 1000, Some(SAMPLE_REVISION))
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "metrics unavailable");
    fs::write(&token, "do-not-log\nsecond-line").unwrap();
    let error = crate::observe::observe(&client, &p, 1000, None)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "invalid Prometheus token");
    assert_eq!(
        fs::read_to_string(&f.services.kube.token).unwrap(),
        "service-fixture"
    );
    fs::write(dir.path().join("prometheus-ca.crt"), "").unwrap();
    assert!(crate::observe::prometheus_client(dir.path()).is_err());
}

#[tokio::test]
async fn readiness_and_a_fresh_phase_cannot_substitute_for_the_applied_row() {
    use Step::*;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    cfg.inventory.prometheus_url = f.url.clone();
    let mut job = new_job(&cfg);
    f.remote.lock().unwrap().ready = Some(1001);
    f.remote.lock().unwrap().wrong_key_path = true;
    job.step = AwaitSync;
    assert_eq!(
        f.advance(&cfg, &mut job, AwaitSync, 1002).await,
        Err(Failure::Retry("external_secret_unavailable"))
    );
    f.remote.lock().unwrap().wrong_key_path = false;
    f.remote.lock().unwrap().flat_key_layout = true;
    assert_eq!(
        f.advance(&cfg, &mut job, AwaitSync, 1002).await,
        Err(Failure::Retry("external_secret_unavailable"))
    );
    f.remote.lock().unwrap().flat_key_layout = false;
    f.advance(&cfg, &mut job, AwaitSync, 1003).await.unwrap();
    assert_eq!(job.step, Activate);
    job.state = State::Registered;
    job.registry_revision = Some(SAMPLE_REVISION.into());
    for step in [ConfirmActive, ConfirmDetached] {
        job.step = step;
        let phase = if step == ConfirmActive {
            "active"
        } else {
            "detached"
        };
        for case in [
            "absent",
            "old",
            "schema",
            "pod",
            "time",
            "zero",
            "anonymous",
        ] {
            f.phase(phase, 1600);
            {
                let mut remote = f.remote.lock().unwrap();
                let ack = remote.metrics.last_mut().unwrap();
                match case {
                    "absent" => {
                        remote.metrics.pop();
                    }
                    "old" => ack["metric"]["revision"] = json!("41:1700000000.000000"),
                    "schema" => ack["metric"]["registry_schema"] = json!("other"),
                    "pod" => ack["metric"]["pod"] = json!("other"),
                    "time" => ack["values"][0][0] = json!(1599),
                    "zero" => ack["values"][0][1] = json!("0"),
                    _ => {
                        for metric in &mut remote.metrics {
                            let labels = metric["metric"].as_object_mut().unwrap();
                            labels.remove("pod");
                            labels.remove("instance");
                        }
                    }
                }
            }
            f.advance(&cfg, &mut job, step, 1601).await.unwrap();
            assert_eq!(job.step, step, "{case}");
            assert_eq!(job.state, State::Registered);
            assert!(job.observation.is_none());
        }
    }
    f.phase("detached", 1602);
    {
        let mut remote = f.remote.lock().unwrap();
        let metric = remote.metrics.last_mut().unwrap()["metric"]
            .as_object_mut()
            .unwrap();
        let release = metric.remove("walshadow_release").unwrap();
        metric.insert("release".into(), release);
    }
    assert_eq!(
        f.advance(&cfg, &mut job, ConfirmDetached, 1603).await,
        Err(Failure::Retry("metrics_unavailable"))
    );
}

#[tokio::test]
async fn status_uses_real_sample_times_unique_phases_and_scoped_labels() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    cfg.inventory.prometheus_url = f.url.clone();
    let mut job = new_job(&cfg);
    job.step = Step::ConfirmActive;
    job.registry_revision = Some(SAMPLE_REVISION.into());
    job.state = State::Registered;
    f.phase("active", 999);
    f.advance(&cfg, &mut job, Step::ConfirmActive, 1020)
        .await
        .unwrap();
    assert!(job.observation.is_none());
    f.phase("priming", 1021);
    f.advance(&cfg, &mut job, Step::ConfirmActive, 1030)
        .await
        .unwrap();
    assert_eq!(job.state, State::Priming);
    f.phase("active", 1040);
    f.remote.lock().unwrap().metrics.insert(
        0,
        sample(
            "walshadow_tenant_info",
            1021,
            "1",
            json!({"phase":"priming","dbname":"finance"}),
        ),
    );
    f.advance(&cfg, &mut job, Step::Monitor, 1050)
        .await
        .unwrap();
    assert_eq!(job.state, State::Active);
    let status = job.view(1060);
    assert_eq!(status["observation"]["lag_bytes"], 80);
    assert_eq!(status["observation"]["backfill_copy_rows"], 64);
    assert_eq!(status["observation"]["freshness_seconds"], 2.5);
    assert_eq!(job.view(1300)["state"], "registered");
    assert!(job.view(1300)["observation"].is_null());
    for labels in [
        json!({"phase":"detached","dbname":"finance"}),
        json!({"phase":"detached","dbname":"other"}),
        json!({"phase":"detached","dbname":"finance","walshadow_release":"other"}),
        json!({"phase":"detached","dbname":"finance","destination":"clickhouse"}),
    ] {
        f.phase("active", 1060);
        f.remote
            .lock()
            .unwrap()
            .metrics
            .push(sample("walshadow_tenant_info", 1060, "1", labels));
        assert_eq!(
            f.advance(&cfg, &mut job, Step::Monitor, 1061).await,
            Err(Failure::Retry("metrics_unavailable"))
        );
    }
    f.phase("detached", 1100);
    f.remote.lock().unwrap().metrics.push(sample(
        "walshadow_tenant_detach_reason",
        1100,
        "1",
        json!({"reason":"lag"}),
    ));
    f.advance(&cfg, &mut job, Step::Monitor, 1110)
        .await
        .unwrap();
    assert_eq!(job.view(1110)["observation"]["reason"], "lag");
    assert_eq!(job.state, State::Detached);
    assert_eq!(job.step, Step::Monitor);
    job.step = Step::ConfirmActive;
    f.phase("detached", 1150);
    f.remote.lock().unwrap().metrics.push(sample(
        "walshadow_tenant_detach_reason",
        1150,
        "1",
        json!({"reason":"open"}),
    ));
    f.advance(&cfg, &mut job, Step::ConfirmActive, 1160)
        .await
        .unwrap();
    assert_eq!(job.step, Step::Detach);
    assert_eq!(job.attach_retries, 1);
    job.step = Step::ConfirmActive;
    job.state = State::Registered;
    f.phase("pending", 1200);
    f.advance(&cfg, &mut job, Step::ConfirmActive, 1201)
        .await
        .unwrap();
    assert_eq!(job.step, Step::Detach);
    job.step = Step::ConfirmActive;
    job.attach_retries = 3;
    f.advance(&cfg, &mut job, Step::ConfirmActive, 1202)
        .await
        .unwrap();
    assert_eq!(job.error.as_deref(), Some("attachment_not_observed"));
    f.phase("active", 1203);
    f.remote.lock().unwrap().metrics.push(sample(
        "walshadow_tenant_info",
        1204,
        "1",
        json!({"instance":"another","phase":"detached","dbname":"finance"}),
    ));
    assert_eq!(
        f.advance(&cfg, &mut job, Step::ConfirmActive, 1205).await,
        Err(Failure::Retry("metrics_unavailable"))
    );
}

struct Lifecycle {
    cfg: Config,
    remote: Fixture,
    db: Store,
    source: postgres::Source,
    dir: TempDir,
}

impl Lifecycle {
    async fn start() -> Self {
        let dir = TempDir::new_in("/dev/shm").unwrap();
        let mut cfg = config(dir.path());
        let remote = fixture(dir.path()).await;
        let (provisioner, pem) = key::key_pair().unwrap();
        remote.remote.lock().unwrap().provisioner = Some(provisioner);
        let (pubkey, _) = key::key_pair().unwrap();
        fs::write(dir.path().join("provisioner-user"), "FIXTURE_USER").unwrap();
        fs::write(dir.path().join("provisioner.p8"), pem).unwrap();
        cfg.inventory
            .clusters
            .get_mut("east")
            .unwrap()
            .clients
            .get_mut("finance")
            .unwrap()
            .secondary_public_key = Some(pubkey);
        cfg.validate().unwrap();
        cfg.inventory.prometheus_url = remote.url.clone();
        let source = postgres::Source::start(&mut cfg);
        let db = Store::open(&dir.path().join("api.db"), "staging").unwrap();
        Self {
            cfg,
            remote,
            db,
            source,
            dir,
        }
    }

    fn request(&self, at: i64, command: Command) -> Result<Value, Error> {
        let op = Call {
            actor: OPS,
            target: Some("acme"),
            action: "test",
            request: Ok(Request::Write(Uuid::new_v4(), command)),
        };
        self.db.call(&self.cfg, op, at).map(|(_, value)| value)
    }

    async fn step(&self, step: Step, at: i64) -> Value {
        let (mut job, _) = self
            .db
            .take(at)
            .unwrap()
            .unwrap_or_else(|| panic!("missing {step:?} at {at}"));
        if let Err(e) = self.remote.advance(&self.cfg, &mut job, step, at).await {
            job.fail(e, at);
        }
        let state = job.view(at);
        self.db.checkpoint(job, at).unwrap();
        state
    }

    async fn interrupt(&mut self, step: Step, at: i64) {
        let (mut job, _) = self.db.take(at).unwrap().unwrap();
        self.remote
            .advance(&self.cfg, &mut job, step, at)
            .await
            .unwrap();
        assert!(self.db.take(at).unwrap().is_none());
        let journal = self.dir.path().join("api.db");
        self.db = Store::open(&self.dir.path().join("other.db"), "staging").unwrap();
        self.db = Store::open(&journal, "staging").unwrap();
        let resumed = self.step(step, at).await;
        assert_eq!(resumed, job.view(at));
    }

    fn registry(&self) -> String {
        self.source
            .sql("SELECT state FROM walshadow.tenant WHERE id='acme'")
    }

    fn phase(&self, phase: &str, at: i64) {
        let revision = self.source.sql("SELECT concat(xmin, ':', extract(epoch FROM updated_at)) FROM walshadow.tenant WHERE id='acme'");
        assert!(!revision.is_empty());
        self.remote.revision(phase, at, &revision);
    }
}

#[tokio::test]
async fn interrupted_onboarding_to_offboarding() {
    use Step::*;
    let mut h = Lifecycle::start().await;
    let remote = h.remote.remote.clone();
    h.request(
        1000,
        Command::Create(Create {
            dbname: "finance".into(),
            tier: "standard".into(),
            tables: None,
        }),
    )
    .unwrap();
    let blocked = h.step(Preflight, 1000).await;
    assert_eq!(blocked["state"], "failed");
    assert_eq!(blocked["error"], "preflight_blocked");
    assert!(
        blocked["preflight"]["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["code"] == "missing_key" && f["fix"].is_string())
    );
    assert!(remote.lock().unwrap().metadata.is_none());
    assert!(h.registry().is_empty());
    h.request(
        1001,
        Command::Create(Create {
            dbname: "finance".into(),
            tier: "standard".into(),
            tables: selection().tables,
        }),
    )
    .unwrap();
    assert_eq!(h.step(Preflight, 1001).await["step"], "check_stage");
    h.step(CheckStage, 1001).await;
    h.interrupt(WriteKey, 1002).await;
    assert_eq!(remote.lock().unwrap().creates, 1);
    remote.lock().unwrap().fail_sql = Some("CREATE STAGE".into());
    assert_eq!(
        h.step(Provision, 1003).await["error"],
        "snowflake_unavailable"
    );
    assert!(h.db.take(1007).unwrap().is_none());
    assert!(h.registry().is_empty());
    h.interrupt(Provision, 1008).await;
    {
        let cloud = remote.lock().unwrap();
        let sql = cloud.sql.join("\n");
        for text in [
            "TYPE = SERVICE",
            "DEFAULT_SECONDARY_ROLES = ()",
            "AUTOCOMMIT = TRUE",
            "RSA_PUBLIC_KEY_2 = '",
            "NETWORK_POLICY = WS_STAGING_SERVICES",
            "URL = 's3://walshadow-staging-example/walshadow/ws-east/acme/'",
            "STORAGE_INTEGRATION = WS_STAGING_S3",
            "FILE_FORMAT = (TYPE = PARQUET)",
            "GRANT USAGE ON STAGE",
            "GRANT USAGE ON WAREHOUSE WS_STANDARD TO ROLE",
            "GRANT USAGE, CREATE SCHEMA ON DATABASE",
            "GRANT USAGE, CREATE TABLE, CREATE VIEW, CREATE PIPE ON SCHEMA",
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA",
        ] {
            assert!(sql.contains(text), "missing {text}");
        }
        for text in [
            "PRIVATE KEY",
            "ACCOUNTADMIN",
            "GRANT USAGE ON INTEGRATION",
            "GRANT USAGE ON STORAGE INTEGRATION",
            "OR REPLACE",
            "WS_WEST",
            "private-fixture-only",
        ] {
            assert!(!sql.contains(text), "unexpected {text}");
        }
    }
    h.interrupt(Register, 1010).await;
    assert_eq!(h.registry(), "detached");
    let secondary = h
        .cfg
        .inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .get_mut("finance")
        .unwrap()
        .secondary_public_key
        .take()
        .unwrap();
    h.cfg
        .inventory
        .clusters
        .get_mut("west")
        .unwrap()
        .clients
        .get_mut("support")
        .unwrap()
        .secondary_public_key = Some(secondary.clone());
    let reassign = |h: &Lifecycle| {
        call(
            &h.db,
            &h.cfg,
            OPS,
            "west",
            create(Uuid::new_v4(), "support", "standard"),
        )
    };
    let reserved = Err(Error(StatusCode::CONFLICT, "key_reserved"));
    assert_eq!(reassign(&h), reserved);
    let spec = h
        .source
        .sql("SELECT spec FROM walshadow.tenant")
        .parse::<toml::Table>()
        .unwrap();
    let public = remote.lock().unwrap().metadata.as_ref().unwrap()["Description"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        spec["snowflake"]["auth"]["public_key_fingerprint"].as_str(),
        Some(key::public_fingerprint(&public).unwrap().as_str())
    );
    h.phase("detached", 1011);
    assert_eq!(h.step(ConfirmDetached, 1011).await["step"], "refresh");
    h.step(Refresh, 1011).await;
    assert_eq!(remote.lock().unwrap().syncs, 1);
    remote.lock().unwrap().ready = Some(1010);
    assert_eq!(h.step(AwaitSync, 1011).await["step"], "await_sync");
    remote.lock().unwrap().ready = Some(1012);
    assert_eq!(h.step(AwaitSync, 1021).await["next_attempt"], 1141);
    assert!(h.db.take(1140).unwrap().is_none());
    assert_eq!(h.registry(), "detached");
    h.interrupt(Activate, 1141).await;
    assert_eq!(h.registry(), "active");
    h.phase("priming", 1142);
    assert_eq!(h.step(ConfirmActive, 1150).await["state"], "priming");
    h.phase("active", 1160);
    assert_eq!(h.step(Monitor, 1165).await["state"], "active");

    h.request(
        1166,
        Command::Update(super::Update {
            tier: None,
            tables: Some(vec![Table {
                schema: "public".into(),
                name: "missing_key".into(),
            }]),
        }),
    )
    .unwrap();
    assert_eq!(h.step(Preflight, 1166).await["error"], "preflight_blocked");
    let update = h
        .request(
            1167,
            Command::Update(super::Update {
                tier: Some("large".into()),
                tables: None,
            }),
        )
        .unwrap();
    assert_eq!(update["selection"]["tables"][0]["name"], "orders");
    h.step(Preflight, 1167).await;
    h.step(GrantTier, 1168).await;
    assert!(
        h.source
            .sql("SELECT spec FROM walshadow.tenant")
            .contains("WS_STANDARD")
    );
    h.interrupt(Update, 1169).await;
    assert!(
        h.source
            .sql("SELECT spec FROM walshadow.tenant")
            .contains("WS_LARGE")
    );
    assert!(
        !remote
            .lock()
            .unwrap()
            .sql
            .iter()
            .any(|s| s.starts_with("REVOKE"))
    );
    h.remote.phase("active", 1170);
    assert_eq!(h.step(RevokeTier, 1171).await["step"], "revoke_tier");
    h.phase("active", 1198);
    h.step(RevokeTier, 1199).await;
    assert!(
        remote
            .lock()
            .unwrap()
            .sql
            .iter()
            .any(|s| s.starts_with("REVOKE USAGE ON WAREHOUSE WS_STANDARD FROM ROLE"))
    );
    h.request(1200, Command::Detach).unwrap();
    h.step(Detach, 1200).await;
    assert_eq!(h.registry(), "detached");
    h.phase("detached", 1201);
    assert_eq!(h.step(ConfirmDetached, 1201).await["state"], "detached");
    assert_eq!(h.request(1202, Command::Attach).unwrap()["resync"], true);
    h.step(Preflight, 1202).await;
    h.step(Detach, 1202).await;
    h.phase("detached", 1203);
    h.step(ConfirmDetached, 1203).await;
    h.step(Refresh, 1213).await;
    remote.lock().unwrap().ready = Some(1214);
    h.step(AwaitSync, 1214).await;
    h.step(Activate, 1334).await;
    h.phase("active", 1335);
    assert_eq!(h.step(ConfirmActive, 1336).await["state"], "active");

    h.request(1340, Command::Offboard).unwrap();
    h.step(Detach, 1340).await;
    h.phase("detached", 1339);
    assert_eq!(
        h.step(ConfirmDetached, 1341).await["step"],
        "confirm_detached"
    );
    h.phase("active", 1352);
    assert_eq!(
        h.step(ConfirmDetached, 1356).await["step"],
        "confirm_detached"
    );
    assert_eq!(h.registry(), "detached");
    h.phase("detached", 1360);
    h.step(ConfirmDetached, 1371).await;
    h.interrupt(Remove, 1371).await;
    assert!(h.registry().is_empty());
    h.source.sql(
        "INSERT INTO walshadow.tenant(id,dbname,spec,state) VALUES ('acme','finance','','active')",
    );
    assert_eq!(h.step(Drop, 1372).await["error"], "registry_conflict");
    assert!(remote.lock().unwrap().dropped.is_empty());
    h.source.sql("DELETE FROM walshadow.tenant WHERE id='acme'");
    h.request(1373, Command::Retry).unwrap();
    remote.lock().unwrap().foreign = Some("ROLE".into());
    assert_eq!(
        h.step(Drop, 1373).await["error"],
        "snowflake_ownership_or_config_conflict"
    );
    assert!(remote.lock().unwrap().dropped.is_empty());
    remote.lock().unwrap().foreign = None;
    remote.lock().unwrap().fail_sql = Some("DROP DATABASE".into());
    h.request(1374, Command::Retry).unwrap();
    assert_eq!(h.step(Drop, 1374).await["error"], "snowflake_unavailable");
    assert_eq!(remote.lock().unwrap().dropped.len(), 1);
    h.interrupt(Drop, 1379).await;
    let p = h.cfg.place("finance").unwrap();
    assert_eq!(
        remote.lock().unwrap().dropped,
        vec![p.object("USER"), p.object("DB"), p.object("ROLE")]
    );
    assert!(!remote.lock().unwrap().scheduled);
    remote.lock().unwrap().prefix_keys = vec!["walshadow/ws-east/acme/batch.parquet".into()];
    remote.lock().unwrap().next_keys = vec!["walshadow/ws-east/acme/second.parquet".into()];
    assert_eq!(h.step(EmptyStage, 1380).await["step"], "delete_key");
    let deletes = remote.lock().unwrap().deletes.clone();
    assert_eq!(deletes.len(), 2);
    h.interrupt(DeleteKey, 1382).await;
    assert!(remote.lock().unwrap().scheduled);
    assert_eq!(h.step(AwaitDeletion, 4982).await["state"], "offboarding");
    remote.lock().unwrap().metadata = None;
    assert_eq!(h.step(AwaitDeletion, 8582).await["step"], "await_purge");
    assert_eq!(h.step(AwaitPurge, 8582).await["state"], "offboarding");
    remote.lock().unwrap().ready = Some(8583);
    assert_eq!(h.step(AwaitPurge, 8592).await["step"], "retire");
    assert!(h.db.take(8711).unwrap().is_none());
    remote.lock().unwrap().prefix_keys = vec!["walshadow/ws-east/acme/late.parquet".into()];
    assert_eq!(h.step(Retire, 8712).await["error"], "stage_not_empty");
    assert_eq!(remote.lock().unwrap().deletes, deletes);
    remote.lock().unwrap().prefix_keys.clear();
    let recreated = remote.lock().unwrap().dropped.remove(0);
    h.request(8713, Command::Retry).unwrap();
    assert_eq!(
        h.step(Retire, 8713).await["error"],
        "snowflake_user_still_present"
    );
    assert_eq!(reassign(&h), reserved);
    remote.lock().unwrap().dropped.push(recreated);
    h.request(8714, Command::Retry).unwrap();
    let retired = h.step(Retire, 8714).await;
    assert_eq!(retired["state"], "offboarded");
    assert_eq!(retired["volume_cleanup_required"], true);
    assert!(h.request(8714, Command::Attach).is_err());
    assert!(h.db.take(9000).unwrap().is_none());
    assert_eq!(reassign(&h).unwrap()["step"], "preflight");
    let db = rusqlite::Connection::open(h.dir.path().join("api.db")).unwrap();
    let journal: String = db
        .query_row(
            "SELECT body || (SELECT group_concat(details) FROM audit) FROM jobs WHERE id='acme'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!journal.contains(&secondary));
    assert!(journal.contains(&key::public_fingerprint(&secondary).unwrap()));
    for secret in [
        "PRIVATE KEY",
        "private-fixture-only",
        "provider-error-private",
        "Bearer ",
        "service-fixture",
    ] {
        assert!(!journal.contains(secret));
        assert!(!retired.to_string().contains(secret));
    }
}

#[tokio::test]
async fn https_runs_audited_worker_without_a_pod_or_cloud() {
    use std::time::Duration;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let source = postgres::Source::start(&mut cfg);
    let f = fixture(dir.path()).await;
    let cert = dir.path().join("tls.crt");
    let output = std::process::Command::new("openssl")
        .env_clear()
        .current_dir(dir.path())
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
            "tls.key",
            "-out",
            "tls.crt",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    fs::copy(cert, dir.path().join("prometheus-ca.crt")).unwrap();
    let client = crate::observe::prometheus_client(dir.path()).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let path = dir.path().join("api.db");
    let app = Arc::new(App {
        config: cfg,
        services: f.services,
        store: Store::open(&path, "staging").unwrap(),
    });
    let task = tokio::spawn(crate::serve(listener, app));
    let health = client.get(format!("{url}/healthz")).send().await.unwrap();
    assert_eq!(health.status(), StatusCode::NO_CONTENT);
    let key = Uuid::new_v4().to_string();
    let op = client
        .post(format!("{url}/tenants"))
        .bearer_auth("product-fixture")
        .header("idempotency-key", &key)
        .json(&json!({"dbname":"finance","tier":"standard"}))
        .send()
        .await
        .unwrap();
    assert_eq!(op.status(), StatusCode::ACCEPTED);
    assert_eq!(op.headers()["cache-control"], "no-store");
    let first: Value = op.json().await.unwrap();
    let blocked = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let res: Value = client
                .get(format!("{url}/tenants/acme"))
                .bearer_auth("product-fixture")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if res["state"] == "failed" {
                break res;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(first["state"], "provisioning");
    assert_eq!(blocked["error"], "preflight_blocked");
    let response = client.get(format!("{url}/metrics")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let metrics = response.text().await.unwrap();
    assert!(metrics.contains("walshadow_tenant_api_failed 1"));
    assert!(!metrics.contains("finance"));
    assert!(f.remote.lock().unwrap().metadata.is_none());
    let rows = source.sql("SELECT count(*) FROM walshadow.tenant");
    assert_eq!(rows, "0");
    let db = rusqlite::Connection::open(path).unwrap();
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM audit WHERE tenant='acme' AND actor=?
         AND result IN ('accepted','started','preflight_blocked')",
            [PRODUCT],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 3);
    let deny = client
        .get(format!("{url}/tenants/west"))
        .bearer_auth("product-fixture")
        .send()
        .await
        .unwrap();
    assert_eq!(deny.status(), StatusCode::FORBIDDEN);
    println!("HTTPS loopback + PostgreSQL fixture, no external services");
    println!(
        "POST /tenants                        202 {}",
        first["state"]
    );
    println!(
        "GET  /tenants/acme                   200 {} ({})",
        blocked["state"], blocked["error"]
    );
    println!(
        "GET  /tenants/west                   {} (outside caller scope)",
        deny.status()
    );
    println!(
        "Preflight blocker                    {}",
        blocked["preflight"]["findings"][0]["code"]
    );
    println!("Registry rows                        {rows}");
    println!(
        "Key writes                           {}",
        f.remote.lock().unwrap().creates
    );
    println!("Audit events (accepted/start/result) {count}");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn provisioner_rejects_wrong_user_key_stage_and_tier_owner() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let (other, pem) = key::key_pair().unwrap();
    let mut job = new_job(&cfg);
    let p = cfg.place("finance").unwrap();
    job.step = Step::WriteKey;
    f.advance(&cfg, &mut job, Step::WriteKey, 1000)
        .await
        .unwrap();
    let public = job.public_key.clone().unwrap();
    let user = dir.path().join("provisioner-user");
    fs::write(&user, p.object("USER")).unwrap();
    assert_eq!(
        f.services
            .advance(&p, &mut job, &[], 1001, snowflake::connect)
            .await,
        Err(Failure::Stop("invalid_provisioner"))
    );
    assert_eq!(job.step, Step::Provision);
    assert!(f.remote.lock().unwrap().sql.is_empty());
    fs::write(dir.path().join("provisioner.p8"), pem).unwrap();
    assert!(snowflake::connect(&p, &job).is_err());
    fs::write(&user, "FIXTURE_USER").unwrap();
    let mut sql = snowflake::connect(&p, &job).unwrap();
    sql.endpoint = format!("{}/api/v2/statements", f.url);
    f.remote.lock().unwrap().provisioner = Some(other.clone());
    f.remote.lock().unwrap().async_statement = true;
    sql.run("SELECT 1").await.unwrap();
    f.remote.lock().unwrap().incomplete_statement = true;
    assert!(matches!(
        sql.run("SELECT 1").await,
        Err(Failure::Retry("snowflake_unavailable"))
    ));
    f.remote.lock().unwrap().incomplete_statement = false;
    let conflict = Err(Failure::Stop("snowflake_ownership_or_config_conflict"));
    assert_eq!(
        snowflake::provision(&sql, &p, &job, "invalid").await,
        conflict
    );
    assert_eq!(snowflake::provision(&sql, &p, &job, &other).await, conflict);
    let missing = p.object("DB");
    f.remote.lock().unwrap().dropped.push(missing);
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    f.remote.lock().unwrap().dropped.clear();
    f.remote.lock().unwrap().wrong_type = true;
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    f.remote.lock().unwrap().wrong_type = false;
    f.remote.lock().unwrap().wrong_key = true;
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    f.remote.lock().unwrap().wrong_key = false;
    f.remote.lock().unwrap().unexpected_key = true;
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    f.remote.lock().unwrap().unexpected_key = false;
    f.remote.lock().unwrap().wrong_network_policy = true;
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    f.remote.lock().unwrap().wrong_network_policy = false;
    f.remote.lock().unwrap().ignore_drop = true;
    assert_eq!(
        snowflake::drop_objects(&sql, &p, &job).await,
        Err(Failure::Retry("snowflake_unavailable"))
    );
    f.remote.lock().unwrap().ignore_drop = false;
    f.remote.lock().unwrap().wrong_stage = true;
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    assert!(
        !f.remote
            .lock()
            .unwrap()
            .sql
            .iter()
            .any(|s| s.starts_with("GRANT"))
    );
    f.remote.lock().unwrap().wrong_stage = false;
    let mut two_tables = selection();
    two_tables.tables.as_mut().unwrap().push(Table {
        schema: "public".into(),
        name: "payments".into(),
    });
    job.plan = p.plan(two_tables, None).unwrap();
    snowflake::provision(&sql, &p, &job, &public).await.unwrap();
    assert_eq!(
        f.remote
            .lock()
            .unwrap()
            .sql
            .iter()
            .filter(|s| s.starts_with("CREATE SCHEMA") && s.contains(".\"public\""))
            .count(),
        1
    );
    job.plan = p
        .plan(
            Selection {
                tier: "standard".into(),
                tables: None,
            },
            None,
        )
        .unwrap();
    snowflake::provision(&sql, &p, &job, &public).await.unwrap();
    job.applied = Some(job.plan.clone());
    snowflake::tier(&sql, &p, &job, false).await.unwrap();
    job.plan = p
        .plan(
            Selection {
                tier: "large".into(),
                tables: None,
            },
            None,
        )
        .unwrap();
    f.remote.lock().unwrap().foreign = Some("USER".into());
    assert_eq!(snowflake::tier(&sql, &p, &job, false).await, conflict);
    f.remote.lock().unwrap().foreign = None;
    f.remote.lock().unwrap().dropped.push(p.object("ROLE"));
    assert_eq!(snowflake::tier(&sql, &p, &job, false).await, conflict);
    f.remote.lock().unwrap().dropped.clear();
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .get_mut("finance")
        .unwrap()
        .secondary_public_key = Some(public.clone());
    let p = cfg.place("finance").unwrap();
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    job.secondary_fingerprint = p.client.secondary_fingerprint();
    assert_eq!(
        snowflake::provision(&sql, &p, &job, &public).await,
        conflict
    );
    assert_eq!(snowflake::provision(&sql, &p, &job, &other).await, conflict);
}

#[tokio::test]
async fn priming_is_never_retried_as_a_missing_key() {
    use Step::*;
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    cfg.inventory.prometheus_url = f.url.clone();
    let mut job = new_job(&cfg);
    job.step = ConfirmActive;
    job.registry_revision = Some(SAMPLE_REVISION.into());
    job.state = State::Registered;
    f.phase("detached", 1001);
    f.advance(&cfg, &mut job, ConfirmActive, 1010)
        .await
        .unwrap();
    assert_eq!(job.step, ConfirmActive);
    f.phase("pending", 1040);
    f.advance(&cfg, &mut job, ConfirmActive, 1041)
        .await
        .unwrap();
    assert_eq!(job.step, ConfirmActive);
    assert_eq!(job.state, State::Registered);
    f.phase("priming", 1060);
    f.remote.lock().unwrap().metrics.push(sample(
        "walshadow_tenant_info",
        1045,
        "1",
        json!({"phase":"pending","dbname":"finance"}),
    ));
    f.advance(&cfg, &mut job, ConfirmActive, 1061)
        .await
        .unwrap();
    assert_eq!(job.state, State::Priming);
    let info = |time, value| {
        sample(
            "walshadow_tenant_info",
            time,
            value,
            json!({"phase":"detached","dbname":"finance"}),
        )
    };
    let mut empty = info(1200, "1");
    empty["values"] = json!([]);
    f.remote.lock().unwrap().metrics = vec![
        empty,
        info(1100, "1"),
        info(1201, "1"),
        info(1190, "NaN"),
        info(1195, "-1"),
        info(1200, "0"),
    ];
    f.advance(&cfg, &mut job, Monitor, 1200).await.unwrap();
    assert!(job.observation.is_none());
    assert_eq!(job.state, State::Registered);
    f.phase("pending", 1220);
    f.advance(&cfg, &mut job, Monitor, 1221).await.unwrap();
    assert_eq!(job.step, Monitor);
    f.phase("detached", 1240);
    f.advance(&cfg, &mut job, Monitor, 1241).await.unwrap();
    assert_eq!(job.error.as_deref(), Some("unexpected_detach"));
    assert_eq!(job.attach_retries, 0);

    let mut job = new_job(&cfg);
    job.step = ConfirmActive;
    job.registry_revision = Some(SAMPLE_REVISION.into());
    f.remote.lock().unwrap().metrics.push(sample(
        "walshadow_tenant_detach_reason",
        1240,
        "1",
        json!({"reason":"lag"}),
    ));
    f.advance(&cfg, &mut job, ConfirmActive, 1241)
        .await
        .unwrap();
    assert_eq!(job.step, Monitor);
    assert_eq!(job.attach_retries, 0);
}

#[tokio::test]
async fn workers_commit_success_before_claiming_the_next_step() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let config = config(dir.path());
    let f = fixture(dir.path()).await;
    let path = dir.path().join("api.db");
    let store = Store::open(&path, "staging").unwrap();
    call(
        &store,
        &config,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    let (mut job, _) = store.take(1000).unwrap().unwrap();
    job.step = Step::CheckStage;
    store.checkpoint(job, 1001).unwrap();
    let app = App {
        config,
        services: f.services,
        store,
    };
    let con = rusqlite::Connection::open(path).unwrap();
    con.execute_batch(
        "CREATE TRIGGER stop_next_claim BEFORE INSERT ON audit
         WHEN NEW.result = 'started' AND json_extract(NEW.details, '$.step') = 'write_key'
         BEGIN SELECT raise(ABORT, 'unavailable'); END;",
    )
    .unwrap();
    let failure = tokio::time::timeout(std::time::Duration::from_secs(5), crate::work(&app))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(failure.to_string(), "journal unavailable");
    let view = call(&app.store, &app.config, OPS, "acme", Request::Get).unwrap();
    assert_eq!(view["step"], "write_key");
    assert!(view["error"].is_null());
    assert_eq!(f.remote.lock().unwrap().secret_requests, 0);
}

#[tokio::test]
async fn workers_stop_on_audit_failure_and_never_follow_an_unapproved_move() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let path = dir.path().join("api.db");
    let db = Store::open(&path, "staging").unwrap();
    call(
        &db,
        &cfg,
        PRODUCT,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    cfg.inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .remove("finance");
    let app = App {
        config: cfg,
        services: f.services,
        store: db,
    };
    let con = rusqlite::Connection::open(path).unwrap();
    con.execute_batch("CREATE TRIGGER stop_checkpoint BEFORE INSERT ON audit WHEN NEW.result = 'placement_changed'
        BEGIN SELECT raise(ABORT, 'unavailable'); END;").unwrap();
    let failed = tokio::time::timeout(std::time::Duration::from_secs(2), crate::work(&app))
        .await
        .unwrap();
    assert_eq!(failed.unwrap_err().to_string(), "journal unavailable");
    let busy: i64 = con
        .query_row("SELECT busy FROM jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 1);
    con.execute_batch("DROP TABLE jobs").unwrap();
    assert_eq!(
        crate::work(&app).await.unwrap_err().to_string(),
        "journal unavailable"
    );
    assert_eq!(f.remote.lock().unwrap().creates, 0);
}

#[tokio::test]
async fn recreated_primary_only_user_keeps_its_key_reserved_until_absent() {
    use Step::*;
    let mut h = Lifecycle::start().await;
    h.cfg
        .inventory
        .clusters
        .get_mut("east")
        .unwrap()
        .clients
        .get_mut("finance")
        .unwrap()
        .secondary_public_key = None;
    call(
        &h.db,
        &h.cfg,
        OPS,
        "acme",
        create(Uuid::new_v4(), "finance", "standard"),
    )
    .unwrap();
    let (mut job, _) = h.db.take(1000).unwrap().unwrap();
    assert!(job.secondary_fingerprint.is_none());
    job.step = WriteKey;
    h.remote
        .advance(&h.cfg, &mut job, WriteKey, 1001)
        .await
        .unwrap();
    let public = job.public_key.clone().unwrap();
    job.fail(Failure::Stop("interrupted"), 1002);
    h.db.checkpoint(job, 1002).unwrap();
    h.request(1003, Command::Offboard).unwrap();
    assert_eq!(h.step(Drop, 1003).await["step"], "delete_key");
    assert_eq!(h.step(DeleteKey, 1004).await["step"], "await_deletion");
    let remote = h.remote.remote.clone();
    let user = remote.lock().unwrap().dropped.remove(0);
    remote.lock().unwrap().metadata = None;
    assert_eq!(h.step(AwaitDeletion, 605804).await["step"], "await_purge");
    remote.lock().unwrap().ready = Some(605805);
    assert_eq!(h.step(AwaitPurge, 605805).await["step"], "retire");
    let blocked = h.step(Retire, 605925).await;
    assert_eq!(blocked["error"], "snowflake_user_still_present");
    assert_eq!(blocked["state"], "failed");
    h.cfg
        .inventory
        .clusters
        .get_mut("west")
        .unwrap()
        .clients
        .get_mut("support")
        .unwrap()
        .secondary_public_key = Some(public);
    let reassign = || {
        call(
            &h.db,
            &h.cfg,
            OPS,
            "west",
            create(Uuid::new_v4(), "support", "standard"),
        )
    };
    assert_eq!(reassign(), Err(Error(StatusCode::CONFLICT, "key_reserved")));
    remote.lock().unwrap().dropped.push(user);
    h.request(605926, Command::Retry).unwrap();
    assert_eq!(h.step(Retire, 605926).await["state"], "offboarded");
    assert_eq!(reassign().unwrap()["step"], "preflight");
}

#[tokio::test]
async fn failed_initial_provision_only_retires_resources_it_can_own() {
    use crate::config::Action;
    use Step::*;
    let h = Lifecycle::start().await;
    let mut job = new_job(&h.cfg);
    let p = h.cfg.place("finance").unwrap();
    job.step = WriteKey;
    h.remote
        .advance(&h.cfg, &mut job, WriteKey, 1000)
        .await
        .unwrap();
    job.fail(Failure::Stop("interrupted"), 1001);
    job.request(&p, OPS, &Command::Offboard, 1002).unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Drop, 1002)
        .await
        .unwrap();
    assert_eq!(job.step, DeleteKey);
    assert!(h.remote.remote.lock().unwrap().deletes.is_empty());
    assert!(h.registry().is_empty());
    job.step = AwaitPurge;
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, AwaitPurge, 1700).await,
        Err(Failure::Stop("external_secret_not_ready"))
    );
    job.step = Idle;
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, Idle, 1701).await,
        Err(Failure::Stop("invalid_transition"))
    );
    job.step = Preflight;
    assert_eq!(job.action, Action::Offboard);
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, Preflight, 1702).await,
        Err(Failure::Stop("invalid_transition"))
    );
    job.binding.clear();
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, Preflight, 1703).await,
        Err(Failure::Stop("placement_changed"))
    );
}

#[tokio::test]
async fn detached_updates_leave_registry_state_and_keys_alone() {
    use Step::*;
    let h = Lifecycle::start().await;
    let mut job = new_job(&h.cfg);
    job.step = Register;
    h.remote
        .advance(&h.cfg, &mut job, Register, 1000)
        .await
        .unwrap();
    let p = h.cfg.place("finance").unwrap();
    job.step = Idle;
    job.detached = true;
    job.state = State::Detached;
    job.request(
        &p,
        OPS,
        &Command::Update(super::Update {
            tier: Some("standard".into()),
            tables: selection().tables,
        }),
        1001,
    )
    .unwrap();
    for (step, at) in [
        (Preflight, 1001),
        (GrantTier, 1002),
        (Update, 1003),
        (RevokeTier, 1033),
    ] {
        if step == RevokeTier {
            h.phase("detached", at - 1);
        }
        h.remote.advance(&h.cfg, &mut job, step, at).await.unwrap();
    }
    assert_eq!(job.step, Idle);
    assert_eq!(job.state, State::Detached);
    assert_eq!(h.registry(), "detached");
    let remote = h.remote.remote.lock().unwrap();
    assert_eq!(remote.creates, 0);
    assert!(remote.sql.is_empty());
    assert_eq!(remote.syncs, 0);
}

#[tokio::test]
async fn revoked_grants_stop_queued_writes_before_calling_aws() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let mut job = new_job(&cfg);
    job.step = Step::WriteKey;
    job.actor = PRODUCT.into();
    cfg.inventory
        .callers
        .get_mut(PRODUCT)
        .unwrap()
        .tiers
        .clear();
    assert_eq!(
        f.advance(&cfg, &mut job, Step::WriteKey, 1000).await,
        Err(Failure::Stop("access_revoked"))
    );
    assert!(f.remote.lock().unwrap().metadata.is_none());
    job.fail(Failure::Stop("access_revoked"), 1000);
    job.request(&cfg.place("finance").unwrap(), OPS, &Command::Retry, 1001)
        .unwrap();
    f.advance(&cfg, &mut job, Step::WriteKey, 1001)
        .await
        .unwrap();
    assert_eq!(f.remote.lock().unwrap().creates, 1);
}

#[tokio::test]
async fn delayed_reload_and_fresh_obsolete_detach_cannot_destroy_resources() {
    use Step::*;
    let h = Lifecycle::start().await;
    let mut job = new_job(&h.cfg);
    let p = h.cfg.place("finance").unwrap();
    job.step = WriteKey;
    for step in [WriteKey, Provision, Register] {
        h.remote
            .advance(&h.cfg, &mut job, step, 1000)
            .await
            .unwrap();
    }
    let old_detached = job.registry_revision.clone().unwrap();
    h.phase("detached", 1001);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 1001)
        .await
        .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Refresh, 1001)
        .await
        .unwrap();
    h.remote.remote.lock().unwrap().ready = Some(1002);
    h.remote
        .advance(&h.cfg, &mut job, AwaitSync, 1002)
        .await
        .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Activate, 1122)
        .await
        .unwrap();
    let old_active = job.registry_revision.clone().unwrap();
    h.phase("active", 1123);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmActive, 1123)
        .await
        .unwrap();
    job.request(
        &p,
        OPS,
        &Command::Update(super::Update {
            tier: Some("large".into()),
            tables: None,
        }),
        1124,
    )
    .unwrap();
    for step in [Preflight, GrantTier, Update] {
        h.remote
            .advance(&h.cfg, &mut job, step, 1124)
            .await
            .unwrap();
    }
    for (at, phase) in [(1185, "active"), (1280, "priming"), (1800, "pending")] {
        h.remote.revision(phase, at, &old_active);
        h.remote
            .advance(&h.cfg, &mut job, RevokeTier, at)
            .await
            .unwrap();
        assert_eq!(job.step, RevokeTier);
        assert_eq!(job.view(at)["applied_selection"]["tier"], "standard");
    }
    h.phase("active", 1900);
    h.remote.remote.lock().unwrap().metrics.pop();
    h.remote
        .advance(&h.cfg, &mut job, RevokeTier, 1900)
        .await
        .unwrap();
    assert_eq!(job.step, RevokeTier);
    h.phase("active", 2000);
    h.source.sql("UPDATE walshadow.tenant SET spec=spec");
    let conflict = Failure::Stop("registry_conflict");
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, RevokeTier, 2000).await,
        Err(conflict)
    );
    assert!(
        !h.remote
            .remote
            .lock()
            .unwrap()
            .sql
            .iter()
            .any(|s| s.starts_with("REVOKE"))
    );
    job.fail(conflict, 2000);
    job.request(&p, OPS, &Command::Offboard, 2001).unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Detach, 2001)
        .await
        .unwrap();
    h.remote.revision("detached", 2500, &old_detached);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 2500)
        .await
        .unwrap();
    assert_eq!(job.step, ConfirmDetached);
    assert_eq!(h.registry(), "detached");
    h.phase("detached", 2550);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 2550)
        .await
        .unwrap();
    h.source.sql("UPDATE walshadow.tenant SET state=state");
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, Remove, 2551).await,
        Err(conflict)
    );
    assert_eq!(h.registry(), "detached");
    let cloud = h.remote.remote.lock().unwrap();
    assert!(cloud.dropped.is_empty() && cloud.deletes.is_empty() && !cloud.scheduled);
}

#[tokio::test]
async fn uncheckpointed_registration_needs_a_new_detach_acknowledgment() {
    use Step::*;
    let h = Lifecycle::start().await;
    let mut job = new_job(&h.cfg);
    job.step = Register;
    let mut committed = job.clone();
    h.remote
        .advance(&h.cfg, &mut committed, Register, 1000)
        .await
        .unwrap();
    job.fail(Failure::Stop("interrupted"), 1001);
    job.request(
        &h.cfg.place("finance").unwrap(),
        OPS,
        &Command::Offboard,
        1002,
    )
    .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Remove, 1002)
        .await
        .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Detach, 1003)
        .await
        .unwrap();
    assert_ne!(job.registry_revision, committed.registry_revision);
    h.remote.revision(
        "detached",
        1010,
        committed.registry_revision.as_deref().unwrap(),
    );
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 1010)
        .await
        .unwrap();
    assert_eq!(job.step, ConfirmDetached);
    assert_eq!(h.registry(), "detached");
    h.phase("detached", 1025);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 1025)
        .await
        .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Remove, 1026)
        .await
        .unwrap();
    assert_eq!(job.step, Drop);
    assert!(h.registry().is_empty());
}

#[tokio::test]
async fn expired_detach_confirmation_and_a_lost_removal_checkpoint_are_distinct() {
    use crate::config::Action;
    use crate::registry::{self, Change};
    use Step::*;
    let h = Lifecycle::start().await;
    let mut job = new_job(&h.cfg);
    job.step = Register;
    h.remote
        .advance(&h.cfg, &mut job, Register, 1000)
        .await
        .unwrap();
    job.action = Action::Offboard;
    job.state = State::Offboarding;
    job.step = ConfirmDetached;
    h.phase("detached", 1001);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 1002)
        .await
        .unwrap();
    let mut expired = job.clone();
    h.remote
        .advance(&h.cfg, &mut job, Remove, 1200)
        .await
        .unwrap();
    assert_eq!(job.step, ConfirmDetached);
    assert_eq!(h.registry(), "detached");
    h.phase("detached", 1201);
    h.remote
        .advance(&h.cfg, &mut job, ConfirmDetached, 1202)
        .await
        .unwrap();
    h.remote
        .advance(&h.cfg, &mut job, Remove, 1203)
        .await
        .unwrap();
    assert!(h.registry().is_empty());
    assert_eq!(job.step, Drop);
    let source = h.cfg.credentials.join("east-registry.json");
    let credential = fs::read(&source).unwrap();
    fs::remove_file(&source).unwrap();
    assert_eq!(
        h.remote.advance(&h.cfg, &mut expired, Remove, 1300).await,
        Err(Failure::Retry("source_unavailable"))
    );
    fs::write(source, credential).unwrap();
    h.remote
        .advance(&h.cfg, &mut expired, Remove, 1301)
        .await
        .unwrap();
    assert_eq!(expired.step, Drop);
    let p = h.cfg.place("finance").unwrap();
    h.remote
        .services
        .aws
        .create_key(&p, job.owner)
        .await
        .unwrap();
    job.step = Retire;
    assert_eq!(
        h.remote.advance(&h.cfg, &mut job, Retire, 1302).await,
        Err(Failure::Stop("secret_conflict"))
    );
    assert!(!h.remote.remote.lock().unwrap().scheduled);
    job.applied = None;
    h.remote.remote.lock().unwrap().metadata = None;
    h.remote
        .advance(&h.cfg, &mut job, Retire, 1303)
        .await
        .unwrap();
    assert_eq!(job.state, State::Offboarded);
    registry::change(&p, &job, Change::VerifyAbsent, &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn queued_provisioning_cannot_follow_a_reassigned_warehouse() {
    let dir = TempDir::new_in("/dev/shm").unwrap();
    let mut cfg = config(dir.path());
    let f = fixture(dir.path()).await;
    let mut job = new_job(&cfg);
    job.step = Step::WriteKey;
    *cfg.shared.snowflake.warehouses.get_mut("standard").unwrap() = "ANOTHER_WH".into();
    cfg.validate().unwrap();
    assert_eq!(
        f.advance(&cfg, &mut job, Step::WriteKey, 1000).await,
        Err(Failure::Stop("selection_changed"))
    );
    assert_eq!(f.remote.lock().unwrap().creates, 0);
}
