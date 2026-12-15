use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::{Result, ensure};
use aws_lc_rs::encoding::{AsDer, PublicKeyX509Der};
use aws_lc_rs::signature::{KeyPair, RsaKeyPair};
use base64::{Engine, engine::general_purpose::STANDARD};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::config::{Placement, identifier};
use crate::key::{fingerprint, public_fingerprint, validate_public_key};
use crate::model::{Failure, Job};

const CONFLICT: Failure = Failure::Stop("snowflake_ownership_or_config_conflict");
const UNAVAILABLE: Failure = Failure::Retry("snowflake_unavailable");

pub struct Session {
    http: Client,
    pub endpoint: String,
    token: String,
    provisioner_key: String,
    role: String,
    tag: String,
    step: crate::model::Step,
}

#[derive(Deserialize)]
pub struct SqlResult {
    #[serde(rename = "resultSetMetaData")]
    metadata: Metadata,
    #[serde(rename = "data")]
    rows: Vec<Vec<Option<String>>>,
}

#[derive(Deserialize)]
struct Metadata {
    #[serde(rename = "rowType")]
    columns: Vec<Column>,
    #[serde(rename = "numRows")]
    count: usize,
}

#[derive(Deserialize)]
struct Column {
    name: String,
}

pub fn connect(p: &Placement<'_>, job: &Job) -> Result<Session> {
    let sf = &p.cfg.shared.snowflake;
    let user = std::fs::read_to_string(p.cfg.credentials.join("provisioner-user"))?;
    ensure!(
        identifier(user.trim()) && user.trim() != p.object("USER"),
        "invalid user"
    );
    let pem = std::fs::read(p.cfg.credentials.join("provisioner.p8"))?;
    let key = EncodingKey::from_rsa_pem(&pem)?;
    let pair = RsaKeyPair::from_der(key.inner())?;
    let der = AsDer::<PublicKeyX509Der>::as_der(pair.public_key())?;
    let fp = fingerprint(der.as_ref());
    let subject = format!("{}.{}", sf.account_id(), user.trim());
    let now = chrono::Utc::now().timestamp();
    let claims = json!({"iss":format!("{subject}.{fp}"),"sub":subject,"iat":now,"exp":now+600});
    Ok(Session {
        http: Client::builder()
            .timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("walshadow-tenant-api/0.1")
            .build()?,
        endpoint: format!("{}api/v2/statements", sf.url()),
        token: encode(&Header::new(Algorithm::RS256), &claims, &key)?,
        provisioner_key: STANDARD.encode(der.as_ref()),
        role: sf.provisioner_role.clone(),
        step: job.step,
        tag: json!({"tenant":job.id,"kind":"provision","operation":job.action}).to_string(),
    })
}

fn statement_failure(
    step: crate::model::Step,
    sql: &str,
    status: StatusCode,
    error: &serde_json::Value,
) -> serde_json::Value {
    let code = error["code"]
        .as_str()
        .filter(|s| s.len() == 6 && s.bytes().all(|v| v.is_ascii_digit()));
    let reason = error["message"].as_str().unwrap_or_default();
    let message = [
        "SQL compilation error",
        "SQL access control error",
        "Insufficient privileges",
        "JWT token is invalid",
        "SQL execution error",
    ]
    .into_iter()
    .find(|prefix| reason.starts_with(prefix))
    .unwrap_or("statement failed");
    let statement = [
        "CREATE USER",
        "CREATE DATABASE",
        "CREATE ROLE",
        "CREATE SCHEMA",
        "CREATE STAGE",
        "SHOW USERS",
        "SHOW DATABASES",
        "SHOW ROLES",
        "SHOW STAGES",
        "SHOW PARAMETERS",
        "DESC USER",
        "DESC STAGE",
        "GRANT USAGE ON WAREHOUSE",
        "GRANT USAGE ON STAGE",
        "GRANT USAGE, CREATE SCHEMA",
        "GRANT USAGE, CREATE TABLE",
        "GRANT SELECT",
        "GRANT ROLE",
        "REVOKE USAGE",
        "ALTER USER",
        "DROP USER",
        "DROP ROLE",
        "DROP DATABASE",
    ]
    .into_iter()
    .find(|prefix| sql.starts_with(prefix));
    let query_id = error["statementHandle"]
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok());
    json!({"event":"snowflake_request_failed","step":step,"statement":statement,
        "status":status.as_u16(),"code":code,"message":message,"query_id":query_id})
}

impl Session {
    async fn execute(&self, mut request: RequestBuilder, sql: &str) -> Result<SqlResult> {
        loop {
            let response = request
                .bearer_auth(&self.token)
                .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
                .header("Accept", "application/json")
                .send()
                .await?;
            match response.status() {
                StatusCode::OK => {
                    let result: SqlResult = response.json().await?;
                    ensure!(
                        result.metadata.count == result.rows.len(),
                        "incomplete statement"
                    );
                    return Ok(result);
                }
                StatusCode::ACCEPTED => {
                    #[derive(Deserialize)]
                    struct Running {
                        #[serde(rename = "statementHandle")]
                        handle: Uuid,
                    }
                    let Running { handle } = response.json().await?;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    request = self.http.get(format!("{}/{handle}", self.endpoint));
                }
                status => {
                    let body = response.json().await.unwrap_or_default();
                    eprintln!("{}", statement_failure(self.step, sql, status, &body));
                    anyhow::bail!("statement failed")
                }
            }
        }
    }

    pub async fn run(&self, sql: &str) -> Result<SqlResult, Failure> {
        let request = self
            .http
            .post(&self.endpoint)
            .query(&[("requestId", Uuid::new_v4())])
            .json(&json!({
                "statement": sql, "timeout": 90, "role": self.role,
                "parameters": {"query_tag": self.tag}
            }));
        self.execute(request, sql).await.map_err(|_| UNAVAILABLE)
    }
}

fn field<'a>(result: &'a SqlResult, row: usize, column: &str) -> Result<&'a str, Failure> {
    let index = result
        .metadata
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(column))
        .ok_or(CONFLICT)?;
    result.rows[row]
        .get(index)
        .and_then(|v| v.as_deref())
        .ok_or(CONFLICT)
}

fn owned(
    result: &SqlResult,
    p: &Placement<'_>,
    job: &Job,
    name: &str,
) -> Result<Option<usize>, Failure> {
    let mut found = None;
    let marker = format!("walshadow:{}", job.owner);
    for i in 0..result.rows.len() {
        if field(result, i, "name")? != name {
            continue;
        }
        if found.is_some()
            || field(result, i, "owner")? != p.cfg.shared.snowflake.provisioner_role
            || field(result, i, "comment")? != marker
        {
            return Err(CONFLICT);
        }
        found = Some(i);
    }
    Ok(found)
}

async fn exists(
    sql: &Session,
    p: &Placement<'_>,
    job: &Job,
    kind: &str,
    name: &str,
) -> Result<bool, Failure> {
    let result = sql
        .run(&format!("SHOW {kind}S STARTS WITH '{name}'"))
        .await?;
    let Some(row) = owned(&result, p, job, name)? else {
        return Ok(false);
    };
    if kind == "USER" && field(&result, row, "type")? != "SERVICE" {
        return Err(CONFLICT);
    }
    Ok(true)
}

pub async fn user_exists(sql: &Session, p: &Placement<'_>, job: &Job) -> Result<bool, Failure> {
    exists(sql, p, job, "USER", &p.object("USER")).await
}

pub async fn provision(
    sql: &Session,
    p: &Placement<'_>,
    job: &Job,
    public: &str,
) -> Result<(), Failure> {
    let sf = &p.cfg.shared.snowflake;
    let database = p.object("DB");
    let role = p.object("ROLE");
    let user = p.object("USER");
    let warehouse = &job.plan.warehouse;
    let marker = format!("COMMENT = 'walshadow:{}'", job.owner);
    validate_public_key(public).map_err(|_| CONFLICT)?;
    if public == sql.provisioner_key
        || p.client.secondary_fingerprint() != job.secondary_fingerprint
    {
        return Err(CONFLICT);
    }
    let second = if let Some(key) = &p.client.secondary_public_key {
        if key == public || key == &sql.provisioner_key {
            return Err(CONFLICT);
        }
        format!(" RSA_PUBLIC_KEY_2 = '{key}'")
    } else {
        String::new()
    };
    let options = format!(
        "TYPE = SERVICE DEFAULT_ROLE = {role} DEFAULT_WAREHOUSE = {warehouse} DEFAULT_SECONDARY_ROLES = () \
         RSA_PUBLIC_KEY = '{public}'{second} {marker} NETWORK_POLICY = {} AUTOCOMMIT = TRUE",
        sf.network_policy
    );
    for (kind, name, properties) in [
        ("DATABASE", &database, &marker),
        ("ROLE", &role, &marker),
        ("USER", &user, &options),
    ] {
        sql.run(&format!("CREATE {kind} IF NOT EXISTS {name} {properties}"))
            .await?;
        if !exists(sql, p, job, kind, name).await? {
            return Err(CONFLICT);
        }
    }
    let desc = sql.run(&format!("DESC USER {user}")).await?;
    let value_column = desc
        .metadata
        .columns
        .iter()
        .position(|c| {
            c.name.eq_ignore_ascii_case("value") || c.name.eq_ignore_ascii_case("property_value")
        })
        .ok_or(CONFLICT)?;
    for (property, key) in [
        ("RSA_PUBLIC_KEY_FP", Some(public)),
        (
            "RSA_PUBLIC_KEY_2_FP",
            p.client.secondary_public_key.as_deref(),
        ),
    ] {
        let row = (0..desc.rows.len())
            .find(|&i| field(&desc, i, "property") == Ok(property))
            .ok_or(CONFLICT)?;
        let value = desc.rows[row].get(value_column).ok_or(CONFLICT)?.as_deref();
        let expected = key
            .map(public_fingerprint)
            .transpose()
            .map_err(|_| CONFLICT)?;
        if value != expected.as_deref() {
            return Err(CONFLICT);
        }
    }
    let parameters = sql.run(&format!("SHOW PARAMETERS IN USER {user}")).await?;
    for (key, expected) in [
        ("AUTOCOMMIT", "true"),
        ("NETWORK_POLICY", &sf.network_policy),
    ] {
        if !(0..parameters.rows.len()).any(|i| {
            field(&parameters, i, "key") == Ok(key)
                && field(&parameters, i, "value")
                    .is_ok_and(|value| value.eq_ignore_ascii_case(expected))
        }) {
            return Err(CONFLICT);
        }
    }
    let internal = format!("{database}.WALSHADOW_INTERNAL");
    sql.run(&format!("CREATE SCHEMA IF NOT EXISTS {internal} {marker}"))
        .await?;
    let stage = format!("{internal}.WALSHADOW_STAGE");
    let url = format!("s3://{}/{}/", p.cfg.shared.stage.bucket, p.prefix());
    sql.run(&format!(
        "CREATE STAGE IF NOT EXISTS {stage} URL = '{url}' STORAGE_INTEGRATION = {} \
         FILE_FORMAT = (TYPE = PARQUET) {marker}",
        sf.storage_integration
    ))
    .await?;
    let stages = sql
        .run(&format!("SHOW STAGES IN SCHEMA {internal}"))
        .await?;
    let i = owned(&stages, p, job, "WALSHADOW_STAGE")?.ok_or(CONFLICT)?;
    let format = sql.run(&format!("DESC STAGE {stage}")).await?;
    if field(&stages, i, "url")? != url
        || field(&stages, i, "storage_integration")? != sf.storage_integration
        || !(0..format.rows.len()).any(|i| {
            field(&format, i, "parent_property") == Ok("STAGE_FILE_FORMAT")
                && field(&format, i, "property") == Ok("TYPE")
                && field(&format, i, "property_value") == Ok("PARQUET")
        })
    {
        return Err(CONFLICT);
    }
    sql.run(&format!(
        "GRANT USAGE ON WAREHOUSE {warehouse} TO ROLE {role}"
    ))
    .await?;
    sql.run(&format!(
        "GRANT USAGE, CREATE SCHEMA ON DATABASE {database} TO ROLE {role}"
    ))
    .await?;
    let mut schemas = BTreeSet::from([internal]);
    if let Some(tables) = &job.plan.selection.tables {
        for table in tables {
            let schema = format!("{database}.\"{}\"", table.schema);
            if schemas.insert(schema.clone()) {
                sql.run(&format!("CREATE SCHEMA IF NOT EXISTS {schema} {marker}"))
                    .await?;
            }
        }
    }
    for schema in schemas {
        sql.run(&format!(
            "GRANT USAGE, CREATE TABLE, CREATE VIEW, CREATE PIPE ON SCHEMA {schema} TO ROLE {role}"
        ))
        .await?;
        sql.run(&format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA {schema} TO ROLE {role}"
        ))
        .await?;
    }
    sql.run(&format!("GRANT USAGE ON STAGE {stage} TO ROLE {role}"))
        .await?;
    sql.run(&format!("GRANT ROLE {role} TO USER {user}"))
        .await?;
    Ok(())
}

pub async fn tier(
    sql: &Session,
    p: &Placement<'_>,
    job: &Job,
    revoke: bool,
) -> Result<(), Failure> {
    let before = &job.applied.as_ref().ok_or(CONFLICT)?.warehouse;
    let after = &job.plan.warehouse;
    if before == after {
        return Ok(());
    }
    let role = p.object("ROLE");
    let user = p.object("USER");
    if !exists(sql, p, job, "ROLE", &role).await? || !user_exists(sql, p, job).await? {
        return Err(CONFLICT);
    }
    if revoke {
        sql.run(&format!(
            "REVOKE USAGE ON WAREHOUSE {before} FROM ROLE {role}"
        ))
        .await?;
    } else {
        sql.run(&format!("GRANT USAGE ON WAREHOUSE {after} TO ROLE {role}"))
            .await?;
        sql.run(&format!(
            "ALTER USER {user} SET DEFAULT_WAREHOUSE = {after}"
        ))
        .await?;
    }
    Ok(())
}

pub async fn drop_objects(sql: &Session, p: &Placement<'_>, job: &Job) -> Result<(), Failure> {
    let mut drops = Vec::new();
    for (kind, name) in [
        ("USER", p.object("USER")),
        ("DATABASE", p.object("DB")),
        ("ROLE", p.object("ROLE")),
    ] {
        if exists(sql, p, job, kind, &name).await? {
            drops.push((kind, name));
        }
    }
    for (kind, name) in drops {
        sql.run(&format!("DROP {kind} IF EXISTS {name}")).await?;
        if exists(sql, p, job, kind, &name).await? {
            return Err(UNAVAILABLE);
        }
    }
    Ok(())
}

#[test]
fn statement_diagnostics_exclude_sql_arguments_and_untrusted_error_text() {
    let step = crate::model::Step::Provision;
    let status = StatusCode::UNPROCESSABLE_ENTITY;
    let value = statement_failure(
        step,
        "CREATE USER PRIVATE_CANARY",
        status,
        &json!({
            "code":"001003", "message":"SQL compilation error:\nPRIVATE_CANARY",
            "statementHandle":"85c69783-1462-45a2-a92a-ba34c998fb8c"
        }),
    );
    assert_eq!(
        value,
        json!({
            "event":"snowflake_request_failed","step":"provision","statement":"CREATE USER",
            "status":422,"code":"001003","message":"SQL compilation error",
            "query_id":"85c69783-1462-45a2-a92a-ba34c998fb8c"
        })
    );
    let value = statement_failure(
        step,
        "PRIVATE_CANARY",
        status,
        &json!({
            "code":"SECRET", "message":"PRIVATE_CANARY", "statementHandle":"PRIVATE_CANARY"
        }),
    );
    assert!(value["statement"].is_null() && value["code"].is_null() && value["query_id"].is_null());
    assert_eq!(value["message"], "statement failed");
}
