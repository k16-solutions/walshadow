use crate::Result;
use crate::compare::Rows;
use crate::config::{Args, Auth, Config, Table};
use crate::metrics::{self, Reading, Snapshot};
use crate::schema::{Column, Schema, quote};
use aws_lc_rs::{
    encoding::{AsDer, PublicKeyX509Der},
    signature::{KeyPair, RsaKeyPair},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::{Certificate, Client, RequestBuilder, Response, StatusCode, redirect};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

impl Auth {
    fn bearer(&self) -> Result<(String, &'static str)> {
        let invalid = "invalid Snowflake credential file";
        match self {
            Self::Oauth { token_file } => {
                let file = std::fs::read_to_string(token_file).map_err(|_| invalid)?;
                let token = file.trim();
                if token.is_empty() || token.chars().any(char::is_whitespace) {
                    return Err(invalid);
                }
                Ok((token.to_owned(), "OAUTH"))
            }
            Self::Jwt {
                account,
                user,
                private_key_file,
            } => {
                let bytes = std::fs::read(private_key_file).map_err(|_| invalid)?;
                let key = EncodingKey::from_rsa_pem(&bytes).map_err(|_| invalid)?;
                let pair = RsaKeyPair::from_der(key.inner()).map_err(|_| invalid)?;
                let der: PublicKeyX509Der<'static> =
                    pair.public_key().as_der().map_err(|_| invalid)?;
                let hash = STANDARD.encode(Sha256::digest(der.as_ref()));
                let identity = format!("{}.{}", account.to_uppercase(), user.to_uppercase());
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| "invalid system clock")?
                    .as_secs();
                let claims = json!({"iss": format!("{identity}.SHA256:{hash}"), "sub": identity, "iat": now, "exp": now + 900});
                let token =
                    encode(&Header::new(Algorithm::RS256), &claims, &key).map_err(|_| invalid)?;
                Ok((token, "KEYPAIR_JWT"))
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    num_rows: usize,
    partition_info: Vec<Partition>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Partition {
    row_count: usize,
}

type Record = Vec<Option<String>>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    statement_handle: Option<Uuid>,
    result_set_meta_data: Option<Metadata>,
    data: Option<Vec<Record>>,
}

pub struct Session<'a> {
    args: &'a Args,
    config: &'a Config,
    client: Client,
}

async fn read_bounded(mut response: Response, remaining: &mut usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "HTTPS read failed")? {
        *remaining = remaining
            .checked_sub(chunk.len())
            .ok_or("HTTPS response limit exceeded")?;
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

impl<'a> Session<'a> {
    pub fn new(args: &'a Args, config: &'a Config) -> Result<Self> {
        let mut http = Client::builder()
            .https_only(true)
            .redirect(redirect::Policy::none())
            .user_agent(concat!("walshadow-reconcile/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(args.read_timeout())
            .timeout(args.read_timeout());
        if let Some(path) = &config.https_ca_file {
            let invalid = "invalid HTTPS CA file";
            let bytes = std::fs::read(path).map_err(|_| invalid)?;
            http = http.tls_certs_only(Certificate::from_pem_bundle(&bytes).map_err(|_| invalid)?);
        }
        let client = http.build().map_err(|_| "HTTPS configuration failed")?;
        Ok(Self {
            args,
            config,
            client,
        })
    }

    pub async fn check(&self, previous: Option<Snapshot>) -> Result<Snapshot> {
        let mut first: Option<Snapshot> = None;
        let changed = "replication changed during comparison";
        loop {
            let response = self
                .client
                .get(self.config.metrics_url.clone())
                .header("Cache-Control", "no-cache, no-store")
                .send()
                .await
                .map_err(|_| "metrics read failed")?;
            if response.status() != StatusCode::OK {
                return Err("metrics unavailable");
            }
            let body = read_bounded(response, &mut (4 * 1024 * 1024)).await?;
            let text = std::str::from_utf8(&body).map_err(|_| "invalid metrics encoding")?;
            let baseline = first.or(previous);
            match metrics::read(text, self.config, self.args.target_lsn)? {
                Reading::Behind if baseline.is_some() => return Err(changed),
                Reading::Behind => {}
                Reading::Ready(now) => {
                    if let Some(before) = baseline
                        && (now.system_id != before.system_id || now.timeline != before.timeline)
                    {
                        return Err(changed);
                    }
                    let Some(current) = now.quiet else {
                        return Ok(now);
                    };
                    if let Some(before) = baseline.and_then(|s| s.quiet) {
                        if current.uptime < before.uptime || current.progress != before.progress {
                            return Err(changed);
                        }
                        if first.is_some() && current.uptime > before.uptime {
                            return Ok(now);
                        }
                    }
                    first = Some(now);
                }
            }
            sleep(Duration::from_millis(250)).await;
        }
    }

    async fn request(
        &self,
        request: RequestBuilder,
        remaining: &mut usize,
    ) -> Result<(StatusCode, Page)> {
        let sf = &self.config.snowflake;
        let (token, method) = sf.auth.bearer()?;
        let response = request
            .bearer_auth(token)
            .header("X-Snowflake-Authorization-Token-Type", method)
            .header("X-Snowflake-Role", &sf.role)
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|_| "Snowflake HTTPS request failed")?;
        let status = response.status();
        if !matches!(status, StatusCode::OK | StatusCode::ACCEPTED) {
            return Err("Snowflake rejected request");
        }
        let bytes = read_bounded(response, remaining).await?;
        let page = serde_json::from_slice(&bytes).map_err(|_| "invalid Snowflake response")?;
        Ok((status, page))
    }

    async fn select(
        &self,
        sql: &str,
        limit: usize,
        mut visit: impl FnMut(Record) -> Result<()>,
    ) -> Result<()> {
        let sf = &self.config.snowflake;
        let url = format!("{}api/v2/statements", sf.account_url);
        let request = self
            .client
            .post(&url)
            .query(&[("requestId", Uuid::new_v4().to_string())])
            .json(&json!({
                "statement": sql,
                "database": sf.database,
                "schema": sf.schema,
                "warehouse": sf.warehouse,
                "role": sf.role,
                "timeout": self.args.read_timeout_secs,
                "parameters": { "QUERY_TAG": sf.query_tag }
            }));
        let mut remaining = self.args.max_bytes();
        let incomplete = "incomplete Snowflake result";
        let (mut status, mut page) = self.request(request, &mut remaining).await?;
        let handle = page.statement_handle.ok_or(incomplete)?;
        let result_url = format!("{url}/{handle}");
        while status == StatusCode::ACCEPTED {
            sleep(Duration::from_millis(250)).await;
            (status, page) = self
                .request(self.client.get(&result_url), &mut remaining)
                .await?;
            if page.statement_handle != Some(handle) {
                return Err(incomplete);
            }
        }
        let metadata = page.result_set_meta_data.ok_or(incomplete)?;
        if metadata.num_rows > limit {
            return Err("Snowflake row limit exceeded");
        }
        if metadata.partition_info.is_empty() || metadata.partition_info.len() > limit + 1 {
            return Err(incomplete);
        }
        let mut seen = 0;
        for (index, partition) in metadata.partition_info.into_iter().enumerate() {
            if index != 0 {
                let request = self.client.get(&result_url).query(&[("partition", index)]);
                (status, page) = self.request(request, &mut remaining).await?;
                if status != StatusCode::OK || page.statement_handle.is_some_and(|id| id != handle)
                {
                    return Err(incomplete);
                }
            }
            let rows = page.data.take().ok_or(incomplete)?;
            if rows.len() != partition.row_count || seen + rows.len() > metadata.num_rows {
                return Err(incomplete);
            }
            seen += rows.len();
            for row in rows {
                visit(row)?;
            }
        }
        if seen != metadata.num_rows {
            return Err(incomplete);
        }
        Ok(())
    }

    pub async fn scan(&self, table: &Table, schema: &Schema) -> Result<Rows> {
        let args = self.args;
        let db = quote(&self.config.snowflake.database);
        let namespace = &self.config.snowflake.schema;
        let name = &table.name;
        let describe = format!(
            "SELECT c.COLUMN_NAME, c.DATA_TYPE, c.NUMERIC_PRECISION, c.NUMERIC_SCALE \
             FROM {db}.INFORMATION_SCHEMA.COLUMNS c JOIN {db}.INFORMATION_SCHEMA.VIEWS v \
             USING (TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME) \
             WHERE c.TABLE_SCHEMA = '{namespace}' AND c.TABLE_NAME = '{name}' \
             ORDER BY c.ORDINAL_POSITION LIMIT {}",
            schema.columns.len() + 1
        );
        let mut columns = schema.columns.iter();
        let invalid = "Snowflake public view missing or schema differs";
        let check = self.select(&describe, schema.columns.len(), |row| {
            let [Some(name), Some(data_type), precision, scale] = row.as_slice() else {
                return Err(invalid);
            };
            let column = columns.next().ok_or(invalid)?;
            if column.name != *name
                || !column.matches_view(data_type, precision.as_deref(), scale.as_deref())
            {
                return Err(invalid);
            }
            Ok(())
        });
        timeout(args.read_timeout(), check)
            .await
            .map_err(|_| "Snowflake schema timeout")??;
        if columns.next().is_some() {
            return Err(invalid);
        }
        let projection = schema
            .columns
            .iter()
            .map(Column::snowflake_expression)
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {projection} FROM {db}.{}.{} ORDER BY {} LIMIT {}",
            quote(namespace),
            quote(name),
            schema.order(),
            args.max_rows + 1
        );
        let mut rows = Rows::new(args);
        let read = self.select(&sql, args.max_rows as usize, |row| {
            let values = row.iter().map(Option::as_deref).collect::<Vec<_>>();
            rows.insert(schema, &values, false)
        });
        timeout(args.read_timeout(), read)
            .await
            .map_err(|_| "Snowflake read timeout")??;
        Ok(rows)
    }
}
