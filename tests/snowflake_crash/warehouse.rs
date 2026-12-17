use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use parquet::{
    file::reader::{FileReader, SerializedFileReader},
    record::Field,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    sync::{Mutex, oneshot},
};
use tokio_postgres::{Client, SimpleQueryMessage};
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;
use walshadow::task_scope;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Stream,
    Copy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Staged,
    Reused,
    Landed(Transport, String),
    Verified,
    Merged,
    ReadBack,
    Probe(String, bool),
    StorageChecked,
}

pub struct Warehouse {
    db: Client,
    pipes: HashMap<String, String>,
    files: HashMap<String, Bytes>,
    offsets: HashMap<(String, String), String>,
    pub events: Vec<Event>,
    pub failure: Option<String>,
    pub hold: Option<oneshot::Receiver<()>>,
    pub hold_probe: Option<oneshot::Receiver<()>>,
    pub hold_storage: Option<oneshot::Receiver<()>>,
}

impl Warehouse {
    pub async fn listen(
        db: Client,
        token: String,
    ) -> Result<(u16, Arc<Mutex<Self>>, AbortOnDropHandle<()>)> {
        db.batch_execute(
            "CREATE FUNCTION to_decimal(text, int, int) RETURNS numeric LANGUAGE sql
             IMMUTABLE AS 'SELECT $1::numeric'",
        )
        .await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let warehouse = Arc::new(Mutex::new(Self {
            db,
            pipes: HashMap::new(),
            files: HashMap::new(),
            offsets: HashMap::new(),
            events: Vec::new(),
            failure: None,
            hold: None,
            hold_probe: None,
            hold_storage: None,
        }));
        let shared = warehouse.clone();
        let server = task_scope::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let shared = shared.clone();
                let bearer = format!("Bearer {token}");
                let service = service_fn(move |request: Request<Incoming>| {
                    let shared = shared.clone();
                    let bearer = bearer.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await?.to_bytes();
                        let mut warehouse = shared.lock().await;
                        let before = warehouse.events.len();
                        let response = match warehouse.request(parts, body, &bearer).await {
                            Ok(response) => response,
                            Err(error) => {
                                warehouse
                                    .failure
                                    .get_or_insert_with(|| format!("{error:#}"));
                                Response::builder().status(400).body(Full::default())?
                            }
                        };
                        let hold = match warehouse.events.get(before) {
                            Some(Event::Staged | Event::Landed(..)) => warehouse.hold.take(),
                            Some(Event::Probe(_, false)) => warehouse.hold_probe.take(),
                            Some(Event::StorageChecked) => warehouse.hold_storage.take(),
                            _ => None,
                        };
                        drop(warehouse);
                        if let Some(release) = hold {
                            release.await?;
                        }
                        Ok::<_, anyhow::Error>(response)
                    }
                });
                task_scope::detach(
                    http1::Builder::new().serve_connection(TokioIo::new(socket), service),
                );
            }
        });
        Ok((port, warehouse, server))
    }

    async fn request(
        &mut self,
        parts: hyper::http::request::Parts,
        body: Bytes,
        bearer: &str,
    ) -> Result<Response<Full<Bytes>>> {
        let path = parts.uri.path();
        if let Some(key) = path.strip_prefix("/test-bucket/stage/") {
            if parts.method == Method::GET {
                self.events.push(Event::Reused);
                let bytes = self.files.get(key).context("GET before PUT")?;
                return Ok(Response::new(Full::new(bytes.clone())));
            }
            ensure!(parts.method == Method::PUT);
            ensure!(parts.headers.get("if-none-match").is_some_and(|v| v == "*"));
            let hash = hex::encode(Sha256::digest(&body));
            ensure!(
                parts
                    .headers
                    .get("x-amz-meta-sha256")
                    .is_some_and(|v| v == &hash)
            );
            if self.files.contains_key(key) {
                return Ok(Response::builder().status(412).body(Full::default())?);
            }
            self.files.insert(key.to_owned(), body);
            self.events.push(Event::Staged);
            return Ok(Response::new(Full::default()));
        }

        ensure!(
            parts
                .headers
                .get("authorization")
                .is_some_and(|h| h == bearer)
        );
        let result = match path {
            "/api/v2/statements" => {
                ensure!(parts.method == Method::POST);
                let payload: Value = serde_json::from_slice(&body)?;
                let sql = payload["statement"].as_str().context("missing statement")?;
                self.statement(sql).await.with_context(|| sql.to_owned())?
            }
            "/v2/streaming/hostname" => json!({"hostname": "local.ingest.walshadow.invalid"}),
            "/oauth/token" => json!({"token": bearer.trim_start_matches("Bearer ")}),
            _ if let Some(id) = path.strip_prefix("/api/v2/statements/") => {
                response(Uuid::parse_str(id)?, vec![], vec![])
            }
            _ => self.channel(&parts, body).await?,
        };
        Ok(Response::new(Full::new(Bytes::from(serde_json::to_vec(
            &result,
        )?))))
    }

    async fn channel(&mut self, parts: &hyper::http::request::Parts, body: Bytes) -> Result<Value> {
        let path = parts.uri.path();
        let (_, tail) = path.split_once("/pipes/").context("unexpected endpoint")?;
        let (pipe, channel, append) = if let Some(pipe) = tail.strip_suffix(":bulk-channel-status")
        {
            let status: Value = serde_json::from_slice(&body)?;
            let name = status["channel_names"][0]
                .as_str()
                .context("missing channel")?;
            let key = (pipe.to_owned(), name.to_owned());
            return Ok(json!({"channel_statuses": {name: channel_status(self.offsets.get(&key))}}));
        } else {
            let (pipe, channel) = tail.split_once("/channels/").context("missing channel")?;
            (
                pipe,
                channel.trim_end_matches("/rows"),
                channel.ends_with("/rows"),
            )
        };
        let key = (pipe.to_owned(), channel.to_owned());
        if !append {
            ensure!(parts.method == Method::PUT);
            return Ok(json!({
                "next_continuation_token":"open",
                "channel_status": channel_status(self.offsets.get(&key))
            }));
        }
        ensure!(parts.method == Method::POST);
        let query = parts.uri.query().context("missing append parameters")?;
        let params = url::form_urlencoded::parse(query.as_bytes()).collect::<HashMap<_, _>>();
        let offset = params
            .get("endOffsetToken")
            .context("missing end offset")?
            .to_string();
        ensure!(params.get("startOffsetToken").is_some_and(|v| v == &offset));
        let rows = serde_json::Deserializer::from_slice(&body)
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()?;
        let copy = self.pipes.get(pipe).context("unknown pipe")?.clone();
        ensure!(rows.iter().all(|row| row["_WS_BATCH_ID"] == offset));
        self.land(&copy, rows, Transport::Stream).await?;
        self.offsets.insert(key, offset);
        Ok(json!({"next_continuation_token":"next"}))
    }

    async fn land(&mut self, copy: &str, rows: Vec<Value>, transport: Transport) -> Result<()> {
        let batch = rows.first().context("empty landing")?["_WS_BATCH_ID"]
            .as_str()
            .context("no batch id")?;
        let projection = copy
            .strip_prefix("COPY INTO ")
            .context("expected COPY")?
            .split_once(" FROM (SELECT ")
            .context("COPY projection")?;
        let (columns, _) = projection.1.split_once(" FROM ").context("COPY source")?;
        let columns = columns
            .replace("GET($1, ", "jsonb_extract_path_text(item, ")
            .replace("NUMBER(", "numeric(");
        let sql = format!(
            "INSERT INTO {} SELECT {columns} FROM jsonb_array_elements($1::text::jsonb) AS item
             CROSS JOIN generate_series(1, 2)",
            projection.0
        );
        let count = self
            .db
            .execute(&sql, &[&serde_json::to_string(&rows)?])
            .await?;
        ensure!(count == 2 * rows.len() as u64);
        self.events.push(Event::Landed(transport, batch.to_owned()));
        Ok(())
    }

    async fn statement(&mut self, sql: &str) -> Result<Value> {
        let id = Uuid::new_v4();
        if sql.starts_with("DESC STAGE ") {
            return Ok(response(
                id,
                vec![
                    "parent_property".into(),
                    "property".into(),
                    "property_value".into(),
                ],
                vec![json!([
                    "STAGE_LOCATION",
                    "URL",
                    r#"["s3://test-bucket/stage/"]"#
                ])],
            ));
        }
        if create_pipe_if_not_exists(&mut self.pipes, sql)? {
            return Ok(response(id, vec![], vec![]));
        }
        if sql.starts_with("COPY INTO ") {
            let file = sql
                .split_once(" FILES = ('")
                .context("missing file")?
                .1
                .split_once("')")
                .context("invalid file")?
                .0;
            let bytes = self.files.get(file).context("COPY before PUT")?;
            self.land(sql, read_parquet(bytes.clone())?, Transport::Copy)
                .await?;
            return Ok(response(id, vec![], vec![]));
        }
        if sql.starts_with("BEGIN TRANSACTION") {
            let statements = sql.split(";\n").collect::<Vec<_>>();
            ensure!(statements.len() == 4 && statements[3] == "COMMIT");
            let translated = statements
                .iter()
                .map(|s| postgres(s))
                .collect::<Result<Vec<_>>>()?;
            self.db.batch_execute(&translated.join(";\n")).await?;
            self.events.push(Event::Merged);
            let handles = statements
                .iter()
                .map(|_| Uuid::new_v4())
                .collect::<Vec<_>>();
            return Ok(json!({"statementHandle":id, "statementHandles":handles}));
        }
        let translated = postgres(sql)?;
        let mut columns = Vec::new();
        let mut rows = Vec::new();
        for message in self.db.simple_query(&translated).await? {
            match message {
                SimpleQueryMessage::RowDescription(fields) => {
                    columns = fields.iter().map(|c| c.name().to_owned()).collect();
                }
                SimpleQueryMessage::Row(row) => {
                    rows.push(json!(
                        (0..row.len()).map(|i| row.get(i)).collect::<Vec<_>>()
                    ));
                }
                _ => {}
            }
        }
        if self.hold_storage.is_some() && sql.starts_with("SHOW TABLES ") && !rows.is_empty() {
            self.events.push(Event::StorageChecked);
        } else if sql.starts_with("SELECT COUNT(*) AS DISTINCT_EVENTS") {
            self.events.push(Event::Verified);
        } else if sql.starts_with("SELECT BATCH_ID, EXPECTED_COUNT") {
            self.events.push(Event::ReadBack);
        } else if sql.starts_with("SELECT EXPECTED_COUNT") {
            let batch = sql.split_once("BATCH_ID = '").context("receipt id")?.1;
            self.events.push(Event::Probe(
                batch.trim_end_matches('\'').to_owned(),
                !rows.is_empty(),
            ));
        }
        Ok(response(id, columns, rows))
    }
}

fn create_pipe_if_not_exists(pipes: &mut HashMap<String, String>, sql: &str) -> Result<bool> {
    let Some(ddl) = sql.strip_prefix("CREATE PIPE IF NOT EXISTS ") else {
        return Ok(false);
    };
    let (pipe, copy) = ddl.split_once(" AS ").context("invalid pipe")?;
    let (_, name) = pipe.split_once('.').context("unqualified pipe")?;
    pipes
        .entry(name.trim_matches('"').to_owned())
        .or_insert_with(|| copy.to_owned());
    Ok(true)
}

#[test]
fn create_pipe_if_not_exists_keeps_the_original_copy() -> Result<()> {
    let mut pipes = HashMap::new();
    for target in ["first", "second"] {
        let sql = format!("CREATE PIPE IF NOT EXISTS internal.p AS COPY INTO {target}");
        ensure!(create_pipe_if_not_exists(&mut pipes, &sql)?);
    }
    ensure!(pipes["p"] == "COPY INTO first");
    Ok(())
}

fn channel_status(offset: Option<&String>) -> Value {
    json!({
        "channel_status_code":"ACTIVE",
        "last_committed_offset_token":offset,
        "rows_parsed":0, "rows_inserted":0, "rows_error_count":0
    })
}

fn response(id: Uuid, columns: Vec<String>, rows: Vec<Value>) -> Value {
    let fields = columns
        .iter()
        .map(|name| json!({"name":name}))
        .collect::<Vec<_>>();
    json!({
        "statementHandle":id,
        "resultSetMetaData":{"rowType":fields,"partitionInfo":[{}]},
        "data":rows
    })
}

fn read_parquet(bytes: Bytes) -> Result<Vec<Value>> {
    let reader = SerializedFileReader::new(bytes)?;
    let mut rows = Vec::new();
    for row in reader.get_row_iter(None)? {
        let mut object = serde_json::Map::new();
        for (name, field) in row?.into_columns() {
            let value = match field {
                Field::Bool(value) => Value::Bool(value),
                Field::Str(value) => Value::String(value),
                Field::Null => Value::Null,
                _ => bail!("unexpected Parquet column {name}"),
            };
            object.insert(name, value);
        }
        rows.push(Value::Object(object));
    }
    Ok(rows)
}

fn postgres(sql: &str) -> Result<String> {
    if sql.starts_with("SHOW ") {
        let (_, rest) = sql.split_once(" LIKE ").context("SHOW pattern")?;
        let (name, schema) = rest.split_once(" IN SCHEMA ").context("SHOW schema")?;
        let kind = if sql.starts_with("SHOW VIEWS") {
            'v'
        } else {
            'r'
        };
        return Ok(format!(
            "SELECT relname AS name, obj_description(oid, 'pg_class') AS comment FROM pg_class
             WHERE relname = {name} AND relnamespace = '{schema}'::regnamespace AND relkind = '{kind}'"
        ));
    }
    if let Some(view) = sql.strip_prefix("CREATE OR REPLACE VIEW ") {
        let (name, definition) = view
            .split_once(" CHANGE_TRACKING = TRUE COPY GRANTS COMMENT = ")
            .context("view without change tracking, grant copy or marker")?;
        let (marker, select) = definition
            .split_once(" AS SELECT ")
            .context("view projection")?;
        return Ok(format!(
            "DROP VIEW IF EXISTS {name}; CREATE VIEW {name} AS SELECT {select}; COMMENT ON VIEW {name} IS {marker}"
        ));
    }
    if let Some((source, target)) = sql.split_once(" RENAME TO ") {
        let (schema, name) = target.split_once('.').context("rename target")?;
        ensure!(source.starts_with(&format!("ALTER VIEW {schema}.")));
        return Ok(format!("{source} RENAME TO {name}"));
    }
    let mut sql = sql
        .replace(" NUMBER(", " numeric(")
        .replace("TIMESTAMP_LTZ", "timestamptz")
        .replace("CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP")
        .replace("COUNT_IF(", "COUNT(*) FILTER (WHERE ");
    if let Some((query, qualify)) = sql.split_once(" QUALIFY ") {
        let (merge, source) = query
            .split_once(" USING (SELECT ")
            .context("MERGE source")?;
        let (columns, from) = source.split_once(" FROM ").context("MERGE columns")?;
        let (rank, rest) = qualify.split_once(" = 1) s ON ").context("MERGE ranking")?;
        sql = format!(
            "{merge} USING (SELECT * FROM (SELECT {columns}, {rank} AS r FROM {from}) ranked
             WHERE r = 1) s ON {rest}"
        );
    }
    if let Some((query, assignments)) = sql.split_once(" UPDATE SET ") {
        let (updates, insert) = assignments
            .split_once(" WHEN NOT MATCHED")
            .context("MERGE insert")?;
        sql = format!(
            "{query} UPDATE SET {} WHEN NOT MATCHED{insert}",
            updates.replace("t.", "")
        );
    }
    if sql.contains(" FROM VALUES ") {
        sql = sql
            .replace(" FROM VALUES ", " FROM (VALUES ")
            .replace(") s ON t.BATCH_ID", ") v) s ON t.BATCH_ID");
    }
    Ok(sql)
}
