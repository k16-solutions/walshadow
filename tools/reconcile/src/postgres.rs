use crate::Result;
use crate::compare::Rows;
use crate::config::{Args, Postgres, Table};
use crate::metrics::Snapshot;
use crate::schema::{Column, Schema, quote};
use futures_util::TryStreamExt;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use rustls::{ClientConfig, RootCertStore};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tokio_postgres::{Client, Config, IsolationLevel, SimpleQueryMessage, config::SslMode};
use tokio_postgres_rustls::MakeRustlsConnect;

const COLUMNS: &str = "
    WITH RECURSIVE attrs AS (
        SELECT a.attnum, a.attname, a.atttypid, a.atttypmod,
               array_position(i.indkey, a.attnum) AS key_pos, i.indnkeyatts
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
        WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'
          AND c.relpersistence = 'p' AND a.attnum > 0 AND NOT a.attisdropped
        UNION ALL
        SELECT a.attnum, a.attname, t.typbasetype, t.typtypmod, a.key_pos, a.indnkeyatts
        FROM attrs a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
        WHERE t.typbasetype <> 0
    )
    SELECT a.attname::text, a.atttypid, a.atttypmod,
           CASE WHEN a.key_pos < a.indnkeyatts THEN a.key_pos END
    FROM attrs a JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
    WHERE t.typbasetype = 0 ORDER BY a.attnum";

pub async fn connect(
    pg: &Postgres,
    args: &Args,
) -> Result<(
    Client,
    impl Future<Output = std::result::Result<(), tokio_postgres::Error>> + use<>,
)> {
    let bad_ca = "invalid PostgreSQL CA file";
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(&pg.sslrootcert).map_err(|_| bad_ca)? {
        roots.add(cert.map_err(|_| bad_ca)?).map_err(|_| bad_ca)?;
    }
    let tls = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let password = std::fs::read_to_string(&pg.password_file)
        .map_err(|_| "cannot read PostgreSQL password")?;
    let password = password.trim_end_matches(['\r', '\n']);
    if password.is_empty() || password.contains(['\r', '\n']) {
        return Err("invalid PostgreSQL password file");
    }
    let options = format!(
        "-c default_transaction_read_only=on -c search_path=pg_catalog -c row_security=off \
         -c statement_timeout={0}s -c lock_timeout=2s -c idle_in_transaction_session_timeout={1}s \
         -c max_parallel_workers_per_gather=0 -c TimeZone=UTC -c DateStyle=ISO,MDY \
         -c IntervalStyle=postgres -c extra_float_digits=1 -c bytea_output=hex",
        args.read_timeout_secs,
        args.read_timeout_secs + 2
    );
    let mut config = Config::new();
    config
        .host(&pg.host)
        .port(pg.port)
        .dbname(&pg.database)
        .user(&pg.role)
        .password(password)
        .ssl_mode(SslMode::Require)
        .options(&options)
        .application_name("walshadow-reconcile")
        .connect_timeout(args.read_timeout());
    timeout(
        args.read_timeout(),
        config.connect(MakeRustlsConnect::new(tls)),
    )
    .await
    .map_err(|_| "PostgreSQL connection timeout")?
    .map_err(|_| "PostgreSQL TLS connection failed")
}

pub async fn standby(
    client: &Client,
    pg: &Postgres,
    args: &Args,
    snapshot: Snapshot,
) -> Result<()> {
    let check = "SELECT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'on'
                        AND current_user::text = $1 AND NOT current_setting('is_superuser')::boolean
                        AND current_database()::text = $2,
                        pg_last_wal_replay_lsn(), pg_last_wal_receive_lsn(),
                        (pg_control_system()).system_identifier, (pg_control_checkpoint()).timeline_id";
    loop {
        let row = timeout(
            args.read_timeout(),
            client.query_one(check, &[&pg.role, &pg.database]),
        )
        .await
        .map_err(|_| "PostgreSQL standby check timeout")?
        .map_err(|_| "PostgreSQL standby check failed")?;
        if !row.get::<_, bool>(0) {
            return Err(
                "requires the configured database and read-only non-superuser on a PostgreSQL standby",
            );
        }
        if row.get::<_, i64>(3) as u64 != snapshot.system_id
            || row.get::<_, i32>(4) as u32 != snapshot.timeline
        {
            return Err("PostgreSQL standby differs from the Walshadow source");
        }
        let Some(quiet) = snapshot.quiet else {
            return Ok(());
        };
        let expected = quiet.progress;
        let position = |i: usize| {
            row.get::<_, Option<tokio_postgres::types::PgLsn>>(i)
                .map(u64::from)
        };
        let replay = position(1);
        let received = position(2);
        if replay > Some(expected.replay) || received > Some(expected.replay) {
            return Err("PostgreSQL standby differs from the Walshadow source or advanced");
        }
        if replay == Some(expected.replay) && received == replay {
            return Ok(());
        }
        sleep(Duration::from_millis(500)).await;
    }
}

async fn discover(client: &Client, table: &Table) -> Result<Schema> {
    let rows = client
        .query(COLUMNS, &[&table.namespace, &table.name])
        .await
        .map_err(|_| "PostgreSQL catalog query failed")?;
    let mut columns = Vec::new();
    let mut keys = Vec::new();
    for row in rows {
        let col = Column::new(row.get(0), row.get(1), row.get(2));
        if let Some(position) = row.get::<_, Option<i32>>(3) {
            if !col.valid_key() {
                return Err("unsupported primary key type");
            }
            keys.push((position, columns.len()));
        }
        columns.push(col);
    }
    if keys.is_empty() {
        return Err("expected an ordinary permanent PostgreSQL table with a primary key");
    }
    keys.sort_unstable();
    Ok(Schema {
        columns,
        keys: keys.into_iter().map(|(_, i)| i).collect(),
    })
}

async fn fetch(client: &Client, sql: &str, schema: &Schema, rows: &mut Rows) -> Result<u32> {
    let error = "PostgreSQL fetch failed";
    let stream = client.simple_query_raw(sql).await.map_err(|_| error)?;
    tokio::pin!(stream);
    let mut count = 0;
    while let Some(message) = stream.try_next().await.map_err(|_| error)? {
        if let SimpleQueryMessage::Row(row) = message {
            let values = (0..row.len())
                .map(|i| row.try_get(i))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| error)?;
            rows.insert(schema, &values, true)?;
            count += 1;
        }
    }
    Ok(count)
}

pub async fn scan(client: &mut Client, args: &Args, table: &Table) -> Result<(Schema, Rows)> {
    let begin = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true);
    let tx = timeout(args.read_timeout(), begin.start())
        .await
        .map_err(|_| "PostgreSQL snapshot timeout")?
        .map_err(|_| "PostgreSQL read-only transaction failed")?;
    let schema = timeout(args.read_timeout(), discover(tx.client(), table))
        .await
        .map_err(|_| "PostgreSQL catalog timeout")??;
    let columns = schema
        .columns
        .iter()
        .map(Column::postgres_expression)
        .collect::<Vec<_>>()
        .join(", ");
    let declare = format!(
        "DECLARE snapshot NO SCROLL CURSOR FOR SELECT {columns} FROM ONLY {}.{} ORDER BY {} LIMIT {}",
        quote(&table.namespace),
        quote(&table.name),
        schema.order(),
        args.max_rows + 1
    );
    timeout(args.read_timeout(), tx.batch_execute(&declare))
        .await
        .map_err(|_| "PostgreSQL cursor timeout")?
        .map_err(|_| "PostgreSQL cursor failed")?;
    let mut rows = Rows::new(args);
    let batch = args.rows_per_second.min(256);
    let fetch_sql = format!("FETCH FORWARD {batch} FROM snapshot");
    loop {
        let count = timeout(
            args.read_timeout(),
            fetch(tx.client(), &fetch_sql, &schema, &mut rows),
        )
        .await
        .map_err(|_| "PostgreSQL read timeout")??;
        if count < batch {
            break;
        }
        sleep(Duration::from_secs_f64(
            count as f64 / args.rows_per_second as f64,
        ))
        .await;
    }
    timeout(args.read_timeout(), tx.rollback())
        .await
        .map_err(|_| "PostgreSQL snapshot close timeout")?
        .map_err(|_| "PostgreSQL snapshot close failed")?;
    Ok((schema, rows))
}
