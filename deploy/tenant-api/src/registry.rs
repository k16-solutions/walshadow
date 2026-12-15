use std::io::{Seek, Write};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::json;
use tokio::process::Command;
use tokio::time::timeout;
use walshadow::emitter_config::{SourceConn, merge_tables};
use walshadow::pg::quote_ident;
use walshadow::snowflake::config::{Authentication, DestinationConfig};
use walshadow::source_feed::open_sql_client;
use walshadow::tenant::{check, decls_from_rows};

use crate::config::{Placement, Selection};
use crate::model::{Failure, Job, Plan, Report};

impl Placement<'_> {
    pub fn plan(&self, selection: Selection, public: Option<&str>) -> Result<Plan> {
        ensure!(self.validate_selection(&selection), "invalid selection");
        let sf = &self.cfg.shared.snowflake;
        let tier = &self.cfg.inventory.tiers[&selection.tier];
        let stage = &self.cfg.shared.stage;
        let warehouse = sf.warehouses[&selection.tier].clone();
        let database = self.object("DB");
        let mut spec = json!({
            "initial_load": "copy",
            "destination": {"kind": "snowflake"},
            "snowflake": {
                "account_url": sf.url(), "database": database, "user": self.object("USER"),
                "role": self.object("ROLE"), "warehouse": warehouse,
                "internal_schema": "WALSHADOW_INTERNAL", "ack_after": tier.ack_after,
                "auth": {"method": "jwt", "account": sf.account_id(), "private_key_file": self.key_path()},
                "state": {"directory": format!("/var/lib/walshadow/snowflake/{}",self.id), "max_bytes": tier.max_bytes},
                "stage": {"bucket": stage.bucket, "prefix": self.prefix(), "region": stage.region,
                          "name": format!("{database}.WALSHADOW_INTERNAL.WALSHADOW_STAGE")}
            },
            "stream": {"replicate_all": selection.tables.is_none()}
        });
        if let Some(key) = public {
            spec["snowflake"]["auth"]["public_key_fingerprint"] =
                crate::key::public_fingerprint(key)?.into();
        }
        if let Some(tables) = &selection.tables {
            for table in tables {
                spec["table"][&table.schema][&table.name] =
                    json!({"replicate":true, "initial_load":"copy"});
            }
        }
        let spec = toml::to_string(&spec)?;
        Ok(Plan {
            selection,
            warehouse,
            spec,
        })
    }

    async fn source_config(&self, role: &str) -> Result<serde_json::Value> {
        #[derive(Deserialize)]
        struct Credentials {
            username: String,
            password: String,
        }
        let file = self
            .cfg
            .credentials
            .join(format!("{}-{role}.json", self.cluster));
        let creds: Credentials = serde_json::from_slice(&tokio::fs::read(file).await?)?;
        ensure!(!creds.username.is_empty(), "missing role");
        Ok(json!({
            "host": self.source.host, "port": self.source.port, "user": creds.username,
            "password": creds.password, "dbname": self.source.admin_database, "sslmode": "verify-full"
        }))
    }

    async fn connect(&self) -> Result<tokio_postgres::Client> {
        let source: SourceConn = serde_json::from_value(self.source_config("registry").await?)?;
        let mut pg = source.to_pg_config();
        pg.tls.rootcert.clone_from(&self.cfg.source_ca);
        let db = timeout(Duration::from_secs(5), open_sql_client(&pg)).await??;
        db.batch_execute(
            "SET search_path = pg_catalog; SET lock_timeout = '3s'; SET statement_timeout = '5s'; \
             SET idle_in_transaction_session_timeout = '10s'",
        )
        .await?;
        let row = db.query_one(
            "SELECT current_database(), current_setting('server_version_num')::int, pg_is_in_recovery()",
            &[],
        ).await?;
        ensure!(
            row.get::<_, &str>(0) == self.source.admin_database
                && row.get::<_, i32>(1) / 10000 == self.source.pg_major as i32
                && !row.get::<_, bool>(2),
            "source mismatch"
        );
        Ok(db)
    }
}

type Row = (String, String, String, String);

fn document(p: &Placement<'_>, rows: &[Row]) -> Result<toml::Table> {
    let mut root = toml::toml! {
        [source]
        host = (p.source.host.as_str())
        port = (p.source.port)
        dbname = (p.source.admin_database.as_str())
        sslmode = "verify-full"
        [tenants]
        registry = "sql"
        registry_schema = (p.source.registry_schema.as_str())
        capacity = (p.source.capacity as i64)
        [snowflake_policy]
        credential_dir = "/run/secrets/walshadow"
    };
    for tenant in decls_from_rows(rows)? {
        merge_tables(&mut root, tenant.to_fragment());
    }
    check::validate(&root)?;
    Ok(root)
}

async fn run(
    mut command: Command,
    config: &toml::Table,
    ca: Option<&str>,
) -> Result<std::process::Output> {
    let mut input = tempfile::tempfile_in("/dev/shm")?;
    input.write_all(toml::to_string(config)?.as_bytes())?;
    input.rewind()?;
    command.env_clear();
    if let Some(ca) = ca {
        command.env("PGSSLROOTCERT", ca);
    }
    command
        .env("PATH", std::env::var_os("PATH").context("missing PATH")?)
        .args(["--config", "/proc/self/fd/0"])
        .stdin(Stdio::from(input))
        .stderr(Stdio::null())
        .kill_on_drop(true);
    Ok(timeout(Duration::from_secs(75), command.output()).await??)
}

pub(super) async fn validate(root: &toml::Table) -> Result<()> {
    let mut command = Command::new("walshadow-stream");
    command.arg("validate");
    ensure!(
        run(command, root, None).await?.status.success(),
        "daemon validation failed"
    );
    Ok(())
}

async fn preflight(p: &Placement<'_>, row: Row) -> Result<Report> {
    let mut root = document(p, &[row])?;
    root["tenants"]["registry"] = "config".into();
    root["source"] = toml::Value::try_from(p.source_config("preflight").await?)?;
    let mut command = Command::new("walshadow-preflight");
    command.args([
        &format!("--tenant={}", p.id),
        "--max-tables",
        &p.source.max_tables.to_string(),
        "--sample-rows",
        "100",
    ]);
    let output = run(command, &root, p.cfg.source_ca.as_deref()).await?;
    parse_report(p, &output)
}

pub(super) fn parse_report(p: &Placement<'_>, output: &std::process::Output) -> Result<Report> {
    #[derive(Deserialize)]
    struct Response {
        ok: bool,
        tenants: [Tenant; 1],
    }
    #[derive(Deserialize)]
    struct Tenant {
        tenant: String,
        database: String,
        server_version_num: Option<u32>,
        #[serde(flatten)]
        report: Report,
    }
    let Response {
        ok,
        tenants: [tenant],
    } = serde_json::from_slice(&output.stdout)?;
    ensure!(
        tenant.tenant == p.id
            && tenant.database == p.dbname
            && ok != tenant.report.blocked()
            && output.status.code() == Some(i32::from(!ok)),
        "inconsistent preflight"
    );
    if ok {
        ensure!(
            tenant.server_version_num.context("missing version")? / 10000 == p.source.pg_major
                && (1..=p.source.max_tables).contains(&tenant.report.selected_tables),
            "unexpected source"
        );
    }
    Ok(tenant.report)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Check,
    Register,
    Update,
    Activate,
    Detach,
    Remove,
    VerifyApplied,
    VerifyAbsent,
}

const REVISION: &str = "xmin::text || ':' || extract(epoch FROM updated_at)::text";

fn source_failure(p: &Placement<'_>, operation: &str, error: &anyhow::Error) {
    let state = error
        .downcast_ref::<tokio_postgres::Error>()
        .and_then(|err| err.code());
    let io = error
        .downcast_ref::<std::io::Error>()
        .map(|err| err.kind().to_string());
    eprintln!(
        "{}",
        json!({"event":"tenant_source_failed", "tenant":p.id, "operation":operation,
        "sqlstate":state.map(|s| s.code()), "io":io})
    );
}

pub async fn check_source(
    p: &Placement<'_>,
    job: &Job,
    reservations: &[String],
) -> Result<Report, Failure> {
    change(p, job, Change::Check, reservations).await?;
    preflight(p, candidate(p, job)).await.map_err(|error| {
        source_failure(p, "preflight", &error);
        Failure::Retry("preflight_unavailable")
    })
}

fn candidate(p: &Placement<'_>, job: &Job) -> Row {
    (
        p.id.into(),
        p.dbname.into(),
        job.plan.spec.clone(),
        "detached".into(),
    )
}

fn disjoint(p: &Placement<'_>, rows: &[Row]) -> Result<()> {
    let prefix = format!("{}/", p.prefix());
    let key = p.key_path();
    for decl in decls_from_rows(rows)? {
        let Some(sf) = DestinationConfig::from_table(&decl.body)?.snowflake else {
            continue;
        };
        let credential = match sf.auth {
            Authentication::Jwt {
                private_key_file, ..
            } => private_key_file,
            Authentication::Oauth { token_file } => token_file,
        };
        let other = format!("{}/", sf.stage.prefix.trim_end_matches('/'));
        ensure!(
            !sf.database.eq_ignore_ascii_case(&p.object("DB"))
                && !sf.user.eq_ignore_ascii_case(&p.object("USER"))
                && !sf.role.eq_ignore_ascii_case(&p.object("ROLE"))
                && credential != std::path::Path::new(&key)
                && (sf.stage.bucket != p.cfg.shared.stage.bucket
                    || !(other.starts_with(&prefix) || prefix.starts_with(&other))),
            "shared tenant resource"
        );
    }
    Ok(())
}

pub async fn change(
    p: &Placement<'_>,
    job: &Job,
    change: Change,
    reservations: &[String],
) -> Result<Option<String>, Failure> {
    if !job.matches(p) {
        return Err(Failure::Stop("placement_changed"));
    }
    let mut db = p.connect().await.map_err(|error| {
        source_failure(p, "connect", &error);
        Failure::Retry("source_unavailable")
    })?;
    let tx = db.transaction().await?;
    let revision = match apply(&tx, p, job, change, reservations).await {
        Ok(revision) => revision,
        Err(failure) => {
            tx.rollback().await?;
            return Err(failure);
        }
    };
    tx.commit().await?;
    Ok(revision)
}

async fn apply(
    tx: &tokio_postgres::Transaction<'_>,
    p: &Placement<'_>,
    job: &Job,
    change: Change,
    reservations: &[String],
) -> Result<Option<String>, Failure> {
    let schema = quote_ident(&p.source.registry_schema);
    if !matches!(
        change,
        Change::Check | Change::VerifyAbsent | Change::VerifyApplied
    ) {
        tx.batch_execute(&format!(
            "LOCK TABLE {schema}.tenant IN SHARE ROW EXCLUSIVE MODE"
        ))
        .await?;
    }
    let entries = tx
        .query(
            &format!("SELECT id, dbname, spec, state, {REVISION} FROM {schema}.tenant ORDER BY id LIMIT $1"),
            &[&(p.source.capacity as i64 + 1)],
        )
        .await?;
    let mut revision = None;
    let mut rows = Vec::<Row>::with_capacity(entries.len());
    for entry in entries {
        let id: String = entry.try_get(0)?;
        if id == p.id {
            revision = Some(entry.try_get::<_, String>(4)?);
        }
        rows.push((id, entry.try_get(1)?, entry.try_get(2)?, entry.try_get(3)?));
    }
    if rows.len() > p.source.capacity {
        return Err(Failure::Stop("capacity_exceeded"));
    }
    let current = rows
        .iter()
        .position(|r| r.0 == p.id)
        .map(|i| rows.swap_remove(i));
    let conflict = Failure::Stop("registry_conflict");
    if change != Change::Detach {
        disjoint(p, &rows).map_err(|_| conflict)?;
    }
    if change == Change::VerifyAbsent {
        if current.is_some() || rows.iter().any(|r| r.1 == p.dbname) {
            return Err(conflict);
        }
        return Ok(None);
    }
    if let Some((_, dbname, spec, _)) = &current {
        if dbname != p.dbname
            || (spec != &job.plan.spec && job.applied.as_ref().is_none_or(|old| old.spec != *spec))
            || (change == Change::Check && job.applied.is_none())
        {
            return Err(conflict);
        }
    } else if !matches!(change, Change::Check | Change::Register | Change::Remove)
        || (change == Change::Check && job.applied.is_some())
    {
        return Err(conflict);
    }
    if rows.iter().any(|r| r.1 == p.dbname) {
        return Err(conflict);
    }
    if change == Change::VerifyApplied {
        let expected = if job.detached { "detached" } else { "active" };
        if revision != job.registry_revision
            || current.is_none_or(|row| row.2 != job.plan.spec || row.3 != expected)
        {
            return Err(conflict);
        }
        return Ok(None);
    }
    if change == Change::Remove {
        if let Some((_, _, spec, state)) = current
            && (state != "detached" || revision != job.registry_revision || tx.execute(
                &format!("DELETE FROM {schema}.tenant WHERE id=$1 AND dbname=$2 AND spec=$3 AND state='detached'"),
                &[&p.id, &p.dbname, &spec],
            ).await? != 1) {
            return Err(conflict);
        }
        return Ok(None);
    }
    let mut next = candidate(p, job);
    let state = current.as_ref().map(|row| row.3.as_str());
    if change == Change::Update && state != Some(if job.detached { "detached" } else { "active" }) {
        return Err(conflict);
    }
    if change == Change::Detach {
        next.2 = current.as_ref().ok_or(conflict)?.2.clone();
    } else {
        if rows.len() >= p.source.capacity {
            return Err(Failure::Stop("capacity_exceeded"));
        }
        if job.applied.is_none() {
            let occupied = rows
                .iter()
                .map(|r| &r.0)
                .chain(reservations.iter())
                .filter(|id| id.as_str() != p.id)
                .collect::<std::collections::BTreeSet<_>>();
            if occupied.len() >= p.source.limit() {
                return Err(Failure::Stop("capacity_exceeded"));
            }
        }
        let present = tx
            .query_opt(
                "SELECT 1 FROM pg_database WHERE datname=$1 AND datallowconn AND NOT datistemplate",
                &[&p.dbname],
            )
            .await?;
        if present.is_none() {
            return Err(Failure::Stop("database_not_found"));
        }
        if change == Change::Register && state == Some("active") {
            return Err(conflict);
        }
        if change == Change::Update {
            next.3 = state.ok_or(conflict)?.into();
        } else if change == Change::Activate {
            next.3 = "active".into();
        }
        rows.push(next.clone());
        let invalid = |error: anyhow::Error| {
            source_failure(p, "validate", &error);
            Failure::Stop("invalid_registry_spec")
        };
        let root = document(p, &rows).map_err(invalid)?;
        validate(&root).await.map_err(invalid)?;
        if change == Change::Check {
            return Ok(None);
        }
    }
    let written = if let Some((_, _, old_spec, old_state)) = current {
        tx.query_opt(
            &format!(
                "UPDATE {schema}.tenant SET spec=$1,state=$2,updated_at=now()
                WHERE id=$3 AND dbname=$4 AND spec=$5 AND state=$6
                RETURNING {REVISION}, id, dbname, spec, state"
            ),
            &[&next.2, &next.3, &p.id, &p.dbname, &old_spec, &old_state],
        )
        .await?
    } else {
        tx.query_opt(
            &format!(
                "INSERT INTO {schema}.tenant (id,dbname,spec,state) VALUES ($1,$2,$3,'detached')
                RETURNING {REVISION}, id, dbname, spec, state"
            ),
            &[&p.id, &p.dbname, &next.2],
        )
        .await?
    }
    .ok_or(conflict)?;
    if (
        written.try_get(1)?,
        written.try_get(2)?,
        written.try_get(3)?,
        written.try_get(4)?,
    ) != next
    {
        return Err(conflict);
    }
    Ok(Some(written.try_get(0)?))
}
