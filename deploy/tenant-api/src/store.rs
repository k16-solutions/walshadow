use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::{Action, Config, Grant, Selection};
use crate::model::{Command, Job, State, Step};

pub struct Store {
    db: Mutex<Connection>,
    _lock: File,
    pub unauthenticated: AtomicU64,
}

pub enum Request {
    List,
    Get,
    Write(Uuid, Command),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error(pub StatusCode, pub &'static str);

pub const UNAVAILABLE: Error = Error(StatusCode::SERVICE_UNAVAILABLE, "service_unavailable");
pub const DENIED: Error = Error(StatusCode::FORBIDDEN, "denied");
const NOT_FOUND: Error = Error(StatusCode::NOT_FOUND, "not_found");

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        UNAVAILABLE
    }
}

impl From<serde_json::Error> for Error {
    fn from(_: serde_json::Error) -> Self {
        UNAVAILABLE
    }
}

pub struct Call<'a> {
    pub actor: &'a str,
    pub action: &'static str,
    pub target: Option<&'a str>,
    pub request: Result<Request, Error>,
}

fn audit(
    tx: &Transaction<'_>,
    now: i64,
    actor: &str,
    target: Option<&str>,
    action: &str,
    result: &str,
    details: Value,
) -> rusqlite::Result<Value> {
    tx.execute(
        "INSERT INTO audit(at,actor,tenant,action,result,details) VALUES(?,?,?,?,?,?)",
        params![now, actor, target, action, result, details.to_string()],
    )?;
    Ok(json!({
        "event": "tenant_api_audit", "seq": tx.last_insert_rowid(), "at": now,
        "actor": actor, "tenant": target, "action": action, "result": result, "details": details,
    }))
}

fn publish_audit(event: Option<Value>) {
    if let Some(event) = event {
        let _ = writeln!(std::io::stdout().lock(), "{event}");
    }
}

fn get(db: &Connection, id: &str) -> Result<Option<Job>, Error> {
    let raw = db
        .query_row("SELECT body FROM jobs WHERE id=?", [id], |r| {
            r.get::<_, String>(0)
        })
        .optional()?;
    Ok(raw.map(|j| serde_json::from_str(&j)).transpose()?)
}

fn put(tx: &Transaction<'_>, job: &mut Job) -> Result<(), Error> {
    job.revision += 1;
    let changed = tx.execute(
        "INSERT INTO jobs(id,body) VALUES (?,?)
         ON CONFLICT(id) DO UPDATE SET body=excluded.body,busy=0
         ON CONFLICT(dbname) WHERE state!='offboarded' DO NOTHING",
        params![job.id, serde_json::to_string(job)?],
    )?;
    if changed == 0 {
        return Err(Error(StatusCode::CONFLICT, "database_reserved"));
    }
    Ok(())
}

fn reservations(db: &Connection, cluster: &str) -> Result<Vec<String>, Error> {
    let mut query = db.prepare(
        "SELECT id FROM jobs WHERE cluster=? AND state!='offboarded'
         AND NOT (state='failed' AND json_extract(body,'$.applied') IS NULL
             AND json_extract(body,'$.step') IN ('preflight','check_stage'))
         AND json_extract(body,'$.step') NOT IN ('drop','empty_stage','delete_key','await_deletion','await_purge','retire')"
    )?;
    Ok(query
        .query_map([cluster], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

fn allowed_tier(grant: &Grant, tier: &str) -> Result<(), Error> {
    if !grant.tiers.contains(tier) {
        return Err(DENIED);
    }
    Ok(())
}

fn handle(
    tx: &Transaction<'_>,
    cfg: &Config,
    call: &Call<'_>,
    now: i64,
) -> Result<(Value, &'static str), Error> {
    let request = call.request.as_ref().map_err(|e| *e)?;
    let grant = cfg.inventory.callers.get(call.actor).ok_or(DENIED)?;
    if !grant.actions.contains(&Action::Read) {
        return Err(DENIED);
    }
    let visible = |job: &Job| cfg.place(&job.dbname).is_some_and(|p| job.matches(&p));
    if matches!(request, Request::List) {
        let mut jobs = Vec::new();
        for id in &grant.tenants {
            if let Some(job) = get(tx, id)?.filter(visible) {
                jobs.push(job.view(now));
            }
        }
        return Ok((json!({"tenants":jobs}), "ok"));
    }
    let id = call
        .target
        .filter(|id| grant.tenants.contains(*id))
        .ok_or(DENIED)?;
    let current = get(tx, id)?;
    if current.as_ref().is_some_and(|job| !visible(job)) {
        return Err(DENIED);
    }
    let Request::Write(key, command) = request else {
        return Ok((current.ok_or(NOT_FOUND)?.view(now), "ok"));
    };
    let action = match command {
        Command::Create(_) => Action::Create,
        Command::Update(_) => Action::Update,
        Command::Detach => Action::Detach,
        Command::Attach => Action::Attach,
        Command::Offboard => Action::Offboard,
        Command::Retry => current.as_ref().ok_or(NOT_FOUND)?.action,
    };
    if !grant.actions.contains(&action) {
        return Err(DENIED);
    }
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&(id, command))?));
    let previous = tx
        .query_row(
            "SELECT digest FROM requests WHERE actor=? AND key=?",
            params![call.actor, key.to_string()],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    if let Some(previous) = previous {
        if previous != digest {
            return Err(Error(StatusCode::CONFLICT, "idempotency_conflict"));
        }
        match command {
            Command::Create(create) => allowed_tier(grant, &create.tier)?,
            Command::Update(update) if let Some(tier) = &update.tier => allowed_tier(grant, tier)?,
            _ if action.requires_tier() => allowed_tier(
                grant,
                &current.as_ref().ok_or(NOT_FOUND)?.plan.selection.tier,
            )?,
            _ => {}
        }
        return Ok((current.ok_or(NOT_FOUND)?.view(now), "replay"));
    }
    let mut job = if let Command::Create(body) = command {
        let p = cfg
            .place(&body.dbname)
            .filter(|p| p.id == id)
            .ok_or(DENIED)?;
        allowed_tier(grant, &body.tier)?;
        if let Some(old) = &current
            && !(old.state == State::Failed && old.step == Step::Preflight && old.applied.is_none())
        {
            return Err(Error(StatusCode::CONFLICT, "tenant_exists"));
        }
        let selection = Selection {
            tier: body.tier.clone(),
            tables: body.tables.clone(),
        };
        let plan = p
            .plan(selection, None)
            .map_err(|_| Error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_selection"))?;
        let job = Job::new(&p, call.actor, plan, now);
        if let Some(fingerprint) = &job.secondary_fingerprint
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id != ? AND state != 'offboarded'
                    AND (json_extract(body,'$.secondary_fingerprint') = ?
                         OR json_extract(body,'$.public_key') = ?
                         OR json_type(body,'$.secondary_fingerprint') IS NULL))",
                params![id, fingerprint, p.client.secondary_public_key],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(Error(StatusCode::CONFLICT, "key_reserved"));
        }
        job
    } else {
        let mut old = current.ok_or(NOT_FOUND)?;
        let p = cfg.place(&old.dbname).ok_or(DENIED)?;
        old.request(&p, call.actor, command, now)
            .map_err(|e| Error(StatusCode::CONFLICT, e))?;
        if action.requires_tier() {
            allowed_tier(grant, &old.plan.selection.tier)?;
        }
        old
    };
    if job.action == Action::Create && job.applied.is_none() {
        let seats = reservations(tx, &job.cluster)?;
        if !seats.contains(&job.id) && seats.len() >= cfg.inventory.clusters[&job.cluster].limit() {
            return Err(Error(StatusCode::CONFLICT, "capacity_exceeded"));
        }
    }
    put(tx, &mut job)?;
    tx.execute(
        "INSERT INTO requests(actor,key,digest) VALUES (?,?,?)",
        params![call.actor, key.to_string(), digest],
    )?;
    Ok((job.view(now), "accepted"))
}

impl Store {
    pub fn open(path: &Path, environment: &str) -> Result<Self> {
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.with_extension("lock"))?;
        lock.try_lock()?;
        let db = Connection::open(path)?;
        db.execute_batch(include_str!("schema.sql"))?;
        db.execute(
            "INSERT OR IGNORE INTO settings(id,environment) VALUES (1,?)",
            [environment],
        )?;
        let bound: String =
            db.query_row("SELECT environment FROM settings WHERE id=1", [], |r| {
                r.get(0)
            })?;
        anyhow::ensure!(
            bound == environment,
            "journal belongs to another environment"
        );
        db.execute("UPDATE jobs SET busy=0 WHERE busy=1", [])?;
        Ok(Self {
            db: Mutex::new(db),
            _lock: lock,
            unauthenticated: AtomicU64::default(),
        })
    }

    pub fn call(
        &self,
        cfg: &Config,
        call: Call<'_>,
        now: i64,
    ) -> Result<(StatusCode, Value), Error> {
        let mut db = self.db.lock().map_err(|_| UNAVAILABLE)?;
        let tx = db.transaction()?;
        let result = handle(&tx, cfg, &call, now);
        if call.request.is_ok() && matches!(result, Err(UNAVAILABLE)) {
            return Err(UNAVAILABLE);
        }
        let code = match &result {
            Ok((_, code)) => *code,
            Err(e) => e.1,
        };
        let details = if let Ok(Request::Write(key, _)) = &call.request
            && let Ok((view, _)) = &result
        {
            json!({"key":key,"selection":view["selection"],"operation":view["operation"]})
        } else {
            Value::Null
        };
        let event = audit(
            &tx,
            now,
            call.actor,
            call.target,
            call.action,
            code,
            details,
        )?;
        tx.commit()?;
        drop(db);
        publish_audit(Some(event));
        let (value, code) = result?;
        Ok((
            if code == "accepted" {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            },
            value,
        ))
    }

    pub fn take(&self, now: i64) -> Result<Option<(Job, Vec<String>)>, Error> {
        let mut db = self.db.lock().map_err(|_| UNAVAILABLE)?;
        let tx = db.transaction()?;
        let row = tx
            .query_row(
                "SELECT body FROM jobs WHERE busy=0 AND due<=? ORDER BY due,id LIMIT 1",
                [now],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let Some(row) = row else { return Ok(None) };
        let job: Job = serde_json::from_str(&row)?;
        let seats = reservations(&tx, &job.cluster)?;
        tx.execute("UPDATE jobs SET busy=1 WHERE id=?", [&job.id])?;
        let event = if job.step != Step::Monitor {
            Some(audit(
                &tx,
                now,
                &job.actor,
                Some(&job.id),
                "step",
                "started",
                json!({"step":job.step,"revision":job.revision}),
            )?)
        } else {
            None
        };
        tx.commit()?;
        drop(db);
        publish_audit(event);
        Ok(Some((job, seats)))
    }

    pub fn checkpoint(&self, mut job: Job, now: i64) -> Result<(), Error> {
        let mut db = self.db.lock().map_err(|_| UNAVAILABLE)?;
        let tx = db.transaction()?;
        let old = get(&tx, &job.id)?.ok_or(UNAVAILABLE)?;
        if old.revision != job.revision {
            return Ok(());
        }
        if matches!(old.step, Step::Activate | Step::Detach | Step::Update) && old.step != job.step
        {
            job.after = now;
        }
        let event = if old.step != Step::Monitor || old.state != job.state || old.error != job.error
        {
            Some(audit(
                &tx,
                now,
                &job.actor,
                Some(&job.id),
                "step",
                job.error.as_deref().unwrap_or("ok"),
                json!({"step":old.step,"next":job.step,"state":job.state,"revision":job.revision}),
            )?)
        } else {
            None
        };
        put(&tx, &mut job)?;
        tx.commit()?;
        drop(db);
        publish_audit(event);
        Ok(())
    }

    pub fn metrics(&self, now: i64) -> Result<String, Error> {
        let db = self.db.lock().map_err(|_| UNAVAILABLE)?;
        let (failed, age): (i64, i64) = db.query_row(
            "SELECT count(*) FILTER (WHERE state='failed' OR json_extract(body,'$.error')='unexpected_detach'),
             max(0,coalesce(max(? - json_extract(body,'$.started') -
                CASE WHEN json_extract(body,'$.step')='await_deletion' THEN 604800 ELSE 0 END)
                FILTER (WHERE state='registered'
                  OR (state!='failed' AND json_extract(body,'$.step') NOT IN ('idle','monitor'))),0))
             FROM jobs",
            [now], |r| Ok((r.get(0)?, r.get(1)?))
        )?;
        let unauthenticated = self.unauthenticated.load(Ordering::Relaxed);
        Ok(format!(
            "# TYPE walshadow_tenant_api_unauthenticated_total counter\nwalshadow_tenant_api_unauthenticated_total {unauthenticated}\nwalshadow_tenant_api_failed {failed}\nwalshadow_tenant_api_oldest_operation_seconds {age}\n"
        ))
    }
}
