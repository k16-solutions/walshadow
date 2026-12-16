use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Row, Transaction};
use toml::{Table, Value};

use super::audit;
use super::check::{DestinationValidator, Destinations, extract_error_key};
use super::{RegistryRow, TenantDecl, TenantsConfig, decl_from_row, registry_ddl};
use crate::emitter_config::{load_merged_with, merge_tables};
use crate::metrics::MetricsRegistry;
use crate::snowflake::Keyed;

const SQL_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_VALIDATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(super) const MIRROR: &str = "70-registry.toml";

pub(super) enum Change<'a> {
    Put(&'a TenantDecl),
    Remove(&'a str),
    State(&'a str, &'a str),
}

fn registry_row(row: &Row) -> RegistryRow {
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

impl<'a> Change<'a> {
    pub(super) fn id(&self) -> &'a str {
        match *self {
            Self::Put(decl) => &decl.id,
            Self::Remove(id) | Self::State(id, _) => id,
        }
    }

    async fn apply(&self, tx: &Transaction<'_>, schema: &str) -> Result<audit::SqlEdit> {
        let s = crate::pg::quote_ident(schema);
        let id = self.id();
        let lock =
            format!("SELECT id, dbname, spec, state FROM {s}.tenant WHERE id = $1 FOR UPDATE");
        let mut before = tx.query_opt(&lock, &[&id]).await?;
        let count = match *self {
            Self::Put(decl) => {
                let state = match decl.desired {
                    super::Desired::Active => "active",
                    super::Desired::Detached => "detached",
                };
                let spec = toml::to_string(&decl.spec())?;
                let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
                    &[&id, &decl.dbname, &spec, &state];
                if before.is_none() {
                    let inserted = tx
                        .execute(
                            &format!(
                                "INSERT INTO {s}.tenant (id, dbname, spec, state, updated_at) \
                                 VALUES ($1, $2, $3, $4, now()) ON CONFLICT (id) DO NOTHING"
                            ),
                            params,
                        )
                        .await
                        .context("insert registry row")?;
                    if inserted == 1 {
                        return Ok(audit::SqlEdit {
                            id: id.into(),
                            before: None,
                        });
                    }
                    before = tx.query_opt(&lock, &[&id]).await?;
                }
                ensure!(before.is_some(), "no tenant {id} in SQL registry");
                tx.execute(
                    &format!(
                        "UPDATE {s}.tenant SET dbname = $2, spec = $3, state = $4, \
                         updated_at = now() WHERE id = $1"
                    ),
                    params,
                )
                .await
                .context("update registry row")?
            }
            _ if before.is_none() => anyhow::bail!("no tenant {id} in SQL registry"),
            Self::Remove(id) => {
                tx.execute(&format!("DELETE FROM {s}.tenant WHERE id = $1"), &[&id])
                    .await?
            }
            Self::State(id, state) => {
                tx.execute(
                    &format!("UPDATE {s}.tenant SET state = $2, updated_at = now() WHERE id = $1"),
                    &[&id, &state],
                )
                .await?
            }
        };
        ensure!(count == 1, "no tenant {id} in SQL registry");
        Ok(audit::SqlEdit {
            id: id.into(),
            before: before.as_ref().map(registry_row),
        })
    }
}

enum Committed<P> {
    Poll(P),
    Edit(Box<Mirror>),
}

impl<P: Future<Output = Result<Mirror>>> Committed<P> {
    async fn into_mirror(self) -> Result<Mirror> {
        match self {
            Self::Poll(prepare) => tokio::time::timeout(POLL_VALIDATION_TIMEOUT, prepare)
                .await
                .context("tenant registry validation timed out")?,
            Self::Edit(mirror) => Ok(*mirror),
        }
    }
}

pub(super) async fn snapshot(
    config: &Path,
    cli_base: &Table,
    schema: &str,
    root: Table,
    destinations: Destinations,
    change: Option<Change<'_>>,
) -> Result<Mirror> {
    let source = crate::control::pg_source(&root)?;
    let sql = async {
        let (mut client, connection) = crate::source_feed::sql_connection(&source.to_pg_config())
            .await
            .map_err(|_| anyhow!("connect to tenant registry failed"))?;
        let transaction = async move {
            let tx = client.transaction().await?;
            tx.batch_execute(&format!(
                "SET LOCAL statement_timeout = '2s'; \
                 SET LOCAL idle_in_transaction_session_timeout = '{}s';",
                SQL_TIMEOUT.as_secs(),
            ))
            .await?;
            let s = crate::pg::quote_ident(schema);
            let privileges = tx
                .query_opt(
                    "SELECT EXISTS (SELECT FROM pg_catalog.aclexplode(c.relacl) a \
                                WHERE a.grantee = 0 AND a.grantor = c.relowner) \
                     OR EXISTS (SELECT FROM pg_catalog.pg_attribute col, \
                                pg_catalog.aclexplode(col.attacl) a \
                                WHERE col.attrelid = c.oid AND a.grantee = 0 \
                                  AND a.grantor = c.relowner) \
                 FROM pg_catalog.pg_class c WHERE c.oid = pg_catalog.to_regclass($1)",
                    &[&format!("{s}.tenant")],
                )
                .await?;
            if privileges.is_none_or(|row| row.get::<_, bool>(0)) {
                tx.batch_execute(&registry_ddl(schema)).await?;
            }
            let edit = if let Some(change) = change {
                let edit = change.apply(&tx, schema).await?;
                tx.batch_execute("SET CONSTRAINTS ALL IMMEDIATE").await?;
                Some(edit)
            } else {
                None
            };
            let rows = tx
                .query(
                    &format!(
                        "SELECT id, dbname, spec, state, \
                         xmin::text || ':' || extract(epoch FROM updated_at)::text \
                         FROM {s}.tenant ORDER BY id"
                    ),
                    &[],
                )
                .await?;
            let rows = rows
                .iter()
                .map(|row| (registry_row(row), row.get(4)))
                .collect();
            let poll = edit.is_none();
            let prepare = Mirror::prepare(config, cli_base, schema, root, rows, destinations, edit);
            if poll {
                tx.commit().await?;
                return Ok(Committed::Poll(prepare));
            }
            let mirror = prepare.await?;
            if let Some(edit) = &mirror.edit
                && let Some(reason) = mirror.rejected.get(&edit.id)
            {
                anyhow::bail!("rejected registry tenant {}: {reason}", edit.id);
            }
            tx.commit().await?;
            Ok(Committed::Edit(Box::new(mirror)))
        };
        tokio::try_join!(transaction, async {
            connection.await.map_err(anyhow::Error::from)
        })
        .map(|(committed, ())| committed)
        .map_err(|error| {
            let Some(pg) = error.downcast_ref::<tokio_postgres::Error>() else {
                return error;
            };
            match pg.code() {
                Some(&SqlState::QUERY_CANCELED) => anyhow!("tenant registry SQL timed out"),
                Some(code) => anyhow!("tenant registry SQL failed (SQLSTATE {})", code.code()),
                None => anyhow!("tenant registry connection failed"),
            }
        })
    };
    let committed = tokio::time::timeout(SQL_TIMEOUT, sql)
        .await
        .context("tenant registry SQL timed out")??;
    committed.into_mirror().await
}

type Rejections = BTreeMap<String, &'static str>;

pub(super) struct Mirror {
    schema: String,
    text: Option<String>,
    prior: audit::Pending,
    fragment: Table,
    edit: Option<audit::SqlEdit>,
    accepted: BTreeMap<String, (String, TenantDecl)>,
    rejected: Rejections,
}

impl Mirror {
    pub(super) async fn prepare(
        config: &Path,
        cli_base: &Table,
        schema: &str,
        root: Table,
        rows: Vec<(RegistryRow, String)>,
        destinations: Destinations,
        edit: Option<audit::SqlEdit>,
    ) -> Result<Self> {
        let path = config.with_extension("d").join(MIRROR);
        let previous = match tokio::fs::read_to_string(&path).await {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(e.into()),
        };
        let prior: Table = toml::from_str(&previous).context("parse registry mirror")?;
        let mut proposed = Table::new();
        let mut declarations = BTreeMap::new();
        let mut accepted = BTreeMap::new();
        for (row, revision) in rows {
            let decl = decl_from_row(&row);
            if let Ok(decl) = &decl {
                merge_tables(&mut proposed, decl.to_fragment());
                accepted.insert(row.0.clone(), (revision, decl.clone()));
            }
            declarations.insert(row.0, decl);
        }
        let mut merged = cli_base.clone();
        merge_tables(
            &mut merged,
            load_merged_with(config, Some((&path, &proposed))).await?,
        );
        let mut operators = cli_base.clone();
        merge_tables(
            &mut operators,
            load_merged_with(config, Some((&path, &Table::new()))).await?,
        );
        let (mirror, rejected, prior) = tokio::task::spawn_blocking(move || {
            select_rows(merged, root, prior, operators, declarations, destinations)
        })
        .await??;
        if !rejected.is_empty() {
            accepted.retain(|id, _| !rejected.contains_key(id));
            let mut preview = cli_base.clone();
            merge_tables(
                &mut preview,
                load_merged_with(config, Some((&path, &mirror))).await?,
            );
            super::check::validate_async(&preview).await?;
        }
        let text = format!(
            "# Mirror of {schema}.tenant, rewritten by walshadow; edit the table, not this file\n{}",
            toml::to_string(&mirror)?
        );
        Ok(Self {
            schema: schema.to_owned(),
            text: (text != previous).then_some(text),
            prior,
            fragment: mirror,
            edit,
            accepted,
            rejected,
        })
    }

    pub(super) async fn publish(
        self,
        config: &Path,
        metrics: &MetricsRegistry,
        pending: &mut Option<audit::Pending>,
    ) -> Result<bool> {
        let changed = self.text.is_some() || pending.is_some();
        let publication = pending.get_or_insert(self.prior);
        if let Some(edit) = self.edit {
            let diff = publication.account(&edit, &self.fragment);
            audit::tenant_saved(|_| diff);
        }
        if changed {
            let mut last = metrics.registry.write().await;
            let same_schema = last.schema == self.schema;
            last.accepted
                .retain(|id, row| same_schema && self.accepted.get(id) == Some(row));
            drop(last);
            let dir = config.with_extension("d");
            if let Some(text) = self.text {
                tokio::fs::create_dir_all(&dir).await?;
                crate::fs::write_and_rename(&dir, MIRROR, text.as_bytes()).await?;
            }
            crate::fs::fsync_dir(&dir).await?;
            publication.published(&self.fragment);
        }
        *pending = None;
        let mut last = metrics.registry.write().await;
        for (id, reason) in &self.rejected {
            if last.rejected.get(id) != Some(reason) {
                tracing::warn!(target: "walshadow::tenant", tenant = ?id, reason, "rejected tenant registry row");
            }
        }
        last.schema = self.schema;
        last.accepted = self.accepted;
        last.rejected = self.rejected;
        Ok(changed)
    }
}

fn reason(error: &anyhow::Error) -> &'static str {
    match extract_error_key(error)
        .as_deref()
        .and_then(|k| k.rsplit('.').next())
    {
        Some("spec") => "invalid TOML",
        Some("account_url") => "invalid account_url",
        Some("token_file") => "invalid token_file",
        Some("private_key_file") => "invalid private_key_file",
        Some("capacity") => "tenant capacity exceeded",
        Some("dbname") => "invalid or shared source database",
        Some("directory") => "invalid or shared state directory",
        Some("database") => "invalid or shared destination database",
        _ => "invalid tenant configuration",
    }
}

fn declaration(root: &Table, id: &str) -> Result<TenantDecl> {
    let body = root
        .get("tenant")
        .and_then(|t| t.get(id))
        .and_then(Value::as_table)
        .context("missing tenant declaration")?;
    TenantDecl::parse(id, body)
}

struct Selection {
    cluster: Table,
    validator: DestinationValidator,
    capacity: usize,
    databases: BTreeMap<String, String>,
    destinations: Destinations,
}

struct Replacement<'a> {
    raw: &'a TenantDecl,
    dbname: String,
    claims: Destinations,
}

impl Selection {
    fn replacement_group(
        &self,
        id: &str,
        changes: &BTreeMap<&str, Replacement<'_>>,
    ) -> BTreeSet<String> {
        let mut group = BTreeSet::new();
        let mut pending = vec![id.to_owned()];
        while let Some(owner) = pending.pop() {
            if let Some(edit) = changes.get(owner.as_str())
                && group.insert(owner)
            {
                pending.extend(self.databases.get(&edit.dbname).cloned());
                pending.extend(self.destinations.owners(&edit.claims).cloned());
            }
        }
        group
    }

    fn release(&mut self, id: &str) {
        self.databases.retain(|_, owner| owner != id);
        self.destinations.release(id);
    }

    fn retain_previous(&mut self, prior: &Table, root: &Table, id: &str) -> Option<TenantDecl> {
        let old = declaration(prior, id).ok()?;
        let effective = declaration(root, id).ok()?;
        self.admit(&old, &effective, false).ok()?;
        Some(old)
    }

    fn check_override(&self, raw: &TenantDecl, decl: &TenantDecl) -> Result<()> {
        let mut errors = Vec::new();
        if raw != decl {
            Destinations::default().check(&self.validator, &self.cluster, raw, false, &mut errors);
            if let Some(error) = errors.pop() {
                return Err(error);
            }
        }
        Ok(())
    }

    fn admit(&mut self, raw: &TenantDecl, decl: &TenantDecl, replacing: bool) -> Result<()> {
        ensure!(
            replacing || self.databases.len() < self.capacity,
            Keyed::new("tenants.capacity", "tenant capacity exceeded")
        );
        ensure!(
            self.databases
                .get(&decl.dbname)
                .is_none_or(|id| id == &decl.id),
            Keyed::new("dbname", "duplicate source database")
        );
        self.check_override(raw, decl)?;
        let mut errors = Vec::new();
        self.destinations
            .check(&self.validator, &self.cluster, decl, replacing, &mut errors);
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }
        if replacing {
            self.databases.retain(|_, owner| owner != &decl.id);
        }
        self.databases.insert(decl.dbname.clone(), decl.id.clone());
        Ok(())
    }
}

pub(super) fn select_rows(
    merged: Table,
    root: Table,
    prior: Table,
    operators: Table,
    declarations: BTreeMap<String, Result<TenantDecl>>,
    destinations: Destinations,
) -> Result<(Table, Rejections, audit::Pending)> {
    let mut cluster = merged.clone();
    cluster.remove("tenant");
    super::check::validate(&cluster)?;
    let mut selection = Selection {
        validator: DestinationValidator::new(&cluster)?,
        capacity: TenantsConfig::from_table(&cluster)?
            .context("missing [tenants]")?
            .capacity,
        cluster,
        databases: BTreeMap::new(),
        destinations,
    };
    let mut fallbacks = BTreeMap::new();
    if let Some(tenants) = operators.get("tenant") {
        for id in tenants.as_table().context("invalid [tenant]")?.keys() {
            if !declarations.contains_key(id) {
                let decl = declaration(&operators, id)?;
                selection.admit(&decl, &decl, false)?;
            } else if let Ok(decl) = declaration(&operators, id) {
                fallbacks.insert(id.clone(), decl);
            }
        }
    }
    let (overlays, rows): (Vec<_>, Vec<_>) = declarations
        .into_iter()
        .partition(|(id, _)| fallbacks.contains_key(id));
    let mut proposed: BTreeMap<_, _> = overlays
        .iter()
        .filter_map(|(id, result)| {
            let raw = result.as_ref().ok()?;
            let effective = declaration(&merged, id).ok()?;
            Some((id, (raw, effective)))
        })
        .collect();
    let mut reserved = BTreeMap::new();
    loop {
        let mut displaced = Vec::new();
        for id in fallbacks.keys().filter(|id| !proposed.contains_key(id)) {
            if let Some(old) = selection.retain_previous(&prior, &root, id) {
                reserved.insert(id.clone(), Some(old));
            } else {
                displaced.push(id.clone());
            }
        }
        if displaced.is_empty() {
            for (id, _) in &rows {
                if let Some(old) = selection.retain_previous(&prior, &root, id) {
                    reserved.insert(id.clone(), Some(old));
                }
            }
            let before = proposed.len();
            proposed.retain(|id, (raw, effective)| {
                if selection.admit(raw, effective, false).is_err() {
                    return false;
                }
                reserved.insert((*id).clone(), Some((*raw).clone()));
                true
            });
            if proposed.len() == before {
                break;
            }
        }
        reserved.retain(|id, decl| {
            if decl.is_some() {
                selection.release(id);
            }
            decl.is_none()
        });
        for id in displaced {
            let decl = fallbacks.remove(&id).unwrap();
            if selection.admit(&decl, &decl, false).is_ok() {
                reserved.insert(id, None);
            }
        }
    }
    let edits = overlays.iter().chain(&rows);
    let mut changes: BTreeMap<_, _> = edits
        .clone()
        .filter_map(|(id, result)| {
            let old = reserved.get(id)?;
            let raw = result.as_ref().ok()?;
            if old.as_ref() == Some(raw) {
                return None;
            }
            let decl = declaration(&merged, id).ok()?;
            selection.check_override(raw, &decl).ok()?;
            let mut claims = Destinations::default();
            let mut errors = Vec::new();
            claims.check(
                &selection.validator,
                &selection.cluster,
                &decl,
                false,
                &mut errors,
            );
            errors.is_empty().then_some((
                id.as_str(),
                Replacement {
                    raw,
                    dbname: decl.dbname,
                    claims,
                },
            ))
        })
        .collect();
    for (id, _) in edits {
        if changes.len() < 2 {
            break;
        }
        let group = selection.replacement_group(id, &changes);
        if group.len() < 2 {
            continue;
        }
        let previous = (selection.databases.clone(), selection.destinations.clone());
        for owner in &group {
            selection.release(owner);
        }
        if group.iter().all(|owner| {
            let edit = &changes[owner.as_str()];
            selection
                .databases
                .insert(edit.dbname.clone(), owner.clone())
                .is_none()
                && selection.destinations.reserve(&edit.claims)
        }) {
            for owner in group {
                let edit = changes.remove(owner.as_str()).unwrap();
                reserved.insert(owner, Some(edit.raw.clone()));
            }
        } else {
            (selection.databases, selection.destinations) = previous;
        }
    }
    let mut rejected = BTreeMap::new();
    for (id, proposed) in overlays.into_iter().chain(rows) {
        let result = proposed.and_then(|decl| {
            if reserved.get(&id).and_then(Option::as_ref) == Some(&decl) {
                return Ok(());
            }
            let effective = declaration(&merged, &id)?;
            selection.admit(&decl, &effective, reserved.contains_key(&id))?;
            reserved.insert(id.clone(), Some(decl));
            Ok(())
        });
        if let Err(e) = result {
            rejected.insert(id, reason(&e));
        }
    }
    let mut mirror = Table::new();
    for decl in reserved.into_values().flatten() {
        merge_tables(&mut mirror, decl.to_fragment());
    }
    Ok((mirror, rejected, audit::Pending::new(prior)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn poll_validation_has_its_own_deadline_before_publication() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("source.toml");
        let metrics = MetricsRegistry::new();
        let poll = async |delay: Duration, body: &'static str| {
            let mirror = Committed::Poll(async move {
                tokio::time::sleep(delay).await;
                Ok(Mirror {
                    text: Some(body.to_owned()),
                    schema: "walshadow".into(),
                    accepted: BTreeMap::new(),
                    prior: audit::Pending::new(Table::new()),
                    fragment: Table::new(),
                    edit: None,
                    rejected: Rejections::new(),
                })
            })
            .into_mirror()
            .await?;
            mirror.publish(&config, &metrics, &mut None).await
        };
        let extra = Duration::from_secs(1);
        assert!(poll(SQL_TIMEOUT + extra, "accepted").await.unwrap());
        let err = poll(POLL_VALIDATION_TIMEOUT + extra, "too late")
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "tenant registry validation timed out");
        assert_eq!(
            std::fs::read_to_string(config.with_extension("d").join(MIRROR)).unwrap(),
            "accepted"
        );
    }
}
