use super::*;
use rocksdb::{DB, IteratorMode, Options};
use serde_json::Value;
use sha2::{Digest, Sha256};
use walshadow::snowflake::{
    generation::GenerationSqlPlan,
    sql::TableSqlPlan,
    state::{GenerationPhase, GenerationRecord, StateIdentity},
    types::TableSchema,
};

fn identity(oid: u32, table: &str) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(&(
        oid, "cdc", table,
    ))?)))
}

fn active(db: &DB, table: &str, record: &GenerationRecord) -> Result<bool> {
    let key = identity(record.relation_oid, table)?;
    Ok(db
        .get(format!("metadata/active-generation/{key}"))?
        .as_deref()
        == Some(record.generation_id.to_le_bytes().as_slice()))
}

fn replay_tables(db: &DB, table: &str, record: &GenerationRecord) -> Result<(String, String)> {
    let key = identity(record.relation_oid, table)?;
    let bytes = db
        .get(format!("metadata/table-schema/{key}"))?
        .context("missing schema")?;
    let schema: TableSchema = serde_json::from_slice(&bytes)?;
    ensure!(schema.relation_oid == record.relation_oid && schema.table == table);
    let owner: StateIdentity =
        serde_json::from_slice(&db.get(b"identity")?.context("missing identity")?)?;
    let base = TableSqlPlan::new(&schema, "WALSHADOW_INTERNAL").map_err(anyhow::Error::msg)?;
    let new = GenerationSqlPlan::new(
        &schema,
        "WALSHADOW_INTERNAL",
        record.generation_id,
        &format!("{}:postgres", owner.source_system_id),
    )
    .map_err(anyhow::Error::msg)?;
    Ok((base.state_table, new.storage_table))
}

fn batch_phase(db: &DB, id: &str) -> Result<Option<BatchPhase>> {
    let Some(bytes) = db.get(format!("batch/{id}"))? else {
        return Ok(None);
    };
    let mut batch: Value = serde_json::from_slice(&bytes)?;
    Ok(Some(serde_json::from_value(batch["phase"].take())?))
}

impl Drill<'_> {
    fn index(&self) -> Result<DB> {
        Ok(DB::open_for_read_only(
            &Options::default(),
            self.state.join("index"),
            false,
        )?)
    }

    fn marker(&self, table: &str) -> Result<String> {
        Ok(self.destination.psql_one(&format!(
            "SELECT obj_description(to_regclass('cdc.{table}'), 'pg_class')"
        ))?)
    }

    pub(super) fn check_delivery(&self, step: Step, events: &[Event]) -> Result<String> {
        let files = fs::read_dir(self.state.join("payloads"))?.collect::<Result<Vec<_>, _>>()?;
        let id = if step == Step::PayloadRemoved {
            ensure!(files.is_empty(), "applied payload still on disk");
            events
                .iter()
                .find_map(|event| match event {
                    Event::Landed(_, id) => Some(id.clone()),
                    _ => None,
                })
                .context("missing landing")?
        } else {
            ensure!(
                files.len() == 1,
                "expected one payload, got {}",
                files.len()
            );
            files[0]
                .path()
                .file_stem()
                .and_then(|name| name.to_str())
                .context("invalid batch filename")?
                .to_owned()
        };
        let db = self.index()?;
        let batch = batch_phase(&db, &id)?;
        if step == Step::PayloadSynced {
            ensure!(
                batch.is_none() && events.is_empty(),
                "batch already enqueued"
            );
            return Ok(id);
        }
        let phase = match step {
            Step::Enqueued | Step::Landed | Step::Staged => BatchPhase::Queued,
            Step::Applied | Step::PayloadRemoved => BatchPhase::Applied,
            _ => BatchPhase::Verified,
        };
        ensure!(batch == Some(phase), "unexpected batch phase {batch:?}");
        ensure!(events.contains(&Event::Verified) == (phase != BatchPhase::Queued));
        Ok(id)
    }

    fn observer(&self) -> Result<DB> {
        DB::open_as_secondary(
            &Options::default(),
            self.state.join("index"),
            self.state.join("observer"),
        )
        .context("open live journal observer")
    }

    pub(super) async fn verified_pair(&mut self) -> Result<()> {
        let journal = self.observer()?;
        self.wait("two verified batches", || {
            journal.try_catch_up_with_primary()?;
            let mut verified = 0;
            for entry in journal.prefix_iterator(b"batch/") {
                let (key, bytes) = entry?;
                if !key.starts_with(b"batch/") {
                    break;
                }
                let manifest: Value = serde_json::from_slice(&bytes)?;
                verified += usize::from(manifest["phase"] == "Verified");
            }
            Ok(verified == 2)
        })
        .await
    }

    pub(super) fn check_partial_group(&self, first: &str, second: &str) -> Result<()> {
        let db = self.index()?;
        ensure!(batch_phase(&db, first)? == Some(BatchPhase::Applied));
        ensure!(batch_phase(&db, second)? == Some(BatchPhase::Verified));
        Ok(())
    }

    pub(super) fn seed_live_replay(&self, op: Operation, oid: u32) -> Result<()> {
        let db = self.observer()?;
        let route = db
            .get(format!("metadata/snapshot-route/{oid}"))?
            .context("missing route")?;
        let id = std::str::from_utf8(&route)?;
        let bytes = db
            .get(format!("generation/{id}"))?
            .context("missing generation")?;
        let record: GenerationRecord = serde_json::from_slice(&bytes)?;
        ensure!(record.operation_id == id && record.relation_oid == oid);
        ensure!(record.phase == GenerationPhase::Loaded);
        let snapshot = op == Operation::Snapshot;
        let table = if snapshot { "items" } else { "discard" };
        let (old, new) = replay_tables(&db, table, &record)?;
        let cutoff = record.snapshot_lsn;
        if snapshot {
            self.destination.psql_one(&format!(
                "INSERT INTO {old} SELECT * FROM {new} WHERE id < 0"
            ))?;
            self.source
                .psql_one(
                    "UPDATE cdc.items SET v = 'live' WHERE id = -1; DELETE FROM cdc.items WHERE id = -2"
                )
                .context("commit live update and deletion before publication")?;
        } else {
            self.source
                .psql_one("INSERT INTO cdc.discard VALUES (-1, 'live')")?;
        }
        let changed = self.destination.psql_one(&format!(
            "WITH changed AS (
                UPDATE {old} SET v = CASE id WHEN -1 THEN 'live' WHEN -3 THEN 'stale' END,
                    _ws_deleted = (id = -2), _ws_load_generation = 0,
                    _ws_event_id = 'live' || id, _ws_row_ordinal = 4294967295,
                    _ws_commit_lsn = CASE WHEN id = -3 AND {snapshot} THEN {cutoff} ELSE {cutoff} + 2 END,
                    _ws_record_lsn = CASE WHEN id = -3 THEN {cutoff}
                        WHEN id = -1 AND {snapshot} THEN {cutoff} - 1 ELSE {cutoff} + 1 END
                WHERE id < 0 RETURNING id
            ) SELECT count(*) FROM changed"
        ))?;
        ensure!(changed == "3", "expected three old rows, got {changed}");
        Ok(())
    }

    pub(super) fn check_phase(&self, op: Operation, oid: u32, step: Step) -> Result<()> {
        let db = self.index()?;
        let (key, table) = match op {
            Operation::Snapshot => ("snapshot-route", "items"),
            Operation::Schema => ("schema-change", "items"),
            Operation::Rename => ("schema-change", "renamed"),
            Operation::Truncate => ("truncate-barrier", "discard"),
            Operation::Drop => ("drop-relation", "discard"),
            _ => bail!("unexpected journal {op:?}"),
        };
        let bytes = db
            .get(format!("metadata/{key}/{oid}"))?
            .context("missing journal")?;
        let id = if op == Operation::Snapshot {
            String::from_utf8(bytes)?
        } else {
            let entry: Value = serde_json::from_slice(&bytes)?;
            if op == Operation::Truncate {
                let old = entry["old_physical"]
                    .as_str()
                    .context("missing old storage")?;
                ensure!(
                    entry["new_physical"].is_null(),
                    "premature TRUNCATE handoff at {step:?}"
                );
                ensure!(
                    db.get(format!("metadata/relation-physical/{oid}"))?
                        .as_deref()
                        == Some(old.as_bytes()),
                    "rotated storage before TRUNCATE replay at {step:?}"
                );
            } else {
                let commit = entry["commit_lsn"].as_u64().context("missing DDL commit")?;
                ensure!(
                    !acknowledged(&self.run.spill_dir.join("manifest.toml"), commit)?,
                    "{step:?} already acknowledged DDL commit {commit}"
                );
            }
            entry["operation_id"]
                .as_str()
                .context("missing operation id")?
                .to_owned()
        };
        if op == Operation::Drop {
            let done = db.get(format!("metadata/drop-complete/{id}"))?;
            let key = identity(oid, table)?;
            let retired = db.get(format!("metadata/schema-retired/{key}"))?;
            ensure!(retired.is_some() == matches!(step, Step::DropRetired | Step::DropComplete));
            ensure!(done.is_some() == (step == Step::DropComplete));
            ensure!(self.marker(table)?.is_empty() == (step != Step::DropRegistered));
            return Ok(());
        }
        let record = db.get(format!("generation/{id}"))?;
        if matches!(step, Step::TruncateRegistered | Step::SchemaRegistered) {
            ensure!(
                record.is_none(),
                "generation allocated before registration hook"
            );
            return Ok(());
        }
        let record: GenerationRecord =
            serde_json::from_slice(&record.context("missing generation")?)?;
        ensure!(record.operation_id == id && record.relation_oid == oid);
        let expected = match step {
            Step::Loaded
            | Step::LiveReplayed
            | Step::ViewSwitched
            | Step::PointerAdvanced
            | Step::ViewRenamed
            | Step::SchemaViewSwitched
            | Step::SchemaPointerAdvanced => GenerationPhase::Loaded,
            Step::Published | Step::SchemaRecorded | Step::RenameTargetRecorded => {
                GenerationPhase::Published
            }
            Step::Replayed => GenerationPhase::Replayed,
            Step::Aborted => GenerationPhase::Aborted,
            _ => GenerationPhase::Prepared,
        };
        ensure!(
            record.phase == expected,
            "{step:?} persisted {:?} instead of {expected:?}",
            record.phase
        );
        let advanced = matches!(step, Step::PointerAdvanced | Step::SchemaPointerAdvanced)
            || matches!(
                expected,
                GenerationPhase::Published | GenerationPhase::Replayed
            );
        ensure!(
            active(&db, table, &record)? == advanced,
            "wrong active pointer at {step:?}"
        );
        let switched = advanced || matches!(step, Step::ViewSwitched | Step::SchemaViewSwitched);
        let marker = self.marker(table)?;
        let owner = format!("walshadow:generation:{}:", record.generation_id);
        ensure!(
            marker.starts_with(&owner) == switched,
            "wrong owner at {step:?}: {marker}"
        );
        if self.step == Step::LiveReplayed {
            let (_, new) = replay_tables(&db, table, &record)?;
            let generation = record.generation_id;
            let rows = self.destination.psql_one(&format!(
                "SELECT count(*) = 2
                    AND count(*) FILTER (WHERE id = -1 AND v = 'live' AND NOT _ws_deleted) = 1
                    AND count(*) FILTER (WHERE id = -2 AND v IS NULL AND _ws_deleted) = 1
                    AND bool_and(_ws_load_generation = {generation} AND _ws_event_id = 'live' || id)
                 FROM {new} WHERE id IN (-1, -2)"
            ))?;
            ensure!(rows == "t", "live update or tombstone missing at {step:?}");
            let stale = self
                .destination
                .psql_one(&format!("SELECT v FROM {new} WHERE id = -3"))?;
            ensure!(
                stale
                    == if op == Operation::Snapshot {
                        "snapshot"
                    } else {
                        ""
                    },
                "replayed stale row at {step:?}: {stale}"
            );
            eprintln!(
                "{step:?} verified {table} generation {generation} update, tombstone and cutoff"
            );
        }
        if step == Step::ViewRenamed {
            ensure!(!marker.is_empty() && self.marker("items")?.is_empty());
        }
        if op == Operation::Rename {
            let new = identity(oid, table)?;
            let old = identity(oid, "items")?;
            let recorded = matches!(step, Step::SchemaRecorded | Step::Replayed);
            ensure!(
                db.get(format!("metadata/table-schema/{new}"))?.is_some()
                    == (recorded || step == Step::RenameTargetRecorded)
            );
            ensure!(db.get(format!("metadata/schema-retired/{old}"))?.is_some() == recorded);
        }
        Ok(())
    }

    pub(super) fn check_journals(&self) -> Result<()> {
        let db = self.index()?;
        let marker = self.marker("renamed")?;
        let mut published = false;
        let mut handed_off = false;
        for entry in db.iterator(IteratorMode::Start) {
            let (key, value) = entry?;
            if let Some(oid) = key.strip_prefix(b"metadata/truncate-barrier/") {
                let oid = std::str::from_utf8(oid)?;
                let barrier: Value = serde_json::from_slice(&value)?;
                let current = barrier["new_physical"]
                    .as_str()
                    .context("unfinished TRUNCATE handoff")?;
                ensure!(barrier["old_physical"] != current);
                ensure!(
                    db.get(format!("metadata/relation-physical/{oid}"))?
                        .as_deref()
                        == Some(current.as_bytes()),
                    "TRUNCATE handoff disagrees with active storage"
                );
                handed_off = true;
            }
            if key.starts_with(b"generation/") && key.as_ref() != b"generation/head" {
                let record: GenerationRecord = serde_json::from_slice(&value)?;
                ensure!(
                    matches!(
                        record.phase,
                        GenerationPhase::Replayed | GenerationPhase::Aborted
                    ),
                    "generation {} left {:?}",
                    record.operation_id,
                    record.phase
                );
                if marker.starts_with(&format!("walshadow:generation:{}:", record.generation_id)) {
                    ensure!(record.phase == GenerationPhase::Replayed);
                    published = active(&db, "renamed", &record)?;
                }
            }
            if key.starts_with(b"batch/") {
                let manifest: Value = serde_json::from_slice(&value)?;
                ensure!(
                    manifest["phase"] == "Applied",
                    "batch still pending: {manifest}"
                );
            }
            if key.starts_with(b"pending/row/") {
                let pending: Value = serde_json::from_slice(&value)?;
                ensure!(
                    pending["phase"] == "Retired" && pending["payload"] == serde_json::json!([])
                );
            }
            if key.as_ref() == b"occupied" || key.as_ref() == b"pending/occupied" {
                ensure!(
                    value.as_ref() == 0_u64.to_le_bytes(),
                    "occupied bytes remain"
                );
            }
        }
        ensure!(published, "public view disagrees with active generation");
        ensure!(handed_off, "missing TRUNCATE handoff");
        ensure!(fs::read_dir(self.state.join("payloads"))?.next().is_none());
        Ok(())
    }
}
