//! WAL-ordered TRUNCATE publication and physical relation handoff.

use super::*;
use crate::snowflake::state::GenerationPhase;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct TruncateBarrier {
    operation_id: String,
    record_lsn: u64,
    old_physical: String,
    new_physical: Option<String>,
}

impl SnowflakeRuntime {
    pub(crate) fn defer_truncate_setup(&self, desc: &RelDescriptor) -> Result<bool> {
        let Some(bytes) = self.state.get_metadata(&truncate_barrier_key(desc.oid))? else {
            return Ok(false);
        };
        let barrier: TruncateBarrier = serde_json::from_slice(&bytes)?;
        if barrier.new_physical.is_some() || barrier.old_physical == format!("{:?}", desc.rfn) {
            return Ok(false);
        }
        if let Some(record) = self.state.generation(&barrier.operation_id)? {
            if record.phase == GenerationPhase::Replayed {
                return Ok(false);
            }
            ensure!(
                record.relation_oid == desc.oid
                    && record.snapshot_lsn == barrier.record_lsn
                    && matches!(
                        record.phase,
                        GenerationPhase::Prepared
                            | GenerationPhase::Loaded
                            | GenerationPhase::Published
                    ),
                "TRUNCATE generation mismatch"
            );
        }
        ensure!(
            barrier.record_lsn != 0
                && barrier.operation_id
                    == truncate_operation_id(&self.source_identity, desc.oid, barrier.record_lsn)
                && self
                    .state
                    .get_metadata(&format!("truncate-generation/{}", barrier.operation_id))?
                    .as_deref()
                    == Some(barrier.record_lsn.to_le_bytes().as_slice())
                && self.state.get_metadata(&physical_key(desc.oid))?.as_deref()
                    == Some(barrier.old_physical.as_bytes()),
            "TRUNCATE relation handoff mismatch"
        );
        Ok(true)
    }

    pub(super) fn recovered_truncates(&self) -> Result<HashMap<u32, RecoveredRelation>> {
        let mut recovered = HashMap::new();
        for (oid, barrier) in self
            .state
            .relation_journals::<TruncateBarrier>("truncate-barrier")?
        {
            if let Some(generation) = self.state.generation(&barrier.operation_id)?
                && generation.phase == GenerationPhase::Replayed
            {
                ensure!(
                    generation.relation_oid == oid && generation.snapshot_lsn == barrier.record_lsn,
                    "TRUNCATE generation mismatch"
                );
                recovered.insert(
                    oid,
                    RecoveredRelation {
                        truncate_record: barrier.record_lsn,
                        ..Default::default()
                    },
                );
            }
        }
        Ok(recovered)
    }

    pub async fn truncate_at(&self, desc: &RelDescriptor, record_lsn: u64) -> Result<()> {
        self.quiesce().await?;
        ensure!(record_lsn != 0, "TRUNCATE WAL record LSN is missing");
        let operation_id = truncate_operation_id(&self.source_identity, desc.oid, record_lsn);
        if let Some(record) = self.state.generation(&operation_id)?
            && record.phase == GenerationPhase::Replayed
        {
            ensure!(
                record.relation_oid == desc.oid && record.snapshot_lsn == record_lsn,
                "conflicting TRUNCATE operation retry"
            );
            return Ok(());
        }
        let marker_key = format!("truncate-generation/{operation_id}");
        self.state
            .put_metadata(&marker_key, &record_lsn.to_le_bytes())?;
        self.register_truncate_barrier(desc, record_lsn, &operation_id)?;
        crash_at!(TruncateRegistered);
        let record = self
            .prepare_storage(desc, record_lsn, &operation_id)
            .await?;
        match record.phase {
            GenerationPhase::Prepared | GenerationPhase::Loaded => {
                self.mark_snapshot_loaded(desc, &operation_id, &[], true)
                    .await?;
            }
            GenerationPhase::Published | GenerationPhase::Replayed => {}
            GenerationPhase::Aborted | GenerationPhase::Retired => {
                bail!("TRUNCATE generation cannot be resumed in this phase")
            }
        }
        self.publish_loaded(desc, &operation_id).await
    }

    /// Called by `lineage` for every descriptor. A changed relfilenode is
    /// accepted once, and only after its exact TRUNCATE generation is public.
    pub fn lineage_with_truncate_barrier(&self, desc: &RelDescriptor) -> Result<(u64, u64)> {
        let key = physical_key(desc.oid);
        let physical = format!("{:?}", desc.rfn);
        let Some(stored) = self.state.get_metadata(&key)? else {
            self.state.put_metadata(&key, physical.as_bytes())?;
            return Ok((u64::from(desc.rfn.rel_node), 0));
        };
        let stored = std::str::from_utf8(&stored).context("stored relation identity is invalid")?;
        let barrier_key = truncate_barrier_key(desc.oid);
        let barrier_bytes = self.state.get_metadata(&barrier_key)?;
        if stored == physical {
            if let Some(bytes) = barrier_bytes {
                let mut barrier: TruncateBarrier = serde_json::from_slice(&bytes)?;
                if barrier.new_physical.is_none() && barrier.old_physical != physical {
                    barrier.new_physical = Some(physical.clone());
                    ensure!(
                        self.state.compare_exchange_metadata(
                            &barrier_key,
                            Some(&bytes),
                            &serde_json::to_vec(&barrier)?
                        )?,
                        "TRUNCATE relation handoff changed concurrently"
                    );
                    crash_at!(TruncateHandedOff);
                }
            }
            return Ok((u64::from(desc.rfn.rel_node), 0));
        }
        // A finished handoff guards only the storage it retired: returning to
        // it would let pre-TRUNCATE rows back in
        let barrier_bytes = match barrier_bytes {
            Some(bytes) => {
                let barrier: TruncateBarrier = serde_json::from_slice(&bytes)?;
                ensure!(
                    barrier.old_physical != physical,
                    "relation returned to storage its TRUNCATE retired"
                );
                barrier.new_physical.is_none().then_some(bytes)
            }
            None => None,
        };
        let Some(bytes) = barrier_bytes else {
            // No TRUNCATE registered its barrier ahead of this storage, and a
            // TRUNCATE always does (it replays in WAL order before any row of
            // the new file): this is a rewrite that keeps every row
            // (VACUUM FULL, CLUSTER). Rows only change incarnation, which
            // feeds event ids, not keys, so the current state stays valid
            ensure!(
                self.state.compare_exchange_metadata(
                    &key,
                    Some(stored.as_bytes()),
                    physical.as_bytes()
                )?,
                "physical relation identity changed concurrently"
            );
            tracing::info!(
                target: "walshadow::snowflake",
                tenant = self.tenant(),
                schema = %desc.rel_name.namespace,
                table = %desc.rel_name.name,
                from = stored,
                to = %physical,
                "relation storage rewritten; rows keep their state",
            );
            return Ok((u64::from(desc.rfn.rel_node), 0));
        };
        let mut barrier: TruncateBarrier = serde_json::from_slice(&bytes)?;
        ensure!(
            barrier.old_physical == stored && barrier.new_physical.is_none(),
            "physical relation changed outside its one-time TRUNCATE handoff"
        );
        let generation = self
            .state
            .generation(&barrier.operation_id)?
            .context("TRUNCATE generation journal missing")?;
        ensure!(
            generation.phase == GenerationPhase::Replayed
                && generation.relation_oid == desc.oid
                && generation.snapshot_lsn == barrier.record_lsn,
            "physical relation rotated before TRUNCATE publication"
        );
        ensure!(
            self.state.compare_exchange_metadata(
                &key,
                Some(stored.as_bytes()),
                physical.as_bytes()
            )?,
            "physical relation identity changed concurrently"
        );
        crash_at!(TruncateRotated);
        barrier.new_physical = Some(physical);
        ensure!(
            self.state.compare_exchange_metadata(
                &barrier_key,
                Some(&bytes),
                &serde_json::to_vec(&barrier)?
            )?,
            "TRUNCATE relation handoff changed concurrently"
        );
        crash_at!(TruncateHandedOff);
        Ok((u64::from(desc.rfn.rel_node), 0))
    }

    fn register_truncate_barrier(
        &self,
        desc: &RelDescriptor,
        record_lsn: u64,
        operation_id: &str,
    ) -> Result<()> {
        let key = truncate_barrier_key(desc.oid);
        if let Some(bytes) = self.state.get_metadata(&key)? {
            let old: TruncateBarrier = serde_json::from_slice(&bytes)?;
            if old.operation_id == operation_id {
                ensure!(
                    old.record_lsn == record_lsn
                        && old.new_physical.is_none()
                        && self.state.get_metadata(&physical_key(desc.oid))?.as_deref()
                            == Some(old.old_physical.as_bytes()),
                    "conflicting TRUNCATE retry"
                );
                return Ok(());
            }
        }
        self.lineage_with_truncate_barrier(desc)?;
        let old_physical = format!("{:?}", desc.rfn);
        let next = TruncateBarrier {
            operation_id: operation_id.into(),
            record_lsn,
            old_physical: old_physical.clone(),
            new_physical: None,
        };
        loop {
            let previous = self.state.get_metadata(&key)?;
            if let Some(bytes) = &previous {
                let old: TruncateBarrier = serde_json::from_slice(bytes)?;
                ensure!(
                    old.record_lsn < record_lsn,
                    "TRUNCATE barriers are out of WAL order"
                );
                let generation = self
                    .state
                    .generation(&old.operation_id)?
                    .context("prior TRUNCATE journal missing")?;
                ensure!(
                    generation.phase == GenerationPhase::Replayed,
                    "prior TRUNCATE publication is incomplete"
                );
                ensure!(
                    old.new_physical.as_deref() == Some(old_physical.as_str()),
                    "prior TRUNCATE physical handoff is incomplete"
                );
            }
            if self.state.compare_exchange_metadata(
                &key,
                previous.as_deref(),
                &serde_json::to_vec(&next)?,
            )? {
                return Ok(());
            }
        }
    }
}

fn truncate_operation_id(source_identity: &str, oid: u32, record_lsn: u64) -> String {
    let digest = Sha256::digest(format!("truncate/{source_identity}/{oid}/{record_lsn}"));
    format!("truncate_{}", &hex::encode(digest)[..40])
}

fn truncate_barrier_key(oid: u32) -> String {
    format!("truncate-barrier/{oid}")
}
fn physical_key(oid: u32) -> String {
    format!("relation-physical/{oid}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{RelName, ReplIdent};
    use crate::snowflake::state::StateIdentity;
    use serde_json::json;
    use walrus::pg::walparser::RelFileNode;

    #[test]
    fn truncate_operation_is_stable_and_wal_scoped() {
        assert_eq!(
            truncate_operation_id("s", 1, 10),
            truncate_operation_id("s", 1, 10)
        );
        assert_ne!(
            truncate_operation_id("s", 1, 10),
            truncate_operation_id("s", 1, 11)
        );
        assert_ne!(
            truncate_operation_id("s", 1, 10),
            truncate_operation_id("s", 2, 10)
        );
    }

    #[tokio::test]
    async fn aborted_truncate_cannot_defer_storage_setup() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
        let mut desc = crate::snowflake::test_support::desc("t", vec![], None);
        let op = truncate_operation_id("1", desc.oid, 100);
        runtime
            .state
            .put_metadata(&format!("truncate-generation/{op}"), &100u64.to_le_bytes())?;
        runtime.register_truncate_barrier(&desc, 100, &op)?;
        runtime
            .state
            .prepare_generation(&op, desc.oid, 100, "schema")?;
        runtime.state.abort_generation(&op)?;
        desc.rfn.rel_node += 1;
        let error = runtime.defer_truncate_setup(&desc).unwrap_err();
        assert!(error.to_string().contains("TRUNCATE generation mismatch"));
        Ok(())
    }

    #[test]
    fn physical_handoff_requires_published_barrier_and_rotates_once() {
        let dir = tempfile::tempdir().unwrap();
        let config: SnowflakeConfig = serde_json::from_value(json!({
            "account_url":"https://test.snowflakecomputing.com", "user":"USER", "role":"ROLE", "warehouse":"WH", "database":"DB",
            "auth":{"method":"oauth","token_file":"unused"},
            "state":{"directory":dir.path(),"max_bytes":1_000_000},
            "stage":{"bucket":"test","region":"us-east-1","prefix":"test/","name":"DB.INTERNAL.STAGE"}
        })).unwrap();
        let state = Arc::new(
            StateStore::open(
                dir.path(),
                StateIdentity {
                    source_system_id: 1,
                    destination_fingerprint: "test".into(),
                },
                1_000_000,
            )
            .unwrap(),
        );
        let runtime = SnowflakeRuntime {
            http: SnowflakeHttp::new(config.http_config().unwrap()).unwrap(),
            config,
            retries: Arc::new(Retries::new("acme", state.delivery.clone())),
            state,
            source_identity: "1".into(),
            stage: OnceCell::new(),
            tables: Mutex::new(HashMap::new()),
            channels: Mutex::new(HashMap::new()),
            ready: Mutex::new(HashMap::new()),
            recovered: Default::default(),
            shared_ddl: Mutex::new(std::collections::HashSet::new()),
            in_flight: Semaphore::new(1),
            merge_in_flight: Semaphore::new(1),
            merge_notifies: Mutex::new(HashMap::new()),
            appliers: std::sync::OnceLock::new(),
            output: std::sync::OnceLock::new(),
            outstanding: std::sync::atomic::AtomicU64::new(0),
            applied: Notify::new(),
            landed: Default::default(),
            last_cleanup: Default::default(),
        };
        let mut desc = RelDescriptor {
            ancestors: Vec::new(),
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: 1,
            },
            oid: 17,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", "t"),
            kind: b'r',
            persistence: b'p',
            replident: ReplIdent::Nothing,
            attributes: vec![],
        };
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
        // A rewrite with no TRUNCATE barrier (VACUUM FULL, CLUSTER) keeps rows
        desc.rfn.rel_node = 2;
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
        let original = desc.clone();
        desc.rfn.rel_node = 5;
        let op = truncate_operation_id("1", desc.oid, 100);
        assert!(!runtime.defer_truncate_setup(&desc).unwrap());
        runtime
            .register_truncate_barrier(&original, 100, &op)
            .unwrap();
        assert!(runtime.defer_truncate_setup(&desc).is_err());
        runtime
            .state
            .put_metadata(&format!("truncate-generation/{op}"), &100u64.to_le_bytes())
            .unwrap();
        assert!(!runtime.defer_truncate_setup(&original).unwrap());
        assert!(runtime.defer_truncate_setup(&desc).unwrap());
        assert!(runtime.lineage_with_truncate_barrier(&desc).is_err());
        runtime
            .state
            .prepare_generation(&op, desc.oid, 100, "schema")
            .unwrap();
        runtime
            .register_truncate_barrier(&original, 100, &op)
            .unwrap();
        assert!(runtime.defer_truncate_setup(&desc).unwrap());
        assert!(runtime.lineage_with_truncate_barrier(&desc).is_err());
        runtime.state.mark_generation_loaded(&op).unwrap();
        runtime.state.mark_generation_published(&op).unwrap();
        assert!(runtime.recovered_truncates().unwrap().is_empty());
        runtime.state.mark_generation_replayed(&op).unwrap();
        assert!(!runtime.defer_truncate_setup(&desc).unwrap());
        let recovered = runtime.recovered_truncates().unwrap();
        assert_eq!(recovered[&17].truncate_record, 100);
        assert!(runtime.recovered.set(recovered).is_ok());
        assert!(runtime.recovered_descriptor(17, 100));
        assert!(!runtime.recovered_descriptor(17, 101));
        assert!(runtime.before_recovered_barrier(17, 110, 99));
        assert!(!runtime.before_recovered_barrier(17, 110, 100));
        assert!(!runtime.before_recovered_barrier(17, 110, 101));
        assert!(!runtime.before_recovered_barrier(17, 110, 0));
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
        // The storage a TRUNCATE retired never comes back
        assert!(runtime.lineage_with_truncate_barrier(&original).is_err());
        let next = truncate_operation_id("1", desc.oid, 200);
        assert!(runtime.register_truncate_barrier(&desc, 99, &next).is_err());
        runtime
            .register_truncate_barrier(&desc, 200, &next)
            .unwrap();
        runtime
            .state
            .prepare_generation(&next, desc.oid, 200, "schema")
            .unwrap();
        runtime.state.mark_generation_loaded(&next).unwrap();
        runtime.state.mark_generation_published(&next).unwrap();
        runtime.state.mark_generation_replayed(&next).unwrap();
        let second = desc.clone();
        desc.rfn.rel_node = 6;
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
        assert!(runtime.lineage_with_truncate_barrier(&second).is_err());
        assert_eq!(
            runtime.recovered_truncates().unwrap()[&17].truncate_record,
            200
        );
        // A later rewrite after the finished handoff is accepted
        desc.rfn.rel_node = 3;
        runtime.lineage_with_truncate_barrier(&desc).unwrap();
    }
}
