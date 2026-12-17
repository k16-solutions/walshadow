//! Bounded selection of fully ingested live batches for one state-table MERGE.

use crate::snowflake::{
    state::{DurableBatch, StateStore, VerifiedBatch},
    types::TableSchema,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SnapshotTarget {
    pub(super) operation_id: String,
    pub(super) generation_id: u64,
}

pub(super) const MAX_MERGE_BYTES: usize = 64 << 20;

pub(super) async fn select(
    state: Arc<StateStore>,
    first: &DurableBatch,
    schema: &TableSchema,
    snapshot: Option<&SnapshotTarget>,
) -> Result<Vec<VerifiedBatch>> {
    let channel = first.channel.clone();
    let first_id = first.id.clone();
    let first_sequence = first.sequence;
    let schema = schema.clone();
    let snapshot = snapshot.cloned();
    let mut selected = Vec::new();
    let mut bytes = 0;
    let min_sequence = if snapshot.is_some() {
        selected.push(VerifiedBatch {
            id: first.id.clone(),
            sequence: first.sequence,
            expected_rows: first.expected_rows,
        });
        bytes = first.payload.len();
        0
    } else {
        first.sequence
    };
    tokio::task::spawn_blocking(move || {
        state.visit_verified(
            &channel,
            min_sequence,
            MAX_MERGE_BYTES,
            |batch, size, header: PayloadHeader| {
                if header.schema != schema
                    || header.snapshot != snapshot
                    || header.pending_generation.is_some()
                    || (snapshot.is_some() && batch.id == first_id)
                {
                    return;
                }
                bytes = bytes.saturating_add(size);
                if selected.is_empty() || bytes <= MAX_MERGE_BYTES {
                    selected.push(batch);
                }
            },
        )?;
        ensure!(
            selected
                .first()
                .is_some_and(|batch| batch.id == first_id && batch.sequence == first_sequence),
            "verified Snowflake batch missing from its merge candidates"
        );
        Ok(selected)
    })
    .await
    .context("Snowflake merge candidate task")?
}

/// Routing fields of a durable payload; serde skips the row array.
#[derive(Deserialize)]
pub(super) struct PayloadHeader {
    schema: TableSchema,
    #[serde(default)]
    pub(super) snapshot: Option<SnapshotTarget>,
    #[serde(default)]
    pub(super) pending_generation: Option<u64>,
}

pub(super) fn request_id(state_table: &str, batches: &[VerifiedBatch]) -> Uuid {
    let mut ids = batches.iter().map(|b| b.id.as_str()).collect::<Vec<_>>();
    ids.sort_unstable();
    let mut hash = Sha256::new();
    for part in std::iter::once(state_table).chain(ids) {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::super::Payload;
    use super::*;

    fn schema() -> TableSchema {
        TableSchema {
            database: "PUBLIC".into(),
            table: "T".into(),
            columns: vec![],
            key_indexes: vec![],
            relation_oid: 1,
        }
    }

    fn batch(id: &str, sequence: u64, snapshot: bool) -> DurableBatch {
        let payload = Payload {
            schema: schema(),
            rows: vec![],
            snapshot: snapshot.then(|| SnapshotTarget {
                operation_id: "snapshot".into(),
                generation_id: 1,
            }),
            pending_generation: None,
        };
        DurableBatch {
            id: id.into(),
            channel: "pipe".into(),
            sequence,
            expected_rows: 1,
            payload: serde_json::to_vec(&payload).unwrap(),
        }
    }

    fn verified(dir: &std::path::Path, batches: &[&DurableBatch]) -> Arc<StateStore> {
        let identity = crate::snowflake::state::StateIdentity {
            source_system_id: 1,
            destination_fingerprint: "test".into(),
        };
        let state = StateStore::open(dir, identity, 1 << 20).unwrap();
        for batch in batches {
            state.enqueue(batch).unwrap();
            state.mark_verified(&batch.id).unwrap();
        }
        Arc::new(state)
    }

    #[tokio::test]
    async fn live_group_excludes_snapshot_and_has_stable_request_id() {
        let dir = tempfile::tempdir().unwrap();
        let first = batch("first", 1, false);
        let second = batch("second", 2, false);
        let snapshot = batch("snapshot", 3, true);
        let state = verified(dir.path(), &[&first, &second, &snapshot]);
        let mut selected = select(state.clone(), &first, &schema(), None)
            .await
            .unwrap();
        assert_eq!(selected.len(), 2);
        let id = request_id("state", &selected);
        selected.reverse();
        assert_eq!(id, request_id("state", &selected));
        assert_ne!(
            request_id("state", &selected),
            request_id("other", &selected)
        );
        assert!(select(state, &snapshot, &schema(), None).await.is_err());
    }

    #[tokio::test]
    async fn malformed_candidate_payload_decode_omits_stored_values() {
        let dir = tempfile::tempdir().unwrap();
        let first = batch("first", 1, false);
        let snap = batch("snap", 2, true);
        let secret = "secret-sentinel";
        let malformed = DurableBatch {
            id: "bad-candidate".into(),
            channel: "pipe".into(),
            sequence: 3,
            expected_rows: 1,
            payload: format!(r#"{{"schema":"{secret}"}}"#).into_bytes(),
        };
        let target = SnapshotTarget {
            operation_id: "snapshot".into(),
            generation_id: 1,
        };
        let state = verified(dir.path(), &[&first, &snap, &malformed]);
        for (leader, target) in [(&first, None), (&snap, Some(&target))] {
            let err = select(state.clone(), leader, &schema(), target)
                .await
                .unwrap_err()
                .to_string();
            assert!(!err.contains(secret), "{err}");
            assert!(
                err.contains(
                    "decode durable Snowflake batch bad-candidate: Data at line 1 column "
                ),
                "{err}"
            );
        }
    }
}
