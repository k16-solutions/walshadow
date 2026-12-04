//! k16 fork: Snowflake's backup-window replay, attached to
//! `backfill::wal_replay` as its `snowflake` child module. Upstream encodes
//! replayed records into ClickHouse column chunks; for Snowflake the records
//! ship whole, external values resolved, and the Snowflake tail reads their
//! source bytes. See FORK.md.

use super::*;

use crate::emit::pipeline::encode::PendingSegment;
use crate::emit::pipeline::plan_spool::{PendingHeap, PendingRows};

/// Records staged for the Snowflake tail
#[derive(Default)]
pub(super) struct SnowflakeReplay {
    staged: Vec<PendingSegment>,
    /// Leaf permits of resolved external values, riding the staged records
    permit: Option<MemoryPermit>,
}

impl WalReplaySink {
    /// Replay for a Snowflake destination when `on`
    pub fn with_snowflake(mut self, on: bool) -> Self {
        if on {
            self.snowflake = Some(SnowflakeReplay::default());
        }
        self
    }

    /// [`Self::apply_batch`] hook: stage `input` whole for the Snowflake
    /// tail. Returns `input` back on a ClickHouse destination
    pub(super) async fn replay_snowflake(
        &mut self,
        input: Box<DescribedInput>,
        route: &Arc<RouteSnapshot>,
        at: &Commit<'_>,
    ) -> std::result::Result<Option<Box<DescribedInput>>, SinkError> {
        if self.snowflake.is_none() {
            return Ok(Some(input));
        }
        let lsn = input.input.source_lsn;
        let db = input.descriptor.rfn.db_node;
        let mut patches: Vec<[Vec<(usize, Datum)>; 2]>;
        let mut permit = None;
        {
            let images = view_heap_record(input.input.record_bytes(), &input.descriptor)
                .map_err(|e| SinkError::Other(format!("wal_replay: decode at {lsn:#X}: {e}")))?;
            if images
                .iter()
                .any(|h| h.new.as_ref().is_some_and(|t| t.partial))
            {
                return Err(SinkError::Other(format!(
                    "wal_replay: partial update at {lsn:#X}"
                )));
            }
            patches = images.iter().map(|_| Default::default()).collect();
            // The record ships whole, so its images resolve under one leaf:
            // a second leaf acquisition would wait on the first. Site image
            // `2 * i` is image `i`'s new tuple, `2 * i + 1` its old
            let sites =
                external_sites(images.iter().flat_map(|h| [h.new.as_ref(), h.old.as_ref()]));
            if !sites.is_empty() {
                // Make earlier commits available before resolving values
                self.flush_rows().await?;
                let (values, leaf) =
                    detoast_sites(&sites, db, lsn, at.spool, at.ref_maps, &self.resolver)
                        .await
                        .map_err(SinkError::from)?;
                for (site, v) in sites.iter().zip(values) {
                    patches[site.image / 2][site.image % 2].push((site.idx, v));
                }
                permit = leaf;
            }
            self.replay.rows_replayed += images.len() as u64;
        }
        let heap = PendingHeap::of_input(route.clone(), input, patches);
        let rows = heap.planned_rows().map_err(encode_err)?;
        if rows == 0 {
            return Ok(None);
        }
        let seq = self.place_rows(at.lsn, rows as usize);
        self.staged_rows += rows as usize;
        let staged = self.snowflake.as_mut().expect("Snowflake replay");
        staged.staged.push(PendingSegment {
            seq,
            rows,
            records: PendingRows::of_heaps(at.ts, at.lsn, vec![heap]),
        });
        let ship = permit.is_some();
        if let Some(p) = permit {
            crate::budget::absorb_into(&mut staged.permit, p);
        }
        // A held leaf permit ships at once, before another acquisition can
        // wait on it
        self.ship_staged(ship).await?;
        Ok(None)
    }

    /// [`BufferedRowSender::send_rows`] hook: staged records for the
    /// Snowflake tail; `None` on a ClickHouse destination
    pub(super) fn snowflake_rows(&mut self) -> Option<BatcherMsg> {
        let staged = self.snowflake.as_mut()?;
        if staged.staged.is_empty() {
            return None;
        }
        Some(BatcherMsg::Pending(
            std::mem::take(&mut staged.staged),
            staged.permit.take(),
        ))
    }
}
