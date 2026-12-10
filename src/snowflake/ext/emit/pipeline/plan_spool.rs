//! k16 fork: Snowflake's view of deferred plan records, attached to
//! `emit::pipeline::plan_spool` as its `snowflake` child module. Snowflake
//! reads pending records' source bytes itself instead of encoding them into
//! ClickHouse column chunks. See FORK.md.

use super::*;

impl PlanWriter {
    /// Keep every segment's records resident, up to `limit` bytes. A spilled
    /// plan holds ClickHouse column chunks, which a tail reading source bytes
    /// (Snowflake) cannot use, so a plan past `limit` fails instead
    pub fn keep_resident(&mut self, limit: u64) {
        self.mem_max = limit;
        self.resident_only = true;
    }

    /// [`Self::seal_segment`] hook, before spilling: a resident-only plan
    /// refuses to spill
    pub(super) fn refuse_spill(&self, bytes: usize) -> Result<()> {
        if !self.resident_only {
            return Ok(());
        }
        Err(PlanSpoolError::Resident {
            needed: self.bytes + bytes as u64,
            cap: self.mem_max.min(self.cap),
        })
    }
}

impl Segment {
    /// Record the commit position Snowflake orders and identifies rows by
    pub fn stamp_commit_lsn(&mut self, commit_lsn: u64) {
        if let SegmentBody::Pending(records) = &mut self.body {
            records.commit_lsn = commit_lsn;
        }
    }
}

impl PendingRows {
    /// Records of a transaction committed at `commit_lsn`, planned outside
    /// a [`PlanWriter`] (Snowflake's backup-window replay)
    pub fn of_heaps(commit_ts: i64, commit_lsn: u64, heaps: Vec<PendingHeap>) -> Self {
        Self {
            commit_ts,
            heaps,
            commit_lsn,
        }
    }

    pub fn commit_lsn(&self) -> u64 {
        self.commit_lsn
    }

    pub fn into_heaps(self) -> Vec<PendingHeap> {
        self.heaps
    }
}

impl PendingHeap {
    /// Record carried whole, `patches` holding each image's resolved external
    /// values as `[new, old]`
    pub fn of_input(
        route: Arc<RouteSnapshot>,
        input: Box<DescribedInput>,
        patches: Vec<[Vec<(usize, Datum)>; 2]>,
    ) -> Self {
        Self {
            table: 0,
            route,
            input,
            patches,
        }
    }

    pub fn route(&self) -> &Arc<RouteSnapshot> {
        &self.route
    }

    pub fn input(&self) -> &DescribedInput {
        &self.input
    }

    pub fn patches(&self) -> &[[Vec<(usize, Datum)>; 2]] {
        &self.patches
    }

    /// Ack rows the planner counted for this record: one per image, plus a
    /// moved key's delete marker, none for a delete its route drops. Keys
    /// compare with resolved external values patched in, as planning did
    pub fn planned_rows(&self) -> std::result::Result<u64, EmitterError> {
        let rel = &self.input.descriptor;
        let lsn = self.input.input.source_lsn;
        let images = view_heap_record(self.input.input.record_bytes(), rel)
            .map_err(|e| EmitterError::Type(format!("record at {lsn:#X}: {e}")))?;
        let mut rows = 0;
        for (i, h) in images.iter().enumerate() {
            let (new_patch, old_patch) = self
                .patches
                .get(i)
                .map_or((&[][..], &[][..]), |[n, o]| (&n[..], &o[..]));
            let change = ViewChange {
                op: h.op,
                xid: self.input.input.xid,
                source_lsn: lsn,
                new: h.new.as_ref(),
                old: h.old.as_ref(),
                new_patch,
                old_patch,
            };
            if !(self.route.drops_deletes() && change.op == HeapOp::Delete) {
                rows += 1 + u64::from(moved_key(rel, &self.route, &change).is_some());
            }
        }
        Ok(rows)
    }
}
