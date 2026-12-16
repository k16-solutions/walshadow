//! k16 fork: the `[bootstrap] copy_concurrency` cap on COPY initial loads,
//! attached to `backfill::copy_backfill` as its `tenant` child module. A
//! tenant activating hundreds of tables would otherwise open one source
//! session per table at once. See FORK.md.

use super::*;

impl CopyBackfiller {
    pub(super) fn copy_queue_depth(&self) -> usize {
        (self.copy_slots.input_bytes / COPY_SLAB_BYTES).clamp(1, BOOTSTRAP_TUPLE_CHANNEL_CAP)
    }

    pub fn with_copy_slots(mut self, slots: crate::tenant::limits::CopySlots) -> Self {
        self.copy_slots = slots;
        self
    }
}
