//! k16 fork: Snowflake's view of load rows, attached to
//! `emit::pipeline::batcher` as its `snowflake` child module. See FORK.md.

use super::*;

impl LoadRow {
    /// The row's tuple and its resolved external values
    pub(crate) fn snowflake_parts(&self) -> (&BackfillTuple, &[(usize, Datum)]) {
        (&self.tuple, &self.patch)
    }
}
