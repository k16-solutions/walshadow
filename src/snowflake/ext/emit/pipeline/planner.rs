//! k16 fork: Snowflake planning mode, attached to `emit::pipeline::planner`
//! as its `snowflake` child module. See FORK.md.

use super::*;

impl<V: PlanRouteView> Planner<'_, V> {
    /// For a Snowflake destination, keep the plan's records resident up to
    /// `limit` bytes; see [`PlanWriter::keep_resident`]
    pub fn keep_resident(mut self, limit: Option<u64>) -> Self {
        if let Some(limit) = limit {
            self.writer.keep_resident(limit);
        }
        self
    }
}
