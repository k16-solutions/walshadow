//! The Snowflake runtime as config snapshots carry it
//!
//! [`crate::emitter_config::EmitterConfig`] sits below the runtime, which
//! reaches back into config, routes and the TOAST resolver. So the config
//! holds the runtime untyped, and [`crate::snowflake::runtime`] adds the
//! typed `RuntimeSlot::of` and `RuntimeSlot::get`

use std::any::Any;
use std::sync::Arc;

/// The tenant's Snowflake runtime, or none for a ClickHouse destination
#[derive(Debug, Clone, Default)]
pub struct RuntimeSlot(pub(crate) Option<Arc<dyn Any + Send + Sync>>);

impl RuntimeSlot {
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }

    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
}
