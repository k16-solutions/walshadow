use std::collections::BTreeSet;

use super::{Reloader, Result, Table};

pub(super) type ReconcileRequest = std::sync::Mutex<Option<BTreeSet<String>>>;

impl Reloader {
    pub(super) fn request_reconcile(&self) {
        self.reconcile
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(BTreeSet::new);
    }

    /// Reconcile and force-attach requests since the last call
    pub fn take_reconcile(&self) -> Option<BTreeSet<String>> {
        self.reconcile
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    pub(crate) fn set_tenant_attach(&self, id: &str, force: bool) {
        let mut request = self
            .reconcile
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let attaches = request.get_or_insert_with(BTreeSet::new);
        if force {
            attaches.insert(id.to_string());
        } else {
            attaches.remove(id);
        }
    }

    pub(crate) async fn tenant_destinations(&self) -> crate::tenant::check::Destinations {
        let mut destinations = crate::tenant::check::Destinations::default();
        for resolver in self.resolvers.lock().await.iter() {
            resolver.collect_reservations(&mut destinations);
        }
        for resolver in self.tenants.lock().await.values() {
            resolver.collect_reservations(&mut destinations);
        }
        destinations
    }

    pub(super) async fn validate_destinations(&self, merged: &Table) -> Result<()> {
        self.tenant_destinations()
            .await
            .validate_async(merged)
            .await
            .map(drop)
    }
}
