use std::collections::BTreeSet;

use super::Reloader;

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
}
