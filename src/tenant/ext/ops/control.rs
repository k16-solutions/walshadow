use super::*;

impl Reloader {
    pub(crate) async fn tenant_destinations(&self) -> crate::tenant::check::Destinations {
        let mut destinations = crate::tenant::check::Destinations::default();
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
