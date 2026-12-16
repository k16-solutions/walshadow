//! k16 fork: the `[bootstrap] copy_concurrency` cap on COPY initial loads,
//! attached to `backfill::copy_backfill` as its `tenant` child module. A
//! tenant activating hundreds of tables would otherwise open one source
//! session per table at once. See FORK.md.

use super::*;

impl Drop for Inner {
    fn drop(&mut self) {
        self.drained
            .send_replace(self.active.is_empty() && self.ledger.pending_count() == 0);
    }
}

impl Inner {
    fn drain(&self) -> impl Future<Output = anyhow::Result<()>> + use<> {
        let mut complete = self.drained.subscribe();
        async move {
            complete.changed().await?;
            anyhow::ensure!(*complete.borrow(), "initial loads remain unfinished");
            Ok(())
        }
    }
}

/// COPY initial loads in flight when `[bootstrap] copy_concurrency` is unset
pub(super) const DEFAULT_COPY_CONCURRENCY: usize = 8;

impl CopyBackfiller {
    pub fn drain(self: &Arc<Self>) -> impl Future<Output = anyhow::Result<()>> + use<> {
        let owner = self.clone();
        async move {
            let complete = owner.inner.lock().await.drain();
            drop(owner);
            complete.await
        }
    }

    /// One COPY load under a `[bootstrap] copy_concurrency` slot
    pub(super) async fn copy_in_slot(
        &self,
        desc: &Arc<RelDescriptor>,
        s_lsn: Pos<Snapshot>,
    ) -> anyhow::Result<CopyOutcome> {
        match self.copy_slots.acquire().await {
            Ok(_slot) => self.copy_retrying_conflicts(desc, s_lsn).await,
            Err(e) => Err(anyhow::anyhow!("COPY slots closed: {e}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn detach_waits_for_loads_and_retries_and_rejects_unfinished_work() {
        let tmp = tempfile::tempdir().unwrap();
        let state = async || Inner {
            ledger: Ledger::load(tmp.path(), 7).await.unwrap(),
            active: HashSet::new(),
            queued: HashMap::new(),
            preflight_retry: (PREFLIGHT_RETRY_FIRST, PREFLIGHT_RETRY_MAX),
            preflight_backoff: HashMap::new(),
            drained: watch::Sender::default(),
        };
        let load = Arc::new(state().await);
        let mut drained = std::pin::pin!(load.drain());
        assert!(futures::poll!(&mut drained).is_pending());
        let retry = load.clone();
        drop(load);
        assert!(futures::poll!(&mut drained).is_pending());
        drop(retry);
        drained.await.unwrap();

        let rel = RelName::new("app", "orders");
        let mut active = state().await;
        active.active.insert(rel.clone());
        let drained = active.drain();
        drop(active);
        assert!(drained.await.is_err());

        for (phase, ready) in [(Phase::Pending { copy: None }, false), (Phase::Done, true)] {
            let mut inner = state().await;
            inner.ledger.entries.insert(
                rel.clone(),
                LedgerRec {
                    s_lsn: 0x1000.into(),
                    mode: InitialLoadMode::Copy,
                    phase,
                    toast_seeded: true,
                },
            );
            let drained = inner.drain();
            drop(inner);
            assert_eq!(drained.await.is_ok(), ready);
        }
    }
}
