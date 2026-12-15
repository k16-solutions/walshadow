//! k16 fork: the `[bootstrap] copy_concurrency` cap on COPY initial loads,
//! attached to `backfill::copy_backfill` as its `tenant` child module. A
//! tenant activating hundreds of tables would otherwise open one source
//! session per table at once. See FORK.md.

use super::*;
use tokio_util::task::TaskTracker;

async fn drain(tasks: TaskTracker, inner: Arc<Mutex<Inner>>) -> anyhow::Result<()> {
    tasks.close();
    tasks.wait().await;
    let state = inner.lock().await;
    anyhow::ensure!(
        state.active.is_empty() && state.ledger.pending_count() == 0,
        "initial loads remain unfinished"
    );
    Ok(())
}

/// COPY initial loads in flight when `[bootstrap] copy_concurrency` is unset
pub(super) const DEFAULT_COPY_CONCURRENCY: usize = 8;

impl CopyBackfiller {
    pub fn drain(&self) -> impl Future<Output = anyhow::Result<()>> + use<> {
        drain(self.tasks.clone(), self.inner.clone())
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
        let ledger = Ledger::load(tmp.path(), 7).await.unwrap();
        let inner = Arc::new(Mutex::new(Inner::new(ledger)));
        let tasks = TaskTracker::new();
        let load = tasks.token();
        let mut draining = std::pin::pin!(drain(tasks.clone(), inner.clone()));
        assert!(futures::poll!(&mut draining).is_pending());
        let retry = tasks.token();
        drop(load);
        assert!(futures::poll!(&mut draining).is_pending());
        drop(retry);
        draining.await.unwrap();

        let rel = RelName::new("app", "orders");
        inner.lock().await.active.insert(rel.clone());
        assert!(drain(tasks.clone(), inner.clone()).await.is_err());
        {
            let mut state = inner.lock().await;
            state.active.remove(&rel);
            state.ledger.entries.insert(
                rel.clone(),
                LedgerRec {
                    s_lsn: 0x1000.into(),
                    mode: InitialLoadMode::Copy,
                    phase: Phase::Pending { copy: None },
                    toast_seeded: true,
                },
            );
        }
        assert!(drain(tasks.clone(), inner.clone()).await.is_err());
        inner
            .lock()
            .await
            .ledger
            .entries
            .get_mut(&rel)
            .unwrap()
            .phase = Phase::Done;
        drain(tasks, inner).await.unwrap();
    }
}
