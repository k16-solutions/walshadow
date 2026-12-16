//! k16 fork: the `[bootstrap] copy_concurrency` cap on COPY initial loads,
//! attached to `backfill::copy_backfill` as its `tenant` child module. A
//! tenant activating hundreds of tables would otherwise open one source
//! session per table at once. See FORK.md.

use super::*;
use std::sync::OnceLock;
use tokio::time::Instant;

#[derive(Clone, Default)]
pub(super) struct Workers {
    seeds: watch::Sender<usize>,
}

pub(super) struct Seed<'a>(&'a watch::Sender<usize>);

impl Drop for Seed<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Workers {
    pub(super) fn seeding(&self) -> Seed<'_> {
        self.seeds.send_modify(|n| *n += 1);
        Seed(&self.seeds)
    }
}

const SEED_DRAIN_GRACE: Duration = Duration::from_secs(1);

pub struct BackfillTasks {
    scope: TaskScope,
    workers: Workers,
    seed_deadline: OnceLock<Instant>,
}

impl BackfillTasks {
    pub fn new(parent: &TaskScope) -> Self {
        Self {
            scope: parent.child(),
            workers: Workers::default(),
            seed_deadline: OnceLock::new(),
        }
    }

    pub fn scope(&self) -> &TaskScope {
        &self.scope
    }

    pub async fn shutdown(&self) {
        self.seed_deadline();
        self.scope.close().await;
    }

    fn seed_deadline(&self) -> Instant {
        *self
            .seed_deadline
            .get_or_init(|| Instant::now() + SEED_DRAIN_GRACE)
    }

    pub async fn stalled_seed(&self) {
        tokio::time::sleep_until(self.seed_deadline()).await;
        let _ = self
            .workers
            .seeds
            .subscribe()
            .wait_for(|&active| active > 0)
            .await;
    }

    pub async fn drain_queue<E>(
        &self,
        close: impl Future<Output = Result<(), E>>,
    ) -> Result<(), E> {
        tokio::select! {
            biased;
            result = close => result,
            () = self.stalled_seed() => Ok(()),
        }
    }
}

impl Drop for BackfillTasks {
    fn drop(&mut self) {
        self.scope.cancel();
    }
}

impl CopyBackfiller {
    pub fn with_backfill_tasks(mut self, tasks: &BackfillTasks) -> Self {
        self.workers = tasks.workers.clone();
        self
    }

    pub(super) fn copy_queue_depth(&self) -> usize {
        (self.copy_slots.input_bytes / COPY_SLAB_BYTES).clamp(1, BOOTSTRAP_TUPLE_CHANNEL_CAP)
    }

    pub fn with_copy_slots(mut self, slots: crate::tenant::limits::CopySlots) -> Self {
        self.copy_slots = slots;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{Notify, oneshot};

    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_only_seeds_that_outlast_the_shared_grace_period() {
        let parent = TaskScope::default();
        let first = BackfillTasks::new(&parent);
        let second = BackfillTasks::new(&parent);
        let _seed = first.workers.seeding();
        first.shutdown().await;
        second.shutdown().await;
        let start = Instant::now();
        let stalled = || std::future::pending::<Result<(), ()>>();
        first.drain_queue(stalled()).await.unwrap();
        assert_eq!(start.elapsed(), SEED_DRAIN_GRACE);
        let mut close = std::pin::pin!(second.drain_queue(stalled()));
        assert!(futures::poll!(&mut close).is_pending());
        let _seed = second.workers.seeding();
        close.await.unwrap();
        assert_eq!(start.elapsed(), SEED_DRAIN_GRACE);
    }

    #[tokio::test(start_paused = true)]
    async fn completed_seed_leaves_normal_queue_drain_and_errors_intact() {
        let owner = BackfillTasks::new(&TaskScope::default());
        let seed = owner.workers.seeding();
        owner.shutdown().await;
        let result = owner
            .drain_queue(async {
                tokio::time::sleep(SEED_DRAIN_GRACE / 2).await;
                drop(seed);
                tokio::time::sleep(SEED_DRAIN_GRACE).await;
                Err("queue failed")
            })
            .await;
        assert_eq!(result, Err("queue failed"));
    }

    #[tokio::test]
    async fn failed_attach_cancels_running_and_late_backfills_before_session_exit() {
        let parent = TaskScope::default();
        let owner = BackfillTasks::new(&parent);
        let scope = owner.scope().clone();
        let running = Arc::new(Notify::new());
        let started = running.clone();
        scope.spawn(std::future::poll_fn(move |_| {
            started.notify_one();
            std::task::Poll::Pending
        }));
        running.notified().await;
        assert!(!parent.is_empty());
        drop(owner);
        let (late, result) = oneshot::channel();
        scope.spawn(async move { late.send(()).unwrap() });
        tokio::time::timeout(Duration::from_secs(1), parent.close())
            .await
            .unwrap();
        assert_eq!(Arc::strong_count(&running), 1);
        assert!(result.await.is_err());
    }
}
