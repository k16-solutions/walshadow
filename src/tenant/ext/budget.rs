use super::*;

impl std::fmt::Debug for MemoryBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryBudget")
            .field("total", &self.total())
            .field("resident", &self.resident_bytes())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct TenantOutput {
    cluster: MemoryBudget,
    local: std::sync::OnceLock<MemoryBudget>,
}

impl TenantOutput {
    pub(crate) fn new(cluster: MemoryBudget) -> Self {
        Self {
            cluster,
            local: Default::default(),
        }
    }

    pub(crate) fn budget(&self, build: impl FnOnce() -> MemoryBudget) -> MemoryBudget {
        self.local
            .get_or_init(|| build().with_cluster(Some(&self.cluster)))
            .clone()
    }

    pub(crate) fn snowflake(&self, gauge: Arc<AtomicU64>) -> MemoryBudget {
        self.budget(|| MemoryBudget::gauged(self.cluster.total(), self.cluster.leaf_max(), gauge))
    }
}

impl MemoryBudget {
    pub(crate) fn cluster(bytes: usize, capacity: usize) -> Self {
        let units = (bytes / GRANULARITY).min(UNIT_MASK as usize);
        let mut budget = Self::with_leaf_reserve(units * GRANULARITY, units / 2 * GRANULARITY);
        if capacity > 1 {
            let pool = Arc::get_mut(&mut budget.inner).expect("fresh cluster budget");
            pool.tenant_admission_max = pool.admission_max / (2 * GRANULARITY) * GRANULARITY;
        }
        budget
    }

    pub(crate) fn with_batch_max(mut self, bytes: usize) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("fresh cluster budget")
            .batch_max = bytes;
        self
    }

    pub(crate) fn batch_max(&self) -> usize {
        self.admission_max().min(self.inner.shared().batch_max)
    }

    pub(crate) fn tenant_admission_max(&self) -> usize {
        self.inner.tenant_admission_max
    }

    pub(crate) fn with_cluster(mut self, cluster: Option<&Self>) -> Self {
        let Some(cluster) = cluster else {
            return self;
        };
        let local = Arc::get_mut(&mut self.inner).expect("fresh tenant budget");
        local.admission_max = local.admission_max.min(cluster.tenant_admission_max());
        local.leaf_max = local.leaf_max.min(cluster.leaf_max());
        local.total = local.total.min(local.admission_max + local.leaf_max);
        *local.state.0.get_mut() =
            word(units_for(local.total), units_for(local.admission_max)) | BIG_FREE;
        local.cluster = Some(cluster.inner.clone());
        self
    }
}

impl MemoryPermit {
    pub(crate) fn try_grow(&mut self, additional: u64) -> bool {
        let bytes = self.bytes.saturating_add(additional);
        if self.inner.cluster.is_some()
            && self.admission_units > 0
            && self.admission_units == self.units
            && bytes <= self.inner.admission_max as u64
        {
            let extra = units_for(bytes as usize).saturating_sub(self.units);
            if extra == 0
                || self
                    .inner
                    .try_reserve(word(extra, extra), POOL_QUEUED | ADMISSION_QUEUED)
            {
                self.units += extra;
                self.admission_units += extra;
                self.bytes = bytes;
                self.inner.meter(additional);
                return true;
            }
        }
        false
    }
}

struct LocalHold<'a> {
    local: &'a Inner,
    units: u64,
}

impl Drop for LocalHold<'_> {
    fn drop(&mut self) {
        self.local.release(self.units);
    }
}

impl Inner {
    pub(super) fn note_overshoot(&self) {
        self.overshoots.fetch_add(1, Ordering::Relaxed);
        if let Some(cluster) = &self.cluster {
            cluster.overshoots.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn has_room(&self, bytes: usize) -> bool {
        self.cur
            .load(Ordering::Relaxed)
            .saturating_add(bytes as u64)
            <= self.total as u64
            && self
                .cluster
                .as_ref()
                .is_none_or(|cluster| cluster.has_room(bytes))
    }

    pub(super) fn shared(&self) -> &Self {
        self.cluster.as_deref().unwrap_or(self)
    }

    pub(super) fn try_reserve(&self, want: u64, blockers: u64) -> bool {
        if !self.try_take(want, blockers) {
            return false;
        }
        if let Some(cluster) = &self.cluster
            && !cluster.try_take(want, blockers)
        {
            self.release(want);
            return false;
        }
        true
    }

    pub(super) fn register(&self, reclaimer: &Arc<dyn Reclaim>) {
        let mut reclaimers = self.reclaimers.lock().expect("budget reclaimers");
        reclaimers.retain(|r| r.strong_count() != 0);
        reclaimers.push(Arc::downgrade(reclaimer));
    }

    pub(super) fn admission_waiting(&self) -> bool {
        self.admission_waiters.load(Ordering::SeqCst) != 0
            || self
                .cluster
                .as_ref()
                .is_some_and(|cluster| cluster.admission_waiting())
    }

    async fn take_admission(&self, units: u32, resident: u64) {
        self.admission_waiters.fetch_add(1, Ordering::SeqCst);
        let _priority = AdmissionWait(&self.admission_waiters);
        let reclaimers: Vec<_> = self
            .reclaimers
            .lock()
            .expect("budget reclaimers")
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for reclaimer in reclaimers {
            reclaimer.reclaim();
        }
        let admission = word(0, units);
        if !self.try_take(admission, ADMISSION_QUEUED) {
            self.wait_for(Queue::Admission, admission, resident).await;
        }
        let mut held = LocalHold {
            local: self,
            units: admission,
        };
        self.take(Queue::Pool, word(units, 0)).await;
        held.units = 0;
    }

    pub(super) async fn reserve_admission(&self, units: u32) {
        let want = word(units, units);
        let blockers = POOL_QUEUED | ADMISSION_QUEUED;
        if !self.try_take(want, blockers) {
            self.take_admission(units, 0).await;
        }
        if let Some(cluster) = &self.cluster
            && !cluster.try_take(want, blockers)
        {
            let mut held = LocalHold {
                local: self,
                units: want,
            };
            self.note_wait(Queue::Admission);
            cluster
                .take_admission(units, self.cur.load(Ordering::Relaxed))
                .await;
            held.units = 0;
        }
    }

    pub(super) async fn reserve(&self, queue: Queue, want: u64) {
        self.take(queue, want).await;
        let Some(cluster) = &self.cluster else {
            return;
        };
        if cluster.try_take(want, queue.bit()) {
            return;
        }
        let mut held = LocalHold {
            local: self,
            units: want,
        };
        self.note_wait(queue);
        cluster.wait_for(queue, want, 0).await;
        held.units = 0;
    }

    fn note_wait(&self, queue: Queue) {
        if let Queue::Big = queue {
            self.big_leaf_waits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.waits.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn wait_for(&self, queue: Queue, want: u64, resident: u64) -> Waiter<'_> {
        self.note_wait(queue);
        Waiter {
            inner: self,
            queue,
            want,
            id: None,
            resident,
        }
    }

    pub(super) fn release_reservation(&self, units: u64) {
        if let Some(cluster) = &self.cluster {
            cluster.release(units);
        }
        self.release(units);
    }
}

impl Waiter<'_> {
    pub(super) fn enqueue(&self, waiting: &mut VecDeque<Slot>, id: u64, waker: &Waker) {
        let mut slot = Slot {
            id,
            waker: waker.clone(),
            resident: self.resident,
        };
        if let Some(last) = waiting.back_mut()
            && last.resident > self.resident
        {
            last.resident = 0;
            std::mem::swap(last, &mut slot);
        }
        waiting.push_back(slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, poll};

    fn budget(cluster: &MemoryBudget) -> MemoryBudget {
        MemoryBudget::with_leaf_reserve(4096, 2048).with_cluster(Some(cluster))
    }

    #[tokio::test]
    async fn encoded_growth_charges_available_units_and_never_waits_on_its_own_batch() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let mut batch = a.admit(1).await;
        batch.settle(256);
        batch.settle(1024);
        assert_eq!(cluster.resident_bytes(), 1024);
        assert_eq!(cluster.overshoots_total(), 0);
        assert!(cluster.try_admit(1025).is_none());
        let held = b.admit(1024).await;
        batch.settle(1280);
        assert_eq!(cluster.overshoots_total(), 1);
        assert_eq!(cluster.resident_bytes(), 2304);
        batch.shrink(512);
        assert!(cluster.try_admit(512).is_some());
        drop((batch, held));
        assert_eq!(cluster.resident_bytes(), 0);
        assert!(a.try_admit(1024).is_some());
    }

    #[test]
    fn leaf_and_mixed_permits_reject_growth_without_charging() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let pool = budget(&cluster);
        let mut held = pool.try_acquire(256).unwrap();
        assert!(!held.try_grow(256));
        assert_eq!(held.bytes(), 256);
        held.absorb(pool.try_admit(256).unwrap());
        assert!(!held.try_grow(256));
        assert_eq!(held.bytes(), 512);
        assert_eq!(cluster.resident_bytes(), 512);
        assert_eq!(cluster.overshoots_total(), 0);
        drop(held);
        assert_eq!(cluster.resident_bytes(), 0);
        assert!(pool.try_admit(pool.admission_max()).is_some());
    }

    #[tokio::test]
    async fn light_tenant_goes_first_under_pressure_without_starving_a_busy_one() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let busy = budget(&cluster);
        let light = budget(&cluster);
        let another = budget(&cluster);
        let held = (busy.admit(512).await, cluster.admit(512).await);
        let other = another.admit(1024).await;
        let mut queued = std::pin::pin!(busy.admit(512));
        assert!(poll!(&mut queued).is_pending());
        let mut small = std::pin::pin!(light.admit(768));
        assert!(poll!(&mut small).is_pending());
        drop(other);
        assert!(poll!(&mut queued).is_pending());
        let first = small.now_or_never().unwrap();
        assert!(another.admit(512).now_or_never().is_none());
        drop(first);
        let resumed = queued.now_or_never().unwrap();
        drop((resumed, held));
        assert_eq!(cluster.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn full_cluster_backpressures_admission_without_blocking_leaf_work() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let held = a.admit(1024).await;
        let other = cluster.admit(1024).await;
        assert!(b.try_admit(1).is_none());
        let mut waiting = std::pin::pin!(b.admit(1024));
        assert!(poll!(&mut waiting).is_pending());
        assert_eq!((a.waits_total(), b.waits_total()), (0, 1));
        assert_eq!(b.resident_bytes(), 0);
        let leaf = b.acquire(2048).now_or_never().unwrap();
        assert_eq!(cluster.resident_bytes(), 4096);
        assert!(a.try_acquire(1).is_none());
        drop(other);
        let resumed = waiting.now_or_never().unwrap();
        assert_eq!((a.resident_bytes(), b.resident_bytes()), (1024, 3072));
        assert_eq!(cluster.resident_bytes(), 4096);
        drop((leaf, held, resumed));
        assert_eq!(cluster.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn cancelled_wait_returns_local_and_shared_units_in_both_compartments() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let initial = b.inner.state.0.load(Ordering::Acquire);
        let held = cluster.admit(2048).await;
        assert!(b.admit(1024).now_or_never().is_none());
        assert_eq!(b.inner.state.0.load(Ordering::Acquire), initial);
        drop(held);
        let leaves = (a.acquire(2048).await, cluster.acquire(2048).await);
        assert!(b.admit(1024).now_or_never().is_none());
        assert_eq!(b.inner.state.0.load(Ordering::Acquire), initial);
        drop(leaves);
        assert_eq!(
            cluster.inner.state.0.load(Ordering::Acquire),
            word(16, 8) | BIG_FREE
        );
        assert!(b.try_admit(1024).is_some());
    }

    #[tokio::test]
    async fn large_values_share_one_slot_and_other_values_can_progress() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let mut big = a.acquire(2500).await;
        assert!(b.acquire(2500).now_or_never().is_none());
        assert_eq!(b.big_leaf_waits_total(), 1);
        assert!(b.try_acquire(1024).is_some());
        big.shrink(512);
        let second = b.acquire(2500).now_or_never().unwrap();
        assert_eq!(cluster.resident_bytes(), 3012);
        drop((big, second));
        assert_eq!(cluster.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn cancelled_large_value_releases_both_slots_before_any_bytes_are_free() {
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let values = (a.acquire(2048).await, cluster.acquire(2048).await);
        assert!(b.acquire(4097).now_or_never().is_none());
        assert_eq!(cluster.resident_bytes(), 4096);
        drop(values);
        let next = b.acquire(4097).now_or_never().unwrap();
        assert_eq!(cluster.resident_bytes(), 4097);
        assert_eq!(cluster.overshoots_total(), 2);
        assert_eq!(b.overshoots_total(), 2);
        drop(next);
        assert_eq!(cluster.resident_bytes(), 0);
    }

    #[tokio::test]
    async fn foreground_can_reclaim_other_tenants_speculation() {
        struct Speculation(Mutex<Option<MemoryPermit>>);
        impl Reclaim for Speculation {
            fn reclaim(&self) {
                self.0.lock().unwrap().take();
            }
        }
        let cluster = MemoryBudget::cluster(4096, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let speculative = Arc::new(Speculation(Mutex::new(a.try_speculate(1024))));
        a.register_reclaimer(&speculative);
        assert_eq!(a.resident_bytes(), 1024);
        let local = b.admit(1024).await;
        assert!(b.admit(1).now_or_never().is_none());
        assert_eq!(a.resident_bytes(), 1024);
        drop(local);
        let held = cluster.admit(1024).await;
        let foreground = b.admit(1024).now_or_never().unwrap();
        assert_eq!(a.resident_bytes(), 0);
        assert!(a.try_speculate(1).is_none());
        drop((foreground, held));
        assert!(a.try_speculate(1024).is_some());
        let oversized = b.admit(5000).await;
        assert!(a.try_speculate(1).is_none());
        drop(oversized);
        assert!(a.try_speculate(1024).is_some());
    }

    #[tokio::test]
    async fn local_budget_still_applies_with_spare_cluster_capacity() {
        let cluster = MemoryBudget::cluster(16_384, 2);
        let a = budget(&cluster);
        let b = budget(&cluster);
        let held = a.admit(2048).await;
        let mut waiting = Box::pin(a.admit(1));
        assert!(poll!(&mut waiting).is_pending());
        let other = b.try_speculate(2048).unwrap();
        drop(waiting);
        assert_eq!((a.waits_total(), b.waits_total()), (1, 0));
        assert_eq!(cluster.waits_total(), 0);
        drop((held, other));
        assert_eq!(cluster.resident_bytes(), 0);
    }
}
