use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, ensure};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::budget::{MemoryBudget, TenantOutput};
use crate::emitter_config::EmitterConfig;
use crate::ops::metrics::{TenantLoadMetrics, TenantMemoryMetrics};
use crate::tenant::TenantsConfig;
use crate::xact::xact_buffer::{TOAST_BODY_SPOOL_MEM_MAX, XactBufferConfig};

#[derive(Clone)]
pub struct LoadLimits {
    row_slots: Arc<RowSlots>,
    copy_input_bytes: usize,
    pub xact_buffer_max: usize,
    memory: Option<ClusterMemory>,
}

#[derive(Clone)]
struct ClusterMemory {
    max: usize,
    batch_max: usize,
    payload: MemoryBudget,
    output: MemoryBudget,
}

impl LoadLimits {
    pub fn new(
        tenants: Option<&TenantsConfig>,
        emitter: Option<&EmitterConfig>,
        xact_buffer_max: usize,
    ) -> Result<Self> {
        let mut limits = Self {
            row_slots: RowSlots::new(emitter.and_then(|e| e.bootstrap.copy_concurrency))?,
            copy_input_bytes: usize::MAX,
            xact_buffer_max,
            memory: None,
        };
        if let Some(tenants) = tenants
            && let Some(max) = tenants.max_resident_bytes
        {
            limits.xact_buffer_max = xact_buffer_max.min(max.get() / 3 / tenants.capacity);
            let bytes = max.get() - limits.xact_buffer_max * tenants.capacity;
            let payload = MemoryBudget::cluster(bytes / 2, tenants.capacity);
            let admission = payload.admission_max();
            let share = payload.tenant_admission_max();
            let toast = TOAST_BODY_SPOOL_MEM_MAX.min(share.div_ceil(3));
            let batch_max = (admission / tenants.capacity)
                .min(admission.saturating_sub(TOAST_BODY_SPOOL_MEM_MAX) / 2)
                .min((share - toast) / 2);
            ensure!(
                batch_max > 0,
                "[tenants] max_resident_bytes too small for TOAST and two drain batches"
            );
            limits.copy_input_bytes = admission / limits.row_slots.max;
            limits.memory = Some(ClusterMemory {
                max: max.get(),
                batch_max,
                payload,
                output: MemoryBudget::cluster(bytes / 2, tenants.capacity)
                    .with_batch_max(batch_max),
            });
        }
        Ok(limits)
    }

    pub fn tenant_copy_slots(&self) -> CopySlots {
        self.row_slots.for_tenant(self.copy_input_bytes)
    }

    pub fn configure_emitter(&self, cfg: &mut EmitterConfig) {
        if let Some(m) = &self.memory {
            cfg.drain_batch_bytes = cfg.drain_batch_bytes.min(m.batch_max);
            let put_bytes = cfg
                .toast
                .put_batch_bytes
                .map_or(crate::toast::CHUNK_PUT_BYTES, NonZeroUsize::get);
            cfg.toast.put_batch_bytes = NonZeroUsize::new(
                put_bytes
                    .min(m.batch_max)
                    .min((self.copy_input_bytes / 2).max(1)),
            );
            cfg.tenant_output = Some(Arc::new(TenantOutput::new(m.output.clone())));
        }
    }

    pub fn xact_config(&self, scratch: PathBuf, cfg: Option<&EmitterConfig>) -> XactBufferConfig {
        let mut xact = XactBufferConfig::new(scratch);
        xact.xact_buffer_max = self.xact_buffer_max;
        if let Some(cfg) = cfg {
            xact.drain_batch_rows = cfg.drain_batch_rows;
            xact.drain_batch_bytes = cfg.drain_batch_bytes;
        }
        if let Some(m) = &self.memory {
            xact.drain_batch_bytes = xact.drain_batch_bytes.min(m.batch_max);
            xact.toast_body_mem_max = xact.toast_body_mem_max.min(m.batch_max);
        }
        xact
    }

    pub fn pipeline_budget(&self, cfg: &EmitterConfig, decoders: usize) -> Result<MemoryBudget> {
        let budget = crate::emit::pipeline::build_budget(cfg, decoders)
            .map_err(|e| anyhow::anyhow!("memory budget: {e}"))?;
        Ok(budget.with_cluster(self.memory.as_ref().map(|m| &m.payload)))
    }

    pub fn metrics(&self, xact_bytes: u64) -> TenantLoadMetrics {
        let slots = &self.row_slots;
        TenantLoadMetrics {
            copy_limit: slots.max as u64,
            copy_active: (slots.max - slots.permits.available_permits()) as u64,
            copy_waits: slots.waits.load(Ordering::Relaxed),
            memory: self.memory.as_ref().map(|m| TenantMemoryMetrics {
                max: m.max as u64,
                resident: xact_bytes + m.payload.resident_bytes() + m.output.resident_bytes(),
                xact_per_tenant: self.xact_buffer_max as u64,
                payload_limit: m.payload.total() as u64,
                output_limit: m.output.total() as u64,
                waits: m.payload.waits_total()
                    + m.output.waits_total()
                    + m.payload.big_leaf_waits_total()
                    + m.output.big_leaf_waits_total(),
                overshoots: m.payload.overshoots_total() + m.output.overshoots_total(),
            }),
        }
    }
}

#[derive(Clone)]
pub struct CopySlots {
    inner: Arc<RowSlots>,
    seed: Arc<Semaphore>,
    pub(crate) input_bytes: usize,
}

struct RowSlots {
    max: usize,
    permits: Semaphore,
    waits: AtomicU64,
}

impl RowSlots {
    fn new(concurrency: Option<NonZeroUsize>) -> std::io::Result<Arc<Self>> {
        let slots = crate::tenant::copy_concurrency(concurrency);
        if slots > Semaphore::MAX_PERMITS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "[bootstrap] copy_concurrency exceeds the semaphore limit",
            ));
        }
        Ok(Arc::new(Self {
            max: slots,
            permits: Semaphore::new(slots),
            waits: AtomicU64::new(0),
        }))
    }

    fn for_tenant(self: &Arc<Self>, input_bytes: usize) -> CopySlots {
        CopySlots {
            inner: self.clone(),
            seed: Arc::new(Semaphore::new(1)),
            input_bytes,
        }
    }
}

impl CopySlots {
    pub fn new(concurrency: Option<NonZeroUsize>) -> std::io::Result<Self> {
        Ok(RowSlots::new(concurrency)?.for_tenant(usize::MAX))
    }

    pub(crate) async fn acquire_seed(&self) -> SemaphorePermit<'_> {
        self.seed
            .acquire()
            .await
            .expect("TOAST seed slot stays open")
    }

    pub(crate) async fn acquire(&self) -> SemaphorePermit<'_> {
        if let Ok(slot) = self.inner.permits.try_acquire() {
            return slot;
        }
        self.inner.waits.fetch_add(1, Ordering::Relaxed);
        self.inner
            .permits
            .acquire()
            .await
            .expect("COPY slots stay open")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    fn config(settings: &str) -> TenantsConfig {
        TenantsConfig::from_table(&toml::from_str(&format!("[tenants]\n{settings}")).unwrap())
            .unwrap()
            .unwrap()
    }

    #[test]
    fn uncapped_layouts_keep_independent_budgets_and_copy_defaults() {
        let mut cfg = EmitterConfig::default();
        let tenants = config("");
        for layout in [None, Some(&tenants)] {
            let limits = LoadLimits::new(layout, Some(&cfg), 1234).unwrap();
            limits.configure_emitter(&mut cfg);
            assert_eq!(limits.xact_buffer_max, 1234);
            let budget = limits.pipeline_budget(&cfg, 2).unwrap();
            assert_eq!(budget.total(), cfg.resident_payload_max);
            assert!(cfg.tenant_output.is_none());
            assert!(cfg.toast.put_batch_bytes.is_none());
            let xact = limits.xact_config("scratch".into(), Some(&cfg));
            assert_eq!(
                xact.drain_batch_bytes,
                crate::emitter_config::DEFAULT_DRAIN_BATCH_BYTES
            );
            assert_eq!(xact.toast_body_mem_max, TOAST_BODY_SPOOL_MEM_MAX);
            let sample = limits.metrics(100);
            assert_eq!(sample.copy_limit, 8);
            assert!(sample.memory.is_none());
        }
    }

    #[test]
    fn invalid_limits_fail_before_attaching_any_tenant() {
        let root = toml::from_str("[tenants]\nmax_resident_bytes = 0").unwrap();
        assert!(TenantsConfig::from_table(&root).is_err());
        let small = config("max_resident_bytes = 1048576");
        let err = LoadLimits::new(Some(&small), None, 512 << 20)
            .err()
            .unwrap();
        assert!(err.to_string().contains("max_resident_bytes"), "{err}");
        let tenants = config("max_resident_bytes = 536870912");
        let limits = LoadLimits::new(Some(&tenants), None, 1024).unwrap();
        assert_eq!(limits.xact_buffer_max, 1024);
        let cfg = EmitterConfig {
            resident_payload_max: 1024,
            ..Default::default()
        };
        assert!(limits.pipeline_budget(&cfg, 2).is_err());
    }

    #[test]
    fn capped_batches_bound_each_drain_and_keep_smaller_tenant_limits() {
        let tenants = config("capacity = 64\nmax_resident_bytes = 603979776");
        let limits = LoadLimits::new(Some(&tenants), None, 512 << 20).unwrap();
        let mut cfg = EmitterConfig::default();
        limits.configure_emitter(&mut cfg);
        assert_eq!(cfg.drain_batch_bytes, 1536 << 10);
        assert_eq!(cfg.byte_budget, EmitterConfig::default().byte_budget);
        let output = cfg
            .tenant_output
            .as_ref()
            .unwrap()
            .budget(|| MemoryBudget::new(cfg.byte_budget));
        assert_eq!(output.batch_max(), 1536 << 10);
        assert_eq!(output.admission_max(), 48 << 20);
        assert!(output.try_admit(4 << 20).is_some());
        assert_eq!(output.overshoots_total(), 0);
        assert_eq!(cfg.toast.put_batch_bytes, NonZeroUsize::new(1536 << 10));
        assert_eq!(limits.tenant_copy_slots().input_bytes, 12 << 20);
        assert_eq!(limits.memory.as_ref().unwrap().output.total(), 192 << 20);
        let xact = limits.xact_config("scratch".into(), None);
        assert_eq!(xact.toast_body_mem_max, cfg.drain_batch_bytes);
        assert_eq!(xact.drain_batch_bytes, cfg.drain_batch_bytes);
        cfg.drain_batch_bytes = 4096;
        cfg.byte_budget = 1024;
        cfg.toast.put_batch_bytes = NonZeroUsize::new(8192);
        limits.configure_emitter(&mut cfg);
        let xact = limits.xact_config("scratch".into(), Some(&cfg));
        assert_eq!(xact.drain_batch_bytes, 4096);
        assert_eq!(cfg.byte_budget, 1024);
        let output = cfg
            .tenant_output
            .as_ref()
            .unwrap()
            .budget(|| MemoryBudget::new(cfg.byte_budget));
        assert_eq!(output.batch_max(), 1024);
        assert_eq!(cfg.toast.put_batch_bytes, NonZeroUsize::new(8192));
        let small = config("capacity = 1\nmax_resident_bytes = 125829120");
        let limits = LoadLimits::new(Some(&small), None, 512 << 20).unwrap();
        let mut cfg = EmitterConfig::default();
        limits.configure_emitter(&mut cfg);
        assert_eq!(cfg.drain_batch_bytes, 2 << 20);
        assert_eq!(cfg.toast.put_batch_bytes, NonZeroUsize::new(1280 << 10));
        assert!(limits.pipeline_budget(&cfg, 2).is_ok());
    }

    #[tokio::test]
    async fn single_tenant_can_use_all_admission_and_preserves_drain_headroom() {
        let tenants = config("capacity = 1\nmax_resident_bytes = 603979776");
        let limits = LoadLimits::new(Some(&tenants), None, 512 << 20).unwrap();
        let mut cfg = EmitterConfig::default();
        limits.configure_emitter(&mut cfg);
        let payload = limits.pipeline_budget(&cfg, 2).unwrap();
        let output = cfg
            .tenant_output
            .as_ref()
            .unwrap()
            .snowflake(Arc::default());
        assert_eq!(output.batch_max(), 40 << 20);
        for budget in [payload, output] {
            assert_eq!(budget.admission_max(), 96 << 20);
            let full = budget.admit(96 << 20).await;
            assert!(budget.try_admit(1).is_none());
            assert!(budget.acquire(1 << 20).now_or_never().is_some());
            assert_eq!(budget.overshoots_total(), 0);
            drop(full);
        }
    }

    #[tokio::test]
    async fn one_tenant_cannot_hold_the_entire_payload_or_output_admission() {
        let tenants = config("capacity = 64\nmax_resident_bytes = 603979776");
        let limits = LoadLimits::new(Some(&tenants), None, 512 << 20).unwrap();
        let mut a = EmitterConfig::default();
        limits.configure_emitter(&mut a);
        let copy = a.clone();
        let mut b = EmitterConfig::default();
        limits.configure_emitter(&mut b);
        let output = |cfg: &EmitterConfig| {
            cfg.tenant_output
                .as_ref()
                .unwrap()
                .snowflake(Arc::default())
        };
        let payload = |cfg| limits.pipeline_budget(cfg, 2).unwrap();
        for (first, second, other) in [
            (payload(&a), None, payload(&b)),
            (output(&a), Some(output(&copy)), output(&b)),
        ] {
            let held = first.admit(48 << 20).await;
            let second = second.as_ref().unwrap_or(&first);
            assert!(second.try_admit(1).is_none());
            assert!(other.try_admit(48 << 20).is_some());
            assert_eq!(first.overshoots_total(), 0);
            drop(held);
            assert!(second.try_admit(1).is_some());
        }
    }

    #[tokio::test]
    async fn hundred_busy_tenants_wait_and_finish_within_the_shared_limit() {
        let tenants = config("capacity = 100\nmax_resident_bytes = 536870912");
        let cfg = EmitterConfig::default();
        let limits = LoadLimits::new(Some(&tenants), Some(&cfg), 512 << 20).unwrap();
        let memory = limits.memory.as_ref().unwrap();
        let buffered = (limits.xact_buffer_max * tenants.capacity) as u64;
        let work = (0..tenants.capacity).map(|_| async {
            let payload = limits.pipeline_budget(&cfg, 2).unwrap();
            let output = MemoryBudget::with_leaf_reserve(256 << 20, 64 << 20)
                .with_cluster(Some(&memory.output));
            let decoded = payload.admit(16 << 20).await;
            let value = payload.acquire(1 << 20).await;
            tokio::task::yield_now().await;
            drop(value);
            let encoded = output.admit(24 << 20).await;
            drop(decoded);
            let workspace = output.acquire(2 << 20).await;
            tokio::task::yield_now().await;
            let sample = limits.metrics(buffered).memory.unwrap();
            assert!(sample.resident <= sample.max);
            assert_eq!(payload.resident_bytes(), 0);
            assert_eq!(output.resident_bytes(), 26 << 20);
            assert_eq!(payload.overshoots_total() + output.overshoots_total(), 0);
            drop((encoded, workspace));
        });
        futures::future::join_all(work).await;
        let peak = memory.payload.peak_bytes() + memory.output.peak_bytes() + buffered;
        assert!(peak <= memory.max as u64);
        for pool in [&memory.payload, &memory.output] {
            assert!(pool.peak_bytes() > 32 << 20);
            assert!(pool.waits_total() > 0);
            assert_eq!(pool.resident_bytes(), 0);
        }
        assert_eq!(limits.metrics(0).memory.unwrap().resident, 0);
    }

    #[tokio::test]
    async fn metrics_count_shared_contention_once_and_exclude_uncapped_memory() {
        let tenants = config("capacity = 64\nmax_resident_bytes = 3221225472");
        let cfg = EmitterConfig::from_toml_str("[bootstrap]\ncopy_concurrency = 1").unwrap();
        let limits = LoadLimits::new(Some(&tenants), Some(&cfg), 512 << 20).unwrap();
        let slots = limits.tenant_copy_slots();
        let slot = slots.acquire().await;
        assert!(slots.acquire().now_or_never().is_none());
        let a = limits.pipeline_budget(&cfg, 2).unwrap();
        let b = limits.pipeline_budget(&cfg, 2).unwrap();
        let held = a.admit(a.admission_max()).await;
        let remaining = limits.memory.as_ref().unwrap().payload.admission_max() - a.admission_max();
        let other = b.admit(remaining).await;
        let third = limits.pipeline_budget(&cfg, 2).unwrap();
        assert!(third.admit(1).now_or_never().is_none());
        drop(b.admit(b.admission_max() + 1).await);
        let body = crate::ops::metrics::render(crate::ops::metrics::MetricsSnapshot {
            tenant_load: Some(limits.metrics(512)),
            ..Default::default()
        });
        for expected in [
            "walshadow_tenants_copy_limit 1",
            "walshadow_tenants_copy_active 1",
            "walshadow_tenants_copy_waits_total 1",
            "walshadow_tenants_max_resident_bytes 3221225472",
            "walshadow_tenants_resident_bytes 536871424",
            "walshadow_tenants_xact_buffer_max_bytes 16777216",
            "walshadow_tenants_payload_limit_bytes 1073741824",
            "walshadow_tenants_output_limit_bytes 1073741824",
            "walshadow_tenants_memory_waits_total 1",
            "walshadow_tenants_memory_overshoots_total 1",
        ] {
            assert_eq!(
                body.lines().filter(|line| *line == expected).count(),
                1,
                "{expected}"
            );
        }
        drop((slot, held, other));
        let uncapped = LoadLimits::new(None, None, 1234).unwrap();
        let body = crate::ops::metrics::render(crate::ops::metrics::MetricsSnapshot {
            tenant_load: Some(uncapped.metrics(512)),
            ..Default::default()
        });
        assert!(body.contains("walshadow_tenants_copy_limit 8"));
        assert!(!body.contains("walshadow_tenants_resident_bytes"));
    }

    #[tokio::test]
    async fn copies_share_slots_across_tenants_and_release_on_cancellation() {
        assert_eq!(
            CopySlots::new(None)
                .unwrap()
                .inner
                .permits
                .available_permits(),
            8
        );
        assert!(CopySlots::new(NonZeroUsize::new(Semaphore::MAX_PERMITS + 1)).is_err());
        let cfg = EmitterConfig::from_toml_str("[bootstrap]\ncopy_concurrency = 2").unwrap();
        let limits = LoadLimits::new(None, Some(&cfg), 1234).unwrap();
        let slots = limits.tenant_copy_slots();
        let other = limits.tenant_copy_slots();
        let same = slots.clone();
        let first = slots.acquire().await;
        let second = other.acquire().await;
        let seed = slots.acquire_seed().now_or_never().unwrap();
        assert!(other.acquire_seed().now_or_never().is_some());
        assert!(same.acquire_seed().now_or_never().is_none());
        drop(seed);
        assert!(same.acquire_seed().now_or_never().is_some());
        assert!(other.acquire().now_or_never().is_none());
        drop(first);
        let next = slots.acquire().now_or_never().unwrap();
        assert!(slots.acquire().now_or_never().is_none());
        drop((second, next));
        assert_eq!(slots.inner.permits.available_permits(), 2);
        assert_eq!(slots.inner.waits.load(Ordering::Relaxed), 2);
    }
}
