use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::atomic_stats::{Histogram, HistogramSnapshot};

#[derive(Clone, Copy, Debug)]
pub(super) enum Transport {
    Streaming,
    Copy,
}

#[derive(Debug, Default)]
pub(super) struct Transfers {
    pub land_ms: Histogram<1, 20>,
    pub succeeded: AtomicU64,
    pub failed: AtomicU64,
}

fn elapsed_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

pub(super) fn millis(time: SystemTime) -> u64 {
    elapsed_ms(time.duration_since(UNIX_EPOCH).unwrap_or_default())
}

#[derive(Debug, Default)]
pub(super) struct Outbox {
    pub queued: u64,
    pub verified: u64,
    pub applied: u64,
    pub bytes: u64,
    ages: BTreeMap<u64, u64>,
}

impl Outbox {
    pub fn enqueue(&mut self, since: u64, bytes: u64) {
        self.queued += 1;
        self.bytes += bytes;
        *self.ages.entry(since).or_default() += 1;
    }

    pub fn verify(&mut self) {
        self.queued -= 1;
        self.verified += 1;
    }

    pub fn apply(&mut self, since: u64, bytes: u64) {
        self.verified -= 1;
        self.applied += 1;
        self.bytes -= bytes;
        if let std::collections::btree_map::Entry::Occupied(mut age) = self.ages.entry(since) {
            *age.get_mut() -= 1;
            if *age.get() == 0 {
                age.remove();
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Generations {
    pub counts: BTreeMap<(&'static str, &'static str), u64>,
    pub open_snapshots: u64,
}

impl Default for Generations {
    fn default() -> Self {
        let mut counts = BTreeMap::new();
        for op in ["snapshot", "truncate", "schema", "rename"] {
            for phase in ["prepared", "loaded", "published", "replayed"] {
                counts.insert((op, phase), 0);
            }
        }
        counts.insert(("drop", "prepared"), 0);
        counts.insert(("drop", "retired"), 0);
        counts.insert(("snapshot", "aborted"), 0);
        Self {
            counts,
            open_snapshots: 0,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Request {
    Submit,
    Read,
    Discover,
    Exchange,
    Open,
    Status,
    Append,
}

impl Request {
    pub(super) fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Submit => ("sql", "submit"),
            Self::Read => ("sql", "read"),
            Self::Discover => ("streaming", "discover"),
            Self::Exchange => ("oauth", "exchange"),
            Self::Open => ("streaming", "open"),
            Self::Status => ("streaming", "status"),
            Self::Append => ("streaming", "append"),
        }
    }
}

type Labels = (&'static str, &'static str);

#[derive(Debug, Default)]
pub(super) struct Traffic {
    durations: Mutex<BTreeMap<&'static str, Histogram<1, 18>>>,
    responses: Mutex<BTreeMap<(&'static str, u16), u64>>,
    retries: Mutex<BTreeMap<Labels, u64>>,
    pub rejected_rows: AtomicU64,
    pub s3_bytes: AtomicU64,
    pub s3_put_errors: AtomicU64,
    pub s3_get_errors: AtomicU64,
    pub credential_mtime: AtomicU64,
    pub jwt_expiry: AtomicU64,
}

#[derive(Debug)]
pub(crate) struct TrafficSnapshot {
    pub durations: Vec<(&'static str, HistogramSnapshot)>,
    pub responses: Vec<((&'static str, String), u64)>,
    pub retries: BTreeMap<Labels, u64>,
    pub rejected_rows: u64,
    pub s3_bytes: u64,
    pub s3_put_errors: u64,
    pub s3_get_errors: u64,
    pub credential_mtime: u64,
    pub jwt_expiry: u64,
}

impl Traffic {
    pub(super) fn request(&self, request: Request, started: Instant, status: Option<u16>) {
        let (api, _) = request.labels();
        self.durations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(api)
            .or_default()
            .observe(elapsed_ms(started.elapsed()));
        if let Some(code) = status {
            *self
                .responses
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry((api, code))
                .or_default() += 1;
        }
    }

    pub(super) fn retry(&self, op: &'static str, reason: &'static str) {
        *self
            .retries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((op, reason))
            .or_default() += 1;
    }

    pub(super) fn snapshot(&self) -> TrafficSnapshot {
        TrafficSnapshot {
            durations: self
                .durations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(&api, v)| (api, v.snapshot(1000.0)))
                .collect(),
            responses: self
                .responses
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(&(api, code), &count)| ((api, code.to_string()), count))
                .collect(),
            retries: self
                .retries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
            rejected_rows: self.rejected_rows.load(Ordering::Relaxed),
            s3_bytes: self.s3_bytes.load(Ordering::Relaxed),
            s3_put_errors: self.s3_put_errors.load(Ordering::Relaxed),
            s3_get_errors: self.s3_get_errors.load(Ordering::Relaxed),
            credential_mtime: self.credential_mtime.load(Ordering::Relaxed),
            jwt_expiry: self.jwt_expiry.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct DeliveryStats {
    pub(super) traffic: std::sync::Arc<Traffic>,
    pub(super) maintenance: [AtomicU64; 2],
    pub(super) pruned_rows: AtomicU64,
    pub(super) generations: Mutex<Generations>,
    pub(super) barriers: Mutex<BTreeSet<u32>>,
    pub(super) outbox: Mutex<Outbox>,
    pub(super) capacity: u64,
    pub(super) pending: AtomicU64,
    pub(super) toast: AtomicU64,
    transfers: [Transfers; 2],
    pub(super) receipt_failures: AtomicU64,
    merges: AtomicU64,
    merge_ms: Histogram<1, 20>,
    merge_batches: Histogram<1, 12>,
    merge_rows: Histogram<1, 24>,
}

#[derive(Debug)]
pub(crate) struct DeliverySnapshot {
    pub traffic: TrafficSnapshot,
    pub maintenance: [u64; 2],
    pub pruned_rows: u64,
    pub generations: Generations,
    pub blocked: u64,
    pub phases: [u64; 3],
    pub bytes: u64,
    pub capacity: u64,
    pub oldest_seconds: f64,
    pub transfers: [(HistogramSnapshot, u64, u64); 2],
    pub receipt_failures: u64,
    pub merges: u64,
    pub merge_seconds: HistogramSnapshot,
    pub merge_batches: HistogramSnapshot,
    pub merge_rows: HistogramSnapshot,
}

pub(super) struct Merge<'a> {
    stats: &'a DeliveryStats,
    start: Instant,
}

impl Drop for Merge<'_> {
    fn drop(&mut self) {
        self.stats
            .merge_ms
            .observe(elapsed_ms(self.start.elapsed()));
        self.stats.merges.fetch_sub(1, Ordering::Release);
    }
}

impl DeliveryStats {
    pub(super) fn new(capacity: u64) -> Self {
        Self {
            capacity,
            ..Default::default()
        }
    }

    pub(super) fn transfer(&self, transport: Transport) -> &Transfers {
        let [streaming, copy] = &self.transfers;
        match transport {
            Transport::Streaming => streaming,
            Transport::Copy => copy,
        }
    }

    pub(super) fn progress(&self, op: &'static str, phase: &'static str) {
        let mut journal = self
            .generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *journal.counts.entry((op, phase)).or_default() += 1;
        match (op, phase) {
            ("snapshot", "prepared") => journal.open_snapshots += 1,
            ("snapshot", "replayed" | "aborted") => journal.open_snapshots -= 1,
            _ => {}
        }
    }

    pub(super) fn merging(&self, batches: usize, rows: u64) -> Merge<'_> {
        self.merges.fetch_add(1, Ordering::AcqRel);
        self.merge_batches.observe(batches as u64);
        self.merge_rows.observe(rows);
        Merge {
            stats: self,
            start: Instant::now(),
        }
    }

    pub(crate) fn snapshot(&self) -> DeliverySnapshot {
        let outbox = self.outbox.lock().unwrap_or_else(PoisonError::into_inner);
        let oldest_seconds = outbox.ages.first_key_value().map_or(0.0, |(&start, _)| {
            millis(SystemTime::now()).saturating_sub(start) as f64 / 1000.0
        });
        let phases = [outbox.queued, outbox.verified, outbox.applied];
        let bytes = outbox.bytes;
        drop(outbox);
        DeliverySnapshot {
            traffic: self.traffic.snapshot(),
            maintenance: self
                .maintenance
                .each_ref()
                .map(|counter| counter.load(Ordering::Relaxed)),
            pruned_rows: self.pruned_rows.load(Ordering::Relaxed),
            generations: self
                .generations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
            blocked: u64::from(
                !self
                    .barriers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .is_empty(),
            ),
            phases,
            bytes,
            capacity: self
                .capacity
                .saturating_sub(self.pending.load(Ordering::Relaxed))
                .saturating_sub(self.toast.load(Ordering::Relaxed)),
            oldest_seconds,
            transfers: self.transfers.each_ref().map(|t| {
                (
                    t.land_ms.snapshot(1000.0),
                    t.succeeded.load(Ordering::Relaxed),
                    t.failed.load(Ordering::Relaxed),
                )
            }),
            receipt_failures: self.receipt_failures.load(Ordering::Relaxed),
            merges: self.merges.load(Ordering::Acquire),
            merge_seconds: self.merge_ms.snapshot(1000.0),
            merge_batches: self.merge_batches.snapshot(1.0),
            merge_rows: self.merge_rows.snapshot(1.0),
        }
    }
}
