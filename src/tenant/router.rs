//! Fans the one WAL stream out to per-tenant pipelines.
//!
//! A PostgreSQL transaction writes one database, and every record that
//! touches a relation names the relation's database, so the database decides
//! the tenant: block locators and truncate payloads for data, the commit's
//! `xl_xact_dbinfo` for its end, the boundary's own database for catalog
//! captures. Records that name no database (xact assignment, running-xacts,
//! checkpoints, shared catalogs, commits without dbinfo) go to every tenant,
//! exactly as the single-database pump fed them all to its one worker.
//!
//! A tenant that receives nothing would never move its ack: the queueing
//! worker advances only past records it saw. [`TenantRouter::flush`] sends
//! each such tenant a no-op record at the stream position, which the
//! decoder and reorder sinks ignore and the worker's idle advance turns into
//! progress when the tenant holds no open transaction.
//!
//! One stuck destination must not stall the shared pump. A tenant whose
//! queue refuses a record, or whose flush, idle or close callback blocks,
//! for `stall_timeout` is marked evicted and never fed again; so is one that
//! fails any callback when tenants are isolated. The session tears it down
//! and detaches it

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use walrus::pg::walparser::{RmId, XLogRecord};

use crate::decode::heap_decoder::XLOG_HEAP_TRUNCATE;
use crate::filter::main_data::{
    XLOG_SMGR_CREATE, parse_xl_heap_truncate, parse_xl_smgr_create, relation_for_empty,
};
use crate::record::{Record, RecordSink, Route, SinkError};
use crate::source::boundary_hold::BoundaryHoldSink;
use crate::source::queueing_record_sink::QueueCounters;
use crate::tenant::reason::DetachReason;

/// Tenants a record belongs to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the tenant following this database, if any
    Db(u32),
    /// Every tenant
    All,
}

const XLOG_SMGR_TRUNCATE: u8 = 0x20;
const XLOG_HEAP_OPMASK: u8 = 0x70;
const XLOG_XACT_OPMASK: u8 = 0x70;
const XLOG_XACT_COMMIT: u8 = 0x00;
const XLOG_XACT_ABORT: u8 = 0x20;
const XLOG_XACT_COMMIT_PREPARED: u8 = 0x30;
const XLOG_XACT_ABORT_PREPARED: u8 = 0x40;

/// Which tenants `record` belongs to
pub fn scope_of(record: &Record<'_>) -> Scope {
    if let Some(info) = &record.boundary_info {
        return match info.db_oid {
            0 => Scope::All,
            db => Scope::Db(db),
        };
    }
    let parsed = &record.parsed;
    let rm = parsed.header.resource_manager_id;
    if rm == RmId::Xact as u8 {
        let op = parsed.header.info & XLOG_XACT_OPMASK;
        let ends = matches!(
            op,
            XLOG_XACT_COMMIT
                | XLOG_XACT_ABORT
                | XLOG_XACT_COMMIT_PREPARED
                | XLOG_XACT_ABORT_PREPARED
        );
        return match record.xact_db {
            Some(db) if ends && db != 0 => Scope::Db(db),
            _ => Scope::All,
        };
    }
    if let Some(block) = parsed.blocks.first() {
        return db_scope(block.header.location.rel.db_node);
    }
    if rm == RmId::Heap as u8
        && parsed.header.info & XLOG_HEAP_OPMASK == XLOG_HEAP_TRUNCATE
        && let Some(t) = parse_xl_heap_truncate(&parsed.main_data)
    {
        return db_scope(t.db_oid);
    }
    if rm == RmId::Smgr as u8 {
        let op = parsed.header.info & 0xF0;
        if op == XLOG_SMGR_CREATE
            && let Some((rfn, _)) = parse_xl_smgr_create(&parsed.main_data)
        {
            return db_scope(rfn.db_node);
        }
        // xl_smgr_truncate: BlockNumber blkno, RelFileLocator rlocator, int flags
        if op == XLOG_SMGR_TRUNCATE && parsed.main_data.len() >= 16 {
            let db = u32::from_le_bytes(parsed.main_data[8..12].try_into().unwrap());
            return db_scope(db);
        }
    }
    if let Some(rel) = relation_for_empty(parsed) {
        return db_scope(rel.db_node);
    }
    Scope::All
}

fn db_scope(db: u32) -> Scope {
    match db {
        0 => Scope::All,
        db => Scope::Db(db),
    }
}

/// What the router needs of a tenant's entry point beyond [`RecordSink`]:
/// shipping its pending batch and queue depth for metrics
pub trait TenantSink: RecordSink + Send {
    fn flush(&mut self) -> impl Future<Output = Result<(), SinkError>> + Send;
    fn in_flight(&self) -> u64;
    fn processed(&self) -> u64;
    fn send_wait_seconds(&self) -> f64;
    /// Queueing worker's busy, idle, prescan and blocked-out seconds
    fn queue_seconds(&self) -> [f64; 4] {
        [0.0; 4]
    }
}

impl TenantSink for BoundaryHoldSink {
    fn flush(&mut self) -> impl Future<Output = Result<(), SinkError>> + Send {
        BoundaryHoldSink::flush(self)
    }

    fn in_flight(&self) -> u64 {
        BoundaryHoldSink::in_flight(self)
    }

    fn processed(&self) -> u64 {
        BoundaryHoldSink::processed(self)
    }

    fn send_wait_seconds(&self) -> f64 {
        self.inner.send_wait_seconds()
    }

    fn queue_seconds(&self) -> [f64; 4] {
        self.inner.worker_clock().seconds()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Eviction {
    pub reason: DetachReason,
    pub detail: String,
}

impl Eviction {
    pub fn lag(head: u64, resume_safe: u64, limit: u64) -> Option<Self> {
        let lag = head.saturating_sub(resume_safe);
        (lag > limit).then(|| {
            Self::new(
                DetachReason::Lag,
                format!("fell {lag} bytes behind the pump, over its {limit} limit"),
            )
        })
    }

    pub fn new(reason: DetachReason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: super::reason::sanitized_detail(&detail.into()),
        }
    }
}

/// One tenant's entry point: its hold sink (capture + queueing worker)
pub struct RoutedTenant<S = BoundaryHoldSink> {
    pub id: String,
    /// Databases the tenant follows
    pub db_oids: Vec<u32>,
    /// Records before this are never routed: the tenant's descriptor
    /// history starts here
    pub from_lsn: u64,
    pub sink: S,
    /// Highest record position the tenant has been sent, real or heartbeat
    last_lsn: u64,
    evicted: Option<Eviction>,
}

impl<S: TenantSink> RoutedTenant<S> {
    pub fn new(id: String, db_oids: Vec<u32>, from_lsn: u64, sink: S) -> Self {
        Self {
            id,
            db_oids,
            from_lsn,
            sink,
            last_lsn: 0,
            evicted: None,
        }
    }

    pub fn evicted(&self) -> Option<&Eviction> {
        self.evicted.as_ref()
    }

    /// Fed: not evicted, and `lsn` is inside its descriptor history
    fn takes(&self, lsn: u64) -> bool {
        self.evicted.is_none() && lsn >= self.from_lsn
    }

    fn in_scope(&self, scope: Scope) -> bool {
        match scope {
            Scope::Db(db) => self.db_oids.contains(&db),
            Scope::All => true,
        }
    }

    /// Settle one callback under the stall bound. A stall always evicts: it
    /// would hold the shared pump. An error evicts with `isolate`, else it is
    /// the session's
    fn settle(
        &mut self,
        what: &str,
        stall: Duration,
        isolate: bool,
        out: Result<Result<(), SinkError>, tokio::time::error::Elapsed>,
    ) -> Result<(), SinkError> {
        match out {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) if !isolate => Err(e),
            Ok(Err(e)) => {
                let ev = Eviction::new(DetachReason::Error, format!("pipeline failed: {e}"));
                tracing::error!(
                    target: "walshadow::tenant",
                    tenant = %self.id,
                    error = %ev.detail,
                    "tenant pipeline failed in {what}, evicting",
                );
                self.evicted = Some(ev);
                Ok(())
            }
            Err(_) => {
                tracing::error!(
                    target: "walshadow::tenant",
                    tenant = %self.id,
                    "tenant stalled the shared pump in {what}; evicting",
                );
                self.evicted = Some(Eviction {
                    reason: DetachReason::Stall,
                    detail: format!(
                        "{what} blocked for {}s (destination stalled)",
                        stall.as_secs()
                    ),
                });
                Ok(())
            }
        }
    }

    async fn send(
        &mut self,
        record: &Record<'_>,
        stall: Duration,
        isolate: bool,
    ) -> Result<(), SinkError> {
        if !self.takes(record.source_lsn) {
            return Ok(());
        }
        let out = tokio::time::timeout(stall, self.sink.on_record(record)).await;
        if matches!(out, Ok(Ok(()))) {
            self.last_lsn = self.last_lsn.max(record.source_lsn);
        }
        self.settle("record delivery", stall, isolate, out)
    }

    async fn send_owned(
        &mut self,
        record: Record<'static>,
        stall: Duration,
        isolate: bool,
    ) -> Result<(), SinkError> {
        let lsn = record.source_lsn;
        if !self.takes(lsn) {
            return Ok(());
        }
        let out = tokio::time::timeout(stall, self.sink.on_record_owned(record)).await;
        if matches!(out, Ok(Ok(()))) {
            self.last_lsn = self.last_lsn.max(lsn);
        }
        self.settle("record delivery", stall, isolate, out)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct QueueTotals {
    pub processed: u64,
    pub send_wait_seconds: f64,
    pub queue_seconds: [f64; 4],
}

impl From<&QueueCounters> for QueueTotals {
    fn from(counters: &QueueCounters) -> Self {
        Self {
            processed: counters.processed(),
            send_wait_seconds: counters.send_wait_seconds(),
            queue_seconds: counters.queue_seconds(),
        }
    }
}

pub struct TenantRouter<S = BoundaryHoldSink> {
    tenants: Vec<RoutedTenant<S>>,
    stall_timeout: Duration,
    /// Last record routed anywhere: (source_lsn, next_lsn)
    last: (u64, u64),
    /// Tenant errors don't fail the pump when set: the failing tenant is
    /// evicted instead. Off for the single-database layout, where a pipeline
    /// error has always been the daemon's
    isolate: bool,
    retired: QueueTotals,
}

impl<S: TenantSink> TenantRouter<S> {
    pub fn new(stall_timeout: Duration, isolate: bool) -> Self {
        Self {
            tenants: Vec::new(),
            stall_timeout,
            last: (0, 0),
            isolate,
            retired: QueueTotals::default(),
        }
    }

    pub fn attach(&mut self, tenant: RoutedTenant<S>) {
        self.tenants.push(tenant);
    }

    /// Remove a tenant, returning its sink for the caller to drain or drop
    pub fn detach(&mut self, id: &str) -> Option<RoutedTenant<S>> {
        let at = self.tenants.iter().position(|t| t.id == id)?;
        Some(self.tenants.remove(at))
    }

    pub fn retire(&mut self, totals: QueueTotals) {
        self.retired.processed += totals.processed;
        self.retired.send_wait_seconds += totals.send_wait_seconds;
        for (acc, s) in self
            .retired
            .queue_seconds
            .iter_mut()
            .zip(totals.queue_seconds)
        {
            *acc += s;
        }
    }

    pub fn tenants(&self) -> &[RoutedTenant<S>] {
        &self.tenants
    }

    pub fn tenants_mut(&mut self) -> &mut [RoutedTenant<S>] {
        &mut self.tenants
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut RoutedTenant<S>> {
        self.tenants.iter_mut().find(|t| t.id == id)
    }

    /// Tenants the router evicted, with the reason
    pub fn evictions(&self) -> Vec<(String, Eviction)> {
        self.tenants
            .iter()
            .filter_map(|t| t.evicted.clone().map(|ev| (t.id.clone(), ev)))
            .collect()
    }

    pub fn mark_evicted(&mut self, id: &str, ev: Eviction) {
        if let Some(t) = self.get_mut(id)
            && t.evicted.is_none()
        {
            t.evicted = Some(ev);
        }
    }

    /// End of the last record routed anywhere: every record before it has
    /// reached its tenant's queue. Zero before the first record
    pub fn last_record_end(&self) -> u64 {
        self.last.1
    }

    /// Start of the last record routed anywhere. Shadow replay at or past it
    /// means every earlier record applied; a catalog commit there was itself
    /// held until replayed. Its end can sit at a segment boundary a switch
    /// jumped to, which replay never reports
    pub fn last_record_start(&self) -> u64 {
        self.last.0
    }

    pub fn in_flight(&self) -> u64 {
        self.tenants.iter().map(|t| t.sink.in_flight()).sum()
    }

    pub fn processed(&self) -> u64 {
        self.retired.processed + self.tenants.iter().map(|t| t.sink.processed()).sum::<u64>()
    }

    pub fn send_wait_seconds(&self) -> f64 {
        self.retired.send_wait_seconds
            + self
                .tenants
                .iter()
                .map(|t| t.sink.send_wait_seconds())
                .sum::<f64>()
    }

    /// Every tenant's queueing worker seconds, summed per state
    pub fn queue_seconds(&self) -> [f64; 4] {
        self.tenants
            .iter()
            .fold(self.retired.queue_seconds, |mut sum, t| {
                for (acc, s) in sum.iter_mut().zip(t.sink.queue_seconds()) {
                    *acc += s;
                }
                sum
            })
    }

    async fn deliver(&mut self, record: &Record<'_>) -> Result<(), SinkError> {
        let scope = scope_of(record);
        let (stall, isolate) = (self.stall_timeout, self.isolate);
        for t in self.tenants.iter_mut().filter(|t| t.in_scope(scope)) {
            t.send(record, stall, isolate).await?;
        }
        self.last = (record.source_lsn, record.next_lsn);
        Ok(())
    }

    /// [`Self::deliver`] for a record the pump is done with: a record one
    /// tenant takes moves into its queue uncopied, one several take is
    /// copied per tenant as before
    async fn deliver_owned(&mut self, record: Record<'static>) -> Result<(), SinkError> {
        let scope = scope_of(&record);
        let lsn = record.source_lsn;
        let only = {
            let mut fed = self
                .tenants
                .iter()
                .enumerate()
                .filter(|(_, t)| t.in_scope(scope) && t.takes(lsn))
                .map(|(i, _)| i);
            match (fed.next(), fed.next()) {
                (Some(only), None) => Some(only),
                _ => None,
            }
        };
        let Some(only) = only else {
            return self.deliver(&record).await;
        };
        let (stall, isolate) = (self.stall_timeout, self.isolate);
        self.last = (record.source_lsn, record.next_lsn);
        self.tenants[only].send_owned(record, stall, isolate).await
    }

    /// Ship every tenant's pending batch, first giving tenants that saw
    /// nothing of the latest stretch a position marker so their ack moves
    pub async fn flush(&mut self) -> Result<(), SinkError> {
        let (lsn, next_lsn) = self.last;
        let (stall, isolate) = (self.stall_timeout, self.isolate);
        for t in &mut self.tenants {
            if t.evicted.is_some() {
                continue;
            }
            if lsn > t.last_lsn && lsn >= t.from_lsn {
                t.send(&heartbeat(lsn, next_lsn), stall, isolate).await?;
            }
            if t.evicted.is_none() {
                let out = tokio::time::timeout(stall, t.sink.flush()).await;
                t.settle("flush", stall, isolate, out)?;
            }
        }
        Ok(())
    }
}

/// XLOG_NOOP: no rmgr sink acts on it, but the queueing worker's idle
/// advance carries its position
fn heartbeat(lsn: u64, next_lsn: u64) -> Record<'static> {
    let mut parsed = XLogRecord::default();
    parsed.header.resource_manager_id = RmId::Xlog as u8;
    // XLOG_NOOP
    parsed.header.info = 0x20;
    Record {
        parsed,
        source_lsn: lsn,
        next_lsn,
        route: Route::ToShadow,
        ..Default::default()
    }
}

impl<S: TenantSink> RecordSink for TenantRouter<S> {
    /// Copy only the header when no fed tenant reads past it. The pump asks
    /// with the header alone, whose block references are gone, so its scope
    /// cannot narrow the tenants consulted: every one must agree. A
    /// header-only record then scopes to every tenant, each of which skips it
    fn header_only(&self, record: &Record<'_>) -> bool {
        self.tenants
            .iter()
            .filter(|t| t.takes(record.source_lsn))
            .all(|t| t.sink.header_only(record))
    }

    /// Union over the tenants the record reaches: the pump must not ship
    /// past a record any of them may hold on
    fn may_park(&self, record: &Record<'_>) -> bool {
        let scope = scope_of(record);
        self.tenants
            .iter()
            .any(|t| t.in_scope(scope) && t.takes(record.source_lsn) && t.sink.may_park(record))
    }

    fn on_record<'a>(
        &'a mut self,
        record: &'a Record<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(self.deliver(record))
    }

    fn on_record_owned(
        &mut self,
        record: Record<'static>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + '_>> {
        Box::pin(self.deliver_owned(record))
    }

    fn on_idle<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move {
            let (stall, isolate) = (self.stall_timeout, self.isolate);
            for t in self.tenants.iter_mut().filter(|t| t.evicted.is_none()) {
                let out = tokio::time::timeout(stall, t.sink.on_idle()).await;
                t.settle("idle tick", stall, isolate, out)?;
            }
            Ok(())
        })
    }

    fn on_close<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move {
            let (stall, isolate) = (self.stall_timeout, self.isolate);
            for t in self.tenants.iter_mut().filter(|t| t.evicted.is_none()) {
                let out = tokio::time::timeout(stall, t.sink.on_close()).await;
                t.settle("close", stall, isolate, out)?;
            }
            Ok(())
        })
    }

    fn on_idle_advance<'a>(
        &'a mut self,
        lsn: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move {
            let (stall, isolate) = (self.stall_timeout, self.isolate);
            for t in self.tenants.iter_mut().filter(|t| t.takes(lsn)) {
                let out = tokio::time::timeout(stall, t.sink.on_idle_advance(lsn)).await;
                t.settle("idle advance", stall, isolate, out)?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::BoundaryInfo;
    use std::sync::Arc;
    use walrus::pg::walparser::{RelFileNode, XLogRecordBlock};

    fn heap_in(db: u32) -> Record<'static> {
        let mut parsed = XLogRecord::default();
        parsed.header.resource_manager_id = RmId::Heap as u8;
        let mut block = XLogRecordBlock::default();
        block.header.location.rel = RelFileNode {
            spc_node: 1663,
            db_node: db,
            rel_node: 16400,
        };
        parsed.blocks.push(block);
        Record {
            parsed,
            route: Route::ToDecoder,
            ..Default::default()
        }
    }

    #[test]
    fn data_records_follow_their_block_database() {
        assert_eq!(scope_of(&heap_in(5)), Scope::Db(5));
        assert_eq!(scope_of(&heap_in(0)), Scope::All, "shared catalog");
    }

    #[test]
    fn xact_ends_follow_dbinfo_and_everything_else_broadcasts() {
        let mut commit = Record::default();
        commit.parsed.header.resource_manager_id = RmId::Xact as u8;
        commit.parsed.header.info = XLOG_XACT_COMMIT;
        assert_eq!(scope_of(&commit), Scope::All, "no dbinfo");
        commit.xact_db = Some(7);
        assert_eq!(scope_of(&commit), Scope::Db(7));
        let mut assignment = commit.clone();
        assignment.parsed.header.info = 0x50;
        assert_eq!(scope_of(&assignment), Scope::All);
        let mut checkpoint = Record::default();
        checkpoint.parsed.header.resource_manager_id = RmId::Xlog as u8;
        assert_eq!(scope_of(&checkpoint), Scope::All);
    }

    #[test]
    fn boundaries_go_to_their_tenant_or_all_for_shared_scope() {
        let mut rec = heap_in(5);
        rec.boundary_info = Some(Arc::new(BoundaryInfo {
            db_oid: 9,
            ..Default::default()
        }));
        assert_eq!(scope_of(&rec), Scope::Db(9));
        rec.boundary_info = Some(Arc::new(BoundaryInfo::default()));
        assert_eq!(scope_of(&rec), Scope::All);
    }

    #[test]
    fn heap_truncate_uses_its_payload_database() {
        let mut rec = Record::default();
        rec.parsed.header.resource_manager_id = RmId::Heap as u8;
        rec.parsed.header.info = XLOG_HEAP_TRUNCATE;
        let mut md = Vec::new();
        md.extend_from_slice(&11u32.to_le_bytes());
        md.extend_from_slice(&1u32.to_le_bytes());
        md.extend_from_slice(&[0, 0, 0, 0]);
        md.extend_from_slice(&16400u32.to_le_bytes());
        rec.parsed.main_data = std::borrow::Cow::Owned(md);
        rec.parsed.main_data_len = 16;
        assert_eq!(scope_of(&rec), Scope::Db(11));
    }

    /// Records a tenant received, and the callback it fails or blocks in
    #[derive(Default)]
    struct Fake {
        seen: Vec<u64>,
        owned: usize,
        idles: usize,
        advances: Vec<u64>,
        fail: Option<&'static str>,
        stall: Option<&'static str>,
        parks: bool,
        header_only: bool,
        send_wait: f64,
        queue_secs: [f64; 4],
    }

    impl Fake {
        fn act(
            &self,
            at: &'static str,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send>> {
            let (fail, stall) = (self.fail == Some(at), self.stall == Some(at));
            Box::pin(async move {
                if stall {
                    std::future::pending::<()>().await;
                }
                if fail {
                    return Err(SinkError::Other(format!("{at} failed")));
                }
                Ok(())
            })
        }
    }

    impl RecordSink for Fake {
        fn header_only(&self, _record: &Record<'_>) -> bool {
            self.header_only
        }

        fn may_park(&self, _record: &Record<'_>) -> bool {
            self.parks
        }

        fn on_record<'a>(
            &'a mut self,
            record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            self.seen.push(record.source_lsn);
            self.act("record")
        }

        fn on_record_owned(
            &mut self,
            record: Record<'static>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + '_>> {
            self.owned += 1;
            self.seen.push(record.source_lsn);
            self.act("record")
        }

        fn on_idle<'a>(
            &'a mut self,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            self.idles += 1;
            self.act("idle")
        }

        fn on_close<'a>(
            &'a mut self,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            self.act("close")
        }

        fn on_idle_advance<'a>(
            &'a mut self,
            lsn: u64,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            self.advances.push(lsn);
            self.act("advance")
        }
    }

    impl TenantSink for Fake {
        fn flush(&mut self) -> impl Future<Output = Result<(), SinkError>> + Send {
            self.act("flush")
        }

        fn in_flight(&self) -> u64 {
            0
        }

        fn processed(&self) -> u64 {
            self.seen.len() as u64
        }

        fn send_wait_seconds(&self) -> f64 {
            self.send_wait
        }

        fn queue_seconds(&self) -> [f64; 4] {
            self.queue_secs
        }
    }

    fn router(isolate: bool, tenants: Vec<(&str, u32, Fake)>) -> TenantRouter<Fake> {
        let mut r = TenantRouter::new(Duration::from_millis(50), isolate);
        for (id, db, sink) in tenants {
            r.attach(RoutedTenant::new(id.into(), vec![db], 0, sink));
        }
        r
    }

    fn at(db: u32, lsn: u64) -> Record<'static> {
        Record {
            source_lsn: lsn,
            next_lsn: lsn + 8,
            ..heap_in(db)
        }
    }

    fn sink<'r>(r: &'r TenantRouter<Fake>, id: &str) -> &'r Fake {
        &r.tenants().iter().find(|t| t.id == id).unwrap().sink
    }

    /// A tenant failing or blocking in any callback is evicted; the others
    /// keep getting records, ticks and advances
    #[tokio::test]
    async fn every_callback_isolates_a_failing_or_stalled_tenant() {
        for (cb, stalls) in [
            ("idle", false),
            ("idle", true),
            ("advance", false),
            ("advance", true),
            ("flush", false),
            ("flush", true),
            ("close", false),
            ("close", true),
        ] {
            let bad = Fake {
                fail: (!stalls).then_some(cb),
                stall: stalls.then_some(cb),
                ..Fake::default()
            };
            let mut r = router(true, vec![("bad", 5, bad), ("good", 6, Fake::default())]);
            r.on_record(&at(5, 0x10)).await.unwrap();
            r.on_record(&at(6, 0x18)).await.unwrap();
            match cb {
                "idle" => r.on_idle().await.unwrap(),
                "advance" => r.on_idle_advance(0x20).await.unwrap(),
                "flush" => r.flush().await.unwrap(),
                _ => r.on_close().await.unwrap(),
            }
            let evicted = r.evictions();
            assert_eq!(evicted.len(), 1, "{cb} stall={stalls}: {evicted:?}");
            assert_eq!(evicted[0].0, "bad");
            assert_eq!(
                evicted[0].1.reason,
                if stalls {
                    DetachReason::Stall
                } else {
                    DetachReason::Error
                }
            );
            assert_eq!(
                evicted[0].1.detail.contains("stalled"),
                stalls,
                "{evicted:?}"
            );
            assert_eq!(
                r.tenants()
                    .iter()
                    .find(|t| t.id == "bad")
                    .unwrap()
                    .evicted(),
                Some(&evicted[0].1)
            );
            // Healthy tenant keeps flowing; the evicted one gets nothing more
            r.on_record(&at(6, 0x30)).await.unwrap();
            r.on_record(&at(5, 0x38)).await.unwrap();
            r.on_idle().await.unwrap();
            r.on_idle_advance(0x40).await.unwrap();
            r.flush().await.unwrap();
            assert!(sink(&r, "good").seen.contains(&0x30));
            assert!(sink(&r, "good").advances.contains(&0x40));
            assert!(!sink(&r, "bad").seen.contains(&0x38));
            assert!(!sink(&r, "bad").advances.contains(&0x40));
        }
    }

    #[tokio::test]
    async fn single_database_layout_keeps_callback_errors_fatal() {
        let bad = Fake {
            fail: Some("idle"),
            ..Fake::default()
        };
        let mut r = router(false, vec![("default", 5, bad)]);
        assert!(r.on_idle().await.is_err());
        assert!(r.evictions().is_empty());
    }

    #[test]
    fn mark_evicted_keeps_first_reason() {
        let mut r = router(true, vec![("a", 5, Fake::default())]);
        r.mark_evicted("a", Eviction::new(DetachReason::Error, "first"));
        r.mark_evicted("a", Eviction::new(DetachReason::Lag, "second"));
        let ev = r.evictions();
        assert_eq!(
            ev,
            vec![("a".into(), Eviction::new(DetachReason::Error, "first"))]
        );
    }

    /// Same relation OID in two databases reaches only the tenant following
    /// the database that wrote it, in order, and moves rather than copies
    /// when one tenant takes the record
    #[tokio::test]
    async fn owned_records_route_by_database_in_order_uncopied() {
        let mut r = router(
            true,
            vec![("a", 5, Fake::default()), ("b", 6, Fake::default())],
        );
        for (db, lsn) in [(5, 0x10), (6, 0x18), (5, 0x20), (6, 0x28)] {
            r.on_record_owned(at(db, lsn)).await.unwrap();
        }
        assert_eq!(sink(&r, "a").seen, [0x10, 0x20]);
        assert_eq!(sink(&r, "b").seen, [0x18, 0x28]);
        assert_eq!((sink(&r, "a").owned, sink(&r, "b").owned), (2, 2));
        // Broadcast copies to each tenant
        let mut checkpoint = at(0, 0x30);
        checkpoint.parsed.blocks.clear();
        checkpoint.parsed.header.resource_manager_id = RmId::Xlog as u8;
        r.on_record_owned(checkpoint).await.unwrap();
        assert_eq!(sink(&r, "a").seen.last(), Some(&0x30));
        assert_eq!(sink(&r, "b").seen.last(), Some(&0x30));
        assert_eq!(r.last_record_start(), 0x30);
    }

    #[test]
    fn header_only_needs_every_fed_tenant() {
        let skips = || Fake {
            header_only: true,
            ..Fake::default()
        };
        let r = router(true, vec![("a", 5, skips()), ("b", 6, skips())]);
        assert!(r.header_only(&at(5, 0x10)));
        let r = router(true, vec![("a", 5, skips()), ("b", 6, Fake::default())]);
        assert!(
            !r.header_only(&at(5, 0x10)),
            "the header names no database, so b's want counts"
        );
    }

    #[test]
    fn may_park_is_the_union_over_tenants_the_record_reaches() {
        let parks = Fake {
            parks: true,
            ..Fake::default()
        };
        let r = router(true, vec![("a", 5, parks), ("b", 6, Fake::default())]);
        assert!(r.may_park(&at(5, 0x10)));
        assert!(!r.may_park(&at(6, 0x10)), "b never parks");
    }

    #[tokio::test]
    async fn detach_and_reattach_keeps_queue_counters_monotonic() {
        let a = Fake {
            send_wait: 0.25,
            queue_secs: [1.0, 2.0, 0.5, 0.25],
            ..Fake::default()
        };
        let b = Fake {
            send_wait: 0.75,
            queue_secs: [3.0, 4.0, 1.5, 0.75],
            ..Fake::default()
        };
        let mut r = router(true, vec![("a", 5, a), ("b", 6, b)]);
        for (db, lsn) in [(5, 0x10), (5, 0x18), (6, 0x20), (6, 0x28), (6, 0x30)] {
            r.on_record(&at(db, lsn)).await.unwrap();
        }
        assert_eq!(r.processed(), 5);
        assert_eq!(r.send_wait_seconds(), 1.0);
        assert_eq!(r.queue_seconds(), [4.0, 6.0, 2.0, 1.0]);

        assert!(r.detach("missing").is_none());
        let detached = r.detach("b").expect("b attached");
        assert_eq!(detached.id, "b");
        r.retire(QueueTotals {
            processed: detached.sink.processed(),
            send_wait_seconds: detached.sink.send_wait_seconds(),
            queue_seconds: detached.sink.queue_seconds(),
        });
        assert_eq!(r.processed(), 5);
        assert_eq!(r.send_wait_seconds(), 1.0);
        assert_eq!(r.queue_seconds(), [4.0, 6.0, 2.0, 1.0]);

        let fresh_b = Fake {
            send_wait: 0.5,
            queue_secs: [0.5, 1.0, 0.25, 0.125],
            ..Fake::default()
        };
        r.attach(RoutedTenant::new("b".into(), vec![6], 0, fresh_b));
        r.on_record(&at(6, 0x38)).await.unwrap();
        assert_eq!(r.processed(), 6);
        assert_eq!(r.send_wait_seconds(), 1.5);
        assert_eq!(r.queue_seconds(), [4.5, 7.0, 2.25, 1.125]);
    }

    struct GatedWorkerSink {
        gate: Arc<tokio::sync::Semaphore>,
        busy: Duration,
    }

    impl RecordSink for GatedWorkerSink {
        fn on_record<'a>(
            &'a mut self,
            _record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            let gate = self.gate.clone();
            let busy = self.busy;
            Box::pin(async move {
                gate.acquire().await.expect("gate open").forget();
                if !busy.is_zero() {
                    tokio::time::sleep(busy).await;
                }
                Ok(())
            })
        }
    }

    fn hold_sink(
        gate: Arc<tokio::sync::Semaphore>,
        batch_size: usize,
        max_records: usize,
        busy: Duration,
    ) -> BoundaryHoldSink {
        let state = Arc::new(tokio::sync::Mutex::new(
            crate::source::shadow_stream::ShadowStreamState::new(1, "sys".into(), 0x1000, 1024),
        ));
        let inner = crate::source::queueing_record_sink::QueueingRecordSink::spawn(
            GatedWorkerSink { gate, busy },
            batch_size,
            max_records,
            None,
        );
        BoundaryHoldSink::new(
            inner,
            crate::source::boundary_hold::CatalogBoundaryGate::new(
                state,
                crate::source::boundary_hold::BoundaryGateConfig::default(),
            ),
        )
    }

    #[tokio::test]
    async fn records_drained_during_close_count_in_retired_totals() {
        let gate_a = Arc::new(tokio::sync::Semaphore::new(10));
        let gate_b = Arc::new(tokio::sync::Semaphore::new(0));
        let mut r: TenantRouter<BoundaryHoldSink> = TenantRouter::new(Duration::from_secs(1), true);
        r.attach(RoutedTenant::new(
            "a".into(),
            vec![5],
            0,
            hold_sink(gate_a, 1, 8, Duration::ZERO),
        ));
        r.attach(RoutedTenant::new(
            "b".into(),
            vec![6],
            0,
            hold_sink(gate_b.clone(), 2, 2, Duration::from_millis(2)),
        ));

        r.on_record(&at(5, 0x10)).await.unwrap();
        for lsn in [0x20, 0x28, 0x30, 0x38, 0x40] {
            r.on_record(&at(6, lsn)).await.unwrap();
        }
        while r.tenants()[0].sink.processed() < 1 {
            tokio::task::yield_now().await;
        }
        assert_eq!(r.tenants()[1].sink.processed(), 0);
        assert_eq!(r.processed(), 1);

        let detached = r.detach("b").expect("b attached");
        let counters = detached.sink.inner.counters();
        let before_send_wait = counters.send_wait_seconds();
        let before_queue_secs = counters.queue_seconds()[0];
        let release = crate::task_scope::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            gate_b.add_permits(5);
        });
        detached
            .sink
            .inner
            .close_reporting(&counters)
            .await
            .unwrap();
        release.await.unwrap();
        r.retire((&counters).into());

        assert_eq!(r.processed(), 6);
        assert!(counters.send_wait_seconds() > before_send_wait);
        assert!(r.send_wait_seconds() >= counters.send_wait_seconds());
        assert!(counters.queue_seconds()[0] > before_queue_secs);
        assert!(r.queue_seconds()[0] >= counters.queue_seconds()[0]);

        let gate_c = Arc::new(tokio::sync::Semaphore::new(1));
        r.attach(RoutedTenant::new(
            "c".into(),
            vec![7],
            0,
            hold_sink(gate_c, 1, 4, Duration::ZERO),
        ));
        r.on_record(&at(7, 0x48)).await.unwrap();
        r.on_record(&at(7, 0x50)).await.unwrap();
        while r.tenants()[1].sink.processed() < 1 {
            tokio::task::yield_now().await;
        }
        let stalled = r.detach("c").expect("c attached");
        let stalled_counters = stalled.sink.inner.counters();
        let timed_out = tokio::time::timeout(
            Duration::from_millis(15),
            stalled.sink.inner.close_reporting(&stalled_counters),
        )
        .await;
        assert!(timed_out.is_err());
        r.retire((&stalled_counters).into());
        assert_eq!(r.processed(), 7);
    }
}
