use super::config::AckAfter;
use super::retry::{Failure, Policy, Retries};
use crate::emit::pipeline::{ack, fatal::Fatal};
use crate::pos::{EmitterAck, Monotone, Pos};
use crate::record::{Done, Record, RecordSink, Route, SinkError};
use crate::source::boundary_hold::{BoundaryGateConfig, BoundaryHoldSink, CatalogBoundaryGate};
use crate::source::queueing_record_sink::QueueingRecordSink;
use crate::source::shadow_stream::ShadowStreamState;
use crate::tenant::DetachReason;
use crate::tenant::router::{Eviction, RoutedTenant, TenantRouter};
use std::pin::Pin;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use tokio::time::timeout;
use walrus::pg::walparser::RmId;

#[derive(Default)]
struct Destination {
    retries: Retries,
    offline: AtomicBool,
    applied: Mutex<Vec<u64>>,
    advance: Arc<Monotone<EmitterAck>>,
    scanned: AtomicU64,
}

struct Recorder(Arc<Destination>, ack::AckHandle);

impl RecordSink for Recorder {
    fn wants(record: &Record<'_>) -> bool {
        record.route != Route::ToShadow
    }

    fn on_record<'a>(
        &'a mut self,
        record: &'a Record<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        let dest = &self.0;
        Box::pin(async move {
            if dest.offline.load(Ordering::Acquire) {
                dest.retries
                    .run(Policy::Transport, |_| async {
                        anyhow::ensure!(
                            !dest.offline.load(Ordering::Acquire),
                            Failure::Http {
                                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                                code: None,
                                detail: "account unavailable".into(),
                            }
                        );
                        Ok(())
                    })
                    .await
                    .map_err(SinkError::ctx("deliver"))?;
            }
            assert_eq!(
                &record.parsed.main_data[..],
                record.source_lsn.to_le_bytes()
            );
            dest.applied.lock().unwrap().push(record.source_lsn);
            Ok(())
        })
    }

    fn on_idle_advance<'a>(
        &'a mut self,
        lsn: u64,
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        self.1.trailing(lsn);
        Box::pin(Done)
    }
}

fn boundary(queue: QueueingRecordSink) -> BoundaryHoldSink {
    let state = ShadowStreamState::new(1, "sys".into(), 0x1000, 1024 * 1024);
    BoundaryHoldSink::new(
        queue,
        CatalogBoundaryGate::new(
            Arc::new(tokio::sync::Mutex::new(state)),
            BoundaryGateConfig::default(),
        ),
    )
}

fn record(lsn: u64, db_oid: Option<u32>) -> Record<'static> {
    let mut record = Record {
        source_lsn: lsn,
        next_lsn: lsn + 1,
        route: Route::ToDecoder,
        xact_db: db_oid,
        ..Default::default()
    };
    record.parsed.main_data = lsn.to_le_bytes().to_vec().into();
    record.parsed.main_data_len = 8;
    record.parsed.header.resource_manager_id = RmId::Xact as u8;
    record
}

async fn through(dest: &Destination, target: u64) {
    timeout(
        Duration::from_secs(5),
        dest.advance.watch().wait(Pos::new(target)),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn recovery_fences_queued_and_spilled_records_including_trailing_acks() {
    for resume in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let dest = Arc::new(Destination::default());
        let (ack, collector) = ack::spawn(dest.advance.clone(), Fatal::new());
        let recorder = Recorder(dest.clone(), ack);
        let (release, recovered) = tokio::sync::oneshot::channel();
        let ready = Arc::new(AtomicBool::new(false));
        let mut queue = QueueingRecordSink::spawn_after(
            async move {
                recovered.await.unwrap()?;
                Ok(recorder)
            },
            Some(ready.clone()),
            2,
            2,
            Duration::from_millis(1),
            None,
        );
        let (_status, retry) = tokio::sync::watch::channel(super::retry::RetryStats::default());
        queue.enable_retry_spill(dir.path().to_owned(), retry, AckAfter::Apply);
        timeout(Duration::from_secs(5), async {
            for lsn in 1..=24 {
                let mut r = record(lsn, None);
                if lsn % 3 == 0 {
                    r.route = Route::ToShadow;
                }
                queue.on_record_owned(r).await.unwrap();
            }
            queue.flush().await.unwrap();
        })
        .await
        .expect("blocked before the first retry");
        assert_eq!(queue.in_flight(), 24);
        assert_eq!(queue.processed(), 0);
        assert!(!ready.load(Ordering::Acquire));
        assert_eq!(dest.advance.get(), Pos::ZERO);
        assert!(dest.applied.lock().unwrap().is_empty());
        if resume {
            release.send(Ok(())).unwrap();
            queue.on_record_owned(record(25, None)).await.unwrap();
            queue.close().await.unwrap();
            assert!(ready.load(Ordering::Acquire));
            collector.await.unwrap();
            assert_eq!(dest.advance.get(), Pos::new(25));
            let expected: Vec<_> = (1..=25).filter(|lsn| lsn % 3 != 0).collect();
            assert_eq!(*dest.applied.lock().unwrap(), expected);
        } else {
            release
                .send(Err(SinkError::Other("invalid recovery".into())))
                .unwrap();
            let err = queue.close().await.unwrap_err();
            assert!(err.to_string().contains("invalid recovery"));
            collector.await.unwrap();
            assert_eq!(dest.advance.get(), Pos::ZERO);
            assert!(dest.applied.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn only_the_offline_tenant_spills_and_catches_up_in_order_after_long_outages() {
    const ROWS: u64 = 4096;
    for seconds in [600, 1800, 3600, 21600] {
        let dir = tempfile::tempdir().unwrap();
        let mut router = TenantRouter::new(Duration::from_secs(5), true);
        let offline = Arc::new(Destination::default());
        let healthy = Arc::new(Destination::default());
        let fatal = Fatal::new();
        let mut collectors = Vec::new();
        offline.offline.store(true, Ordering::Release);
        for (name, oid, dest) in [("offline", 1, &offline), ("healthy", 2, &healthy)] {
            let seen = dest.clone();
            let (ack, collector) = ack::spawn(dest.advance.clone(), fatal.clone());
            collectors.push(collector);
            let mut queue = QueueingRecordSink::spawn_with_idle(
                Recorder(dest.clone(), ack),
                16,
                16,
                Duration::from_secs(60),
                None,
            )
            .with_prescan(Arc::new(move |_| {
                seen.scanned.fetch_add(1, Ordering::Relaxed);
            }));
            queue.enable_retry_spill(
                dir.path().to_owned(),
                dest.retries.subscribe(),
                AckAfter::Apply,
            );
            router.attach(RoutedTenant::new(
                name.into(),
                vec![oid],
                0,
                boundary(queue),
            ));
        }
        for lsn in 1..=ROWS {
            router.on_record_owned(record(lsn, None)).await.unwrap();
        }
        router.flush().await.unwrap();
        through(&healthy, ROWS).await;
        assert_eq!(router.get_mut("offline").unwrap().sink.in_flight(), ROWS);
        assert_eq!(offline.advance.get(), Pos::ZERO);
        assert_eq!(offline.scanned.load(Ordering::Acquire), 32);
        assert!(router.evictions().is_empty());
        tokio::time::pause();
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        tokio::time::resume();
        assert!(offline.retries.subscribe().borrow().retries >= seconds / 32);
        router
            .on_record_owned(record(ROWS + 1, Some(2)))
            .await
            .unwrap();
        router.flush().await.unwrap();
        through(&healthy, ROWS + 1).await;
        assert_eq!(offline.advance.get(), Pos::ZERO);
        assert_eq!(healthy.retries.subscribe().borrow().retries, 0);
        assert!(router.evictions().is_empty());
        assert_eq!(router.last_record_end(), ROWS + 2);
        let head = router.last_record_end();
        let floor = offline.advance.get().get();
        assert!(Eviction::lag(head, floor, ROWS + 2).is_none());
        assert_eq!(
            Eviction::lag(head, floor, ROWS + 1).unwrap().reason,
            DetachReason::Lag
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let start = Instant::now();
        offline.offline.store(false, Ordering::Release);
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(33)).await;
        tokio::time::resume();
        router
            .on_record_owned(record(ROWS + 2, None))
            .await
            .unwrap();
        router.flush().await.unwrap();
        through(&offline, ROWS + 2).await;
        through(&healthy, ROWS + 2).await;
        let elapsed = start.elapsed();
        eprintln!(
            "local queue, outage {seconds}s, backlog {ROWS} records plus live traffic in {elapsed:?}, {:.0} backlog records/s",
            ROWS as f64 / elapsed.as_secs_f64()
        );
        assert_eq!(offline.scanned.load(Ordering::Acquire), ROWS + 1);
        assert_eq!(offline.retries.subscribe().borrow().transient, 0);
        assert_eq!(router.in_flight(), 0);
        router.on_record(&record(ROWS + 3, None)).await.unwrap();
        router.flush().await.unwrap();
        assert!(router.evictions().is_empty());
        for name in ["offline", "healthy"] {
            router.detach(name).unwrap().sink.close().await.unwrap();
        }
        for collector in collectors {
            collector.await.unwrap();
        }
        assert!(!fatal.is_set());
        for destination in [&offline, &healthy] {
            assert_eq!(destination.advance.get(), Pos::new(ROWS + 3));
        }
        let mut wanted = (1..=ROWS).collect::<Vec<_>>();
        wanted.extend([ROWS + 2, ROWS + 3]);
        assert_eq!(*offline.applied.lock().unwrap(), wanted);
        assert_eq!(
            *healthy.applied.lock().unwrap(),
            (1..=ROWS + 3).collect::<Vec<_>>()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn hard_outbox_failure_does_not_exempt_a_stuck_tenant_from_stall_eviction() {
    struct Stuck;
    impl RecordSink for Stuck {
        fn on_record<'a>(
            &'a mut self,
            _: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            Box::pin(std::future::pending())
        }
    }
    for failed in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut router = TenantRouter::new(Duration::from_secs(5), true);
        let mut queue = QueueingRecordSink::spawn(Stuck, 1, 1, None);
        let (tx, status) = tokio::sync::watch::channel(super::retry::RetryStats::default());
        tx.send_modify(|s| {
            s.failed = failed;
            s.transient = failed;
        });
        queue.enable_retry_spill(dir.path().to_owned(), status, AckAfter::Outbox);
        router.attach(RoutedTenant::new(
            "broken".into(),
            vec![1],
            0,
            boundary(queue),
        ));
        for lsn in 1..=3 {
            router.on_record(&record(lsn, None)).await.unwrap();
        }
        let evictions = router.evictions();
        assert_eq!(evictions.len(), 1);
        assert_eq!(evictions[0].0, "broken");
        assert_eq!(evictions[0].1.reason, DetachReason::Stall);
    }
}
