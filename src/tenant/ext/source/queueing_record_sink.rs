use super::*;

#[path = "retry_spill.rs"]
mod retry_spill;
pub(super) use retry_spill::Overflow;

#[derive(Clone)]
pub struct QueueCounters {
    processed: Arc<AtomicU64>,
    clock: Arc<WorkerClock>,
    send_wait_nanos: Arc<AtomicU64>,
}

impl QueueCounters {
    pub fn processed(&self) -> u64 {
        self.processed.load(Ordering::Relaxed)
    }

    pub fn send_wait_seconds(&self) -> f64 {
        self.send_wait_nanos.load(Ordering::Relaxed) as f64 / 1e9
    }

    pub fn queue_seconds(&self) -> [f64; 4] {
        self.clock.seconds()
    }
}

impl QueueingRecordSink {
    pub fn counters(&self) -> QueueCounters {
        QueueCounters {
            processed: self.processed.clone(),
            clock: self.clock.clone(),
            send_wait_nanos: Arc::new(AtomicU64::new(self.send_wait_nanos)),
        }
    }

    pub async fn close_reporting(mut self, counters: &QueueCounters) -> Result<(), SinkError> {
        let flushed = self.flush_buf().await;
        counters
            .send_wait_nanos
            .store(self.send_wait_nanos, Ordering::Relaxed);
        flushed?;
        self.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snowflake::config::AckAfter;
    use tokio::sync::Semaphore;

    struct GatedSink {
        gate: Arc<Semaphore>,
        fail: bool,
    }

    impl RecordSink for GatedSink {
        fn on_record<'a>(
            &'a mut self,
            _record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            let gate = self.gate.clone();
            let fail = self.fail;
            Box::pin(async move {
                gate.acquire().await.expect("gate open").forget();
                if fail {
                    return Err(SinkError::Other("boom".into()));
                }
                Ok(())
            })
        }
    }

    fn rec(lsn: u64) -> Record<'static> {
        Record {
            source_lsn: lsn,
            next_lsn: lsn + 8,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_spilled_transaction_opens_its_span_only_on_replay() {
        let _guard = crate::ops::trace::SAMPLE_TEST_GUARD.lock().await;
        crate::ops::trace::set_sample_ratio(1.0);
        let reg = TxnSpanRegistry::new();
        let mut sink = QueueingRecordSink::spawn(
            GatedSink {
                gate: Arc::new(Semaphore::new(3)),
                fail: false,
            },
            1,
            1,
            Some(reg.clone()),
        )
        .with_prescan(Arc::new(|r| {
            assert_eq!(r.source_lsn, r.parsed.header.xact_id as u64)
        }));
        let dir = tempfile::tempdir().unwrap();
        let (tx, status) =
            tokio::sync::watch::channel(crate::snowflake::retry::RetryStats::default());
        tx.send_modify(|s| s.transient = 1);
        sink.enable_retry_spill(dir.path().to_owned(), status, AckAfter::Apply);
        for xid in 1..=3 {
            let mut record = rec(xid);
            record.parsed.header.xact_id = xid as u32;
            sink.on_record(&record).await.unwrap();
        }
        let counters = sink.counters();
        assert_eq!(counters.processed(), 0);
        assert!(!reg.is_sampled(3));
        tx.send_modify(|s| s.transient = 0);
        sink.close().await.unwrap();
        assert_eq!(counters.processed(), 3);
        for xid in 1..=3 {
            assert!(reg.txn_span(xid).is_some());
        }
    }

    #[tokio::test]
    async fn spill_and_decoder_errors_leave_failed_records_unprocessed() {
        for directory_exists in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let gate = Arc::new(Semaphore::new(0));
            let mut sink = QueueingRecordSink::spawn(
                GatedSink {
                    gate: gate.clone(),
                    fail: true,
                },
                1,
                1,
                None,
            );
            let (tx, status) =
                tokio::sync::watch::channel(crate::snowflake::retry::RetryStats::default());
            tx.send_modify(|s| s.transient = 1);
            let directory = if directory_exists {
                dir.path().to_owned()
            } else {
                dir.path().join("missing")
            };
            sink.enable_retry_spill(directory, status, AckAfter::Outbox);
            sink.on_record(&rec(1)).await.unwrap();
            tokio::task::yield_now().await;
            sink.on_record(&rec(2)).await.unwrap();
            let result = sink.on_record(&rec(3)).await;
            assert_eq!(result.is_ok(), directory_exists);
            assert_eq!(sink.in_flight(), if directory_exists { 3 } else { 2 });
            gate.add_permits(1);
            while sink.worker_alive() {
                tokio::task::yield_now().await;
            }
            assert_eq!(sink.in_flight(), 0);
            assert_eq!(sink.processed(), 0);
            assert!(sink.flush().await.unwrap_err().to_string().contains("boom"));
        }
    }

    #[tokio::test]
    async fn close_reporting_updates_counters_through_drain_and_flush_error() {
        let gate = Arc::new(Semaphore::new(0));
        let mut sink = QueueingRecordSink::spawn(
            GatedSink {
                gate: gate.clone(),
                fail: false,
            },
            4,
            16,
            None,
        );
        sink.on_record(&rec(0x10)).await.unwrap();
        sink.on_record(&rec(0x18)).await.unwrap();
        let counters = sink.counters();
        assert_eq!(counters.processed(), 0);
        gate.add_permits(2);
        sink.close_reporting(&counters).await.unwrap();
        assert_eq!(counters.processed(), 2);
        assert!(counters.send_wait_seconds() >= 0.0);
        assert!(counters.queue_seconds().iter().sum::<f64>() > 0.0);

        let fail_gate = Arc::new(Semaphore::new(0));
        let mut failing = QueueingRecordSink::spawn(
            GatedSink {
                gate: fail_gate.clone(),
                fail: true,
            },
            1,
            4,
            None,
        );
        failing.on_record(&rec(0x20)).await.unwrap();
        fail_gate.add_permits(1);
        while failing.worker_alive() {
            tokio::task::yield_now().await;
        }
        let fail_counters = failing.counters();
        assert!(failing.close_reporting(&fail_counters).await.is_err());
        assert_eq!(fail_counters.processed(), 0);
    }

    #[tokio::test]
    async fn cancelled_drain_stops_the_blocked_worker() {
        let gate = Arc::new(Semaphore::new(0));
        let mut sink = QueueingRecordSink::spawn(
            GatedSink {
                gate: gate.clone(),
                fail: false,
            },
            1,
            4,
            None,
        );
        sink.on_record(&rec(0x10)).await.unwrap();
        let worker = sink.worker.as_ref().unwrap().abort_handle();
        let counters = sink.counters();
        let mut drain = Box::pin(sink.close_reporting(&counters));
        assert!(futures::poll!(&mut drain).is_pending());
        drop(drain);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !worker.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(counters.processed(), 0);
        assert_eq!(Arc::strong_count(&gate), 1);
    }
}
