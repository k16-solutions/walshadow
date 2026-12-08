use super::*;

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
