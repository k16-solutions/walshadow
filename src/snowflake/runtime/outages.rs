use super::tests::{child_result, sql_result};
use super::*;
use crate::ops::metrics::{MetricsSnapshot, render};
use crate::snowflake::stage::tests::{row, schema};
use crate::snowflake::state::BatchPhase;
use serde_json::json;
use std::path::Path;
use tokio::time::timeout;

const OPENED: &str = r#"{"next_continuation_token":"cont","channel_status":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":0,"rows_errors":0}}"#;
const REJECTED: &str = r#"{"next_continuation_token":"cont","channel_status":{"channel_status_code":"ACTIVE","rows_inserted":0,"rows_parsed":1,"rows_errors":1}}"#;
const APPENDED: &str = r#"{"next_continuation_token":"next"}"#;
const MERGED: &str = r#"{"statementHandle":"00000000-0000-0000-0000-000000000001","statementHandles":["00000000-0000-0000-0000-000000000002","00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000004","00000000-0000-0000-0000-000000000005"]}"#;
const WAIT: Duration = Duration::from_secs(5);

fn event(sequence: u64) -> SnowflakeRow {
    SnowflakeRow {
        event_id: format!("event-{sequence}"),
        key: format!("key-{sequence}"),
        record_lsn: sequence,
        ..row()
    }
}

fn live(sequence: u64) -> DurableBatch {
    live_row(event(sequence))
}

fn live_row(row: SnowflakeRow) -> DurableBatch {
    let sequence = row.record_lsn;
    let payload = serde_json::to_vec(&Payload {
        schema: schema(),
        rows: vec![row],
        snapshot: None,
        pending_generation: None,
    })
    .unwrap();
    let mut hash = Sha256::new();
    hash.update(sequence.to_be_bytes());
    hash.update(&payload);
    DurableBatch {
        id: hex::encode(hash.finalize()),
        channel: pipe_name(&schema()),
        sequence,
        expected_rows: 1,
        payload,
    }
}

fn successful_apply(batch: &DurableBatch) -> Vec<(u16, &'static str)> {
    let channel = format!("WS_{}", batch.sequence % 8);
    let status = json!({"channel_statuses":{channel:{
        "channel_status_code":"ACTIVE","last_committed_offset_token":batch.id,
        "rows_inserted":1,"rows_parsed":1,"rows_errors":0
    }}})
    .to_string();
    vec![
        (200, OPENED),
        (200, APPENDED),
        (200, Box::leak(status.into_boxed_str())),
        (200, sql_result(json!([["1"]]))),
        (200, sql_result(json!([]))),
        (200, MERGED),
        (200, child_result(2)),
        (200, child_result(3)),
        (200, child_result(4)),
        (200, child_result(5)),
        (200, sql_result(json!([[batch.id, "1"]]))),
    ]
}

async fn runtime(
    dir: &Path,
    responses: Vec<(u16, &'static str)>,
    outbox: bool,
) -> (
    Arc<SnowflakeRuntime>,
    tokio_util::task::AbortOnDropHandle<Vec<String>>,
) {
    let (mut runtime, requests) =
        SnowflakeRuntime::for_test_with_limit(dir, responses, live(1).payload.len() as u64).await;
    runtime.config.merge_interval_ms = 1;
    runtime.config.max_in_flight = 1;
    runtime
        .ready
        .lock()
        .await
        .insert(table_key(&schema()), serde_json::to_vec(&schema()).unwrap());
    let runtime = Arc::new(runtime);
    if outbox {
        runtime.spawn_appliers().unwrap();
    }
    (runtime, requests)
}

#[tokio::test]
async fn outbox_metrics_follow_durable_phases_across_restart_and_collection() {
    let dir = tempfile::tempdir().unwrap();
    let batch = live(1);
    let bytes = batch.payload.len();
    let scrape = |runtime: &SnowflakeRuntime| {
        render(MetricsSnapshot {
            snowflake_retries: std::collections::BTreeMap::from([(
                "acme".into(),
                runtime.retry_status(),
            )]),
            ..Default::default()
        })
    };
    let age = |body: &str| {
        body.lines()
            .find_map(|line| {
                line.strip_prefix(r#"walshadow_snowflake_oldest_unapplied_seconds{tenant="acme"} "#)
            })
            .unwrap()
            .parse::<f64>()
            .unwrap()
    };
    let counts =
        |body: &str, phases: [usize; 3], held: usize| {
            for (phase, count) in ["queued", "verified", "applied"].into_iter().zip(phases) {
                assert!(body.lines().any(|line| line
                    == format!(
                        r#"walshadow_snowflake_batches{{tenant="acme",phase="{phase}"}} {count}"#
                    )));
            }
            for (metric, count) in [("outbox_bytes", held), ("outbox_capacity_bytes", bytes)] {
                assert!(body.lines().any(|line| line
                    == format!(r#"walshadow_snowflake_{metric}{{tenant="acme"}} {count}"#)));
            }
        };
    let (first, requests) = runtime(dir.path(), vec![], false).await;
    counts(&scrape(&first), [0, 0, 0], 0);
    first.state.enqueue(&batch).unwrap();
    first.state.enqueue(&batch).unwrap();
    counts(&scrape(&first), [1, 0, 0], bytes);
    first.state.mark_verified(&batch.id).unwrap();
    first.state.mark_verified(&batch.id).unwrap();
    counts(&scrape(&first), [0, 1, 0], bytes);
    drop(first);
    assert!(requests.await.unwrap().is_empty());
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (reopened, requests) = runtime(dir.path(), vec![], false).await;
    let body = scrape(&reopened);
    counts(&body, [0, 1, 0], bytes);
    assert!(age(&body) >= 0.02);
    reopened.state.mark_applied(&batch.id).unwrap();
    reopened.state.mark_applied(&batch.id).unwrap();
    assert_eq!(age(&scrape(&reopened)), 0.0);
    assert_eq!(reopened.state.gc_applied().unwrap(), 0);
    counts(&scrape(&reopened), [0, 0, 1], 0);
    assert_eq!(reopened.state.gc_applied().unwrap(), 1);
    counts(&scrape(&reopened), [0, 0, 0], 0);
    assert!(requests.await.unwrap().is_empty());
}

async fn metered_tail(
    runtime: &Arc<SnowflakeRuntime>,
    pool: &crate::budget::MemoryBudget,
) -> Arc<crate::emit::stats::EmitterStats> {
    use crate::config::DestEmitter;
    use crate::emit::pipeline::{fatal::Fatal, tail};
    use crate::emitter_config::EmitterConfig;
    let stats = Arc::new(crate::emit::stats::EmitterStats::default());
    let cfg = EmitterConfig {
        tenant_output: Some(Arc::new(crate::budget::TenantOutput::new(pool.clone()))),
        snowflake: RuntimeSlot::of(runtime.clone()),
        ..Default::default()
    };
    let (tx, ack, parts) = tail::spawn(
        DestEmitter::new(Arc::new(cfg), None),
        1,
        stats.clone(),
        Arc::default(),
        Fatal::new(),
    )
    .await
    .unwrap();
    parts.close(tx, ack).await;
    stats
}

#[tokio::test]
async fn shutdown_cancels_tenant_preflight_before_the_first_response() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, _) = runtime(dir.path(), vec![], false).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    runtime
        .http
        .edit_config(|cfg| cfg.account_url = url.parse().unwrap());
    let shutdown = tokio_util::sync::CancellationToken::new();
    runtime.stop_retries_on_shutdown(shutdown.clone());
    let startup = crate::task_scope::spawn({
        let runtime = runtime.clone();
        async move { runtime.start_tenant().await }
    });
    let (_socket, _) = timeout(WAIT, listener.accept()).await.unwrap().unwrap();
    shutdown.cancel();
    let error = timeout(WAIT, startup).await.unwrap().unwrap().unwrap_err();
    assert!(matches!(
        error.downcast_ref::<Failure>(),
        Some(Failure::Shutdown)
    ));
    assert_eq!(runtime.retry_status().borrow().retries, 0);
}

#[tokio::test]
async fn shutdown_releases_blocked_toast_without_stopping_healthy_appliers() {
    use crate::toast::{ChunkStore, ToastRow};
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = runtime(dir.path(), vec![], true).await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    runtime.stop_retries_on_shutdown(shutdown.clone());
    let occupied = live(1);
    runtime.state.enqueue(&occupied).unwrap();
    let toast = runtime.state.toast_store();
    let rows = [ToastRow {
        db_oid: 0,
        toast_relid: 3,
        blkno: 1,
        offnum: 1,
        chunk_id: 7,
        chunk_seq: 0,
        chunk_data: bytes::Bytes::from_static(b"data"),
        lsn: 100,
    }];
    let mut blocked = toast.put(&rows);
    assert!(futures::poll!(&mut blocked).is_pending());
    shutdown.cancel();
    timeout(WAIT, blocked).await.unwrap().unwrap_err();
    assert!(!runtime.retries.stop.is_cancelled());
    assert_eq!(runtime.retry_status().borrow().retries, 0);
    assert_eq!(runtime.state.pending().unwrap(), [occupied]);
    assert!(requests.await.unwrap().is_empty());
}

#[tokio::test]
async fn shutdown_interrupts_full_outbox_before_any_transport_retry() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = runtime(dir.path(), vec![], true).await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    runtime.stop_retries_on_shutdown(shutdown.clone());
    let occupied = live(1);
    runtime.state.enqueue(&occupied).unwrap();
    let mut blocked = Box::pin(runtime.deliver(schema(), vec![event(2)]));
    assert!(
        timeout(Duration::from_millis(25), &mut blocked)
            .await
            .is_err()
    );
    shutdown.cancel();
    let error = timeout(WAIT, blocked).await.unwrap().unwrap_err();
    assert!(matches!(
        error.downcast_ref::<Failure>(),
        Some(Failure::Shutdown)
    ));
    assert_eq!(runtime.retry_status().borrow().retries, 0);
    assert_eq!(runtime.state.pending().unwrap(), [occupied]);
    assert!(requests.await.unwrap().is_empty());
}

#[tokio::test]
async fn rejected_preflight_never_replays_or_acknowledges_the_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = runtime(dir.path(), vec![(403, "forbidden")], true).await;
    let batch = live(1);
    runtime.state.enqueue(&batch).unwrap();
    let error = runtime.start_tenant().await.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<Failure>(), Some(Failure::Http { status, .. }) if *status == 403)
    );
    assert_eq!(runtime.retry_status().borrow().retries, 0);
    assert_eq!(runtime.outbox_outstanding(), 0);
    assert_eq!(runtime.state.pending().unwrap(), [batch]);
    assert_eq!(requests.await.unwrap().len(), 1);
}

#[tokio::test]
async fn recovery_reserves_memory_before_reading_the_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, _) = runtime(dir.path(), vec![], false).await;
    let mut batch = live(1);
    batch.payload = b"bad payload".to_vec();
    runtime.state.enqueue(&batch).unwrap();
    let pool = crate::budget::MemoryBudget::cluster(8192);
    let stats = metered_tail(&runtime, &pool).await;
    let admission = pool.admit(pool.admission_max()).await;
    let reserve = pool.acquire(pool.leaf_max()).await;
    let mut recovery = Box::pin(runtime.recover());
    assert!(
        futures::poll!(&mut recovery).is_pending(),
        "decoded without a permit"
    );
    assert_eq!(pool.waits_total(), 1);
    drop(reserve);
    let err = timeout(WAIT, recovery).await.unwrap().unwrap_err();
    assert!(err.to_string().contains("decode durable Snowflake batch"));
    assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(runtime.state.pending().unwrap(), [batch]);
    drop(admission);
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn cancelled_replay_returns_memory_and_rechecks_the_receipt_after_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, _) = runtime(dir.path(), vec![], false).await;
    let batch = live(1);
    runtime.state.enqueue(&batch).unwrap();
    let pool = MemoryBudget::cluster(8192);
    let stats = metered_tail(&runtime, &pool).await;
    let gate = runtime.in_flight.acquire().await.unwrap();
    let mut replay = Box::pin(runtime.recover());
    assert!(futures::poll!(&mut replay).is_pending());
    assert_eq!(pool.resident_bytes(), 2 * batch.payload.len() as u64);
    drop(replay);
    drop(gate);
    assert_eq!(pool.resident_bytes(), 0);
    assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(
        runtime.state.pending().unwrap(),
        std::slice::from_ref(&batch)
    );
    let admission = pool.admit(pool.admission_max()).await;
    let reserve = pool.acquire(pool.leaf_max()).await;
    let mut replay = Box::pin(runtime.recover());
    assert!(futures::poll!(&mut replay).is_pending());
    runtime.state.mark_verified(&batch.id).unwrap();
    runtime.state.mark_applied(&batch.id).unwrap();
    drop(reserve);
    replay.await.unwrap();
    runtime.apply_saved(&batch.id, Replay::Retry).await.unwrap();
    drop(admission);
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn verified_merge_retains_only_receipt_metadata_when_replay_owns_the_reserve() {
    let dir = tempfile::tempdir().unwrap();
    let batches = (1..=8)
        .map(|seq| {
            live_row(SnowflakeRow {
                key: "x".repeat(64 << 10),
                ..event(seq)
            })
        })
        .collect::<Vec<_>>();
    let receipts = batches
        .iter()
        .map(|batch| (batch.id.clone(), batch.expected_rows))
        .collect::<Vec<_>>();
    let (runtime, requests) =
        SnowflakeRuntime::for_test(dir.path(), vec![(200, sql_result(json!(receipts)))]).await;
    let runtime = Arc::new(runtime);
    let mut bytes = 0;
    for batch in batches {
        bytes += batch.payload.len();
        runtime.state.enqueue(&batch).unwrap();
        runtime.state.mark_verified(&batch.id).unwrap();
    }
    let id = &receipts[0].0;
    let charge = 2 * runtime.state.pending_payload_len(id).unwrap().unwrap();
    let pool = MemoryBudget::cluster(2 * charge.next_multiple_of(256));
    assert!(bytes > pool.total());
    let stats = metered_tail(&runtime, &pool).await;
    let admission = pool.admit(pool.admission_max()).await;
    let replay = runtime.output.get().unwrap().acquire(charge).await;
    let first = runtime.state.get_batch(id).unwrap().unwrap();
    assert!(pool.try_acquire(1).is_none());
    let selected = timeout(
        WAIT,
        merge_queue::select(runtime.state.clone(), &first, &schema(), None),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(selected.len(), receipts.len());
    for (index, batch) in selected.iter().enumerate() {
        let VerifiedBatch {
            id,
            sequence,
            expected_rows,
        } = batch;
        assert_eq!(*sequence, index as u64 + 1);
        assert_eq!(
            (id, *expected_rows),
            (&receipts[index].0, receipts[index].1)
        );
    }
    let plan = TableSqlPlan::new(&schema(), &runtime.config.internal_schema).unwrap();
    runtime.read_back_group(&plan, &selected).await.unwrap();
    assert!(runtime.state.pending_ids().unwrap().is_empty());
    assert_eq!(requests.await.unwrap().len(), 1);
    assert_eq!(
        stats.output_resident_bytes.load(Ordering::Relaxed),
        replay.bytes()
    );
    assert!(pool.peak_bytes() <= pool.total() as u64);
    assert_eq!(pool.overshoots_total(), 0);
    drop((replay, admission));
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn a_full_applier_pool_shares_one_reload_reserve_while_live_output_is_full() {
    let dir = tempfile::tempdir().unwrap();
    let batches: Vec<_> = (1..=16).map(live).collect();
    let (runtime, requests) = SnowflakeRuntime::for_test(
        dir.path(),
        vec![(200, sql_result(json!([["1"]]))); batches.len()],
    )
    .await;
    assert_eq!(runtime.config.max_in_flight, batches.len());
    runtime
        .ready
        .lock()
        .await
        .insert(table_key(&schema()), serde_json::to_vec(&schema()).unwrap());
    let runtime = Arc::new(runtime);
    let peak = 2 * batches.iter().map(|b| b.payload.len()).max().unwrap();
    let pool = MemoryBudget::cluster(2 * peak.next_multiple_of(256));
    let stats = metered_tail(&runtime, &pool).await;
    let live = pool.admit(pool.admission_max()).await;
    let gate = runtime.in_flight.acquire().await.unwrap();
    runtime.spawn_appliers().unwrap();
    for batch in &batches {
        runtime.state.enqueue(batch).unwrap();
        runtime
            .schedule(runtime.appliers.get().unwrap(), batch.id.clone(), false)
            .unwrap();
    }
    let output = runtime.output.get().unwrap();
    timeout(WAIT, async {
        while output.waits_total() + pool.waits_total() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(runtime.outbox_outstanding(), batches.len() as u64);
    let charged = stats.output_resident_bytes.load(Ordering::Relaxed);
    assert!(charged > 0 && charged <= peak as u64);
    drop(gate);
    timeout(WAIT, runtime.quiesce()).await.unwrap().unwrap();
    assert_eq!(requests.await.unwrap().len(), batches.len());
    assert!(runtime.state.pending_ids().unwrap().is_empty());
    assert!(pool.peak_bytes() <= pool.total() as u64);
    assert_eq!(pool.overshoots_total(), 0);
    drop(live);
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn appliers_can_free_disk_with_full_admission_and_pay_for_each_reload() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = runtime(
        dir.path(),
        vec![(403, "offline"), (200, sql_result(json!([["1"]])))],
        true,
    )
    .await;
    let pool = crate::budget::MemoryBudget::cluster(8192);
    let stats = metered_tail(&runtime, &pool).await;
    let batch = live(1);
    runtime.state.enqueue(&batch).unwrap();
    let admission = pool.admit(pool.admission_max()).await;
    let reserve = pool.acquire(pool.leaf_max()).await;
    let mut status = runtime.retry_status();
    runtime
        .schedule(runtime.appliers.get().unwrap(), batch.id.clone(), false)
        .unwrap();
    timeout(WAIT, async {
        while pool.waits_total() == 0 && status.borrow().failed == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.waits_total(), 1, "applier skipped the memory budget");
    let gate = runtime.in_flight.acquire().await.unwrap();
    drop(reserve);
    timeout(WAIT, async {
        while stats.output_resident_bytes.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(stats.output_resident_bytes.load(Ordering::Relaxed) >= batch.payload.len() as u64);
    drop(gate);
    timeout(WAIT, status.wait_for(|s| s.failed == 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    let reserve = pool.acquire(pool.leaf_max()).await;
    runtime.retries.wake.notify_waiters();
    timeout(WAIT, async {
        while pool.waits_total() < 2 && runtime.outbox_outstanding() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.waits_total(), 2);
    drop(reserve);
    timeout(WAIT, runtime.quiesce()).await.unwrap().unwrap();
    assert_eq!(
        runtime.state.phase(&batch.id).unwrap(),
        Some(BatchPhase::Applied)
    );
    assert_eq!(stats.output_resident_bytes.load(Ordering::Relaxed), 0);
    assert!(
        requests
            .await
            .unwrap()
            .iter()
            .all(|r| r.contains(&batch.id))
    );
    drop(admission);
    assert_eq!(pool.resident_bytes(), 0);
    assert_eq!(pool.overshoots_total(), 0);
}

#[tokio::test]
async fn pending_rows_still_wait_for_receipts_in_outbox_mode() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = runtime(
        dir.path(),
        vec![(503, "offline"), (200, sql_result(json!([["1"]])))],
        true,
    )
    .await;
    let mut status = runtime.retry_status();
    let mut delivery = Box::pin(runtime.enqueue_pending_delivery(schema(), vec![event(1)], 7));
    tokio::select! {
        result = &mut delivery => panic!("returned before receipt: {result:?}"),
        result = timeout(WAIT, status.wait_for(|s| s.transient == 1)) => { result.unwrap().unwrap(); },
    }
    assert_eq!(runtime.outbox_outstanding(), 0);
    let batches = runtime.state.pending().unwrap();
    assert_eq!(batches.len(), 1);
    let payload: Payload = serde_json::from_slice(&batches[0].payload).unwrap();
    assert_eq!(payload.pending_generation, Some(7));
    let id = timeout(WAIT, delivery).await.unwrap().unwrap();
    assert_eq!(id, batches[0].id);
    assert_eq!(runtime.state.phase(&id).unwrap(), Some(BatchPhase::Applied));
    assert!(requests.await.unwrap()[1].contains(&id));
}

#[tokio::test]
async fn apply_replays_a_throttled_append_under_the_original_id_and_waits_for_the_receipt() {
    use crate::toast::{ChunkStore, ToastRow};
    let dir = tempfile::tempdir().unwrap();
    let batch = live(1);
    let mut responses = vec![
        (200, "127.0.0.1"),
        (200, "test-token"),
        (200, OPENED),
        (429, "busy"),
        (200, sql_result(json!([]))),
    ];
    responses.extend(successful_apply(&batch));
    let (runtime, requests) = runtime(dir.path(), responses, false).await;
    let mut status = runtime.retry_status();
    let mut delivery = Box::pin(runtime.deliver(schema(), vec![event(1)]));
    tokio::select! {
        result = &mut delivery => panic!("returned before apply: {result:?}"),
        result = timeout(WAIT, status.wait_for(|s| s.transient == 1)) => { result.unwrap().unwrap(); },
    }
    assert_eq!(
        runtime.state.pending().unwrap(),
        std::slice::from_ref(&batch)
    );
    assert_eq!(
        runtime.state.phase(&batch.id).unwrap(),
        Some(BatchPhase::Queued)
    );
    assert_eq!(status.borrow().failed, 0);
    let toast = runtime.state.toast_store();
    let rows = [ToastRow {
        db_oid: 0,
        toast_relid: 3,
        blkno: 1,
        offnum: 1,
        chunk_id: 7,
        chunk_seq: 0,
        chunk_data: bytes::Bytes::from_static(b"data"),
        lsn: 100,
    }];
    let mut blocked = toast.put(&rows);
    assert!(futures::poll!(&mut blocked).is_pending());
    timeout(WAIT, delivery).await.unwrap().unwrap();
    timeout(WAIT, blocked).await.unwrap().unwrap();
    assert_eq!(
        runtime.state.phase(&batch.id).unwrap(),
        Some(BatchPhase::Applied)
    );
    assert_eq!(status.borrow().retries, 1);
    assert_eq!(status.borrow().backoff_ms(), 0);
    let requests = requests.await.unwrap();
    assert!(requests[4].contains(&batch.id));
    for (request, kind) in [
        (&requests[4], "receipt"),
        (&requests[10], "merge"),
        (requests.last().unwrap(), "receipt"),
    ] {
        assert_eq!(
            crate::snowflake::http::tests::request_query_tag(request),
            json!({"tenant": "acme", "schema": "DB", "table": "T", "kind": kind})
        );
    }
    assert_eq!(requests[3], requests[6]);
    assert!(requests[3].contains(&request_id(&batch.id, "append").to_string()));
    assert!(requests[3].contains(&format!(r#""_WS_BATCH_ID":"{}""#, batch.id)));
    assert_eq!(
        requests.iter().filter(|r| r.contains("MERGE INTO")).count(),
        1
    );
}

#[tokio::test]
async fn live_apply_releases_its_output_charge_before_the_merge_wait() {
    let dir = tempfile::tempdir().unwrap();
    let batch = live(1);
    let mut responses = vec![(200, "127.0.0.1"), (200, "test-token")];
    responses.extend(successful_apply(&batch));
    let (mut runtime, _requests) = SnowflakeRuntime::for_test(dir.path(), responses).await;
    runtime.config.merge_interval_ms = 60_000;
    runtime
        .ready
        .lock()
        .await
        .insert(table_key(&schema()), serde_json::to_vec(&schema()).unwrap());
    let runtime = Arc::new(runtime);
    let pool = MemoryBudget::cluster(8192);
    let output = runtime.output_budget(
        &crate::budget::TenantOutput::new(pool.clone()),
        Arc::default(),
    );
    let charge = output.admit(1024).await;
    let mut delivery =
        Box::pin(runtime.deliver_batch(schema(), vec![event(1)], None, Some(charge)));
    let released = async {
        while pool.resident_bytes() != 0 {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        biased;
        result = &mut delivery => panic!("merged before the merge interval: {result:?}"),
        result = timeout(WAIT, released) => result.unwrap(),
    }
    let verified = async {
        while runtime.state.phase(&batch.id).unwrap() != Some(BatchPhase::Verified) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        biased;
        result = &mut delivery => panic!("merged before the merge interval: {result:?}"),
        result = timeout(WAIT, verified) => result.unwrap(),
    }
    assert_eq!(pool.resident_bytes(), 0);
}

#[tokio::test]
async fn snapshot_retries_preserve_attribution_and_reconcile_an_ambiguous_merge() {
    use crate::snowflake::http::tests::request_query_tag;
    use crate::snowflake::stage::tests::local_stage;
    use crate::snowflake::test_support::{attr, desc};
    use crate::snowflake::types::SnowflakeValue;
    let dir = tempfile::tempdir().unwrap();
    let done = sql_result(json!([]));
    let one = sql_result(json!([["1"]]));
    let (runtime, requests) = SnowflakeRuntime::for_test(
        dir.path(),
        vec![
            (429, "busy"),
            (200, done),
            (200, done),
            (200, done),
            (200, one),
            (503, "lost response"),
            (200, one),
        ],
    )
    .await;
    let (stage, uploads) = local_stage(vec![(503, vec![]), (200, vec![])]).await;
    assert!(runtime.stage.set(stage).is_ok());
    let mut id = attr(1, "id", 23);
    id.not_null = true;
    let table = desc("inventory", vec![id], Some(vec![1]));
    let schema = runtime.schema(&table).unwrap();
    runtime
        .ready
        .lock()
        .await
        .insert(table_key(&schema), serde_json::to_vec(&schema).unwrap());
    let generation = timeout(WAIT, runtime.prepare_snapshot(&table, 100, "load"))
        .await
        .unwrap()
        .unwrap();
    let input = SnowflakeRow {
        values: vec![SnowflakeValue::Number("42".into())],
        load_generation: generation.generation_id,
        ..row()
    };
    let batch = timeout(WAIT, runtime.deliver_snapshot(schema, vec![input], "load"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        runtime.state.phase(&batch).unwrap(),
        Some(BatchPhase::Applied)
    );
    assert_eq!(runtime.retry_status().borrow().retries, 3);
    let uploads = uploads.await.unwrap();
    assert_eq!(uploads[0].lines().next(), uploads[1].lines().next());
    assert!(uploads[0].starts_with(&format!(
        "PUT /test-bucket/walshadow/stage/{}/{}-",
        table.oid, batch
    )));
    let requests = requests.await.unwrap();
    assert_eq!(requests[0], requests[1]);
    assert!(requests[3].contains("COPY INTO") && requests[3].contains(&batch));
    assert!(requests[5].contains("MERGE INTO"));
    assert!(requests[6].contains(&batch));
    let kinds = [
        "ddl", "ddl", "receipt", "copy", "verify", "merge", "receipt",
    ];
    assert_eq!(requests.len(), kinds.len());
    for (request, kind) in requests.iter().zip(kinds) {
        assert_eq!(
            request_query_tag(request),
            json!({"tenant": "acme", "schema": "public", "table": "inventory", "kind": kind})
        );
    }
}

#[tokio::test]
async fn prewarm_leaves_throttled_setup_to_the_delivery_worker() {
    use crate::snowflake::test_support::{attr, desc};
    let dir = tempfile::tempdir().unwrap();
    let (runtime, requests) = SnowflakeRuntime::for_test(dir.path(), vec![(503, "busy")]).await;
    let mut id = attr(1, "id", 23);
    id.not_null = true;
    let table = desc("inventory", vec![id], Some(vec![1]));
    runtime
        .prepare_start_table(&table, "copy", false)
        .await
        .unwrap();
    assert_eq!(
        runtime
            .state
            .get_metadata(&format!("publication-pending/{}", table.oid))
            .unwrap()
            .as_deref(),
        Some(b"1".as_slice())
    );
    assert!(!requests.is_finished());
    let error = timeout(WAIT, runtime.prepare_start_table(&table, "none", true))
        .await
        .unwrap()
        .unwrap_err();
    assert!(crate::snowflake::retry::transient(&error));
    assert_eq!(requests.await.unwrap().len(), 1);
    assert_eq!(runtime.retry_status().borrow().retries, 0);
    assert!(runtime.ready.lock().await.is_empty());
}

#[tokio::test]
async fn auth_rejections_and_invalid_rows_fail_without_transient_retries() {
    for (code, responses) in [
        (
            401,
            vec![(401, r#"{"code":"390144","message":"HTTP 503"}"#); 2],
        ),
        (503, vec![(503, r#"{"code":"390114"}"#); 2]),
        (
            401,
            [(200, "127.0.0.1"), (200, "token"), (401, "invalid")].repeat(2),
        ),
        (403, vec![(200, "127.0.0.1"), (403, "forbidden")]),
        (
            422,
            vec![
                (200, "127.0.0.1"),
                (200, "test-token"),
                (200, OPENED),
                (422, "invalid"),
            ],
        ),
        (
            0,
            vec![(200, "127.0.0.1"), (200, "test-token"), (200, REJECTED)],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (runtime, requests) = runtime(dir.path(), responses, false).await;
        let error = timeout(WAIT, runtime.deliver(schema(), vec![event(1)]))
            .await
            .unwrap()
            .unwrap_err();
        if code == 0 {
            assert!(matches!(
                error.downcast_ref::<Failure>(),
                Some(Failure::RejectedRows(1))
            ));
        } else {
            assert!(
                matches!(error.downcast_ref::<Failure>(), Some(Failure::Http {status, ..}) if status.as_u16() == code)
            );
        }
        assert_eq!(runtime.retry_status().borrow().retries, 0);
        assert_eq!(runtime.state.pending().unwrap(), [live(1)]);
        requests.await.unwrap();
    }
}

#[tokio::test]
async fn outbox_retries_a_rejected_batch_and_fences_ddl_and_producers_until_it_applies() {
    let dir = tempfile::tempdir().unwrap();
    let first = live(1);
    let second = live(2);
    let mut responses = vec![
        (200, "127.0.0.1"),
        (200, "test-token"),
        (200, REJECTED),
        (200, sql_result(json!([]))),
    ];
    responses.extend(successful_apply(&first));
    responses.extend(successful_apply(&second));
    let (runtime, requests) = runtime(dir.path(), responses, true).await;
    let mut status = runtime.retry_status();
    let snapshot = MetricsSnapshot {
        snowflake_retries: std::collections::BTreeMap::from([("acme".into(), status.clone())]),
        ..Default::default()
    };
    runtime.deliver(schema(), vec![event(1)]).await.unwrap();
    timeout(WAIT, status.wait_for(|s| s.failed == 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(runtime.outbox_outstanding(), 1);
    assert_eq!(status.borrow().transient, 0);
    assert_eq!(
        runtime.state.pending().unwrap(),
        std::slice::from_ref(&first)
    );
    let mut out = toml::Table::new();
    snapshot.add_snowflake_status(&mut out);
    let row_status = &out["snowflake"]["acme"];
    assert_eq!(row_status["apply_failed"].as_bool(), Some(true));
    assert_eq!(row_status["retrying"].as_bool(), Some(false));
    assert_eq!(row_status["retries"].as_integer(), Some(1));
    assert!(row_status["backoff_ms"].as_integer().unwrap() > 0);
    let body = render(snapshot.clone());
    assert!(body.contains("walshadow_snowflake_apply_failed{tenant=\"acme\"} 1"));
    assert!(body.contains("walshadow_snowflake_retries_total{tenant=\"acme\"} 1"));
    let seconds = body
        .lines()
        .find_map(|line| {
            line.strip_prefix(r#"walshadow_snowflake_backoff_seconds{tenant="acme"} "#)
        })
        .unwrap();
    assert_eq!(
        seconds.parse::<f64>().unwrap(),
        row_status["backoff_ms"].as_integer().unwrap() as f64 / 1_000.0
    );
    let mut next = Box::pin(runtime.deliver(schema(), vec![event(2)]));
    assert!(timeout(Duration::from_millis(25), &mut next).await.is_err());
    assert!(
        timeout(Duration::from_millis(25), runtime.quiesce())
            .await
            .is_err()
    );
    assert_eq!(
        runtime.state.pending().unwrap(),
        std::slice::from_ref(&first)
    );
    timeout(WAIT, next).await.unwrap().unwrap();
    timeout(WAIT, runtime.quiesce()).await.unwrap().unwrap();
    assert_eq!(runtime.outbox_outstanding(), 0);
    assert!(runtime.state.pending().unwrap().is_empty());
    for batch in [first, second] {
        assert_eq!(
            runtime.state.phase(&batch.id).unwrap(),
            Some(BatchPhase::Applied)
        );
    }
    snapshot.add_snowflake_status(&mut out);
    assert_eq!(
        out["snowflake"]["acme"]["apply_failed"].as_bool(),
        Some(false)
    );
    assert_eq!(out["snowflake"]["acme"]["backoff_ms"].as_integer(), Some(0));
    assert!(render(snapshot).contains("walshadow_snowflake_apply_failed{tenant=\"acme\"} 0"));
    let requests = requests.await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.contains("application/x-ndjson"))
            .count(),
        2
    );
    assert_eq!(
        requests.iter().filter(|r| r.contains("MERGE INTO")).count(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn waiting_at_the_byte_limit_never_replaces_a_pending_batch() {
    let dir = tempfile::tempdir().unwrap();
    let (runtime, _) = runtime(dir.path(), vec![], false).await;
    let first = live(1);
    runtime.state.enqueue(&first).unwrap();
    let mut next = std::pin::pin!(runtime.enqueue_durable(live(2), "orders"));
    assert!(futures::poll!(&mut next).is_pending());
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(timeout(Duration::from_secs(2), &mut next).await.is_err());
    assert_eq!(runtime.state.pending().unwrap(), [first]);
    runtime.stop_retries();
    assert!(next.await.is_err());
}

#[tokio::test]
async fn interrupted_outbox_preserves_only_durable_rows_and_probes_receipts_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let batch = live(1);
    {
        let (runtime, requests) = runtime(dir.path(), vec![(503, "offline")], true).await;
        let mut status = runtime.retry_status();
        runtime.deliver(schema(), vec![event(1)]).await.unwrap();
        timeout(WAIT, status.wait_for(|s| s.transient == 1))
            .await
            .unwrap()
            .unwrap();
        requests.await.unwrap();
        let mut waiting = Box::pin(runtime.deliver(schema(), vec![event(2)]));
        assert!(
            timeout(Duration::from_millis(25), &mut waiting)
                .await
                .is_err()
        );
        runtime.stop_retries();
        for result in [waiting.await, runtime.quiesce().await] {
            assert!(matches!(
                result.unwrap_err().downcast_ref::<Failure>(),
                Some(Failure::Shutdown)
            ));
        }
        assert_eq!(
            runtime.state.pending().unwrap(),
            std::slice::from_ref(&batch)
        );
    }
    let (reopened, requests) = runtime(
        dir.path(),
        vec![
            (200, sql_result(json!([["2"]]))),
            (200, sql_result(json!([["1"]]))),
        ],
        true,
    )
    .await;
    let mut status = reopened.retry_status();
    reopened.recover().await.unwrap();
    timeout(WAIT, status.wait_for(|s| s.failed == 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        reopened.state.pending().unwrap(),
        std::slice::from_ref(&batch)
    );
    assert_eq!(reopened.outbox_outstanding(), 1);
    reopened.retries.wake.notify_waiters();
    timeout(WAIT, reopened.quiesce()).await.unwrap().unwrap();
    assert_eq!(
        reopened.state.phase(&batch.id).unwrap(),
        Some(BatchPhase::Applied)
    );
    let requests = requests.await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|request| request.contains(&batch.id)
        && request.contains("SELECT")
        && !request.contains("MERGE INTO")));
}

async fn ctl(socket: &Path, verb: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
    stream.write_all(verb.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
    let mut out = String::new();
    stream.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test(start_paused = true)]
async fn ctl_reports_hard_failures_and_only_an_accepted_reload_wakes_the_applier() {
    use crate::config::{CliOverrides, ConfigResolver, ResolverBoot};
    use crate::emitter_config::EmitterConfig;
    use crate::ops::control::{self, DEFAULT_FRAGMENT, SharedCtx};
    use crate::snowflake::config::DestinationConfig;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("walshadow.toml");
    let socket = dir.path().join("ctl.sock");
    let mut config: toml::Table = include_str!("../../../config/snowflake.toml")
        .parse()
        .unwrap();
    config["snowflake"]["state"]["directory"] = dir.path().to_str().unwrap().into();
    config["snowflake"]["auth"]["token_file"] = "unused".into();
    config["snowflake"]
        .as_table_mut()
        .unwrap()
        .insert("ack_after".into(), "outbox".into());
    let (mut runtime, _) = SnowflakeRuntime::for_test(dir.path(), vec![]).await;
    runtime.config = DestinationConfig::from_table(&config)
        .unwrap()
        .snowflake
        .unwrap();
    runtime
        .http
        .edit_config(|cfg| *cfg = runtime.config.http_config().unwrap());
    let runtime = Arc::new(runtime);
    let mut base = EmitterConfig::for_database(&config, "app").unwrap();
    base.snowflake = RuntimeSlot::of(runtime.clone());
    let (resolver, _rx) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        Some(path.clone()),
        toml::Table::new(),
        crate::mapping::mapping_handle(Default::default()),
        ResolverBoot::default(),
    );
    let ctx = SharedCtx {
        ch_config: path.clone(),
        fragment: control::fragment_path(&path, DEFAULT_FRAGMENT).unwrap(),
        cli_base: toml::Table::new(),
        metrics: Default::default(),
        reloader: Default::default(),
    };
    ctx.reloader
        .set_tenant_resolver("acme", Some(resolver))
        .await;
    let mut status = runtime.retry_status();
    ctx.metrics
        .update(|snap| {
            snap.snowflake_retries.insert("acme".into(), status.clone());
        })
        .await;
    let server = control::serve(socket.clone(), ctx).unwrap();
    let task = crate::task_scope::spawn(async move {
        let mut attempts = 0;
        runtime
            .retries
            .run(Policy::Outbox("queued"), |_| {
                attempts += 1;
                async move {
                    ensure!(attempts > 6, Failure::RejectedRows(1));
                    Ok(())
                }
            })
            .await
    });
    status.wait_for(|s| s.retries == 6).await.unwrap();
    tokio::time::resume();
    assert!(status.borrow().backoff_ms() >= 16_000);
    let valid = toml::to_string(&config).unwrap();
    std::fs::write(&path, valid.replace("REPLICA_DB", "OTHER_DB")).unwrap();
    let reported = ctl(&socket, "status").await;
    let reported: toml::Table = reported.strip_prefix("OK\n").unwrap().parse().unwrap();
    assert_eq!(
        reported["snowflake"]["acme"]["apply_failed"].as_bool(),
        Some(true)
    );
    assert!(ctl(&socket, "reload").await.starts_with("ERR"));
    assert!(!task.is_finished());
    std::fs::write(&path, valid).unwrap();
    let reply = ctl(&socket, "reload").await;
    assert!(reply.starts_with("OK"), "{reply}");
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    let cleared = ctl(&socket, "status").await;
    let cleared: toml::Table = cleared.strip_prefix("OK\n").unwrap().parse().unwrap();
    assert_eq!(
        cleared["snowflake"]["acme"]["apply_failed"].as_bool(),
        Some(false)
    );
    server.abort();
}
