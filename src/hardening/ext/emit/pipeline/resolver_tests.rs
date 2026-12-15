#[tokio::test]
async fn seal_task_panic_trips_fatal() {
    let mut batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
    batch.blocks[0].buffers.clear();
    let fatal = run_one(batch, false).await;
    let message = fatal
        .message()
        .expect("seal task failure must stop the pipeline");
    assert!(message.contains("seal task"), "{message}");
}
