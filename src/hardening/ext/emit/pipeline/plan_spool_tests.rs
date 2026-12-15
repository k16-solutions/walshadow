#[test]
fn spool_rejects_excess_rows_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let mut writer = PlanWriter::create(tmp.path().join("1.plan"), u64::MAX, 0);
    writer.spill().unwrap();
    let chunk = EncodedChunk {
        rel: descriptor(1),
        route: route(),
        buffers: Vec::new(),
        rows: u32::MAX as usize + 1,
    };
    let error = writer.write_chunk(0, &chunk).unwrap_err();
    assert!(error.to_string().contains("row count"), "{error}");
    assert_eq!(writer.bytes, 4);
}
