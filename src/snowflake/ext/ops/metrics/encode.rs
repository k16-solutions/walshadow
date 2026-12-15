pub(super) fn shared_help<'a>(name: &str, upstream: &'a str) -> &'a str {
    match name {
        "walshadow_bootstrap_deferred_replayed_bytes" => {
            "Encoded bytes processed by active deferred TOAST replays, excluding prefetched batches. Does not imply destination acknowledgment."
        }
        "walshadow_pending_rows" => "Undecided backup rows written to pending storage.",
        "walshadow_toast_chunks_stored" => {
            "Chunk rows persisted to the TOAST store during bootstrap or streaming."
        }
        "walshadow_toast_tombstones_stored" => {
            "Delete tombstone rows persisted to the TOAST store."
        }
        "walshadow_toast_values_fetched" => {
            "Values reassembled from the TOAST store outside the current transaction buffer."
        }
        "walshadow_source_mode" => {
            "Current daemon activity. Exactly one mode is 1. Initial load builds the destination from a backup. During streaming a pause takes precedence over archive catch-up and timeline crossing."
        }
        "walshadow_worker_seconds" => {
            "Wall time by worker and state, credited at the end of each span. Busy includes destination round trips and failed attempts. Batcher and inserter times sum across running workers. A long stall can read zero until the span ends."
        }
        "walshadow_position_lsn" => {
            "WAL byte positions at one sample. Source head comes from live WAL messages. Decoder commit is the minimum nonzero tenant position, ack is the destination watermark and floor is the durable resume position. Unknown positions are omitted."
        }
        "walshadow_commit_timestamp_seconds" => {
            "Unix commit time at source and destination acknowledgment. In tenant mode ack follows the tenant limiting progress. Source minus ack excludes unread WAL. Time since ack includes source idleness."
        }
        _ => upstream,
    }
}
