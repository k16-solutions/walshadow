pub fn quiet_scrape(system: u64, ack: u64, replay: u64, tick: u64) -> String {
    let lag = replay - ack;
    format!(
        r#"# TYPE walshadow_uptime_seconds counter
walshadow_uptime_seconds_total {tick}
walshadow_source_info{{system_id="{system}"}} 1
walshadow_source_timeline 1
walshadow_source_mode{{mode="streaming"}} 1
walshadow_source_mode{{mode="archive"}} 0
walshadow_position_lsn{{at="source_head"}} {replay}
walshadow_pending_outstanding_xids 0
walshadow_pending_undecidable_xids 0
walshadow_config_backfills_pending{{database="other",mode="copy"}} 2
walshadow_config_backfills_pending{{database="postgres",mode="copy"}} 0
walshadow_config_backfills_pending{{database="postgres",mode="base_backup"}} 0
walshadow_config_backfills_pending{{database="postgres",mode="object_store"}} 0
walshadow_tenant_info{{tenant="another",dbname="other",phase="detached",destination="snowflake"}} 1
walshadow_tenant_info{{tenant="fixture",dbname="postgres",phase="active",destination="snowflake"}} 1
walshadow_tenant_ack_lsn{{tenant="another"}} 999
walshadow_tenant_ack_lsn{{tenant="fixture"}} {ack}
walshadow_tenant_resume_safe_lsn{{tenant="fixture"}} {ack}
walshadow_tenant_lag_bytes{{tenant="fixture"}} {lag}
walshadow_tenant_decoder_commit_lsn{{tenant="fixture"}} {ack}
walshadow_tenant_queue_depth{{tenant="fixture"}} 0
walshadow_tenant_xacts_active{{tenant="fixture"}} 0
walshadow_tenant_rows_emitted_total{{tenant="fixture"}} 4
walshadow_tenant_backfill_copy_rows{{tenant="fixture"}} 3
walshadow_snowflake_batches{{tenant="fixture",phase="queued"}} 0
walshadow_snowflake_batches{{tenant="fixture",phase="verified"}} 0
walshadow_snowflake_batches{{tenant="fixture",phase="applied"}} 0
walshadow_snowflake_batches{{tenant="another",phase="queued"}} 5
walshadow_snowflake_outbox_bytes{{tenant="fixture"}} 1024
walshadow_snowflake_oldest_unapplied_seconds{{tenant="fixture"}} 0.0
walshadow_snowflake_merges_in_flight{{tenant="fixture"}} 0
walshadow_snowflake_open_snapshots{{tenant="fixture"}} 0
walshadow_snowflake_schema_barrier_blocked{{tenant="fixture"}} 0
walshadow_snowflake_apply_failed{{tenant="fixture"}} 0
walshadow_snowflake_backoff_seconds{{tenant="fixture"}} 0.0
walshadow_snowflake_merge_seconds_count{{tenant="fixture"}} 2
walshadow_snowflake_generation_ops_total{{tenant="fixture",op="snapshot",phase="published"}} 1
walshadow_snowflake_generation_ops_total{{tenant="fixture",op="truncate",phase="published"}} 0
walshadow_snowflake_generation_ops_total{{tenant="fixture",op="schema",phase="published"}} 0
walshadow_snowflake_generation_ops_total{{tenant="fixture",op="rename",phase="published"}} 0
walshadow_snowflake_generation_ops_total{{tenant="fixture",op="drop",phase="retired"}} 0
# EOF
"#
    )
}
