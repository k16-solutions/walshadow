use super::*;
use crate::bootstrap::BootstrapAttempt;

pub(super) fn validate(args: &Args, start: &ShadowStart) -> Result<()> {
    anyhow::ensure!(
        matches!(start, ShadowStart::Bootstrap(_, BootstrapAttempt::Direct)),
        "--temporary-slot requires a fresh direct bootstrap, cannot resume"
    );
    for dir in [
        &args.spill_dir,
        &args.out_dir,
        &args.bootstrap_shadow_data_dir,
    ] {
        if dir.try_exists()? {
            anyhow::ensure!(
                dir.read_dir()?.next().transpose()?.is_none(),
                "--temporary-slot requires an empty directory at {}",
                dir.display()
            );
        }
    }
    Ok(())
}

pub(super) async fn reserve(feed: &mut SourceFeed, slot: &str) -> Result<()> {
    let source_version_num = feed.server_version_num();
    supported_major(source_version_num)?;
    walshadow::preflight::source(walshadow::preflight::SourceInputs {
        source_version_num,
        source_sql: feed.sql_client().await?,
        slot: None,
        ch_config: None,
    })
    .await?
    .into_result()
    .context("pre-flight rejected temporary slot source")?;
    feed.create_temporary_slot(slot).await?;
    tracing::info!(target: "walshadow", slot, "temporary physical replication slot ready");
    Ok(())
}
