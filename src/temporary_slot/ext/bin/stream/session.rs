use super::*;
use crate::bootstrap::BootstrapAttempt;

pub(super) fn validate(args: &Args, start: &ShadowStart) -> Result<()> {
    anyhow::ensure!(
        matches!(start, ShadowStart::Bootstrap(_, BootstrapAttempt::Direct)),
        "--temporary-slot requires a fresh direct bootstrap, cannot resume"
    );
    // The API's audit log and crash records outlive runs, and the daemon
    // opens them under the spill directory before the session starts
    let api_state = crate::api::state_dir(args);
    for dir in [
        &args.spill_dir,
        &args.out_dir,
        &args.bootstrap_shadow_data_dir,
    ] {
        if dir.try_exists()? {
            for entry in dir.read_dir()? {
                anyhow::ensure!(
                    entry?.path() == api_state,
                    "--temporary-slot requires an empty directory at {}",
                    dir.display()
                );
            }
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

pub(super) struct TenantWork<'a> {
    pub feed: &'a mut SourceFeed,
    pub shutdown: &'a CancellationToken,
    pub temporary: bool,
}

impl TenantWork<'_> {
    pub async fn run<T>(
        &mut self,
        limit: Duration,
        work: impl AsyncFnOnce(Option<&mut SourceFeed>) -> T,
    ) -> Result<Option<T>> {
        if !self.temporary {
            return Ok(Some(work(Some(self.feed)).await));
        }
        tokio::select! {
            biased;
            () = self.shutdown.cancelled() => Ok(None),
            result = self.feed.with_temporary_slot_feedback(limit, work(None)) => result.map(Some),
        }
    }
}
