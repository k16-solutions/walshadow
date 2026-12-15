//! k16 fork: COPY initial loads read from a standby (`[source] replica_host`
//! / `replica_user`), attached to `backfill::copy_backfill` as its `standby`
//! child module. See FORK.md.

use super::*;

use crate::pg::is_recovery_conflict;
use crate::source::source_feed::SourceFeed;
use crate::source::timeline::TimelineHistory;
use tokio_postgres::Client;
use tokio_postgres::types::PgLsn;

/// A standby this far behind `S` is not one to load from
pub(super) const REPLICA_REPLAY_WAIT: Duration = Duration::from_secs(600);
/// Loads a standby's recovery conflicts cancel, re-run in place
const RECOVERY_CONFLICT_ATTEMPTS: u32 = 5;
const STANDBY_PAIR_ATTEMPTS: u64 = 20;

pub(super) struct CopySession {
    pub(super) client: Client,
    history: Option<watch::Receiver<Arc<TimelineHistory>>>,
}

impl CopySession {
    async fn standby(
        pg: &PgConfig,
        database: &str,
        system_id: u64,
        mut history: watch::Receiver<Arc<TimelineHistory>>,
    ) -> anyhow::Result<Self> {
        let source = history.borrow_and_update().clone();
        let timeline = source.target();
        let mut probe = if timeline > 1 {
            let mut cfg = pg.clone();
            cfg.application_name = format!("walshadow-branch-{}", uuid::Uuid::new_v4());
            let mut feed = SourceFeed::connect(&cfg)
                .await
                .context("connect COPY standby history probe")?;
            let id = feed.identify_system().await?;
            anyhow::ensure!(
                id.system_id == system_id && id.timeline == timeline,
                "COPY standby is outside the source timeline history"
            );
            Some((feed, cfg.application_name))
        } else {
            None
        };
        for attempt in 0..STANDBY_PAIR_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(10 * attempt)).await;
            }
            let client = open_sql_client(pg)
                .await
                .context("backfill: standby sql connect")?;
            let row = client
                .query_one(
                    "SELECT pg_catalog.pg_is_in_recovery(), pg_catalog.current_database(), \
                     (pg_catalog.pg_control_system()).system_identifier",
                    &[],
                )
                .await
                .context("verify COPY standby identity")?;
            anyhow::ensure!(
                row.get::<_, bool>(0),
                "configured COPY replica is not a hot standby"
            );
            anyhow::ensure!(
                row.get::<_, &str>(1) == database && row.get::<_, i64>(2) as u64 == system_id,
                "COPY standby database or system ID differs from the source"
            );
            if let Some((feed, name)) = &mut probe {
                let Some(sender) = client
                    .query_opt(
                        "SELECT usename = current_user FROM pg_catalog.pg_stat_replication \
                     WHERE application_name = $1",
                        &[name],
                    )
                    .await
                    .context("locate COPY standby history probe")?
                else {
                    continue;
                };
                anyhow::ensure!(
                    sender.get::<_, Option<bool>>(0) == Some(true),
                    "COPY standby history probe has a different role"
                );
                let raw = feed
                    .timeline_history(timeline)
                    .await?
                    .context("COPY standby has no timeline history")?;
                let actual = TimelineHistory::parse(timeline, &raw)?;
                anyhow::ensure!(
                    actual.entries().len() > 1 && actual.entries() == source.entries(),
                    "COPY standby is outside the source timeline history"
                );
            }
            return Ok(Self {
                client,
                history: Some(history),
            });
        }
        anyhow::bail!("COPY could not pair SQL and history connections on the same standby")
    }

    pub(super) async fn checked(&self) -> anyhow::Result<&Client> {
        if let Some(history) = &self.history {
            let row = self
                .client
                .query_one(
                    "SELECT pg_catalog.pg_is_in_recovery(), pg_catalog.pg_last_wal_replay_lsn(), \
                     (pg_catalog.pg_control_checkpoint()).timeline_id, \
                     (SELECT received_tli FROM pg_catalog.pg_stat_wal_receiver)",
                    &[],
                )
                .await
                .context("verify COPY standby timeline")?;
            anyhow::ensure!(
                row.get::<_, bool>(0),
                "COPY replica is no longer a hot standby"
            );
            let replay = row
                .get::<_, Option<PgLsn>>(1)
                .context("COPY standby has no replay position")?;
            let checkpoint = row.get::<_, i32>(2) as u32;
            let received = row.get::<_, Option<i32>>(3).map(|tli| tli as u32);
            let history = history.borrow();
            anyhow::ensure!(
                !history.has_changed()
                    && history.proves_ancestor(checkpoint, replay.into())
                    && received.is_none_or(|tli| tli == history.target()),
                "COPY standby is outside the source timeline history"
            );
        }
        Ok(&self.client)
    }
}

impl CopyBackfiller {
    pub(super) fn replica_configured(&self) -> bool {
        self.replica_pg.is_some()
            || self.config_rx.as_ref().is_some_and(|rx| {
                let cfg = rx.borrow();
                cfg.source.replica_host.is_some() || cfg.source.replica_user.is_some()
            })
    }

    fn copy_pg(&self) -> anyhow::Result<(PgConfig, bool)> {
        if let Some(rx) = &self.config_rx {
            let cfg = rx.borrow();
            if let Some(replica) = cfg.source.replica_pg_config() {
                return Ok((replica, true));
            }
            if !cfg.source.host.is_empty() {
                anyhow::ensure!(
                    self.replica_pg.is_none(),
                    "configured COPY standby was removed, refusing to read the primary"
                );
                return Ok((cfg.source.to_pg_config(), false));
            }
        }
        Ok(self
            .replica_pg
            .as_ref()
            .map_or_else(|| (self.pg.clone(), false), |pg| (pg.clone(), true)))
    }

    pub(super) async fn open_copy_client(
        &self,
        s_lsn: Pos<Snapshot>,
    ) -> anyhow::Result<CopySession> {
        let (pg, standby) = self.copy_pg()?;
        let session = if standby {
            let system_id = self.inner.lock().await.ledger.system_id;
            CopySession::standby(&pg, &self.pg.database, system_id, self.history_rx.clone()).await?
        } else {
            CopySession {
                client: open_sql_client(&pg)
                    .await
                    .context("backfill: source sql connect")?,
                history: None,
            }
        };
        session
            .client
            .batch_execute(COPY_SESSION_SETUP)
            .await
            .context("backfill: source session setup")?;
        await_replay(session.checked().await?, s_lsn.get(), REPLICA_REPLAY_WAIT)
            .await
            .context("backfill: standby replay")?;
        session.checked().await?;
        Ok(session)
    }

    /// COPY reads this standby instead of the primary: `[source]
    /// replica_host` / `replica_user` for this backfiller's database
    pub fn with_replica(mut self, replica: Option<PgConfig>) -> Self {
        self.replica_pg = replica;
        self
    }

    /// One COPY load, re-run in place when a standby's replay cancels it
    pub(super) async fn copy_retrying_conflicts(
        &self,
        desc: &Arc<RelDescriptor>,
        s_lsn: Pos<Snapshot>,
    ) -> anyhow::Result<CopyOutcome> {
        let mut attempt = 1;
        loop {
            match self.copy_once(desc, s_lsn).await {
                Err(e)
                    if attempt < RECOVERY_CONFLICT_ATTEMPTS
                        && (is_recovery_conflict(&e)
                            || snowflake::is_redacted_recovery_conflict(&e)) =>
                {
                    tracing::warn!(
                        target: "walshadow::backfill",
                        qname = %desc.rel_name,
                        attempt,
                        error = %format!("{e:#}"),
                        "standby cancelled COPY for replay; re-running the load",
                    );
                    attempt += 1;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                res => break res,
            }
        }
    }
}
