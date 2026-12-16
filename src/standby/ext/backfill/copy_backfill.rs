//! k16 fork: COPY initial loads read from a standby (`[source] replica_host`
//! / `replica_user`), attached to `backfill::copy_backfill` as its `standby`
//! child module. See FORK.md.

use super::*;

use crate::pg::is_recovery_conflict;
use crate::source::source_feed::SourceFeed;
use crate::source::timeline::TimelineHistory;
use tokio_postgres::Client;
use tokio_postgres::types::PgLsn;
use walrus::pg::replication::conn::SystemIdentity;

/// A standby this far behind `S` is not one to load from
pub(super) const REPLICA_REPLAY_WAIT: Duration = Duration::from_secs(600);
/// Loads a standby's recovery conflicts cancel, re-run in place
const RECOVERY_CONFLICT_ATTEMPTS: u32 = 5;
const STANDBY_PAIR_ATTEMPTS: u64 = 20;

pub(super) struct CopySession {
    pub(super) client: Client,
    standby: Option<Standby>,
}

struct Standby {
    probe: Mutex<SourceFeed>,
    system_id: u64,
    history: watch::Receiver<Arc<TimelineHistory>>,
}

fn verify_identity(
    id: SystemIdentity,
    system_id: u64,
    history: &watch::Receiver<Arc<TimelineHistory>>,
) -> anyhow::Result<()> {
    let source = history.borrow();
    anyhow::ensure!(
        id.system_id == system_id,
        "COPY standby system ID differs from the source"
    );
    anyhow::ensure!(
        !source.has_changed()
            && id.timeline == source.target()
            && source.proves_ancestor(id.timeline, id.xlogpos),
        "COPY standby is outside the source timeline history"
    );
    Ok(())
}

enum Pairing {
    Ready,
    RetrySql,
    Redial,
}

fn pair_standby(same_role: Option<bool>, rotating: bool) -> anyhow::Result<Pairing> {
    match same_role {
        Some(true) => Ok(Pairing::Ready),
        None => Ok(Pairing::RetrySql),
        Some(false) if rotating => Ok(Pairing::Redial),
        Some(false) => anyhow::bail!("COPY standby history probe has a different role"),
    }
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
        let rotating = crate::source_credentials::deferred(pg).is_some();
        let mut retry_probe = None;
        for attempt in 0..STANDBY_PAIR_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(10 * attempt)).await;
            }
            let (application, mut probe) = if let Some(pair) = retry_probe.take() {
                pair
            } else {
                let mut cfg = pg.clone();
                cfg.application_name = format!("walshadow-branch-{}", uuid::Uuid::new_v4());
                let mut probe = SourceFeed::connect(&cfg)
                    .await
                    .context("connect COPY standby history probe")?;
                verify_identity(probe.identify_system().await?, system_id, &history)?;
                (cfg.application_name, probe)
            };
            let client = open_sql_client(pg)
                .await
                .context("backfill: standby sql connect")?;
            let row = client
                .query_one(
                    "SELECT pg_catalog.pg_is_in_recovery(), pg_catalog.current_database(), \
                     (SELECT usename = current_user FROM pg_catalog.pg_stat_replication \
                      WHERE application_name = $1)",
                    &[&application],
                )
                .await
                .context("verify COPY standby identity")?;
            anyhow::ensure!(
                row.get::<_, bool>(0),
                "configured COPY replica is not a hot standby"
            );
            anyhow::ensure!(
                row.get::<_, &str>(1) == database,
                "COPY standby database differs from the source"
            );
            match pair_standby(row.get(2), rotating)? {
                Pairing::Ready => {}
                Pairing::RetrySql => {
                    retry_probe = Some((application, probe));
                    continue;
                }
                Pairing::Redial => continue,
            }
            if timeline > 1 {
                let raw = probe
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
                standby: Some(Standby {
                    probe: Mutex::new(probe),
                    system_id,
                    history,
                }),
            });
        }
        anyhow::bail!("COPY could not pair SQL and history connections on the same standby")
    }

    pub(super) async fn checked(&self) -> anyhow::Result<&Client> {
        if let Some(standby) = &self.standby {
            let row = self
                .client
                .query_one(
                    "SELECT pg_catalog.pg_is_in_recovery(), pg_catalog.pg_last_wal_replay_lsn(), \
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
            let received = row.get::<_, Option<i32>>(2);
            let id = standby.probe.lock().await.identify_system().await?;
            verify_identity(id, standby.system_id, &standby.history)?;
            // GetStandbyFlushRecPtr in PG src/backend/replication/walsender.c
            // includes flushed WAL ahead of replay only on the replay timeline
            anyhow::ensure!(
                id.xlogpos >= u64::from(replay)
                    && received.is_none_or(|tli| tli as u32 == id.timeline),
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
                standby: None,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unmatched_standby_reuses_the_history_probe_even_with_a_rotating_login() {
        for rotating in [false, true] {
            assert!(matches!(
                pair_standby(None, rotating),
                Ok(Pairing::RetrySql)
            ));
            assert!(matches!(
                pair_standby(Some(true), rotating),
                Ok(Pairing::Ready)
            ));
        }
        assert!(matches!(
            pair_standby(Some(false), true),
            Ok(Pairing::Redial)
        ));
        assert!(pair_standby(Some(false), false).is_err());
    }

    #[test]
    fn copy_rejects_an_old_position_or_a_changed_source_branch() {
        let (tx, history) = watch::channel(Arc::new(TimelineHistory::parse(2, b"1 0/10").unwrap()));
        let id = SystemIdentity {
            system_id: 7,
            timeline: 2,
            xlogpos: 0x10,
        };
        let check = |id| verify_identity(id, 7, &history);
        check(id).unwrap();
        assert!(check(SystemIdentity { system_id: 8, ..id }).is_err());
        let before = SystemIdentity { xlogpos: 0xf, ..id };
        assert!(check(before).is_err());
        assert!(
            check(SystemIdentity {
                timeline: 1,
                ..before
            })
            .is_err()
        );
        tx.send_replace(Arc::new(TimelineHistory::parse(2, b"1 0/8").unwrap()));
        assert!(check(id).is_err());
    }
}
