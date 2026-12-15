use super::*;

impl SourceFeed {
    pub fn check_temporary_feedback(&mut self) -> Result<()> {
        if let Some(error) = self.parked_status_error.take() {
            return Err(error.context("temporary slot feedback failed while WAL was parked"));
        }
        Ok(())
    }

    pub async fn attach_with_temporary_slot<T>(
        &mut self,
        limit: Duration,
        attach: impl Future<Output = T>,
    ) -> Result<T> {
        tokio::pin!(attach);
        tokio::time::timeout(limit, async {
            loop {
                self.check_temporary_feedback()?;
                tokio::select! {
                    biased;
                    result = &mut attach => return Ok(result),
                    () = tokio::time::sleep_until(self.status_due()) => {}
                }
                self.send_parked_status(StandbyStatus::default()).await;
                self.receive_deadline = None;
            }
        })
        .await
        .context("temporary slot tenant attachment timed out")?
    }

    pub async fn bootstrap_clients(
        &mut self,
    ) -> Result<(&Client, impl AsyncFnMut() -> Result<SystemIdentity>)> {
        self.sql_client().await?;
        let conn = &mut self.conn;
        Ok((self.sql_client.as_ref().unwrap(), async move || {
            conn.identify_system().await
        }))
    }

    pub async fn create_temporary_slot(&mut self, name: &str) -> Result<()> {
        anyhow::ensure!(
            (1..=63).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_')),
            "temporary slot names must contain 1 to 63 lowercase ASCII letters, digits or underscores"
        );
        let timeout = self.conn.query_rows("SHOW wal_sender_timeout").await?;
        let [row] = timeout.as_slice() else {
            anyhow::bail!("missing wal_sender_timeout on temporary replication connection")
        };
        let setting = row
            .first()
            .and_then(Option::as_deref)
            .context("missing wal_sender_timeout")?;
        let millis: i64 = self
            .sql_client()
            .await?
            .query_one(
                "SELECT (1000 * EXTRACT(EPOCH FROM $1::text::interval))::bigint",
                &[&setting],
            )
            .await?
            .get(0);
        if millis > 0 {
            anyhow::ensure!(
                millis > 50,
                "wal_sender_timeout is below the feedback interval"
            );
            self.status_interval = self
                .status_interval
                .min(Duration::from_millis(millis as u64) / 3);
        }
        let rows = self
            .conn
            .query_rows(&format!(
                "CREATE_REPLICATION_SLOT \"{name}\" TEMPORARY PHYSICAL (RESERVE_WAL true)"
            ))
            .await
            .context("create temporary physical replication slot")?;
        anyhow::ensure!(
            matches!(rows.as_slice(), [row] if row.first().and_then(Option::as_deref) == Some(name)),
            "source did not confirm creation of temporary slot {name}"
        );
        Ok(())
    }
}
