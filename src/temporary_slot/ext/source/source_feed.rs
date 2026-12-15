use super::*;

impl SourceFeed {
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
