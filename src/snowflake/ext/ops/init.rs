use super::*;

impl InitOpts {
    pub(super) async fn init_snowflake(
        &self,
        client: &tokio_postgres::Client,
        source: Table,
        findings: &[String],
    ) -> Result<()> {
        let listed = introspect::tables(client, self.namespace.as_deref())
            .await
            .context("list source tables")?;
        let picked = select_tables(&listed, self, terminal())?;
        let mut doc = build_config(source, Table::new(), &picked, &self.initial_load);
        doc.remove("ch");
        doc.extend(snowflake_config());
        self.publish_config(&doc)?;
        println!("\nwrote {}", self.config.display());
        for rel in &picked {
            println!("  {} {}", rel.namespace, rel.name);
        }
        if picked.is_empty() {
            println!("no tables selected, add them before starting replication");
        }
        if findings.iter().any(|line| line.starts_with("  ✗")) {
            println!("fix the ✗ items above before starting the daemon");
        }
        println!(
            "\nset the Snowflake account URL, stage bucket and remaining settings, then validate\n  walshadow-stream validate --config {}",
            self.config.display()
        );
        Ok(())
    }
}

fn snowflake_config() -> Table {
    toml::toml! {
        [destination]
        kind = "snowflake"

        [stream]
        replicate_all = false

        [snowflake]
        account_url = ""
        user = "WALSHADOW_SERVICE"
        role = "WALSHADOW_REPLICATOR"
        warehouse = "WALSHADOW_WH"
        database = "REPLICA_DB"
        internal_schema = "WALSHADOW_INTERNAL"

        [snowflake.auth]
        method = "oauth"
        token_file = "/run/secrets/walshadow/snowflake-oauth-token"

        [snowflake.state]
        directory = "/var/lib/walshadow/snowflake"
        max_bytes = 10_737_418_240_i64

        [snowflake.stage]
        bucket = ""
        prefix = "walshadow/replica-db"
        region = "us-east-2"
        name = "REPLICA_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snowflake::config::DestinationConfig;

    #[test]
    fn require_the_operators_account_and_bucket() {
        let mut config = snowflake_config();
        assert!(DestinationConfig::from_table(&config).is_err());
        let sf = config.get_mut("snowflake").unwrap();
        sf["account_url"] = "https://example-test.snowflakecomputing.com".into();
        let error = DestinationConfig::from_table(&config).unwrap_err();
        assert!(format!("{error:#}").contains("bucket"), "{error:#}");
        let sf = config.get_mut("snowflake").unwrap();
        sf["stage"]["bucket"] = "replication-test".into();
        DestinationConfig::from_table(&config).unwrap();
    }
}
