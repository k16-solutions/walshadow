//! Query the same public current-state view that consumers read.
use crate::Destination;
use anyhow::{Context, Result, ensure};
use std::path::Path;
use walshadow::snowflake::{
    config::DestinationConfig,
    http::{QueryTag, SnowflakeHttp, StatementKind},
    sql::quote_qualified_ident,
};

pub struct SnowflakeDest {
    http: SnowflakeHttp,
    view: String,
    heartbeat_view: Option<String>,
}

impl SnowflakeDest {
    pub fn from_config(path: &Path, view: &str, heartbeat: Option<&str>) -> Result<Self> {
        let text = std::fs::read_to_string(path).context("read Snowflake benchmark config")?;
        let config = DestinationConfig::parse(&text)?
            .snowflake
            .context("benchmark config must select Snowflake")?;
        if let Some(table) = heartbeat {
            let database = Some(config.database.as_str());
            ensure!(
                view.split('.').next() == database && table.split('.').next() == database,
                "the heartbeat and measured views must use the configured database"
            );
        }
        Ok(Self {
            http: SnowflakeHttp::new(config.http_config()?)?,
            view: quote_qualified_ident(view).map_err(anyhow::Error::msg)?,
            heartbeat_view: heartbeat
                .map(quote_qualified_ident)
                .transpose()
                .map_err(anyhow::Error::msg)?,
        })
    }

    async fn scalar(&self, sql: &str) -> Result<u64> {
        let tag = QueryTag {
            tenant: walshadow::tenant::LEGACY_TENANT,
            schema: None,
            table: None,
            kind: StatementKind::Verify,
        };
        let result = self.http.execute_sql_once(sql, tag).await?;
        parse_scalar(&result.rows)
    }
}

fn parse_scalar(rows: &[Vec<serde_json::Value>]) -> Result<u64> {
    ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "Snowflake observation must return one cell"
    );
    rows[0][0]
        .as_u64()
        .or_else(|| rows[0][0].as_str().and_then(|v| v.parse().ok()))
        .context("invalid Snowflake observation")
}

#[async_trait::async_trait]
impl Destination for SnowflakeDest {
    async fn preflight(&self) -> Result<()> {
        self.count_all().await.map(|_| ())
    }
    // The engine waits for zero rows after source TRUNCATE. Directly modifying
    // internal state would bypass the daemon's generation and replay barriers.
    async fn clear(&self) -> Result<()> {
        Ok(())
    }
    async fn count_id(&self, id: i64) -> Result<u64> {
        self.scalar(&format!(
            "SELECT COUNT(*) FROM {} WHERE \"id\" = {id}",
            self.view
        ))
        .await
    }
    async fn count_all(&self) -> Result<u64> {
        self.scalar(&format!("SELECT COUNT(*) FROM {}", self.view))
            .await
    }
    async fn heartbeat_ms(&self) -> Result<Option<u64>> {
        let Some(view) = &self.heartbeat_view else {
            return Ok(None);
        };
        let sql = format!("SELECT DATE_PART(epoch_millisecond, MAX(\"ts\")) FROM {view}");
        self.scalar(&sql)
            .await
            .context("read replicated heartbeat")
            .map(Some)
    }
    fn endpoint(&self) -> String {
        format!("Snowflake {}", self.view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn scalar_parser_rejects_null_ambiguous_or_lossy_results() {
        assert_eq!(
            parse_scalar(&[vec![json!("18446744073709551615")]]).unwrap(),
            u64::MAX
        );
        for rows in [
            vec![],
            vec![vec![json!(null)]],
            vec![vec![json!("1.5")]],
            vec![vec![json!(-1)]],
            vec![vec![json!(1)], vec![json!(1)]],
        ] {
            assert!(parse_scalar(&rows).is_err());
        }
    }
}
