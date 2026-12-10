//! k16 fork: `ctl status` as the metrics port's `/status`, attached to
//! `ops::control` as its `health` child module. See FORK.md.

use std::future::Future;
use std::pin::Pin;

use super::*;

/// The document `ctl status` prints, read back from its reply the way `ctl`
/// does, so `/status` carries every field the verb does
impl crate::metrics::StatusSource for SharedCtx {
    fn status(&self) -> Pin<Box<dyn Future<Output = Result<Table>> + Send + '_>> {
        Box::pin(async move {
            let reply = stream_status(self).await?;
            let body = reply
                .strip_prefix("OK\n")
                .with_context(|| format!("status reply {reply:?}"))?;
            body.parse::<Table>().context("parse status reply")
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::metrics::StatusSource;

    use super::*;

    #[tokio::test]
    async fn status_source_is_ctl_status() {
        let dir = tempfile::tempdir().unwrap();
        let ch_config = dir.path().join("ch-config.toml");
        std::fs::write(
            &ch_config,
            "[source]\ndbname = \"app\"\n[ch]\ndatabase = \"cdc\"\n[stream]\npaused = true\n\
             [table.public.orders]\nreplicate = true\n",
        )
        .unwrap();
        let metrics = MetricsRegistry::new();
        metrics
            .set(crate::metrics::MetricsSnapshot {
                emitter_rows_total: 42,
                source_system_id: u64::MAX,
                ..Default::default()
            })
            .await;
        let ctx = SharedCtx {
            fragment: fragment_path(&ch_config, DEFAULT_FRAGMENT).unwrap(),
            ch_config,
            cli_base: Table::new(),
            metrics,
            reloader: Arc::new(Reloader::default()),
            frag_lock: Arc::new(Mutex::new(())),
        };

        let status = ctx.status().await.unwrap();
        assert_eq!(ok_toml(&status), stream_status(&ctx).await.unwrap());
        assert_eq!(status["paused"], Value::Boolean(true));
        assert_eq!(status["dbname"], Value::from("app"));
        assert_eq!(status["ch_database"], Value::from("cdc"));
        assert_eq!(status["rows_synced"], Value::Integer(42));
        // A string, as in `ctl status`, so no JSON reader rounds it
        assert_eq!(
            status["source_system_id"],
            Value::from(u64::MAX.to_string())
        );
        let tables = status["tables"].as_array().unwrap();
        assert_eq!(tables[0]["source_table"], Value::from("app.public.orders"));

        // A config the daemon cannot read is the status's error
        std::fs::write(&ctx.ch_config, "not = [valid").unwrap();
        assert!(ctx.status().await.is_err());
    }
}
