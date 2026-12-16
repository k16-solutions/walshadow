use super::*;

pub(super) async fn reload(ctx: &SharedCtx) -> Result<String> {
    let projection = ctx.ch_config.with_extension("live");
    if !projection.is_symlink() {
        return ctx.reloader.reload().await.map(|dbs| ok_note(&dbs));
    }
    let reloader = &ctx.reloader;
    let _guard = reloader.fragment_lock.lock().await;
    let resolvers = reloader.resolvers.lock().await;
    if resolvers.is_empty() {
        return Ok("OK pending\n".into());
    }
    let fragment = ctx.ch_config.with_extension("d").join("40-live.toml");
    let text = tokio::fs::read_to_string(&projection).await?;
    let table = text
        .parse::<Table>()
        .map_err(|_| anyhow::anyhow!("invalid live TOML"))?;
    let startup = ctx.ch_config.with_file_name("startup.toml");
    let startup_dir = startup.with_extension("d");
    tokio::fs::metadata(&startup).await?;
    tokio::fs::metadata(&startup_dir).await?;
    let restart = crate::emitter_config::load_merged_with(
        &startup,
        Some((&startup_dir.join("40-live.toml"), &table)),
    )
    .await?;
    crate::tenant::check::validate_async(&restart)
        .await
        .context("rejected: invalid startup config")?;
    validate(ctx, &fragment, &table).await?;
    let staged = Reloader {
        resolvers: Mutex::new(resolvers.clone()),
        tenants: Mutex::new(reloader.tenants.lock().await.clone()),
        ..Default::default()
    };
    let dbs = staged
        .publish(&ctx.ch_config, fragment, table, &text)
        .await?;
    reloader
        .reconcile
        .store(true, std::sync::atomic::Ordering::Release);
    Ok(ok_note(&dbs))
}

impl Reloader {
    async fn publish(
        &self,
        config: &Path,
        fragment: PathBuf,
        table: Table,
        text: &str,
    ) -> Result<Vec<String>> {
        let target = tokio::fs::read_link(&fragment).await?;
        let dir = target.parent().context("missing live fragment directory")?;
        let accepted = tokio::fs::read(&target).await?;
        let result: Result<Vec<String>> = async {
            let dbs =
                crate::emitter_config::live::reload_with(config, fragment, table, self.reload())
                    .await?;
            if let Err(error) = crate::fs::write_atomic(dir, "40-live.toml", text.as_bytes()).await
            {
                if accepted != text.as_bytes() && tokio::fs::read(&target).await? == text.as_bytes()
                {
                    crate::fs::write_atomic(dir, "40-live.toml", &accepted)
                        .await
                        .context("restore accepted live fragment")?;
                }
                return Err(error.into());
            }
            Ok(dbs)
        }
        .await;
        if result.is_err() {
            self.reload()
                .await
                .context("restore accepted live config")?;
        }
        result
    }
}
