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
    let target = tokio::fs::read_link(&fragment).await?;
    let dir = target.parent().context("missing live fragment directory")?;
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
    crate::tenant::check::validate(&restart).context("rejected: invalid startup config")?;
    validate(ctx, &fragment, &table).await?;
    let result = async {
        let dbs = reloader
            .publish(&resolvers, Some((&fragment, &table)))
            .await?;
        crate::fs::write_atomic(dir, "40-live.toml", text.as_bytes()).await?;
        Ok(ok_note(&dbs))
    }
    .await;
    if result.is_err() {
        reloader
            .publish(&resolvers, None)
            .await
            .context("restore accepted live config")?;
    } else {
        reloader
            .reconcile
            .store(true, std::sync::atomic::Ordering::Release);
    }
    result
}
