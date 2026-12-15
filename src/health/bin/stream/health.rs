//! k16 fork: the health feature's half of the stream binary. Wires `/status`
//! and holds `/readyz`'s inputs while the pump loop runs. See FORK.md.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use tokio::task::JoinHandle;
use walshadow::control::{Reloader, SharedCtx, fragment_path};
use walshadow::metrics::{Health, MetricsRegistry, StreamingGuard};
use walshadow::shadow::Shadow;

use crate::args::{Args, cli_base};
use crate::shadow_proc::{SUPERVISE_PACE, ShadowLifecycle};

/// Serve `/status` on the metrics port when `--metrics-status` asks for it,
/// off its own context over the config, metrics and reloader the control
/// socket's uses
pub(crate) fn serve_status(
    args: &Args,
    metrics: &MetricsRegistry,
    reloader: &Arc<Reloader>,
) -> Result<Option<Arc<SharedCtx>>> {
    if !args.metrics_status {
        return Ok(None);
    }
    let (Some(_), Some(ch_config)) = (args.metrics_bind, &args.ch_config) else {
        bail!("--metrics-status requires --metrics-bind and --config");
    };
    let ctx = Arc::new(SharedCtx {
        fragment: fragment_path(ch_config, &args.control_fragment)?,
        ch_config: ch_config.clone(),
        cli_base: cli_base(args),
        metrics: metrics.clone(),
        reloader: reloader.clone(),
    });
    metrics.health().serve_status(&ctx);
    tracing::info!(target: "walshadow::metrics", "serving /status on the metrics port");
    Ok(Some(ctx))
}

/// `/readyz`'s inputs while the pump loop runs: streaming, and whether the
/// shadow postmaster is up. Dropping it, as every exit from the loop does,
/// ends both
pub(crate) struct PumpReady {
    _streaming: StreamingGuard,
    watch: JoinHandle<()>,
}

impl Drop for PumpReady {
    fn drop(&mut self) {
        self.watch.abort();
    }
}

/// Bootstrap is behind and the walreceiver attached: ready once the watch's
/// first probe, which runs at once, finds the shadow postmaster, and while it
/// stays up
pub(crate) fn pump_ready(metrics: &MetricsRegistry, lifecycle: &ShadowLifecycle) -> PumpReady {
    let health = metrics.health().clone();
    health.set_shadow_up(false);
    let watch = tokio::spawn(watch_shadow(
        lifecycle.guard.shadow.clone(),
        health.clone(),
        SUPERVISE_PACE.probe,
    ));
    PumpReady {
        _streaming: health.streaming(),
        watch,
    }
}

/// Probe the postmaster beside the supervisor that restarts it, at its pace.
/// Down on one probe that finds no postmaster, up again after two in a row
/// that do: a start whose postmaster dies during startup runs briefly, and
/// one probe can land then. A probe that cannot run changes nothing
async fn watch_shadow(shadow: Arc<Shadow>, health: Arc<Health>, every: Duration) {
    let mut was_running = true;
    loop {
        let s = shadow.clone();
        if let Ok(Ok(running)) = tokio::task::spawn_blocking(move || s.is_running()).await {
            health.set_shadow_up(running && was_running);
            was_running = running;
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use walshadow::shadow::ShadowConfig;

    use super::*;
    use crate::args::args_from;

    #[test]
    fn serve_status_needs_the_flag_the_port_and_a_config() {
        let reloader = Arc::new(Reloader::default());
        let metrics = MetricsRegistry::new();
        serve_status(&args_from(&[]), &metrics, &reloader).unwrap();
        let unserved = format!("{:?}", metrics.health());
        assert!(unserved.contains("status: false"), "{unserved}");

        for argv in [
            &["--metrics-status", "--config", "/tmp/w.toml"][..],
            &["--metrics-status", "--metrics-bind", "127.0.0.1:0"],
        ] {
            let err = serve_status(&args_from(argv), &metrics, &reloader)
                .err()
                .unwrap();
            assert!(
                err.to_string()
                    .contains("requires --metrics-bind and --config")
            );
        }
        let argv = [
            "--metrics-status",
            "--metrics-bind",
            "127.0.0.1:0",
            "--config",
            "/tmp/w.toml",
        ];
        let health = Arc::downgrade(metrics.health());
        {
            let _status = serve_status(&args_from(&argv), &metrics, &reloader).unwrap();
            let served = format!("{:?}", metrics.health());
            assert!(served.contains("status: true"), "{served}");
        }
        drop(metrics);
        assert!(health.upgrade().is_none());
        assert_eq!(Arc::strong_count(&reloader), 1);
    }

    /// Shadow whose `pg_ctl status` exits with the code in `rc`
    fn fake_shadow(dir: &std::path::Path) -> (Arc<Shadow>, PathBuf) {
        let (bin, rc) = (dir.join("bin"), dir.join("rc"));
        std::fs::create_dir(&bin).unwrap();
        std::fs::write(&rc, "0").unwrap();
        let pg_ctl = bin.join("pg_ctl");
        std::fs::write(
            &pg_ctl,
            format!("#!/bin/sh\nexit $(cat {})\n", rc.display()),
        )
        .unwrap();
        std::fs::set_permissions(&pg_ctl, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut cfg = ShadowConfig::new(dir.join("data"), dir.join("out"));
        cfg.pg_bin_dir = Some(bin);
        (Arc::new(Shadow::new(cfg)), rc)
    }

    async fn until(health: &Health, want: Result<(), &'static str>) {
        let poll = async {
            while health.readiness() != want {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), poll)
            .await
            .unwrap_or_else(|_| panic!("readiness never reached {want:?}"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watch_follows_the_postmaster_and_stops_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let (shadow, rc) = fake_shadow(dir.path());
        let health = Arc::new(Health::default());
        let _streaming = health.streaming();
        health.set_shadow_up(true);
        let watch = tokio::spawn(watch_shadow(
            shadow.clone(),
            health.clone(),
            Duration::from_millis(1),
        ));
        until(&health, Ok(())).await;
        std::fs::write(&rc, "3").unwrap();
        until(&health, Err("shadow postmaster is down")).await;
        std::fs::write(&rc, "0").unwrap();
        until(&health, Ok(())).await;
        // A probe that cannot run leaves the last answer
        std::fs::set_permissions(
            dir.path().join("bin/pg_ctl"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        assert!(shadow.is_running().is_err());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(health.readiness(), Ok(()));
        watch.abort();
    }

    /// Current-thread, so the watch cannot probe before the first assert
    #[tokio::test]
    async fn pump_ready_holds_readiness_until_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (shadow, rc) = fake_shadow(dir.path());
        let lifecycle = ShadowLifecycle {
            guard: crate::shadow_proc::OwnedShadow {
                shadow,
                keep_running: true,
            },
            supervisor: None,
            cancel: tokio_util::sync::CancellationToken::new(),
        };
        let metrics = MetricsRegistry::new();
        let health = metrics.health().clone();
        // An earlier session's watch can leave the shadow reading up
        health.set_shadow_up(true);
        let ready = pump_ready(&metrics, &lifecycle);
        assert_eq!(health.readiness(), Err("shadow postmaster is down"));
        until(&health, Ok(())).await;
        std::fs::write(&rc, "3").unwrap();
        until(&health, Err("shadow postmaster is down")).await;
        drop(ready);
        assert!(health.readiness().unwrap_err().contains("not streaming"));
        // The watch stopped with it: a postmaster back up reads as nothing
        std::fs::write(&rc, "0").unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let debug = format!("{health:?}");
        assert!(debug.contains("shadow_up: false"), "{debug}");
    }
}
