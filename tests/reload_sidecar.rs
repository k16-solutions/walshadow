#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout};
use walshadow::config::{CliOverrides, ConfigResolver, ResolverBoot};
use walshadow::control::{self, Reloader, SharedCtx};
use walshadow::emitter_config::EmitterConfig;
use walshadow::mapping::mapping_handle;
use walshadow::metrics::MetricsRegistry;

#[test]
fn version_names_the_reload_executable() -> Result<()> {
    let output = Command::new(std::env::var("CARGO_BIN_EXE_walshadow-reload")?)
        .arg("--version")
        .output()?;
    ensure!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout)?.trim(),
        format!("walshadow-reload {}", walshadow::VERSION)
    );
    Ok(())
}

#[tokio::test]
async fn projected_config_keeps_last_valid_snapshot_and_redacts_rejection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("walshadow.toml");
    let fragments = root.with_extension("d");
    fs::create_dir(&fragments)?;
    let accepted = dir.path().join("live/40-live.toml");
    fs::create_dir(accepted.parent().unwrap())?;
    fs::write(&accepted, "")?;
    symlink(&accepted, fragments.join("40-live.toml"))?;
    symlink(
        dir.path().join("..data/40-live.toml"),
        root.with_extension("live"),
    )?;
    let config = "[ch]\nhost = 'local'\n[source]\ndbname = 'app'\n";
    fs::write(&root, config)?;
    let startup = dir.path().join("startup.toml");
    symlink(&root, &startup)?;
    fs::create_dir(startup.with_extension("d"))?;
    let base = EmitterConfig::from_table(&config.parse()?)?;
    let (resolver, snapshot) = ConfigResolver::new(
        &base,
        CliOverrides::default(),
        Some(root.clone()),
        toml::Table::new(),
        mapping_handle(Default::default()),
        ResolverBoot::default(),
    );
    let reloader = Arc::new(Reloader::default());
    let socket = dir.path().join("control.sock");
    let _server = control::serve(
        socket.clone(),
        SharedCtx {
            fragment: control::fragment_path(&root, control::DEFAULT_FRAGMENT)?,
            ch_config: root.clone(),
            cli_base: toml::Table::new(),
            metrics: MetricsRegistry::new(),
            reloader: reloader.clone(),
        },
    )?;
    ensure!(fs::metadata(&socket)?.permissions().mode() & 0o777 == 0o600);
    let request = async |body: &[u8]| -> Result<String> {
        let mut stream = tokio::net::UnixStream::connect(&socket).await?;
        stream.write_all(body).await?;
        stream.shutdown().await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        Ok(reply)
    };
    let reload = async || request(b"reload\n").await;
    ensure!(reload().await? == "OK pending\n");
    reloader.set_resolvers(vec![resolver]).await;
    let project = |version: &str, body: &str| -> Result<()> {
        let path = dir.path().join(version);
        fs::create_dir(&path)?;
        fs::write(path.join("40-live.toml"), body)?;
        let next = dir.path().join("..new");
        symlink(version, &next)?;
        fs::rename(next, dir.path().join("..data"))?;
        Ok(())
    };
    project("broken", "password = 'synthetic-secret")?;
    let reply = reload().await?;
    ensure!(reply.starts_with("ERR ") && !reply.contains("synthetic-secret"));
    project("invalid", "[ch]\nport = 70000\n")?;
    ensure!(reload().await?.starts_with("ERR "));
    ensure!(
        request(b"apply\n[ch]\nport = 9000\n")
            .await?
            .starts_with("OK")
    );
    ensure!(reloader.take_reconcile());
    ensure!(
        reload().await?.starts_with("ERR "),
        "temporary port masked the rejected value"
    );
    ensure!(fs::read(&accepted)?.is_empty());
    ensure!(!reloader.take_reconcile());
    fs::remove_file(fragments.join(control::DEFAULT_FRAGMENT))?;
    let restored = walshadow::emitter_config::load_merged(&root).await?;
    EmitterConfig::from_table(&restored)?;
    project("v1", "[stream]\npaused = true\n")?;
    let blocked = accepted.with_extension("toml.tmp");
    fs::create_dir(&blocked)?;
    ensure!(reload().await?.starts_with("ERR "));
    ensure!(!snapshot.borrow().paused);
    ensure!(fs::read(&accepted)?.is_empty());
    ensure!(!reloader.take_reconcile());
    fs::remove_dir(blocked)?;
    let addr = format!("127.0.0.1:{}", fx::reserve_port());
    let log = dir.path().join("reload.stderr");
    let child = fx::ChildGuard::new(
        Command::new(std::env::var("CARGO_BIN_EXE_walshadow-reload")?)
            .arg("--mount")
            .arg(dir.path())
            .arg("--socket")
            .arg(&socket)
            .arg("--metrics-bind")
            .arg(&addr)
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log)?)
            .spawn()?,
    );
    let http = reqwest::Client::builder().no_proxy().build()?;
    let until = async |metric: &str| {
        timeout(Duration::from_secs(7), async {
            loop {
                if let Ok(response) = http.get(format!("http://{addr}/metrics")).send().await
                    && let Ok(body) = response.text().await
                    && body.lines().any(|line| line == metric)
                {
                    return body;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
    };
    let valid = until("walshadow_config_reload_success 1").await?;
    ensure!(snapshot.borrow().paused);
    ensure!(reloader.take_reconcile());
    ensure!(fs::read_to_string(&accepted)? == "[stream]\npaused = true\n");
    ensure!(!valid.contains("walshadow_config_reload_last_success_timestamp_seconds 0"));
    project("v2", "[stream]\npaused = synthetic-secret\n")?;
    let invalid = until("walshadow_config_reload_failures_total 1").await?;
    ensure!(snapshot.borrow().paused);
    ensure!(invalid.contains("walshadow_config_reload_success 0"));
    ensure!(!invalid.contains("synthetic-secret"));
    ensure!(!reloader.take_reconcile());
    let restart = walshadow::emitter_config::load_merged(&root).await?;
    ensure!(restart["stream"]["paused"].as_bool() == Some(true));
    ensure!(EmitterConfig::from_table(&restart).is_ok());
    project("v3", "[stream]\npaused = false\n")?;
    let fixed = until("walshadow_config_reload_success 1").await?;
    ensure!(fixed.contains("walshadow_config_reload_attempts_total 3"));
    ensure!(!snapshot.borrow().paused);
    ensure!(fs::read_to_string(&accepted)? == "[stream]\npaused = false\n");
    ensure!(http.get(format!("http://{addr}/")).send().await?.status() == 404);
    fs::remove_file(&socket)?;
    let stalled = tokio::net::UnixListener::bind(&socket)?;
    project("v4", "[stream]\npaused = true\n")?;
    let (_request, _) = timeout(Duration::from_secs(7), stalled.accept()).await??;
    ensure!(
        Command::new("kill")
            .arg("-TERM")
            .arg(child.child.as_ref().unwrap().id().to_string())
            .status()?
            .success()
    );
    let mut child = child.into_inner().unwrap();
    ensure!(fx::wait_with_timeout(&mut child, Duration::from_secs(2))?.success());
    let stderr = fs::read_to_string(log)?;
    ensure!(stderr.trim() == "Live configuration reload failed");
    Ok(())
}
