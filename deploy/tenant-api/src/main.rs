mod api;
mod aws;
mod config;
mod key;
mod lifecycle;
mod model;
mod observe;
mod registry;
mod snowflake;
mod store;
#[cfg(test)]
mod tests;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use aws_config::provider_config::ProviderConfig;
use aws_config::web_identity_token::WebIdentityTokenCredentialsProvider;
use aws_sdk_s3::config::SharedCredentialsProvider;
use axum_server::tls_rustls::RustlsConfig;
use chrono::Utc;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{sleep, timeout};

use crate::api::App;
use crate::aws::Aws;
use crate::config::Config;
use crate::lifecycle::Services;
use crate::model::Failure;
use crate::observe::Kubernetes;
use crate::store::Store;

async fn work(app: &App) -> Result<()> {
    loop {
        let now = Utc::now().timestamp();
        let Some((mut job, reservations)) = app
            .store
            .take(now)
            .map_err(|_| anyhow::anyhow!("journal unavailable"))?
        else {
            sleep(Duration::from_secs(1)).await;
            continue;
        };
        let result = if let Some(p) = app.config.place(&job.dbname) {
            timeout(
                Duration::from_secs(180),
                app.services
                    .advance(&p, &mut job, &reservations, now, snowflake::connect),
            )
            .await
            .unwrap_or(Err(Failure::Retry("step_timeout")))
        } else {
            Err(Failure::Stop("placement_changed"))
        };
        let finished = Utc::now().timestamp();
        if let Err(failure) = result {
            job.fail(failure, finished);
            eprintln!(
                "{}",
                serde_json::json!({
                    "event":"tenant_step_failed", "tenant":job.id, "step":job.step,
                    "attempt":job.attempts, "error":job.error
                })
            );
        }
        app.store
            .checkpoint(job, finished)
            .map_err(|_| anyhow::anyhow!("journal unavailable"))?;
    }
}

async fn serve(listener: std::net::TcpListener, app: Arc<App>) -> Result<()> {
    listener.set_nonblocking(true)?;
    let creds = &app.config.credentials;
    let cert = creds.join("tls.crt");
    let key = creds.join("tls.key");
    let tls = RustlsConfig::from_pem_file(&cert, &key).await?;
    let server = axum_server::from_tcp_rustls(listener, tls.clone())?
        .serve(api::router(app.clone()).into_make_service());
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let app = app.clone();
        workers.spawn(async move { work(&app).await });
    }
    let mut shutdown = signal(SignalKind::terminate())?;
    let renew = async {
        loop {
            tokio::select! {
                _ = shutdown.recv() => return Ok(()),
                _ = sleep(Duration::from_secs(300)) => tls.reload_from_pem_file(&cert, &key).await?,
            }
        }
    };
    tokio::select! {
        result = workers.join_next() => result.expect("workers running")?,
        result = renew => result,
        result = server => Ok(result?),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::load(
        Path::new("/etc/tenant-api"),
        "/run/secrets/tenant-api".into(),
    )
    .map_err(|_| anyhow::anyhow!("invalid inventory or shared outputs"))?;
    let env = &config.shared.environment;
    let store = Store::open(Path::new("/var/lib/tenant-api/jobs.db"), env)?;
    let region = aws_config::Region::new(config.shared.stage.region.clone());
    let credentials = WebIdentityTokenCredentialsProvider::builder()
        .configure(&ProviderConfig::without_region().with_region(Some(region.clone())))
        .build();
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(region)
        .credentials_provider(SharedCredentialsProvider::new(credentials))
        .build();
    let services = Services {
        kube: Kubernetes::in_cluster(env)?,
        aws: Aws {
            secrets: aws_sdk_secretsmanager::Client::new(&sdk),
            s3: aws_sdk_s3::Client::new(&sdk),
        },
        http: observe::prometheus_client(&config.credentials)
            .map_err(|_| anyhow::anyhow!("invalid Prometheus client configuration"))?,
    };
    let app = Arc::new(App {
        config,
        store,
        services,
    });
    serve(std::net::TcpListener::bind("0.0.0.0:8443")?, app).await
}
