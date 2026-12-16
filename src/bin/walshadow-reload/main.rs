use std::cell::Cell;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

#[derive(Parser)]
#[command(name = "walshadow-reload", version = walshadow::VERSION, about = "Reload a projected walshadow ConfigMap")]
struct Args {
    #[arg(long, default_value = "/etc/walshadow-live")]
    mount: PathBuf,
    #[arg(long, default_value = "/run/walshadow/control.sock")]
    socket: PathBuf,
    #[arg(long, default_value = "127.0.0.1:9485")]
    metrics_bind: SocketAddr,
}

#[derive(Default)]
struct Stats {
    attempts: Cell<u64>,
    failures: Cell<u64>,
    last_success: Cell<u64>,
    success: Cell<bool>,
}

impl Stats {
    fn render(&self) -> String {
        format!(
            "# HELP walshadow_config_reload_attempts_total Reload requests attempted by this sidecar.\n\
             # TYPE walshadow_config_reload_attempts_total counter\n\
             walshadow_config_reload_attempts_total {}\n\
             # HELP walshadow_config_reload_failures_total Reload requests rejected, timed out or interrupted.\n\
             # TYPE walshadow_config_reload_failures_total counter\n\
             walshadow_config_reload_failures_total {}\n\
             # HELP walshadow_config_reload_last_success_timestamp_seconds Unix time of the last successful reload, zero until first success.\n\
             # TYPE walshadow_config_reload_last_success_timestamp_seconds gauge\n\
             walshadow_config_reload_last_success_timestamp_seconds {}\n\
             # HELP walshadow_config_reload_success One if the last completed reload succeeded, zero on failure or before completion.\n\
             # TYPE walshadow_config_reload_success gauge\n\
             walshadow_config_reload_success {}\n",
            self.attempts.get(),
            self.failures.get(),
            self.last_success.get(),
            u8::from(self.success.get()),
        )
    }
}

enum Reply {
    Applied,
    Pending,
    Rejected,
}

async fn reload(path: &Path, request: &[u8]) -> io::Result<Reply> {
    let mut stream = UnixStream::connect(path).await?;
    stream.write_all(request).await?;
    stream.shutdown().await?;
    let mut reply = Vec::new();
    BufReader::new(stream.take(12))
        .read_until(b'\n', &mut reply)
        .await?;
    if reply.len() < 3 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(match reply.as_slice() {
        b"OK pending\n" => Reply::Pending,
        [b'O', b'K', b'\n' | b' ', ..] => Reply::Applied,
        _ => Reply::Rejected,
    })
}

async fn watch(args: &Args, stats: &Stats) -> anyhow::Result<()> {
    let request = walshadow::control::encode_request("reload", toml::Table::new())?;
    let projection = args.mount.join("..data");
    let mut poll = interval(Duration::from_secs(1));
    poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut generation = None;
    let mut due = None;
    loop {
        poll.tick().await;
        let now = Instant::now();
        let current = std::fs::read_link(&projection)?;
        if generation.as_ref() != Some(&current) {
            generation = Some(current);
            due = Some(now + Duration::from_secs(2));
        }
        if due.is_none_or(|deadline| now < deadline) {
            continue;
        }
        let result = timeout(
            Duration::from_secs(15),
            reload(&args.socket, request.as_bytes()),
        )
        .await;
        if matches!(result, Ok(Ok(Reply::Pending))) {
            due = Some(Instant::now() + Duration::from_secs(15));
            continue;
        }
        stats.attempts.set(stats.attempts.get() + 1);
        let success = matches!(result, Ok(Ok(Reply::Applied)));
        stats.success.set(success);
        if success {
            stats
                .last_success
                .set(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs());
        } else {
            stats.failures.set(stats.failures.get() + 1);
            eprintln!("Live configuration reload failed");
        }
        due = (!matches!(result, Ok(Ok(_)))).then(|| Instant::now() + Duration::from_secs(15));
    }
}

async fn scrape(mut stream: TcpStream, stats: &Stats) -> io::Result<()> {
    let mut request = Vec::new();
    BufReader::new((&mut stream).take(8192))
        .read_until(b'\n', &mut request)
        .await?;
    if !request.starts_with(b"GET /metrics HTTP/1.") {
        return stream.write_all(b"HTTP/1.0 404 Not Found\r\n\r\n").await;
    }
    let body = stats.render();
    let response = format!(
        "HTTP/1.0 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    stream.write_all(response.as_bytes()).await
}

async fn serve(listener: TcpListener, stats: &Stats) -> io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let _ = timeout(Duration::from_secs(3), scrape(stream, stats)).await;
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let mut terminate = signal(SignalKind::terminate())?;
    let listener = TcpListener::bind(args.metrics_bind).await?;
    let stats = Stats::default();
    tokio::select! {
        _ = terminate.recv() => Ok(()),
        result = watch(&args, &stats) => result,
        result = serve(listener, &stats) => Ok(result?),
    }
}

#[cfg(test)]
mod tests;
