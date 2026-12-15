//! k16 fork: the metrics port's probes and `/status`, attached to
//! `ops::metrics` as its `health` child module. See FORK.md.
//!
//! Paths, all `GET` or `HEAD`; anything else is 404, or 405 on a known path:
//!
//! - `/metrics`: the scrape.
//! - `/healthz`: liveness, 200 whenever the daemon's runtime answers. A TCP
//!   check cannot tell that much: the kernel completes the handshake from the
//!   listen backlog even when the process is wedged. Pipeline progress stays
//!   out of it on purpose: a long bootstrap, an initial load or a destination
//!   outage is something to alert on, not to restart over.
//! - `/readyz`: 200 once bootstrap is done and the session streams, while the
//!   shadow postmaster is up; 503 naming the first unmet condition otherwise.
//!   A destination outage leaves it ready. See [`Health`].
//! - `/status`: the control socket's `status`, as JSON. Off unless the daemon
//!   hands [`Health::serve_status`] a [`StatusSource`], because it names
//!   databases, tables and destinations on an unauthenticated port.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{OnceLock, Weak};

use super::*;

/// What `/readyz` answers from, and the source `/status` serves. Beside the
/// snapshot rather than in it: the publishers replace the snapshot
/// wholesale, and these flags have one owner each, the session's pump loop
/// and its shadow watch
#[derive(Default)]
pub struct Health {
    /// Bootstrap is done and the session's pump loop runs
    streaming: AtomicBool,
    /// The daemon-owned shadow postmaster answered the watch's last probes
    shadow_up: AtomicBool,
    status: OnceLock<Weak<dyn StatusSource>>,
}

impl fmt::Debug for Health {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Health")
            .field("streaming", &self.streaming)
            .field("shadow_up", &self.shadow_up)
            .field("status", &self.status.get().is_some())
            .finish()
    }
}

/// What `/status` serves. `ops::control` implements it for the control
/// socket's context; a trait keeps `ops::metrics`, a layer below, from
/// naming that
pub trait StatusSource: Send + Sync {
    /// The document `ctl status` prints
    fn status(&self) -> Pin<Box<dyn Future<Output = anyhow::Result<toml::Table>> + Send + '_>>;
}

impl MetricsRegistry {
    /// Readiness inputs `/readyz` answers from
    pub fn health(&self) -> &Arc<Health> {
        &self.health
    }
}

impl Health {
    /// Reads as streaming until the guard drops, which every exit from the
    /// pump loop does, error and panic included
    pub fn streaming(self: &Arc<Self>) -> StreamingGuard {
        self.streaming.store(true, Ordering::Relaxed);
        StreamingGuard(self.clone())
    }

    pub fn set_shadow_up(&self, up: bool) {
        self.shadow_up.store(up, Ordering::Relaxed);
    }

    /// Serve `/status` while the caller owns `source`. Otherwise answer 404
    pub fn serve_status(&self, source: &Arc<impl StatusSource + 'static>) {
        let weak = Arc::downgrade(source);
        let _ = self.status.set(weak);
    }

    /// `Err` names the first condition keeping the daemon from ready. Only the
    /// daemon's own state counts: a paused pump, an unreachable source or a
    /// destination outage leaves it ready, since a restart fixes none of them
    pub fn readiness(&self) -> Result<(), &'static str> {
        if !self.streaming.load(Ordering::Relaxed) {
            return Err("not streaming yet: bootstrap or startup still running");
        }
        if !self.shadow_up.load(Ordering::Relaxed) {
            return Err("shadow postmaster is down");
        }
        Ok(())
    }
}

/// Clears [`Health`]'s streaming flag on drop
#[must_use = "the session reads as streaming only while the guard lives"]
#[derive(Debug)]
pub struct StreamingGuard(Arc<Health>);

impl Drop for StreamingGuard {
    fn drop(&mut self) {
        self.0.streaming.store(false, Ordering::Relaxed);
    }
}

/// Probes and scrapers send a few hundred bytes of request head
const MAX_REQUEST_HEAD: usize = 8 << 10;

/// A client that has not finished its request head by then gets no answer, so
/// a stalled connection cannot hold a task
const REQUEST_HEAD_TIMEOUT: Duration = Duration::from_secs(10);

const OPENMETRICS: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";
const TEXT: &str = "text/plain; charset=utf-8";
const JSON: &str = "application/json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    Metrics,
    Healthz,
    Readyz,
    Status,
}

#[derive(Debug, PartialEq, Eq)]
struct Response {
    status: u16,
    content_type: &'static str,
    body: String,
}

impl Response {
    fn new(status: u16, content_type: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type,
            body: body.into(),
        }
    }

    fn text(status: u16, body: impl Into<String>) -> Self {
        Self::new(status, TEXT, body)
    }

    fn not_found() -> Self {
        Self::text(404, "not found\n")
    }

    fn reason(&self) -> &'static str {
        match self.status {
            200 => "OK",
            400 => "Bad Request",
            404 => "Not Found",
            405 => "Method Not Allowed",
            500 => "Internal Server Error",
            503 => "Service Unavailable",
            _ => "",
        }
    }

    /// HTTP/1.0, one response per connection. `HEAD` gets the headers alone,
    /// `Content-Length` included
    fn encode(&self, head_only: bool) -> Vec<u8> {
        let allow = if self.status == 405 {
            "Allow: GET, HEAD\r\n"
        } else {
            ""
        };
        let mut out = format!(
            "HTTP/1.0 {} {}\r\n\
             Content-Type: {}\r\n\
             Content-Length: {}\r\n\
             {allow}\
             Connection: close\r\n\
             \r\n",
            self.status,
            self.reason(),
            self.content_type,
            self.body.len(),
        )
        .into_bytes();
        if !head_only {
            out.extend_from_slice(self.body.as_bytes());
        }
        out
    }
}

/// Whether a request line is a `HEAD`, and the route it names or the error to
/// answer with. A query string is ignored; an unknown path is 404 whatever the
/// method, a known one 405 for anything but `GET` and `HEAD`
fn route(request_line: &str) -> (bool, Result<Route, Response>) {
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return (false, Err(Response::text(400, "bad request\n")));
    };
    let head_only = method == "HEAD";
    let path = target.split_once('?').map_or(target, |(p, _)| p);
    let route = match path {
        "/metrics" => Route::Metrics,
        "/healthz" => Route::Healthz,
        "/readyz" => Route::Readyz,
        "/status" => Route::Status,
        _ => return (head_only, Err(Response::not_found())),
    };
    if !matches!(method, "GET" | "HEAD") {
        return (false, Err(Response::text(405, "method not allowed\n")));
    }
    (head_only, Ok(route))
}

async fn respond(route: Route, registry: &MetricsRegistry) -> Response {
    match route {
        Route::Metrics => Response::new(200, OPENMETRICS, render(registry.snapshot().await)),
        Route::Healthz => Response::text(200, "ok\n"),
        Route::Readyz => match registry.health().readiness() {
            Ok(()) => Response::text(200, "ok\n"),
            Err(why) => Response::text(503, format!("not ready: {why}\n")),
        },
        Route::Status => {
            let Some(source) = registry.health().status.get().and_then(Weak::upgrade) else {
                return Response::not_found();
            };
            if let Ok(table) = source.status().await
                && let Ok(json) = serde_json::to_string(&table)
            {
                Response::new(200, JSON, json)
            } else {
                Response::text(500, "status unavailable\n")
            }
        }
    }
}

/// Request head up to its blank line, the size cap, or the client's EOF
async fn read_head(socket: &mut tokio::net::TcpStream) -> io::Result<Vec<u8>> {
    let mut head = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            return Ok(head);
        }
        head.extend_from_slice(&chunk[..n]);
        let ended =
            head.windows(4).any(|w| w == b"\r\n\r\n") || head.windows(2).any(|w| w == b"\n\n");
        if ended || head.len() >= MAX_REQUEST_HEAD {
            return Ok(head);
        }
    }
}

/// One request: route it by its request line, answer, close
pub(super) async fn handle_client(
    socket: &mut tokio::net::TcpStream,
    registry: &MetricsRegistry,
) -> io::Result<()> {
    let Ok(head) = tokio::time::timeout(REQUEST_HEAD_TIMEOUT, read_head(socket)).await else {
        return Ok(());
    };
    let head = head?;
    let line = head.split(|&b| b == b'\n').next().unwrap_or_default();
    let (head_only, routed) = match std::str::from_utf8(line) {
        Ok(line) => route(line.trim_end_matches('\r')),
        Err(_) => (false, Err(Response::text(400, "bad request\n"))),
    };
    let resp = match routed {
        Ok(route) => respond(route, registry).await,
        Err(resp) => resp,
    };
    socket.write_all(&resp.encode(head_only)).await?;
    socket.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_serves_known_paths_and_refuses_the_rest() {
        let ok = |line: &str| route(line).1.unwrap();
        let err = |line: &str| route(line).1.unwrap_err().status;
        assert_eq!(ok("GET /metrics HTTP/1.1"), Route::Metrics);
        assert_eq!(ok("GET /healthz HTTP/1.1"), Route::Healthz);
        assert_eq!(ok("GET /readyz HTTP/1.0"), Route::Readyz);
        assert_eq!(ok("GET /status HTTP/1.1"), Route::Status);
        assert_eq!(ok("GET /metrics?debug=1 HTTP/1.1"), Route::Metrics);
        // No HTTP version is still a request line
        assert_eq!(ok("GET /healthz"), Route::Healthz);
        assert_eq!(route("HEAD /readyz HTTP/1.1"), (true, Ok(Route::Readyz)));
        assert!(!route("GET /readyz HTTP/1.1").0);

        // The scrape used to answer on every path; now only on its own
        assert_eq!(err("GET / HTTP/1.1"), 404);
        assert_eq!(err("GET /metrics/ HTTP/1.1"), 404);
        assert_eq!(err("GET /quit HTTP/1.1"), 404);
        assert_eq!(err("POST /nope HTTP/1.1"), 404);
        assert_eq!(err("POST /metrics HTTP/1.1"), 405);
        assert_eq!(err("DELETE /healthz HTTP/1.1"), 405);
        assert_eq!(
            err("get /metrics HTTP/1.1"),
            405,
            "methods are case-sensitive"
        );
        assert_eq!(err(""), 400);
        assert_eq!(err("GET"), 400);
        // A HEAD gets no body, whatever the answer
        assert!(route("HEAD /nope HTTP/1.1").0);
    }

    #[test]
    fn encode_writes_status_headers_and_body_except_for_head() {
        let resp = Response::text(503, "not ready: x\n");
        let full = String::from_utf8(resp.encode(false)).unwrap();
        assert_eq!(
            full,
            "HTTP/1.0 503 Service Unavailable\r\n\
             Content-Type: text/plain; charset=utf-8\r\n\
             Content-Length: 13\r\n\
             Connection: close\r\n\
             \r\n\
             not ready: x\n"
        );
        let head = String::from_utf8(resp.encode(true)).unwrap();
        assert!(
            head.ends_with("Content-Length: 13\r\nConnection: close\r\n\r\n"),
            "{head}"
        );
        let refused = String::from_utf8(Response::text(405, "").encode(false)).unwrap();
        assert!(refused.contains("\r\nAllow: GET, HEAD\r\n"), "{refused}");
        for (status, reason) in [(400, "Bad Request"), (500, "Internal Server Error")] {
            let line = String::from_utf8(Response::text(status, "").encode(true)).unwrap();
            assert!(line.starts_with(&format!("HTTP/1.0 {status} {reason}\r\n")));
        }
        assert_eq!(Response::text(299, "").reason(), "");
    }

    #[test]
    fn readiness_needs_streaming_and_the_shadow_up() {
        let health = Arc::new(Health::default());
        assert!(
            health.readiness().unwrap_err().contains("not streaming"),
            "a fresh daemon is still starting"
        );
        health.set_shadow_up(true);
        assert!(health.readiness().is_err(), "a shadow up is not enough");
        let guard = health.streaming();
        assert_eq!(health.readiness(), Ok(()));
        // The watch saw the postmaster stop, then come back
        health.set_shadow_up(false);
        assert_eq!(health.readiness(), Err("shadow postmaster is down"));
        health.set_shadow_up(true);
        assert_eq!(health.readiness(), Ok(()));
        // Leaving the pump loop, by any path, ends ready
        drop(guard);
        assert!(health.readiness().unwrap_err().contains("not streaming"));
        let debug = format!("{health:?}");
        assert!(debug.contains("status: false"), "{debug}");
    }

    /// One request over a fresh connection, write side closed after it, so a
    /// head without its blank line still ends: status code, headers, body
    async fn request(addr: SocketAddr, raw: &str) -> (u16, String, String) {
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(raw.as_bytes()).await.unwrap();
        sock.shutdown().await.unwrap();
        let mut buf = Vec::new();
        sock.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();
        let (head, body) = resp.split_once("\r\n\r\n").unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, head.to_owned(), body.to_owned())
    }

    async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
        let (status, _, body) =
            request(addr, &format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n")).await;
        (status, body)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probes_answer_over_http_and_unknown_paths_do_not_scrape() {
        let reg = MetricsRegistry::new();
        let (addr, _handle) = serve("127.0.0.1:0".parse().unwrap(), reg.clone())
            .await
            .unwrap();

        assert_eq!(get(addr, "/healthz").await, (200, "ok\n".into()));
        let (status, body) = get(addr, "/readyz").await;
        assert_eq!(status, 503, "{body}");
        assert!(body.starts_with("not ready: not streaming"), "{body}");

        let health = reg.health().clone();
        health.set_shadow_up(true);
        let streaming = health.streaming();
        assert_eq!(get(addr, "/readyz").await, (200, "ok\n".into()));
        health.set_shadow_up(false);
        assert_eq!(
            get(addr, "/readyz").await,
            (503, "not ready: shadow postmaster is down\n".into())
        );
        health.set_shadow_up(true);
        assert_eq!(get(addr, "/readyz").await.0, 200);
        drop(streaming);
        assert_eq!(get(addr, "/readyz").await.0, 503);

        for path in ["/", "/index.html", "/status"] {
            let (status, body) = get(addr, path).await;
            assert_eq!(status, 404, "{path}");
            assert!(
                !body.contains("walshadow_"),
                "{path} leaked the scrape: {body}"
            );
        }
        let (status, head, body) =
            request(addr, "POST /metrics HTTP/1.1\r\nContent-Length: 0\r\n\r\n").await;
        assert_eq!(status, 405);
        assert!(head.contains("Allow: GET, HEAD"), "{head}");
        assert!(!body.contains("walshadow_"));

        let (status, head, body) = request(addr, "HEAD /metrics HTTP/1.1\r\n\r\n").await;
        assert_eq!(status, 200);
        assert!(head.contains("Content-Type: application/openmetrics-text"));
        assert!(body.is_empty(), "HEAD carries no body: {body}");
        let length: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length: "))
            .unwrap()
            .parse()
            .unwrap();
        assert!(length > 0, "HEAD reports the body it would send");

        // A request line with no blank line after it is answered at EOF
        let (status, _, body) = request(addr, "GET /healthz").await;
        assert_eq!((status, body.as_str()), (200, "ok\n"));
        let (status, _, _) = request(addr, "\u{0}\u{1}garbage\r\n\r\n").await;
        assert_eq!(status, 400);
    }

    /// `/status` as `ctl status` would print it, or its error
    struct FixedStatus(Option<toml::Table>);

    impl StatusSource for FixedStatus {
        fn status(&self) -> Pin<Box<dyn Future<Output = anyhow::Result<toml::Table>> + Send + '_>> {
            let status = self
                .0
                .clone()
                .ok_or_else(|| anyhow::anyhow!("parse config"));
            Box::pin(async move { status })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn status_serves_its_source_as_json_once_installed() {
        let reg = MetricsRegistry::new();
        let (addr, _handle) = serve("127.0.0.1:0".parse().unwrap(), reg.clone())
            .await
            .unwrap();
        assert_eq!(get(addr, "/status").await.0, 404, "off by default");

        let status: toml::Table = "paused = true\nsource_system_id = \"18446744073709551615\"\n\
             [[tables]]\nsource_table = \"app.public.orders\"\n"
            .parse()
            .unwrap();
        let source = Arc::new(FixedStatus(Some(status)));
        reg.health().serve_status(&source);
        let (code, head, body) = request(addr, "GET /status HTTP/1.1\r\n\r\n").await;
        assert_eq!(code, 200, "{body}");
        assert!(head.contains("Content-Type: application/json"), "{head}");
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "paused": true,
                "source_system_id": u64::MAX.to_string(),
                "tables": [{"source_table": "app.public.orders"}],
            })
        );

        // The first source wins; a failing one is the status's 500
        let failed_source = Arc::new(FixedStatus(None));
        reg.health().serve_status(&failed_source);
        assert_eq!(get(addr, "/status").await.0, 200);
        drop(source);
        assert_eq!(get(addr, "/status").await.0, 404);
        let failing = MetricsRegistry::new();
        failing.health().serve_status(&failed_source);
        let (addr, _handle) = serve("127.0.0.1:0".parse().unwrap(), failing)
            .await
            .unwrap();
        assert_eq!(
            get(addr, "/status").await,
            (500, "status unavailable\n".into())
        );
    }
}
