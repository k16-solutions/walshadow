//! Authenticated HTTP API: health, metrics, crash and error reports, jobs,
//! tenant status, and tenant control
//!
//! Opt-in with `--api-bind`. Every route needs a bearer API key
//! ([`keys`]) with the scope [`routes::ROUTES`] names, except `/livez` with
//! `--api-public-livez`, and the two docs GETs with `--api-public-docs`.
//! Requests are rate-limited per client IP and per
//! key ([`rate_limit`]). Mutations go through
//! [`TenantService`](crate::tenant::service::TenantService) and the
//! audit log. A non-loopback bind needs TLS unless `--api-allow-plaintext`
//! says a proxy in front terminates it.

pub mod audit;
pub mod crash;
pub mod deleted;
pub mod docs_html;
pub mod error_ring;
pub mod errors;
pub mod handlers;
pub mod health;
pub mod keys;
pub mod lock_rank;
pub mod metrics;
pub mod openapi;
pub mod rate_limit;
pub mod redact;
pub mod reload;
pub mod route_doc;
pub mod route_docs;
pub mod routes;
pub mod schema;
pub mod service_error;
pub mod state;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, MatchedPath, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;

use self::routes::{Class, Route};
pub use self::state::{ApiConfig, ApiState, Cidr, Docs, Limits, Rates, RequestCtx, error_response};

fn too_many(wait: Duration, request_id: &str, class: &'static str) -> Response {
    metrics::rate_limited(class);
    let mut resp = error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "too many requests; retry after the indicated delay",
        request_id,
    );
    let secs = wait.as_secs_f64().ceil().max(1.0) as u64;
    let h = resp.headers_mut();
    h.insert(header::RETRY_AFTER, HeaderValue::from(secs));
    h.insert("ratelimit-reset", HeaderValue::from(secs));
    resp
}

/// The peer, or behind trusted proxies the hop the innermost of them saw:
/// `X-Forwarded-For` read from the right, past every trusted address. An
/// unparsable hop ends the walk at the last trusted one
fn client_ip(state: &ApiState, peer: SocketAddr, req: &Request) -> IpAddr {
    let trusted = |ip: IpAddr| state.cfg.trusted_proxies.iter().any(|c| c.contains(ip));
    let mut client = peer.ip();
    if !trusted(client) {
        return client;
    }
    let hops: Vec<&str> = req
        .headers()
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .collect();
    for hop in hops.into_iter().rev() {
        let Ok(ip) = hop.trim().parse::<IpAddr>() else {
            break;
        };
        client = ip;
        if !trusted(ip) {
            break;
        }
    }
    client
}

/// Authenticate, rate-limit and authorize every request, in that order
async fn guard(State(state): State<ApiState>, mut req: Request, next: Next) -> Response {
    let request_id = uuid::Uuid::new_v4().simple().to_string();
    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)), |c| c.0);
    let ip = client_ip(&state, peer, &req);
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .and_then(|p| routes::find(req.method().as_str(), p.as_str()));
    let label = route.map_or("unmatched", |r| r.path);
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let resp = authorize(&state, &mut req, ip, route, &request_id).await;
    let mut resp = match resp {
        Ok(()) => match state.in_flight.clone().try_acquire_owned() {
            Ok(permit) => {
                let ctx = req
                    .extensions()
                    .get::<RequestCtx>()
                    .expect("authorized request context")
                    .clone();
                let route = ctx.route.expect("authorized route");
                let touch = req.extensions().get::<Touch>().cloned();
                let mut resp = next.run(req).await;
                drop(permit);
                // Only an authorized request keeps its connection from idling
                if let Some(Touch(activity)) = touch {
                    activity.touch();
                }
                if resp.status().is_client_error()
                    && !resp
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .is_some_and(|v| v.as_bytes().starts_with(b"application/json"))
                {
                    resp = error_response(
                        resp.status(),
                        "invalid_request",
                        "check the route's JSON body and query parameters; send JSON with Content-Type: application/json",
                        &request_id,
                    );
                }
                if route.class == Class::Mutate
                    && !ctx.audit_handled.load(std::sync::atomic::Ordering::Relaxed)
                    && resp.status().is_client_error()
                    && let Some(log) = state.ctx.reloader.audit()
                {
                    let draft = crate::api::audit::Draft {
                        request_id: request_id.clone(),
                        phase: "result".into(),
                        actor: ctx.actor(),
                        action: route.action.unwrap_or("unknown").into(),
                        method: Some(method.clone()),
                        path: Some(path.clone()),
                        // `/v1/tenants/{id}…` and `/v1/tenants-deleted/{id}…`
                        // name a tenant; `/v1/stream/pause` does not
                        tenant: path
                            .strip_prefix("/v1/tenants/")
                            .or_else(|| path.strip_prefix("/v1/tenants-deleted/"))
                            .and_then(|rest| rest.split('/').next())
                            .map(str::to_owned),
                        outcome: "rejected".into(),
                        error: Some(format!("HTTP {}", resp.status())),
                        ..Default::default()
                    };
                    if let Err(e) = log.append(draft).await {
                        tracing::error!(target: "walshadow::audit", error = %e, "could not audit a rejected API mutation");
                    }
                }
                resp
            }
            Err(_) => error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "busy",
                "too many requests in flight; retry shortly",
                &request_id,
            ),
        },
        Err(resp) => *resp,
    };
    metrics::request(label, &method, resp.status().as_u16());
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&request_id) {
        h.insert("x-request-id", v);
    }
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

async fn authorize(
    state: &ApiState,
    req: &mut Request,
    ip: IpAddr,
    route: Option<&'static Route>,
    request_id: &str,
) -> std::result::Result<(), Box<Response>> {
    if let Err(wait) = state.limits.preauth.check(&ip) {
        return Err(Box::new(too_many(wait, request_id, "preauth")));
    }
    let mut ctx = RequestCtx {
        request_id: request_id.to_string(),
        ip,
        principal: None,
        route,
        audit_handled: Arc::default(),
    };
    // Public routes skip the key, never the per-IP limits: `/livez` stays
    // behind preauth, the docs also behind the per-IP read bucket
    if let Some(r) = route
        && state.cfg.exposure().is_public(r)
    {
        if r.class != Class::Public
            && let Err(wait) = state.limits.public_read.check(&ip)
        {
            return Err(Box::new(too_many(wait, request_id, "public_read")));
        }
        req.extensions_mut().insert(ctx);
        return Ok(());
    }
    if let Some(wait) = state.limits.auth_failure.exhausted(&ip) {
        return Err(Box::new(too_many(wait, request_id, "auth_failure")));
    }
    let header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let query_token = req.uri().query().is_some_and(|q| {
        q.split('&')
            .any(|kv| kv.starts_with("access_token=") || kv.starts_with("token="))
    });
    let principal = match (query_token, state.keys.authenticate(header)) {
        (false, Ok(p)) => p,
        (_, res) => {
            let reason = match res {
                Err(f) => f.label(),
                Ok(_) => "token_in_query",
            };
            metrics::auth_failure(reason);
            let _ = state.limits.auth_failure.check(&ip);
            let mut resp = error_response(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "a valid API key is required",
                request_id,
            );
            resp.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer realm=\"walshadow\""),
            );
            return Err(Box::new(resp));
        }
    };
    let Some(route) = route else {
        return Err(Box::new(error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "no such route",
            request_id,
        )));
    };
    let (limiter, class) = match route.class {
        Class::Read | Class::Public => (&state.limits.read, "read"),
        Class::Expensive => (&state.limits.expensive, "expensive"),
        Class::Mutate => (&state.limits.mutate, "mutate"),
    };
    if let Err(wait) = limiter.check(&principal.key_id) {
        return Err(Box::new(too_many(wait, request_id, class)));
    }
    if !principal.allows(route.scope) {
        if let (Class::Mutate, Some(log)) = (route.class, state.ctx.reloader.audit()) {
            let draft = crate::api::audit::Draft {
                request_id: request_id.to_string(),
                phase: "result".into(),
                actor: crate::api::audit::Actor::api_key(&principal.key_id, Some(ip.to_string())),
                action: route.action.unwrap_or("unknown").into(),
                method: Some(req.method().as_str().into()),
                path: Some(req.uri().path().into()),
                outcome: "denied".into(),
                error: Some(format!("needs the {} scope", route.scope.as_str())),
                ..Default::default()
            };
            let _ = log.append(draft).await;
        }
        return Err(Box::new(error_response(
            StatusCode::FORBIDDEN,
            "forbidden",
            &format!("this key lacks the {} scope", route.scope.as_str()),
            request_id,
        )));
    }
    ctx.principal = Some(principal);
    req.extensions_mut().insert(ctx);
    Ok(())
}

/// The router: one entry per [`routes::ROUTES`] row, behind the guard
pub fn router(state: ApiState) -> Router {
    let mut router: Router<ApiState> = Router::new();
    for r in routes::ROUTES {
        router = router.route(r.path, handlers::method_router(r));
    }
    router
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(tower_http::limit::RequestBodyLimitLayer::new(1 << 20))
        .layer(axum::middleware::from_fn_with_state(state.clone(), guard))
        .layer(tower_http::catch_panic::CatchPanicLayer::new())
        .layer(tower_http::timeout::TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(60),
        ))
        .with_state(state)
}

fn tls_acceptor(cert: &PathBuf, key: &PathBuf) -> Result<tokio_rustls::TlsAcceptor> {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let cert_pem = std::fs::read(cert).with_context(|| format!("read {}", cert.display()))?;
    let key_pem = std::fs::read(key).with_context(|| format!("read {}", key.display()))?;
    let certs = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| anyhow::anyhow!("{}: {e}", cert.display()))?;
    ensure!(!certs.is_empty(), "{} holds no certificate", cert.display());
    let key = PrivateKeyDer::from_pem_slice(&key_pem)
        .map_err(|e| anyhow::anyhow!("{}: {e}", key.display()))?;
    let provider = tokio_rustls::rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()));
    let mut config = tokio_rustls::rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// Connections one address may hold at once. A client opening more is
/// refused at accept, so idle sockets from one source cannot take every slot
const PER_PEER_CONNECTIONS: usize = 32;

/// A connection with no request in flight for this long is closed, whatever
/// its protocol: one that sends nothing holds no slot for longer
const IDLE_CONNECTION: Duration = Duration::from_secs(30);

/// Open connections per peer: an IPv4 address, or an IPv6 /64, which one
/// client holds whole
#[derive(Default)]
struct Peers(std::sync::Mutex<std::collections::HashMap<IpAddr, usize>>);

fn peer_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => IpAddr::V6((u128::from(v6) & !u128::from(u64::MAX)).into()),
    }
}

/// One connection's place in [`Peers`], given back when it closes
struct Seat {
    peers: Arc<Peers>,
    ip: Option<IpAddr>,
}

impl Peers {
    /// A seat for `ip`, or `None` once it holds [`PER_PEER_CONNECTIONS`].
    /// A trusted proxy is counted against the global cap only
    fn seat(self: &Arc<Self>, ip: IpAddr, proxied: bool) -> Option<Seat> {
        if proxied {
            return Some(Seat {
                peers: self.clone(),
                ip: None,
            });
        }
        let ip = peer_key(ip);
        let mut open = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let held = open.entry(ip).or_default();
        if *held >= PER_PEER_CONNECTIONS {
            return None;
        }
        *held += 1;
        Some(Seat {
            peers: self.clone(),
            ip: Some(ip),
        })
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        let Some(ip) = self.ip else {
            return;
        };
        let mut open = self
            .peers
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let std::collections::hash_map::Entry::Occupied(mut held) = open.entry(ip) {
            *held.get_mut() -= 1;
            if *held.get() == 0 {
                held.remove();
            }
        }
    }
}

/// Requests in flight on one connection, and when the last authorized one
/// ended
struct Activity {
    in_flight: std::sync::atomic::AtomicUsize,
    last: std::sync::Mutex<tokio::time::Instant>,
}

impl Default for Activity {
    fn default() -> Self {
        Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            last: std::sync::Mutex::new(tokio::time::Instant::now()),
        }
    }
}

/// A request in flight on the connection
struct Busy(Arc<Activity>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// The connection's [`Activity`], for the guard to mark once a request passes
#[derive(Clone)]
struct Touch(Arc<Activity>);

impl Activity {
    fn touch(&self) {
        *self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = tokio::time::Instant::now();
    }

    fn start(self: &Arc<Self>) -> Busy {
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Busy(self.clone())
    }

    /// When the connection goes idle, or `None` while a request runs
    fn idle_until(&self) -> Option<tokio::time::Instant> {
        if self.in_flight.load(std::sync::atomic::Ordering::Acquire) > 0 {
            return None;
        }
        Some(
            *self
                .last
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                + IDLE_CONNECTION,
        )
    }

    /// Serve `conn`, shutting it down gracefully once idle for
    /// [`IDLE_CONNECTION`]; a connection that then still lingers is dropped
    async fn watch<C>(&self, conn: C) -> Result<(), C::Error>
    where
        C: hyper_util::server::graceful::GracefulConnection,
    {
        let mut conn = std::pin::pin!(conn);
        loop {
            let wake = self
                .idle_until()
                .unwrap_or_else(|| tokio::time::Instant::now() + IDLE_CONNECTION);
            tokio::select! {
                out = conn.as_mut() => return out,
                () = tokio::time::sleep_until(wake) => {
                    if self.idle_until().is_some_and(|at| at <= tokio::time::Instant::now()) {
                        conn.as_mut().graceful_shutdown();
                        // Past the grace period the connection is dropped
                        return tokio::time::timeout(Duration::from_secs(5), conn)
                            .await
                            .unwrap_or(Ok(()));
                    }
                }
            }
        }
    }
}

/// Bind and serve until the runtime ends. Returns the bound address
pub async fn serve(state: ApiState) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    state.cfg.check()?;
    let tls = match &state.cfg.tls {
        Some((cert, key)) => Some(tls_acceptor(cert, key)?),
        None => None,
    };
    let listener = tokio::net::TcpListener::bind(state.cfg.bind)
        .await
        .with_context(|| format!("bind {}", state.cfg.bind))?;
    let local = listener.local_addr()?;
    let connections = Arc::new(tokio::sync::Semaphore::new(
        state.cfg.max_connections.max(1),
    ));
    let peers = Arc::new(Peers::default());
    let app = router(state.clone());
    state.health.spawn_sampler(state.ctx.metrics.clone());
    let cfg = state.cfg.clone();
    let handle = tokio::spawn(async move {
        loop {
            let (stream, peer) = match listener.accept().await {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(target: "walshadow::api", error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            // Every client behind a trusted proxy shares its address
            let proxied = cfg.trusted_proxies.iter().any(|c| c.contains(peer.ip()));
            let Some(seat) = peers.seat(peer.ip(), proxied) else {
                drop(stream);
                continue;
            };
            let Ok(permit) = connections.clone().try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let app = app.clone();
            let tls = tls.clone();
            tokio::spawn(async move {
                let _held = (permit, seat);
                let activity = Arc::new(Activity::default());
                let tracked = activity.clone();
                let service = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| {
                        let mut req = req.map(Body::new);
                        req.extensions_mut().insert(ConnectInfo(peer));
                        req.extensions_mut().insert(Touch(tracked.clone()));
                        let busy = tracked.start();
                        let response = tower::ServiceExt::oneshot(app.clone(), req);
                        async move {
                            let out = response.await;
                            drop(busy);
                            out
                        }
                    },
                );
                let mut builder = hyper_util::server::conn::auto::Builder::new(
                    hyper_util::rt::TokioExecutor::new(),
                );
                builder
                    .http1()
                    .timer(hyper_util::rt::TokioTimer::new())
                    .header_read_timeout(Duration::from_secs(10));
                let served = match tls {
                    Some(tls) => {
                        match tokio::time::timeout(Duration::from_secs(10), tls.accept(stream))
                            .await
                        {
                            Ok(Ok(stream)) => {
                                let conn = builder.serve_connection(
                                    hyper_util::rt::TokioIo::new(stream),
                                    service,
                                );
                                activity.watch(conn).await
                            }
                            _ => return,
                        }
                    }
                    None => {
                        let conn =
                            builder.serve_connection(hyper_util::rt::TokioIo::new(stream), service);
                        activity.watch(conn).await
                    }
                };
                if let Err(e) = served {
                    tracing::debug!(target: "walshadow::api", error = %e, "connection ended");
                }
            });
        }
    });
    tracing::info!(
        target: "walshadow::api",
        addr = %local,
        tls = state.cfg.tls.is_some(),
        "HTTP API serving",
    );
    Ok((local, handle))
}

#[cfg(test)]
mod tests;
