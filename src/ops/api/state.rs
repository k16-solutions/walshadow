//! The state every handler reads: configuration, limits, the tenant
//! service, and the per-request context the guard sets

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use super::keys::{KeyStore, Principal};
use super::rate_limit::{Limiter, Rate};
use super::routes::Route;
use super::{deleted, docs_html, errors, health, openapi};
use crate::control::SharedCtx;
use crate::ops::crash::CrashStore;
use crate::ops::tenant_service::{EtagKey, TenantService};

/// Rate-limit settings, per class
#[derive(Clone, Debug)]
pub struct Rates {
    pub preauth: Rate,
    pub auth_failure: Rate,
    pub read: Rate,
    pub expensive: Rate,
    pub mutate: Rate,
}

impl Default for Rates {
    fn default() -> Self {
        Self {
            preauth: Rate::new(50.0, 100.0),
            auth_failure: Rate::new(10.0 / 60.0, 10.0),
            read: Rate::new(20.0, 40.0),
            expensive: Rate::new(1.0, 3.0),
            mutate: Rate::new(1.0, 5.0),
        }
    }
}

impl Rates {
    /// `<class>=<rate>`, class one of `preauth`, `auth_failure`, `read`,
    /// `expensive`, `mutate`
    pub fn set(&mut self, spec: &str) -> Result<()> {
        let (class, rate) = spec
            .split_once('=')
            .with_context(|| format!("--api-rate-limit {spec:?}: expected <class>=<rate>"))?;
        let rate = Rate::parse(rate)?;
        match class.trim() {
            "preauth" => self.preauth = rate,
            "auth_failure" => self.auth_failure = rate,
            "read" => self.read = rate,
            "expensive" => self.expensive = rate,
            "mutate" => self.mutate = rate,
            other => bail!("--api-rate-limit: unknown class {other:?}"),
        }
        Ok(())
    }
}

/// An address range `--api-trusted-proxies` names
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    prefix: u8,
}

impl Cidr {
    pub fn parse(spec: &str) -> Result<Self> {
        let (addr, prefix) = match spec.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (spec, None),
        };
        let addr: IpAddr = addr
            .trim()
            .parse()
            .with_context(|| format!("trusted proxy {spec:?}"))?;
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(p) => p
                .trim()
                .parse()
                .with_context(|| format!("trusted proxy {spec:?}"))?,
            None => max,
        };
        ensure!(prefix <= max, "trusted proxy {spec:?}: prefix over {max}");
        Ok(Self { addr, prefix })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let bits = |ip: IpAddr| -> (u128, u8) {
            match ip {
                IpAddr::V4(v) => (u128::from(u32::from(v)), 32),
                IpAddr::V6(v) => (u128::from(v), 128),
            }
        };
        let (net, width) = bits(self.addr);
        let (ip, ip_width) = bits(match ip {
            IpAddr::V6(v) if self.addr.is_ipv4() => match v.to_ipv4_mapped() {
                Some(v4) => IpAddr::V4(v4),
                None => return false,
            },
            ip => ip,
        });
        if width != ip_width {
            return false;
        }
        if self.prefix == 0 {
            return true;
        }
        let shift = u32::from(width - self.prefix);
        (net >> shift) == (ip >> shift)
    }
}

#[derive(Clone, Debug)]
pub struct ApiConfig {
    pub bind: SocketAddr,
    pub keys_file: PathBuf,
    pub tls: Option<(PathBuf, PathBuf)>,
    pub allow_plaintext: bool,
    pub state_dir: PathBuf,
    pub public_livez: bool,
    /// `GET /v1/docs` and `GET /v1/openapi.json` without a key
    pub public_docs: bool,
    pub trusted_proxies: Vec<Cidr>,
    pub rates: Rates,
    pub deleted_retention: Duration,
    pub ready_grace: Duration,
    /// Requests served at once; more wait for a free slot, then 503
    pub max_in_flight: usize,
    pub max_connections: usize,
}

impl ApiConfig {
    /// Refuse a plaintext bind anyone off the host could reach
    pub fn check(&self) -> Result<()> {
        if self.tls.is_none() && !self.bind.ip().is_loopback() && !self.allow_plaintext {
            bail!(
                "--api-bind {} is not loopback: set --api-tls-cert and --api-tls-key, or \
                 --api-allow-plaintext when a proxy in front terminates TLS",
                self.bind
            );
        }
        Ok(())
    }

    /// Which routes this daemon serves without a key
    pub fn exposure(&self) -> openapi::Exposure {
        openapi::Exposure {
            public_livez: self.public_livez,
            public_docs: self.public_docs,
        }
    }
}

/// Buckets, per class
pub struct Limits {
    pub preauth: Limiter<IpAddr>,
    pub auth_failure: Limiter<IpAddr>,
    pub read: Limiter<String>,
    pub expensive: Limiter<String>,
    pub mutate: Limiter<String>,
    /// Public docs requests, per client IP, at the read rate
    pub public_read: Limiter<IpAddr>,
}

const BUCKETS: usize = 10_000;

impl Limits {
    pub fn new(r: &Rates) -> Self {
        Self {
            preauth: Limiter::new(r.preauth, BUCKETS),
            auth_failure: Limiter::new(r.auth_failure, BUCKETS),
            read: Limiter::new(r.read, BUCKETS),
            expensive: Limiter::new(r.expensive, BUCKETS),
            mutate: Limiter::new(r.mutate, BUCKETS),
            public_read: Limiter::new(r.read, BUCKETS),
        }
    }
}

/// Everything a handler reads or drives
#[derive(Clone)]
pub struct ApiState {
    pub cfg: Arc<ApiConfig>,
    pub ctx: SharedCtx,
    pub keys: Arc<KeyStore>,
    pub limits: Arc<Limits>,
    pub service: TenantService,
    pub crashes: Option<Arc<CrashStore>>,
    pub ops: Arc<Operations>,
    pub deletes: Arc<deleted::Deletes>,
    pub health: Arc<health::Tracker>,
    /// The OpenAPI document and its page, built once for this exposure
    pub docs: Arc<Docs>,
    pub(super) in_flight: Arc<tokio::sync::Semaphore>,
}

/// What `/v1/openapi.json` and `/v1/docs` serve
pub struct Docs {
    pub json: String,
    pub html: String,
}

impl Docs {
    pub fn new(exposure: openapi::Exposure) -> Self {
        let doc = openapi::document(exposure);
        Self {
            html: docs_html::render(&doc),
            json: serde_json::to_string(&doc).expect("the document serializes"),
        }
    }
}

impl ApiState {
    pub async fn new(
        cfg: ApiConfig,
        ctx: SharedCtx,
        keys: Arc<KeyStore>,
        crashes: Option<Arc<CrashStore>>,
    ) -> Result<Self> {
        let etag_key = Arc::new(EtagKey::load_or_create(&cfg.state_dir).await?);
        let deletes = Arc::new(deleted::Deletes::new(
            cfg.state_dir.join("deleted"),
            cfg.deleted_retention,
        )?);
        Ok(Self {
            limits: Arc::new(Limits::new(&cfg.rates)),
            in_flight: Arc::new(tokio::sync::Semaphore::new(cfg.max_in_flight.max(1))),
            health: Arc::new(health::Tracker::default()),
            docs: Arc::new(Docs::new(cfg.exposure())),
            service: TenantService::new(ctx.clone(), Some(etag_key)),
            ops: Arc::new(Operations::default()),
            cfg: Arc::new(cfg),
            ctx,
            keys,
            crashes,
            deletes,
        })
    }
}

/// Per request, set by the guard
#[derive(Clone, Debug)]
pub struct RequestCtx {
    pub request_id: String,
    pub ip: IpAddr,
    pub principal: Option<Principal>,
    pub route: Option<&'static Route>,
    pub(super) audit_handled: Arc<std::sync::atomic::AtomicBool>,
}

impl RequestCtx {
    pub(super) fn audit_handled(&self) {
        self.audit_handled
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn actor(&self) -> crate::ops::audit::Actor {
        crate::ops::audit::Actor::api_key(
            self.principal.as_ref().map_or("", |p| p.key_id.as_str()),
            Some(self.ip.to_string()),
        )
    }
}

/// The error body every route returns
pub fn error_response(status: StatusCode, code: &str, message: &str, request_id: &str) -> Response {
    errors::check(code, status.as_u16());
    let message = crate::ops::redact::redact_text(message);
    (
        status,
        axum::Json(json!({"error": {"code": code, "message": message, "request_id": request_id}})),
    )
        .into_response()
}

/// In-flight and recent mutations, newest last, for clients that timed out
#[derive(Default)]
pub struct Operations {
    recent: Mutex<VecDeque<(String, Value)>>,
}

const OPERATIONS_KEPT: usize = 1000;

impl Operations {
    pub(super) fn set(&self, request_id: &str, value: Value) {
        let mut recent = self.recent.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = recent.iter_mut().find(|(id, _)| id == request_id) {
            slot.1 = value;
            return;
        }
        if recent.len() >= OPERATIONS_KEPT {
            recent.pop_front();
        }
        recent.push_back((request_id.to_string(), value));
    }

    pub fn get(&self, request_id: &str) -> Option<Value> {
        self.recent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(id, _)| id == request_id)
            .map(|(_, v)| v.clone())
    }

    /// Request ids of `action` operations still running
    #[cfg(test)]
    pub fn running(&self, action: &str) -> Vec<String> {
        self.recent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(_, v)| v["state"] == "running" && v["action"] == action)
            .map(|(id, _)| id.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operations_keep_the_newest() {
        let ops = Operations::default();
        for i in 0..(OPERATIONS_KEPT + 5) {
            ops.set(&format!("r{i}"), json!(i));
        }
        assert!(ops.get("r0").is_none());
        assert_eq!(
            ops.get(&format!("r{}", OPERATIONS_KEPT + 4)),
            Some(json!(OPERATIONS_KEPT + 4))
        );
        ops.set("r1004", json!("updated"));
        assert_eq!(ops.get("r1004"), Some(json!("updated")));
    }
}
