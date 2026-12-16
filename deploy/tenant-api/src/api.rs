use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;
use walshadow::tenant::validate_id;

use crate::config::Config;
use crate::lifecycle::Services;
use crate::model::{Command, Create};
use crate::store::{Call, DENIED, Error, Request as Operation, Store, UNAVAILABLE};

pub struct App {
    pub config: Config,
    pub store: Store,
    pub services: Services,
}

const BAD: Error = Error(StatusCode::BAD_REQUEST, "invalid_request");
const AUTH: Error = Error(StatusCode::UNAUTHORIZED, "unauthenticated");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attach {
    confirm_resync: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Offboard {
    confirm_offboard: String,
}

fn single<'a>(headers: &'a HeaderMap, header: &str) -> Option<&'a str> {
    let mut values = headers.get_all(header).iter();
    let first = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(first)
}

fn parse(
    cfg: &Config,
    action: &str,
    target: &mut Option<String>,
    headers: &HeaderMap,
    bytes: &[u8],
) -> Result<Operation, Error> {
    if action == "unknown" {
        return Err(Error(StatusCode::NOT_FOUND, "not_found"));
    }
    if matches!(action, "get" | "list") && bytes.is_empty() {
        return Ok(if action == "get" {
            Operation::Get
        } else {
            Operation::List
        });
    }
    let key = single(headers, "idempotency-key")
        .and_then(|s| Uuid::parse_str(s).ok())
        .filter(|id| !id.is_nil())
        .ok_or(Error(StatusCode::BAD_REQUEST, "idempotency_key_required"))?;
    if !bytes.is_empty()
        && (!bytes.trim_ascii_start().starts_with(b"{")
            || !single(headers, "content-type")
                .is_some_and(|s| s.split(';').next() == Some("application/json")))
    {
        return Err(BAD);
    }
    let command = match action {
        "create" => {
            let body: Create = serde_json::from_slice(bytes).map_err(|_| BAD)?;
            let p = cfg.place(&body.dbname).ok_or(DENIED)?;
            *target = Some(p.id.to_owned());
            Command::Create(body)
        }
        "update" => Command::Update(serde_json::from_slice(bytes).map_err(|_| BAD)?),
        "attach" => {
            let confirm = serde_json::from_slice::<Attach>(bytes).map_err(|_| BAD)?;
            if target.as_ref() != Some(&confirm.confirm_resync) {
                return Err(Error(
                    StatusCode::CONFLICT,
                    "confirm_resync_for_named_tenant",
                ));
            }
            Command::Attach
        }
        "offboard" => {
            let confirm = serde_json::from_slice::<Offboard>(bytes).map_err(|_| BAD)?;
            if target.as_ref() != Some(&confirm.confirm_offboard) {
                return Err(Error(
                    StatusCode::CONFLICT,
                    "confirm_offboard_for_named_tenant",
                ));
            }
            Command::Offboard
        }
        "detach" if bytes.is_empty() => Command::Detach,
        "retry" if bytes.is_empty() => Command::Retry,
        _ => return Err(BAD),
    };
    Ok(Operation::Write(key, command))
}

fn error(e: Error) -> Response {
    (e.0, Json(json!({"error":e.1}))).into_response()
}

async fn dispatch(State(app): State<Arc<App>>, request: Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path().split('/').collect::<Vec<_>>();
    let (action, mut target) = match (parts.method.as_str(), path.as_slice()) {
        ("POST", ["", "tenants"]) => ("create", None),
        ("GET", ["", "tenants"]) => ("list", None),
        ("GET", ["", "tenants", id]) => ("get", Some(id.to_string())),
        ("PATCH", ["", "tenants", id]) => ("update", Some(id.to_string())),
        ("DELETE", ["", "tenants", id]) => ("offboard", Some(id.to_string())),
        ("POST", ["", "tenants", id, verb @ ("detach" | "attach" | "retry")]) => (
            match *verb {
                "detach" => "detach",
                "attach" => "attach",
                _ => "retry",
            },
            Some(id.to_string()),
        ),
        _ => ("unknown", None),
    };
    let authorized = if let Some(token) = single(&parts.headers, header::AUTHORIZATION.as_str())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|t| !t.is_empty() && t.len() <= 8192 && !t.contains(char::is_whitespace))
    {
        app.services
            .kube
            .authenticate(token)
            .await
            .map_err(|_| UNAVAILABLE)
            .and_then(|subject| subject.ok_or(AUTH))
    } else {
        Err(AUTH)
    };
    let valid_id = target.as_ref().is_none_or(|id| validate_id(id).is_ok());
    if !valid_id {
        target = None;
    }
    let result = match &authorized {
        Ok(actor) => {
            let operation = if !app.config.inventory.callers.contains_key(actor) {
                Err(DENIED)
            } else if !valid_id || parts.uri.query().is_some() {
                Err(BAD)
            } else {
                match to_bytes(body, 64 * 1024).await {
                    Ok(bytes) => parse(&app.config, action, &mut target, &parts.headers, &bytes),
                    Err(_) => Err(Error(StatusCode::PAYLOAD_TOO_LARGE, "request_too_large")),
                }
            };
            let call = Call {
                actor,
                action,
                target: target.as_deref(),
                request: operation,
            };
            app.store
                .call(&app.config, call, chrono::Utc::now().timestamp())
        }
        Err(failure) => {
            if *failure == AUTH {
                app.store
                    .unauthenticated
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Err(*failure)
        }
    };
    let mut response = match result {
        Ok((status, value)) => (status, Json(value)).into_response(),
        Err(e) => error(e),
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route(
            "/metrics",
            get(|State(app): State<Arc<App>>| async move {
                match app.store.metrics(chrono::Utc::now().timestamp()) {
                    Ok(body) => (
                        [(
                            header::CONTENT_TYPE,
                            "text/plain; version=0.0.4; charset=utf-8",
                        )],
                        body,
                    )
                        .into_response(),
                    Err(e) => error(e),
                }
            }),
        )
        .fallback(dispatch)
        .with_state(app)
}
