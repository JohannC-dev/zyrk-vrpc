//! The HTTP API the gateway proxies (`server.ts`): same routes, same bearer
//! token, same `x-functions-account` header, same status codes and error
//! bodies. Only `/health/*` answers without the token.
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::engine::{Engine, Launch};
use crate::error::{Error, Kind, Result, fault, invalid, log_event};
use crate::model::{is_account, is_execution_id, is_name, now_ms};

pub struct Api {
    pub engine: Arc<Engine>,
    expected: Vec<u8>,
}

/// Builds the router. The token must hold at least 32 bytes.
pub fn router(engine: Arc<Engine>, token: &str) -> Router {
    assert!(
        token.len() >= 32,
        "FUNCTIONS_TOKEN must contain at least 32 bytes"
    );
    let api = Arc::new(Api {
        engine,
        expected: format!("Bearer {token}").into_bytes(),
    });
    Router::new().fallback(handle).with_state(api)
}

fn reply(status: u16, value: Value) -> Response {
    let mut response = (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        value.to_string(),
    )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// Constant-time comparison of the supplied authorization header.
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn failure(error: Error) -> Response {
    match error {
        Error::Fault(f) => reply(
            crate::error::kinds::http_status(f.kind()),
            json!({"error": f.0}),
        ),
        Error::Invalid { what, message } => {
            let mut message = format!("{what}: {message}");
            message.truncate(2048);
            reply(400, json!({"error": "invalid_request", "message": message}))
        }
        Error::Internal(message) => {
            log_event("api_error", &[("message", &message)]);
            reply(500, json!({"error": "internal_error"}))
        }
    }
}

async fn handle(State(api): State<Arc<Api>>, request: Request) -> Response {
    match route(&api, request).await {
        Ok(response) => response,
        Err(error) => failure(error),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeployBody {
    code: String,
    #[serde(default)]
    force: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InvokeBody {
    function: String,
    args: Value,
    #[serde(default)]
    on_complete: Option<String>,
    request_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PauseBody {
    paused: bool,
}

/// Reads and strictly decodes a JSON body (at most two bundles in size).
async fn body<T: for<'de> Deserialize<'de>>(api: &Api, body: Body) -> Result<T> {
    let limit = (api.engine.options.account.bundle_bytes * 2) as usize;
    let bytes = to_bytes(body, limit)
        .await
        .map_err(|_| Error::Fault(fault(Kind::Limit, "request_too_large")))?;
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|e| invalid("body", e.to_string()))?;
    serde_json::from_value(value).map_err(|e| invalid("body", e.to_string()))
}

async fn route(api: &Api, request: Request) -> Result<Response> {
    let (parts, request_body) = request.into_parts();
    let path: Vec<&str> = parts
        .uri
        .path()
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    if path == ["health", "live"] {
        return Ok(reply(200, json!({"status": "alive"})));
    }
    if path == ["health", "ready"] {
        return Ok(match api.engine.db.tx(|s| s.programs(Some(""))) {
            Ok(_) => reply(200, json!({"status": "ready"})),
            Err(_) => reply(503, json!({"status": "unavailable"})),
        });
    }
    let supplied = parts
        .headers
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if !same(supplied, &api.expected) {
        return Ok(reply(401, json!({"error": "unauthorized"})));
    }
    let account = parts
        .headers
        .get("x-functions-account")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    if !is_account(&account) {
        return Err(invalid(
            "x-functions-account",
            "expected ^[A-Za-z0-9_-]{1,128}$",
        ));
    }
    let engine = &api.engine;
    engine.authorize(&account).await?;
    if path.first() != Some(&"v1") {
        return Ok(reply(404, json!({"error": "not_found"})));
    }
    let method = parts.method.clone();
    let query = parts.uri.query().unwrap_or_default();
    match (path.get(1).copied(), path.len()) {
        (Some("events"), 2) if method == Method::GET => {
            let mut cursor = None;
            for pair in query.split('&') {
                if let Some(value) = pair.strip_prefix("after_seq=") {
                    // v1 read it with `Number(...)`: an empty value is 0.
                    let value = if value.is_empty() { "0" } else { value };
                    let parsed = value
                        .parse::<i64>()
                        .ok()
                        .filter(|n| *n >= 0 && *n <= 9_007_199_254_740_991);
                    cursor = Some(parsed.ok_or_else(|| {
                        invalid("after_seq", "after_seq must be a non-negative safe integer")
                    })?);
                }
            }
            let stream = engine.db.tx(|s| s.stream(&account, cursor, 50))?;
            return Ok(reply(200, stream));
        }
        (Some("measurements"), 2) if method == Method::GET => {
            return Ok(reply(200, engine.db.tx(|s| s.measurements(&account))?));
        }
        (Some("programs"), _) => {
            return programs(api, &account, &method, &path, request_body).await;
        }
        (Some("executions"), 3 | 4) => {
            let id = path[2];
            if !is_execution_id(id) {
                return Err(invalid("execution id", "expected ^[A-Za-z0-9:-]{1,100}$"));
            }
            let job = engine.db.tx(|s| {
                s.expire(now_ms())?;
                s.job(&account, id)
            })?;
            let Some(job) = job else {
                return Ok(reply(404, json!({"error": "execution_not_found"})));
            };
            match (path.get(3).copied(), &method) {
                (None, &Method::GET) => return Ok(reply(200, job.to_value())),
                (Some("cancel"), &Method::POST) => {
                    engine.cancel(&account, id)?;
                    return Ok(reply(200, json!({"ok": true})));
                }
                (Some("ack"), &Method::POST) => {
                    engine.acknowledge(&account, id)?;
                    return Ok(reply(200, json!({"ok": true})));
                }
                _ => {}
            }
        }
        _ => {}
    }
    Ok(reply(404, json!({"error": "not_found"})))
}

async fn programs(
    api: &Api,
    account: &str,
    method: &Method,
    path: &[&str],
    request_body: Body,
) -> Result<Response> {
    let engine = &api.engine;
    if path.len() == 2 && method == Method::GET {
        let list: Vec<Value> = engine
            .db
            .tx(|s| s.programs(Some(account)))?
            .into_iter()
            .map(|p| json!({"name": p.name, "version": p.version, "stateVersion": p.state_version, "paused": p.paused}))
            .collect();
        return Ok(reply(200, Value::Array(list)));
    }
    if path.len() < 3 {
        // v1 decoded the missing name and answered 400.
        return Err(invalid(
            "program name",
            "expected ^[A-Za-z][A-Za-z0-9_-]{0,63}$",
        ));
    }
    let program = path[2];
    if !is_name(program) {
        return Err(invalid(
            "program name",
            "expected ^[A-Za-z][A-Za-z0-9_-]{0,63}$",
        ));
    }
    if path.len() == 3 && method == Method::PUT {
        let payload: DeployBody = body(api, request_body).await?;
        let deployed = engine
            .deploy(account, program, &payload.code, payload.force)
            .await?;
        return Ok(reply(200, deployed));
    }
    if engine.db.tx(|s| s.program(account, program))?.is_none() {
        return Ok(reply(404, json!({"error": "program_not_found"})));
    }
    match (path.get(3).copied(), path.len(), method) {
        (None, 3, &Method::GET) => {
            let detail = engine.db.tx(|s| {
                let Some(current) = s.program(account, program)? else {
                    return Ok(None);
                };
                Ok(Some(json!({
                    "name": current.name,
                    "version": current.version,
                    "stateVersion": current.state_version,
                    "paused": current.paused,
                    "stateBytes": s.state_bytes(account, program)?,
                    "manifest": s.manifest(account, program, &current.version)?,
                    "subscriptions": s.subscriptions(account, program)?,
                })))
            })?;
            Ok(match detail {
                Some(detail) => reply(200, detail),
                None => reply(404, json!({"error": "program_not_found"})),
            })
        }
        (Some("invoke"), 4, &Method::POST) => {
            let payload: InvokeBody = body(api, request_body).await?;
            if payload.request_id.is_empty() || payload.request_id.len() > 128 {
                return Err(invalid("body", "requestId must hold 1 to 128 characters"));
            }
            let job = engine.launch(
                account,
                program,
                Launch {
                    function: payload.function,
                    args: payload.args,
                    on_complete: payload.on_complete,
                },
                &payload.request_id,
            )?;
            Ok(reply(202, job.summary()))
        }
        (Some("executions"), 4, &Method::GET) => {
            let jobs: Vec<Value> = engine
                .db
                .tx(|s| s.jobs(Some(account), Some(program), 100))?
                .iter()
                .map(|j| j.summary())
                .collect();
            Ok(reply(200, Value::Array(jobs)))
        }
        (Some("pause"), 4, &Method::POST) => {
            let payload: PauseBody = body(api, request_body).await?;
            // Patches only `paused`: a concurrent deploy or state write is kept.
            if !engine.set_paused(account, program, payload.paused)? {
                return Ok(reply(404, json!({"error": "program_not_found"})));
            }
            Ok(reply(200, json!({"paused": payload.paused})))
        }
        _ => Ok(reply(404, json!({"error": "not_found"}))),
    }
}
