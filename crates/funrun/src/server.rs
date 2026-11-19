//! The HTTP API the gateway proxies (`server.ts`): same routes, same bearer
//! token, same `x-functions-account` header, same status codes and error
//! bodies. Only `/health/*` answers without the token.
//!
//! `GET /admin/snapshot` ([`crate::admin`]) is the operator's: same token,
//! and only **without** `x-functions-account`. The gateway's user proxy
//! always sends that header and only reaches `/v1/...`, so no user request
//! can get there.
//!
//! [`serve`] runs it with the limits of v1's `node:http` server
//! ([`HttpLimits`]).
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::engine::{Engine, Launch};
use crate::error::{Error, Kind, Result, fault, invalid, log_event};
use crate::model::{Job, is_account, is_execution_id, is_name, now_ms};

pub struct Api {
    pub engine: Arc<Engine>,
    expected: Vec<u8>,
    /// See [`HttpLimits::request_timeout`].
    request_timeout: Duration,
    /// The last admin snapshot and when it was built ([`crate::admin::CACHE_MS`]).
    snapshot: std::sync::Mutex<Option<(Instant, Value)>>,
    /// `GET /v1/history/...` (exports for local runs); `None`: the route
    /// answers `history_unavailable`.
    history: Option<Arc<crate::export::HistoryExport>>,
}

impl Api {
    /// The admin snapshot, rebuilt at most every [`crate::admin::CACHE_MS`].
    /// Concurrent callers wait for one build instead of each running it.
    fn admin_snapshot(&self) -> Result<Value> {
        let mut cached = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
        let fresh = Duration::from_millis(crate::admin::CACHE_MS);
        if let Some((at, value)) = cached.as_ref()
            && at.elapsed() < fresh
        {
            return Ok(value.clone());
        }
        let value =
            crate::admin::snapshot_with(&self.engine, self.history.as_ref().map(|h| &h.limits))?;
        *cached = Some((Instant::now(), value.clone()));
        Ok(value)
    }
}

/// The limits of v1 (deleted `functions-runtime/src/server.ts`: `requestTimeout`,
/// `headersTimeout`, `maxConnections`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HttpLimits {
    /// Connections open at once. Beyond, a new connection is closed as soon
    /// as it is accepted, like `server.maxConnections` (64).
    pub max_connections: usize,
    /// The request head must arrive within this, or the connection is closed
    /// (`server.headersTimeout`, 10 s). It also closes a keep-alive
    /// connection idle for that long.
    pub header_timeout: Duration,
    /// The whole body must arrive within this once the head is read, or the
    /// request is answered 408 and the connection closed
    /// (`server.requestTimeout`, 15 s). Like v1 it bounds receiving the
    /// request, not the work of the handler: no route streams (`/v1/events`
    /// answers one page of at most 50 events, as in v1). The handler work
    /// that waits is bounded separately: authorization by
    /// `Options::authorize_ms`, a deployment by `Options::deploy_ms`.
    pub request_timeout: Duration,
    /// After the shutdown signal, requests in flight get this long.
    pub shutdown_grace: Duration,
    /// A peer that takes nothing of a response for this long (it stopped
    /// reading) loses its connection ([`StallGuard`]): a slow client never
    /// keeps one of the `max_connections`.
    pub send_stall: Duration,
}

impl HttpLimits {
    /// These limits with room for the held reads of executions: each
    /// keeps a connection for up to 10 s, so the cap grows by
    /// [`crate::exec_wait::WaitLimits::max_held`] and the other calls keep
    /// their `max_connections` (64 by default, 80 in all with 16 held).
    pub fn with_held_reads(self, wait: crate::exec_wait::WaitLimits) -> HttpLimits {
        HttpLimits {
            max_connections: self.max_connections.saturating_add(wait.max_held),
            ..self
        }
    }
}

impl Default for HttpLimits {
    fn default() -> Self {
        HttpLimits {
            max_connections: 64,
            header_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(15),
            shutdown_grace: Duration::from_secs(20),
            send_stall: Duration::from_secs(30),
        }
    }
}

/// Builds the router with the default [`HttpLimits::request_timeout`]. The
/// token must hold at least 32 bytes.
pub fn router(engine: Arc<Engine>, token: &str) -> Router {
    router_with(engine, token, HttpLimits::default().request_timeout)
}

pub fn router_with(engine: Arc<Engine>, token: &str, request_timeout: Duration) -> Router {
    router_with_history(engine, token, request_timeout, None)
}

/// [`router_with`], with the history served to `zyrk export`.
pub fn router_with_history(
    engine: Arc<Engine>,
    token: &str,
    request_timeout: Duration,
    history: Option<Arc<crate::export::HistoryExport>>,
) -> Router {
    assert!(
        token.len() >= 32,
        "FUNCTIONS_TOKEN must contain at least 32 bytes"
    );
    let api = Arc::new(Api {
        engine,
        expected: format!("Bearer {token}").into_bytes(),
        request_timeout,
        snapshot: std::sync::Mutex::new(None),
        history,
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

fn failure(api: &Api, error: Error) -> Response {
    match error {
        Error::Fault(f) if f.0.code == REQUEST_TIMEOUT => {
            let mut response = reply(408, json!({"error": f.0}));
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
            response
        }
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
            api.engine
                .monitor
                .incident("api_error", None, &[("message", &message)]);
            reply(500, json!({"error": "internal_error"}))
        }
    }
}

async fn handle(State(api): State<Arc<Api>>, request: Request) -> Response {
    let deadline = Instant::now() + api.request_timeout;
    match route(&api, request, deadline).await {
        Ok(response) => response,
        Err(error) => failure(&api, error),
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
struct ComputeBody {
    plan: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotsBody {
    query: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PauseBody {
    paused: bool,
}

const REQUEST_TIMEOUT: &str = "request_timeout";

/// Reads and strictly decodes a JSON body (at most two bundles in size),
/// received before `deadline`.
async fn body<T: for<'de> Deserialize<'de>>(api: &Api, body: Body, deadline: Instant) -> Result<T> {
    let limit = (api.engine.options.account.bundle_bytes * 2) as usize;
    let bytes = tokio::time::timeout_at(deadline.into(), to_bytes(body, limit))
        .await
        .map_err(|_| Error::Fault(fault(Kind::Limit, REQUEST_TIMEOUT)))?
        .map_err(|_| Error::Fault(fault(Kind::Limit, "request_too_large")))?;
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|e| invalid("body", e.to_string()))?;
    serde_json::from_value(value).map_err(|e| invalid("body", e.to_string()))
}

async fn route(api: &Api, request: Request, deadline: Instant) -> Result<Response> {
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
        // A write transaction on purpose: ready means the store takes writes.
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
    if path == ["admin", "snapshot"] {
        if parts.headers.contains_key("x-functions-account") || parts.method != Method::GET {
            return Ok(reply(404, json!({"error": "not_found"})));
        }
        return Ok(reply(200, api.admin_snapshot()?));
    }
    if path.first() == Some(&"internal") {
        return internal(api, &parts.method, &path, request_body, deadline).await;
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
    let authorize_limit = Duration::from_millis(engine.options.authorize_ms);
    tokio::time::timeout(authorize_limit, engine.authorize(&account))
        .await
        .map_err(|_| Error::Fault(fault(Kind::Infrastructure, "authorization_unavailable")))??;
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
            let stream = engine.db.read(|s| s.stream(&account, cursor, 50))?;
            return Ok(reply(200, stream));
        }
        (Some("history"), 4) if method == Method::GET => {
            let Some(export) = api.history.clone() else {
                return Ok(reply(
                    503,
                    json!({"error": {"kind": "infrastructure", "code": "history_unavailable",
                        "message": "History export is not enabled on this server"}, "retryAfterMs": 5000}),
                ));
            };
            return Ok(export
                .handle(engine, &account, path[2], path[3], query, deadline)
                .await);
        }
        // `ctx.data.tokenTotals`, `tokenInfo`, `volumeSearch` for local runs.
        (Some(kind @ ("totals" | "info" | "volume")), 3) if method == Method::GET => {
            if let Some(call) = crate::export::DataCall::from_route(kind, path[2], query) {
                let Some(export) = api.history.clone() else {
                    return Ok(reply(
                        503,
                        json!({"error": {"kind": "infrastructure", "code": "history_unavailable",
                            "message": "History export is not enabled on this server"}, "retryAfterMs": 5000}),
                    ));
                };
                return Ok(match call {
                    Ok(call) => export.data(engine, &account, call, deadline).await,
                    Err(refused) => *refused,
                });
            }
        }
        // `ctx.data.tokenSnapshots` / `creatorHistory` for local runs.
        (Some("snapshots"), 2) if method == Method::POST => {
            let Some(export) = api.history.clone() else {
                return Ok(reply(
                    503,
                    json!({"error": {"kind": "infrastructure", "code": "history_unavailable",
                        "message": "History export is not enabled on this server"}, "retryAfterMs": 5000}),
                ));
            };
            let b: SnapshotsBody = body(api, request_body, deadline).await?;
            let call = crate::export::DataCall::Snapshots { query: b.query };
            return Ok(export.data(engine, &account, call, deadline).await);
        }
        // `ctx.compute` for local runs.
        (Some("compute"), 2) if method == Method::POST => {
            let Some(export) = api.history.clone() else {
                return Ok(reply(
                    503,
                    json!({"error": {"kind": "infrastructure", "code": "history_unavailable",
                        "message": "History export is not enabled on this server"}, "retryAfterMs": 5000}),
                ));
            };
            let b: ComputeBody = body(api, request_body, deadline).await?;
            return Ok(export.compute(engine, &account, b.plan, deadline).await);
        }
        (Some("measurements"), 2) if method == Method::GET => {
            return Ok(reply(200, engine.db.read(|s| s.measurements(&account))?));
        }
        (Some("storage"), _) => {
            let deadline = Instant::now() + Duration::from_millis(engine.options.storage.upload_ms);
            return Ok(crate::storage_http::handle(
                engine,
                &account,
                &method,
                &path[2..],
                query,
                &parts.headers,
                request_body,
                deadline,
            )
            .await);
        }
        (Some("webhook"), _) => {
            return webhook(api, &account, &method, &path, query, request_body, deadline).await;
        }
        (Some("programs"), _) => {
            return programs(api, &account, &method, &path, request_body, deadline).await;
        }
        (Some("replays"), 2) if method == Method::GET => {
            let list = engine.db.read(|s| s.replays(&account, None, 100))?;
            return Ok(reply(200, Value::Array(list)));
        }
        (Some("replays"), 3 | 4) => {
            let id = path[2];
            if !is_execution_id(id) {
                return Err(invalid("replay id", "expected ^[A-Za-z0-9:-]{1,100}$"));
            }
            let number = |key: &str| -> i64 {
                query
                    .split('&')
                    .find_map(|p| p.strip_prefix(key)?.strip_prefix('='))
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0)
            };
            let found = match (path.get(3).copied(), &method) {
                (None, &Method::GET) => engine.db.read(|s| s.replay(&account, id))?,
                (Some("cancel"), &Method::POST) => crate::replay::cancel(engine, &account, id)?,
                (Some("executions"), &Method::GET) => {
                    if engine.db.read(|s| s.replay(&account, id))?.is_none() {
                        None
                    } else {
                        let after = number("after").clamp(0, u32::MAX as i64) as u32;
                        let jobs = engine.db.tx(|s| {
                            s.expire(now_ms())?;
                            s.replay_jobs(&account, id, after, 100)
                        })?;
                        Some(Value::Array(jobs.iter().map(Job::to_value).collect()))
                    }
                }
                // The replay's feed (emits, then final records of its
                // executions): reading after N frees up to N.
                (Some("emits"), &Method::GET) => {
                    if engine.db.read(|s| s.replay(&account, id))?.is_none() {
                        None
                    } else {
                        let after = number("after_seq");
                        Some(Value::Array(
                            engine
                                .feeds
                                .read(&account, id, after, 200)
                                .unwrap_or_default(),
                        ))
                    }
                }
                _ => return Ok(reply(404, json!({"error": "not_found"}))),
            };
            return Ok(match found {
                Some(v) => reply(200, v),
                None => reply(404, json!({"error": "replay_not_found"})),
            });
        }
        (Some("executions"), 3) if path[2] == "wait" && method == Method::POST => {
            let payload: WaitBody = body(api, request_body, deadline).await?;
            let opted_in = parts.headers.contains_key(crate::exec_wait::OPT_IN_HEADER);
            return wait_many(api, &account, payload, opted_in).await;
        }
        (Some("executions"), 3 | 4) => {
            let id = path[2];
            if !is_execution_id(id) {
                return Err(invalid("execution id", "expected ^[A-Za-z0-9:-]{1,100}$"));
            }
            // A held read (`waitMs`, only through the gateway that opts in)
            // registers before its first read, so no change is missed.
            // `waitMs=0` holds nothing: it only says waiting is supported.
            let wait = match crate::exec_wait::query_wait(query) {
                Some(wait)
                    if path.len() == 3
                        && method == Method::GET
                        && parts.headers.contains_key(crate::exec_wait::OPT_IN_HEADER) =>
                {
                    Some(wait)
                }
                _ => None,
            };
            let hold = match wait {
                Some(wait) if !wait.is_zero() => engine
                    .db
                    .watchers()
                    .hold(&account, &[id], engine.options.wait)
                    .map(|hold| (hold, wait)),
                _ => None,
            };
            let job = engine.db.tx(|s| {
                s.expire(now_ms())?;
                s.job(&account, id)
            })?;
            // Tests only (`Watchers::pause_after_first_read`).
            #[cfg(feature = "test-hooks")]
            if wait.is_some_and(|w| !w.is_zero()) {
                engine.db.watchers().after_first_read().await;
            }
            let Some(job) = job else {
                return Ok(reply(404, json!({"error": "execution_not_found"})));
            };
            match (path.get(3).copied(), &method) {
                (None, &Method::GET) => {
                    let Some((hold, wait)) = hold else {
                        let signal = wait.is_some_and(|w| w.is_zero());
                        return Ok(waited_reply(job.to_value(), signal));
                    };
                    let until = tokio::time::Instant::now() + wait;
                    return Ok(match hold_one(engine, &hold, &account, job, until).await? {
                        (Some(job), waited) => waited_reply(job.to_value(), waited),
                        (None, _) => reply(404, json!({"error": "execution_not_found"})),
                    });
                }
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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WaitBody {
    ids: Vec<String>,
    #[serde(default)]
    wait_ms: u64,
}

/// Settled: a state the waiting client must act on (final, or `continued`:
/// it follows `nextExecutionId`).
fn settled(job: &Job) -> bool {
    !job.status.is_active()
}

/// [`reply`], with [`crate::exec_wait::WAITED_HEADER`] when the wait was honoured.
fn waited_reply(value: Value, waited: bool) -> Response {
    let mut response = reply(200, value);
    if waited {
        response.headers_mut().insert(
            crate::exec_wait::WAITED_HEADER,
            HeaderValue::from_static("1"),
        );
    }
    response
}

/// The current record after a wake-up or at the end of a wait: one keyed
/// read. Only a result past its TTL (never the case right after it ended)
/// takes the write transaction of `expire`, as the first read did.
fn reread(engine: &Engine, account: &str, ids: &[&str]) -> Result<Vec<Option<Job>>> {
    let read = |s: &crate::store::Store| -> Result<Vec<Option<Job>>> {
        ids.iter().map(|id| s.job(account, id)).collect()
    };
    let jobs = engine.db.read(read)?;
    let now = now_ms();
    let lapsed = |j: &Job| {
        matches!(
            j.status,
            crate::model::JobStatus::Succeeded | crate::model::JobStatus::Failed
        ) && j.expires_at.is_some_and(|at| at <= now)
    };
    if jobs.iter().flatten().any(lapsed) {
        return engine.db.tx(|s| {
            s.expire(now)?;
            read(s)
        });
    }
    Ok(jobs)
}

/// Holds `GET /v1/executions/{id}?waitMs=` until the execution settles or
/// `until`; answers the current record and whether the wait was honoured
/// (not when the service is stopping).
async fn hold_one(
    engine: &Engine,
    hold: &crate::exec_wait::Hold,
    account: &str,
    mut job: Job,
    until: tokio::time::Instant,
) -> Result<(Option<Job>, bool)> {
    use crate::exec_wait::Woken;
    let id = job.id.clone();
    while !settled(&job) {
        let woken = hold.wait(until).await;
        hold.watchers().count_reread();
        match reread(engine, account, &[&id])?.pop().flatten() {
            Some(current) => job = current,
            None => return Ok((None, true)),
        }
        match woken {
            Woken::Changed => {}
            Woken::Elapsed => break,
            Woken::Released => return Ok((Some(job), false)),
        }
    }
    Ok((Some(job), true))
}

/// `POST /v1/executions/wait {ids, waitMs}`: the records of `ids` (in that
/// order, duplicates included; `{id, error}` for an unknown one), answered
/// as soon as one of those still queued or running settles, or when the
/// wait elapses. Answered at once when one is already `continued` or
/// unknown, when none is queued or running, without the gateway's opt-in,
/// or over a cap.
async fn wait_many(
    api: &Api,
    account: &str,
    payload: WaitBody,
    opted_in: bool,
) -> Result<Response> {
    use crate::exec_wait::{MAX_IDS, MAX_WAIT_MS, Woken};
    let engine = &api.engine;
    if payload.ids.is_empty() || payload.ids.len() > MAX_IDS {
        return Err(invalid(
            "ids",
            format!("expected 1 to {MAX_IDS} execution ids"),
        ));
    }
    if !payload.ids.iter().all(|id| is_execution_id(id)) {
        return Err(invalid("ids", "expected ^[A-Za-z0-9:-]{1,100}$"));
    }
    let ids: Vec<&str> = payload.ids.iter().map(String::as_str).collect();
    let wait = Duration::from_millis(payload.wait_ms.min(MAX_WAIT_MS));
    let hold = if opted_in && !wait.is_zero() {
        engine
            .db
            .watchers()
            .hold(account, &ids, engine.options.wait)
    } else {
        None
    };
    let read_all = |s: &crate::store::Store| -> Result<Vec<Option<Job>>> {
        ids.iter().map(|id| s.job(account, id)).collect()
    };
    let mut jobs = engine.db.tx(|s| {
        s.expire(now_ms())?;
        read_all(s)
    })?;
    // Tests only (`Watchers::pause_after_first_read`).
    #[cfg(feature = "test-hooks")]
    if opted_in && !wait.is_zero() {
        engine.db.watchers().after_first_read().await;
    }
    let holds = |jobs: &[Option<Job>]| {
        jobs.iter().all(|j| {
            j.as_ref()
                .is_some_and(|j| j.status != crate::model::JobStatus::Continued)
        }) && jobs.iter().flatten().any(|j| !settled(j))
    };
    let mut waited = hold.is_some() || (opted_in && wait.is_zero());
    if let Some(hold) = &hold {
        let until = tokio::time::Instant::now() + wait;
        // Held until one of those still running then settles: a wake-up
        // that changed none of them (a write of this very read's `expire`,
        // a rolled back one, a finished id acknowledged) keeps it held.
        let pending: Vec<bool> = jobs
            .iter()
            .map(|j| j.as_ref().is_some_and(|j| !settled(j)))
            .collect();
        while holds(&jobs) {
            let woken = hold.wait(until).await;
            hold.watchers().count_reread();
            jobs = reread(engine, account, &ids)?;
            let moved = jobs
                .iter()
                .zip(&pending)
                .any(|(j, was)| *was && j.as_ref().is_none_or(settled));
            match woken {
                Woken::Changed if !moved => {}
                Woken::Released => {
                    waited = false;
                    break;
                }
                _ => break,
            }
        }
    }
    let executions: Vec<Value> = ids
        .iter()
        .zip(&jobs)
        .map(|(id, job)| match job {
            Some(job) => job.to_value(),
            None => json!({"id": id, "error": "execution_not_found"}),
        })
        .collect();
    Ok(waited_reply(
        json!({"executions": executions, "waited": waited}),
        waited,
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LeaseBody {
    #[serde(default)]
    wait_ms: u64,
    #[serde(default)]
    max: Option<u32>,
    /// Of `max`, how many may belong to slow accounts (default: all).
    #[serde(default)]
    max_slow: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RotateBody {
    #[serde(default)]
    keep_previous_ms: Option<i64>,
    #[serde(default)]
    force: bool,
}

/// Routes of the gateway's webhook deliverer (service token, no account).
async fn internal(
    api: &Api,
    method: &Method,
    path: &[&str],
    request_body: Body,
    deadline: Instant,
) -> Result<Response> {
    let engine = &api.engine;
    let options = &engine.options.webhook;
    match (path, method) {
        (["internal", "webhooks", "lease"], &Method::POST) => {
            let payload: LeaseBody = body(api, request_body, deadline).await?;
            // Under the HTTP request timeout of both sides.
            let wait = Duration::from_millis(payload.wait_ms.min(10_000));
            let max = payload.max.unwrap_or(64).clamp(1, 1024);
            let max_slow = payload.max_slow.unwrap_or(max).min(max);
            let leases =
                crate::webhooks::lease_wait(&engine.db, options, max, max_slow, wait).await?;
            Ok(reply(200, json!({"messages": leases})))
        }
        (["internal", "webhooks", "result"], &Method::POST) => {
            let report: crate::webhooks::Report = body(api, request_body, deadline).await?;
            let current = engine
                .db
                .tx(|s| s.record_webhook(&report, options, now_ms()))?;
            Ok(reply(200, json!({"recorded": current})))
        }
        _ => Ok(reply(404, json!({"error": "not_found"}))),
    }
}

/// `/v1/webhook` (the user's `/v1/functions/webhook`).
#[allow(clippy::too_many_arguments)]
async fn webhook(
    api: &Api,
    account: &str,
    method: &Method,
    path: &[&str],
    query: &str,
    request_body: Body,
    deadline: Instant,
) -> Result<Response> {
    let engine = &api.engine;
    let options = &engine.options.webhook;
    let not_configured = || reply(404, json!({"error": "webhook_not_configured"}));
    match (path.get(2).copied(), path.len(), method) {
        (None, 2, &Method::GET) => Ok(reply(
            200,
            engine.db.read(|s| s.webhook_config(account, now_ms()))?,
        )),
        (None, 2, &Method::PUT) => {
            let payload: crate::webhooks::ConfigBody = body(api, request_body, deadline).await?;
            Ok(reply(
                200,
                engine
                    .db
                    .tx(|s| s.put_webhook(account, &payload, options, now_ms()))?,
            ))
        }
        (None, 2, &Method::DELETE) => {
            if engine.db.tx(|s| s.delete_webhook(account))? {
                Ok(reply(200, json!({"ok": true})))
            } else {
                Ok(not_configured())
            }
        }
        (Some("rotate"), 3, &Method::POST) => {
            let payload: RotateBody = body(api, request_body, deadline).await?;
            match engine.db.tx(|s| {
                s.rotate_webhook(
                    account,
                    payload.keep_previous_ms,
                    payload.force,
                    options,
                    now_ms(),
                )
            })? {
                Some(config) => Ok(reply(200, config)),
                None => Ok(not_configured()),
            }
        }
        (Some("test"), 3, &Method::POST) => {
            let queued = engine.db.tx(|s| {
                let message = "Test message from Zyrk hosted functions";
                let format = s.webhook_format(account)?;
                s.enqueue_webhook(
                    account,
                    "test",
                    None,
                    None,
                    crate::webhooks::notice(format, message, json!({"message": message})),
                    options,
                    now_ms(),
                )
            })?;
            match queued {
                Some((id, seq)) => Ok(reply(202, json!({"id": id, "seq": seq}))),
                None => Ok(not_configured()),
            }
        }
        (Some("deliveries"), 3, &Method::GET) => {
            let mut limit = 50u32;
            for pair in query.split('&') {
                if let Some(value) = pair.strip_prefix("limit=") {
                    limit = value
                        .parse::<u32>()
                        .ok()
                        .filter(|n| (1..=100).contains(n))
                        .ok_or_else(|| invalid("limit", "expected 1 to 100"))?;
                }
            }
            Ok(reply(
                200,
                engine.db.read(|s| s.webhook_deliveries(account, limit))?,
            ))
        }
        _ => Ok(reply(404, json!({"error": "not_found"}))),
    }
}

async fn programs(
    api: &Api,
    account: &str,
    method: &Method,
    path: &[&str],
    request_body: Body,
    deadline: Instant,
) -> Result<Response> {
    let engine = &api.engine;
    if path.len() == 2 && method == Method::GET {
        let list: Vec<Value> = engine
            .db
            .read(|s| s.programs(Some(account)))?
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
        let payload: DeployBody = body(api, request_body, deadline).await?;
        // Bounded so that a stuck deployment frees its connection. Its commit
        // is one synchronous transaction at the end: an abandoned deployment
        // is either fully applied or not at all.
        let deploy_limit = Duration::from_millis(engine.options.deploy_ms);
        let deployed = tokio::time::timeout(
            deploy_limit,
            engine.deploy(account, program, &payload.code, payload.force),
        )
        .await
        .map_err(|_| Error::Fault(fault(Kind::Infrastructure, "deployment_timeout")))??;
        return Ok(reply(200, deployed));
    }
    if path.len() == 3 && method == Method::DELETE {
        return Ok(match engine.delete_program(account, program).await? {
            Some(removed) => reply(200, removed),
            None => reply(404, json!({"error": "program_not_found"})),
        });
    }
    if engine.db.read(|s| s.program(account, program))?.is_none() {
        return Ok(reply(404, json!({"error": "program_not_found"})));
    }
    match (path.get(3).copied(), path.len(), method) {
        (None, 3, &Method::GET) => {
            let detail = engine.db.read(|s| {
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
            let payload: InvokeBody = body(api, request_body, deadline).await?;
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
        (Some("replay" | "replays"), 4, &Method::POST) => {
            let payload: Value = body(api, request_body, deadline).await?;
            let record = crate::replay::start(engine, account, program, payload)?;
            Ok(reply(202, record))
        }
        (Some("replays"), 4, &Method::GET) => {
            let list = engine.db.read(|s| s.replays(account, Some(program), 100))?;
            Ok(reply(200, Value::Array(list)))
        }
        (Some("executions"), 4, &Method::GET) => {
            let jobs: Vec<Value> = engine
                .db
                .read(|s| s.jobs(Some(account), Some(program), 100))?
                .iter()
                .map(|j| j.summary())
                .collect();
            Ok(reply(200, Value::Array(jobs)))
        }
        (Some("pause"), 4, &Method::POST) => {
            let payload: PauseBody = body(api, request_body, deadline).await?;
            // Patches only `paused`: a concurrent deploy or state write is kept.
            if !engine.set_paused(account, program, payload.paused)? {
                return Ok(reply(404, json!({"error": "program_not_found"})));
            }
            Ok(reply(200, json!({"paused": payload.paused})))
        }
        _ => Ok(reply(404, json!({"error": "not_found"}))),
    }
}

/// A connection whose writes may not stall: when the peer accepts no byte
/// for `limit` while a response is being written, the write fails and the
/// connection closes.
pub struct StallGuard<S> {
    inner: S,
    limit: Duration,
    stalled: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
}

impl<S> StallGuard<S> {
    pub fn new(inner: S, limit: Duration) -> Self {
        Self {
            inner,
            limit,
            stalled: None,
        }
    }

    /// `Pending` from the peer: armed (once) and polled, so that the task
    /// wakes when the limit passes.
    fn stall(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        use std::future::Future as _;
        let limit = self.limit;
        let sleep = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        match sleep.as_mut().poll(cx) {
            std::task::Poll::Ready(()) => std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the peer stopped reading",
            ))),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for StallGuard<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for StallGuard<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        use std::task::Poll;
        match std::pin::Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(result) => {
                self.stalled = None;
                Poll::Ready(result)
            }
            Poll::Pending => self.stall(cx).map(|r| r.map(|()| 0)),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::task::Poll;
        match std::pin::Pin::new(&mut self.inner).poll_flush(cx) {
            Poll::Ready(result) => {
                self.stalled = None;
                Poll::Ready(result)
            }
            Poll::Pending => self.stall(cx),
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Serves `app` on `listener` with `limits` until `shutdown` resolves, then
/// lets requests in flight finish for at most `limits.shutdown_grace`.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    limits: HttpLimits,
    shutdown: impl Future<Output = ()>,
) {
    serve_monitored(listener, app, limits, shutdown, None).await
}

/// [`serve`], recording refused connections and accept errors as incidents.
pub async fn serve_monitored(
    listener: TcpListener,
    app: Router,
    limits: HttpLimits,
    shutdown: impl Future<Output = ()>,
    monitor: Option<Arc<crate::monitor::Monitor>>,
) {
    let incident = |event: &str, fields: &[(&str, &str)]| match &monitor {
        Some(monitor) => monitor.incident(event, None, fields),
        None => log_event(event, fields),
    };
    use hyper_util::rt::{TokioIo, TokioTimer};
    use hyper_util::server::graceful::GracefulShutdown;
    use hyper_util::service::TowerToHyperService;

    let permits = Arc::new(Semaphore::new(limits.max_connections));
    let graceful = GracefulShutdown::new();
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_timeout);
    let mut refused = 0u64;
    let mut refused_logged: Option<Instant> = None;
    tokio::pin!(shutdown);
    loop {
        let stream = tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    // Out of descriptors and the like: retry shortly.
                    incident("accept_failed", &[("message", &error.to_string())]);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            // As `server.maxConnections`: closed at once, never queued.
            drop(stream);
            refused += 1;
            if refused_logged.is_none_or(|at| at.elapsed() >= Duration::from_secs(10)) {
                incident(
                    "connection_refused",
                    &[
                        ("message", "too many connections"),
                        ("max", &limits.max_connections.to_string()),
                        ("refused", &refused.to_string()),
                    ],
                );
                refused_logged = Some(Instant::now());
            }
            continue;
        };
        let _ = stream.set_nodelay(true);
        let stream = StallGuard::new(stream, limits.send_stall);
        let connection =
            builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(app.clone()));
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            let _ = connection.await;
            drop(permit);
        });
    }
    drop(listener);
    tokio::select! {
        _ = graceful.shutdown() => {}
        _ = tokio::time::sleep(limits.shutdown_grace) => {
            log_event(
                "shutdown_grace_elapsed",
                &[("message", "requests still in flight were dropped")],
            );
        }
    }
}
