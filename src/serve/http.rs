//! API HTTP privée (Phoenix et superviseur des fonctions), contrat versionné `/internal/v1`.
//!
//! Authentification par jeton partagé `Authorization: Bearer <INTERNAL_TOKEN>`
//! (comparaison en temps constant). Écoute locale par défaut. Aucune donnée
//! de compte ni de clé client n'est connue ici.
use super::query::{self, ApiError, Params};
use super::{journal::Stream, open::OpenHours, query::now_ms};
use crate::thp2::Store;
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    io::Read,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tiny_http::{Header, Method, Request, Response, Server};

pub const CONTRACT_VERSION: u32 = 3;
/// Contract 1 required canonical RPC proofs and is intentionally not advertised.
pub const CONTRACT_COMPATIBLE: &[u32] = &[2, 3];
pub const FUNCTIONS_QUERY_STEPS: u64 = 5_000_000;

/// Bound work performed on behalf of hosted code, including scans returning few rows.
pub fn route_with_budget(
    store: &mut Store,
    cfg: &HttpConfig,
    draining: bool,
    path: &str,
    p: &Params,
    step_budget: u64,
) -> (u16, Value) {
    let steps = Arc::new(AtomicU64::new(0));
    let interrupted = Arc::new(AtomicBool::new(false));
    let counter = steps.clone();
    let stopped = interrupted.clone();
    let start = Instant::now();
    store.db.progress_handler(
        1000,
        Some(move || {
            let count = counter.fetch_add(1000, Ordering::Relaxed) + 1000;
            let exceeded = count >= step_budget || start.elapsed() >= Duration::from_secs(5);
            if exceeded {
                stopped.store(true, Ordering::Relaxed);
            }
            exceeded
        }),
    );
    let result = route(store, cfg, draining, path, p);
    store.db.progress_handler(0, None::<fn() -> bool>);
    let (status, mut body) = if interrupted.load(Ordering::Relaxed) {
        (
            429,
            json!({"error": "query_work_limit", "detail": "Narrow the time window or use indexed token/wallet queries"}),
        )
    } else {
        result
    };
    if let Some(object) = body.as_object_mut() {
        object.insert(
            "queryCost".into(),
            json!({"sqliteSteps": steps.load(Ordering::Relaxed)}),
        );
    }
    (status, body)
}

pub struct HttpConfig {
    pub thp2_path: PathBuf,
    pub stream: Arc<Mutex<Stream>>,
    /// Unsealed live hours served by the history routes.
    pub open: Arc<OpenHours>,
    pub token: String,
    pub threads: usize,
    pub heartbeat_max_ms: i64,
}

fn eq_ct(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |x, (p, q)| x | (p ^ q)) == 0
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                match u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
                {
                    Ok(v) => {
                        out.push(v);
                        i += 3;
                        continue;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            b'+' => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn parse_query(q: &str) -> Params {
    q.split('&')
        .filter(|s| !s.is_empty())
        .filter_map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            Some((pct_decode(k), pct_decode(v)))
        })
        .collect()
}

fn respond(req: Request, status: u16, body: &Value) {
    let h = Header::from_bytes("Content-Type", "application/json").unwrap();
    let v = Header::from_bytes("X-Contract-Version", CONTRACT_VERSION.to_string()).unwrap();
    let mut response = Response::from_string(body.to_string())
        .with_status_code(status)
        .with_header(h)
        .with_header(v);
    if status == 503 {
        let retry = body["detail"]["retryAfterSeconds"].as_u64().unwrap_or(5);
        response.add_header(Header::from_bytes("Retry-After", retry.to_string()).unwrap());
        response.add_header(Header::from_bytes("Cache-Control", "no-store").unwrap());
    }
    let _ = req.respond(response);
}

/// Route une requête ; renvoie (statut, corps).
pub fn route(
    store: &mut Store,
    cfg: &HttpConfig,
    draining: bool,
    path: &str,
    p: &Params,
) -> (u16, Value) {
    let seg: Vec<&str> = path.trim_matches('/').split('/').collect();
    let r: Result<Value> = match seg.as_slice() {
        ["health", "live"] => Ok(json!({"status": "alive"})),
        ["health", "ready"] => return readiness(cfg, draining),
        ["internal", "v1", "contract"] => Ok(
            json!({"contract": CONTRACT_VERSION, "compatible": CONTRACT_COMPATIBLE,
            "storage": "THP2", "order": "provider_hour_line_operation"}),
        ),
        ["internal", "v1", "tokens", mint, "operations"] => {
            query::token_operations_live(store, &cfg.open, mint, p)
        }
        ["internal", "v1", "tokens", mint, "totals"] => {
            query::token_totals_live(store, &cfg.open, mint, p)
        }
        ["internal", "v1", "wallets", w, "buys"] => query::wallet_buys_live(store, &cfg.open, w, p),
        ["internal", "v1", "wallets", w, "operations"] => {
            query::wallet_operations_live(store, &cfg.open, w, p)
        }
        ["internal", "v1", "volume", "search"] => query::volume_search_live(store, &cfg.open, p),
        ["internal", "v1", "price-signals", "events"] => {
            let (status, body) = readiness(cfg, draining);
            if status != 200 {
                return (503, json!({"error":"publisher_unavailable","detail":body}));
            }
            let after = p.get("after_seq").map_or(Ok(0), |v| v.parse::<i64>());
            let limit = p.get("limit").map_or(Ok(1000), |v| v.parse::<usize>());
            match (after, limit) {
                (Ok(after), Ok(limit)) if after >= 0 && (1..=5000).contains(&limit) => {
                    let prices = cfg.stream.lock().unwrap().prices.clone();
                    prices.events(after, limit, now_ms())
                }
                _ => Err(query::api_err(400, "invalid_parameter", json!({}))),
            }
        }
        ["internal", "v1", "events"] => {
            let (status, body) = readiness(cfg, draining);
            if status != 200 {
                return (503, json!({"error":"publisher_unavailable", "detail":body}));
            }
            let parse = |key: &str, default: i64| -> Result<i64> {
                p.get(key)
                    .map(|v| {
                        v.parse().map_err(|_| {
                            query::api_err(400, "invalid_parameter", json!({"parameter": key}))
                        })
                    })
                    .unwrap_or(Ok(default))
            };
            parse("after_seq", 0).and_then(|after| {
                parse("limit", 1000).and_then(|lim| {
                    if after < 0 || !(1..=5000).contains(&lim) {
                        return Err(query::api_err(400, "invalid_parameter", json!({})));
                    }
                    Ok(cfg
                        .stream
                        .lock()
                        .unwrap()
                        .events(after, lim as usize, now_ms()))
                })
            })
        }
        _ => return (404, json!({"error": "not_found"})),
    };
    match r {
        Ok(v) => (200, v),
        Err(e) => match e.downcast_ref::<ApiError>() {
            Some(a) => (a.status, json!({"error": a.code, "detail": a.detail})),
            None => {
                let msg = format!("{e:#}");
                // SQLITE_BUSY ou base en cours de remplacement : indisponibilité transitoire.
                let busy = e.chain().any(|cause| matches!(cause.downcast_ref::<rusqlite::Error>(), Some(rusqlite::Error::SqliteFailure(code, _)) if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)));
                if busy {
                    (
                        503,
                        json!({"error": "storage_busy", "detail":{"message":"History is being updated. Please retry shortly.","retryAfterSeconds":5}}),
                    )
                } else {
                    eprintln!("internal error on {path}: {msg}");
                    (500, json!({"error": "internal"}))
                }
            }
        },
    }
}

/// Authenticated HTTP mutations are kept separate from hosted read-only query routing.
pub fn price_control(
    cfg: &HttpConfig,
    method: &Method,
    path: &str,
    body: &[u8],
    now: i64,
) -> (u16, Value) {
    let seg: Vec<_> = path.trim_matches('/').split('/').collect();
    let ["internal", "v1", "price-signals", "leases", lease] = seg.as_slice() else {
        return (404, json!({"error":"not_found"}));
    };
    if body.len() > 131072 {
        return (413, json!({"error":"body_too_large"}));
    }
    let prices = cfg.stream.lock().unwrap().prices.clone();
    let invalid = || query::api_err(400, "invalid_price_batch", json!({}));
    let result = match (method, *lease) {
        (Method::Post, "batch") => (|| {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Entry {
                id: String,
                rule: super::price_signals::RuleSpec,
            }
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Batch {
                leases: Vec<Entry>,
            }
            let batch: Batch = serde_json::from_slice(body).map_err(|_| invalid())?;
            if batch.leases.is_empty() || batch.leases.len() > 256 {
                return Err(invalid());
            }
            prices.upsert_many(
                batch.leases.into_iter().map(|e| (e.id, e.rule)).collect(),
                now,
            )
        })(),
        (Method::Post, "release") => (|| {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Batch {
                ids: Vec<String>,
            }
            let batch: Batch = serde_json::from_slice(body).map_err(|_| invalid())?;
            if batch.ids.is_empty()
                || batch.ids.len() > 256
                || batch.ids.iter().any(|id| id.len() > 96)
            {
                return Err(invalid());
            }
            prices.release_many(batch.ids, now)
        })(),
        (Method::Put, _) => serde_json::from_slice::<super::price_signals::RuleSpec>(body)
            .map_err(|_| query::api_err(400, "invalid_price_rule", json!({})))
            .and_then(|spec| prices.upsert(lease, spec, now)),
        (Method::Delete, _) => prices.release(lease, now),
        _ => return (405, json!({"error":"method_not_allowed"})),
    };
    api_response(result)
}
fn api_response(result: Result<Value>) -> (u16, Value) {
    match result {
        Ok(v) => (200, v),
        Err(e) => match e.downcast_ref::<ApiError>() {
            Some(a) => (a.status, json!({"error":a.code,"detail":a.detail})),
            None => (500, json!({"error":"internal"})),
        },
    }
}

fn readiness(cfg: &HttpConfig, draining: bool) -> (u16, Value) {
    let stream = cfg.stream.lock().unwrap();
    let rx = std::fs::read_to_string(cfg.thp2_path.join("live/last_rx"))
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok());
    let now = now_ms();
    let fresh = rx.is_some_and(|t| t <= now && now - t <= cfg.heartbeat_max_ms);
    let publisher = now - stream.heartbeat <= cfg.heartbeat_max_ms && stream.error.is_none();
    let ready = fresh && publisher && !draining;
    (
        if ready { 200 } else { 503 },
        json!({"ready":ready,"draining":draining,"collectorReceivedMs":rx,
        "collectorFresh":fresh,"publisherFresh":publisher,"publisherError":stream.error,
        "streamLosses":stream.losses,"contract":CONTRACT_VERSION}),
    )
}

/// Each request opens a fresh read-only THP2 snapshot, including repaired hours.
pub fn serve(
    addr: &str,
    cfg: HttpConfig,
    stop: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
) -> Result<()> {
    let server = Arc::new(Server::http(addr).map_err(|e| anyhow::anyhow!("bind {addr}: {e}"))?);
    eprintln!(
        "{}",
        json!({"listening": addr, "contract": CONTRACT_VERSION})
    );
    let cfg = Arc::new(cfg);
    let mut hs = Vec::new();
    for _ in 0..cfg.threads.max(1) {
        let (server, cfg, stop, draining) =
            (server.clone(), cfg.clone(), stop.clone(), draining.clone());
        hs.push(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let mut req = match server.recv_timeout(Duration::from_millis(500)) {
                    Ok(Some(r)) => r,
                    Ok(None) => continue,
                    Err(_) => break,
                };
                let t0 = Instant::now();
                let url = req.url().to_owned();
                let (path, q) = url.split_once('?').unwrap_or((&url, ""));
                let public_health = path.starts_with("/health/");
                if !public_health {
                    let auth = req
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv("Authorization"))
                        .map(|h| h.value.as_str().to_owned())
                        .unwrap_or_default();
                    let ok = auth
                        .strip_prefix("Bearer ")
                        .is_some_and(|t| eq_ct(t.as_bytes(), cfg.token.as_bytes()));
                    if !ok {
                        respond(req, 401, &json!({"error": "unauthorized"}));
                        continue;
                    }
                }
                if path.starts_with("/internal/v1/price-signals/leases/") {
                    if req.headers().iter().any(|h| h.field.equiv("X-Functions-Query")) {
                        respond(req,403,&json!({"error":"read_only_contract"})); continue;
                    }
                    let mut body=Vec::new();
                    if req.as_reader().take(131073).read_to_end(&mut body).is_err() {
                        respond(req,400,&json!({"error":"invalid_body"})); continue;
                    }
                    let (status,body)=price_control(&cfg,req.method(),path,&body,now_ms());
                    respond(req,status,&body); continue;
                }
                if *req.method() != Method::Get {
                    respond(req, 405, &json!({"error": "method_not_allowed"}));
                    continue;
                }
                if path == "/health/live" {
                    respond(req, 200, &json!({"status":"alive"}));
                    continue;
                }
                let mut store = if path == "/internal/v1/events" || path == "/internal/v1/price-signals/events" || path.starts_with("/health/") {
                    Store::open(&cfg.thp2_path)
                } else {
                    Store::snapshot(&cfg.thp2_path)
                };
                let functions_query = req
                    .headers()
                    .iter()
                    .any(|h| h.field.equiv("X-Functions-Query") && h.value.as_str() == "1");
                let (status, mut body) = match &mut store {
                    Ok(c) if functions_query => route_with_budget(
                        c,
                        &cfg,
                        draining.load(Ordering::Relaxed),
                        path,
                        &parse_query(q),
                        FUNCTIONS_QUERY_STEPS,
                    ),
                    Ok(c) => route(
                        c,
                        &cfg,
                        draining.load(Ordering::Relaxed),
                        path,
                        &parse_query(q),
                    ),
                    Err(_) => (503, json!({"error": "storage_unavailable", "detail":{"message":"History is temporarily unavailable while the service initializes or recovers. Please retry shortly.","retryAfterSeconds":5}})),
                };
                if let Some(o) = body.as_object_mut() {
                    o.insert(
                        "serverMs".into(),
                        json!(t0.elapsed().as_secs_f64() * 1000.0),
                    );
                }
                respond(req, status, &body);
            }
        }));
    }
    for h in hs {
        let _ = h.join();
    }
    Ok(())
}
