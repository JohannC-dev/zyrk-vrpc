//! API HTTP privée (Phoenix et superviseur des fonctions), contrat versionné `/internal/v1`.
//!
//! Authentification par jeton partagé `Authorization: Bearer <INTERNAL_TOKEN>`
//! (comparaison en temps constant). Écoute locale par défaut. Aucune donnée
//! de compte ni de clé client n'est connue ici.
use super::query::{self, ApiError, Params};
use super::{
    journal::{Filter, Stream},
    open::OpenHours,
    query::now_ms,
};
use crate::thp2::Store;
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    io::Read,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tiny_http::{Header, Method, Request, Response, Server};

pub const CONTRACT_VERSION: u32 = 3;
/// Contract 1 required canonical RPC proofs and is intentionally not advertised.
pub const CONTRACT_COMPATIBLE: &[u32] = &[2, 3];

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
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (pct_decode(k), pct_decode(v))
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
    // `market` of trade items (pool state, fees, signer: ~500 bytes each) is
    // opt-in: `market=true`. Pool events always carry theirs.
    let with_market = match p.get("market").map(String::as_str) {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => {
            return (
                400,
                json!({"error": "invalid_parameter", "detail": {"parameter": "market"}}),
            );
        }
    };
    let trade_items = matches!(
        seg.as_slice(),
        ["internal", "v1", "tokens", _, "operations"]
            | ["internal", "v1", "wallets", _, "buys" | "operations"]
            | ["internal", "v1", "events"]
    );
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
        ["internal", "v1", "tokens", mint, "info"] => {
            query::token_info_live(store, &cfg.open, mint)
        }
        ["internal", "v1", "tokens", mint, "transfers"] => {
            query::token_transfers(store, &cfg.open, &cfg.thp2_path, mint, p)
        }
        ["internal", "v1", "replay", "events"] => super::replay::events(store, p),
        ["internal", "v1", "replay", "price-signals"] => super::replay::price_signals(store, p),
        ["internal", "v1", "wallets", w, "buys"] => query::wallet_buys_live(store, &cfg.open, w, p),
        ["internal", "v1", "wallets", w, "operations"] => {
            query::wallet_operations_live(store, &cfg.open, w, p)
        }
        ["internal", "v1", "volume", "search"] => query::volume_search_live(store, &cfg.open, p),
        ["internal", "v1", "quotes", mint] => return quotes_route(cfg, mint, p),
        ["internal", "v1", "price-signals", "events"] => {
            let (status, body) = readiness(cfg, draining);
            if status != 200 {
                return (503, json!({"error":"publisher_unavailable","detail":body}));
            }
            let after = p.get("after_seq").map_or(Ok(0), |v| v.parse::<i64>());
            let limit = p.get("limit").map_or(Ok(1000), |v| v.parse::<usize>());
            // `rule_ids=1,2`: report only these rule statuses (hosted subscriptions).
            let only = p.get("rule_ids").map(|v| {
                v.split(',')
                    .map(|id| id.parse::<u64>())
                    .collect::<Result<Vec<_>, _>>()
            });
            match (after, limit, only.transpose()) {
                (Ok(after), Ok(limit), Ok(only))
                    if after >= 0
                        && (1..=5000).contains(&limit)
                        && only.as_ref().is_none_or(|o| o.len() <= 64) =>
                {
                    let prices = cfg.stream.lock().unwrap().prices.clone();
                    prices.events(after, limit, now_ms(), only)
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
            // Without `type`: trades only, the shape every contract-2 reader decodes.
            let filter = match p.get("type").map(String::as_str) {
                None | Some("trade") => Ok(None),
                Some("poolEvent") => Ok(Some(Filter::Pool)),
                Some("all") => Ok(Some(Filter::All)),
                Some(_) => Err(query::api_err(
                    400,
                    "invalid_parameter",
                    json!({"parameter": "type"}),
                )),
            };
            filter.and_then(|filter| {
                parse("after_seq", 0).and_then(|after| {
                    parse("limit", 1000).and_then(|lim| {
                        if after < 0 || !(1..=5000).contains(&lim) {
                            return Err(query::api_err(400, "invalid_parameter", json!({})));
                        }
                        Ok(cfg
                            .stream
                            .lock()
                            .unwrap()
                            .page(after, lim as usize, now_ms(), filter))
                    })
                })
            })
        }
        _ => return (404, json!({"error": "not_found"})),
    };
    match r {
        Ok(mut v) => {
            if trade_items && !with_market {
                strip_trade_market(&mut v);
            }
            (200, v)
        }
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

/// Removes `market` from the trade items of a page (`items`, or `events` of the
/// publication feed); pool events (`type`) keep it.
fn strip_trade_market(v: &mut Value) {
    for key in ["items", "events"] {
        if let Some(items) = v.get_mut(key).and_then(Value::as_array_mut) {
            for item in items {
                if let Some(o) = item.as_object_mut()
                    && !o.contains_key("type")
                {
                    o.remove("market");
                }
            }
        }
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

pub(crate) fn is_valid_mint(s: &str) -> bool {
    (32..=44).contains(&s.len()) && bs58::decode(s).into_vec().is_ok_and(|b| b.len() == 32)
}

fn quotes_route(cfg: &HttpConfig, mint: &str, p: &Params) -> (u16, Value) {
    if !is_valid_mint(mint) {
        return (
            400,
            json!({"error":"invalid_parameter","detail":{"parameter":"mint","message":"mint must be a valid 32-byte base58 address"}}),
        );
    }
    let since = match p.get("since_ms").and_then(|v| v.parse::<i64>().ok()) {
        Some(s) if s >= 0 => s,
        _ => {
            return (
                400,
                json!({"error":"invalid_parameter","detail":{"parameter":"since_ms","message":"since_ms integer >= 0 is required"}}),
            );
        }
    };
    let until = match p.get("until_ms").and_then(|v| v.parse::<i64>().ok()) {
        Some(u) if u >= since => u,
        _ => {
            return (
                400,
                json!({"error":"invalid_parameter","detail":{"parameter":"until_ms","message":"until_ms integer >= since_ms is required"}}),
            );
        }
    };
    let limit = match p.get("limit") {
        None => 5_000usize,
        Some(v) => match v.parse::<usize>() {
            Ok(n) if (1..=crate::quotes::MAX_QUOTE_LIMIT).contains(&n) => n,
            _ => {
                return (
                    400,
                    json!({"error":"invalid_parameter","detail":{"parameter":"limit","message":"limit must be an integer between 1 and 50000"}}),
                );
            }
        },
    };
    match crate::quotes::read_quotes(&cfg.thp2_path, mint, since, until, limit) {
        Ok(page) => (
            200,
            json!({
                "mint": mint,
                "sinceMs": since,
                "untilMs": until,
                "truncated": page.truncated,
                "items": page.items,
            }),
        ),
        Err(e) => {
            eprintln!("internal error on /internal/v1/quotes/{mint}: {e:#}");
            (500, json!({"error": "internal"}))
        }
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
        "streamLosses":stream.losses,"contract":CONTRACT_VERSION,
        "replay":super::replay::dir_status()}),
    )
}

/// Each request opens a fresh read-only THP2 snapshot, including repaired hours.
pub fn serve(
    addr: &str,
    cfg: HttpConfig,
    stop: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
) -> Result<()> {
    // Replay runs left by an earlier process (preparations run on their own
    // pool, never on these threads: see `replay`). A replay directory that
    // cannot be written is logged now, at deploy time, not on the first
    // replay request.
    let _ = super::replay::check_dir();
    super::replay::cleanup_stale();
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
                if let Some(mint) = path.strip_prefix("/internal/v1/quotes/")
                    && !mint.contains('/')
                {
                    let (status, mut body) = quotes_route(&cfg, mint, &parse_query(q));
                    if let Some(o) = body.as_object_mut() {
                        o.insert(
                            "serverMs".into(),
                            json!(t0.elapsed().as_secs_f64() * 1000.0),
                        );
                    }
                    respond(req, status, &body);
                    continue;
                }
                let mut store = if path == "/internal/v1/events" || path == "/internal/v1/price-signals/events" || path.starts_with("/health/") {
                    Store::open(&cfg.thp2_path)
                } else {
                    Store::snapshot(&cfg.thp2_path)
                };
                let (status, mut body) = match &mut store {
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

#[cfg(test)]
mod market_tests {
    use super::*;

    #[test]
    fn trade_items_drop_market_unless_asked_and_pool_events_keep_it() {
        let page = json!({"items": [
            {"id": "t", "market": {"tokenReserveRaw": "1"}},
            {"id": "p", "type": "poolEvent", "market": {"tokenReserveRaw": "2"}},
        ]});
        let mut v = page.clone();
        strip_trade_market(&mut v);
        assert!(v["items"][0].get("market").is_none());
        assert_eq!(v["items"][1]["market"]["tokenReserveRaw"], "2");
        assert_eq!(v["items"][0]["id"], "t");
    }

    #[test]
    fn quotes_route_validates_params_and_returns_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = HttpConfig {
            thp2_path: dir.path().to_path_buf(),
            stream: Arc::new(Mutex::new(Stream::new(0))),
            open: Arc::new(OpenHours::new()),
            token: "tok".into(),
            threads: 1,
            heartbeat_max_ms: 30_000,
        };
        let valid_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
        // Invalid mint -> 400
        let (st, _) = quotes_route(&cfg, "not-a-mint", &parse_query("since_ms=0&until_ms=1000"));
        assert_eq!(st, 400);
        // Negative since_ms -> 400
        let (st, _) = quotes_route(&cfg, valid_mint, &parse_query("since_ms=-1&until_ms=1000"));
        assert_eq!(st, 400);
        // since_ms > until_ms -> 400
        let (st, _) = quotes_route(
            &cfg,
            valid_mint,
            &parse_query("since_ms=2000&until_ms=1000"),
        );
        assert_eq!(st, 400);
        // Invalid limit (0, >50000, non-numeric) -> 400
        for bad in ["limit=0", "limit=50001", "limit=abc"] {
            let (st, _) = quotes_route(
                &cfg,
                valid_mint,
                &parse_query(&format!("since_ms=0&until_ms=1000&{bad}")),
            );
            assert_eq!(st, 400, "expected 400 for {bad}");
        }
        // Valid empty store -> 200 with truncated: false
        let (st, body) = quotes_route(
            &cfg,
            valid_mint,
            &parse_query("since_ms=0&until_ms=1000&limit=10"),
        );
        assert_eq!(st, 200);
        assert_eq!(body["truncated"], false);
        assert_eq!(body["items"].as_array().unwrap().len(), 0);
    }
}
