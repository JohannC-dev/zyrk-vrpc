//! API HTTP privée (Phoenix et superviseur des fonctions), contrat versionné `/internal/v1`.
//!
//! Authentification par jeton partagé `Authorization: Bearer <INTERNAL_TOKEN>`
//! (comparaison en temps constant). Écoute locale par défaut. Aucune donnée
//! de compte ni de clé client n'est connue ici.
use super::db::{SCHEMA_VERSION, now_ms, open_read};
use super::query::{self, ApiError, Params};
use anyhow::Result;
use rusqlite::OptionalExtension;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tiny_http::{Header, Method, Request, Response, Server};

pub const CONTRACT_VERSION: u32 = 1;
/// Versions de contrat servies simultanément (courante et précédente).
pub const CONTRACT_COMPATIBLE: &[u32] = &[1];
pub const FUNCTIONS_QUERY_STEPS: u64 = 5_000_000;

/// Bound work performed on behalf of hosted code, including scans returning few rows.
pub fn route_with_budget(
    db: &rusqlite::Connection,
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
    db.progress_handler(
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
    let result = route(db, cfg, draining, path, p);
    db.progress_handler(0, None::<fn() -> bool>);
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
    pub db_path: PathBuf,
    pub token: String,
    pub threads: usize,
    pub heartbeat_max_ms: i64,
    pub signal_max_lag_ms: i64,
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
    let _ = req.respond(
        Response::from_string(body.to_string())
            .with_status_code(status)
            .with_header(h)
            .with_header(v),
    );
}

/// Route une requête ; renvoie (statut, corps).
pub fn route(
    db: &rusqlite::Connection,
    cfg: &HttpConfig,
    draining: bool,
    path: &str,
    p: &Params,
) -> (u16, Value) {
    let seg: Vec<&str> = path.trim_matches('/').split('/').collect();
    let r: Result<Value> = match seg.as_slice() {
        ["health", "live"] => Ok(json!({"status": "alive"})),
        ["health", "ready"] => return readiness(db, cfg, draining),
        ["internal", "v1", "contract"] => Ok(
            json!({"contract": CONTRACT_VERSION, "compatible": CONTRACT_COMPATIBLE,
            "schema": SCHEMA_VERSION}),
        ),
        ["internal", "v1", "tokens", mint, "operations"] => query::token_operations(db, mint, p),
        ["internal", "v1", "tokens", mint, "totals"] => query::token_totals(db, mint, p),
        ["internal", "v1", "wallets", w, "buys"] => query::wallet_buys(db, w, p),
        ["internal", "v1", "wallets", w, "operations"] => query::wallet_operations(db, w, p),
        ["internal", "v1", "volume", "search"] => query::volume_search(db, p),
        ["internal", "v1", "events"] => {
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
                    query::events(db, after, lim, cfg.signal_max_lag_ms)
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
                    (503, json!({"error": "storage_busy"}))
                } else {
                    eprintln!("internal error on {path}: {msg}");
                    (500, json!({"error": "internal"}))
                }
            }
        },
    }
}

fn readiness(db: &rusqlite::Connection, cfg: &HttpConfig, draining: bool) -> (u16, Value) {
    let read = || -> Result<_> {
        let meta = |key: &str| -> Result<Option<String>> {
            Ok(db
                .query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0))
                .optional()?)
        };
        let number = |key| -> Result<Option<i64>> {
            meta(key)?
                .map(|v| v.parse().map_err(Into::into))
                .transpose()
        };
        Ok((
            number("writer_heartbeat_ms")?,
            number("verifier_last_ok_ms")?,
            meta("verifier_error")?,
            meta("writer_error")?,
            db.query_row(
                "SELECT COUNT(*) FROM operations WHERE finality=0",
                [],
                |r| r.get::<_, i64>(0),
            )?,
        ))
    };
    let (hb, ver_ok, ver_err, writer_error, pending) = match read() {
        Ok(values) => values,
        Err(e) => {
            eprintln!("readiness storage error: {e:#}");
            return (503, json!({"ready": false, "error": "storage_unavailable"}));
        }
    };
    let now = now_ms();
    let writer_ok = hb.is_some_and(|h| now - h <= cfg.heartbeat_max_ms);
    let ready = writer_ok && !draining && !writer_error.is_some_and(|s| !s.is_empty());
    let body = json!({
        "ready": ready, "draining": draining, "writerHeartbeatMs": hb, "writerFresh": writer_ok,
        "verifier": {"lastOkMs": ver_ok, "error": ver_err.is_some_and(|s| !s.is_empty()),
                     "publishing": ver_ok.is_some_and(|t| now - t <= cfg.heartbeat_max_ms * 4)},
        "pendingFinality": pending, "contract": CONTRACT_VERSION,
    });
    (if ready { 200 } else { 503 }, body)
}

/// Sert jusqu'à `stop`. Chaque fil a sa propre connexion lecture seule (WAL).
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
            let mut db = None;
            while !stop.load(Ordering::Relaxed) {
                let req = match server.recv_timeout(Duration::from_millis(500)) {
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
                if *req.method() != Method::Get {
                    respond(req, 405, &json!({"error": "method_not_allowed"}));
                    continue;
                }
                if db.is_none() {
                    db = open_read(&cfg.db_path).ok();
                }
                let functions_query = req
                    .headers()
                    .iter()
                    .any(|h| h.field.equiv("X-Functions-Query") && h.value.as_str() == "1");
                let (status, mut body) = match &db {
                    Some(c) if functions_query => route_with_budget(
                        c,
                        &cfg,
                        draining.load(Ordering::Relaxed),
                        path,
                        &parse_query(q),
                        FUNCTIONS_QUERY_STEPS,
                    ),
                    Some(c) => route(
                        c,
                        &cfg,
                        draining.load(Ordering::Relaxed),
                        path,
                        &parse_query(q),
                    ),
                    None => (503, json!({"error": "storage_unavailable"})),
                };
                if status == 503 {
                    db = None; // réouverture au prochain appel
                }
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
