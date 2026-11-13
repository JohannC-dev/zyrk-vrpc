//! `GET /v1/history/{token|wallet}/{key}`: history exported for local runs
//! (`zyrk export`), one hour per request, read as the sandbox reads it
//! (`history_columns::export`).
//!
//! Guards, all tunable ([`ExportLimits::from_env`]):
//! - a daily budget per account, in raw bytes sent and in read time
//!   (`export_budget_exhausted`, 429, retry at the next UTC midnight),
//!   counted in the account's measurements (`exportBytes`, `exportReadMs`,
//!   `exportRequests`);
//! - one read at a time per account and a few for every account
//!   (`export_busy`, 429): a read runs on a blocking thread, which holds its
//!   slot until the read really ends, even after the HTTP answer gave up;
//! - each read scans at most `max_hours` hours and stops between hours at
//!   its deadline, answering a cursor (`resumeAfterHour`): a slow read never
//!   outlives its request by more than one hour of work;
//! - one exported hour holds at most `max_bytes` raw bytes
//!   (`export_too_large`, 413).
//!
//! `GET /v1/totals/{mint}`, `/v1/info/{mint}` and `/v1/volume/search`
//! ([`DataCall`]) answer what `ctx.data.tokenTotals`, `tokenInfo` and one
//! page of `volumeSearch` return in the sandbox, as JSON, for the same local
//! runs: same reader, same guards (budget counted in JSON bytes).
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::engine::Engine;
use crate::model::now_ms;
use crate::storage_http::percent_decode;
use funrun_proto::columns::HistoryReader;
use history_columns::ColumnsReader;
use history_columns::export::{self, ExportBounds};

const MIB: u64 = 1024 * 1024;
const DAY_MS: i64 = 86_400_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExportLimits {
    /// Raw bytes exported per account and UTC day (`FUNRUN_EXPORT_DAILY_MB`).
    pub daily_bytes: u64,
    /// Read time per account and UTC day (`FUNRUN_EXPORT_DAILY_READ_S`).
    pub daily_read_ms: u64,
    /// Reads in progress for every account (`FUNRUN_EXPORT_GLOBAL`).
    pub global: usize,
    /// Hours scanned by one request (`FUNRUN_EXPORT_MAX_HOURS`).
    pub max_hours: u32,
    /// Raw bytes of one exported hour (`FUNRUN_EXPORT_MAX_MB`).
    pub max_bytes: u64,
    /// A read stops between hours after this long (`FUNRUN_EXPORT_READ_MS`),
    /// under the 15 s request timeout of the server.
    pub read_ms: u64,
    /// `POST /v1/compute` calls in progress for every account
    /// (`FUNRUN_EXPORT_COMPUTE_GLOBAL`): each may hold
    /// `funrun_proto::compute::COMPUTE_MEMORY_BYTES` and its worker threads
    /// in the orchestrator's own process.
    pub compute_global: usize,
}

impl Default for ExportLimits {
    fn default() -> Self {
        ExportLimits {
            daily_bytes: 4096 * MIB,
            daily_read_ms: 30 * 60_000,
            global: 4,
            max_hours: 48,
            max_bytes: 64 * MIB,
            read_ms: 8_000,
            compute_global: 1,
        }
    }
}

impl ExportLimits {
    pub fn from_env() -> ExportLimits {
        let d = ExportLimits::default();
        let get = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(default)
        };
        ExportLimits {
            daily_bytes: get("FUNRUN_EXPORT_DAILY_MB", d.daily_bytes / MIB) * MIB,
            daily_read_ms: get("FUNRUN_EXPORT_DAILY_READ_S", d.daily_read_ms / 1000) * 1000,
            global: get("FUNRUN_EXPORT_GLOBAL", d.global as u64).max(1) as usize,
            max_hours: get("FUNRUN_EXPORT_MAX_HOURS", d.max_hours as u64).clamp(1, 744) as u32,
            max_bytes: get("FUNRUN_EXPORT_MAX_MB", d.max_bytes / MIB).max(1) * MIB,
            read_ms: get("FUNRUN_EXPORT_READ_MS", d.read_ms).clamp(100, 14_000),
            compute_global: get("FUNRUN_EXPORT_COMPUTE_GLOBAL", d.compute_global as u64)
                .clamp(1, 16) as usize,
        }
    }
}

/// Logged at start when the export's reader has no open-hours index
/// (`FUNRUN_LIVE_INDEX_DIR` unset): sandboxes then index the open hours
/// themselves, while exports and the JSON routes answer without them.
pub const WITHOUT_OPEN_HOURS: &str = "FUNRUN_LIVE_INDEX_DIR unset: history exports and the totals, info and volume search routes for local runs exclude the open hours, which functions read: their answers differ from a function's while an hour is open";

/// The open hours the export's reader sees: those of the shared index
/// (`FUNRUN_LIVE_INDEX_DIR`, the sandboxes' own), or none, then with the
/// line to log ([`WITHOUT_OPEN_HOURS`]).
pub fn reader_live(
    index: Option<std::path::PathBuf>,
) -> (history_columns::Live, Option<&'static str>) {
    match index {
        Some(dir) => (history_columns::Live::Snapshot(dir), None),
        None => (history_columns::Live::Off, Some(WITHOUT_OPEN_HOURS)),
    }
}

/// The reader and the reads in progress.
pub struct HistoryExport {
    reader: Arc<ColumnsReader>,
    pub limits: ExportLimits,
    busy: Mutex<HashSet<String>>,
    /// `POST /v1/compute` calls in progress ([`ExportLimits::compute_global`]).
    computing: Arc<std::sync::atomic::AtomicUsize>,
}

/// A `POST /v1/compute` call's place, released when its work ends.
struct ComputeSlot(Arc<std::sync::atomic::AtomicUsize>);
impl Drop for ComputeSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A read's place, released when the read ends (on its blocking thread).
pub struct Slot {
    export: Arc<HistoryExport>,
    account: String,
}
impl Drop for Slot {
    fn drop(&mut self) {
        self.export.busy.lock().unwrap().remove(&self.account);
    }
}

fn reply(status: u16, body: Value) -> Response {
    let mut response = (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        body.to_string(),
    )
        .into_response();
    let h = response.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn error(status: u16, kind: &str, code: &str, message: &str, retry_ms: Option<i64>) -> Response {
    reply(
        status,
        json!({"error": {"kind": kind, "code": code, "message": message}, "retryAfterMs": retry_ms}),
    )
}

impl HistoryExport {
    pub fn new(reader: Arc<ColumnsReader>, limits: ExportLimits) -> Arc<HistoryExport> {
        Arc::new(HistoryExport {
            reader,
            limits,
            busy: Mutex::new(HashSet::new()),
            computing: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
    }

    /// One slot for `account`, if it has none and the server has one left.
    pub fn try_slot(self: &Arc<Self>, account: &str) -> Option<Slot> {
        let mut busy = self.busy.lock().unwrap();
        if busy.contains(account) || busy.len() >= self.limits.global {
            return None;
        }
        busy.insert(account.to_string());
        Some(Slot {
            export: self.clone(),
            account: account.to_string(),
        })
    }

    /// Today's usage and a slot, or the refusal: the daily budget
    /// (`export_budget_exhausted`) or another read in progress (`export_busy`).
    fn admit(
        self: &Arc<Self>,
        engine: &Engine,
        account: &str,
    ) -> Result<(i64, ExportUsage, Slot), Box<Response>> {
        let now = now_ms();
        let midnight = (now.div_euclid(DAY_MS) + 1) * DAY_MS;
        let used = match engine.db.read(|s| s.export_today(account, now)) {
            Ok(u) => u,
            Err(_) => {
                return Err(Box::new(error(
                    503,
                    "infrastructure",
                    "history_unavailable",
                    "Export usage unavailable",
                    Some(5000),
                )));
            }
        };
        let l = self.limits;
        if used.bytes >= l.daily_bytes || used.read_ms >= l.daily_read_ms as f64 {
            return Err(Box::new(error(
                429,
                "limit",
                "export_budget_exhausted",
                &format!(
                    "This account exported its daily budget ({} MiB, {} s of reads): the export resumes after 00:00 UTC",
                    l.daily_bytes / MIB,
                    l.daily_read_ms / 1000
                ),
                Some(midnight - now),
            )));
        }
        let Some(slot) = self.try_slot(account) else {
            return Err(Box::new(error(
                429,
                "limit",
                "export_busy",
                "One export read at a time per account (and a few for the whole server): retry shortly",
                Some(1000),
            )));
        };
        Ok((now, used, slot))
    }

    /// One [`DataCall`], answered as the sandbox's natives answer it: the
    /// same `HistoryReader` call on a reader opened like the sandbox's (same
    /// THP2 directory, same open-hours index), its JSON sent as the text the
    /// sandbox hands to V8, its errors with the same codes, messages and
    /// `retryAfterMs`. The arguments are not checked here: the reader checks
    /// them for both (window, limit, cursor, amounts), and bounds the work of
    /// one call (`query_work_limit`), as in the sandbox. Guarded like an
    /// exported hour: daily budget (JSON bytes and read time), one read at a
    /// time per account, on a blocking thread.
    pub async fn data(
        self: &Arc<Self>,
        engine: &Engine,
        account: &str,
        call: DataCall,
        deadline: Instant,
    ) -> Response {
        let (now, used, slot) = match self.admit(engine, account) {
            Ok(admitted) => admitted,
            Err(refused) => return *refused,
        };
        let export = self.clone();
        let charge = Charge::new(engine, account, now);
        let work = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let t0 = Instant::now();
            let r = &*export.reader;
            let result = match &call {
                DataCall::Totals { mint, quote } => r.token_totals(mint, quote.as_deref()),
                DataCall::Info { mint } => r.token_info(mint),
                DataCall::Volume { params } => r.volume_search(params),
            };
            let result = result.map(|v| v.to_string());
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            charge.record(result.as_ref().map_or(0, |text| text.len() as u64), ms);
            (result, ms)
        });
        let (result, ms) = match tokio::time::timeout_at(deadline.into(), work).await {
            Ok(Ok(done)) => done,
            Ok(Err(_)) => {
                return error(
                    503,
                    "infrastructure",
                    "history_unavailable",
                    "History read failed",
                    Some(5000),
                );
            }
            Err(_) => {
                return error(
                    503,
                    "infrastructure",
                    "history_timeout",
                    "This read took longer than a request: retry later",
                    Some(30_000),
                );
            }
        };
        let bytes = result.as_ref().map_or(0, |text| text.len() as u64);
        let text = match result {
            Ok(text) => text,
            Err(e) => {
                let (status, kind) = data_failure(&e.code);
                return error(
                    status,
                    kind,
                    &e.code,
                    &e.message,
                    e.retry_after_ms.map(|ms| ms as i64),
                );
            }
        };
        let mut response = (StatusCode::OK, text).into_response();
        let h = response.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        let l = self.limits;
        let usage = format!(
            "bytes={bytes};readMs={ms:.0};dayBytes={};dayReadMs={:.0};budgetBytes={};budgetReadMs={}",
            used.bytes + bytes,
            used.read_ms + ms,
            l.daily_bytes,
            l.daily_read_ms
        );
        if let Ok(v) = HeaderValue::from_str(&usage) {
            h.insert("x-zyrk-export-usage", v);
        }
        response
    }

    /// `POST /v1/compute` (`{"plan": plan or [plans]}`): what
    /// `ctx.compute(plan)` answers in a function, as JSON
    /// (`ComputeResult::to_json`, an array for an array of plans), from the
    /// same reader and engine, for local runs (`zyrk export --compute`).
    /// Charged to the account's daily `ctx.compute` budget (server time) and
    /// to its export budget (bytes); stopped at the request's deadline
    /// (`history_timeout`: split the plan, or run it hosted).
    pub async fn compute(
        self: &Arc<Self>,
        engine: &Arc<Engine>,
        account: &str,
        plan: Value,
        deadline: Instant,
    ) -> Response {
        use funrun_proto::compute::{self as pc, Budget, ComputeResult, Control};
        use std::sync::atomic::{AtomicU64, Ordering};
        let (now, _used, slot) = match self.admit(engine, account) {
            Ok(admitted) => admitted,
            Err(refused) => return *refused,
        };
        let options = &engine.options;
        // What is left of the day, less what the account's executions hold.
        let reservation = engine.reserve_compute(account, options.exec.compute_ms);
        let cpu_ms = reservation.ms;
        if cpu_ms == 0 {
            let midnight = (now.div_euclid(DAY_MS) + 1) * DAY_MS;
            return error(
                429,
                "limit",
                "compute_limit",
                "This account used its daily ctx.compute budget: it resumes after 00:00 UTC",
                Some(midnight - now),
            );
        }
        let plans = match pc::parse(&plan, now) {
            Ok(p) => p,
            Err(e) => return error(400, "program", e.code, &e.message, None),
        };
        // A few calls at once in this process (memory, cores).
        let computing = self.computing.clone();
        if computing.fetch_add(1, Ordering::SeqCst) >= self.limits.compute_global {
            computing.fetch_sub(1, Ordering::SeqCst);
            return error(
                429,
                "limit",
                "export_busy",
                "Too many compute calls on this server: retry shortly",
                Some(1000),
            );
        }
        let compute_slot = ComputeSlot(computing);
        let many = plan.is_array();
        let export = self.clone();
        let charge = Charge::new(engine, account, now);
        let db = engine.db.clone();
        let account = account.to_string();
        let trades_cap = options.exec.compute_trades;
        let work = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let _compute_slot = compute_slot;
            // Released after the usage below is recorded.
            let _reservation = reservation;
            let t0 = Instant::now();
            let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
            let stop = move || Instant::now() >= deadline;
            let control = Control {
                budget: Budget {
                    cpu_ns: cpu_ms.saturating_mul(1_000_000),
                    trades: trades_cap,
                    ..Budget::default()
                },
                cancelled: &stop,
                cpu_ns: &cpu,
                trades: &trades,
                now_ms: now,
            };
            let result = export.reader.compute(&plans, &control);
            let ms = cpu.load(Ordering::Relaxed) as f64 / 1e6;
            if let Err(e) =
                db.tx(|s| s.measure_compute(&account, now, ms, trades.load(Ordering::Relaxed)))
            {
                crate::error::log_event("compute_measure_failed", &[("message", &e.to_string())]);
            }
            let text = result.map(|r: Vec<ComputeResult>| {
                let mut v: Vec<Value> = r.iter().map(ComputeResult::to_json).collect();
                if many {
                    Value::Array(v).to_string()
                } else {
                    v.remove(0).to_string()
                }
            });
            charge.record(
                text.as_ref().map_or(0, |t| t.len() as u64),
                t0.elapsed().as_secs_f64() * 1000.0,
            );
            text
        });
        let text = match work.await {
            Ok(Ok(text)) => text,
            Ok(Err(e)) if e.code == "cancelled" => {
                return error(
                    503,
                    "infrastructure",
                    "history_timeout",
                    "This plan took longer than a request: split its range, or run it in a function",
                    Some(30_000),
                );
            }
            Ok(Err(e)) => {
                let (status, kind) = match e.code.as_str() {
                    "compute_limit"
                    | "compute_result_limit"
                    | "compute_memory_limit"
                    | "compute_overflow" => (400, "limit"),
                    c => data_failure(c),
                };
                return error(
                    status,
                    kind,
                    &e.code,
                    &e.message,
                    e.retry_after_ms.map(|ms| ms as i64),
                );
            }
            Err(_) => {
                return error(
                    503,
                    "infrastructure",
                    "history_unavailable",
                    "History read failed",
                    Some(5000),
                );
            }
        };
        let mut response = (StatusCode::OK, text).into_response();
        let h = response.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
    }

    pub async fn handle(
        self: &Arc<Self>,
        engine: &Engine,
        account: &str,
        scope: &str,
        key: &str,
        query: &str,
        deadline: Instant,
    ) -> Response {
        let pairs: Vec<(String, String)> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| match p.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (p.to_string(), String::new()),
            })
            .collect();
        let request = match export::request_from_query(scope, key, &pairs) {
            Ok(r) => r,
            Err(e) => return error(export::status_of(&e), "program", &e.code, &e.message, None),
        };
        let (now, used, slot) = match self.admit(engine, account) {
            Ok(admitted) => admitted,
            Err(refused) => return *refused,
        };
        let l = self.limits;
        let export = self.clone();
        let read_deadline = Instant::now() + Duration::from_millis(l.read_ms);
        let bounds = ExportBounds {
            max_hours: l.max_hours,
            max_bytes: l.max_bytes,
            deadline: read_deadline.min(deadline),
        };
        let charge = Charge::new(engine, account, now);
        let work = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let t0 = Instant::now();
            let answer = export::hour_response(&export.reader, &request, bounds);
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            charge.record(answer.raw_bytes, ms);
            (answer, ms)
        });
        let (answer, ms) = match tokio::time::timeout_at(deadline.into(), work).await {
            Ok(Ok(done)) => done,
            Ok(Err(_)) => {
                return error(
                    503,
                    "infrastructure",
                    "history_unavailable",
                    "History read failed",
                    Some(5000),
                );
            }
            // The read stops at its own deadline, between two hours; its slot
            // stays taken until then. Not worth retrying at once.
            Err(_) => {
                return error(
                    503,
                    "infrastructure",
                    "history_timeout",
                    "One hour of this read took longer than a request: retry later, or export a narrower scope",
                    Some(30_000),
                );
            }
        };
        let Some(body) = answer.body else {
            return reply(answer.status, answer.meta);
        };
        let mut response = (
            StatusCode::from_u16(answer.status).unwrap_or(StatusCode::OK),
            body,
        )
            .into_response();
        let h = response.headers_mut();
        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static(export::CONTENT_TYPE),
        );
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        let usage = format!(
            "bytes={};readMs={:.0};dayBytes={};dayReadMs={:.0};budgetBytes={};budgetReadMs={}",
            answer.raw_bytes,
            ms,
            used.bytes + answer.raw_bytes,
            used.read_ms + ms,
            l.daily_bytes,
            l.daily_read_ms
        );
        if let Ok(v) = HeaderValue::from_str(&usage) {
            h.insert("x-zyrk-export-usage", v);
        }
        response
    }
}

/// The measurement of one read, recorded by the read itself when it ends:
/// charged to the day's budget even when the request gave up on it first
/// (`history_timeout`), its work done all the same.
struct Charge {
    db: Arc<crate::store::Db>,
    account: String,
    now: i64,
}

impl Charge {
    fn new(engine: &Engine, account: &str, now: i64) -> Charge {
        Charge {
            db: engine.db.clone(),
            account: account.to_string(),
            now,
        }
    }

    fn record(&self, bytes: u64, ms: f64) {
        if let Err(e) = self
            .db
            .tx(|s| s.measure_export(&self.account, self.now, bytes, ms))
        {
            crate::error::log_event("export_measure_failed", &[("message", &e.to_string())]);
        }
    }
}

/// A `ctx.data` call answered as JSON for local runs (`zyrk export --totals`,
/// `--volume-search`), so that a local run never needs the data API.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataCall {
    /// `GET /v1/totals/{mint}?quote=`: `ctx.data.tokenTotals(mint, { quote })`.
    Totals { mint: String, quote: Option<String> },
    /// `GET /v1/info/{mint}`: `ctx.data.tokenInfo(mint)`.
    Info { mint: String },
    /// `GET /v1/volume/search?...`: one page of `ctx.data.volumeSearch`, the
    /// query as the parameters the sandbox passes (`[key, String(value)]`).
    Volume { params: Vec<(String, String)> },
}

impl DataCall {
    /// `None`: not one of these routes; `Err`: an answer (a path or a query
    /// that is not URL-encoded UTF-8).
    pub fn from_route(
        kind: &str,
        arg: &str,
        query: &str,
    ) -> Option<Result<DataCall, Box<Response>>> {
        let invalid = || {
            Box::new(error(
                400,
                "program",
                "invalid_argument",
                "Expected URL-encoded UTF-8",
                None,
            ))
        };
        let pairs = || -> Result<Vec<(String, String)>, Box<Response>> {
            query
                .split('&')
                .filter(|p| !p.is_empty())
                .map(|p| {
                    let (k, v) = p.split_once('=').unwrap_or((p, ""));
                    match (percent_decode(k, true), percent_decode(v, true)) {
                        (Some(k), Some(v)) => Ok((k, v)),
                        _ => Err(invalid()),
                    }
                })
                .collect()
        };
        let mint = || percent_decode(arg, false).ok_or_else(invalid);
        Some(match (kind, arg) {
            ("totals", _) => mint().and_then(|mint| {
                // The last `quote`, as a query map would keep it.
                let quote = pairs()?.into_iter().rev().find(|(k, _)| k == "quote");
                Ok(DataCall::Totals {
                    mint,
                    quote: quote.map(|(_, v)| v),
                })
            }),
            ("info", _) => mint().map(|mint| DataCall::Info { mint }),
            ("volume", "search") => pairs().map(|params| DataCall::Volume { params }),
            _ => return None,
        })
    }
}

/// Status and kind of a failed [`DataCall`]: the kind the sandbox gives the
/// same code (`codes::kind_of_sdk_code`). `query_work_limit` is not a 429:
/// asking again at once would do the same work.
fn data_failure(code: &str) -> (u16, &'static str) {
    match code {
        "storage_busy" | "history_preparing" | "history_unavailable" => (503, "infrastructure"),
        "query_work_limit" => (400, "limit"),
        _ => (400, "program"),
    }
}

/// Today's export usage of an account.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExportUsage {
    pub requests: u64,
    pub bytes: u64,
    pub read_ms: f64,
}
