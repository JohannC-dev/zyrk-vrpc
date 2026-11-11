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
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::engine::Engine;
use crate::model::now_ms;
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
        }
    }
}

/// The reader and the reads in progress.
pub struct HistoryExport {
    reader: Arc<ColumnsReader>,
    pub limits: ExportLimits,
    busy: Mutex<HashSet<String>>,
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
        let now = now_ms();
        let midnight = (now.div_euclid(DAY_MS) + 1) * DAY_MS;
        let used = match engine.db.read(|s| s.export_today(account, now)) {
            Ok(u) => u,
            Err(_) => {
                return error(
                    503,
                    "infrastructure",
                    "history_unavailable",
                    "Export usage unavailable",
                    Some(5000),
                );
            }
        };
        let l = self.limits;
        if used.bytes >= l.daily_bytes || used.read_ms >= l.daily_read_ms as f64 {
            return error(
                429,
                "limit",
                "export_budget_exhausted",
                &format!(
                    "This account exported its daily budget ({} MiB, {} s of reads): the export resumes after 00:00 UTC",
                    l.daily_bytes / MIB,
                    l.daily_read_ms / 1000
                ),
                Some(midnight - now),
            );
        }
        let Some(slot) = self.try_slot(account) else {
            return error(
                429,
                "limit",
                "export_busy",
                "One export read at a time per account (and a few for the whole server): retry shortly",
                Some(1000),
            );
        };
        let export = self.clone();
        let read_deadline = Instant::now() + Duration::from_millis(l.read_ms);
        let bounds = ExportBounds {
            max_hours: l.max_hours,
            max_bytes: l.max_bytes,
            deadline: read_deadline.min(deadline),
        };
        let work = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let t0 = Instant::now();
            let answer = export::hour_response(&export.reader, &request, bounds);
            (answer, t0.elapsed().as_secs_f64() * 1000.0)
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
        if let Err(e) = engine
            .db
            .tx(|s| s.measure_export(account, now, answer.raw_bytes, ms))
        {
            crate::error::log_event("export_measure_failed", &[("message", &e.to_string())]);
        }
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

/// Today's export usage of an account.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExportUsage {
    pub requests: u64,
    pub bytes: u64,
    pub read_ms: f64,
}
