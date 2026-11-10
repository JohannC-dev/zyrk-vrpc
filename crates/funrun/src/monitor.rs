//! What the operator sees of the service (`GET /admin/snapshot`, fetched
//! through the gateway only while the dashboard's admin page is open):
//! health, capacity, recent problems and a short trend.
//!
//! funrun keeps this history itself, bounded: the trend and the recent
//! failures and incidents live here in memory and are written to SQLite
//! about once a minute ([`Monitor::pending`], `Store::ops_save`), then
//! reloaded at start ([`Monitor::restore`]), so a restart (the incident one
//! most wants to see) loses at most a minute. Per-account daily outcomes are
//! persisted by [`crate::store::Store::measure`].
//!
//! Every incident recorded here is also written with [`log_event`], so the
//! container logs carry the same story. Nothing kept or returned holds guest
//! data: ids, names, error codes and the orchestrator's own messages only
//! (scrubbed of quoted fragments, see [`scrub`]).
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::{Failure, Kind, log_event};
use crate::model::now_ms;

/// Recent entries kept, in each of the three lists: failures of guest
/// programs, failures caused by the service ([`Ending::is_service`]: a
/// user's failing programs never push these out) and service incidents.
pub const RECENT: usize = 50;
/// Trend buckets: 5 minutes each, 24 hours.
pub const BUCKET_MS: i64 = 5 * 60_000;
pub const BUCKETS: usize = 288;
/// A repeat of the same problem within this window is counted on the same
/// entry (and logged once) instead of pushing the others out.
const COLLAPSE_MS: i64 = 10 * 60_000;
const MESSAGE_CHARS: usize = 200;

/// How an attempt ended, as counted per account and day
/// (`measurements` columns) and in the trend.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ending {
    Ok,
    /// The guest program failed (uncaught error, bad request of the SDK).
    Program,
    Cpu,
    /// History read volume, read time or query work.
    Read,
    /// Wall-clock limit.
    Wall,
    /// V8 heap or the account process' resident memory.
    Memory,
    /// The account process crashed, was killed, did not start or was full.
    Sandbox,
    /// Cancelled, revoked or stopped by a forced deployment.
    Cancelled,
    /// The workflow's CPU, read or attempt budget is spent.
    Budget,
    /// Any other limit (output, state, rpc…).
    Limit,
    /// Any other infrastructure failure (restart, upstream, store).
    Infra,
    /// A launch or `ctx.jobs.start` refused because the account's queue is full.
    Refused,
}

impl Ending {
    pub const ALL: [Ending; 12] = [
        Ending::Ok,
        Ending::Program,
        Ending::Cpu,
        Ending::Read,
        Ending::Wall,
        Ending::Memory,
        Ending::Sandbox,
        Ending::Cancelled,
        Ending::Budget,
        Ending::Limit,
        Ending::Infra,
        Ending::Refused,
    ];

    pub fn of(failure: &Failure) -> Ending {
        match failure.code.as_str() {
            "cpu_limit" => Ending::Cpu,
            "read_limit" | "read_time_limit" | "query_work_limit" => Ending::Read,
            "wall_limit" | "execution_timeout" => Ending::Wall,
            "memory_limit" | "process_memory_limit" => Ending::Memory,
            "workflow_budget_exhausted" => Ending::Budget,
            code if code.starts_with("sandbox_") => Ending::Sandbox,
            _ => match failure.kind {
                Kind::Program => Ending::Program,
                Kind::Limit => Ending::Limit,
                Kind::Infrastructure => Ending::Infra,
                Kind::Permission => Ending::Cancelled,
            },
        }
    }

    /// The stable name (snapshot keys) and the `measurements` column.
    pub fn name(self) -> &'static str {
        match self {
            Ending::Ok => "ok",
            Ending::Program => "program",
            Ending::Cpu => "cpu",
            Ending::Read => "read",
            Ending::Wall => "wall",
            Ending::Memory => "memory",
            Ending::Sandbox => "sandbox",
            Ending::Cancelled => "cancelled",
            Ending::Budget => "budget",
            Ending::Limit => "limit",
            Ending::Infra => "infra",
            Ending::Refused => "refused",
        }
    }

    /// Failures that point at the service rather than at guest code.
    pub fn is_service(self) -> bool {
        matches!(self, Ending::Memory | Ending::Sandbox | Ending::Infra)
    }

    fn index(self) -> usize {
        Ending::ALL.iter().position(|o| *o == self).unwrap_or(0)
    }
}

/// Counts per [`Ending`], in [`Ending::ALL`] order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EndingCounts(pub [u64; 12]);

impl EndingCounts {
    pub fn add(&mut self, outcome: Ending, n: u64) {
        self.0[outcome.index()] += n;
    }
    pub fn get(&self, outcome: Ending) -> u64 {
        self.0[outcome.index()]
    }
    pub fn merge(&mut self, other: &EndingCounts) {
        for (a, b) in self.0.iter_mut().zip(other.0) {
            *a += b;
        }
    }
    /// Attempts that ended (refusals are not attempts).
    pub fn attempts(&self) -> u64 {
        Ending::ALL
            .iter()
            .filter(|o| **o != Ending::Refused)
            .map(|o| self.get(*o))
            .sum()
    }
    pub fn to_json(&self) -> Value {
        let mut map = serde_json::Map::new();
        for outcome in Ending::ALL {
            map.insert(outcome.name().into(), self.get(outcome).into());
        }
        Value::Object(map)
    }
}

/// One 5-minute bucket of the trend.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Bucket {
    /// Start of the bucket (ms).
    pub t: i64,
    pub attempts: u64,
    pub ok: u64,
    /// Ended otherwise than ok or cancelled.
    pub failed: u64,
    /// Of which [`Ending::is_service`].
    pub service_failed: u64,
    pub cancelled: u64,
    pub refused: u64,
    pub cpu_ms: f64,
    pub read_ms: f64,
    /// Highest values sampled by the scheduler during the bucket.
    pub max_running: u64,
    pub max_ready: u64,
    pub max_sandboxes: u64,
}

/// A recent execution failure or service incident. Repeats within
/// [`COLLAPSE_MS`] bump `count` and `updatedAt`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    /// Unique across restarts: `<process start>-<serial>`.
    pub id: String,
    pub at: i64,
    pub updated_at: i64,
    /// Failure: its [`Ending::name`]. Incident: the log event.
    pub kind: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    pub count: u64,
    /// Last time a repeat was written to the log.
    #[serde(skip, default)]
    pub logged_at: i64,
    /// Change number ([`next_rev`]): what [`Monitor::pending`] saves next.
    #[serde(skip, default)]
    pub rev: u64,
}

/// Increasing change numbers of entries (changes happen under the
/// monitor's lock, so a save sees each one exactly once).
fn next_rev() -> u64 {
    static REV: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    REV.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Probe {
    pub ok: bool,
    pub at: i64,
    pub message: String,
}

/// The shared open-hours publisher (`crate::live_index`).
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveIndexState {
    pub enabled: bool,
    pub running: bool,
    pub started_at: Option<i64>,
    pub restarts: u64,
    pub last_exit_at: Option<i64>,
    pub last_exit: String,
}

#[derive(Default)]
struct Inner {
    serial: u64,
    failures: VecDeque<Entry>,
    service_failures: VecDeque<Entry>,
    incidents: VecDeque<Entry>,
    trend: VecDeque<Bucket>,
    totals: EndingCounts,
    /// Incidents since start, by event.
    incident_counts: std::collections::BTreeMap<String, u64>,
    probe: Option<Probe>,
    live: LiveIndexState,
    /// When the last successful save was prepared ([`Monitor::saved`]).
    saved_at: i64,
    /// Entries with a higher [`Entry::rev`] are not saved yet.
    saved_rev: u64,
}

/// The three lists of entries, by their kind in SQLite (`ops_entries.kind`).
pub const ENTRY_KINDS: [&str; 3] = ["failure", "service_failure", "incident"];

impl Inner {
    fn ring(&mut self, kind: &str) -> Option<&mut VecDeque<Entry>> {
        match kind {
            "failure" => Some(&mut self.failures),
            "service_failure" => Some(&mut self.service_failures),
            "incident" => Some(&mut self.incidents),
            _ => None,
        }
    }

    fn rings(&self) -> [(&'static str, &VecDeque<Entry>); 3] {
        [
            ("failure", &self.failures),
            ("service_failure", &self.service_failures),
            ("incident", &self.incidents),
        ]
    }
}

/// What changed since the last successful save: buckets that may have
/// moved, and entries ([`ENTRY_KINDS`]) updated since. Marked saved only by
/// [`Monitor::saved`] once written: a failed write is retried next time.
pub struct Pending {
    pub buckets: Vec<Bucket>,
    pub entries: Vec<(&'static str, Entry)>,
    at: i64,
    rev: u64,
}

pub struct Monitor {
    pub started_ms: i64,
    pub version: String,
    /// The container's cgroup (v2) root, read for memory, pids and CPU
    /// throttling. `None`: not reported.
    pub cgroup_root: Option<PathBuf>,
    inner: Mutex<Inner>,
}

impl Default for Monitor {
    fn default() -> Self {
        Monitor::new(env!("CARGO_PKG_VERSION"), None)
    }
}

/// Removes quoted fragments (which may echo data, e.g. in a JSON error)
/// and truncates.
pub fn scrub(message: &str) -> String {
    let mut out = String::new();
    let mut quote: Option<char> = None;
    for c in message.chars() {
        match quote {
            Some(q) if c == q => {
                out.push('…');
                out.push(c);
                quote = None;
            }
            Some(_) => {}
            None => {
                out.push(c);
                if c == '"' || c == '`' {
                    quote = Some(c);
                }
            }
        }
        if out.chars().count() >= MESSAGE_CHARS {
            out.push('…');
            break;
        }
    }
    if quote.is_some() {
        out.push('…');
    }
    out
}

fn push(ring: &mut VecDeque<Entry>, entry: Entry) {
    ring.push_back(entry);
    while ring.len() > RECENT {
        ring.pop_front();
    }
}

/// Bumps a matching entry seen within [`COLLAPSE_MS`] (moved to the end);
/// true if one was found.
fn collapse(
    ring: &mut VecDeque<Entry>,
    now: i64,
    same: impl Fn(&Entry) -> bool,
    update: impl FnOnce(&mut Entry),
) -> bool {
    let Some(position) = ring
        .iter()
        .rposition(|e| same(e) && now - e.updated_at < COLLAPSE_MS)
    else {
        return false;
    };
    let mut entry = ring.remove(position).expect("position in range");
    entry.count += 1;
    entry.updated_at = now;
    entry.rev = next_rev();
    update(&mut entry);
    ring.push_back(entry);
    true
}

impl Monitor {
    pub fn new(version: &str, cgroup_root: Option<PathBuf>) -> Monitor {
        Monitor {
            started_ms: now_ms(),
            version: version.chars().take(64).collect(),
            cgroup_root,
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn next_id(&self, inner: &mut Inner) -> String {
        inner.serial += 1;
        format!("{}-{}", self.started_ms, inner.serial)
    }

    /// The bucket of `now`, created (and old ones dropped) as needed.
    fn bucket(inner: &mut Inner, now: i64) -> &mut Bucket {
        let t = now - now.rem_euclid(BUCKET_MS);
        if inner.trend.back().is_none_or(|b| b.t < t) {
            inner.trend.push_back(Bucket {
                t,
                ..Bucket::default()
            });
            while inner.trend.len() > BUCKETS {
                inner.trend.pop_front();
            }
        }
        inner.trend.back_mut().expect("just pushed")
    }

    /// One attempt ended. Failures are kept (collapsed) and, unless they are
    /// the guest program's own errors or cancellations, logged.
    #[allow(clippy::too_many_arguments)]
    pub fn attempt(
        &self,
        account: &str,
        program: &str,
        execution: &str,
        outcome: Ending,
        code: Option<&str>,
        cpu_ms: f64,
        read_ms: f64,
    ) {
        self.attempt_at(
            now_ms(),
            account,
            program,
            execution,
            outcome,
            code,
            cpu_ms,
            read_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn attempt_at(
        &self,
        now: i64,
        account: &str,
        program: &str,
        execution: &str,
        outcome: Ending,
        code: Option<&str>,
        cpu_ms: f64,
        read_ms: f64,
    ) {
        let mut inner = self.lock();
        inner.totals.add(outcome, 1);
        let bucket = Self::bucket(&mut inner, now);
        let finite = |v: f64| if v.is_finite() { v.max(0.0) } else { 0.0 };
        bucket.cpu_ms += finite(cpu_ms);
        bucket.read_ms += finite(read_ms);
        match outcome {
            Ending::Refused => bucket.refused += 1,
            Ending::Ok => {
                bucket.attempts += 1;
                bucket.ok += 1;
            }
            Ending::Cancelled => {
                bucket.attempts += 1;
                bucket.cancelled += 1;
            }
            other => {
                bucket.attempts += 1;
                bucket.failed += 1;
                if other.is_service() {
                    bucket.service_failed += 1;
                }
            }
        }
        if outcome == Ending::Ok {
            return;
        }
        let code: String = code.unwrap_or(outcome.name()).chars().take(64).collect();
        let execution = execution.to_string();
        let ring = if outcome.is_service() {
            &mut inner.service_failures
        } else {
            &mut inner.failures
        };
        let collapsed = collapse(
            ring,
            now,
            |e| {
                e.code == code
                    && e.account.as_deref() == Some(account)
                    && e.program.as_deref() == Some(program)
            },
            |e| {
                if !execution.is_empty() {
                    e.execution = Some(execution.clone());
                }
            },
        );
        if collapsed {
            return;
        }
        let id = self.next_id(&mut inner);
        let ring = if outcome.is_service() {
            &mut inner.service_failures
        } else {
            &mut inner.failures
        };
        push(
            ring,
            Entry {
                id,
                at: now,
                updated_at: now,
                kind: outcome.name().into(),
                code: code.clone(),
                account: Some(account.to_string()),
                program: Some(program.to_string()),
                execution: (!execution.is_empty()).then(|| execution.clone()),
                message: String::new(),
                count: 1,
                logged_at: now,
                rev: next_rev(),
            },
        );
        drop(inner);
        if !matches!(outcome, Ending::Program | Ending::Cancelled) {
            log_event(
                "execution_failed",
                &[
                    ("account", account),
                    ("program", program),
                    ("execution", &execution),
                    ("outcome", outcome.name()),
                    ("code", &code),
                ],
            );
        }
    }

    /// A service-level problem (sandbox crash or kill, store error, probe
    /// failure…). Logged as `event` with the same fields; repeats within
    /// [`COLLAPSE_MS`] are counted on one entry and logged at most once a
    /// minute (or every 100th).
    pub fn incident(&self, event: &str, account: Option<&str>, fields: &[(&str, &str)]) {
        self.incident_at(now_ms(), event, account, fields)
    }

    fn incident_at(&self, now: i64, event: &str, account: Option<&str>, fields: &[(&str, &str)]) {
        let message = scrub(
            fields
                .iter()
                .find(|(k, _)| *k == "message" || *k == "status")
                .map(|(_, v)| *v)
                .unwrap_or_default(),
        );
        let code = fields
            .iter()
            .find(|(k, _)| *k == "code")
            .map(|(_, v)| v.chars().take(64).collect::<String>())
            .unwrap_or_else(|| event.to_string());
        let log = {
            let mut inner = self.lock();
            *inner.incident_counts.entry(event.to_string()).or_default() += 1;
            let mut log_repeat = false;
            let collapsed = collapse(
                &mut inner.incidents,
                now,
                |e| e.kind == event && e.code == code && e.account.as_deref() == account,
                |e| {
                    e.message = message.clone();
                    log_repeat = e.count % 100 == 0 || now - e.logged_at >= 60_000;
                    if log_repeat {
                        e.logged_at = now;
                    }
                },
            );
            if !collapsed {
                let id = self.next_id(&mut inner);
                push(
                    &mut inner.incidents,
                    Entry {
                        id,
                        at: now,
                        updated_at: now,
                        kind: event.to_string(),
                        code: code.clone(),
                        account: account.map(str::to_string),
                        program: None,
                        execution: None,
                        message: message.clone(),
                        count: 1,
                        logged_at: now,
                        rev: next_rev(),
                    },
                );
            }
            !collapsed || log_repeat
        };
        if log {
            let mut all: Vec<(&str, &str)> = Vec::with_capacity(fields.len() + 1);
            if let Some(account) = account {
                all.push(("account", account));
            }
            all.extend(fields.iter().filter(|(k, _)| *k != "account"));
            log_event(event, &all);
        }
    }

    /// Scheduler samples (each round): kept as the bucket's maxima.
    pub fn sample(&self, running: usize, ready: usize, sandboxes: usize) {
        let mut inner = self.lock();
        let bucket = Self::bucket(&mut inner, now_ms());
        bucket.max_running = bucket.max_running.max(running as u64);
        bucket.max_ready = bucket.max_ready.max(ready as u64);
        bucket.max_sandboxes = bucket.max_sandboxes.max(sandboxes as u64);
    }

    /// The start-up probe (`isolation::probe`). A failure is an incident.
    pub fn set_probe(&self, ok: bool, message: &str) {
        let message = scrub(message);
        self.lock().probe = Some(Probe {
            ok,
            at: now_ms(),
            message: message.clone(),
        });
        if !ok {
            self.incident("sandbox_probe_failed", None, &[("message", &message)]);
        }
    }

    pub fn live_index(&self, update: impl FnOnce(&mut LiveIndexState)) {
        update(&mut self.lock().live);
    }

    pub fn totals(&self) -> EndingCounts {
        self.lock().totals
    }

    pub fn failures(&self) -> Vec<Entry> {
        self.lock().failures.iter().rev().cloned().collect()
    }

    pub fn incidents(&self) -> Vec<Entry> {
        self.lock().incidents.iter().rev().cloned().collect()
    }

    pub fn service_failures(&self) -> Vec<Entry> {
        self.lock().service_failures.iter().rev().cloned().collect()
    }

    /// What to write since the last successful save (at first: everything
    /// this process recorded). Nothing is marked saved here: call
    /// [`Monitor::saved`] once the write committed.
    pub fn pending(&self) -> Pending {
        let now = now_ms();
        let inner = self.lock();
        let since = inner.saved_at;
        let mut rev = inner.saved_rev;
        let buckets = inner
            .trend
            .iter()
            .filter(|b| b.t + BUCKET_MS >= since)
            .cloned()
            .collect();
        let mut entries = Vec::new();
        for (kind, ring) in inner.rings() {
            for e in ring.iter().filter(|e| e.rev > inner.saved_rev) {
                rev = rev.max(e.rev);
                entries.push((kind, e.clone()));
            }
        }
        Pending {
            buckets,
            entries,
            at: now,
            rev,
        }
    }

    /// `pending` was written: what it held is saved. Changes made since it
    /// was taken have a higher rev (or a newer bucket) and stay pending.
    pub fn saved(&self, pending: &Pending) {
        let mut inner = self.lock();
        inner.saved_at = inner.saved_at.max(pending.at);
        inner.saved_rev = inner.saved_rev.max(pending.rev);
    }

    /// Reloads saved history (each kind oldest first) under what this
    /// process has recorded so far: a bucket of both is summed. What this
    /// process recorded before (start-up incidents, `service_restarted`…)
    /// stays pending: restored entries come back with rev 0, so the saved
    /// marks are left alone.
    pub fn restore(&self, buckets: Vec<Bucket>, entries: Vec<(String, Entry)>) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let cutoff = now_ms() - BUCKETS as i64 * BUCKET_MS;
        let mut trend: VecDeque<Bucket> = buckets.into_iter().filter(|b| b.t > cutoff).collect();
        for own in std::mem::take(&mut inner.trend) {
            match trend.iter_mut().find(|b| b.t == own.t) {
                Some(b) => {
                    b.attempts += own.attempts;
                    b.ok += own.ok;
                    b.failed += own.failed;
                    b.service_failed += own.service_failed;
                    b.cancelled += own.cancelled;
                    b.refused += own.refused;
                    b.cpu_ms += own.cpu_ms;
                    b.read_ms += own.read_ms;
                    b.max_running = b.max_running.max(own.max_running);
                    b.max_ready = b.max_ready.max(own.max_ready);
                    b.max_sandboxes = b.max_sandboxes.max(own.max_sandboxes);
                }
                None => trend.push_back(own),
            }
        }
        trend.make_contiguous().sort_by_key(|b| b.t);
        while trend.len() > BUCKETS {
            trend.pop_front();
        }
        inner.trend = trend;
        let mut saved: [Vec<Entry>; 3] = Default::default();
        for (kind, mut e) in entries {
            // Saved before the lists were split: service failures were "failure".
            let kind = match Ending::ALL.iter().find(|o| o.name() == e.kind) {
                Some(o) if kind == "failure" && o.is_service() => "service_failure".to_string(),
                _ => kind,
            };
            if let Some(i) = ENTRY_KINDS.iter().position(|k| *k == kind) {
                e.rev = 0;
                saved[i].push(e);
            }
        }
        for (kind, saved) in ENTRY_KINDS.iter().zip(saved) {
            let ring = inner.ring(kind).expect("known kind");
            let own = std::mem::take(ring);
            for e in saved.into_iter().chain(own) {
                push(ring, e);
            }
        }
    }

    /// Health, trend and recent problems (the in-memory part of the snapshot).
    pub fn report(&self) -> Value {
        let inner = self.lock();
        json!({
            "probe": inner.probe,
            "liveIndex": inner.live,
            "totals": inner.totals.to_json(),
            "incidentCounts": inner.incident_counts,
            "trend": inner.trend,
            "failures": inner.failures.iter().rev().collect::<Vec<_>>(),
            "serviceFailures": inner.service_failures.iter().rev().collect::<Vec<_>>(),
            "incidents": inner.incidents.iter().rev().collect::<Vec<_>>(),
        })
    }

    /// The container's cgroup counters, when readable.
    pub fn cgroup(&self) -> Value {
        match &self.cgroup_root {
            Some(root) => cgroup_report(root),
            None => Value::Null,
        }
    }
}

fn read_number(path: &Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// `key value` lines (`memory.events`, `cpu.stat`).
fn read_keyed(path: &Path, key: &str) -> Option<u64> {
    std::fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(' ')?.trim().parse().ok())
}

/// Memory, pids and CPU throttling of a cgroup v2 directory (`max` files
/// holding `max` are reported as null).
pub fn cgroup_report(root: &Path) -> Value {
    let file = |name: &str| root.join(name);
    if !file("memory.current").exists() {
        return Value::Null;
    }
    json!({
        "memoryBytes": read_number(&file("memory.current")),
        "memoryMaxBytes": read_number(&file("memory.max")),
        "memoryPeakBytes": read_number(&file("memory.peak")),
        "oomKills": read_keyed(&file("memory.events"), "oom_kill"),
        "pids": read_number(&file("pids.current")),
        "pidsMax": read_number(&file("pids.max")),
        "cpuUsageUs": read_keyed(&file("cpu.stat"), "usage_usec"),
        "cpuThrottledUs": read_keyed(&file("cpu.stat"), "throttled_usec"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(kind: Kind, code: &str) -> Failure {
        Failure::new(kind, code, "message")
    }

    #[test]
    fn outcomes_follow_codes_then_kinds() {
        let cases = [
            (Kind::Limit, "cpu_limit", Ending::Cpu),
            (Kind::Limit, "read_time_limit", Ending::Read),
            (Kind::Limit, "execution_timeout", Ending::Wall),
            (Kind::Limit, "memory_limit", Ending::Memory),
            (Kind::Infrastructure, "process_memory_limit", Ending::Memory),
            (Kind::Infrastructure, "sandbox_crashed", Ending::Sandbox),
            (Kind::Limit, "workflow_budget_exhausted", Ending::Budget),
            (Kind::Permission, "cancelled", Ending::Cancelled),
            (Kind::Permission, "functions_disabled", Ending::Cancelled),
            (Kind::Limit, "output_limit", Ending::Limit),
            (Kind::Infrastructure, "service_restarted", Ending::Infra),
            (Kind::Program, "program_error", Ending::Program),
        ];
        for (kind, code, expected) in cases {
            assert_eq!(Ending::of(&failure(kind, code)), expected, "{code}");
        }
        let names: std::collections::HashSet<_> = Ending::ALL.iter().map(|o| o.name()).collect();
        assert_eq!(names.len(), Ending::ALL.len());
    }

    #[test]
    fn repeated_failures_collapse_and_the_rings_stay_bounded() {
        let m = Monitor::default();
        let t0 = 1_000_000_000_000;
        for i in 0..5 {
            m.attempt_at(
                t0 + i,
                "a",
                "p",
                &format!("e{i}"),
                Ending::Cpu,
                Some("cpu_limit"),
                10.0,
                0.0,
            );
        }
        let failures = m.failures();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].count, 5);
        assert_eq!(failures[0].execution.as_deref(), Some("e4"));
        // After the window, a new entry.
        m.attempt_at(
            t0 + COLLAPSE_MS + 10,
            "a",
            "p",
            "e9",
            Ending::Cpu,
            Some("cpu_limit"),
            0.0,
            0.0,
        );
        assert_eq!(m.failures().len(), 2);
        for i in 0..(RECENT as i64 * 3) {
            m.attempt_at(
                t0 + i,
                &format!("acct{i}"),
                "p",
                "",
                Ending::Sandbox,
                Some("sandbox_crashed"),
                0.0,
                0.0,
            );
            m.incident_at(t0 + i, "store_error", None, &[("code", &format!("c{i}"))]);
        }
        // Service failures have their own list: the guest ones are kept.
        assert_eq!(m.failures().len(), 2);
        assert_eq!(m.service_failures().len(), RECENT);
        assert_eq!(m.incidents().len(), RECENT);
        // Newest first.
        assert_eq!(m.service_failures()[0].account.as_deref(), Some("acct149"));
        let totals = m.totals();
        assert_eq!(totals.get(Ending::Cpu), 6);
        assert_eq!(totals.get(Ending::Sandbox), RECENT as u64 * 3);
    }

    #[test]
    fn the_trend_keeps_24_hours_of_5_minute_buckets() {
        let m = Monitor::default();
        let t0 = 1_000_000_000_000 - 1_000_000_000_000 % BUCKET_MS;
        for i in 0..(BUCKETS as i64 + 10) {
            let at = t0 + i * BUCKET_MS;
            m.attempt_at(at, "a", "p", "e", Ending::Ok, None, 5.0, 1.0);
            m.attempt_at(at + 1, "a", "p", "e", Ending::Memory, None, 1.0, 0.0);
            m.attempt_at(at + 2, "a", "p", "", Ending::Refused, None, 0.0, 0.0);
        }
        let report = m.report();
        let trend = report["trend"].as_array().unwrap();
        assert_eq!(trend.len(), BUCKETS);
        let last = trend.last().unwrap();
        assert_eq!(last["t"], t0 + (BUCKETS as i64 + 9) * BUCKET_MS);
        assert_eq!(last["attempts"], 2);
        assert_eq!(last["ok"], 1);
        assert_eq!(last["failed"], 1);
        assert_eq!(last["serviceFailed"], 1);
        assert_eq!(last["refused"], 1);
        assert_eq!(last["cpuMs"], 6.0);
    }

    #[test]
    fn saved_history_is_restored_under_what_was_recorded_since() {
        let before = Monitor::default();
        before.attempt("a", "p", "e1", Ending::Ok, None, 1.0, 0.0);
        before.attempt("a", "p", "e2", Ending::Wall, Some("wall_limit"), 1.0, 0.0);
        before.incident("sandbox_crashed", Some("a"), &[("status", "signal 9")]);
        let saved = before.pending();
        assert_eq!(saved.buckets.len(), 1);
        assert_eq!(saved.entries.len(), 2);
        before.saved(&saved);
        // Nothing new: nothing but the open bucket to save.
        let again = before.pending();
        assert!(again.entries.is_empty());
        assert!(again.buckets.len() <= 1);

        let after = Monitor::default();
        after.attempt("a", "p", "e3", Ending::Ok, None, 1.0, 0.0);
        // Recorded before the restore (start-up probe, live index,
        // `service_restarted`): must still be written afterwards.
        after.incident("sandbox_probe_failed", None, &[("message", "no netns")]);
        let entries = saved
            .entries
            .iter()
            .map(|(k, e)| (k.to_string(), e.clone()))
            .collect();
        after.restore(saved.buckets.clone(), entries);
        let report = after.report();
        let trend = report["trend"].as_array().unwrap();
        assert_eq!(trend.len(), 1);
        assert_eq!(trend[0]["attempts"], 3);
        assert_eq!(after.failures()[0].code, "wall_limit");
        assert_eq!(after.incidents().len(), 2);
        let pending = after.pending();
        let kinds: Vec<&str> = pending
            .entries
            .iter()
            .map(|(_, e)| e.kind.as_str())
            .collect();
        assert_eq!(
            kinds,
            ["sandbox_probe_failed"],
            "restored entries are not rewritten"
        );
    }

    #[test]
    fn a_failed_save_is_retried() {
        let m = Monitor::default();
        m.incident("store_error", None, &[("message", "disk full")]);
        let first = m.pending();
        assert_eq!(first.entries.len(), 1);
        // The write failed: `saved` not called. Everything is offered again.
        let retry = m.pending();
        assert_eq!(retry.entries.len(), 1);
        assert_eq!(retry.buckets.len(), first.buckets.len());
        m.incident("live_index_restart", None, &[("message", "exited")]);
        m.saved(&retry);
        // Only what changed after the successful save remains.
        let rest = m.pending();
        let kinds: Vec<&str> = rest.entries.iter().map(|(_, e)| e.kind.as_str()).collect();
        assert_eq!(kinds, ["live_index_restart"]);
    }

    #[test]
    fn guest_failures_never_push_out_service_failures() {
        let m = Monitor::default();
        m.attempt(
            "a",
            "p",
            "e0",
            Ending::Memory,
            Some("process_memory_limit"),
            0.0,
            0.0,
        );
        for i in 0..(RECENT * 3) {
            m.attempt(
                &format!("noisy{i}"),
                "p",
                "e",
                Ending::Program,
                None,
                0.0,
                0.0,
            );
        }
        assert_eq!(m.failures().len(), RECENT);
        let service = m.service_failures();
        assert_eq!(service.len(), 1);
        assert_eq!(service[0].code, "process_memory_limit");
        assert_eq!(
            m.report()["serviceFailures"][0]["code"],
            "process_memory_limit"
        );
        // Persisted under their own kind.
        assert!(
            m.pending()
                .entries
                .iter()
                .any(|(k, e)| *k == "service_failure" && e.code == "process_memory_limit")
        );
    }

    #[test]
    fn messages_lose_quoted_data_and_length() {
        assert_eq!(
            scrub(r#"json: invalid type: string "secret", expected u64"#),
            "json: invalid type: string \"…\", expected u64"
        );
        assert_eq!(scrub("unterminated `abc"), "unterminated `…");
        assert_eq!(scrub("the sandbox's uid"), "the sandbox's uid");
        assert!(scrub(&"x".repeat(1000)).chars().count() <= MESSAGE_CHARS + 1);
    }

    #[test]
    fn cgroup_counters_are_read_when_present() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(cgroup_report(dir.path()), Value::Null);
        std::fs::write(dir.path().join("memory.current"), "1000\n").unwrap();
        std::fs::write(dir.path().join("memory.max"), "max\n").unwrap();
        std::fs::write(
            dir.path().join("memory.events"),
            "low 0\nhigh 0\nmax 3\noom 1\noom_kill 2\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("cpu.stat"),
            "usage_usec 77\nthrottled_usec 5\n",
        )
        .unwrap();
        let report = cgroup_report(dir.path());
        assert_eq!(report["memoryBytes"], 1000);
        assert_eq!(report["memoryMaxBytes"], Value::Null);
        assert_eq!(report["oomKills"], 2);
        assert_eq!(report["cpuUsageUs"], 77);
        assert_eq!(report["cpuThrottledUs"], 5);
    }
}
