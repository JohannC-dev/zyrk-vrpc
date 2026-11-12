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
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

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
/// Durations of the last attempts kept for the latency percentiles of the
/// snapshot (memory only, ~50 KB): under heavy load the windows cover less
/// than their nominal length, which the report says (`coveredMs`).
pub const TIMINGS: usize = 4096;
/// Programs tracked per hour slot for "who is consuming" ([`Programs`]);
/// beyond, new programs of that hour are only counted in `untracked`.
pub const PROGRAMS_TRACKED: usize = 10_000;
/// Programs listed in the snapshot, by CPU and by failures.
pub const TOP_PROGRAMS: usize = 25;
const HOUR_MS: i64 = 3_600_000;
/// The latency windows of the snapshot.
pub const LATENCY_WINDOWS_MS: [i64; 2] = [15 * 60_000, 60 * 60_000];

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
            "memory_limit" | "account_memory_limit" | "process_memory_limit" => Ending::Memory,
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
    /// Wall-clock time of the attempts that ran (average duration:
    /// `wallMs / ranAttempts`). Absent from buckets saved before it existed.
    pub wall_ms: f64,
    /// Attempts that really ran (a duration above zero: not a refusal nor
    /// a cancellation before the start). `None` in buckets saved before it
    /// existed: their average duration is unknown, not zero.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ran_attempts: Option<u64>,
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
    /// `(ended at, wall ms, read ms)` of the last [`TIMINGS`] attempts that ran.
    timings: VecDeque<(i64, f32, f32)>,
    programs: Programs,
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
                ran_attempts: Some(0),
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
        wall_ms: f64,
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
            wall_ms,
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
        wall_ms: f64,
    ) {
        let mut inner = self.lock();
        inner.totals.add(outcome, 1);
        let finite = |v: f64| if v.is_finite() { v.max(0.0) } else { 0.0 };
        let (wall_ms, read_ms) = (finite(wall_ms), finite(read_ms));
        // Only attempts that ran (a refusal or a cancellation before the
        // start has no duration).
        if wall_ms > 0.0 {
            inner
                .timings
                .push_back((now, wall_ms as f32, read_ms as f32));
            while inner.timings.len() > TIMINGS {
                inner.timings.pop_front();
            }
        }
        inner.programs.add(
            now,
            account,
            program,
            outcome,
            code,
            finite(cpu_ms),
            read_ms,
            wall_ms,
        );
        let bucket = Self::bucket(&mut inner, now);
        bucket.cpu_ms += finite(cpu_ms);
        bucket.read_ms += read_ms;
        bucket.wall_ms += wall_ms;
        if wall_ms > 0.0 {
            *bucket.ran_attempts.get_or_insert(0) += 1;
        }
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
                    b.wall_ms += own.wall_ms;
                    // A bucket saved before `ranAttempts` measured no
                    // duration (its `wallMs` is 0): the sum covers what this
                    // process ran.
                    b.ran_attempts = match (b.ran_attempts, own.ran_attempts) {
                        (None, None) => None,
                        (x, y) => Some(x.unwrap_or(0) + y.unwrap_or(0)),
                    };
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
        self.report_at(now_ms())
    }

    /// What [`Monitor::report_at`] copies under the lock (benchmark).
    #[cfg(test)]
    fn report_hold_at(&self, now: i64) -> Raw {
        self.raw(now)
    }

    /// The raw state, copied under the lock (every attempt end takes it):
    /// flat copies only, with shared ids ([`Programs`]); merging, sorting
    /// and JSON come after it is released.
    fn raw(&self, now: i64) -> Raw {
        let mut guard = self.lock();
        guard.programs.roll(now);
        let inner = &*guard;
        Raw {
            programs: inner.programs.copy(),
            timings: inner.timings.iter().copied().collect(),
            probe: inner.probe.clone(),
            live: inner.live.clone(),
            totals: inner.totals,
            incident_counts: inner.incident_counts.clone(),
            trend: inner.trend.iter().cloned().collect(),
            failures: inner.failures.iter().rev().cloned().collect(),
            service_failures: inner.service_failures.iter().rev().cloned().collect(),
            incidents: inner.incidents.iter().rev().cloned().collect(),
        }
    }

    fn report_at(&self, now: i64) -> Value {
        let raw = self.raw(now);
        json!({
            "latency": latency(&raw.timings, now),
            "programs": raw.programs.report(),
            "probe": raw.probe,
            "liveIndex": raw.live,
            "totals": raw.totals.to_json(),
            "incidentCounts": raw.incident_counts,
            "trend": raw.trend,
            "failures": raw.failures,
            "serviceFailures": raw.service_failures,
            "incidents": raw.incidents,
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

/// [`Monitor::raw`]: the monitor's state, copied under its lock.
struct Raw {
    programs: ProgramsCopy,
    timings: Vec<(i64, f32, f32)>,
    probe: Option<Probe>,
    live: LiveIndexState,
    totals: EndingCounts,
    incident_counts: std::collections::BTreeMap<String, u64>,
    trend: Vec<Bucket>,
    failures: Vec<Entry>,
    service_failures: Vec<Entry>,
    incidents: Vec<Entry>,
}

/// Per account, per program (ids shared, so copying is cheap and an
/// attempt end of a program already tracked allocates nothing).
type ProgramMap = HashMap<Arc<str>, HashMap<Arc<str>, ProgramUsage>>;

/// Usage per program over the current and the previous UTC hour (so 1 to 2
/// hours), in memory only: what the snapshot's "who is consuming" lists.
/// Lost on restart (the per-account daily counters are not).
#[derive(Default)]
struct Programs {
    /// Start of the current hour slot.
    slot: i64,
    current: ProgramMap,
    /// Frozen once its hour is over: shared with snapshots, not copied.
    previous: Arc<ProgramMap>,
    /// (account, program) pairs in `current`.
    tracked: usize,
    /// Attempts of programs not tracked (more than [`PROGRAMS_TRACKED`]).
    untracked: u64,
    untracked_previous: u64,
}

#[derive(Clone, Default)]
struct ProgramUsage {
    attempts: u64,
    failed: u64,
    service_failed: u64,
    refused: u64,
    cpu_ms: f64,
    read_ms: f64,
    wall_ms: f64,
    last_code: Option<Arc<str>>,
}

/// [`Programs`] under the lock: the previous hour shared, the current one
/// flattened to `(account, program, usage)`.
struct ProgramsCopy {
    since: i64,
    untracked: u64,
    previous: Arc<ProgramMap>,
    rows: Vec<(Arc<str>, Arc<str>, ProgramUsage)>,
}

impl ProgramUsage {
    fn merge(&mut self, o: &ProgramUsage) {
        self.attempts += o.attempts;
        self.failed += o.failed;
        self.service_failed += o.service_failed;
        self.refused += o.refused;
        self.cpu_ms += o.cpu_ms;
        self.read_ms += o.read_ms;
        self.wall_ms += o.wall_ms;
        if o.last_code.is_some() {
            self.last_code.clone_from(&o.last_code);
        }
    }
}

impl Programs {
    fn roll(&mut self, now: i64) {
        let slot = now - now.rem_euclid(HOUR_MS);
        if slot == self.slot {
            return;
        }
        if slot == self.slot + HOUR_MS {
            self.previous = Arc::new(std::mem::take(&mut self.current));
            self.untracked_previous = std::mem::take(&mut self.untracked);
            self.tracked = 0;
        } else if slot > self.slot {
            self.previous = Arc::default();
            self.current.clear();
            self.tracked = 0;
            self.untracked_previous = 0;
            self.untracked = 0;
        } else {
            // A clock step back: count in the current slot.
            return;
        }
        self.slot = slot;
    }

    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        now: i64,
        account: &str,
        program: &str,
        outcome: Ending,
        code: Option<&str>,
        cpu_ms: f64,
        read_ms: f64,
        wall_ms: f64,
    ) {
        self.roll(now);
        let full = self.tracked >= PROGRAMS_TRACKED;
        // Looked up by reference: ids are allocated only for a new program.
        let usage = match self
            .current
            .get_mut(account)
            .and_then(|programs| programs.get_mut(program))
        {
            Some(u) => u,
            None if full => {
                self.untracked += 1;
                return;
            }
            None => {
                self.tracked += 1;
                let programs = match self.current.get_mut(account) {
                    Some(p) => p,
                    None => self.current.entry(Arc::from(account)).or_default(),
                };
                programs.entry(Arc::from(program)).or_default()
            }
        };
        usage.cpu_ms += cpu_ms;
        usage.read_ms += read_ms;
        usage.wall_ms += wall_ms;
        match outcome {
            Ending::Refused => usage.refused += 1,
            Ending::Ok | Ending::Cancelled => usage.attempts += 1,
            other => {
                usage.attempts += 1;
                usage.failed += 1;
                if other.is_service() {
                    usage.service_failed += 1;
                }
                let code = code.unwrap_or(other.name());
                let code = &code[..code.char_indices().nth(64).map_or(code.len(), |(i, _)| i)];
                if usage.last_code.as_deref() != Some(code) {
                    usage.last_code = Some(Arc::from(code));
                }
            }
        }
    }

    /// Flat copy (call [`Programs::roll`] first).
    fn copy(&self) -> ProgramsCopy {
        let mut rows = Vec::with_capacity(self.tracked);
        for (account, programs) in &self.current {
            for (program, u) in programs {
                rows.push((account.clone(), program.clone(), u.clone()));
            }
        }
        ProgramsCopy {
            since: if self.previous.is_empty() && self.untracked_previous == 0 {
                self.slot
            } else {
                self.slot - HOUR_MS
            },
            untracked: self.untracked + self.untracked_previous,
            previous: self.previous.clone(),
            rows,
        }
    }
}

impl ProgramsCopy {
    /// The [`TOP_PROGRAMS`] programs using the most CPU, then those failing
    /// most (each once), with the window they cover. `programCount`:
    /// distinct (account, program) pairs.
    fn report(&self) -> Value {
        let mut all: HashMap<(&str, &str), ProgramUsage> = HashMap::new();
        for (account, programs) in self.previous.iter() {
            for (program, u) in programs {
                all.entry((account, program)).or_default().merge(u);
            }
        }
        for (account, program, u) in &self.rows {
            all.entry((account, program)).or_default().merge(u);
        }
        let count = all.len();
        let mut rows: Vec<((&str, &str), ProgramUsage)> = all.into_iter().collect();
        rows.sort_by(|a, b| {
            b.1.cpu_ms
                .total_cmp(&a.1.cpu_ms)
                .then_with(|| a.0.cmp(&b.0))
        });
        let mut listed: Vec<((&str, &str), ProgramUsage)> =
            rows.iter().take(TOP_PROGRAMS).cloned().collect();
        rows.sort_by(|a, b| {
            (b.1.failed + b.1.refused)
                .cmp(&(a.1.failed + a.1.refused))
                .then_with(|| a.0.cmp(&b.0))
        });
        for row in rows
            .iter()
            .take(TOP_PROGRAMS)
            .filter(|r| r.1.failed + r.1.refused > 0)
        {
            if !listed.iter().any(|l| l.0 == row.0) {
                listed.push(row.clone());
            }
        }
        let round = |v: f64| (v * 10.0).round() / 10.0;
        json!({
            "since": self.since,
            "programCount": count,
            "untracked": self.untracked,
            "top": listed.iter().map(|((account, program), u)| json!({
                "account": account,
                "program": program,
                "attempts": u.attempts,
                "failed": u.failed,
                "serviceFailed": u.service_failed,
                "refused": u.refused,
                "cpuMs": round(u.cpu_ms),
                "readMs": round(u.read_ms),
                "wallMs": round(u.wall_ms),
                "lastCode": u.last_code.as_deref(),
            })).collect::<Vec<_>>(),
        })
    }
}

/// p50 and p95 of execution and read durations over each of
/// [`LATENCY_WINDOWS_MS`] (at most [`TIMINGS`] values sorted per window).
/// `coveredMs`: the time the kept samples reach back (shorter than the
/// window when more attempts ended than are kept).
fn latency(timings: &[(i64, f32, f32)], now: i64) -> Value {
    let pct = |sorted: &[f32], p: f64| -> Value {
        if sorted.is_empty() {
            return Value::Null;
        }
        let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
        json!((f64::from(sorted[i]) * 10.0).round() / 10.0)
    };
    let full = timings.len() >= TIMINGS;
    let oldest = timings.first().map(|t| t.0);
    let windows: Vec<Value> = LATENCY_WINDOWS_MS
        .iter()
        .map(|&window| {
            let since = now - window;
            let (mut wall, mut read): (Vec<f32>, Vec<f32>) = timings
                .iter()
                .filter(|t| t.0 > since)
                .map(|t| (t.1, t.2))
                .unzip();
            wall.sort_by(f32::total_cmp);
            read.sort_by(f32::total_cmp);
            let covered = match oldest {
                Some(o) if full && o > since => now - o,
                _ => window,
            };
            json!({
                "windowMs": window,
                "coveredMs": covered,
                "samples": wall.len(),
                "wallP50Ms": pct(&wall, 0.5),
                "wallP95Ms": pct(&wall, 0.95),
                "readP50Ms": pct(&read, 0.5),
                "readP95Ms": pct(&read, 0.95),
            })
        })
        .collect();
    json!(windows)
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
/// holding `max` are reported as null). `memory.current` includes the page
/// cache, which the kernel reclaims by itself before any OOM kill:
/// `memoryInactiveFileBytes` (`memory.stat`) is the part it frees first,
/// and `memoryCurrent - inactive_file` the usual "working set".
pub fn cgroup_report(root: &Path) -> Value {
    let file = |name: &str| root.join(name);
    if !file("memory.current").exists() {
        return Value::Null;
    }
    json!({
        "memoryBytes": read_number(&file("memory.current")),
        "memoryMaxBytes": read_number(&file("memory.max")),
        "memoryPeakBytes": read_number(&file("memory.peak")),
        "memoryAnonBytes": read_keyed(&file("memory.stat"), "anon"),
        "memoryInactiveFileBytes": read_keyed(&file("memory.stat"), "inactive_file"),
        "oomKills": read_keyed(&file("memory.events"), "oom_kill"),
        "pids": read_number(&file("pids.current")),
        "pidsMax": read_number(&file("pids.max")),
        "cpuUsageUs": read_keyed(&file("cpu.stat"), "usage_usec"),
        "cpuThrottledUs": read_keyed(&file("cpu.stat"), "throttled_usec"),
        // Scheduling periods, and those in which the container hit its CPU
        // limit: their ratio is the share of time it was held back
        // (`throttled_usec / usage_usec` compares wall time with CPU time
        // summed over every core).
        "cpuPeriods": read_keyed(&file("cpu.stat"), "nr_periods"),
        "cpuThrottledPeriods": read_keyed(&file("cpu.stat"), "nr_throttled"),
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
            (Kind::Limit, "account_memory_limit", Ending::Memory),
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
            m.attempt_at(at, "a", "p", "e", Ending::Ok, None, 5.0, 1.0, 0.0);
            m.attempt_at(at + 1, "a", "p", "e", Ending::Memory, None, 1.0, 0.0, 0.0);
            m.attempt_at(at + 2, "a", "p", "", Ending::Refused, None, 0.0, 0.0, 0.0);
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
        before.attempt("a", "p", "e1", Ending::Ok, None, 1.0, 0.0, 0.0);
        before.attempt(
            "a",
            "p",
            "e2",
            Ending::Wall,
            Some("wall_limit"),
            1.0,
            0.0,
            0.0,
        );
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
        after.attempt("a", "p", "e3", Ending::Ok, None, 1.0, 0.0, 0.0);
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
    fn latency_percentiles_cover_the_attempts_that_ran() {
        let m = Monitor::default();
        let now = 2_000_000_000_000;
        assert!(m.report_at(now)["latency"][0]["wallP50Ms"].is_null());
        for i in 1..=100 {
            m.attempt_at(
                now - 1000,
                "a",
                "p",
                "e",
                Ending::Ok,
                None,
                1.0,
                i as f64,
                i as f64 * 10.0,
            );
        }
        // Refused and not started: no duration, not counted.
        m.attempt_at(
            now - 1000,
            "a",
            "p",
            "",
            Ending::Refused,
            None,
            0.0,
            0.0,
            0.0,
        );
        // Older than 15 minutes, inside the hour.
        m.attempt_at(
            now - 30 * 60_000,
            "a",
            "p",
            "e",
            Ending::Ok,
            None,
            1.0,
            0.0,
            99_999.0,
        );
        let latency = m.report_at(now)["latency"].clone();
        let short = &latency[0];
        assert_eq!(short["samples"], 100);
        assert_eq!(short["wallP50Ms"], 510.0);
        assert_eq!(short["wallP95Ms"], 950.0);
        assert_eq!(short["readP95Ms"], 95.0);
        assert_eq!(short["coveredMs"], 15 * 60_000);
        assert_eq!(latency[1]["samples"], 101);
        assert_eq!(latency[1]["wallP95Ms"], 960.0);
        // Bounded: beyond TIMINGS the oldest go, and the window says how far back it reaches.
        for _ in 0..TIMINGS {
            m.attempt_at(now - 500, "a", "p", "e", Ending::Ok, None, 1.0, 0.0, 1.0);
        }
        let latency = m.report_at(now)["latency"].clone();
        assert_eq!(latency[1]["samples"], TIMINGS);
        assert_eq!(latency[1]["coveredMs"], 500);
        let trend = m.report_at(now)["trend"].clone();
        assert!(trend[0]["wallMs"].as_f64().unwrap() > 0.0);
    }

    #[test]
    fn programs_are_ranked_over_one_to_two_hours() {
        let m = Monitor::default();
        let hour = 2_000_000_000_000 - 2_000_000_000_000 % HOUR_MS;
        m.attempt_at(hour - 10, "a", "old", "e", Ending::Ok, None, 5.0, 0.0, 1.0);
        m.attempt_at(
            hour + 10,
            "a",
            "busy",
            "e",
            Ending::Ok,
            None,
            900.0,
            3.0,
            1.0,
        );
        m.attempt_at(
            hour + 11,
            "a",
            "busy",
            "e",
            Ending::Ok,
            None,
            100.0,
            0.0,
            1.0,
        );
        m.attempt_at(
            hour + 12,
            "b",
            "bad",
            "e",
            Ending::Sandbox,
            Some("sandbox_crashed"),
            1.0,
            0.0,
            1.0,
        );
        m.attempt_at(
            hour + 13,
            "b",
            "full",
            "",
            Ending::Refused,
            None,
            0.0,
            0.0,
            0.0,
        );
        let p = m.report_at(hour + 20)["programs"].clone();
        assert_eq!(p["since"], hour - HOUR_MS);
        assert_eq!(p["programCount"], 4);
        let top = p["top"].as_array().unwrap();
        assert_eq!(top[0]["program"], "busy");
        assert_eq!(top[0]["cpuMs"], 1000.0);
        let bad = top.iter().find(|r| r["program"] == "bad").unwrap();
        assert_eq!(
            (bad["serviceFailed"].as_u64(), bad["lastCode"].as_str()),
            (Some(1), Some("sandbox_crashed"))
        );
        assert!(
            top.iter()
                .any(|r| r["program"] == "full" && r["refused"] == 1)
        );
        // Two hours later the old hour is gone, the last one stays.
        let later = m.report_at(hour + HOUR_MS + 5)["programs"].clone();
        assert_eq!(later["programCount"], 4 - 1);
        let gone = m.report_at(hour + 3 * HOUR_MS)["programs"].clone();
        assert_eq!(gone["programCount"], 0);
        assert_eq!(gone["since"], hour + 3 * HOUR_MS);
    }

    #[test]
    fn average_durations_count_only_attempts_that_ran() {
        let m = Monitor::default();
        let now = 2_000_000_000_000 - 2_000_000_000_000 % BUCKET_MS + 10;
        m.attempt_at(now, "a", "p", "e", Ending::Ok, None, 1.0, 0.0, 1000.0);
        m.attempt_at(now, "a", "p", "e", Ending::Ok, None, 1.0, 0.0, 3000.0);
        // Cancelled before starting, and refused: no duration.
        m.attempt_at(now, "a", "p", "e", Ending::Cancelled, None, 0.0, 0.0, 0.0);
        m.attempt_at(now, "a", "p", "", Ending::Refused, None, 0.0, 0.0, 0.0);
        let trend = m.report_at(now)["trend"].clone();
        assert_eq!(trend[0]["attempts"], 3);
        assert_eq!(trend[0]["ranAttempts"], 2);
        assert_eq!(trend[0]["wallMs"], 4000.0);
        // Saved before `ranAttempts` existed: unknown, and kept unknown.
        let old: Bucket =
            serde_json::from_value(json!({"t": now - BUCKET_MS, "attempts": 4})).unwrap();
        assert_eq!(old.ran_attempts, None);
        assert!(
            serde_json::to_value(&old)
                .unwrap()
                .get("ranAttempts")
                .is_none()
        );
        // An old bucket summed with this process' one counts what this
        // process ran.
        let same = Bucket {
            t: now - now.rem_euclid(BUCKET_MS),
            attempts: 9,
            ..Bucket::default()
        };
        m.restore(vec![old, same], Vec::new());
        let trend = m.report_at(now)["trend"].clone();
        assert!(trend[0].get("ranAttempts").is_none());
        assert_eq!(trend[1]["ranAttempts"], 2);
        assert_eq!(trend[1]["attempts"], 12);
    }

    #[test]
    fn a_program_already_tracked_is_found_by_reference() {
        let mut p = Programs::default();
        let now = 2_000_000_000_000;
        for _ in 0..3 {
            p.add(now, "a", "x", Ending::Program, Some("boom"), 1.0, 0.0, 1.0);
        }
        p.add(now, "a", "y", Ending::Ok, None, 1.0, 0.0, 1.0);
        p.add(now, "b", "x", Ending::Ok, None, 1.0, 0.0, 1.0);
        assert_eq!(p.tracked, 3);
        assert_eq!(p.current.len(), 2);
        let code = p.current["a"]["x"].last_code.clone().unwrap();
        p.add(now, "a", "x", Ending::Program, Some("boom"), 1.0, 0.0, 1.0);
        // Same code: the shared one is kept, nothing allocated.
        assert!(Arc::ptr_eq(
            &code,
            p.current["a"]["x"].last_code.as_ref().unwrap()
        ));
        assert_eq!(p.current["a"]["x"].attempts, 4);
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
            dir.path().join("memory.stat"),
            "anon 600\nfile 400\nactive_file 150\ninactive_file 250\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("memory.events"),
            "low 0\nhigh 0\nmax 3\noom 1\noom_kill 2\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("cpu.stat"),
            "usage_usec 77\nnr_periods 40\nnr_throttled 4\nthrottled_usec 5\n",
        )
        .unwrap();
        let report = cgroup_report(dir.path());
        assert_eq!(report["memoryBytes"], 1000);
        assert_eq!(report["memoryMaxBytes"], Value::Null);
        assert_eq!(report["memoryAnonBytes"], 600);
        assert_eq!(report["memoryInactiveFileBytes"], 250);
        assert_eq!(report["oomKills"], 2);
        assert_eq!(report["cpuUsageUs"], 77);
        assert_eq!(report["cpuThrottledUs"], 5);
        assert_eq!(
            (
                report["cpuPeriods"].as_u64(),
                report["cpuThrottledPeriods"].as_u64()
            ),
            (Some(40), Some(4))
        );
    }
}

#[cfg(test)]
mod lock_bench {
    use super::*;

    /// Synthetic worst case: 2 × PROGRAMS_TRACKED programs over two hours,
    /// TIMINGS durations, full trend and rings. Prints the median time the
    /// snapshot holds the monitor's lock, and of one attempt end.
    #[test]
    #[ignore]
    fn lock_hold_worst_case() {
        let m = Monitor::default();
        let hour = 2_000_000_000_000 - 2_000_000_000_000 % HOUR_MS;
        for (slot, base) in [(hour - HOUR_MS, 0), (hour, PROGRAMS_TRACKED)] {
            for i in 0..PROGRAMS_TRACKED {
                let n = base + i;
                m.attempt_at(
                    slot + 1 + (i as i64 % 1000),
                    &format!("account-{:06}", n / 4),
                    &format!("program-{n:06}"),
                    "exec",
                    if n % 7 == 0 {
                        Ending::Program
                    } else {
                        Ending::Ok
                    },
                    Some("program_error"),
                    (n % 977) as f64,
                    3.0,
                    40.0 + (n % 1000) as f64,
                );
            }
        }
        let now = hour + 30 * 60_000;
        for i in 0..TIMINGS {
            m.attempt_at(
                now - 1000 - i as i64,
                "account-000001",
                "program-000004",
                "e",
                Ending::Ok,
                None,
                1.0,
                (i % 13) as f64,
                (i * 7919 % 10_007) as f64,
            );
        }
        let mut hold = Vec::new();
        for _ in 0..31 {
            let t = std::time::Instant::now();
            let v = m.report_hold_at(now);
            hold.push(t.elapsed().as_secs_f64() * 1000.0);
            std::hint::black_box(v);
        }
        hold.sort_by(f64::total_cmp);
        let mut add = Vec::new();
        for _ in 0..31 {
            let t = std::time::Instant::now();
            for _ in 0..1000 {
                m.attempt_at(
                    now,
                    "account-000001",
                    "program-000004",
                    "e",
                    Ending::Ok,
                    None,
                    1.0,
                    1.0,
                    5.0,
                );
            }
            add.push(t.elapsed().as_secs_f64() * 1000.0);
        }
        add.sort_by(f64::total_cmp);
        eprintln!(
            "LOCKBENCH snapshot lock hold median {:.3} ms (min {:.3}, max {:.3}); 1000 attempt ends median {:.3} ms",
            hold[15], hold[0], hold[30], add[15]
        );
    }
}
