//! `GET /admin/snapshot`: the operator's view of the service. Fetched on
//! demand only, while an admin has the dashboard page open (Convex action ->
//! gateway `/internal/funrun/snapshot` -> here, every ~15 s); nothing is
//! pushed or stored elsewhere. Never proxied to users (see `server.rs`).
//!
//! Cheap to build, whatever the number of accounts: in-memory state, the
//! active jobs, the daily totals (`measurement_days`, one row a day), the
//! top of today (today's index entries) and of the last 30 days
//! (`measurement_recent`, one row per account, ranked by an index), the
//! days of at most
//! [`LIVE_CANDIDATES`] + 2 × [`TOP_ACCOUNTS`] accounts, the last process
//! starts, and a few `/proc` and cgroup files. The [`TOP_ACCOUNTS`] busiest
//! accounts are listed; `otherAccounts` is the daily totals minus them.
//! The HTTP route also caches it for [`CACHE_MS`] (`server.rs`).
//!
//! Added later, all from memory or from rows already read (an older
//! dashboard ignores them, a newer one shows "not available" without them):
//! `latency` (p50/p95 of execution and read durations, [`crate::monitor`]),
//! `programs` (the busiest and most failing programs of the last 1 to 2
//! hours, in memory),
//! `heldReads` (held execution reads, [`crate::exec_wait`]), `upstream`
//! (calls to the data service, [`crate::upstream::Upstream::health`]),
//! `capacity.oldestReadyAt` (oldest job waiting to run, same query as the
//! queues), `capacity.sandboxesStarted`, `config.sandboxSwitches` (the read
//! path, decoder and batching variables the sandboxes run with) and the
//! held-read caps in `config`. Then: `capacity.runnable` / `heldBack` and
//! per account `ready`, `oldestReadyAt`, `heldBy` (due jobs that could start
//! now versus those their account's own limits hold back, [`split_ready`]).
//! See docs/DEPLOY.md, "page admin".
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};

use crate::engine::Engine;
use crate::error::Result;
use crate::model::now_ms;
use crate::monitor::EndingCounts;
use crate::sandbox::{SandboxInfo, rss_bytes};
use crate::store::{DayUsage, ReadyGroup, Store, utc_day};

/// Accounts listed one by one.
pub const TOP_ACCOUNTS: usize = 25;
/// Sandboxes listed (largest resident memory first).
pub const TOP_SANDBOXES: usize = 64;
const DAY_MS: i64 = 86_400_000;
/// Process starts listed (restarts and downtime).
pub const STARTS: u32 = 20;
/// Accounts with live work (running, queued, waiting, a sandbox) considered
/// for the list, busiest first.
pub const LIVE_CANDIDATES: usize = 200;
/// The route reuses a snapshot this long (several admin tabs, retries).
pub const CACHE_MS: u64 = 10_000;
/// Version of the snapshot's shape (the gateway passes it through).
pub const SCHEMA: u32 = 1;

#[derive(Clone, Debug, Default)]
struct Usage {
    cpu_ms: f64,
    wall_ms: f64,
    read_ms: f64,
    read_bytes: u64,
    output_bytes: u64,
    outcomes: EndingCounts,
}

impl Usage {
    fn add(&mut self, day: &DayUsage) {
        self.cpu_ms += day.cpu_ms;
        self.wall_ms += day.wall_ms;
        self.read_ms += day.read_ms;
        self.read_bytes += day.read_bytes;
        self.output_bytes += day.output_bytes;
        self.outcomes.merge(&day.outcomes);
    }

    /// `self - other`, never below zero (the "others" line: totals minus
    /// the listed accounts).
    fn minus(&self, other: &Usage) -> Usage {
        let mut outcomes = self.outcomes;
        for (a, b) in outcomes.0.iter_mut().zip(other.outcomes.0) {
            *a = a.saturating_sub(b);
        }
        Usage {
            cpu_ms: (self.cpu_ms - other.cpu_ms).max(0.0),
            wall_ms: (self.wall_ms - other.wall_ms).max(0.0),
            read_ms: (self.read_ms - other.read_ms).max(0.0),
            read_bytes: self.read_bytes.saturating_sub(other.read_bytes),
            output_bytes: self.output_bytes.saturating_sub(other.output_bytes),
            outcomes,
        }
    }

    fn merge(&mut self, other: &Usage) {
        self.cpu_ms += other.cpu_ms;
        self.wall_ms += other.wall_ms;
        self.read_ms += other.read_ms;
        self.read_bytes += other.read_bytes;
        self.output_bytes += other.output_bytes;
        self.outcomes.merge(&other.outcomes);
    }

    fn to_json(&self) -> Value {
        let round = |v: f64| (v * 10.0).round() / 10.0;
        json!({
            "attempts": self.outcomes.attempts(),
            "cpuMs": round(self.cpu_ms),
            "wallMs": round(self.wall_ms),
            "readMs": round(self.read_ms),
            "readBytes": self.read_bytes,
            "outputBytes": self.output_bytes,
            "outcomes": self.outcomes.to_json(),
        })
    }
}

/// Why the scheduler leaves an account's due jobs queued on purpose (the
/// account's own limits, not the service's): see `Engine::schedule`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum HeldBy {
    /// The account already runs its `parallel_executions`.
    AccountParallel,
    /// A replay job, the account's replay slots are taken.
    ReplaySlots,
    /// The program is being deployed.
    Deploying,
    /// The gateway refuses the account (disabled, unknown).
    Refused,
}

impl HeldBy {
    const ALL: [HeldBy; 4] = [
        HeldBy::AccountParallel,
        HeldBy::ReplaySlots,
        HeldBy::Deploying,
        HeldBy::Refused,
    ];
    fn name(self) -> &'static str {
        match self {
            HeldBy::AccountParallel => "accountParallel",
            HeldBy::ReplaySlots => "replaySlots",
            HeldBy::Deploying => "deploying",
            HeldBy::Refused => "refused",
        }
    }
}

/// Due jobs of one account: how many, the oldest, and how many the
/// account's own limits hold back (by reason).
#[derive(Default)]
struct Ready {
    jobs: u64,
    oldest: Option<i64>,
    held: [u64; 4],
}

impl Ready {
    /// The reason holding back most of the account's jobs.
    fn held_by(&self) -> Option<HeldBy> {
        HeldBy::ALL
            .iter()
            .copied()
            .filter(|h| self.held[*h as usize] > 0)
            .max_by_key(|h| self.held[*h as usize])
    }
}

/// Splits the due jobs into those that could start now (only the service's
/// own capacity stands in the way: execution slots, sandboxes, a gateway
/// that does not answer) and those held back by their account's limits.
/// From memory only: the running attempts, the deployments, the cached
/// gateway verdicts (never looked up from here).
fn split_ready(
    engine: &Engine,
    live: &crate::engine::LiveCounts,
    groups: &[ReadyGroup],
) -> (Value, HashMap<String, Ready>) {
    let parallel = engine.options.account.parallel_executions as usize;
    let replay_parallel = engine.options.replay.parallel as usize;
    let mut per: HashMap<String, Ready> = HashMap::new();
    let mut runnable = (0u64, None::<i64>, HashSet::<&str>::new());
    let mut held = [0u64; 4];
    let mut refused: HashMap<&str, bool> = HashMap::new();
    for g in groups {
        let account = g.account.as_str();
        // A gateway that does not answer (`authorization_unavailable`) is
        // the service's problem: those jobs count as runnable.
        let is_refused =
            *refused
                .entry(account)
                .or_insert_with(|| match engine.verdicts.peek(account) {
                    Some(Ok(allowed)) => !allowed,
                    Some(Err(f)) => f.kind() != crate::error::Kind::Infrastructure,
                    None => false,
                });
        let reason = if is_refused {
            Some(HeldBy::Refused)
        } else if live.running.get(account).copied().unwrap_or(0) >= parallel {
            Some(HeldBy::AccountParallel)
        } else if g.replay && live.replaying.get(account).copied().unwrap_or(0) >= replay_parallel {
            Some(HeldBy::ReplaySlots)
        } else if live
            .deploying_programs
            .contains(&(g.account.clone(), g.program.clone()))
        {
            Some(HeldBy::Deploying)
        } else {
            None
        };
        let r = per.entry(g.account.clone()).or_default();
        r.jobs += g.jobs;
        r.oldest = Some(
            r.oldest
                .map_or(g.oldest_ready_at, |o| o.min(g.oldest_ready_at)),
        );
        match reason {
            Some(h) => {
                r.held[h as usize] += g.jobs;
                held[h as usize] += g.jobs;
            }
            None => {
                runnable.0 += g.jobs;
                runnable.1 = Some(
                    runnable
                        .1
                        .map_or(g.oldest_ready_at, |o| o.min(g.oldest_ready_at)),
                );
                runnable.2.insert(account);
            }
        }
    }
    let mut held_json = serde_json::Map::new();
    for h in HeldBy::ALL {
        held_json.insert(h.name().into(), held[h as usize].into());
    }
    let v = json!({
        "runnable": {"jobs": runnable.0, "accounts": runnable.2.len(), "oldestAt": runnable.1},
        "heldBack": held_json,
    });
    (v, per)
}

#[derive(Default)]
struct Account {
    running: u64,
    waiting: u64,
    queued: u64,
    workflows: u64,
    ready: Option<Ready>,
    sandbox: Option<SandboxInfo>,
    today: Usage,
    month: Usage,
    /// Outcomes per UTC day over the 30 days (the dashboard's sparklines).
    daily: Vec<(String, EndingCounts)>,
}

impl Account {
    fn load(&self) -> (u64, bool) {
        (
            self.running + self.queued + self.waiting,
            self.sandbox.is_some(),
        )
    }

    fn rank(&self) -> (u64, bool, u64, u64, u64) {
        (
            self.running + self.queued + self.waiting,
            self.sandbox.is_some(),
            self.today.outcomes.attempts(),
            self.month.outcomes.attempts(),
            self.month.cpu_ms as u64,
        )
    }
}

/// The snapshot. `now` is passed for tests.
pub fn snapshot(engine: &Engine) -> Result<Value> {
    snapshot_at(engine, now_ms())
}

/// [`snapshot`] plus the history export's per-request limits (they live in
/// the HTTP layer, not in the engine; there is no daily export budget).
pub fn snapshot_with(
    engine: &Engine,
    export: Option<&crate::export::ExportLimits>,
) -> Result<Value> {
    let mut v = snapshot_at(engine, now_ms())?;
    if let Some(l) = export {
        v["exports"]["limits"] = json!({
            "maxHours": l.max_hours,
            "maxBytes": l.max_bytes,
            "readMs": l.read_ms,
            "global": l.global,
        });
        v["exports"]["enabled"] = true.into();
    }
    Ok(v)
}

/// Keeps the `limit` rows of `rows` with the largest `key` (then account),
/// and the number of rows left out.
fn top_by(rows: Vec<Value>, key: impl Fn(&Value) -> i64, limit: usize) -> (Vec<Value>, usize) {
    let mut rows = rows;
    rows.sort_by(|a, b| {
        key(b)
            .cmp(&key(a))
            .then_with(|| a["account"].as_str().cmp(&b["account"].as_str()))
    });
    let others = rows.len().saturating_sub(limit);
    rows.truncate(limit);
    (rows, others)
}

/// User storage, webhook queues, replays and exports: the parts other
/// features add to the snapshot. Each is bounded to [`TOP_ACCOUNTS`] accounts.
fn features(engine: &Engine, now: i64, today: &str) -> Result<Value> {
    let storage = match &engine.storage {
        None => json!({"enabled": false}),
        Some(st) => {
            let all = st.usage_all()?;
            // One row per (account, area): summed per account, areas kept.
            let mut per: BTreeMap<String, Value> = BTreeMap::new();
            for r in all["accounts"].as_array().into_iter().flatten() {
                let id = r["account"].as_str().unwrap_or_default().to_string();
                let e = per.entry(id.clone()).or_insert_with(
                    || json!({"account": id, "committedBytes": 0, "objects": 0, "areas": {}}),
                );
                let bytes = r["committedBytes"].as_i64().unwrap_or(0);
                e["committedBytes"] = (e["committedBytes"].as_i64().unwrap_or(0) + bytes).into();
                e["objects"] = (e["objects"].as_i64().unwrap_or(0)
                    + r["objects"].as_i64().unwrap_or(0))
                .into();
                let area = r["area"].as_str().unwrap_or("?").to_string();
                e["areas"][area] = bytes.into();
            }
            let accounts = per.len();
            let (top, others) = top_by(
                per.into_values().collect(),
                |v| v["committedBytes"].as_i64().unwrap_or(0),
                TOP_ACCOUNTS,
            );
            json!({
                "enabled": true,
                "committedBytes": all["committedBytes"],
                "ledgerBytes": all["ledgerBytes"],
                "diskCapBytes": all["diskCapBytes"],
                "durableReserveBytes": all["durableReserveBytes"],
                "usedFraction": all["usedFraction"],
                // Over 90 % of the cap (`storage_near_cap` is logged too).
                "nearCap": all["nearCap"],
                "accountCount": accounts,
                "accounts": top,
                "otherAccounts": others,
            })
        }
    };
    let (webhooks, replays, exports) = engine.db.read(|s: &Store| {
        Ok((
            s.webhook_summary(now)?,
            s.admin_replays(now - now.rem_euclid(DAY_MS), TOP_ACCOUNTS)?,
            s.admin_exports(today, TOP_ACCOUNTS)?,
        ))
    })?;
    let hooks = webhooks.as_array().cloned().unwrap_or_default();
    let sum = |k: &str| {
        hooks
            .iter()
            .map(|h| h[k].as_i64().unwrap_or(0))
            .sum::<i64>()
    };
    let (pending, failed, dropped) = (sum("pending"), sum("failed"), sum("dropped"));
    let slow = hooks.iter().filter(|h| h["slow"] == true).count();
    let oldest = hooks
        .iter()
        .filter_map(|h| h["oldestPendingAgeMs"].as_i64())
        .max();
    let configured = hooks.len();
    let (top, others) = top_by(
        hooks,
        |h| h["pending"].as_i64().unwrap_or(0) * 1_000_000 + h["failed"].as_i64().unwrap_or(0),
        TOP_ACCOUNTS,
    );
    let mut exports = exports;
    exports["enabled"] = false.into();
    exports["limits"] = Value::Null;
    Ok(json!({
        "storage": storage,
        "webhooks": {
            "configured": configured,
            "pending": pending,
            "failed": failed,
            "dropped": dropped,
            "slowAccounts": slow,
            "oldestPendingAgeMs": oldest,
            "accounts": top,
            "otherAccounts": others,
        },
        "replays": {
            "limits": {
                "concurrent": engine.options.replay.concurrent,
                "global": engine.options.replay.global,
                "cpuMs": engine.options.replay.cpu_ms,
                "readBytes": engine.options.replay.read_bytes,
                "maxDeliveries": engine.options.replay.max_deliveries,
                "maxEvents": engine.options.replay.max_events,
            },
            "active": replays["active"],
            "startedToday": replays["startedToday"],
            "accounts": replays["accounts"],
        },
        "exports": exports,
    }))
}

pub fn snapshot_at(engine: &Engine, now: i64) -> Result<Value> {
    let today = utc_day(now);
    let month_start = utc_day(now - 29 * DAY_MS);
    let live = engine.live_counts();
    let mut sandboxes = engine.pool.infos();
    let pool = engine.pool.config();
    let options = &engine.options;

    let (queues, ready_groups) = engine
        .db
        .read(|s| Ok((s.admin_queues(now)?, s.admin_ready(now)?)))?;
    let (ready_split, ready_per) = split_ready(engine, &live, &ready_groups);
    // Accounts with live work, from memory and the active jobs.
    let mut accounts: HashMap<String, Account> = HashMap::new();
    for q in &queues {
        let a = accounts.entry(q.account.clone()).or_default();
        a.queued = q.queued;
        a.workflows = q.workflows;
    }
    for (account, n) in &live.running {
        accounts.entry(account.clone()).or_default().running = *n as u64;
    }
    for (account, n) in &live.waiting {
        if *n > 0 {
            accounts.entry(account.clone()).or_default().waiting = u64::from(*n);
        }
    }
    for sandbox in &sandboxes {
        accounts.entry(sandbox.account.clone()).or_default().sandbox = Some(sandbox.clone());
    }
    for (account, r) in ready_per {
        accounts.entry(account).or_default().ready = Some(r);
    }
    let mut live_ranked: Vec<(&String, (u64, bool))> =
        accounts.iter().map(|(id, a)| (id, a.load())).collect();
    live_ranked.sort_by(|(x, a), (y, b)| b.cmp(a).then_with(|| x.cmp(y)));
    let mut candidates: Vec<String> = live_ranked
        .iter()
        .take(LIVE_CANDIDATES)
        .map(|(id, _)| (*id).clone())
        .collect();
    let live_ids: Vec<String> = accounts.keys().cloned().collect();

    struct Read {
        days: Vec<DayUsage>,
        starts: Vec<Value>,
        measured: u64,
        unmeasured_live: u64,
        usage: Vec<(String, Vec<DayUsage>)>,
    }
    let read = engine.db.read(|s: &Store| {
        let days = s.admin_days(&utc_day(now - 30 * DAY_MS))?;
        let top_today = s.admin_top_today(&today, TOP_ACCOUNTS)?;
        let (top_month, measured) = s.admin_top_recent(&month_start, TOP_ACCOUNTS)?;
        for id in top_today.into_iter().chain(top_month) {
            if !candidates.contains(&id) {
                candidates.push(id);
            }
        }
        let mut unmeasured_live = 0;
        for id in &live_ids {
            if !s.measured_since(id, &month_start)? {
                unmeasured_live += 1;
            }
        }
        let mut usage = Vec::with_capacity(candidates.len());
        for id in &candidates {
            usage.push((id.clone(), s.admin_account_days(id, &month_start)?));
        }
        Ok(Read {
            days,
            starts: s.ops_starts(STARTS)?,
            measured,
            unmeasured_live,
            usage,
        })
    })?;
    let starts = read.starts;
    for (id, days) in &read.usage {
        let a = accounts.entry(id.clone()).or_default();
        for day in days {
            a.month.add(day);
            a.daily.push((day.day.clone(), day.outcomes));
            if day.day == today {
                a.today.add(day);
            }
        }
    }
    let mut total_today = Usage::default();
    let mut total_month = Usage::default();
    let mut per_day: BTreeMap<String, Usage> = BTreeMap::new();
    for day in &read.days {
        per_day.entry(day.day.clone()).or_default().add(day);
        if day.day >= month_start {
            total_month.add(day);
        }
        if day.day == today {
            total_today.add(day);
        }
    }

    let account_count = (read.measured + read.unmeasured_live) as usize;
    let mut ranked: Vec<(String, Account)> = accounts.into_iter().collect();
    ranked.sort_by(|(x, a), (y, b)| b.rank().cmp(&a.rank()).then_with(|| x.cmp(y)));
    let others = ranked.split_off(ranked.len().min(TOP_ACCOUNTS));
    let listed: Vec<Value> = ranked
        .iter()
        .map(|(id, a)| {
            json!({
                "account": id,
                "running": a.running,
                "waiting": a.waiting,
                "queued": a.queued,
                "workflows": a.workflows,
                // Due jobs, the oldest one's time, and the account limit
                // holding most of them back (null: none held back).
                "ready": a.ready.as_ref().map_or(0, |r| r.jobs),
                "oldestReadyAt": a.ready.as_ref().and_then(|r| r.oldest),
                "heldBy": a.ready.as_ref().and_then(Ready::held_by).map(HeldBy::name),
                "sandbox": a.sandbox.as_ref().map(|s| json!({
                    "rssBytes": s.rss_bytes,
                    "idleMs": s.idle_ms,
                    "active": s.active,
                    "startedAt": s.started_at,
                    "bundles": s.bundles,
                })),
                "today": a.today.to_json(),
                "month": a.month.to_json(),
                "daily": a.daily.iter().map(|(day, o)| json!({ "day": day, "outcomes": o.to_json() })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let other_count = account_count.saturating_sub(ranked.len());
    let other_accounts = if other_count == 0 {
        Value::Null
    } else {
        let mut listed_today = Usage::default();
        let mut listed_month = Usage::default();
        for (_, a) in &ranked {
            listed_today.merge(&a.today);
            listed_month.merge(&a.month);
        }
        let (mut running, mut queued, mut waiting, mut sandboxes_n) = (0, 0, 0, 0);
        for (_, a) in &others {
            running += a.running;
            queued += a.queued;
            waiting += a.waiting;
            sandboxes_n += u64::from(a.sandbox.is_some());
        }
        json!({
            "accounts": other_count,
            "running": running,
            "waiting": waiting,
            "queued": queued,
            "sandboxes": sandboxes_n,
            "today": total_today.minus(&listed_today).to_json(),
            "month": total_month.minus(&listed_month).to_json(),
        })
    };

    let sandbox_count = sandboxes.len();
    let rss_total: u64 = sandboxes.iter().map(|s| s.rss_bytes).sum();
    sandboxes.sort_by(|a, b| b.rss_bytes.cmp(&a.rss_bytes));
    sandboxes.truncate(TOP_SANDBOXES);
    let active_accounts: HashSet<&String> = live.running.keys().collect();
    let queued: u64 = queues.iter().map(|q| q.queued).sum();
    let workflows: u64 = queues.iter().map(|q| q.workflows).sum();
    let oldest_ready_at = queues.iter().filter_map(|q| q.oldest_ready_at).min();
    // The sandboxes' environment holds paths and switches only (no secret:
    // it is cleared and rebuilt by `main.rs`); only the forwarded switches
    // are shown.
    let switches: serde_json::Map<String, Value> = pool
        .env
        .iter()
        .filter(|(k, _)| crate::sandbox::FORWARDED_ENV.contains(&k.as_str()))
        .map(|(k, v)| {
            (
                k.clone(),
                Value::from(v.chars().take(64).collect::<String>()),
            )
        })
        .collect();
    let running: usize = live.running.values().sum();
    let waiting: u32 = live.waiting.values().sum();

    let mut features = features(engine, now, &today)?;
    let monitor = &engine.monitor;
    let mut report = monitor.report();
    let take = |key: &str, report: &mut Value| report.get_mut(key).map(Value::take);
    Ok(json!({
        "schema": SCHEMA,
        "now": now,
        "version": monitor.version,
        "startedAt": monitor.started_ms,
        "uptimeMs": now - monitor.started_ms,
        "starts": starts,
        "health": {
            "stopping": live.stopping,
            "probe": take("probe", &mut report),
            "upstream": engine.upstream.health(),
            "liveIndex": take("liveIndex", &mut report),
        },
        "config": {
            "maxSandboxes": pool.max_processes,
            "maxRunning": options.max_running,
            "maxWaiting": (options.max_running / 2).max(1),
            "sandboxRssBytes": pool.rss_bytes,
            "sandboxIdleMs": pool.idle_ms,
            "accountParallel": options.account.parallel_executions,
            "accountQueued": options.account.queued_executions,
            "execCpuMs": options.exec.cpu_ms,
            "execWallMs": options.exec.wall_ms,
            "execReadMs": options.exec.read_ms,
            "execReadBytes": options.exec.read_bytes,
            "readLimitMode": options.read_limit_mode.as_str(),
            "execReadWaitMs": options.exec.read_wait_ms,
            "execReadCallWaitMs": options.exec.read_call_wait_ms,
            "execHeapBytes": options.exec.heap_bytes,
            "workflowCpuMs": options.account.workflow_cpu_ms,
            "workflowReadMs": options.account.workflow_read_ms,
            "workflowReadBytes": options.account.workflow_read_bytes,
            "heldReadsMax": options.wait.max_held,
            "heldReadsPerAccount": options.wait.max_held_per_account,
            "sandboxSwitches": switches,
        },
        "capacity": {
            "sandboxes": sandbox_count,
            "sandboxesRssBytes": rss_total,
            "running": running,
            "runningAccounts": active_accounts.len(),
            "waiting": waiting,
            "queued": queued,
            "workflows": workflows,
            "deploying": live.deploying,
            "oldestReadyAt": oldest_ready_at,
            // Of the due jobs: those that could start now (the service's
            // health signal) and those their account's limits hold back.
            "runnable": ready_split["runnable"],
            "heldBack": ready_split["heldBack"],
            "sandboxesStarted": engine.pool.spawned.load(std::sync::atomic::Ordering::Relaxed),
            "dbBytes": engine.db.file_bytes(),
            "processRssBytes": rss_bytes(std::process::id()),
            "cgroup": monitor.cgroup(),
        },
        "sandboxes": sandboxes,
        "accountCount": account_count,
        "accounts": listed,
        "otherAccounts": other_accounts,
        "days": per_day.iter().map(|(day, u)| {
            let mut v = u.to_json();
            v["day"] = day.clone().into();
            v
        }).collect::<Vec<_>>(),
        "latency": take("latency", &mut report),
        "programs": take("programs", &mut report),
        "heldReads": engine.db.watchers().admin(),
        "totals": take("totals", &mut report),
        "incidentCounts": take("incidentCounts", &mut report),
        "trend": take("trend", &mut report),
        "failures": take("failures", &mut report),
        "serviceFailures": take("serviceFailures", &mut report),
        "incidents": take("incidents", &mut report),
        "storage": features["storage"].take(),
        "webhooks": features["webhooks"].take(),
        "replays": features["replays"].take(),
        "exports": features["exports"].take(),
    }))
}
