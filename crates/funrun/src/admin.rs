//! `GET /admin/snapshot`: the operator's view of the service. Fetched on
//! demand only, while an admin has the dashboard page open (Convex action ->
//! gateway `/internal/funrun/snapshot` -> here, every ~15 s); nothing is
//! pushed or stored elsewhere. Never proxied to users (see `server.rs`).
//!
//! Cheap to build: in-memory state, three indexed queries (active jobs; the
//! last 31 days of measurements; the last process starts) and a few `/proc`
//! and cgroup files. Bounded
//! whatever the number of accounts: the [`TOP_ACCOUNTS`] busiest are listed,
//! the others summed into `otherAccounts`.
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};

use crate::engine::Engine;
use crate::error::Result;
use crate::model::now_ms;
use crate::monitor::EndingCounts;
use crate::sandbox::{SandboxInfo, rss_bytes};
use crate::store::{DayUsage, utc_day};

/// Accounts listed one by one.
pub const TOP_ACCOUNTS: usize = 25;
/// Sandboxes listed (largest resident memory first).
pub const TOP_SANDBOXES: usize = 64;
const DAY_MS: i64 = 86_400_000;
/// Process starts listed (restarts and downtime).
pub const STARTS: u32 = 20;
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

#[derive(Default)]
struct Account {
    running: u64,
    waiting: u64,
    queued: u64,
    workflows: u64,
    sandbox: Option<SandboxInfo>,
    today: Usage,
    month: Usage,
}

impl Account {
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

pub fn snapshot_at(engine: &Engine, now: i64) -> Result<Value> {
    let today = utc_day(now);
    let month_start = utc_day(now - 29 * DAY_MS);
    let (queues, days, starts) = engine.db.read(|s| {
        Ok((
            s.admin_queues()?,
            s.admin_usage(&utc_day(now - 30 * DAY_MS))?,
            s.ops_starts(STARTS)?,
        ))
    })?;
    let live = engine.live_counts();
    let mut sandboxes = engine.pool.infos();
    let pool = engine.pool.config();
    let options = &engine.options;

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
    let mut per_day: BTreeMap<String, Usage> = BTreeMap::new();
    for day in &days {
        per_day.entry(day.day.clone()).or_default().add(day);
        if day.day < month_start {
            continue;
        }
        let a = accounts.entry(day.account.clone()).or_default();
        a.month.add(day);
        if day.day == today {
            a.today.add(day);
        }
    }

    let mut ranked: Vec<(String, Account)> = accounts.into_iter().collect();
    ranked.sort_by(|(x, a), (y, b)| b.rank().cmp(&a.rank()).then_with(|| x.cmp(y)));
    let account_count = ranked.len();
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
                "sandbox": a.sandbox.as_ref().map(|s| json!({
                    "rssBytes": s.rss_bytes,
                    "idleMs": s.idle_ms,
                    "active": s.active,
                    "startedAt": s.started_at,
                    "bundles": s.bundles,
                })),
                "today": a.today.to_json(),
                "month": a.month.to_json(),
            })
        })
        .collect();
    let other_accounts = if others.is_empty() {
        Value::Null
    } else {
        let mut today = Usage::default();
        let mut month = Usage::default();
        let (mut running, mut queued, mut waiting, mut sandboxes_n) = (0, 0, 0, 0);
        for (_, a) in &others {
            today.merge(&a.today);
            month.merge(&a.month);
            running += a.running;
            queued += a.queued;
            waiting += a.waiting;
            sandboxes_n += u64::from(a.sandbox.is_some());
        }
        json!({
            "accounts": others.len(),
            "running": running,
            "waiting": waiting,
            "queued": queued,
            "sandboxes": sandboxes_n,
            "today": today.to_json(),
            "month": month.to_json(),
        })
    };

    let sandbox_count = sandboxes.len();
    let rss_total: u64 = sandboxes.iter().map(|s| s.rss_bytes).sum();
    sandboxes.sort_by(|a, b| b.rss_bytes.cmp(&a.rss_bytes));
    sandboxes.truncate(TOP_SANDBOXES);
    let active_accounts: HashSet<&String> = live.running.keys().collect();
    let queued: u64 = queues.iter().map(|q| q.queued).sum();
    let workflows: u64 = queues.iter().map(|q| q.workflows).sum();
    let running: usize = live.running.values().sum();
    let waiting: u32 = live.waiting.values().sum();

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
            "execHeapBytes": options.exec.heap_bytes,
            "workflowCpuMs": options.account.workflow_cpu_ms,
            "workflowReadMs": options.account.workflow_read_ms,
            "workflowReadBytes": options.account.workflow_read_bytes,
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
        "totals": take("totals", &mut report),
        "incidentCounts": take("incidentCounts", &mut report),
        "trend": take("trend", &mut report),
        "failures": take("failures", &mut report),
        "incidents": take("incidents", &mut report),
    }))
}
