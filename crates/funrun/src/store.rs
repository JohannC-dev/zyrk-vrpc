//! SQLite persistence (WAL). The orchestrator is the only writer. Every method
//! is synchronous and runs inside [`Db::tx`]: a transaction never spans an
//! `.await`, so nothing can slip between its checks and its writes.
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::error::{Error, Kind, Result, fault};
use crate::exec_wait::Watchers;
use crate::model::{
    Job, JobStatus, Manifest, Program, StoredSubscription, json_bytes, now_ms, random_id,
};
use crate::monitor::{
    BUCKET_MS, Bucket, ENTRY_KINDS, Ending, EndingCounts, Entry, Pending, RECENT,
};

/// 1: initial. 2: `jobs.wseq` (stable order of a workflow) and `jobs.spawn`
/// (hash of what started a child). 3: `read_ms` (history read time) of
/// workflows and measurements. 4: outcome counters of measurements (see
/// [`Ending`]) and their `day` index. 5: user storage counters of
/// measurements. 6: `ctx.compute` counters of measurements.
const SCHEMA_VERSION: i64 = 6;
/// Days summed in `measurement_recent` (today included).
pub const RECENT_DAYS: i64 = 30;
/// Daily measurements are kept this long (the API shows the last 31).
const MEASUREMENT_RETENTION_DAYS: i64 = 400;
/// The `measurements` columns added by schema 4, one per [`Ending`].
const OUTCOME_COLUMNS: &str = "ok INTEGER NOT NULL DEFAULT 0, program INTEGER NOT NULL DEFAULT 0,
  cpu_limit INTEGER NOT NULL DEFAULT 0, read_limit INTEGER NOT NULL DEFAULT 0,
  wall_limit INTEGER NOT NULL DEFAULT 0, memory INTEGER NOT NULL DEFAULT 0,
  sandbox INTEGER NOT NULL DEFAULT 0, cancelled INTEGER NOT NULL DEFAULT 0,
  budget INTEGER NOT NULL DEFAULT 0, other_limit INTEGER NOT NULL DEFAULT 0,
  infra INTEGER NOT NULL DEFAULT 0, refused INTEGER NOT NULL DEFAULT 0";

/// The `measurements` columns added by schema 5 (user storage).
const STORAGE_COLUMNS: &str = "storage_read INTEGER NOT NULL DEFAULT 0,
  storage_written INTEGER NOT NULL DEFAULT 0, storage_calls INTEGER NOT NULL DEFAULT 0,
  storage_ms REAL NOT NULL DEFAULT 0";

/// The `measurements` columns added by schema 6 (`ctx.compute`).
const COMPUTE_COLUMNS: &str = "compute_ms REAL NOT NULL DEFAULT 0,
  compute_calls INTEGER NOT NULL DEFAULT 0, compute_trades INTEGER NOT NULL DEFAULT 0";

/// Summed columns of `measurements` and `measurement_days`, in the order
/// [`Store::day_usage_row`] reads them (usage, then [`Ending::ALL`]).
const USAGE_COLUMNS: [&str; 18] = [
    "attempts",
    "cpu",
    "wall",
    "reads",
    "outputs",
    "read_ms",
    "ok",
    "program",
    "cpu_limit",
    "read_limit",
    "wall_limit",
    "memory",
    "sandbox",
    "cancelled",
    "budget",
    "other_limit",
    "infra",
    "refused",
];

/// The column counting an outcome (fixed names: never built from input).
fn outcome_column(outcome: Ending) -> &'static str {
    match outcome {
        Ending::Ok => "ok",
        Ending::Program => "program",
        Ending::Cpu => "cpu_limit",
        Ending::Read => "read_limit",
        Ending::Wall => "wall_limit",
        Ending::Memory => "memory",
        Ending::Sandbox => "sandbox",
        Ending::Cancelled => "cancelled",
        Ending::Budget => "budget",
        Ending::Limit => "other_limit",
        Ending::Infra => "infra",
        Ending::Refused => "refused",
    }
}

/// Saved trend buckets, and entries with their kind (`Store::ops_load`).
pub type SavedOps = (Vec<Bucket>, Vec<(String, Entry)>);

/// What [`Store::delete_program`] removed.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeletedProgram {
    pub versions: u64,
    pub state_keys: u64,
    pub subscriptions: u64,
    /// Execution records (every status).
    pub executions: u64,
    /// Of which queued or running ones.
    pub cancelled_executions: u64,
    /// Ids of the running ones (their attempts are stopped by the caller).
    pub running_executions: Vec<String>,
    /// Every replay of the program, and the unfinished ones.
    pub replays: Vec<String>,
    pub running_replays: Vec<String>,
    pub workflows: Vec<String>,
    /// Events of the account stream about its executions.
    pub events: u64,
}

impl DeletedProgram {
    /// The answer of `DELETE /v1/programs/{name}`.
    pub fn to_json(&self, program: &str) -> Value {
        json!({
            "deleted": true,
            "program": program,
            "removed": {
                "versions": self.versions,
                "stateKeys": self.state_keys,
                "subscriptions": self.subscriptions,
                "executions": self.executions,
                "cancelledExecutions": self.cancelled_executions,
                "replays": self.replays.len(),
                "cancelledReplays": self.running_replays.len(),
                "streamEvents": self.events,
            },
        })
    }
}

/// One day of [`Store::admin_account_days`] or [`Store::admin_days`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DayUsage {
    pub account: String,
    pub day: String,
    pub cpu_ms: f64,
    pub wall_ms: f64,
    pub read_bytes: u64,
    pub output_bytes: u64,
    pub read_ms: f64,
    pub outcomes: EndingCounts,
}

/// Active jobs of one account ([`Store::admin_queues`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountQueue {
    pub account: String,
    pub queued: u64,
    pub running: u64,
    /// Distinct workflows with a queued or running job.
    pub workflows: u64,
    /// `available_at` of the oldest queued job that may run now (not a
    /// retry or child that waits for later): how long the queue makes
    /// work wait. `None`: nothing ready.
    pub oldest_ready_at: Option<i64>,
}

/// Queued jobs whose time has come and whose subscription batch is not
/// behind another one (what [`Store::due_jobs`] offers the scheduler), per
/// account, program and kind ([`Store::admin_ready`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadyGroup {
    pub account: String,
    pub program: String,
    /// Replay jobs (they also need one of the account's replay slots).
    pub replay: bool,
    pub jobs: u64,
    pub oldest_ready_at: i64,
}
const DAY_MS: i64 = 86_400_000;
/// Events stay replayable this long, and at most this many per account.
const STREAM_RETENTION_MS: i64 = 15 * 60_000;
const STREAM_TAIL: i64 = 1000;

/// SQL condition on a queued job `j`: it is a subscription batch that must
/// wait its turn. Batches of one (account, program, subscription) run one at
/// a time, in the order their workflows were created (`wseq`, the rowid of a
/// workflow's first job, copied into each of its jobs on insert, so pruning
/// old rows never changes it): a retry or a continuation stays in its
/// batch's place, and the next batch waits for the whole chain.
const SUBSCRIPTION_WAITS: &str = "j.subscription IS NOT NULL AND EXISTS (
    SELECT 1 FROM jobs k WHERE k.account=j.account AND k.program=j.program
      AND k.subscription=j.subscription AND k.status IN ('queued','running')
      AND k.workflow<>j.workflow
      AND (k.status='running' OR k.wseq < j.wseq))";

/// Cumulative usage of one workflow (a root execution, its children and continuations).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct WorkflowUsage {
    pub attempts: u64,
    pub cpu: f64,
    pub reads: u64,
    pub outputs: u64,
    /// History read time (ms).
    pub read_ms: f64,
}

impl WorkflowUsage {
    /// [`Store::charge_workflow`] in memory.
    pub fn add(&mut self, c: &Charge) {
        self.attempts += c.attempts;
        self.cpu += c.cpu_ms;
        self.reads = (self.reads as i64 + c.read_bytes).max(0) as u64;
        self.outputs += c.output_bytes;
        self.read_ms += c.read_ms;
    }
}

/// Added to a workflow's usage; negative `cpu_ms`, `read_bytes` and
/// `read_ms` refund a reservation.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Charge {
    pub attempts: u64,
    pub cpu_ms: f64,
    pub read_bytes: i64,
    pub read_ms: f64,
    pub output_bytes: u64,
}

pub struct Store {
    pub(crate) conn: Connection,
    /// Last run of the webhook expiry (`crate::webhooks`).
    pub(crate) webhook_expired_at: std::cell::Cell<i64>,
    /// Output bytes running attempts reserved on their workflow and did not
    /// use yet (`policy::charge_output`), per job: (workflow, bytes). Part
    /// of `workflows.outputs` until the attempt's record gives them back.
    output_holds: RefCell<HashMap<String, (String, u64)>>,
    /// Changes of `output_holds` made by the open transaction: applied when
    /// it commits, dropped when it rolls back.
    pending_holds: RefCell<Vec<(String, String, u64)>>,
    /// Held reads of executions ([`crate::exec_wait`]).
    pub(crate) watchers: Arc<Watchers>,
    /// Jobs that became settled in the open transaction: their waiters are
    /// woken once it commits (forgotten if it rolls back).
    settled: std::cell::RefCell<Vec<(String, String)>>,
}

/// The process-wide store behind a mutex: one connection, one writer.
pub struct Db {
    store: Mutex<Store>,
    path: std::path::PathBuf,
    /// [`Db::tx`] transactions committed (tests count them).
    commits: AtomicU64,
    watchers: Arc<Watchers>,
}

impl Db {
    pub fn open(path: &Path) -> Result<Db> {
        let store = Store::open(path)?;
        let watchers = store.watchers.clone();
        Ok(Db {
            store: Mutex::new(store),
            path: path.to_owned(),
            commits: AtomicU64::new(0),
            watchers,
        })
    }

    /// Number of [`Db::tx`] transactions committed so far.
    pub fn commits(&self) -> u64 {
        self.commits.load(Ordering::Relaxed)
    }

    /// The held reads of executions waiting on this store (no lock taken).
    pub fn watchers(&self) -> &Arc<Watchers> {
        &self.watchers
    }

    /// Size on disk of the database and its WAL (no lock, no query).
    pub fn file_bytes(&self) -> u64 {
        let size = |suffix: &str| {
            let mut name = self.path.clone().into_os_string();
            name.push(suffix);
            std::fs::metadata(name).map(|m| m.len()).unwrap_or(0)
        };
        size("") + size("-wal")
    }

    fn lock(&self) -> MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Runs `run` as one `BEGIN IMMEDIATE` transaction; any error rolls it back.
    pub fn tx<T>(&self, run: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        let (result, settled) = {
            let store = self.lock();
            let result = store.transaction(run);
            (result, store.take_settled())
        };
        if result.is_ok() {
            self.commits.fetch_add(1, Ordering::Relaxed);
        }
        // Outside the lock: a woken waiter's read does not queue behind it.
        self.watchers.wake(&settled);
        result
    }

    /// Runs `run` under the store's lock, outside any transaction: for
    /// bookkeeping in memory and single reads (each statement is its own
    /// snapshot). Never write here.
    pub fn with<T>(&self, run: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        run(&self.lock())
    }

    /// Runs `run` in a deferred (`BEGIN`) transaction: one consistent
    /// snapshot that takes no write lock. For read-only callers only (polls
    /// such as `ctx.jobs.wait`); a write inside fails nothing but would
    /// take the lock late.
    pub fn read<T>(&self, run: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        let (result, settled) = {
            let store = self.lock();
            let result = store.begin_with("BEGIN DEFERRED", run);
            (result, store.take_settled())
        };
        self.watchers.wake(&settled);
        result
    }

    /// Raw SQL for tests (triggers that simulate storage failures).
    pub fn exec_batch(&self, sql: &str) -> Result<()> {
        self.lock().conn.execute_batch(sql)?;
        Ok(())
    }
}

/// A replay feed item: what a replay job's `ctx.emit` sends.
pub fn replay_emit_body(job: &Job, kind: &str, data: Value, created: i64) -> Value {
    json!({"kind": kind, "executionId": job.id, "function": job.function,
        "attempt": job.attempt, "createdAt": created, "data": data})
}

/// `YYYY-MM-DD` (UTC) of a millisecond timestamp.
pub fn utc_day(ms: i64) -> String {
    let days = ms.div_euclid(DAY_MS);
    // Howard Hinnant's civil-from-days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

impl Store {
    pub fn open(path: &Path) -> Result<Store> {
        let conn = Connection::open(path)?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version > SCHEMA_VERSION {
            return Err(Error::Internal(
                "funrun database schema is newer than this orchestrator".into(),
            ));
        }
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA secure_delete=ON;
            CREATE TABLE IF NOT EXISTS programs(account TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL,
              state_version INTEGER NOT NULL, paused INTEGER NOT NULL, state_rev INTEGER NOT NULL DEFAULT 0,
              PRIMARY KEY(account,name));
            CREATE TABLE IF NOT EXISTS versions(account TEXT NOT NULL, program TEXT NOT NULL, version TEXT NOT NULL,
              code TEXT NOT NULL, manifest TEXT NOT NULL, PRIMARY KEY(account,program,version));
            CREATE TABLE IF NOT EXISTS state(account TEXT NOT NULL, program TEXT NOT NULL, key TEXT NOT NULL,
              value TEXT NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(account,program,key));
            CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, account TEXT NOT NULL, program TEXT NOT NULL,
              version TEXT NOT NULL, workflow TEXT NOT NULL, status TEXT NOT NULL, created INTEGER NOT NULL,
              available_at INTEGER, expires_at INTEGER, subscription TEXT, parent TEXT, body TEXT NOT NULL,
              wseq INTEGER, spawn TEXT);
            CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, available_at);
            CREATE INDEX IF NOT EXISTS jobs_owner ON jobs(account, program, created);
            CREATE INDEX IF NOT EXISTS jobs_workflow ON jobs(workflow);
            CREATE INDEX IF NOT EXISTS jobs_parent ON jobs(parent);
            CREATE INDEX IF NOT EXISTS jobs_subscription ON jobs(account, program, subscription, status);
            CREATE TABLE IF NOT EXISTS workflows(id TEXT PRIMARY KEY, account TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0, reads INTEGER NOT NULL DEFAULT 0,
              outputs INTEGER NOT NULL DEFAULT 0, read_ms REAL NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS subscriptions(account TEXT NOT NULL, program TEXT NOT NULL, name TEXT NOT NULL,
              body TEXT NOT NULL, PRIMARY KEY(account,program,name));
            CREATE TABLE IF NOT EXISTS idempotency(account TEXT NOT NULL, program TEXT NOT NULL, token TEXT NOT NULL,
              job TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(account,program,token));
            CREATE TABLE IF NOT EXISTS measurements(account TEXT NOT NULL, day TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0, wall REAL NOT NULL DEFAULT 0,
              reads INTEGER NOT NULL DEFAULT 0, outputs INTEGER NOT NULL DEFAULT 0,
              read_ms REAL NOT NULL DEFAULT 0, PRIMARY KEY(account,day));
            CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL,
              execution TEXT NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_account ON events(account, seq);
            CREATE INDEX IF NOT EXISTS events_execution ON events(execution);
            CREATE INDEX IF NOT EXISTS events_created ON events(created);
            CREATE TABLE IF NOT EXISTS event_heads(account TEXT PRIMARY KEY, head INTEGER NOT NULL,
              pruned INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS price_leases(id TEXT PRIMARY KEY, body TEXT NOT NULL);
            -- Output bytes a running attempt reserved on its workflow and had
            -- not used at its last commit (`policy::charge_output`); given
            -- back by its record, or at restart (Store::refund_output_holds).
            CREATE TABLE IF NOT EXISTS output_holds(job TEXT PRIMARY KEY, account TEXT NOT NULL,
              workflow TEXT NOT NULL, bytes INTEGER NOT NULL, at_output INTEGER NOT NULL,
              attempt INTEGER NOT NULL DEFAULT 0);
            -- Sum of every account's measurements per day (schema 4).
            CREATE TABLE IF NOT EXISTS measurement_days(day TEXT PRIMARY KEY,
              attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0, wall REAL NOT NULL DEFAULT 0,
              reads INTEGER NOT NULL DEFAULT 0, outputs INTEGER NOT NULL DEFAULT 0,
              read_ms REAL NOT NULL DEFAULT 0, ok INTEGER NOT NULL DEFAULT 0, program INTEGER NOT NULL DEFAULT 0,
              cpu_limit INTEGER NOT NULL DEFAULT 0, read_limit INTEGER NOT NULL DEFAULT 0,
              wall_limit INTEGER NOT NULL DEFAULT 0, memory INTEGER NOT NULL DEFAULT 0,
              sandbox INTEGER NOT NULL DEFAULT 0, cancelled INTEGER NOT NULL DEFAULT 0,
              budget INTEGER NOT NULL DEFAULT 0, other_limit INTEGER NOT NULL DEFAULT 0,
              infra INTEGER NOT NULL DEFAULT 0, refused INTEGER NOT NULL DEFAULT 0);
            -- Per account: attempts and CPU of the last RECENT_DAYS days (the
            -- admin snapshot's ranking and account count without scanning
            -- every day of every account). Kept up by measure, shifted daily
            -- by Store::roll_recent.
            CREATE TABLE IF NOT EXISTS measurement_recent(account TEXT PRIMARY KEY,
              last_day TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, cpu REAL NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS measurement_recent_rank ON measurement_recent(attempts DESC, cpu DESC);
            CREATE TABLE IF NOT EXISTS measurement_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            -- Operator history (crate::monitor), bounded by Store::ops_save.
            CREATE TABLE IF NOT EXISTS ops_buckets(t INTEGER PRIMARY KEY, body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS ops_entries(id TEXT PRIMARY KEY, kind TEXT NOT NULL,
              updated INTEGER NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ops_entries_kind ON ops_entries(kind, updated);
            CREATE TABLE IF NOT EXISTS ops_starts(started INTEGER PRIMARY KEY, version TEXT NOT NULL,
              last_seen INTEGER NOT NULL, stopped INTEGER);
            CREATE TABLE IF NOT EXISTS export_usage(account TEXT NOT NULL, day TEXT NOT NULL,
              requests INTEGER NOT NULL DEFAULT 0, bytes INTEGER NOT NULL DEFAULT 0,
              read_ms REAL NOT NULL DEFAULT 0, PRIMARY KEY(account,day));
            CREATE TABLE IF NOT EXISTS replays(id TEXT PRIMARY KEY, account TEXT NOT NULL, program TEXT NOT NULL,
              status TEXT NOT NULL, created INTEGER NOT NULL, ended INTEGER, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS replays_account ON replays(account, status, created);
            CREATE TABLE IF NOT EXISTS replay_emits(seq INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL,
              replay TEXT NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS replay_emits_replay ON replay_emits(replay, seq);
            CREATE INDEX IF NOT EXISTS jobs_replay ON jobs(json_extract(body,'$.replay'), status)
              WHERE json_extract(body,'$.replay') IS NOT NULL;",
        )?;
        conn.execute_batch(crate::webhooks::SCHEMA)?;
        crate::webhooks::migrate(&conn)?;
        if version == 1 {
            // A workflow's order was MIN(rowid) of its jobs: keep it, stored.
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                ALTER TABLE jobs ADD COLUMN wseq INTEGER;
                ALTER TABLE jobs ADD COLUMN spawn TEXT;
                UPDATE jobs SET wseq=(SELECT MIN(rowid) FROM jobs w WHERE w.workflow=jobs.workflow);
                PRAGMA user_version=2;
                COMMIT;",
            )?;
        }
        if (1..3).contains(&version) {
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                ALTER TABLE workflows ADD COLUMN read_ms REAL NOT NULL DEFAULT 0;
                ALTER TABLE measurements ADD COLUMN read_ms REAL NOT NULL DEFAULT 0;
                PRAGMA user_version=3;
                COMMIT;",
            )?;
        }
        if version < 4 {
            // Also on a new database (created above in the schema 3 shape).
            // Columns already there are kept: the step can be replayed.
            let present: std::collections::HashSet<String> = conn
                .prepare("SELECT name FROM pragma_table_info('measurements')")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut step = String::from("BEGIN IMMEDIATE;");
            for column in OUTCOME_COLUMNS.split(',') {
                let name = column.split_whitespace().next().unwrap_or_default();
                if !present.contains(name) {
                    step.push_str(&format!(
                        "ALTER TABLE measurements ADD COLUMN {};",
                        column.trim()
                    ));
                }
            }
            // Daily totals of every account (the admin snapshot's days and
            // totals without scanning every account's rows), from what is there.
            step.push_str(&format!(
                "DROP INDEX IF EXISTS measurements_day;
                 CREATE INDEX IF NOT EXISTS measurements_by_day ON measurements(day, account, attempts, cpu);
                 DELETE FROM measurement_days;
                 INSERT INTO measurement_days(day,{sums_cols})
                   SELECT day,{sums} FROM measurements GROUP BY day;
                 PRAGMA user_version=4; COMMIT;",
                sums_cols = USAGE_COLUMNS.join(","),
                sums = USAGE_COLUMNS
                    .iter()
                    .map(|c| format!("SUM({c})"))
                    .collect::<Vec<_>>()
                    .join(","),
            ));
            conn.execute_batch(&step)?;
        }
        if version < 5 {
            // User storage counters (also on a new database). Columns already
            // there are kept: the step can be replayed.
            let present: std::collections::HashSet<String> = conn
                .prepare("SELECT name FROM pragma_table_info('measurements')")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut step = String::from("BEGIN IMMEDIATE;");
            for column in STORAGE_COLUMNS.split(',') {
                let name = column.split_whitespace().next().unwrap_or_default();
                if !present.contains(name) {
                    step.push_str(&format!(
                        "ALTER TABLE measurements ADD COLUMN {};",
                        column.trim()
                    ));
                }
            }
            step.push_str("PRAGMA user_version=5; COMMIT;");
            conn.execute_batch(&step)?;
        }
        if version < 6 {
            // ctx.compute counters (also on a new database), idempotent as above.
            let present: std::collections::HashSet<String> = conn
                .prepare("SELECT name FROM pragma_table_info('measurements')")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut step = String::from("BEGIN IMMEDIATE;");
            for column in COMPUTE_COLUMNS.split(',') {
                let name = column.split_whitespace().next().unwrap_or_default();
                if !present.contains(name) {
                    step.push_str(&format!(
                        "ALTER TABLE measurements ADD COLUMN {};",
                        column.trim()
                    ));
                }
            }
            step.push_str("PRAGMA user_version=6; COMMIT;");
            conn.execute_batch(&step)?;
        }
        conn.execute_batch(&format!("PRAGMA user_version={SCHEMA_VERSION};"))?;
        Ok(Store {
            conn,
            webhook_expired_at: std::cell::Cell::new(0),
            output_holds: RefCell::new(HashMap::new()),
            pending_holds: RefCell::new(Vec::new()),
            watchers: Arc::new(Watchers::default()),
            settled: std::cell::RefCell::new(Vec::new()),
        })
    }

    fn transaction<T>(&self, run: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        self.begin_with("BEGIN IMMEDIATE", run)
    }

    fn begin_with<T>(&self, begin: &str, run: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        if !self.conn.is_autocommit() {
            return run(self);
        }
        self.conn.execute_batch(begin)?;
        let done = match run(self) {
            Ok(value) => match self.conn.execute_batch("COMMIT") {
                Ok(()) => Ok(value),
                Err(error) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    Err(error.into())
                }
            },
            Err(error) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(error)
            }
        };
        let pending = std::mem::take(&mut *self.pending_holds.borrow_mut());
        if done.is_ok() {
            let mut holds = self.output_holds.borrow_mut();
            for (job, workflow, bytes) in pending {
                if bytes == 0 {
                    holds.remove(&job);
                } else {
                    holds.insert(job, (workflow, bytes));
                }
            }
        } else {
            self.settled.borrow_mut().clear();
        }
        done
    }

    /// The jobs settled by the transaction that just committed.
    fn take_settled(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.settled.borrow_mut())
    }

    /// A job became settled (final or `continued`): its held reads are
    /// woken when the write commits, at once outside a transaction.
    fn note_settled(&self, job: &Job) {
        let key = (job.account.clone(), job.id.clone());
        if self.conn.is_autocommit() {
            self.watchers.wake(&[key]);
        } else {
            self.settled.borrow_mut().push(key);
        }
    }

    // ---- output reservations (policy::charge_output) --------------------

    /// What `job` holds of its workflow's output, as this transaction sees it.
    pub fn output_hold(&self, job: &str) -> u64 {
        if let Some((_, _, bytes)) = self
            .pending_holds
            .borrow()
            .iter()
            .rev()
            .find(|p| p.0 == job)
        {
            return *bytes;
        }
        self.output_holds.borrow().get(job).map_or(0, |h| h.1)
    }

    /// Sum of what running attempts hold of a workflow's output.
    pub fn workflow_holds(&self, workflow: &str) -> u64 {
        let mut holds: HashMap<String, u64> = self
            .output_holds
            .borrow()
            .iter()
            .filter(|(_, (w, _))| w == workflow)
            .map(|(job, (_, bytes))| (job.clone(), *bytes))
            .collect();
        for (job, w, bytes) in self.pending_holds.borrow().iter() {
            if w == workflow {
                holds.insert(job.clone(), *bytes);
            }
        }
        holds.values().sum()
    }

    /// Sets what `job` holds, in memory only: with the open transaction, or
    /// at once outside of one (nothing in the database changes: the bytes
    /// stay in `workflows.outputs`, used instead of unused; the entry stays,
    /// even at 0, as long as the job's `output_holds` row does).
    pub fn stage_output_hold(&self, job: &str, workflow: &str, bytes: u64) {
        if self.conn.is_autocommit() {
            self.output_holds
                .borrow_mut()
                .insert(job.to_owned(), (workflow.to_owned(), bytes));
        } else {
            self.pending_holds
                .borrow_mut()
                .push((job.to_owned(), workflow.to_owned(), bytes));
        }
    }

    /// Records what `job` holds after this transaction's charge, in memory
    /// and in `output_holds` (`at_output`: the attempt's output bytes then,
    /// see [`Store::refund_output_holds`]).
    pub fn put_output_hold(&self, job: &Job, bytes: u64, at_output: u64) -> Result<()> {
        if bytes == 0 {
            self.conn
                .execute("DELETE FROM output_holds WHERE job=?", params![job.id])?;
        } else {
            self.conn.execute(
                "INSERT INTO output_holds(job,account,workflow,bytes,at_output,attempt) VALUES(?,?,?,?,?,?)
                 ON CONFLICT(job) DO UPDATE SET workflow=excluded.workflow, bytes=excluded.bytes,
                   at_output=excluded.at_output, attempt=excluded.attempt",
                params![
                    job.id,
                    job.account,
                    job.workflow,
                    bytes as i64,
                    at_output as i64,
                    job.attempt
                ],
            )?;
        }
        self.stage_output_hold(&job.id, &job.workflow, bytes);
        Ok(())
    }

    /// Gives back to the workflow what `job` holds and did not use (the
    /// attempt's record): `workflows.outputs` is then exact.
    pub fn release_output_hold(&self, job: &Job) -> Result<()> {
        let held = self.output_hold(&job.id);
        if held > 0 {
            self.conn.execute(
                "UPDATE workflows SET outputs=outputs-? WHERE id=?",
                params![held as i64, job.workflow],
            )?;
        }
        self.put_output_hold(job, 0, 0)
    }

    /// At restart: gives back what the interrupted attempts held. A row is
    /// what the attempt held at its last reservation; output it charged
    /// since then and saved with its usage (`ctx.emit`, webhooks) is kept.
    /// Logs since then died with the process, and so is their charge.
    /// Reservations of this process' own running attempts stay.
    ///
    /// The saved usage only tells what the attempt that reserved used: when
    /// the job has moved on to another attempt since (a binary that does not
    /// know this table ran in between and retried it), its usage is the
    /// retry's, already charged in full, and the whole reservation goes back.
    pub fn refund_output_holds(&self) -> Result<()> {
        let rows: Vec<(String, String, String, i64, i64, u32)> = {
            let mut stmt = self
                .conn
                .prepare("SELECT job,account,workflow,bytes,at_output,attempt FROM output_holds")?;
            stmt.query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?
        };
        for (id, account, workflow, bytes, at_output, attempt) in rows {
            if self.output_holds.borrow().contains_key(&id) {
                continue;
            }
            let used = match self.job(&account, &id)? {
                Some(job) if job.attempt == attempt => {
                    job.usage.output_bytes.saturating_sub(at_output as u64)
                }
                _ => 0,
            };
            let refund = (bytes as u64).saturating_sub(used);
            self.conn.execute(
                "UPDATE workflows SET outputs=MAX(outputs-?,0) WHERE id=?",
                params![refund as i64, workflow],
            )?;
            self.conn
                .execute("DELETE FROM output_holds WHERE job=?", params![id])?;
        }
        Ok(())
    }

    // ---- programs and versions ------------------------------------------

    fn program_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Program> {
        Ok(Program {
            account: row.get(0)?,
            name: row.get(1)?,
            version: row.get(2)?,
            state_version: row.get::<_, i64>(3)? as u64,
            paused: row.get::<_, i64>(4)? != 0,
            state_rev: row.get(5)?,
        })
    }

    pub fn program(&self, account: &str, name: &str) -> Result<Option<Program>> {
        Ok(self
            .conn
            .query_row(
                "SELECT account,name,version,state_version,paused,state_rev FROM programs WHERE account=? AND name=?",
                params![account, name],
                Self::program_row,
            )
            .optional()?)
    }

    pub fn programs(&self, account: Option<&str>) -> Result<Vec<Program>> {
        let mut stmt = self.conn.prepare(
            "SELECT account,name,version,state_version,paused,state_rev FROM programs
             WHERE (?1 IS NULL OR account=?1) ORDER BY account,name",
        )?;
        let rows = stmt.query_map(params![account], Self::program_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Inserts or updates the program row; `state_rev` is left alone.
    pub fn put_program(&self, program: &Program) -> Result<()> {
        self.conn.execute(
            "INSERT INTO programs(account,name,version,state_version,paused) VALUES(?,?,?,?,?)
             ON CONFLICT(account,name) DO UPDATE SET version=excluded.version,
               state_version=excluded.state_version, paused=excluded.paused",
            params![
                program.account,
                program.name,
                program.version,
                program.state_version as i64,
                program.paused as i64
            ],
        )?;
        Ok(())
    }

    /// Patches only `paused`; false when the program does not exist.
    pub fn set_paused(&self, account: &str, name: &str, paused: bool) -> Result<bool> {
        Ok(self.conn.execute(
            "UPDATE programs SET paused=? WHERE account=? AND name=?",
            params![paused as i64, account, name],
        )? == 1)
    }

    pub fn put_version(
        &self,
        account: &str,
        program: &str,
        version: &str,
        code: &str,
        manifest: &Manifest,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO versions VALUES(?,?,?,?,?)",
            params![
                account,
                program,
                version,
                code,
                serde_json::to_string(manifest)?
            ],
        )?;
        Ok(())
    }

    pub fn manifest(&self, account: &str, program: &str, version: &str) -> Result<Manifest> {
        let text: Option<String> = self
            .conn
            .query_row(
                "SELECT manifest FROM versions WHERE account=? AND program=? AND version=?",
                params![account, program, version],
                |r| r.get(0),
            )
            .optional()?;
        let text = text.ok_or_else(|| fault(Kind::Program, "program_not_found"))?;
        Ok(serde_json::from_str(&text)?)
    }

    pub fn code(&self, account: &str, program: &str, version: &str) -> Result<String> {
        let code: Option<String> = self
            .conn
            .query_row(
                "SELECT code FROM versions WHERE account=? AND program=? AND version=?",
                params![account, program, version],
                |r| r.get(0),
            )
            .optional()?;
        code.ok_or_else(|| fault(Kind::Program, "program_not_found").into())
    }

    pub fn code_bytes(&self, account: &str) -> Result<u64> {
        let size: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(length(CAST(code AS BLOB))),0) FROM versions WHERE account=?",
            params![account],
            |r| r.get(0),
        )?;
        Ok(size as u64)
    }

    /// Keeps the three newest versions, the active one and any a job still references.
    /// Every stored version (bundle hash) of an account.
    pub fn version_hashes(&self, account: &str) -> Result<std::collections::HashSet<String>> {
        let mut st = self
            .conn
            .prepare_cached("SELECT version FROM versions WHERE account=?")?;
        let rows = st.query_map(params![account], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn prune_versions(&self, account: &str, program: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM versions WHERE account=?1 AND program=?2
             AND rowid NOT IN (SELECT rowid FROM versions WHERE account=?1 AND program=?2 ORDER BY rowid DESC LIMIT 3)
             AND version NOT IN (SELECT version FROM programs WHERE account=?1 AND name=?2)
             AND version NOT IN (SELECT version FROM jobs WHERE account=?1 AND program=?2)",
            params![account, program],
        )?;
        Ok(())
    }

    // ---- state ----------------------------------------------------------

    pub fn state_get(&self, account: &str, program: &str, key: &str) -> Result<Option<Value>> {
        let text: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM state WHERE account=? AND program=? AND key=?",
                params![account, program, key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(match text {
            Some(text) => Some(serde_json::from_str(&text)?),
            None => None,
        })
    }

    /// Bytes of one stored value (0 when absent).
    pub fn state_value_bytes(&self, account: &str, program: &str, key: &str) -> Result<u64> {
        let size: Option<i64> = self
            .conn
            .query_row(
                "SELECT bytes FROM state WHERE account=? AND program=? AND key=?",
                params![account, program, key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(size.unwrap_or(0) as u64)
    }

    /// Total size of a program's state: keys plus JSON values.
    pub fn state_bytes(&self, account: &str, program: &str) -> Result<u64> {
        let size: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(bytes + length(CAST(key AS BLOB))),0) FROM state WHERE account=? AND program=?",
            params![account, program],
            |r| r.get(0),
        )?;
        Ok(size as u64)
    }

    pub fn state_all(
        &self,
        account: &str,
        program: &str,
    ) -> Result<serde_json::Map<String, Value>> {
        let mut stmt = self
            .conn
            .prepare("SELECT key,value FROM state WHERE account=? AND program=? ORDER BY key")?;
        let rows = stmt.query_map(params![account, program], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut out = serde_json::Map::new();
        for row in rows {
            let (key, text) = row?;
            out.insert(key, serde_json::from_str(&text)?);
        }
        Ok(out)
    }

    /// Applies writes (`Some`) and deletes (`None`) and bumps the state revision.
    pub fn state_apply(
        &self,
        account: &str,
        program: &str,
        delta: &BTreeMap<String, Option<Value>>,
    ) -> Result<()> {
        if delta.is_empty() {
            return Ok(());
        }
        for (key, value) in delta {
            match value {
                Some(value) => {
                    let text = serde_json::to_string(value)?;
                    self.conn.execute(
                        "INSERT INTO state VALUES(?,?,?,?,?) ON CONFLICT(account,program,key)
                         DO UPDATE SET value=excluded.value, bytes=excluded.bytes",
                        params![account, program, key, text, text.len() as i64],
                    )?;
                }
                None => {
                    self.conn.execute(
                        "DELETE FROM state WHERE account=? AND program=? AND key=?",
                        params![account, program, key],
                    )?;
                }
            }
        }
        self.bump_state(account, program)
    }

    /// Replaces the whole state (migrations).
    pub fn state_replace(
        &self,
        account: &str,
        program: &str,
        state: &serde_json::Map<String, Value>,
    ) -> Result<()> {
        self.conn.execute(
            "DELETE FROM state WHERE account=? AND program=?",
            params![account, program],
        )?;
        let delta = state
            .iter()
            .map(|(k, v)| (k.clone(), Some(v.clone())))
            .collect();
        self.state_apply(account, program, &delta)?;
        self.bump_state(account, program)
    }

    fn bump_state(&self, account: &str, program: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE programs SET state_rev=state_rev+1 WHERE account=? AND name=?",
            params![account, program],
        )?;
        Ok(())
    }

    /// Drops the state of a program that no longer exists (never called on live ones).
    pub fn state_clear(&self, account: &str, program: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM state WHERE account=? AND program=?",
            params![account, program],
        )?;
        Ok(())
    }

    // ---- program deletion -------------------------------------------------

    /// Transaction body of `DELETE /v1/programs/{name}`: removes the program
    /// and everything bound to it (versions, state, the state of its
    /// replays, subscriptions, executions and their workflows, replays and
    /// their emits, request ids, its events on the account stream). `None`
    /// when it does not exist. Kept: the account's measurements, user
    /// storage and webhook messages already queued. Running attempts are
    /// stopped by the caller; their writes are refused from now on (their
    /// job rows are gone: every write checks that the job still runs).
    pub fn delete_program(&self, account: &str, program: &str) -> Result<Option<DeletedProgram>> {
        if self.program(account, program)?.is_none() {
            return Ok(None);
        }
        let mut deleted = DeletedProgram::default();
        let active = self.program_active_jobs(account, program)?;
        deleted.cancelled_executions = active.len() as u64;
        deleted.running_executions = active
            .iter()
            .filter(|j| j.status == JobStatus::Running)
            .map(|j| j.id.clone())
            .collect();
        // Held reads of these executions answer at once (not found).
        for job in &active {
            self.note_settled(job);
        }
        {
            let mut stmt = self.conn.prepare(
                "SELECT id, status FROM replays WHERE account=? AND program=? ORDER BY created",
            )?;
            let rows = stmt.query_map(params![account, program], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (id, status) = row?;
                if matches!(status.as_str(), "queued" | "running" | "cancelling") {
                    deleted.running_replays.push(id.clone());
                }
                deleted.replays.push(id);
            }
        }
        {
            let mut stmt = self
                .conn
                .prepare("SELECT DISTINCT workflow FROM jobs WHERE account=? AND program=?")?;
            let rows = stmt.query_map(params![account, program], |r| r.get::<_, String>(0))?;
            deleted.workflows = rows.collect::<rusqlite::Result<_>>()?;
        }
        let count = |sql: &str| -> Result<u64> {
            Ok(self.conn.execute(sql, params![account, program])? as u64)
        };
        deleted.events =
            count("DELETE FROM events WHERE account=?1 AND json_extract(body,'$.program')=?2")?;
        for workflow in &deleted.workflows {
            self.conn.execute(
                "DELETE FROM workflows WHERE id=?1 AND account=?2
                 AND NOT EXISTS(SELECT 1 FROM jobs WHERE workflow=?1 AND program<>?3)",
                params![workflow, account, program],
            )?;
        }
        deleted.executions = count("DELETE FROM jobs WHERE account=?1 AND program=?2")?;
        for id in &deleted.replays {
            self.conn
                .execute("DELETE FROM replay_emits WHERE replay=?", params![id])?;
        }
        count("DELETE FROM replays WHERE account=?1 AND program=?2")?;
        // The program's state and its replays' (`replay::state_owner`:
        // "{program}#replay:{id}"; ';' follows ':').
        deleted.state_keys = count(
            "DELETE FROM state WHERE account=?1 AND (program=?2
               OR (program>=?2||'#replay:' AND program<?2||'#replay;'))",
        )?;
        deleted.subscriptions = count("DELETE FROM subscriptions WHERE account=?1 AND program=?2")?;
        count("DELETE FROM idempotency WHERE account=?1 AND program=?2")?;
        deleted.versions = count("DELETE FROM versions WHERE account=?1 AND program=?2")?;
        count("DELETE FROM programs WHERE account=?1 AND name=?2")?;
        Ok(Some(deleted))
    }

    /// After the attempts of a deleted program stopped: the workflow rows
    /// they charged before seeing their job gone (a settlement, an output
    /// charge) go too. Their output reservations (`output_holds`) are given back
    /// when each attempt ends (`release_output_hold`), or at the next start.
    pub fn sweep_deleted_program(&self, account: &str, deleted: &DeletedProgram) -> Result<()> {
        for workflow in &deleted.workflows {
            self.conn.execute(
                "DELETE FROM workflows WHERE id=?1 AND account=?2
                 AND NOT EXISTS(SELECT 1 FROM jobs WHERE workflow=?1)",
                params![workflow, account],
            )?;
        }
        Ok(())
    }

    // ---- jobs -----------------------------------------------------------

    fn jobs_where(&self, sql: &str, args: impl rusqlite::Params) -> Result<Vec<Job>> {
        let mut stmt = self.conn.prepare(&format!("SELECT body FROM jobs {sql}"))?;
        let rows = stmt.query_map(args, |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(serde_json::from_str(&row?)?);
        }
        Ok(out)
    }

    pub fn job(&self, account: &str, id: &str) -> Result<Option<Job>> {
        Ok(self
            .jobs_where("WHERE account=? AND id=?", params![account, id])?
            .pop())
    }

    /// What started a child (`spawn`, see `attempt::spawn_hash`): `None`
    /// when there is no such job, `Some(None)` for a job stored without one.
    pub fn job_spawn(&self, account: &str, id: &str) -> Result<Option<Option<String>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT spawn FROM jobs WHERE account=? AND id=?",
                params![account, id],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn set_job_spawn(&self, account: &str, id: &str, spawn: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE jobs SET spawn=? WHERE account=? AND id=?",
            params![spawn, account, id],
        )?;
        Ok(())
    }

    pub fn jobs(
        &self,
        account: Option<&str>,
        program: Option<&str>,
        count: u32,
    ) -> Result<Vec<Job>> {
        self.jobs_where(
            "WHERE (?1 IS NULL OR account=?1) AND (?2 IS NULL OR program=?2) ORDER BY created DESC, rowid DESC LIMIT ?3",
            params![account, program, count],
        )
    }

    pub fn active_jobs(&self) -> Result<Vec<Job>> {
        self.jobs_where(
            "WHERE status IN ('queued','running') ORDER BY created, rowid",
            [],
        )
    }

    pub fn active_count(&self, account: &str) -> Result<u64> {
        let n: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM jobs WHERE account=? AND status IN ('queued','running')",
            params![account],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    pub fn program_active_jobs(&self, account: &str, program: &str) -> Result<Vec<Job>> {
        self.jobs_where(
            "WHERE account=? AND program=? AND status IN ('queued','running') ORDER BY created, rowid",
            params![account, program],
        )
    }

    /// Unfinished jobs started by `parent`, oldest first.
    pub fn active_children(&self, account: &str, parent: &str) -> Result<Vec<Job>> {
        self.jobs_where(
            "WHERE account=? AND parent=? AND status IN ('queued','running') ORDER BY created, rowid",
            params![account, parent],
        )
    }

    /// Queued jobs whose start time has come, oldest first, without the
    /// subscription batches that must wait for an earlier one.
    pub fn due_jobs(&self, now: i64) -> Result<Vec<Job>> {
        self.jobs_where(
            &format!(
                "j WHERE j.status='queued' AND j.available_at<=? AND NOT ({SUBSCRIPTION_WAITS})
                 ORDER BY j.created, j.rowid"
            ),
            params![now],
        )
    }

    /// Earliest `availableAt` of a queued job (to sleep until it).
    pub fn next_due(&self) -> Result<Option<i64>> {
        Ok(self.conn.query_row(
            "SELECT MIN(available_at) FROM jobs WHERE status='queued'",
            [],
            |r| r.get(0),
        )?)
    }

    pub fn has_active_subscription_job(
        &self,
        account: &str,
        program: &str,
        name: &str,
    ) -> Result<bool> {
        Ok(self
            .conn
            .query_row(
                "SELECT 1 FROM jobs WHERE account=? AND program=? AND status IN ('queued','running') AND subscription=? LIMIT 1",
                params![account, program, name],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    pub fn claim_job(&self, account: &str, id: &str, now: i64) -> Result<Option<Job>> {
        let Some(job) = self.job(account, id)? else {
            return Ok(None);
        };
        if job.status != JobStatus::Queued || job.available_at.unwrap_or(0) > now {
            return Ok(None);
        }
        let waits = self
            .conn
            .query_row(
                &format!("SELECT 1 FROM jobs j WHERE j.id=? AND {SUBSCRIPTION_WAITS}"),
                params![id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if waits {
            return Ok(None);
        }
        let mut running = job;
        running.status = JobStatus::Running;
        running.started_at = Some(now);
        running.attempt += 1;
        self.put_job(&running)?;
        Ok(Some(running))
    }

    /// Cancels a queued or running job, following continuations to the live
    /// one, and its unfinished children (recursively). `None` when it already
    /// ended.
    pub fn cancel_job(&self, account: &str, id: &str, now: i64) -> Result<Option<Job>> {
        let mut job = self.job(account, id)?;
        while let Some(j) = &job {
            if j.status != JobStatus::Continued {
                break;
            }
            let next = j.next_execution_id.clone().unwrap_or_default();
            job = self.job(account, &next)?;
        }
        let Some(job) = job else {
            return Err(fault(Kind::Program, "execution_not_found").into());
        };
        if !job.status.is_active() {
            return Ok(None);
        }
        let mut cancelled = job;
        cancelled.status = JobStatus::Cancelled;
        cancelled.args = Value::Null;
        cancelled.logs = Vec::new();
        cancelled.ended_at = Some(now);
        self.put_job(&cancelled)?;
        self.cancel_children(account, &cancelled.id, now)?;
        Ok(Some(cancelled))
    }

    /// Cancels the unfinished children of a job that ended for good, and
    /// theirs. Depth is bounded by `AccountLimits::max_depth`.
    pub fn cancel_children(&self, account: &str, parent: &str, now: i64) -> Result<()> {
        for child in self.active_children(account, parent)? {
            self.cancel_job(account, &child.id, now)?;
        }
        Ok(())
    }

    /// Writes a job; a status or attempt change emits a stream event, and an
    /// acknowledged, expired or cancelled job redacts its replayable payloads.
    pub fn put_job(&self, job: &Job) -> Result<()> {
        let mut job = job.clone();
        job.normalize();
        let previous: Option<(String, i64)> = self
            .conn
            .query_row(
                "SELECT status, json_extract(body,'$.attempt') FROM jobs WHERE id=? AND account=?",
                params![job.id, job.account],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        // A new job takes its workflow's `wseq`, or starts a workflow with
        // the rowid it is about to get (above every stored one).
        // An id is only ever updated by its own account: a row of another
        // account with the same id is never overwritten (the write fails).
        let written = self.conn.execute(
            "INSERT INTO jobs(id,account,program,version,workflow,status,created,available_at,
               expires_at,subscription,parent,body,wseq)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,
               COALESCE((SELECT wseq FROM jobs WHERE workflow=?5 LIMIT 1),
                        (SELECT COALESCE(MAX(rowid),0)+1 FROM jobs)))
             ON CONFLICT(id) DO UPDATE SET
               status=excluded.status, available_at=excluded.available_at,
               expires_at=excluded.expires_at, body=excluded.body
             WHERE jobs.account=excluded.account",
            params![
                job.id,
                job.account,
                job.program,
                job.version,
                job.workflow,
                job.status.as_str(),
                job.created_at,
                job.available_at,
                job.expires_at,
                job.subscription,
                job.parent,
                serde_json::to_string(&job)?
            ],
        )?;
        if written == 0 {
            return Err(Error::Internal(format!(
                "execution id {} belongs to another account",
                job.id
            )));
        }
        let changed = match &previous {
            Some((status, attempt)) => {
                status != job.status.as_str() || *attempt != i64::from(job.attempt)
            }
            None => true,
        };
        if changed {
            if job.status.is_final() || job.status == JobStatus::Continued {
                self.note_settled(&job);
            }
            if matches!(
                job.status,
                JobStatus::Acknowledged | JobStatus::Expired | JobStatus::Cancelled
            ) {
                self.conn.execute(
                    "UPDATE events SET body=json_set(body,'$.data',json('{\"redacted\":true}')) WHERE account=? AND execution=?",
                    params![job.account, job.id],
                )?;
            }
            // Replay jobs never reach the account stream: their records are
            // read through the replay (`replay_jobs`).
            if job.replay.is_none() {
                let data = match job.status {
                    JobStatus::Succeeded => json!({"result": job.result, "logs": job.logs}),
                    JobStatus::Failed => json!({"error": job.error}),
                    _ => Value::Null,
                };
                self.emit(&job, job.status.as_str(), data)?;
            }
        }
        Ok(())
    }

    /// Updates the usage of a job only while it is running; false otherwise.
    pub fn update_running_usage(
        &self,
        account: &str,
        id: &str,
        usage: &crate::model::Usage,
    ) -> Result<bool> {
        Ok(self.conn.execute(
            "UPDATE jobs SET body=json_set(body,'$.usage',json(?)) WHERE account=? AND id=? AND status='running'",
            params![serde_json::to_string(usage)?, account, id],
        )? == 1)
    }

    /// Appends an event to the account's private stream. A replay job's
    /// never reach it: they go to the replay's feed (`crate::replay_feed`,
    /// sent by the caller), never to the store.
    pub fn emit(&self, job: &Job, kind: &str, data: Value) -> Result<()> {
        let created = now_ms();
        if job.replay.is_some() {
            return Ok(());
        }
        let event = json!({
            "kind": kind,
            "executionId": job.id,
            "program": job.program,
            "function": job.function,
            "version": job.version,
            "workflow": job.workflow,
            "attempt": job.attempt,
            "createdAt": created,
            "data": data,
        });
        self.conn.execute(
            "INSERT INTO events(account,execution,created,body) VALUES(?,?,?,?)",
            params![job.account, job.id, created, event.to_string()],
        )?;
        let seq = self.conn.last_insert_rowid();
        self.conn.execute(
            "INSERT INTO event_heads(account,head) VALUES(?,?) ON CONFLICT(account) DO UPDATE SET head=excluded.head",
            params![job.account, seq],
        )?;
        Ok(())
    }

    /// One page of the private stream after `after` (default: the head).
    pub fn stream(&self, account: &str, after: Option<i64>, count: u32) -> Result<Value> {
        let (head, pruned): (i64, i64) = self
            .conn
            .query_row(
                "SELECT head,pruned FROM event_heads WHERE account=?",
                params![account],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .unwrap_or((0, 0));
        let cursor = after.unwrap_or(head);
        let tail: Option<i64> = self
            .conn
            .query_row(
                "SELECT seq FROM events WHERE account=? ORDER BY seq DESC LIMIT 1 OFFSET ?",
                params![account, STREAM_TAIL],
                |r| r.get(0),
            )
            .optional()?;
        let floor = pruned.max(tail.unwrap_or(0));
        let gap = cursor < floor || cursor > head;
        let resume_after = if cursor > head {
            head
        } else {
            cursor.max(floor)
        };
        let mut stmt = self.conn.prepare(
            "SELECT seq,body FROM events WHERE account=? AND seq>? ORDER BY seq LIMIT ?",
        )?;
        let rows = stmt.query_map(params![account, resume_after, count], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut items = Vec::new();
        for row in rows {
            let (seq, body) = row?;
            let mut event: Value = serde_json::from_str(&body)?;
            if let Some(object) = event.as_object_mut() {
                object.insert("seq".into(), seq.into());
            }
            items.push(event);
        }
        Ok(json!({"headSeq": head, "resumeAfter": resume_after, "gap": gap, "items": items}))
    }

    // ---- workflows ------------------------------------------------------

    /// Attempts of workflow `id` running now, job `except` left out.
    pub fn running_in_workflow(&self, id: &str, except: &str) -> Result<u32> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM jobs WHERE workflow=?1 AND id<>?2 AND status='running'",
            params![id, except],
            |r| r.get::<_, u32>(0),
        )?)
    }

    pub fn workflow_usage(&self, id: &str) -> Result<WorkflowUsage> {
        Ok(self
            .conn
            .query_row(
                "SELECT attempts,cpu,reads,outputs,read_ms FROM workflows WHERE id=?",
                params![id],
                |r| {
                    Ok(WorkflowUsage {
                        attempts: r.get::<_, i64>(0)? as u64,
                        cpu: r.get(1)?,
                        reads: r.get::<_, i64>(2)? as u64,
                        outputs: r.get::<_, i64>(3)? as u64,
                        read_ms: r.get(4)?,
                    })
                },
            )
            .optional()?
            .unwrap_or_default())
    }

    /// Adds to a workflow's usage.
    /// Undoes an attempt's admission on its workflow (one attempt and its
    /// reservation): an attempt that does not count
    /// (`crate::error::kinds::SAFE_MODE_LIMIT`).
    pub fn uncharge_attempt(
        &self,
        job: &Job,
        cpu_ms: f64,
        read_bytes: i64,
        read_ms: f64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE workflows SET attempts=MAX(attempts-1,0), cpu=cpu-?, reads=reads-?,
               read_ms=read_ms-? WHERE id=?",
            params![cpu_ms, read_bytes, read_ms, job.workflow],
        )?;
        Ok(())
    }

    pub fn charge_workflow(&self, job: &Job, charge: &Charge) -> Result<()> {
        self.conn.execute(
            "INSERT INTO workflows(id,account,attempts,cpu,reads,outputs,read_ms) VALUES(?,?,?,?,?,?,?)
             ON CONFLICT(id) DO UPDATE SET attempts=attempts+excluded.attempts, cpu=cpu+excluded.cpu,
               reads=reads+excluded.reads, outputs=outputs+excluded.outputs,
               read_ms=read_ms+excluded.read_ms",
            params![
                job.workflow,
                job.account,
                charge.attempts as i64,
                charge.cpu_ms,
                charge.read_bytes,
                charge.output_bytes as i64,
                charge.read_ms
            ],
        )?;
        Ok(())
    }

    // ---- subscriptions --------------------------------------------------

    pub fn subscriptions(&self, account: &str, program: &str) -> Result<Vec<StoredSubscription>> {
        let mut stmt = self.conn.prepare(
            "SELECT body FROM subscriptions WHERE account=? AND program=? ORDER BY name",
        )?;
        let rows = stmt.query_map(params![account, program], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(serde_json::from_str(&row?)?);
        }
        Ok(out)
    }

    /// Stores a subscription under a fresh revision.
    pub fn put_subscription(
        &self,
        account: &str,
        program: &str,
        sub: &StoredSubscription,
    ) -> Result<()> {
        let mut sub = sub.clone();
        sub.revision = random_id();
        self.conn.execute(
            "INSERT INTO subscriptions VALUES(?,?,?,?) ON CONFLICT(account,program,name) DO UPDATE SET body=excluded.body",
            params![account, program, sub.name, serde_json::to_string(&sub)?],
        )?;
        Ok(())
    }

    /// Moves a subscription's cursor, only if nobody rewrote it since it was read.
    pub fn advance_subscription(
        &self,
        account: &str,
        program: &str,
        sub: &StoredSubscription,
        cursor: i64,
        next_at: i64,
        instance: Option<&str>,
    ) -> Result<bool> {
        let Some(current) = self
            .subscriptions(account, program)?
            .into_iter()
            .find(|s| s.name == sub.name)
        else {
            return Ok(false);
        };
        if current.revision != sub.revision {
            return Ok(false);
        }
        let mut next = current;
        next.cursor = cursor;
        next.next_at = next_at;
        next.instance = instance.map(str::to_string);
        self.put_subscription(account, program, &next)?;
        Ok(true)
    }

    pub fn remove_subscription(&self, account: &str, program: &str, name: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM subscriptions WHERE account=? AND program=? AND name=?",
            params![account, program, name],
        )?;
        Ok(())
    }

    // ---- idempotency ----------------------------------------------------

    pub fn request(&self, account: &str, program: &str, token: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT job FROM idempotency WHERE account=? AND program=? AND token=?",
                params![account, program, token],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn remember(
        &self,
        account: &str,
        program: &str,
        token: &str,
        id: &str,
        now: i64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO idempotency VALUES(?,?,?,?,?)",
            params![account, program, token, id, now],
        )?;
        Ok(())
    }

    // ---- measurements ---------------------------------------------------

    /// Adds one attempt's usage and outcome to the account's daily counters.
    pub fn measure(
        &self,
        account: &str,
        usage: &crate::model::Usage,
        output_bytes: u64,
        outcome: Ending,
    ) -> Result<()> {
        let column = outcome_column(outcome);
        let day = utc_day(now_ms());
        for (table, key, key_value) in [
            ("measurements", "account,day", Some(account)),
            ("measurement_days", "day", None),
        ] {
            let (names, marks) = if key_value.is_some() {
                ("account,day", "?1,?2")
            } else {
                ("day", "?2")
            };
            self.conn.execute(
                &format!(
                    "INSERT INTO {table}({names},attempts,cpu,wall,reads,outputs,read_ms,{column})
                       VALUES({marks},1,?3,?4,?5,?6,?7,1) ON CONFLICT({key}) DO UPDATE SET
                       attempts=attempts+1, cpu=cpu+excluded.cpu, wall=wall+excluded.wall,
                       reads=reads+excluded.reads, outputs=outputs+excluded.outputs,
                       read_ms=read_ms+excluded.read_ms, {column}={column}+1"
                ),
                params![
                    account,
                    day,
                    usage.cpu_ms,
                    usage.wall_ms,
                    usage.read_bytes as i64,
                    output_bytes as i64,
                    usage.read_ms
                ],
            )?;
        }
        if usage.storage_calls > 0 {
            self.conn.execute(
                "UPDATE measurements SET storage_read=storage_read+?3,
                   storage_written=storage_written+?4, storage_calls=storage_calls+?5,
                   storage_ms=storage_ms+?6 WHERE account=?1 AND day=?2",
                params![
                    account,
                    day,
                    usage.storage_read_bytes as i64,
                    usage.storage_write_bytes as i64,
                    usage.storage_calls as i64,
                    usage.storage_ms
                ],
            )?;
        }
        if usage.compute_calls > 0 {
            self.conn.execute(
                "UPDATE measurements SET compute_ms=compute_ms+?3,
                   compute_calls=compute_calls+?4, compute_trades=compute_trades+?5
                 WHERE account=?1 AND day=?2",
                params![
                    account,
                    day,
                    usage.compute_ms,
                    usage.compute_calls as i64,
                    usage.compute_trades as i64
                ],
            )?;
        }
        self.add_recent(account, &day, 1, usage.cpu_ms)
    }

    /// A `ctx.compute` call made outside an execution (`POST /v1/compute`).
    pub fn measure_compute(&self, account: &str, now: i64, ms: f64, trades: u64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO measurements(account,day,compute_ms,compute_calls,compute_trades)
               VALUES(?1,?2,?3,1,?4) ON CONFLICT(account,day) DO UPDATE SET
               compute_ms=compute_ms+excluded.compute_ms, compute_calls=compute_calls+1,
               compute_trades=compute_trades+excluded.compute_trades",
            params![account, utc_day(now), ms, trades as i64],
        )?;
        Ok(())
    }

    /// `ctx.compute` server time of the account today (UTC), ms.
    pub fn compute_ms_today(&self, account: &str) -> Result<f64> {
        Ok(self
            .conn
            .query_row(
                "SELECT compute_ms FROM measurements WHERE account=?1 AND day=?2",
                params![account, utc_day(now_ms())],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0.0))
    }

    fn add_recent(&self, account: &str, day: &str, attempts: i64, cpu: f64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO measurement_recent(account,last_day,attempts,cpu) VALUES(?,?,?,?)
             ON CONFLICT(account) DO UPDATE SET last_day=MAX(last_day,excluded.last_day),
               attempts=attempts+excluded.attempts, cpu=cpu+excluded.cpu",
            params![account, day, attempts, cpu],
        )?;
        Ok(())
    }

    /// Keeps `measurement_recent` on the last [`RECENT_DAYS`] days: when the
    /// UTC day changed, subtracts each day that left the window (one indexed
    /// pass over that day's rows) and drops accounts without a day left in
    /// it. Rebuilt from `measurements` the first time, or after a gap longer
    /// than the window. Called by [`Store::expire`] (every scheduler round).
    pub fn roll_recent(&self, now: i64) -> Result<()> {
        let today_ms = now - now.rem_euclid(DAY_MS);
        let today = utc_day(today_ms);
        let stored: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM measurement_meta WHERE key='recent_day'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if stored.as_deref() == Some(today.as_str()) {
            return Ok(());
        }
        let first = utc_day(today_ms - (RECENT_DAYS - 1) * DAY_MS);
        let gap = stored.as_deref().and_then(|stored| {
            (1..=RECENT_DAYS).find(|k| utc_day(today_ms - k * DAY_MS) == stored)
        });
        match gap {
            Some(gap) => {
                for step in (0..gap).rev() {
                    // Becoming `today - step`, the day 30 days before it leaves.
                    let leaving = utc_day(today_ms - step * DAY_MS - RECENT_DAYS * DAY_MS);
                    self.conn.execute(
                        "UPDATE measurement_recent SET
                           attempts=attempts-(SELECT attempts FROM measurements m
                             WHERE m.account=measurement_recent.account AND m.day=?1),
                           cpu=cpu-(SELECT cpu FROM measurements m
                             WHERE m.account=measurement_recent.account AND m.day=?1)
                         WHERE account IN
                           (SELECT account FROM measurements INDEXED BY measurements_by_day WHERE day=?1)",
                        params![leaving],
                    )?;
                }
                self.conn.execute(
                    "DELETE FROM measurement_recent WHERE last_day<?",
                    params![first],
                )?;
            }
            None => {
                self.conn.execute("DELETE FROM measurement_recent", [])?;
                self.conn.execute(
                    "INSERT INTO measurement_recent(account,last_day,attempts,cpu)
                     SELECT account, MAX(day), SUM(attempts), SUM(cpu) FROM measurements
                     WHERE day>=? AND day<=? GROUP BY account",
                    params![first, today],
                )?;
            }
        }
        self.conn.execute(
            "INSERT INTO measurement_meta VALUES('recent_day',?)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![today],
        )?;
        Ok(())
    }

    /// History read outside an execution (replay sources): reads only.
    pub fn measure_reads(&self, account: &str, bytes: u64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO measurements(account,day,reads) VALUES(?,?,?) ON CONFLICT(account,day)
               DO UPDATE SET reads=reads+excluded.reads",
            params![account, utc_day(now_ms()), bytes as i64],
        )?;
        Ok(())
    }

    /// Adds one HTTP storage request (functions count theirs in
    /// [`Store::measure`]) to the account's daily counters: bytes actually
    /// sent or stored, and the time it took.
    pub fn measure_storage(&self, account: &str, read: u64, written: u64, ms: f64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO measurements(account,day,storage_read,storage_written,storage_calls,storage_ms)
               VALUES(?,?,?,?,1,?)
               ON CONFLICT(account,day) DO UPDATE SET storage_read=storage_read+excluded.storage_read,
               storage_written=storage_written+excluded.storage_written,
               storage_calls=storage_calls+1, storage_ms=storage_ms+excluded.storage_ms",
            params![account, utc_day(now_ms()), read as i64, written as i64, ms],
        )?;
        Ok(())
    }

    /// One request of the history export (`crate::export`).
    pub fn measure_export(&self, account: &str, now: i64, bytes: u64, read_ms: f64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO export_usage(account,day,requests,bytes,read_ms) VALUES(?,?,1,?,?)
               ON CONFLICT(account,day) DO UPDATE SET requests=requests+1,
               bytes=bytes+excluded.bytes, read_ms=read_ms+excluded.read_ms",
            params![account, utc_day(now), bytes as i64, read_ms],
        )?;
        Ok(())
    }

    /// Counts a launch refused because the account's queue is full (not an attempt).
    pub fn measure_refused(&self, account: &str) -> Result<()> {
        let day = utc_day(now_ms());
        self.conn.execute(
            "INSERT INTO measurements(account,day,refused) VALUES(?,?,1)
             ON CONFLICT(account,day) DO UPDATE SET refused=refused+1",
            params![account, day],
        )?;
        self.conn.execute(
            "INSERT INTO measurement_days(day,refused) VALUES(?,1)
             ON CONFLICT(day) DO UPDATE SET refused=refused+1",
            params![day],
        )?;
        self.add_recent(account, &day, 0, 0.0)
    }

    /// Reads `account, day,` then [`USAGE_COLUMNS`] (`attempts` is derived).
    fn day_usage_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<DayUsage> {
        let mut outcomes = EndingCounts::default();
        for (i, outcome) in Ending::ALL.iter().enumerate() {
            outcomes.add(*outcome, r.get::<_, i64>(8 + i)?.max(0) as u64);
        }
        Ok(DayUsage {
            account: r.get(0)?,
            day: r.get(1)?,
            cpu_ms: r.get(3)?,
            wall_ms: r.get(4)?,
            read_bytes: r.get::<_, i64>(5)?.max(0) as u64,
            output_bytes: r.get::<_, i64>(6)?.max(0) as u64,
            read_ms: r.get(7)?,
            outcomes,
        })
    }

    /// All accounts together, per day from `from_day` on (`measurement_days`:
    /// at most one row a day; `account` is empty).
    pub fn admin_days(&self, from_day: &str) -> Result<Vec<DayUsage>> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT '',day,{} FROM measurement_days WHERE day>=? ORDER BY day",
            USAGE_COLUMNS.join(",")
        ))?;
        let rows = stmt.query_map(params![from_day], Self::day_usage_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// One account's days from `from_day` on (primary key range).
    pub fn admin_account_days(&self, account: &str, from_day: &str) -> Result<Vec<DayUsage>> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT account,day,{} FROM measurements WHERE account=? AND day>=?",
            USAGE_COLUMNS.join(",")
        ))?;
        let rows = stmt.query_map(params![account, from_day], Self::day_usage_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The `limit` accounts with the most attempts today (only today's rows
    /// of the `measurements_by_day` index are read).
    pub fn admin_top_today(&self, today: &str, limit: usize) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT account FROM measurements INDEXED BY measurements_by_day WHERE day=?
             ORDER BY attempts DESC, cpu DESC LIMIT ?",
        )?;
        let rows = stmt.query_map(params![today, limit as i64], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The `limit` accounts with the most attempts over the last
    /// [`RECENT_DAYS`] days, and how many accounts have measurements in
    /// them (`measurement_recent`: one row per such account, ranked by an
    /// index).
    pub fn admin_top_recent(&self, first_day: &str, limit: usize) -> Result<(Vec<String>, u64)> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT account FROM measurement_recent WHERE last_day>=?
             ORDER BY attempts DESC, cpu DESC LIMIT ?",
        )?;
        let rows = stmt.query_map(params![first_day, limit as i64], |r| r.get(0))?;
        let top = rows.collect::<rusqlite::Result<_>>()?;
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM measurement_recent WHERE last_day>=?",
            params![first_day],
            |r| r.get(0),
        )?;
        Ok((top, count.max(0) as u64))
    }

    /// Whether the account has measurements from `first_day` on (within
    /// the last [`RECENT_DAYS`] days).
    pub fn measured_since(&self, account: &str, first_day: &str) -> Result<bool> {
        Ok(self
            .conn
            .query_row(
                "SELECT 1 FROM measurement_recent WHERE account=? AND last_day>=?",
                params![account, first_day],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Queued and running jobs per account (`jobs_queue` index: only
    /// active rows are read; the oldest ready job comes from the same rows).
    pub fn admin_queues(&self, now: i64) -> Result<Vec<AccountQueue>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT account, SUM(status='queued'), SUM(status='running'), COUNT(DISTINCT workflow),
                    MIN(CASE WHEN status='queued' AND available_at<=?1 THEN available_at END)
             FROM jobs WHERE status IN ('queued','running') GROUP BY account",
        )?;
        let rows = stmt.query_map([now], |r| {
            Ok(AccountQueue {
                account: r.get(0)?,
                queued: r.get::<_, i64>(1)? as u64,
                running: r.get::<_, i64>(2)? as u64,
                workflows: r.get::<_, i64>(3)? as u64,
                oldest_ready_at: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The due jobs grouped by (account, program, replay or not): the admin
    /// snapshot tells, from memory, which of them could start now (the
    /// scheduler leaves the others queued on purpose). Same rows and index
    /// as [`Store::due_jobs`]; the replay flag comes from the queued job's
    /// body.
    pub fn admin_ready(&self, now: i64) -> Result<Vec<ReadyGroup>> {
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT j.account, j.program, json_extract(j.body,'$.replay') IS NOT NULL,
                    COUNT(*), MIN(j.available_at)
             FROM jobs j WHERE j.status='queued' AND j.available_at<=?1
               AND NOT ({SUBSCRIPTION_WAITS})
             GROUP BY 1, 2, 3"
        ))?;
        let rows = stmt.query_map([now], |r| {
            Ok(ReadyGroup {
                account: r.get(0)?,
                program: r.get(1)?,
                replay: r.get(2)?,
                jobs: r.get::<_, i64>(3)? as u64,
                oldest_ready_at: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Export usage of `account` on the UTC day of `now`.
    pub fn export_today(&self, account: &str, now: i64) -> Result<crate::export::ExportUsage> {
        Ok(self
            .conn
            .query_row(
                "SELECT requests,bytes,read_ms FROM export_usage WHERE account=? AND day=?",
                params![account, utc_day(now)],
                |r| {
                    Ok(crate::export::ExportUsage {
                        requests: r.get::<_, i64>(0)? as u64,
                        bytes: r.get::<_, i64>(1)? as u64,
                        read_ms: r.get(2)?,
                    })
                },
            )
            .optional()?
            .unwrap_or_default())
    }

    /// Daily usage, executions and history exports (`exportRequests`,
    /// `exportBytes`, `exportReadMs`), newest day first, 31 days.
    pub fn measurements(&self, account: &str) -> Result<Value> {
        let mut days: BTreeMap<String, Value> = BTreeMap::new();
        let mut stmt = self.conn.prepare(
            "SELECT day,attempts,cpu,wall,reads,outputs,read_ms,storage_read,storage_written,
                 storage_calls,storage_ms,compute_ms,compute_calls FROM measurements
               WHERE account=? AND (attempts>0 OR storage_calls>0 OR compute_calls>0)
               ORDER BY day DESC LIMIT 31",
        )?;
        let rows = stmt.query_map(params![account], |r| {
            Ok((
                r.get::<_, String>(0)?,
                json!({
                    "day": r.get::<_, String>(0)?,
                    "attempts": r.get::<_, i64>(1)?,
                    "cpuMs": r.get::<_, f64>(2)?,
                    "wallMs": r.get::<_, f64>(3)?,
                    "readBytes": r.get::<_, i64>(4)?,
                    "outputBytes": r.get::<_, i64>(5)?,
                    "readMs": r.get::<_, f64>(6)?,
                    "storageReadBytes": r.get::<_, i64>(7)?,
                    "storageWrittenBytes": r.get::<_, i64>(8)?,
                    "storageCalls": r.get::<_, i64>(9)?,
                    "storageMs": r.get::<_, f64>(10)?,
                    "computeMs": r.get::<_, f64>(11)?,
                    "computeCalls": r.get::<_, i64>(12)?,
                }),
            ))
        })?;
        for row in rows {
            let (day, v) = row?;
            days.insert(day, v);
        }
        let mut stmt = self.conn.prepare(
            "SELECT day,requests,bytes,read_ms FROM export_usage WHERE account=? ORDER BY day DESC LIMIT 31",
        )?;
        let rows = stmt.query_map(params![account], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)?,
            ))
        })?;
        for row in rows {
            let (day, requests, bytes, ms) = row?;
            let v = days.entry(day.clone()).or_insert_with(|| {
                json!({"day": day, "attempts": 0, "cpuMs": 0.0, "wallMs": 0.0,
                       "readBytes": 0, "outputBytes": 0, "readMs": 0.0,
                       "storageReadBytes": 0, "storageWrittenBytes": 0, "storageCalls": 0,
                       "storageMs": 0.0})
            });
            v["exportRequests"] = requests.into();
            v["exportBytes"] = bytes.into();
            v["exportReadMs"] = ms.into();
        }
        Ok(Value::Array(days.into_values().rev().take(31).collect()))
    }

    // ---- operator history (crate::monitor) -----------------------------

    /// Writes what changed in the monitor, the process' heartbeat, and
    /// prunes: two days of buckets, four times [`RECENT`] entries of each
    /// kind, the last 100 starts.
    pub fn ops_save(&self, pending: &Pending, started: i64, version: &str, now: i64) -> Result<()> {
        for b in &pending.buckets {
            self.conn.execute(
                "INSERT INTO ops_buckets VALUES(?,?) ON CONFLICT(t) DO UPDATE SET body=excluded.body",
                params![b.t, serde_json::to_string(b)?],
            )?;
        }
        for (kind, e) in &pending.entries {
            self.conn.execute(
                "INSERT INTO ops_entries VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                   updated=excluded.updated, body=excluded.body",
                params![e.id, kind, e.updated_at, serde_json::to_string(e)?],
            )?;
        }
        self.conn.execute(
            "INSERT INTO ops_starts(started,version,last_seen) VALUES(?,?,?)
             ON CONFLICT(started) DO UPDATE SET last_seen=excluded.last_seen",
            params![started, version, now],
        )?;
        self.conn.execute(
            "DELETE FROM ops_buckets WHERE t<?",
            params![now - 2 * DAY_MS - BUCKET_MS],
        )?;
        for kind in ENTRY_KINDS {
            self.conn.execute(
                "DELETE FROM ops_entries WHERE kind=?1 AND id NOT IN
                   (SELECT id FROM ops_entries WHERE kind=?1 ORDER BY updated DESC LIMIT ?2)",
                params![kind, (RECENT * 4) as i64],
            )?;
        }
        self.conn.execute(
            "DELETE FROM ops_starts WHERE started NOT IN
               (SELECT started FROM ops_starts ORDER BY started DESC LIMIT 100)",
            [],
        )?;
        Ok(())
    }

    /// Marks a clean stop of the process started at `started`.
    pub fn ops_stopped(&self, started: i64, now: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE ops_starts SET stopped=?, last_seen=? WHERE started=?",
            params![now, now, started],
        )?;
        Ok(())
    }

    /// Saved buckets from `since` on, and the newest [`RECENT`] entries of
    /// each kind ([`ENTRY_KINDS`]), oldest first.
    pub fn ops_load(&self, since: i64) -> Result<SavedOps> {
        let mut stmt = self
            .conn
            .prepare("SELECT body FROM ops_buckets WHERE t>=? ORDER BY t")?;
        let mut buckets = Vec::new();
        for body in stmt.query_map(params![since], |r| r.get::<_, String>(0))? {
            // A row this version cannot read is skipped, not fatal.
            if let Ok(b) = serde_json::from_str(&body?) {
                buckets.push(b);
            }
        }
        let entries = |kind: &str| -> Result<Vec<Entry>> {
            let mut stmt = self.conn.prepare(
                "SELECT body FROM (SELECT body, updated FROM ops_entries WHERE kind=?
                   ORDER BY updated DESC LIMIT ?) ORDER BY updated",
            )?;
            let mut out = Vec::new();
            for body in stmt.query_map(params![kind, RECENT as i64], |r| r.get::<_, String>(0))? {
                if let Ok(e) = serde_json::from_str(&body?) {
                    out.push(e);
                }
            }
            Ok(out)
        };
        let mut all = Vec::new();
        for kind in ENTRY_KINDS {
            all.extend(entries(kind)?.into_iter().map(|e| (kind.to_string(), e)));
        }
        Ok((buckets, all))
    }

    /// The last `count` process starts, newest first: version, last
    /// heartbeat and clean stop (none: it died, was killed or the host went
    /// down).
    pub fn ops_starts(&self, count: u32) -> Result<Vec<Value>> {
        let mut stmt = self.conn.prepare(
            "SELECT started,version,last_seen,stopped FROM ops_starts ORDER BY started DESC LIMIT ?",
        )?;
        let rows = stmt.query_map(params![count], |r| {
            Ok(json!({
                "startedAt": r.get::<_, i64>(0)?,
                "version": r.get::<_, String>(1)?,
                "lastSeenAt": r.get::<_, i64>(2)?,
                "stoppedAt": r.get::<_, Option<i64>>(3)?,
            }))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ---- price leases ---------------------------------------------------

    pub fn price_leases(&self) -> Result<Vec<(String, Value)>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id,body FROM price_leases ORDER BY id")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (id, body) = row?;
            out.push((id, serde_json::from_str(&body)?));
        }
        Ok(out)
    }

    /// Replaces the persisted lease table.
    pub fn save_price_leases(&self, leases: &[(String, Value)]) -> Result<()> {
        self.conn.execute("DELETE FROM price_leases", [])?;
        for (id, body) in leases {
            self.conn.execute(
                "INSERT INTO price_leases VALUES(?,?)",
                params![id, body.to_string()],
            )?;
        }
        Ok(())
    }

    // ---- retention ------------------------------------------------------

    /// Expires results past their TTL and prunes old metadata and events.
    pub fn expire(&self, now: i64) -> Result<()> {
        self.roll_recent(now)?;
        let expired = self.jobs_where(
            "WHERE status IN ('succeeded','failed') AND expires_at<=?",
            params![now],
        )?;
        for mut job in expired {
            job.status = JobStatus::Expired;
            job.args = Value::Null;
            job.logs = Vec::new();
            job.ended_at = Some(now);
            self.put_job(&job)?;
        }
        self.conn.execute(
            "DELETE FROM jobs WHERE status IN ('expired','acknowledged','cancelled') AND created<?",
            params![now - DAY_MS],
        )?;
        self.conn.execute(
            "DELETE FROM idempotency WHERE created<?",
            params![now - DAY_MS],
        )?;
        self.conn.execute(
            "UPDATE jobs SET body=json_set(body,'$.logs',json('[]')) WHERE status='continued' AND expires_at<=?",
            params![now],
        )?;
        self.conn.execute(
            "DELETE FROM jobs WHERE status='continued' AND created<? AND workflow NOT IN
               (SELECT workflow FROM jobs WHERE status IN ('queued','running'))",
            params![now - DAY_MS],
        )?;
        self.conn.execute(
            "DELETE FROM workflows WHERE id NOT IN (SELECT workflow FROM jobs)",
            [],
        )?;
        self.conn.execute(
            "UPDATE event_heads SET pruned=MAX(pruned,COALESCE((SELECT MAX(seq) FROM events
               WHERE events.account=event_heads.account AND created<?),0))",
            params![now - STREAM_RETENTION_MS],
        )?;
        self.conn.execute(
            "DELETE FROM events WHERE created<?",
            params![now - STREAM_RETENTION_MS],
        )?;
        let oldest = utc_day(now - MEASUREMENT_RETENTION_DAYS * DAY_MS);
        self.conn
            .execute("DELETE FROM measurements WHERE day<?", params![oldest])?;
        self.conn
            .execute("DELETE FROM measurement_days WHERE day<?", params![oldest])?;
        self.purge_replays(now - DAY_MS)?;
        Ok(())
    }

    // ---- replays ---------------------------------------------------------

    pub fn put_replay(&self, account: &str, record: &Value) -> Result<()> {
        self.conn.execute(
            "INSERT INTO replays(id,account,program,status,created,ended,body) VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(id) DO UPDATE SET status=excluded.status, ended=excluded.ended, body=excluded.body",
            params![
                record["id"].as_str(),
                account,
                record["program"].as_str(),
                record["status"].as_str(),
                record["createdAt"].as_i64(),
                record["endedAt"].as_i64(),
                record.to_string()
            ],
        )?;
        Ok(())
    }

    pub fn replay(&self, account: &str, id: &str) -> Result<Option<Value>> {
        let body: Option<String> = self
            .conn
            .query_row(
                "SELECT body FROM replays WHERE account=? AND id=?",
                params![account, id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(body.map(|b| serde_json::from_str(&b)).transpose()?)
    }

    /// Replays of an account (of one program), newest first.
    pub fn replays(&self, account: &str, program: Option<&str>, limit: u32) -> Result<Vec<Value>> {
        let mut stmt = self.conn.prepare(
            "SELECT body FROM replays WHERE account=?1 AND (?2 IS NULL OR program=?2)
             ORDER BY created DESC LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![account, program, limit], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(serde_json::from_str(&row?)?);
        }
        Ok(out)
    }

    /// Replays not finished yet, of every account.
    pub fn unfinished_replays(&self) -> Result<Vec<(String, Value)>> {
        let mut stmt = self.conn.prepare(
            "SELECT account, body FROM replays WHERE status IN ('queued','running','cancelling')",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (a, b) = row?;
            out.push((a, serde_json::from_str(&b)?));
        }
        Ok(out)
    }

    /// Unfinished replays of an account.
    pub fn running_replays(&self, account: &str) -> Result<u32> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM replays
             WHERE account=?1 AND status IN ('queued','running','cancelling')",
            params![account],
            |r| r.get(0),
        )?)
    }

    /// Replays of every account for the admin snapshot: how many are
    /// unfinished, how many started since `since`, and the `limit` accounts
    /// with the most unfinished then started ones (`replays_account` index).
    pub fn admin_replays(&self, since: i64, limit: usize) -> Result<Value> {
        let (active, started): (i64, i64) = self.conn.query_row(
            "SELECT COALESCE(SUM(status IN ('queued','running','cancelling')),0),
                    COALESCE(SUM(created>=?1),0) FROM replays",
            params![since],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT account, SUM(status IN ('queued','running','cancelling')) AS active,
                    SUM(created>=?1) AS started, SUM(status='failed' AND created>=?1)
             FROM replays GROUP BY account HAVING active>0 OR started>0
             ORDER BY active DESC, started DESC, account LIMIT ?2",
        )?;
        let rows: Vec<Value> = stmt
            .query_map(params![since, limit as i64], |r| {
                Ok(json!({
                    "account": r.get::<_, String>(0)?,
                    "active": r.get::<_, i64>(1)?,
                    "startedToday": r.get::<_, i64>(2)?,
                    "failedToday": r.get::<_, i64>(3)?,
                }))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(json!({"active": active, "startedToday": started, "accounts": rows}))
    }

    /// History exports of `day` for the admin snapshot: totals and the
    /// `limit` accounts that used the most bytes.
    pub fn admin_exports(&self, day: &str, limit: usize) -> Result<Value> {
        let (accounts, requests, bytes, read_ms): (i64, i64, i64, f64) = self.conn.query_row(
            "SELECT COUNT(*), COALESCE(SUM(requests),0), COALESCE(SUM(bytes),0),
                    COALESCE(SUM(read_ms),0) FROM export_usage WHERE day=?",
            params![day],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        let mut stmt = self.conn.prepare_cached(
            "SELECT account, requests, bytes, read_ms FROM export_usage WHERE day=?
             ORDER BY bytes DESC, account LIMIT ?",
        )?;
        let rows: Vec<Value> = stmt
            .query_map(params![day, limit as i64], |r| {
                Ok(json!({
                    "account": r.get::<_, String>(0)?,
                    "requests": r.get::<_, i64>(1)?,
                    "bytes": r.get::<_, i64>(2)?,
                    "readMs": r.get::<_, f64>(3)?,
                }))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(
            json!({"accounts": accounts, "requests": requests, "bytes": bytes,
            "readMs": read_ms, "top": rows}),
        )
    }

    /// Whether a job of the replay is queued or running (children included).
    pub fn replay_busy(&self, replay: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE json_extract(body,'$.replay')=?
               AND status IN ('queued','running'))",
            params![replay],
            |r| r.get(0),
        )?)
    }

    /// Executions of a replay, oldest first, after the `after`th.
    pub fn replay_jobs(
        &self,
        account: &str,
        replay: &str,
        after: u32,
        limit: u32,
    ) -> Result<Vec<Job>> {
        self.jobs_where(
            "WHERE account=? AND json_extract(body,'$.replay')=? ORDER BY rowid LIMIT ? OFFSET ?",
            params![account, replay, limit, after],
        )
    }

    /// Removes the final jobs of a replay (every status but queued and
    /// running) and answers them, oldest first: their records go to the
    /// replay's feed (`replay::forward_jobs`), the store keeps only work
    /// that still runs.
    pub fn take_replay_jobs(&self, account: &str, replay: &str) -> Result<Vec<Job>> {
        let jobs = self.jobs_where(
            "WHERE account=? AND json_extract(body,'$.replay')=? AND status NOT IN ('queued','running')
             ORDER BY rowid",
            params![account, replay],
        )?;
        for job in &jobs {
            self.conn.execute(
                "DELETE FROM jobs WHERE account=? AND id=?",
                params![account, job.id],
            )?;
        }
        Ok(jobs)
    }

    /// Adds an attempt's usage to its replay (`usage` of the record).
    pub fn charge_replay(&self, replay: &str, usage: &crate::model::Usage) -> Result<()> {
        self.conn.execute(
            "UPDATE replays SET body=json_set(body,
               '$.usage.cpuMs', COALESCE(json_extract(body,'$.usage.cpuMs'),0)+?2,
               '$.usage.readBytes', COALESCE(json_extract(body,'$.usage.readBytes'),0)+?3,
               '$.usage.readMs', COALESCE(json_extract(body,'$.usage.readMs'),0)+?4,
               '$.usage.attempts', COALESCE(json_extract(body,'$.usage.attempts'),0)+1)
             WHERE id=?1",
            params![replay, usage.cpu_ms, usage.read_bytes as i64, usage.read_ms],
        )?;
        Ok(())
    }

    /// Drops the replays ended before `before`, their sandboxed state, the
    /// final jobs left of them and the emits older versions stored.
    pub fn purge_replays(&self, before: i64) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare("SELECT account, program, id FROM replays WHERE ended<?")?;
        let rows: Vec<(String, String, String)> = stmt
            .query_map(params![before], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (account, program, id) in rows {
            self.state_clear(&account, &crate::replay::state_owner(&program, &id))?;
            self.conn
                .execute("DELETE FROM replay_emits WHERE replay=?", params![id])?;
            self.conn.execute(
                "DELETE FROM jobs WHERE json_extract(body,'$.replay')=? AND status NOT IN ('queued','running')",
                params![id],
            )?;
            self.conn
                .execute("DELETE FROM replays WHERE id=?", params![id])?;
        }
        Ok(())
    }

    /// Payload bytes of a JSON value, as charged against limits.
    pub fn bytes(value: &Value) -> u64 {
        json_bytes(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::NewJob;

    fn db() -> (tempfile::TempDir, Db) {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(&dir.path().join("f.sqlite")).unwrap();
        (dir, db)
    }

    fn job(id: &str) -> Job {
        Job::queued(
            NewJob {
                id: Some(id.into()),
                account: "alice".into(),
                program: "p".into(),
                version: "v".into(),
                function: "main".into(),
                ..Default::default()
            },
            now_ms(),
        )
    }

    #[test]
    fn a_job_id_of_another_account_is_never_overwritten() {
        let (_dir, db) = db();
        let alice = job("same-id");
        db.tx(|s| s.put_job(&alice)).unwrap();
        let mut bob = job("same-id");
        bob.account = "bob".into();
        bob.function = "other".into();
        assert!(db.tx(|s| s.put_job(&bob)).is_err());
        let kept = db.read(|s| s.job("alice", "same-id")).unwrap().unwrap();
        assert_eq!(kept.function, "main");
        assert!(db.read(|s| s.job("bob", "same-id")).unwrap().is_none());
    }

    #[test]
    fn the_writes_of_an_attempt_of_a_deleted_program_are_refused() {
        let (_dir, db) = db();
        let program = Program {
            account: "alice".into(),
            name: "p".into(),
            version: "v".into(),
            state_version: 0,
            paused: false,
            state_rev: 0,
        };
        let mut running = job("running");
        running.status = JobStatus::Running;
        db.tx(|s| {
            s.put_program(&program)?;
            s.put_program(&Program {
                name: "pp".into(),
                ..program.clone()
            })?;
            s.put_job(&running)?;
            s.state_apply(
                "alice",
                "p",
                &BTreeMap::from([("k".into(), Some(json!(1)))]),
            )?;
            s.state_apply(
                "alice",
                "p#replay:r1",
                &BTreeMap::from([("k".into(), Some(json!(1)))]),
            )?;
            // A program whose name starts the same keeps its state.
            s.state_apply(
                "alice",
                "pp",
                &BTreeMap::from([("k".into(), Some(json!(2)))]),
            )?;
            s.remember("alice", "p", "token", "running", now_ms())
        })
        .unwrap();
        let deleted = db.tx(|s| s.delete_program("alice", "p")).unwrap().unwrap();
        assert_eq!(deleted.running_executions, vec!["running".to_string()]);
        assert_eq!(deleted.state_keys, 2);
        db.tx(|s| {
            // Every write path of an attempt checks that its job still runs.
            assert!(!s.update_running_usage("alice", "running", &Default::default())?);
            assert!(s.job("alice", "running")?.is_none());
            assert!(s.request("alice", "p", "token")?.is_none());
            assert_eq!(s.state_get("alice", "pp", "k")?, Some(json!(2)));
            assert!(s.delete_program("alice", "p")?.is_none());
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn utc_days() {
        assert_eq!(utc_day(0), "1970-01-01");
        assert_eq!(utc_day(1_762_560_000_000), "2025-11-08");
    }

    #[test]
    fn status_changes_emit_and_ack_redacts() {
        let (_dir, db) = db();
        db.tx(|s| {
            let mut j = job("one");
            s.put_job(&j)?;
            j.status = JobStatus::Succeeded;
            j.result = Some(json!({"secret": 1}));
            j.ended_at = Some(1);
            j.expires_at = Some(2);
            s.put_job(&j)?;
            let stream = s.stream("alice", Some(0), 50)?;
            assert_eq!(stream["items"].as_array().unwrap().len(), 2);
            assert!(stream.to_string().contains("secret"));
            j.status = JobStatus::Acknowledged;
            s.put_job(&j)?;
            assert!(
                !s.stream("alice", Some(0), 50)?
                    .to_string()
                    .contains("secret")
            );
            assert_eq!(s.stream("bob", Some(0), 50)?["items"], json!([]));
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn transactions_roll_back_on_error() {
        let (_dir, db) = db();
        let result: Result<()> = db.tx(|s| {
            s.put_job(&job("x"))?;
            Err(fault(Kind::Limit, "nope").into())
        });
        assert!(result.is_err());
        assert!(db.tx(|s| s.job("alice", "x")).unwrap().is_none());
    }

    fn batch(id: &str, workflow: &str) -> Job {
        let mut j = job(id);
        j.workflow = workflow.into();
        j.subscription = Some("s".into());
        j
    }

    fn due_ids(db: &Db) -> Vec<String> {
        db.read(|s| s.due_jobs(now_ms() + 1))
            .unwrap()
            .into_iter()
            .map(|j| j.id)
            .collect()
    }

    #[test]
    fn pruning_old_rows_keeps_the_order_of_subscription_batches() {
        let (_dir, db) = db();
        db.tx(|s| {
            // Workflow w1 starts first; its first row is an old cancelled job.
            let mut old = batch("w1-old", "w1");
            old.status = JobStatus::Cancelled;
            old.created_at = now_ms() - 2 * DAY_MS;
            s.put_job(&old)?;
            s.put_job(&batch("w2", "w2"))?;
            s.put_job(&batch("w1-next", "w1"))
        })
        .unwrap();
        assert_eq!(due_ids(&db), ["w1-next"]);
        db.tx(|s| s.expire(now_ms())).unwrap();
        assert!(db.tx(|s| s.job("alice", "w1-old")).unwrap().is_none());
        assert_eq!(due_ids(&db), ["w1-next"], "w1 keeps its turn");
    }

    #[test]
    fn a_version_1_store_gets_workflow_order_from_its_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sqlite");
        {
            let db = Db::open(&path).unwrap();
            db.tx(|s| {
                s.put_job(&batch("a1", "wa"))?;
                s.put_job(&batch("b1", "wb"))?;
                s.put_job(&batch("a2", "wa"))
            })
            .unwrap();
            db.exec_batch(
                "ALTER TABLE jobs DROP COLUMN wseq; ALTER TABLE jobs DROP COLUMN spawn;
                 ALTER TABLE workflows DROP COLUMN read_ms;
                 ALTER TABLE measurements DROP COLUMN read_ms;
                 PRAGMA user_version=1;",
            )
            .unwrap();
        }
        let db = Db::open(&path).unwrap();
        let version: i64 = db
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        assert_eq!(due_ids(&db), ["a1", "a2"]);
        assert_eq!(db.read(|s| s.job_spawn("alice", "a1")).unwrap(), Some(None));
    }

    #[test]
    fn a_version_2_store_gets_read_time_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sqlite");
        let j = job("a1");
        {
            let db = Db::open(&path).unwrap();
            db.exec_batch(
                "ALTER TABLE workflows DROP COLUMN read_ms;
                 ALTER TABLE measurements DROP COLUMN read_ms;
                 PRAGMA user_version=2;",
            )
            .unwrap();
            db.lock()
                .conn
                .execute(
                    "INSERT INTO workflows(id,account,attempts,cpu,reads,outputs) VALUES(?,?,1,5.0,7,0)",
                    params![j.workflow, j.account],
                )
                .unwrap();
        }
        let db = Db::open(&path).unwrap();
        let version: i64 = db
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let usage = db.read(|s| s.workflow_usage(&j.workflow)).unwrap();
        assert_eq!((usage.cpu, usage.reads, usage.read_ms), (5.0, 7, 0.0));
        db.tx(|s| {
            s.charge_workflow(
                &j,
                &Charge {
                    read_ms: 250.0,
                    ..Charge::default()
                },
            )?;
            let usage = crate::model::Usage {
                cpu_ms: 10.0,
                read_ms: 40.0,
                ..Default::default()
            };
            s.measure(&j.account, &usage, 0, Ending::Ok)
        })
        .unwrap();
        assert_eq!(
            db.read(|s| s.workflow_usage(&j.workflow)).unwrap().read_ms,
            250.0
        );
        let days = db.read(|s| s.measurements(&j.account)).unwrap();
        assert_eq!(days[0]["readMs"], 40.0);
        assert_eq!(days[0]["cpuMs"], 10.0);
    }

    /// A store created by the production schema (`testdata/schema-v2.sql`:
    /// `main`) or by #34 (`schema-v3.sql`), with rows, upgraded to
    /// [`SCHEMA_VERSION`] in one open: nothing lost, every later column and
    /// table there, and a second open changes nothing.
    fn upgrade_from(schema: &str, version: i64) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("funrun.sqlite");
        let today = utc_day(now_ms());
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(schema).unwrap();
            conn.execute_batch(&format!(
                "INSERT INTO programs VALUES('alice','p','v1',1,0,3);
                 INSERT INTO state VALUES('alice','p','k','{{\"n\":1}}',7);
                 INSERT INTO workflows(id,account,attempts,cpu,reads,outputs) VALUES('w','alice',2,5.0,7,1);
                 INSERT INTO measurements(account,day,attempts,cpu,wall,reads,outputs)
                   VALUES('alice','2026-01-01',4,8.0,9.0,10,11),('alice','{today}',1,2.0,3.0,4,5);"
            ))
            .unwrap();
            let v: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .unwrap();
            assert_eq!(v, version);
        }
        for round in 0..2 {
            let db = Db::open(&path).unwrap();
            let v: i64 = db
                .lock()
                .conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .unwrap();
            assert_eq!(v, SCHEMA_VERSION, "round {round}");
            let columns: Vec<String> = db
                .lock()
                .conn
                .prepare("SELECT name FROM pragma_table_info('measurements')")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            for c in USAGE_COLUMNS.iter().copied().chain([
                "storage_read",
                "storage_written",
                "storage_calls",
                "storage_ms",
            ]) {
                assert!(
                    columns.iter().any(|x| x == c),
                    "measurements.{c} (round {round})"
                );
            }
            for table in [
                "measurement_days",
                "measurement_recent",
                "ops_buckets",
                "export_usage",
                "replays",
                "replay_emits",
                "webhooks",
                "webhook_messages",
            ] {
                let n: i64 = db
                    .lock()
                    .conn
                    .query_row(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?",
                        params![table],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(n, 1, "table {table}");
            }
            let usage = db.read(|s| s.workflow_usage("w")).unwrap();
            assert_eq!((usage.cpu, usage.reads), (5.0, 7));
            if round == 0 {
                // The daily totals were rebuilt from the old rows.
                let days = db.read(|s| s.admin_days("2025-12-31")).unwrap();
                assert_eq!(days.len(), 2);
                assert_eq!(days[0].cpu_ms, 8.0);
                db.tx(|s| {
                    let usage = crate::model::Usage {
                        cpu_ms: 1.0,
                        storage_read_bytes: 100,
                        storage_write_bytes: 50,
                        storage_calls: 2,
                        storage_ms: 1.5,
                        ..Default::default()
                    };
                    s.measure("alice", &usage, 0, Ending::Ok)?;
                    s.measure_storage("bob", 10, 0, 0.5)
                })
                .unwrap();
            }
            let m = db.read(|s| s.measurements("alice")).unwrap();
            assert_eq!(m[0]["day"], today.as_str());
            assert_eq!(m[0]["attempts"], 2);
            assert_eq!(m[0]["cpuMs"], 3.0);
            assert_eq!(m[0]["storageReadBytes"], 100);
            assert_eq!(m[0]["storageCalls"], 2);
            assert_eq!(m[1]["day"], "2026-01-01");
            assert_eq!(m[1]["attempts"], 4);
            // HTTP storage only: listed although no execution ran.
            assert_eq!(
                db.read(|s| s.measurements("bob")).unwrap()[0]["storageCalls"],
                1
            );
            let state: Option<String> = db
                .lock()
                .conn
                .query_row("SELECT value FROM state WHERE account='alice'", [], |r| {
                    r.get(0)
                })
                .optional()
                .unwrap();
            assert_eq!(state.as_deref(), Some("{\"n\":1}"));
        }
    }

    #[test]
    fn the_production_v2_store_upgrades_to_the_current_schema() {
        upgrade_from(include_str!("testdata/schema-v2.sql"), 2);
    }

    #[test]
    fn a_v3_store_upgrades_to_the_current_schema() {
        upgrade_from(include_str!("testdata/schema-v3.sql"), 3);
    }

    #[test]
    fn a_version_3_store_gets_outcome_counters_and_keeps_its_days() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sqlite");
        {
            let db = Db::open(&path).unwrap();
            let mut drop = String::new();
            for column in OUTCOME_COLUMNS.split(',') {
                let name = column.split_whitespace().next().unwrap();
                drop.push_str(&format!("ALTER TABLE measurements DROP COLUMN {name};"));
            }
            db.exec_batch(&format!(
                "DROP INDEX measurements_by_day; DROP TABLE measurement_days; {drop}
                 INSERT INTO measurements(account,day,attempts,cpu) VALUES('a','{}',3,9.0);
                 PRAGMA user_version=3;",
                utc_day(now_ms())
            ))
            .unwrap();
        }
        let db = Db::open(&path).unwrap();
        let version: i64 = db
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        let usage = crate::model::Usage {
            cpu_ms: 1.0,
            ..Default::default()
        };
        db.tx(|s| {
            s.measure("a", &usage, 0, Ending::Cpu)?;
            s.measure("a", &usage, 0, Ending::Ok)?;
            s.measure("b", &usage, 0, Ending::Sandbox)?;
            s.measure_refused("b")
        })
        .unwrap();
        let today = utc_day(now_ms());
        let (a, b) = db
            .read(|s| {
                Ok((
                    s.admin_account_days("a", &today)?,
                    s.admin_account_days("b", &today)?,
                ))
            })
            .unwrap();
        assert_eq!(a[0].cpu_ms, 11.0);
        assert_eq!(a[0].outcomes.get(Ending::Cpu), 1);
        assert_eq!(a[0].outcomes.get(Ending::Ok), 1);
        assert_eq!(b[0].outcomes.get(Ending::Sandbox), 1);
        assert_eq!(b[0].outcomes.get(Ending::Refused), 1);
        // The daily totals were rebuilt from the existing row, then kept up.
        let total = db.read(|s| s.admin_days(&today)).unwrap();
        assert_eq!(total.len(), 1);
        assert_eq!(total[0].cpu_ms, 12.0);
        assert_eq!(total[0].outcomes.get(Ending::Refused), 1);
        assert_eq!(total[0].outcomes.get(Ending::Sandbox), 1);
        // The first scheduler round builds the 30-day ranking from what is there.
        db.tx(|s| s.roll_recent(now_ms())).unwrap();
        let (top, count) = db.read(|s| s.admin_top_recent(&today, 1)).unwrap();
        assert_eq!((top, count), (vec!["a".to_string()], 2));
        assert_eq!(
            db.read(|s| s.admin_top_today(&today, 5)).unwrap(),
            ["a", "b"]
        );
        assert!(db.read(|s| s.measured_since("b", &today)).unwrap());
        assert!(!db.read(|s| s.measured_since("c", &today)).unwrap());
        // The public API keeps its shape: a refusal is not an attempt.
        let public = db.read(|s| s.measurements("b")).unwrap();
        assert_eq!(public[0]["attempts"], 1);
        assert!(public[0].get("refused").is_none());
    }

    #[test]
    fn old_measurements_are_pruned_and_queues_are_counted_per_account() {
        let (_dir, db) = db();
        let old = utc_day(now_ms() - (MEASUREMENT_RETENTION_DAYS + 1) * DAY_MS);
        db.exec_batch(&format!(
            "INSERT INTO measurements(account,day,attempts) VALUES('a','{old}',1);
             INSERT INTO measurement_days(day,attempts) VALUES('{old}',1);"
        ))
        .unwrap();
        db.tx(|s| {
            s.put_job(&job("q1"))?;
            s.put_job(&job("q2"))?;
            s.expire(now_ms())
        })
        .unwrap();
        assert!(db.read(|s| s.admin_days("0000-00-00")).unwrap().is_empty());
        assert_eq!(
            db.read(|s| s.admin_top_recent("0000-00-00", 5)).unwrap().1,
            0
        );
        let queues = db.read(|s| s.admin_queues(now_ms())).unwrap();
        assert_eq!(queues.len(), 1);
        assert_eq!((queues[0].queued, queues[0].running), (2, 0));
        // Both are ready now: the oldest's time is reported.
        assert!(queues[0].oldest_ready_at.is_some_and(|t| t <= now_ms()));
        let earlier = db.read(|s| s.admin_queues(0)).unwrap();
        assert_eq!(earlier[0].oldest_ready_at, None, "not ready yet at t=0");
        let ready = db.read(|s| s.admin_ready(now_ms())).unwrap();
        assert_eq!(ready.len(), 1);
        assert_eq!((ready[0].jobs, ready[0].replay), (2, false));
        assert!(db.read(|s| s.admin_ready(0)).unwrap().is_empty());
        assert!(db.file_bytes() > 0);
    }

    /// `measurement_recent` always equals the last 30 days of
    /// `measurements`, day after day, after a gap, and after a long gap.
    #[test]
    fn the_30_day_ranking_follows_the_days() {
        let (_dir, db) = db();
        let base = 1_800_000_000_000 - 1_800_000_000_000 % DAY_MS;
        // One day of measurements, as `measure` writes them that day.
        let measure_day = |d: i64| {
            db.tx(|s| {
                for (a, n) in [("a", 1i64), ("b", 2)] {
                    // b stops measuring after day 45.
                    if a == "b" && d > 45 {
                        continue;
                    }
                    let day = utc_day(base + d * DAY_MS);
                    s.conn.execute(
                        "INSERT INTO measurements(account,day,attempts,cpu) VALUES(?,?,?,?)",
                        params![a, day, n, n as f64 + 0.5],
                    )?;
                    s.add_recent(a, &day, n, n as f64 + 0.5)?;
                }
                Ok(())
            })
            .unwrap()
        };
        // History from before the table existed: days 0..=40.
        for d in 0..=40 {
            measure_day(d);
        }
        db.exec_batch("DELETE FROM measurement_recent").unwrap();
        let expected = |today: i64| -> Vec<(String, i64, f64)> {
            let first = utc_day(base + (today - RECENT_DAYS + 1) * DAY_MS);
            let last = utc_day(base + today * DAY_MS);
            let lock = db.lock();
            let mut stmt = lock
                .conn
                .prepare(
                    "SELECT account,SUM(attempts),SUM(cpu) FROM measurements
                     WHERE day>=? AND day<=? GROUP BY account ORDER BY account",
                )
                .unwrap();
            stmt.query_map(params![first, last], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };
        let actual = || -> Vec<(String, i64, f64)> {
            let lock = db.lock();
            let mut stmt = lock
                .conn
                .prepare("SELECT account,attempts,cpu FROM measurement_recent ORDER BY account")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        // Built at day 40 (no window stored yet), then day by day, then a
        // 5-day gap (service down), then a gap longer than the window
        // (rebuilt). Each day: the first round rolls, then the day measures.
        db.tx(|s| s.roll_recent(base + 40 * DAY_MS + 3_600_000))
            .unwrap();
        assert_eq!(actual(), expected(40), "day 40");
        for today in (41..=60).chain([65, 79]) {
            db.tx(|s| s.roll_recent(base + today * DAY_MS + 3_600_000))
                .unwrap();
            measure_day(today);
            assert_eq!(actual(), expected(today), "day {today}");
        }
        // b has no day left in the window: gone from the ranking and count.
        let first = utc_day(base + (79 - RECENT_DAYS + 1) * DAY_MS);
        let (top, count) = db.read(|s| s.admin_top_recent(&first, 5)).unwrap();
        assert_eq!((top, count), (vec!["a".to_string()], 1));
    }

    #[test]
    fn state_delta_and_sizes() {
        let (_dir, db) = db();
        db.tx(|s| {
            s.put_program(&Program {
                account: "a".into(),
                name: "p".into(),
                version: "v".into(),
                state_version: 0,
                paused: false,
                state_rev: 0,
            })?;
            let mut delta = BTreeMap::new();
            delta.insert("k".to_string(), Some(json!("abc")));
            delta.insert("gone".to_string(), None);
            s.state_apply("a", "p", &delta)?;
            assert_eq!(s.state_get("a", "p", "k")?, Some(json!("abc")));
            assert_eq!(s.state_bytes("a", "p")?, 6);
            assert_eq!(s.program("a", "p")?.unwrap().state_rev, 1);
            Ok(())
        })
        .unwrap();
    }
}
