//! Scheduling and lifecycle (`engine.ts`): deployments, launches,
//! cancellation, acknowledgement and the fair scheduling round. Database
//! mutations are synchronous transactions; everything that waits (sandbox
//! processes, upstream calls) is async.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use funrun_proto::ipc::{ExecutionMeta, Outcome, RunRequest};
use funrun_proto::limits::ExecLimits;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::attempt;
use crate::error::{Error, Fault, Kind, Result, fault, fault_msg, invalid};
use crate::model::{
    Job, JobStatus, Manifest, NewJob, Options, Program, is_name, json_bytes, now_ms, random_id,
    sha256_hex,
};
use crate::monitor::{Ending, Monitor};
use crate::policy;
use crate::round_robin::RoundRobin;
use crate::sandbox::{ExecEvent, Pool, failure_fault};
use crate::store::Db;
use crate::subscriptions;
use crate::upstream::Upstream;
use crate::verdicts::Verdicts;

/// An explicit launch (`POST /v1/programs/{name}/invoke` without `requestId`).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Launch {
    pub function: String,
    pub args: Value,
    #[serde(default)]
    pub on_complete: Option<String>,
}

/// A running attempt, as the engine sees it.
pub(crate) struct Active {
    pub job: Job,
    pub abort: watch::Sender<Option<Fault>>,
    pub done: watch::Receiver<bool>,
}

/// The slot of an inline replay attempt ([`Engine::enter_inline`]): freed,
/// and the scheduler woken, when dropped.
pub(crate) struct InlineSlot {
    engine: Arc<Engine>,
    id: String,
    pub abort: watch::Receiver<Option<Fault>>,
    done: watch::Sender<bool>,
}

impl InlineSlot {
    /// Keeps the slot for the next attempt of the replay (`job`): the
    /// scheduler's checks then follow that execution.
    pub(crate) fn rebind(&mut self, job: &Job) {
        let mut state = self.engine.lock();
        if let Some(mut active) = state.active.remove(&self.id) {
            active.job = identity(job);
            state.active.insert(job.id.clone(), active);
        }
        self.id = job.id.clone();
    }

    /// Whether an abort reached this slot (it is then dropped).
    pub(crate) fn aborted(&self) -> bool {
        self.abort.borrow().is_some()
    }
}

/// What the engine keeps of an inline attempt: the job without its
/// arguments (a large delivery is not copied).
fn identity(job: &Job) -> Job {
    let mut kept = Job::queued(
        crate::model::NewJob {
            id: Some(job.id.clone()),
            account: job.account.clone(),
            program: job.program.clone(),
            version: job.version.clone(),
            function: job.function.clone(),
            workflow: Some(job.workflow.clone()),
            replay: job.replay.clone(),
            ..Default::default()
        },
        job.created_at,
    );
    kept.status = job.status;
    kept.attempt = job.attempt;
    kept
}

impl Drop for InlineSlot {
    fn drop(&mut self) {
        self.engine.lock().active.remove(&self.id);
        let _ = self.done.send(true);
        self.engine.job_changed();
    }
}

impl EngineState {
    fn is_awaited(&self, job: &Job) -> bool {
        self.awaited
            .contains_key(&(job.account.clone(), job.id.clone()))
    }

    fn unawait(&mut self, account: &str, ids: &[String]) {
        for id in ids {
            let key = (account.to_string(), id.clone());
            if let Some(count) = self.awaited.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.awaited.remove(&key);
                }
            }
        }
    }
}

#[derive(Default)]
struct EngineState {
    active: HashMap<String, Active>,
    /// Executions blocked in `ctx.jobs.wait`, per account.
    waiting: HashMap<String, u32>,
    /// (account, job id) that those executions wait for (of their own
    /// workflow, see [`WaitSlot::track`]), and how many wait for each: they
    /// may start on a draining process ([`Pool::can_host`]).
    awaited: HashMap<(String, String), u32>,
    stopping: bool,
    turns: RoundRobin,
}

pub struct Engine {
    pub db: Arc<Db>,
    pub options: Arc<Options>,
    pub upstream: Arc<dyn Upstream>,
    /// Cached `upstream.allowed` answers (see [`Verdicts`]).
    pub verdicts: Arc<Verdicts>,
    pub pool: Arc<Pool>,
    /// Counters, incidents and trend of the admin snapshot.
    pub monitor: Arc<Monitor>,
    /// User storage, when `options.storage.dir` is set.
    pub storage: Option<Arc<crate::storage::UserStorage>>,
    /// What running replays send to their users (`crate::replay_feed`).
    pub feeds: Arc<crate::replay_feed::Feeds>,
    /// Per account: host operations left this second (may be negative) and
    /// when they were refilled ([`Engine::op_delay`]).
    ops: Mutex<HashMap<String, (f64, std::time::Instant)>>,
    /// Wakes the scheduler loop (new work, finished attempt).
    pub wake: Arc<Notify>,
    /// Bumped whenever a job changes status (`ctx.jobs.wait` listens to it).
    changed: watch::Sender<u64>,
    state: Mutex<EngineState>,
    /// Programs being deployed. Its own lock, never held while taking
    /// another: event delivery reads it inside database transactions.
    deploying: Mutex<HashSet<(String, String)>>,
    /// `ctx.compute` server time reserved by the executions running that
    /// called it (and by `POST /v1/compute` calls), per account
    /// ([`Engine::reserve_compute`]).
    compute_reserved: Mutex<HashMap<String, u64>>,
}

/// Server time of an account's daily `ctx.compute` budget held by one
/// execution from its first `ctx.compute` call until it ends (its usage
/// recorded first): concurrent executions share what is left instead of
/// each getting all of it. Never empty.
pub struct ComputeReservation {
    engine: Arc<Engine>,
    account: String,
    pub ms: u64,
}

impl Drop for ComputeReservation {
    fn drop(&mut self) {
        let mut r = self.engine.compute_reserved.lock().unwrap();
        if let Some(held) = r.get_mut(&self.account) {
            *held = held.saturating_sub(self.ms);
            if *held == 0 {
                r.remove(&self.account);
            }
        }
    }
}

/// Why [`Engine::reserve_compute`] gave nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComputeRefusal {
    /// The account used its day: `retry_after_ms` is until 00:00 UTC.
    Used { retry_after_ms: u64 },
    /// What is left of the day is held by the account's other executions
    /// running (each holds its share from its first `ctx.compute` call
    /// until it ends): free again when one ends.
    Held { held_ms: u64, retry_after_ms: u64 },
}

/// Suggested wait when the budget is only held by running executions.
pub const COMPUTE_HELD_RETRY_MS: u64 = 5_000;

impl ComputeRefusal {
    pub fn code(&self) -> &'static str {
        "compute_limit"
    }

    pub fn retry_after_ms(&self) -> u64 {
        match *self {
            ComputeRefusal::Used { retry_after_ms }
            | ComputeRefusal::Held { retry_after_ms, .. } => retry_after_ms,
        }
    }

    pub fn message(&self) -> String {
        match *self {
            ComputeRefusal::Used { .. } => {
                "This account used its daily ctx.compute budget: it resumes after 00:00 UTC".into()
            }
            ComputeRefusal::Held { held_ms, .. } => format!(
                "What is left of this account's daily ctx.compute budget ({} s) is reserved by its other executions computing now: retry in a few seconds (retryAfterMs), when one of them ends",
                held_ms.div_ceil(1000)
            ),
        }
    }

    /// The answer to `HostOp::ComputeAllowance`.
    pub fn grant(&self) -> funrun_proto::ipc::ComputeGrant {
        funrun_proto::ipc::ComputeGrant {
            ms: 0,
            refused: Some(funrun_proto::ipc::ComputeRefused {
                code: self.code().into(),
                message: self.message(),
                retry_after_ms: Some(self.retry_after_ms()),
            }),
        }
    }
}

/// Attempts running and blocked in `ctx.jobs.wait`, per account.
#[derive(Clone, Debug, Default)]
pub struct LiveCounts {
    pub running: HashMap<String, usize>,
    /// Of which replay attempts (they share `replay.parallel` slots).
    pub replaying: HashMap<String, usize>,
    /// (account, program) being deployed.
    pub deploying_programs: HashSet<(String, String)>,
    pub waiting: HashMap<String, u32>,
    /// Deployments in progress.
    pub deploying: usize,
    pub stopping: bool,
}

/// A reserved `ctx.jobs.wait` slot (see [`Engine::enter_wait`]).
pub(crate) struct WaitSlot {
    engine: Arc<Engine>,
    account: String,
    /// The waiting execution's workflow: only jobs of it count as awaited
    /// (its children and their continuations, not other work of the account).
    workflow: String,
    /// Jobs registered in [`EngineState::awaited`].
    awaited: Vec<String>,
}

impl WaitSlot {
    /// The jobs the execution waits for now: `(id, workflow)` of each one
    /// not ended (the last of its continuations).
    pub(crate) fn track(&mut self, pending: &[(String, String)]) {
        let ids: Vec<String> = pending
            .iter()
            .filter(|(_, workflow)| *workflow == self.workflow)
            .map(|(id, _)| id.clone())
            .collect();
        if ids == self.awaited {
            return;
        }
        let mut state = self.engine.lock();
        state.unawait(&self.account, &self.awaited);
        for id in &ids {
            *state
                .awaited
                .entry((self.account.clone(), id.clone()))
                .or_default() += 1;
        }
        self.awaited = ids;
    }
}

impl Drop for WaitSlot {
    fn drop(&mut self) {
        let mut state = self.engine.lock();
        if let Some(count) = state.waiting.get_mut(&self.account) {
            *count = count.saturating_sub(1);
        }
        state.unawait(&self.account, &self.awaited);
    }
}

struct DeployGuard<'a> {
    engine: &'a Engine,
    key: (String, String),
}

impl Drop for DeployGuard<'_> {
    fn drop(&mut self) {
        self.engine.deploying_set().remove(&self.key);
    }
}

impl Engine {
    /// Builds an engine and recovers attempts a previous process left running.
    pub fn new(
        db: Arc<Db>,
        options: Options,
        upstream: Arc<dyn Upstream>,
        pool: Arc<Pool>,
    ) -> Result<Arc<Engine>> {
        Engine::with_monitor(db, options, upstream, pool, Arc::new(Monitor::default()))
    }

    /// [`Engine::new`] reporting to `monitor` (the service's, shared with
    /// the live index).
    pub fn with_monitor(
        db: Arc<Db>,
        options: Options,
        upstream: Arc<dyn Upstream>,
        pool: Arc<Pool>,
        monitor: Arc<Monitor>,
    ) -> Result<Arc<Engine>> {
        pool.attach(monitor.clone());
        let verdicts = Verdicts::new(
            upstream.clone(),
            Duration::from_millis(options.verdict_ttl_ms),
            Duration::from_millis(options.verdict_error_ttl_ms),
        );
        let storage = match options.storage.dir {
            Some(_) => Some(crate::storage::UserStorage::open(options.storage.clone())?),
            None => None,
        };
        let feeds = Arc::new(crate::replay_feed::Feeds::new(options.replay.feed.clone()));
        let engine = Arc::new(Engine {
            storage,
            feeds,
            ops: Mutex::new(HashMap::new()),
            db,
            options: Arc::new(options),
            upstream,
            verdicts,
            pool,
            monitor,
            wake: Arc::new(Notify::new()),
            changed: watch::channel(0).0,
            state: Mutex::new(EngineState::default()),
            deploying: Mutex::new(HashSet::new()),
            compute_reserved: Mutex::new(HashMap::new()),
        });
        engine.recover()?;
        let since = now_ms() - (crate::monitor::BUCKETS as i64) * crate::monitor::BUCKET_MS;
        let (buckets, entries) = engine.db.read(|s| s.ops_load(since))?;
        engine.monitor.restore(buckets, entries);
        engine.save_monitor();
        crate::replay::recover(&engine)?;
        Ok(engine)
    }

    /// Reserves for one execution of `account` (at its first `ctx.compute`
    /// call) or one `POST /v1/compute` call at most `cap_ms` of what is left
    /// of the account's daily `ctx.compute` budget: the day's measured usage
    /// and what the account's other executions hold are taken out. Released
    /// when the guard drops, after the execution's usage is recorded.
    pub fn reserve_compute(
        self: &Arc<Self>,
        account: &str,
        cap_ms: u64,
    ) -> std::result::Result<ComputeReservation, ComputeRefusal> {
        let now = now_ms();
        // The day's usage is read under the reservations' lock: an
        // execution records its usage, then drops its reservation (which
        // takes this lock), so a usage read before the lock could miss what
        // a reservation released in between had used, and grant it twice.
        let mut r = self.compute_reserved.lock().unwrap();
        let used = self.db.read(|s| s.compute_ms_today(account)).unwrap_or(0.0);
        let held = r.get(account).copied().unwrap_or(0);
        // 0: no daily cap (the day's usage is still recorded).
        let day_left = match self.options.account.compute_daily_ms {
            0 => u64::MAX,
            daily => (daily as f64 - used).max(0.0) as u64,
        };
        let ms = cap_ms.min(day_left.saturating_sub(held));
        if ms == 0 {
            const DAY_MS: i64 = 86_400_000;
            return Err(if day_left == 0 || cap_ms == 0 {
                ComputeRefusal::Used {
                    retry_after_ms: ((now.div_euclid(DAY_MS) + 1) * DAY_MS - now).max(1) as u64,
                }
            } else {
                ComputeRefusal::Held {
                    held_ms: held.min(day_left),
                    retry_after_ms: COMPUTE_HELD_RETRY_MS,
                }
            });
        }
        *r.entry(account.to_string()).or_default() += ms;
        Ok(ComputeReservation {
            engine: self.clone(),
            account: account.to_string(),
            ms,
        })
    }

    /// `ctx.compute` time the account's executions (and compute calls)
    /// running hold now.
    pub fn compute_held(&self, account: &str) -> u64 {
        self.compute_reserved
            .lock()
            .unwrap()
            .get(account)
            .copied()
            .unwrap_or(0)
    }

    /// Writes the monitor's new history and this process' heartbeat (about
    /// once a minute, and at stop).
    pub fn save_monitor(&self) {
        let pending = self.monitor.pending();
        let saved = self.db.tx(|s| {
            s.ops_save(
                &pending,
                self.monitor.started_ms,
                &self.monitor.version,
                now_ms(),
            )
        });
        match saved {
            // Marked saved only now: a failed write is retried next time.
            Ok(()) => self.monitor.saved(&pending),
            Err(error) => {
                self.monitor
                    .incident("store_error", None, &[("message", &error.to_string())])
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, EngineState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Fails (and so retries) attempts interrupted by a restart, in one
    /// transaction. Their children stay: a retry finds them again.
    fn recover(&self) -> Result<()> {
        let now = now_ms();
        let mut interrupted = Vec::new();
        self.db.tx(|s| {
            s.release_webhook_leases()?;
            // Output the interrupted attempts reserved and did not use.
            s.refund_output_holds()?;
            for job in s.active_jobs()? {
                if job.status == JobStatus::Running {
                    // The attempt's usage died with the previous process.
                    s.measure(
                        &job.account,
                        &crate::model::Usage::default(),
                        0,
                        Ending::Infra,
                    )?;
                    interrupted.push(job.clone());
                    policy::fail_job(
                        s,
                        &self.options,
                        &job,
                        crate::error::Failure::new(
                            Kind::Infrastructure,
                            "service_restarted",
                            "Execution process was interrupted",
                        ),
                        now,
                    )?;
                }
            }
            Ok(())
        })?;
        for job in interrupted {
            self.monitor.attempt(
                &job.account,
                &job.program,
                &job.id,
                Ending::Infra,
                Some("service_restarted"),
                0.0,
                0.0,
                0.0,
            );
        }
        Ok(())
    }

    /// Counts a launch or `ctx.jobs.start` refused for a full queue.
    pub(crate) fn refused(&self, account: &str, program: &str, error: &Error) {
        if !matches!(error, Error::Fault(f) if f.code() == "service_capacity") {
            return;
        }
        self.monitor.attempt(
            account,
            program,
            "",
            Ending::Refused,
            Some("service_capacity"),
            0.0,
            0.0,
            0.0,
        );
        if let Err(error) = self.db.tx(|s| s.measure_refused(account)) {
            self.monitor
                .incident("store_error", None, &[("message", &error.to_string())]);
        }
    }

    /// Takes an execution slot for an attempt that the replay driver runs
    /// itself (`replay.rs`, inline deliveries): the same bounds as
    /// [`Engine::start_job`] (account slots, replay slots, deployment, pool),
    /// and the same stops (cancel, revocation, forced deployment, service
    /// stop) through the returned abort channel. `None`: no slot now; an
    /// error when the service stops.
    pub(crate) fn enter_inline(self: &Arc<Self>, job: &Job) -> Result<Option<InlineSlot>> {
        let parallel = self.options.account.parallel_executions as usize;
        let mut state = self.lock();
        let busy = state
            .active
            .values()
            .filter(|a| a.job.account == job.account)
            .count();
        let replaying = state
            .active
            .values()
            .filter(|a| a.job.account == job.account && a.job.replay.is_some())
            .count();
        if state.stopping {
            return Err(fault(Kind::Infrastructure, "service_stopping").into());
        }
        if busy >= parallel
            || replaying >= self.options.replay.parallel as usize
            || state.active.len() >= self.options.max_running
            || self.is_deploying(&job.account, &job.program)
            // A refused account asks the pool for nothing (no drain for it),
            // as in the scheduler's rounds.
            || matches!(
                self.verdicts.peek(&job.account),
                Some(Ok(false)) | Some(Err(_))
            )
            || !self.pool.can_host(&job.account, state.is_awaited(job))
        {
            return Ok(None);
        }
        let (abort_tx, abort_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(false);
        state.active.insert(
            job.id.clone(),
            Active {
                job: identity(job),
                abort: abort_tx,
                done: done_rx,
            },
        );
        drop(state);
        let slot = InlineSlot {
            engine: self.clone(),
            id: job.id.clone(),
            abort: abort_rx,
            done: done_tx,
        };
        // Read once the slot is visible: a deletion of the program that
        // commits before this read is seen here (the slot is given back);
        // one that commits after finds the slot in `active` and stops it.
        if let Some(replay) = &job.replay {
            let live = self
                .db
                .read(|s| s.replay(&job.account, replay))?
                .is_some_and(|r| r["status"] == "running");
            if !live {
                return Ok(None);
            }
        }
        Ok(Some(slot))
    }

    /// Stops the inline attempts of a replay (its queued and running jobs
    /// are cancelled in the store by `replay::cancel`).
    pub(crate) fn abort_replay(&self, replay: &str) {
        let ids: Vec<String> = self
            .lock()
            .active
            .values()
            .filter(|a| a.job.replay.as_deref() == Some(replay))
            .map(|a| a.job.id.clone())
            .collect();
        for id in ids {
            self.abort(&id, fault(Kind::Permission, "cancelled"));
        }
    }

    /// How long a host operation of `account` waits for the account's
    /// rate (`Options::ops_per_sec`, one second of burst, at most one second
    /// of wait): the orchestrator's work for one account stays bounded,
    /// whatever its executions ask.
    pub(crate) fn op_delay(&self, account: &str) -> Duration {
        let rate = f64::from(self.options.ops_per_sec);
        if rate <= 0.0 {
            return Duration::ZERO;
        }
        let mut ops = self.ops.lock().unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        if ops.len() > 10_000 {
            ops.retain(|_, (_, at)| now.duration_since(*at) < Duration::from_secs(1));
        }
        let (left, at) = ops.entry(account.to_string()).or_insert((rate, now));
        *left = (*left + now.duration_since(*at).as_secs_f64() * rate).min(rate);
        *at = now;
        // Never more than a second in debt: a flood waits, it does not queue.
        *left = (*left - 1.0).max(-rate);
        Duration::from_secs_f64((-*left).max(0.0) / rate)
    }

    pub(crate) fn job_changed(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
        self.wake.notify_one();
    }

    pub(crate) fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Whether a deployment of the program is running: it then accepts no
    /// launches, pauses or event deliveries.
    pub fn is_deploying(&self, account: &str, program: &str) -> bool {
        self.deploying_set()
            .contains(&(account.to_string(), program.to_string()))
    }

    fn deploying_set(&self) -> MutexGuard<'_, HashSet<(String, String)>> {
        self.deploying.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Ids of the attempts running now.
    pub fn running(&self) -> Vec<String> {
        self.lock().active.keys().cloned().collect()
    }

    /// What runs now, from memory (the admin snapshot).
    pub fn live_counts(&self) -> LiveCounts {
        let state = self.lock();
        let mut running: HashMap<String, usize> = HashMap::new();
        let mut replaying: HashMap<String, usize> = HashMap::new();
        for a in state.active.values() {
            *running.entry(a.job.account.clone()).or_default() += 1;
            if a.job.replay.is_some() {
                *replaying.entry(a.job.account.clone()).or_default() += 1;
            }
        }
        let deploying_programs = self.deploying_set().clone();
        LiveCounts {
            running,
            replaying,
            waiting: state.waiting.clone(),
            deploying: deploying_programs.len(),
            deploying_programs,
            stopping: state.stopping,
        }
    }

    /// Fails unless the gateway lets the account use functions (cached
    /// answer, see [`Verdicts`]).
    pub async fn authorize(&self, account: &str) -> Result<()> {
        if !self.verdicts.get(account).await? {
            return Err(fault(Kind::Permission, "functions_disabled").into());
        }
        Ok(())
    }

    // ---- waits (ctx.jobs.wait) -----------------------------------------

    /// Reserves a wait slot: at most `parallel - 1` executions of an account,
    /// and fewer than half of `max_running` overall, may block in
    /// `ctx.jobs.wait`, so the jobs they wait for can always run. The slot is
    /// released when the returned guard drops (also when the wait is aborted).
    pub(crate) fn enter_wait(
        engine: &Arc<Engine>,
        account: &str,
        workflow: &str,
    ) -> Option<WaitSlot> {
        let limit = engine.options.account.max_job_waits();
        let global = (engine.options.max_running / 2).max(1) as u32;
        let mut state = engine.lock();
        let total: u32 = state.waiting.values().sum();
        let count = state.waiting.entry(account.to_string()).or_default();
        if *count >= limit || total >= global {
            return None;
        }
        *count += 1;
        Some(WaitSlot {
            engine: engine.clone(),
            account: account.to_string(),
            workflow: workflow.to_string(),
            awaited: Vec::new(),
        })
    }

    // ---- deployments ----------------------------------------------------

    pub async fn deploy(
        &self,
        account: &str,
        program: &str,
        code: &str,
        force: bool,
    ) -> Result<Value> {
        if !is_name(program) {
            return Err(invalid(
                "program name",
                "expected ^[A-Za-z][A-Za-z0-9_-]{0,63}$",
            ));
        }
        if code.len() as u64 > self.options.account.bundle_bytes {
            return Err(fault(Kind::Limit, "bundle_too_large").into());
        }
        self.authorize(account).await?;
        let key = (account.to_string(), program.to_string());
        {
            if self.lock().stopping {
                return Err(fault(Kind::Infrastructure, "service_stopping").into());
            }
            if !self.deploying_set().insert(key.clone()) {
                return Err(fault(Kind::Program, "deployment_in_progress").into());
            }
        }
        let _guard = DeployGuard { engine: self, key };
        self.activate(account, program, code, force).await
    }

    async fn activate(
        &self,
        account: &str,
        program: &str,
        code: &str,
        force: bool,
    ) -> Result<Value> {
        let version = sha256_hex(code.as_bytes());
        let result = self
            .checked_activation(account, program, &version, code, force)
            .await;
        // A refused bundle does not stay loaded; nor does a version pruned by
        // this deployment.
        self.unload_stale(account).await;
        result
    }

    /// Unloads, in the account's live process, every bundle that is no
    /// longer a stored version.
    pub async fn unload_stale(&self, account: &str) {
        let Some(sandbox) = self.pool.current(account) else {
            return;
        };
        let Ok(kept) = self.db.tx(|s| s.version_hashes(account)) else {
            return;
        };
        for hash in sandbox.loaded() {
            if !kept.contains(&hash) {
                sandbox.unload(&hash).await;
            }
        }
    }

    /// Loads the bundle in the account's sandbox and returns its validated
    /// manifest (`Loaded` answers it; top-level code has no SDK access).
    async fn load_manifest(&self, account: &str, version: &str, code: &str) -> Result<Manifest> {
        let sandbox = self.pool.get(account).await?;
        let load_timeout = Duration::from_millis(self.options.load_ms + self.options.kill_grace_ms);
        let reported = match tokio::time::timeout(load_timeout, sandbox.load(version, code)).await {
            Ok(loaded) => loaded?,
            Err(_) => {
                sandbox.kill(fault(Kind::Infrastructure, "sandbox_killed"));
                return Err(fault(Kind::Infrastructure, "sandbox_load_timeout").into());
            }
        };
        // Untrusted: validated as if it came from the network.
        let value = serde_json::to_value(&reported)?;
        Ok(Manifest::decode(
            &value,
            self.options.account.max_subscriptions,
        )?)
    }

    async fn checked_activation(
        &self,
        account: &str,
        program: &str,
        version: &str,
        code: &str,
        force: bool,
    ) -> Result<Value> {
        let version = version.to_string();
        let manifest = self.load_manifest(account, &version, code).await?;
        let previous = self.db.tx(|s| s.program(account, program))?;
        let incompatible = previous
            .as_ref()
            .is_some_and(|p| p.state_version != manifest.state_version);
        if incompatible && manifest.migration.is_none() {
            return Err(fault(Kind::Program, "migration_required").into());
        }
        let old_jobs = self.db.tx(|s| s.program_active_jobs(account, program))?;
        if incompatible && !old_jobs.is_empty() && !force {
            return Err(fault_msg(
                Kind::Program,
                "migration_requires_idle_program",
                "Wait for existing executions or force this deployment",
            )
            .into());
        }
        // Validate the migration against a snapshot before cancelling old jobs.
        let mut migrated = None;
        let mut snapshot = None;
        if let (true, Some(previous), Some(migration)) =
            (incompatible, &previous, &manifest.migration)
        {
            let state = self.db.tx(|s| s.state_all(account, program))?;
            let result = self
                .pure_run(
                    account,
                    program,
                    &version,
                    code,
                    migration,
                    json!({"from": previous.state_version, "to": manifest.state_version, "state": state}),
                    "migration_must_be_pure",
                    "A migration has no SDK access",
                )
                .await?;
            migrated = Some(self.check_migrated(result)?);
            snapshot = Some((previous.state_rev, state));
        }
        self.authorize(account).await?;
        let head = self.upstream.events(0, 1).await?.head_seq;
        let now = now_ms();
        let options = self.options.clone();
        self.db.tx(|s| {
            let current = s.program(account, program)?;
            // A migration is rejected if the state changed while it was checked.
            if let Some((rev, state)) = &snapshot {
                let unchanged = match &current {
                    Some(c) => c.state_rev == *rev || &s.state_all(account, program)? == state,
                    None => false,
                };
                if !unchanged {
                    return Err(fault(Kind::Program, "state_changed_during_migration").into());
                }
            }
            if current.is_none()
                && s.programs(Some(account))?.len() >= options.account.max_programs as usize
            {
                return Err(fault(Kind::Limit, "program_count_limit").into());
            }
            s.prune_versions(account, program)?;
            if s.code_bytes(account)? + code.len() as u64 > options.account.stored_code_bytes {
                return Err(fault(Kind::Limit, "stored_code_limit").into());
            }
            if force {
                for job in s.program_active_jobs(account, program)? {
                    s.cancel_job(account, &job.id, now)?;
                }
            }
            s.put_version(account, program, &version, code, &manifest)?;
            if current.is_none() {
                s.state_clear(account, program)?;
            }
            s.put_program(&Program {
                account: account.to_string(),
                name: program.to_string(),
                version: version.clone(),
                state_version: manifest.state_version,
                paused: false,
                state_rev: 0,
            })?;
            if let Some(state) = &migrated {
                s.state_replace(account, program, state)?;
            }
            subscriptions::reconcile(
                s,
                account,
                program,
                &manifest,
                current.as_ref().or(previous.as_ref()),
                head,
                now,
            )
        })?;
        self.job_changed();
        if force {
            let running: Vec<watch::Receiver<bool>> = {
                let state = self.lock();
                state
                    .active
                    .values()
                    .filter(|a| a.job.account == account && a.job.program == program)
                    .map(|a| {
                        a.abort.send_if_modified(|r| {
                            r.is_none() && {
                                *r = Some(fault(Kind::Permission, "cancelled"));
                                true
                            }
                        });
                        a.done.clone()
                    })
                    .collect()
            };
            for mut done in running {
                let _ = done.wait_for(|d| *d).await;
            }
        }
        Ok(json!({"version": version, "manifest": manifest}))
    }

    fn check_migrated(&self, value: Value) -> Result<serde_json::Map<String, Value>> {
        let Value::Object(state) = value else {
            return Err(invalid("migrated state", "expected an object"));
        };
        let limits = &self.options.account;
        let mut total = 0u64;
        for (key, value) in &state {
            if !is_name(key) {
                return Err(invalid("migrated state", format!("invalid key {key}")));
            }
            let size = json_bytes(value);
            if size > limits.state_value_bytes {
                return Err(fault(Kind::Limit, "state_value_too_large").into());
            }
            total += size + key.len() as u64;
        }
        if total > limits.state_bytes_per_program {
            return Err(fault(Kind::Limit, "state_too_large").into());
        }
        Ok(state)
    }

    /// Runs a deployment check (manifest, migration) in the account sandbox.
    /// It has no SDK access: any host op fails it with `op_code`.
    #[allow(clippy::too_many_arguments)]
    async fn pure_run(
        &self,
        account: &str,
        program: &str,
        version: &str,
        code: &str,
        function: &str,
        args: Value,
        op_code: &str,
        op_message: &str,
    ) -> Result<Value> {
        let sandbox = self.pool.get(account).await?;
        let load_timeout = Duration::from_millis(self.options.load_ms + self.options.kill_grace_ms);
        match tokio::time::timeout(load_timeout, sandbox.load(version, code)).await {
            Ok(loaded) => {
                loaded?;
            }
            Err(_) => {
                sandbox.kill(fault(Kind::Infrastructure, "sandbox_killed"));
                return Err(fault(Kind::Infrastructure, "sandbox_load_timeout").into());
            }
        }
        let state_room = self.options.account.state_bytes_per_program + 1024 * 1024;
        let limits = ExecLimits {
            wall_ms: self.options.validation_ms,
            // Deployment checks stay under the gateway's proxy timeout.
            read_wait_ms: 0,
            input_bytes: state_room,
            output_bytes: state_room,
            ..self.options.exec.clone()
        };
        let id = format!("deploy:{}", random_id());
        let mut events = sandbox
            .start(&RunRequest {
                execution: ExecutionMeta {
                    id: id.clone(),
                    workflow: id.clone(),
                    program: program.to_string(),
                    version: version.to_string(),
                    attempt: 1,
                },
                code_hash: version.to_string(),
                function: function.to_string(),
                args,
                limits: limits.clone(),
            })
            .await?
            .events;
        let grace = Duration::from_millis(self.options.kill_grace_ms);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(limits.wall_ms) + grace;
        let outcome = loop {
            break match tokio::time::timeout_at(deadline, events.recv()).await {
                Ok(Some(ExecEvent::Progress { .. })) => continue,
                Ok(Some(ExecEvent::Op { .. })) => {
                    sandbox.cancel(&id).await;
                    sandbox.finish(&id);
                    return Err(fault_msg(Kind::Program, op_code, op_message).into());
                }
                Ok(Some(ExecEvent::Done { outcome, .. })) => outcome,
                Ok(Some(ExecEvent::Lost(reason))) => return Err(reason.into()),
                Ok(None) => return Err(fault(Kind::Infrastructure, "sandbox_crashed").into()),
                Err(_) => {
                    sandbox.cancel(&id).await;
                    if tokio::time::timeout(grace, events.recv()).await.is_err() {
                        sandbox.kill(fault(Kind::Infrastructure, "sandbox_killed"));
                    }
                    sandbox.finish(&id);
                    return Err(fault(Kind::Limit, "execution_timeout").into());
                }
            };
        };
        sandbox.finish(&id);
        match outcome {
            Outcome::Ok(value) => Ok(value),
            Outcome::Failed(failure) => Err(failure_fault(&failure).into()),
        }
    }

    // ---- launches and lifecycle ----------------------------------------

    pub fn launch(
        &self,
        account: &str,
        program: &str,
        request: Launch,
        token: &str,
    ) -> Result<Job> {
        let launch_value = json!({"function": request.function, "args": request.args, "onComplete": request.on_complete});
        if json_bytes(&launch_value) > self.options.exec.input_bytes {
            return Err(fault(Kind::Limit, "input_too_large").into());
        }
        if !is_name(&request.function)
            || request.on_complete.as_deref().is_some_and(|c| !is_name(c))
        {
            return Err(invalid("launch", "invalid function name"));
        }
        if self.is_deploying(account, program) {
            return Err(fault(Kind::Program, "deployment_in_progress").into());
        }
        let now = now_ms();
        let job = self.db.tx(|s| {
            if let Some(previous) = s.request(account, program, token)? {
                return match s.job(account, &previous)? {
                    Some(job) => Ok(job),
                    None => Err(fault(Kind::Program, "request_expired").into()),
                };
            }
            let current = s
                .program(account, program)?
                .ok_or_else(|| fault(Kind::Program, "program_not_found"))?;
            policy::check_function(
                s,
                account,
                program,
                &current.version,
                &request.function,
                request.on_complete.as_deref(),
            )?;
            policy::check_queue(s, &self.options, account, 1)?;
            let job = Job::queued(
                NewJob {
                    account: account.to_string(),
                    program: program.to_string(),
                    version: current.version,
                    function: request.function.clone(),
                    args: request.args.clone(),
                    on_complete: request.on_complete.clone(),
                    ..Default::default()
                },
                now,
            );
            s.put_job(&job)?;
            s.remember(account, program, token, &job.id, now)?;
            Ok(job)
        });
        let job = job.inspect_err(|error| self.refused(account, program, error))?;
        self.job_changed();
        Ok(job)
    }

    pub fn cancel(&self, account: &str, id: &str) -> Result<()> {
        let cancelled = self.db.tx(|s| s.cancel_job(account, id, now_ms()))?;
        if let Some(job) = cancelled {
            self.abort(&job.id, fault(Kind::Permission, "cancelled"));
            self.job_changed();
        }
        Ok(())
    }

    /// Asks a running attempt to stop with `reason` (first reason wins).
    pub(crate) fn abort(&self, id: &str, reason: Fault) {
        let state = self.lock();
        if let Some(active) = state.active.get(id) {
            active.abort.send_if_modified(|r| {
                r.is_none() && {
                    *r = Some(reason);
                    true
                }
            });
        }
    }

    /// Whether the running attempt `id` was asked to stop.
    pub(crate) fn is_aborted(&self, id: &str) -> bool {
        self.lock()
            .active
            .get(id)
            .is_some_and(|a| a.abort.borrow().is_some())
    }

    pub fn acknowledge(&self, account: &str, id: &str) -> Result<()> {
        self.db.tx(|s| {
            let mut id = id.to_string();
            loop {
                let job = s
                    .job(account, &id)?
                    .ok_or_else(|| fault(Kind::Program, "execution_not_found"))?;
                match job.status {
                    JobStatus::Continued => {
                        id = job.next_execution_id.clone().unwrap_or_default();
                    }
                    JobStatus::Acknowledged | JobStatus::Expired => return Ok(()),
                    JobStatus::Succeeded | JobStatus::Failed => {
                        let mut acked = job;
                        acked.status = JobStatus::Acknowledged;
                        acked.args = Value::Null;
                        acked.logs = Vec::new();
                        return s.put_job(&acked);
                    }
                    _ => return Err(fault(Kind::Program, "execution_not_finished").into()),
                }
            }
        })?;
        self.job_changed();
        Ok(())
    }

    /// Deletes a program and everything bound to it in one transaction
    /// ([`crate::store::Store::delete_program`]), then stops what still runs
    /// of it and waits (at most `deploy_ms`) for those attempts to end. The
    /// program is held as "deploying" meanwhile: no launch, deployment,
    /// event delivery, replay slot or pause reaches it, and its name is free
    /// once this returns. `None`: no such program.
    pub async fn delete_program(&self, account: &str, program: &str) -> Result<Option<Value>> {
        let key = (account.to_string(), program.to_string());
        {
            if self.lock().stopping {
                return Err(fault(Kind::Infrastructure, "service_stopping").into());
            }
            if !self.deploying_set().insert(key.clone()) {
                return Err(fault(Kind::Program, "deployment_in_progress").into());
            }
        }
        let _guard = DeployGuard { engine: self, key };
        let Some(deleted) = self.db.tx(|s| s.delete_program(account, program))? else {
            return Ok(None);
        };
        // Collected after the commit: an inline replay slot taken before it
        // is in `active` now; one asked for later finds its replay gone.
        for replay in &deleted.running_replays {
            self.abort_replay(replay);
        }
        let running: Vec<watch::Receiver<bool>> = {
            let state = self.lock();
            state
                .active
                .values()
                .filter(|a| a.job.account == account && a.job.program == program)
                .map(|a| {
                    a.abort.send_if_modified(|r| {
                        r.is_none() && {
                            *r = Some(fault(Kind::Permission, "cancelled"));
                            true
                        }
                    });
                    a.done.clone()
                })
                .collect()
        };
        self.job_changed();
        let ended = async {
            for mut done in running {
                let _ = done.wait_for(|d| *d).await;
            }
        };
        if tokio::time::timeout(Duration::from_millis(self.options.deploy_ms), ended)
            .await
            .is_err()
        {
            // Deleted all the same: what they still write is refused.
            self.monitor.incident(
                "delete_wait_timeout",
                Some(account),
                &[("program", program)],
            );
        }
        if let Err(error) = self.db.tx(|s| s.sweep_deleted_program(account, &deleted)) {
            self.monitor
                .incident("store_error", None, &[("message", &error.to_string())]);
        }
        self.unload_stale(account).await;
        Ok(Some(deleted.to_json(program)))
    }

    pub fn set_paused(&self, account: &str, program: &str, paused: bool) -> Result<bool> {
        if self.is_deploying(account, program) {
            return Err(fault(Kind::Program, "deployment_in_progress").into());
        }
        self.db.tx(|s| s.set_paused(account, program, paused))
    }

    // ---- scheduling -----------------------------------------------------

    /// One scheduling round: expiry, revocation, then fair round-robin starts.
    pub async fn tick(self: &Arc<Self>) {
        if self.lock().stopping {
            return;
        }
        if let Err(error) = self.db.tx(|s| s.expire(now_ms())) {
            self.monitor
                .incident("expire_error", None, &[("message", &error.to_string())]);
        }
        self.feeds.purge(now_ms());
        let active: Vec<(String, String, String)> = self
            .lock()
            .active
            .values()
            .map(|a| {
                (
                    a.job.id.clone(),
                    a.job.account.clone(),
                    a.job.program.clone(),
                )
            })
            .collect();
        let due = match self.db.read(|s| s.due_jobs(now_ms())) {
            Ok(due) => due,
            Err(error) => {
                self.monitor
                    .incident("scheduler_error", None, &[("message", &error.to_string())]);
                Vec::new()
            }
        };
        // Every account's verdict at once, within a short bound: a slow
        // gateway answer for one account holds back neither the others nor
        // this round (that account is skipped; its lookup fills the cache).
        let accounts: HashSet<String> = active
            .iter()
            .map(|(_, account, _)| account.clone())
            .chain(due.iter().map(|job| job.account.clone()))
            .collect();
        let verdicts = self
            .verdicts
            .resolve(
                accounts,
                Duration::from_millis(self.options.verdict_schedule_ms),
            )
            .await;
        let verdict = |account: &str| verdicts.get(account).cloned().flatten();
        for (id, account, program) in active {
            match verdict(&account) {
                Some(Err(reason)) => self.abort(&id, reason),
                Some(Ok(false)) => self.abort(&id, fault(Kind::Permission, "functions_disabled")),
                // Not answered yet: decided in a later round.
                Some(Ok(true)) | None => {}
            }
            if matches!(self.db.read(|s| s.program(&account, &program)), Ok(None)) {
                self.abort(&id, fault(Kind::Permission, "cancelled"));
            }
            // Cancelled in the database (e.g. the child of a parent that
            // ended for good): stop the attempt instead of letting it run on.
            if let Ok(Some(job)) = self.db.read(|s| s.job(&account, &id))
                && job.status != JobStatus::Running
            {
                self.abort(&id, fault(Kind::Permission, "cancelled"));
            }
        }
        let ready = due.len();
        // Only a refusal makes an account lose its drain: an answer still
        // pending (or a failed lookup) keeps it asking, so a slow gateway
        // cannot call a drain off and have a new one (a new window) start.
        self.pool.settle_drains(
            due.iter()
                .map(|job| job.account.as_str())
                .filter(|account| !matches!(verdict(account), Some(Ok(false)))),
        );
        let mut queues: BTreeMap<String, Vec<Job>> = BTreeMap::new();
        for job in due {
            queues.entry(job.account.clone()).or_default().push(job);
        }
        let parallel = self.options.account.parallel_executions as usize;
        loop {
            let picked = {
                let mut state = self.lock();
                if state.stopping || state.active.len() >= self.options.max_running {
                    break;
                }
                let mut running: HashMap<String, usize> = HashMap::new();
                let mut replaying: HashMap<String, usize> = HashMap::new();
                for a in state.active.values() {
                    *running.entry(a.job.account.clone()).or_default() += 1;
                    if a.job.replay.is_some() {
                        *replaying.entry(a.job.account.clone()).or_default() += 1;
                    }
                }
                let deploying = self.deploying_set().clone();
                let awaited: HashSet<(String, String)> = state.awaited.keys().cloned().collect();
                let pool = self.pool.clone();
                let replay_parallel = self.options.replay.parallel as usize;
                state.turns.next(&mut queues, |job: &Job| {
                    // A failed or pending lookup counts as "not allowed" (this
                    // round), before the pool: no drain for an account refused.
                    matches!(verdict(&job.account), Some(Ok(true)))
                        && running.get(&job.account).copied().unwrap_or(0) < parallel
                        // Replays (deliveries and children) share a few slots.
                        && (job.replay.is_none()
                            || replaying.get(&job.account).copied().unwrap_or(0) < replay_parallel)
                        && !deploying.contains(&(job.account.clone(), job.program.clone()))
                        && pool.can_host(
                            &job.account,
                            awaited.contains(&(job.account.clone(), job.id.clone())),
                        )
                })
            };
            let Some((_, job)) = picked else { break };
            self.start_job(&job);
        }
        let running = self.lock().active.len();
        self.monitor
            .sample(running, ready, self.pool.process_count());
        self.pool.reap_idle().await;
    }

    /// Claims one queued job and spawns its attempt, which records its own outcome.
    fn start_job(self: &Arc<Self>, job: &Job) {
        let parallel = self.options.account.parallel_executions as usize;
        let (abort_tx, abort_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(false);
        let running = {
            let mut state = self.lock();
            // Re-checked: the permission lookup may have yielded.
            let busy = state
                .active
                .values()
                .filter(|a| a.job.account == job.account)
                .count();
            let replaying = state
                .active
                .values()
                .filter(|a| a.job.account == job.account && a.job.replay.is_some())
                .count();
            if state.stopping
                || busy >= parallel
                || (job.replay.is_some() && replaying >= self.options.replay.parallel as usize)
                || state.active.len() >= self.options.max_running
                || self.is_deploying(&job.account, &job.program)
            {
                return;
            }
            let claimed = match self.db.tx(|s| s.claim_job(&job.account, &job.id, now_ms())) {
                Ok(Some(claimed)) => claimed,
                Ok(None) => return,
                Err(error) => {
                    self.monitor
                        .incident("claim_error", None, &[("message", &error.to_string())]);
                    return;
                }
            };
            state.active.insert(
                claimed.id.clone(),
                Active {
                    job: claimed.clone(),
                    abort: abort_tx,
                    done: done_rx,
                },
            );
            claimed
        };
        self.job_changed();
        let engine = self.clone();
        tokio::spawn(async move {
            let id = running.id.clone();
            attempt::run(engine.clone(), running, abort_rx).await;
            engine.lock().active.remove(&id);
            let _ = done_tx.send(true);
            engine.job_changed();
        });
    }

    /// Waits until every attempt running now has recorded its outcome.
    pub async fn drain(&self) {
        let running: Vec<watch::Receiver<bool>> = self
            .lock()
            .active
            .values()
            .map(|a| a.done.clone())
            .collect();
        for mut done in running {
            let _ = done.wait_for(|d| *d).await;
        }
    }

    /// Stops scheduling, aborts running attempts and waits for their records.
    pub async fn stop(&self) {
        let ids: Vec<String> = {
            let mut state = self.lock();
            state.stopping = true;
            state.active.keys().cloned().collect()
        };
        self.db.watchers().close();
        for id in ids {
            self.abort(&id, fault(Kind::Infrastructure, "service_stopping"));
        }
        self.drain().await;
        self.pool.shutdown_all().await;
        self.save_monitor();
        let started = self.monitor.started_ms;
        if let Err(error) = self.db.tx(|s| s.ops_stopped(started, now_ms())) {
            self.monitor
                .incident("store_error", None, &[("message", &error.to_string())]);
        }
    }

    /// The scheduler loop: a round on every wake-up, and at least every 250 ms.
    pub async fn run_loop(self: Arc<Self>, events: Arc<crate::events::Events>) {
        let mut saved = tokio::time::Instant::now();
        loop {
            if self.lock().stopping {
                return;
            }
            self.tick().await;
            events.tick(now_ms()).await;
            if saved.elapsed() >= Duration::from_secs(60) {
                saved = tokio::time::Instant::now();
                self.save_monitor();
            }
            let _ = tokio::time::timeout(Duration::from_millis(250), self.wake.notified()).await;
        }
    }

    pub(crate) fn error_fault(error: &Error) -> Fault {
        Fault(error.failure())
    }
}
