//! One execution attempt (`attempt.ts`): admission against the workflow
//! budget, the sandbox run, one handler per host op, and the transaction that
//! records the outcome.
//!
//! Effects are staged and commit atomically when the attempt succeeds: state
//! writes (as a per-key delta), subscriptions and the continuation. A failed
//! or cancelled attempt leaves none of them behind.
//!
//! Children are the exception: `ctx.jobs.start` queues the child at once,
//! under a deterministic id (parent id + rank of the call in the attempt), so
//! a retry of the parent finds the children of its previous attempts instead
//! of starting them again. They are cancelled only when the parent ends for
//! good (`policy::fail_job`, `Store::cancel_job`).
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use funrun_proto::ipc::{
    CallId, ExecutionMeta, HostOp, JobRecord, OpError, Outcome, RunRequest, Usage as SandboxUsage,
};
use funrun_proto::limits::ExecLimits;
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::engine::{Engine, WaitSlot};
use crate::error::{Error, Failure, Fault, Kind, Result, fault, fault_msg, invalid, kinds};
use crate::model::{
    Job, JobStatus, NewJob, Program, StoredSubscription, Usage, decode_subscription, derived_id,
    is_execution_id, is_name, json_bytes, now_ms, sha256_hex,
};
use crate::monitor::Ending;
use crate::policy::{self, Reservation};
use crate::sandbox::{ExecEvent, Sandbox, failure_fault};
use crate::store::{Charge, WorkflowUsage};
use crate::subscriptions::SubscriptionPlan;

/// Clamped usage reported by the sandbox, to settle on the workflow.
#[derive(Clone, Copy, Debug)]
struct Unsettled {
    cpu_ms: f64,
    read_bytes: u64,
    read_ms: f64,
}

/// What the sandbox reported, clamped to what is possible in `wall` ms of
/// our own clock under these limits.
fn clamp_usage(
    r: &SandboxUsage,
    reserved: &Reservation,
    limits: &ExecLimits,
    wall: f64,
) -> SandboxUsage {
    let finite = |v: f64, max: f64| {
        if v.is_finite() {
            v.clamp(0.0, max)
        } else {
            max
        }
    };
    // One isolate thread: its CPU time cannot exceed our wall clock. Reads
    // run on that thread too: guest CPU plus read time fit in it. Both may
    // overshoot their limit by about one watchdog tick, and a read in
    // progress finishes: one second of slack.
    let cpu_ms = finite(r.cpu_ms, wall.min(reserved.cpu_ms as f64 + 1_000.0));
    let read_ms = finite(
        r.read_ms,
        (wall - cpu_ms)
            .max(0.0)
            .min(reserved.read_ms as f64 + 1_000.0),
    );
    SandboxUsage {
        cpu_ms,
        read_ms,
        wall_ms: finite(r.wall_ms, wall),
        read_bytes: r.read_bytes.min(reserved.read_bytes),
        read_calls: r.read_calls.min(1 << 32),
        host_ops: r.host_ops.min(limits.host_ops),
        peak_heap_bytes: r.peak_heap_bytes.min(limits.heap_bytes.saturating_mul(2)),
        output_bytes: r.output_bytes.min(limits.output_bytes),
        // Every thread of the calls: at most 16 threads over our wall clock,
        // and the execution's budget plus a second.
        compute_ms: finite(
            r.compute_ms,
            (wall * 16.0).min(limits.compute_ms as f64 + 1_000.0),
        ),
        compute_calls: r.compute_calls.min(1 << 32),
        compute_trades: r
            .compute_trades
            .min(limits.compute_trades.saturating_add(100_000_000)),
    }
}

struct Attempt {
    engine: Arc<Engine>,
    job: Job,
    program: Program,
    started_ms: i64,
    usage: Usage,
    /// CPU, read bytes and read time reserved against the workflow at
    /// admission (the attempt's limits).
    reserved: Reservation,
    /// What the sandbox reported that no transaction settled yet.
    unsettled: Option<Unsettled>,
    state: BTreeMap<String, Option<Value>>,
    /// Committed size of the program state and of each staged key, read once.
    committed_total: Option<u64>,
    committed_keys: BTreeMap<String, u64>,
    /// `ctx.jobs.start` calls of this attempt (the rank of the next child).
    started_children: u32,
    continuation: Option<Job>,
    subs: BTreeMap<String, Option<StoredSubscription>>,
    logs: Vec<Value>,
    /// `ctx.storage` uploads in progress (dropped, so deleted, with the attempt).
    uploads: BTreeMap<String, crate::storage::Upload>,
    /// `ctx.webhook.send` calls of this attempt (the `index` of the next).
    webhooks_sent: u32,
    /// The workflow's usage before this inline attempt was admitted: put
    /// back when the attempt is abandoned for a queued run
    /// ([`InlineEnd::NeedsJobs`]), which is the real one.
    workflow_before: Option<WorkflowUsage>,
    /// Time the current storage op waited for the account's I/O allowance
    /// (not counted in `storage_ms`, which bills the work: disk, base64).
    io_waited_ms: f64,
    /// An inline replay attempt: state, workflow, emits and records in memory.
    inline: Option<Arc<Mutex<ReplayMemory>>>,
    /// The argument, output and op limits of this attempt are this many
    /// times `ExecLimits`' (a replay delivery `scale` times larger than
    /// live's); 1 otherwise.
    scale: u64,
    /// Its share of the account's daily `ctx.compute` budget, reserved at
    /// its first `ctx.compute` call and held until the attempt (and its
    /// recorded usage) is done: dropped with the attempt, however it ends.
    compute: Option<crate::engine::ComputeReservation>,
}

/// What the inline attempts of one replay (`replay.rs`) keep in memory
/// instead of the store: the replay's sandboxed state (it starts empty and
/// only these attempts use it), the workflows of the current delivery, and
/// what the driver writes at its next checkpoint (emits, final records,
/// measurements).
#[derive(Default)]
pub struct ReplayMemory {
    /// Committed state: value and its stored size (JSON bytes).
    pub state: BTreeMap<String, (Value, u64)>,
    /// Sum of the stored sizes and the keys (`Store::state_bytes`).
    pub state_bytes: u64,
    pub workflows: HashMap<String, WorkflowUsage>,
    /// What goes to the replay's feed, in the order it happened: emits
    /// and final records (succeeded, continued, failed, cancelled) as
    /// (created, item).
    pub emits: Vec<(i64, Value)>,
    /// Usage of each ended attempt: measured and charged to the replay.
    pub usages: Vec<(Usage, u64, Ending)>,
    /// First emit of the running attempt.
    attempt_emits: usize,
    /// JSON bytes of `emits` and `jobs` (a checkpoint comes sooner when
    /// they grow, `replay::FEED_FLUSH_BYTES`).
    pub feed_bytes: u64,
}

impl ReplayMemory {
    pub fn lock(this: &Mutex<ReplayMemory>) -> std::sync::MutexGuard<'_, ReplayMemory> {
        this.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// How an inline attempt ended.
#[derive(Debug)]
pub enum InlineEnd {
    /// Recorded; the continuation, if any, runs next.
    Done(Option<Box<Job>>),
    /// Failed with a retried fault: run `job` again after this many ms.
    Retry(u64, Box<Job>),
    /// Failed for good (recorded).
    Failed(Failure),
    /// Cancelled (recorded).
    Cancelled,
    /// The function used `ctx.jobs.start`, `wait` or `result`, which need
    /// records in the store: nothing was recorded; the driver runs this
    /// execution again as a queued job.
    NeedsJobs(Box<Job>),
}

/// Internal code that stops an inline attempt asking for jobs.
const NEEDS_JOBS: &str = "replay_needs_jobs";

/// What ends the event loop.
enum End {
    Done(Outcome, SandboxUsage),
    Failed(Fault, Option<SandboxUsage>),
}

/// Runs one attempt to its recorded outcome. Never fails: errors are recorded
/// on the job or logged.
pub async fn run(engine: Arc<Engine>, job: Job, mut abort: watch::Receiver<Option<Fault>>) {
    let started_ms = now_ms();
    let options = engine.options.clone();
    let admitted = engine.db.tx(|s| {
        // A job of a replay that no longer runs (cancelled, failed, a
        // restart) never runs: cancelled at once.
        if let Some(replay) = &job.replay
            && s.replay(&job.account, replay)?
                .is_none_or(|r| r["status"] != "running")
        {
            s.cancel_job(&job.account, &job.id, started_ms)?;
            return Ok(Err(()));
        }
        let reserved = policy::admit(s, &options, &job)?;
        let Some(program) = s.program(&job.account, &job.program)? else {
            return Ok(Ok(None));
        };
        let code = s.code(&job.account, &job.program, &job.version)?;
        Ok(Ok(Some((reserved, program, code))))
    });
    let (reserved, program, code) = match admitted {
        Ok(Err(())) => {
            engine.monitor.attempt(
                &job.account,
                &job.program,
                &job.id,
                Ending::Cancelled,
                Some("cancelled"),
                0.0,
                0.0,
                0.0,
            );
            return engine.job_changed();
        }
        Ok(Ok(Some(admitted))) => admitted,
        Ok(Ok(None)) => {
            return record_start_failure(
                &engine,
                &job,
                started_ms,
                fault(Kind::Program, "program_not_found"),
            );
        }
        Err(error) => {
            return record_start_failure(&engine, &job, started_ms, Engine::error_fault(&error));
        }
    };
    let mut usage = Usage {
        output_bytes: job.usage.output_bytes,
        ..Usage::default()
    };
    usage.read_calls = 0;
    let scale = u64::from(job.scale.max(1));
    let mut attempt = Attempt {
        engine: engine.clone(),
        job,
        program,
        started_ms,
        usage,
        reserved,
        unsettled: None,
        state: BTreeMap::new(),
        committed_total: None,
        committed_keys: BTreeMap::new(),
        started_children: 0,
        continuation: None,
        subs: BTreeMap::new(),
        logs: Vec::new(),
        uploads: BTreeMap::new(),
        webhooks_sent: 0,
        io_waited_ms: 0.0,
        workflow_before: None,
        inline: None,
        scale,
        compute: None,
    };
    let end = attempt.run_sandbox(&code, &mut abort).await;
    // An abort that raced with `Done` (cancel, forced deploy) wins: nothing
    // commits. A failure the abort caused (an op or a start refused as
    // `cancelled`) ends for the abort's own reason (a service stop
    // requeues); a failure of its own (a limit, a lost sandbox) keeps it.
    let aborted = abort.borrow().clone();
    match (end, aborted) {
        (End::Done(_, reported), Some(reason)) => attempt.fail(reason, Some(&reported)),
        (End::Failed(failed, reported), Some(reason)) if caused_by_abort(&failed) => {
            attempt.fail(reason, reported.as_ref())
        }
        (End::Done(outcome, reported), None) => attempt.finish(outcome, reported).await,
        (End::Failed(reason, reported), _) => attempt.fail(reason, reported.as_ref()),
    }
}

/// The failure an abort makes of the run itself: the refused op or start.
fn caused_by_abort(f: &Fault) -> bool {
    f.kind() == Kind::Permission && f.code() == "cancelled"
}

/// Runs one inline attempt of a replay delivery (`replay.rs`): the same
/// admission, sandbox run, ops, limits and outcome rules as [`run`], with
/// the replay's state, the delivery's workflow, its emits and its record in
/// `memory` (the driver writes them at its checkpoints). `job` is running
/// (its attempt counted); `program` and `code` are its version's; `scale`
/// multiplies the argument, output and op limits (larger batches).
pub async fn run_inline(
    engine: Arc<Engine>,
    job: Job,
    program: Program,
    code: &str,
    memory: Arc<Mutex<ReplayMemory>>,
    scale: u64,
    mut abort: watch::Receiver<Option<Fault>>,
) -> InlineEnd {
    let started_ms = now_ms();
    let options = engine.options.clone();
    let admitted = {
        let mut m = ReplayMemory::lock(&memory);
        m.attempt_emits = m.emits.len();
        let workflow = m.workflows.entry(job.workflow.clone()).or_default();
        let before = *workflow;
        // Inline attempts of a replay: as many as may run at once are
        // assumed running (their workflows live in memory only).
        let others = options.account.parallel_executions.saturating_sub(1);
        policy::reserve(workflow, &options, others)
            .inspect(|r| workflow.add(&r.charge()))
            .map(|r| (r, before))
    };
    let mut attempt = Attempt {
        engine: engine.clone(),
        usage: Usage {
            output_bytes: job.usage.output_bytes,
            ..Usage::default()
        },
        job,
        program,
        started_ms,
        reserved: Reservation {
            cpu_ms: 0,
            read_bytes: 0,
            read_ms: 0,
        },
        unsettled: None,
        state: BTreeMap::new(),
        committed_total: None,
        committed_keys: BTreeMap::new(),
        started_children: 0,
        continuation: None,
        subs: BTreeMap::new(),
        logs: Vec::new(),
        uploads: BTreeMap::new(),
        webhooks_sent: 0,
        io_waited_ms: 0.0,
        workflow_before: None,
        inline: Some(memory),
        scale: scale.max(1),
        compute: None,
    };
    match admitted {
        Ok((reserved, before)) => {
            attempt.reserved = reserved;
            attempt.workflow_before = Some(before);
        }
        Err(error) => return attempt.fail_inline(Engine::error_fault(&error), None),
    }
    let end = attempt.run_sandbox(code, &mut abort).await;
    let aborted = abort.borrow().clone();
    match (end, aborted) {
        (End::Done(_, reported), Some(reason)) => attempt.fail_inline(reason, Some(&reported)),
        (End::Failed(failed, reported), Some(reason)) if caused_by_abort(&failed) => {
            attempt.fail_inline(reason, reported.as_ref())
        }
        (End::Done(outcome, reported), None) => attempt.finish_inline(outcome, reported).await,
        (End::Failed(reason, reported), _) => attempt.fail_inline(reason, reported.as_ref()),
    }
}

fn record_start_failure(engine: &Engine, job: &Job, started_ms: i64, reason: Fault) {
    let usage = Usage {
        wall_ms: (now_ms() - started_ms) as f64,
        output_bytes: job.usage.output_bytes,
        ..Usage::default()
    };
    let result = engine.db.tx(|s| {
        fail_running(
            s,
            engine,
            job,
            usage.clone(),
            job.usage.output_bytes,
            reason.0.clone(),
        )
    });
    observe_failure(engine, job, &usage, &reason, result);
    engine.job_changed();
}

/// Counts a failed attempt in the monitor once its record committed (or
/// could not be written: an incident).
fn observe_failure(
    engine: &Engine,
    job: &Job,
    usage: &Usage,
    reason: &Fault,
    recorded: Result<Ending>,
) {
    let outcome = match recorded {
        Ok(outcome) => outcome,
        Err(error) => {
            engine.monitor.incident(
                "execution_record_error",
                Some(&job.account),
                &[("execution", &job.id), ("message", &error.to_string())],
            );
            Ending::of(&reason.0)
        }
    };
    // Cancelled in the store while it failed for another reason.
    let code = if outcome == Ending::Cancelled && reason.kind() != Kind::Permission {
        "cancelled"
    } else {
        reason.code()
    };
    engine.monitor.attempt(
        &job.account,
        &job.program,
        &job.id,
        outcome,
        Some(code),
        usage.cpu_ms,
        usage.read_ms,
        usage.wall_ms,
    );
}

/// Transaction body: records the failure unless the job is no longer
/// running (cancelled meanwhile: only measured, as cancelled). Returns the
/// outcome measured.
fn fail_running(
    s: &crate::store::Store,
    engine: &Engine,
    job: &Job,
    usage: Usage,
    output_before: u64,
    failure: Failure,
) -> Result<Ending> {
    let now = now_ms();
    let output = usage.output_bytes.saturating_sub(output_before);
    s.release_output_hold(job)?;
    if s.job(&job.account, &job.id)?.map(|j| j.status) != Some(JobStatus::Running) {
        s.measure(&job.account, &usage, output, Ending::Cancelled)?;
        return Ok(Ending::Cancelled);
    }
    if failure.kind == Kind::Infrastructure && failure.code == "runtime_failure" {
        engine.monitor.incident(
            "runtime_failure",
            Some(&job.account),
            &[("execution", &job.id)],
        );
    }
    let outcome = Ending::of(&failure);
    s.measure(&job.account, &usage, output, outcome)?;
    if let Some(replay) = &job.replay {
        s.charge_replay(replay, &usage)?;
    }
    let mut failed = job.clone();
    failed.usage = usage;
    policy::fail_job(s, &engine.options, &failed, failure, now)?;
    Ok(outcome)
}

/// Program, limit and infrastructure faults are answered to guest code with
/// their kind (it may catch them; uncaught, the execution fails with that
/// kind: a limit stays a limit, an outage is retried). Cancellation and
/// internal errors abort the execution.
fn op_reply(error: Error) -> std::result::Result<OpError, Fault> {
    match error {
        Error::Fault(f) if f.kind() != Kind::Permission => Ok(op_error(f)),
        Error::Invalid { what, message } => Ok(OpError {
            kind: kinds::to_sandbox(Kind::Program),
            code: "invalid_sdk_request".into(),
            message: format!("{what}: {message}"),
        }),
        other => Err(Engine::error_fault(&other)),
    }
}

fn op_error(f: Fault) -> OpError {
    OpError {
        kind: kinds::to_sandbox(f.kind()),
        code: f.0.code,
        message: f.0.message,
    }
}

impl Attempt {
    /// Leases the account's sandbox, loads the bundle and runs the attempt.
    async fn run_sandbox(&mut self, code: &str, abort: &mut watch::Receiver<Option<Fault>>) -> End {
        let options = self.engine.options.clone();
        // Aborted before the sandbox starts: `cancelled` here; the run then
        // ends for the abort's own reason (`run`, `caused_by_abort`).
        if abort.borrow().is_some() {
            return End::Failed(fault(Kind::Permission, "cancelled"), None);
        }
        let lease = match self.engine.pool.get(&self.job.account).await {
            Ok(lease) => lease,
            Err(reason) => return End::Failed(reason, None),
        };
        let sandbox = lease.sandbox.clone();
        // A bundle that never finishes loading must not pin the attempt forever.
        let load_timeout = Duration::from_millis(options.load_ms + options.kill_grace_ms);
        let loaded = tokio::select! {
            loaded = tokio::time::timeout(load_timeout, sandbox.load(&self.job.version, code)) => loaded,
            _ = abort.changed() => {
                let reason = abort.borrow().clone().unwrap_or_else(|| fault(Kind::Permission, "cancelled"));
                return End::Failed(reason, None);
            }
        };
        match loaded {
            Ok(Ok(_)) => {}
            Ok(Err(reason)) => return End::Failed(reason, None),
            Err(_) => {
                sandbox.kill(fault(Kind::Infrastructure, "sandbox_killed"));
                return End::Failed(fault(Kind::Infrastructure, "sandbox_load_timeout"), None);
            }
        }
        let limits = ExecLimits {
            cpu_ms: self.reserved.cpu_ms,
            read_bytes: self.reserved.read_bytes,
            read_ms: self.reserved.read_ms,
            // Only a delivery's events grow with its batch: other arguments
            // (continuations, children) keep the live limit.
            input_bytes: if self.job.args["kind"] == "events" {
                options.exec.event_input_bytes.saturating_mul(self.scale)
            } else {
                options.exec.input_bytes
            },
            output_bytes: options.exec.output_bytes.saturating_mul(self.scale),
            host_ops: options.exec.host_ops.saturating_mul(self.scale),
            // The execution's cap: its share of the account's daily budget
            // is reserved at its first ctx.compute call
            // (`HostOp::ComputeAllowance`), not now.
            compute_ms: options.exec.compute_ms,
            ..options.exec.clone()
        };
        let end = self.execute(&sandbox, limits, abort).await;
        drop(lease);
        end
    }

    fn meta(&self) -> ExecutionMeta {
        ExecutionMeta {
            id: self.job.id.clone(),
            workflow: self.job.workflow.clone(),
            program: self.job.program.clone(),
            version: self.job.version.clone(),
            attempt: self.job.attempt,
        }
    }

    async fn execute(
        &mut self,
        sandbox: &Arc<Sandbox>,
        limits: ExecLimits,
        abort: &mut watch::Receiver<Option<Fault>>,
    ) -> End {
        let exec = self.job.id.clone();
        // The arguments go to the request and come back (no copy).
        let run = RunRequest {
            execution: self.meta(),
            code_hash: self.job.version.clone(),
            function: self.job.function.clone(),
            args: std::mem::take(&mut self.job.args),
            limits: limits.clone(),
        };
        let started = sandbox.start(&run).await;
        self.job.args = run.args;
        let (mut events, read_wait) = match started {
            Ok(started) => (started.events, started.read_wait),
            Err(reason) => return End::Failed(reason, None),
        };
        let grace = Duration::from_millis(self.engine.options.kill_grace_ms);
        // The wall limit, pushed back by the time spent waiting for history
        // reads as the sandbox reports it (`FromSandbox::ReadWait`), plus
        // the time its reports could not be read (`sandbox::ReadWait`), at
        // most `read_wait_ms`: the sandbox pushes its own deadline back only
        // by what it has reported, so this one never comes first.
        let wall_start = Instant::now();
        let wall_end = || {
            let wait = read_wait
                .get()
                .min(Duration::from_millis(limits.read_wait_ms));
            wall_start + Duration::from_millis(limits.wall_ms) + wait
        };
        let mut deadline = wall_end() + grace;
        let mut aborting: Option<Fault> = None;
        let mut killed = false;
        let mut waits: JoinSet<()> = JoinSet::new();
        let end = loop {
            tokio::select! {
                event = events.recv() => match event {
                    Some(ExecEvent::Op { call, op }) => {
                        if aborting.is_some() {
                            continue;
                        }
                        // A `ctx.jobs.wait` ends by the deadline known now
                        // (reads made while it waits only push it back later).
                        if let Err(reason) = self.handle(sandbox, &exec, call, op, wall_end(), &mut waits).await {
                            aborting = Some(reason);
                            sandbox.cancel(&exec).await;
                            deadline = Instant::now() + grace;
                        }
                    }
                    Some(ExecEvent::Done { outcome, usage }) => break match aborting.take() {
                        Some(reason) => End::Failed(reason, Some(usage)),
                        None => End::Done(outcome, usage),
                    },
                    Some(ExecEvent::Lost(lost)) => break End::Failed(aborting.take().unwrap_or(lost), None),
                    Some(ExecEvent::Progress { compute_ms, compute_trades }) => self.compute_progress(compute_ms, compute_trades),
                    None => break End::Failed(aborting.take().unwrap_or_else(|| fault(Kind::Infrastructure, "sandbox_crashed")), None),
                },
                changed = abort.changed(), if aborting.is_none() => {
                    let reason = match changed {
                        Ok(()) => abort.borrow().clone(),
                        Err(_) => Some(fault(Kind::Infrastructure, "service_stopping")),
                    };
                    if let Some(reason) = reason {
                        aborting = Some(reason);
                        sandbox.cancel(&exec).await;
                        deadline = Instant::now() + grace;
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    let pushed = wall_end() + grace;
                    if aborting.is_none() && pushed > Instant::now() {
                        // Reads were reported since: not over yet.
                        deadline = pushed;
                    } else if aborting.is_none() {
                        aborting = Some(fault_msg(Kind::Limit, "execution_timeout", "The execution exceeded its wall-clock limit"));
                        sandbox.cancel(&exec).await;
                        deadline = Instant::now() + grace;
                    } else if !killed {
                        // The isolate does not answer: the whole account process goes.
                        killed = true;
                        sandbox.kill(fault(Kind::Infrastructure, "sandbox_killed"));
                        deadline = Instant::now() + grace;
                    } else {
                        break End::Failed(aborting.take().unwrap_or_else(|| fault(Kind::Infrastructure, "sandbox_killed")), None);
                    }
                }
            }
        };
        waits.abort_all();
        sandbox.finish(&exec);
        end
    }

    /// Answers one host op. `Err` aborts the execution with that failure.
    async fn handle(
        &mut self,
        sandbox: &Arc<Sandbox>,
        exec: &str,
        call: CallId,
        op: HostOp,
        wait_deadline: Instant,
        waits: &mut JoinSet<()>,
    ) -> std::result::Result<(), Fault> {
        // Asked by the sandbox, not guest code: no context operation.
        if matches!(op, HostOp::ComputeAllowance) {
            let result = match self.compute_allowance() {
                Ok(grant) => Ok(serde_json::to_value(grant).map_err(|e| {
                    fault_msg(Kind::Infrastructure, "internal_error", &e.to_string())
                })?),
                Err(error) => Err(op_reply(error)?),
            };
            sandbox.op_result(exec, call, result).await;
            return Ok(());
        }
        self.usage.rpc_calls += 1;
        if self.usage.rpc_calls > self.engine.options.exec.host_ops.saturating_mul(self.scale) {
            return Err(fault(Kind::Limit, "rpc_limit"));
        }
        // The orchestrator's work for the account is paced (state, emits,
        // jobs, storage, webhooks: what reaches the store or the disk; an
        // inline replay's state and emits stay in memory).
        let costly = match &op {
            HostOp::Log { .. } | HostOp::Continue { .. } | HostOp::StateDelete { .. } => false,
            HostOp::StateGet { .. }
            | HostOp::StateSet { .. }
            | HostOp::Emit { .. }
            | HostOp::WebhookSend { .. } => self.inline.is_none(),
            _ => true,
        };
        if costly {
            let wait = self.engine.op_delay(&self.job.account);
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
        }
        // Children and their records live in the store: the driver runs
        // this execution again as a queued job.
        if self.inline.is_some()
            && matches!(
                op,
                HostOp::JobStart { .. } | HostOp::JobWait { .. } | HostOp::JobResult { .. }
            )
        {
            return Err(fault(Kind::Infrastructure, NEEDS_JOBS));
        }
        if let HostOp::JobWait { ids, timeout_ms } = op {
            return match self.start_wait(sandbox, exec, call, ids, timeout_ms, wait_deadline, waits)
            {
                Ok(()) => Ok(()),
                Err(error) => {
                    let reply = op_reply(error)?;
                    sandbox.op_result(exec, call, Err(reply)).await;
                    Ok(())
                }
            };
        }
        let result = match self.op(op).await {
            Ok(value) => Ok(value),
            Err(error) => Err(op_reply(error)?),
        };
        sandbox.op_result(exec, call, result).await;
        Ok(())
    }

    /// `HostOp::ComputeAllowance`: reserves the execution's share of the
    /// account's daily `ctx.compute` budget at its first call; asked again,
    /// the same grant (a refusal is not kept: a later call may get one).
    fn compute_allowance(&mut self) -> Result<funrun_proto::ipc::ComputeGrant> {
        if self.engine.is_aborted(&self.job.id) {
            return Err(fault(Kind::Permission, "cancelled").into());
        }
        if let Some(r) = &self.compute {
            return Ok(funrun_proto::ipc::ComputeGrant {
                ms: r.ms,
                refused: None,
            });
        }
        match self
            .engine
            .reserve_compute(&self.job.account, self.engine.options.exec.compute_ms)
        {
            Ok(r) => {
                let ms = r.ms;
                self.compute = Some(r);
                Ok(funrun_proto::ipc::ComputeGrant { ms, refused: None })
            }
            Err(refused) => Ok(refused.grant()),
        }
    }

    async fn op(&mut self, op: HostOp) -> Result<Value> {
        // Stopped (cancel, deleted program, forced deployment): an op that
        // arrives after the abort writes nothing, user storage included.
        if self.engine.is_aborted(&self.job.id) {
            return Err(fault(Kind::Permission, "cancelled").into());
        }
        match op {
            HostOp::StateGet { key } => self.state_get(&key),
            HostOp::StateSet { key, value } => self.state_set(key, value),
            HostOp::StateDelete { key } => {
                self.state_key(&key)?;
                self.state.insert(key, None);
                Ok(Value::Null)
            }
            HostOp::Log { value } => {
                self.charge_output(json_bytes(&value) + 1)?;
                self.logs.push(value);
                Ok(Value::Null)
            }
            HostOp::Emit { value } => self.emit(value),
            HostOp::WebhookSend {
                payload,
                drop_if_full,
            } => self.webhook_send(payload, drop_if_full),
            HostOp::Continue { args } => self.continue_with(args),
            HostOp::JobStart {
                function,
                args,
                on_complete,
            } => self.start_child(function, args, on_complete),
            HostOp::JobResult { id } => {
                if !is_execution_id(&id) {
                    return Err(invalid("id", "invalid execution id"));
                }
                let (_, records, _) = snapshot(
                    &self.engine,
                    &self.job.account,
                    self.job.replay.as_deref(),
                    &[id],
                )?;
                Ok(serde_json::to_value(&records[0])?)
            }
            HostOp::Subscribe { .. } | HostOp::Unsubscribe { .. } | HostOp::Replay { .. }
                if self.job.replay.is_some() =>
            {
                Err(fault_msg(
                    Kind::Program,
                    "replay_isolated",
                    "A replay never changes live subscriptions nor starts another replay",
                )
                .into())
            }
            HostOp::Replay { request } => {
                let record = crate::replay::start(
                    &self.engine,
                    &self.job.account,
                    &self.job.program,
                    request,
                )?;
                Ok(record)
            }
            HostOp::Subscribe { name, subscription } => self.subscribe(name, subscription).await,
            HostOp::Unsubscribe { name } => {
                if !is_name(&name) {
                    return Err(invalid("name", "invalid subscription name"));
                }
                self.subs.insert(name, None);
                Ok(Value::Null)
            }
            HostOp::JobWait { .. } => unreachable!("handled by start_wait"),
            HostOp::ComputeAllowance => unreachable!("handled by handle"),
            storage => {
                let started = Instant::now();
                self.io_waited_ms = 0.0;
                let result = self.storage_op(storage).await;
                self.usage.storage_calls += 1;
                // The work (disk, base64 encoding, JSON), not the pacing.
                self.usage.storage_ms +=
                    (started.elapsed().as_secs_f64() * 1000.0 - self.io_waited_ms).max(0.0);
                result
            }
        }
    }

    /// Bytes this execution may still read or write in user storage.
    fn storage_room(&self) -> u64 {
        self.engine
            .options
            .exec
            .storage_bytes
            .saturating_sub(self.usage.storage_read_bytes + self.usage.storage_write_bytes)
    }

    fn charge_storage_write(&mut self, n: u64) -> Result<()> {
        if n > self.storage_room() {
            return Err(io_limit());
        }
        self.usage.storage_write_bytes += n;
        Ok(())
    }

    /// Waits for the account's storage I/O allowance for `bytes`
    /// (`StorageOptions::account_io_bytes_per_sec`, shared with HTTP).
    async fn pace(
        &mut self,
        storage: &crate::storage::UserStorage,
        account: &str,
        bytes: u64,
    ) -> Result<()> {
        let wait = storage.io_delay(account, bytes)?;
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
            self.io_waited_ms += wait.as_secs_f64() * 1000.0;
        }
        Ok(())
    }

    /// `ctx.storage`: always the attempt's own account (never one sent by
    /// the sandbox). Disk work runs on the blocking pool.
    async fn storage_op(&mut self, op: HostOp) -> Result<Value> {
        use crate::storage::{PutOptions, StorageCode, storage_error};
        use funrun_proto::{b64, ipc::STORAGE_CHUNK_BYTES};
        let Some(storage) = self.engine.storage.clone() else {
            return Err(crate::storage::disabled());
        };
        // A replay reads and writes its own space, never the account's
        // objects (`storage::scratch_account`).
        let account = match &self.job.replay {
            Some(replay) => crate::storage::scratch_account(&self.job.account, replay),
            None => self.job.account.clone(),
        };
        let invalid = |m: &str| storage_error(StorageCode::InvalidRequest, m);
        let decode = |data: &str| -> Result<Vec<u8>> {
            if data.len() > b64::encoded_len(STORAGE_CHUNK_BYTES as usize) {
                return Err(invalid("data: a chunk is at most 4 MiB"));
            }
            b64::decode(data).ok_or_else(|| invalid("data: expected base64"))
        };
        let options = |o: funrun_proto::ipc::StoragePutOptions| PutOptions {
            content_type: o.content_type,
            metadata: o.metadata,
            if_absent: o.if_absent,
            if_match: o.if_match,
        };
        let blocking = |run: Box<dyn FnOnce() -> Result<Value> + Send>| async move {
            tokio::task::spawn_blocking(run)
                .await
                .map_err(|e| Error::Internal(format!("storage task: {e}")))?
        };
        match op {
            HostOp::StorageGet {
                area,
                key,
                offset,
                length,
            } => {
                let room = self.storage_room();
                if room == 0 {
                    return Err(io_limit());
                }
                let length = length.unwrap_or(STORAGE_CHUNK_BYTES).min(room);
                let found = tokio::task::spawn_blocking(move || {
                    storage.get(&account, area, &key, offset, length)
                })
                .await
                .map_err(|e| Error::Internal(format!("storage task: {e}")))??;
                if let Some((_, data)) = &found {
                    let storage = self.engine.storage.clone().expect("storage is on");
                    let owner = self.job.account.clone();
                    self.pace(&storage, &owner, data.len() as u64).await?;
                }
                Ok(match found {
                    None => Value::Null,
                    Some((head, data)) => {
                        self.usage.storage_read_bytes += data.len() as u64;
                        let mut value = head.to_json();
                        value["offset"] = offset.min(head.size).into();
                        value["data"] = b64::encode(&data).into();
                        value
                    }
                })
            }
            HostOp::StoragePut {
                area,
                key,
                data,
                options: o,
            } => {
                let data = decode(&data)?;
                self.charge_storage_write(data.len() as u64)?;
                self.pace(&storage, &account, data.len() as u64).await?;
                let o = options(o);
                blocking(Box::new(move || {
                    Ok(storage.put(&account, area, &key, &data, o)?.to_json())
                }))
                .await
            }
            HostOp::StorageUploadStart {
                area,
                key,
                options: o,
            } => {
                if self.uploads.len() >= storage.options.max_uploads {
                    return Err(storage_error(
                        StorageCode::UploadLimit,
                        "Too many storage writers open in this execution; close one first",
                    ));
                }
                let o = options(o);
                let upload = tokio::task::spawn_blocking(move || {
                    storage.upload(&account, area, &key, o, None)
                })
                .await
                .map_err(|e| Error::Internal(format!("storage task: {e}")))??;
                let id = crate::model::random_id();
                self.uploads.insert(id.clone(), upload);
                Ok(Value::String(id))
            }
            HostOp::StorageUploadChunk { upload, data } => {
                let data = decode(&data)?;
                let Some(mut open) = self.uploads.remove(&upload) else {
                    return Err(invalid("upload: unknown upload"));
                };
                self.charge_storage_write(data.len() as u64)?;
                // Refused, the chunk ends the upload (as any failed chunk).
                self.pace(&storage, &account, data.len() as u64).await?;
                let (open, result) = tokio::task::spawn_blocking(move || {
                    let result = open.write(&data);
                    (open, result)
                })
                .await
                .map_err(|e| Error::Internal(format!("storage task: {e}")))?;
                // A failed chunk ends the upload (its ledger entry is cancelled).
                result?;
                self.uploads.insert(upload, open);
                Ok(Value::Null)
            }
            HostOp::StorageUploadCommit { upload } => {
                let Some(open) = self.uploads.remove(&upload) else {
                    return Err(invalid("upload: unknown upload"));
                };
                blocking(Box::new(move || Ok(open.commit()?.to_json()))).await
            }
            HostOp::StorageUploadAbort { upload } => {
                self.uploads.remove(&upload);
                Ok(Value::Null)
            }
            HostOp::StorageDelete {
                area,
                key,
                if_match,
            } => {
                blocking(Box::new(move || {
                    storage.delete_if(&account, area, &key, if_match.as_deref())?;
                    Ok(Value::Null)
                }))
                .await
            }

            HostOp::StorageHead { area, key } => {
                blocking(Box::new(move || {
                    Ok(storage
                        .head(&account, area, &key)?
                        .map_or(Value::Null, |h| h.to_json()))
                }))
                .await
            }
            HostOp::StorageList {
                area,
                prefix,
                after,
                max_objects,
            } => {
                blocking(Box::new(move || {
                    let (objects, next) = storage.list(
                        &account,
                        area,
                        &prefix,
                        after.as_deref(),
                        max_objects.unwrap_or(crate::storage::MAX_LIST),
                    )?;
                    Ok(serde_json::json!({
                        "objects": objects.iter().map(|h| h.summary()).collect::<Vec<_>>(),
                        "cursor": next,
                    }))
                }))
                .await
            }
            HostOp::StorageUsage { area } => {
                blocking(Box::new(move || storage.usage_json(&account, area))).await
            }
            other => Err(Error::Internal(format!("not a storage op: {other:?}"))),
        }
    }

    /// Where state reads and writes go: the program's state, or the
    /// sandboxed state of the job's replay (empty when the replay starts).
    fn state_program(&self) -> String {
        match &self.job.replay {
            Some(id) => crate::replay::state_owner(&self.job.program, id),
            None => self.job.program.clone(),
        }
    }

    fn state_key(&self, key: &str) -> Result<()> {
        if !is_name(key) {
            return Err(invalid("key", "expected ^[A-Za-z][A-Za-z0-9_-]{0,63}$"));
        }
        Ok(())
    }

    fn state_get(&self, key: &str) -> Result<Value> {
        self.state_key(key)?;
        if let Some(staged) = self.state.get(key) {
            return Ok(staged.clone().unwrap_or(Value::Null));
        }
        if let Some(memory) = &self.inline {
            return Ok(ReplayMemory::lock(memory)
                .state
                .get(key)
                .map_or(Value::Null, |(v, _)| v.clone()));
        }
        Ok(self
            .engine
            .db
            .read(|s| s.state_get(&self.job.account, &self.state_program(), key))?
            .unwrap_or(Value::Null))
    }

    fn state_set(&mut self, key: String, value: Value) -> Result<Value> {
        self.state_key(&key)?;
        let limits = &self.engine.options.account;
        let size = json_bytes(&value);
        if size > limits.state_value_bytes {
            return Err(fault_msg(
                Kind::Limit,
                "state_value_too_large",
                "A state value is limited to 1 MiB",
            )
            .into());
        }
        let (account, program) = (self.job.account.clone(), self.state_program());
        let memory = self.inline.clone();
        let memory = memory.as_deref().map(ReplayMemory::lock);
        if self.committed_total.is_none() {
            self.committed_total = Some(match &memory {
                Some(m) => m.state_bytes,
                None => self.engine.db.read(|s| s.state_bytes(&account, &program))?,
            });
        }
        if !self.committed_keys.contains_key(&key) {
            let bytes = match &memory {
                Some(m) => m.state.get(&key).map_or(0, |(_, b)| *b),
                None => self
                    .engine
                    .db
                    .read(|s| s.state_value_bytes(&account, &program, &key))?,
            };
            let bytes = if bytes > 0 {
                bytes + key.len() as u64
            } else {
                0
            };
            self.committed_keys.insert(key.clone(), bytes);
        }
        drop(memory);
        self.state.insert(key, Some(value));
        if self.projected_state_bytes() > limits.state_bytes_per_program {
            return Err(fault(Kind::Limit, "state_too_large").into());
        }
        Ok(Value::Null)
    }

    /// Committed size, minus the staged keys' committed size, plus their staged size.
    fn projected_state_bytes(&self) -> u64 {
        let mut total = self.committed_total.unwrap_or(0);
        for (key, value) in &self.state {
            total = total.saturating_sub(self.committed_keys.get(key).copied().unwrap_or(0));
            if let Some(value) = value {
                total += json_bytes(value) + key.len() as u64;
            }
        }
        total
    }

    /// Charges output bytes (kept when over the limit) against the attempt
    /// and workflow: from the attempt's reservation on the workflow when it
    /// covers them (no commit), else in a transaction that may reserve the
    /// next block (`policy::charge_output`).
    fn charge_output(&mut self, size: u64) -> Result<()> {
        self.usage.output_bytes += size;
        let options = self.engine.options.clone();
        let limit = options.exec.output_bytes.saturating_mul(self.scale);
        let over_workflow = match &self.inline {
            Some(memory) => {
                let mut m = ReplayMemory::lock(memory);
                let workflow = m.workflows.entry(self.job.workflow.clone()).or_default();
                workflow.outputs += size;
                workflow.outputs > limit
            }
            None => policy::charge_attempt_output(
                &self.engine.db,
                &options,
                &self.job,
                size,
                self.usage.output_bytes,
                limit,
            )?,
        };
        if self.usage.output_bytes > limit || over_workflow {
            return Err(fault(Kind::Limit, "output_limit").into());
        }
        Ok(())
    }

    fn emit(&mut self, value: Value) -> Result<Value> {
        self.charge_output(json_bytes(&value) + self.engine.options.emit_overhead_bytes)?;
        if let Some(memory) = &self.inline {
            let created = now_ms();
            let body = crate::store::replay_emit_body(&self.job, "emitted", value, created);
            let mut m = ReplayMemory::lock(memory);
            m.feed_bytes += json_bytes(&body);
            m.emits.push((created, body));
            return Ok(Value::Null);
        }
        let usage = self.usage.clone();
        let job = self.job.clone();
        let replay = job.replay.is_some();
        let running = self.engine.db.tx(|s| {
            // Only the usage of a job still running: never revive a cancelled one.
            if !s.update_running_usage(&job.account, &job.id, &usage)? {
                return Ok(false);
            }
            if !replay {
                s.emit(&job, "emitted", value.clone())?;
            }
            Ok(true)
        })?;
        if !running {
            return Err(fault(Kind::Permission, "cancelled").into());
        }
        // A replay's emits go to its feed (to the user, never the store).
        if let Some(id) = &job.replay {
            let body = crate::store::replay_emit_body(&job, "emitted", value, now_ms());
            self.engine.feeds.push(id, [body]);
        }
        Ok(Value::Null)
    }

    /// `ctx.webhook.send`: queued now (not at commit) so that it leaves as
    /// soon as possible; a retried attempt sends again, under a new `id` and
    /// its own `attempt`.
    fn webhook_send(&mut self, payload: Value, drop_if_full: bool) -> Result<Value> {
        let options = self.engine.options.webhook.clone();
        if self.webhooks_sent >= options.max_per_execution {
            return Err(fault_msg(
                Kind::Limit,
                "webhook_limit",
                &format!(
                    "At most {} ctx.webhook.send calls per execution",
                    options.max_per_execution
                ),
            )
            .into());
        }
        let size = json_bytes(&payload);
        if size > options.payload_bytes {
            return Err(fault_msg(
                Kind::Limit,
                "webhook_payload_too_large",
                &format!(
                    "A webhook payload is limited to {} bytes",
                    options.payload_bytes
                ),
            )
            .into());
        }
        self.charge_output(size + options.overhead_bytes)?;
        let index = self.webhooks_sent;
        self.webhooks_sent += 1;
        if self.job.replay.is_some() {
            // A replay is isolated: nothing reaches the bot. Same checks and
            // output charge as live, answered as a message never queued.
            return Ok(
                serde_json::json!({"id": null, "seq": null, "dropped": true, "replayed": true}),
            );
        }
        let job = self.job.clone();
        let usage = self.usage.clone();
        let queued = self.engine.db.tx(|s| {
            if !s.update_running_usage(&job.account, &job.id, &usage)? {
                return Err(fault(Kind::Permission, "cancelled").into());
            }
            match s.enqueue_webhook(
                &job.account,
                "send",
                Some(&job),
                Some(index),
                payload,
                &options,
                now_ms(),
            ) {
                Err(Error::Fault(f)) if drop_if_full && f.code() == "webhook_queue_full" => {
                    s.count_dropped(&job.account)?;
                    Ok(Some(None))
                }
                other => other.map(|q| q.map(Some)),
            }
        })?;
        match queued {
            Some(Some((id, seq))) => {
                Ok(serde_json::json!({"id": id, "seq": seq, "dropped": false}))
            }
            Some(None) => Ok(serde_json::json!({"id": null, "seq": null, "dropped": true})),
            None => Err(fault_msg(
                Kind::Program,
                "webhook_not_configured",
                "No enabled webhook for this account: PUT /v1/functions/webhook first",
            )
            .into()),
        }
    }

    fn continue_with(&mut self, args: Value) -> Result<Value> {
        if self.continuation.is_some() {
            return Err(fault(Kind::Program, "continuation_already_requested").into());
        }
        if json_bytes(&args) > self.engine.options.exec.input_bytes {
            return Err(fault(Kind::Limit, "continuation_state_too_large").into());
        }
        let id = derived_id(&self.job.id, "continue");
        let scale = self.job.scale;
        self.continuation = Some(self.job.derived(
            NewJob {
                id: Some(id.clone()),
                function: self.job.function.clone(),
                args,
                depth: self.job.depth,
                on_complete: self.job.on_complete.clone(),
                subscription: self.job.subscription.clone(),
                ..Default::default()
            },
            now_ms(),
        ));
        // A delivery's continuation keeps its limits.
        if let Some(next) = &mut self.continuation {
            next.scale = scale;
        }
        Ok(Value::String(id))
    }

    /// `ctx.jobs.start`: queues the child now, under the id
    /// `derived_id(parent, "child:{n}")` where `n` is the rank of the call in
    /// this attempt. A retry of the parent reaching the same rank gets the
    /// existing child back (whatever its state) and inserts nothing, if it
    /// asks for the same function, args and `onComplete`; otherwise the call
    /// fails with `child_mismatch` (rather than silently answering a child
    /// that computes something else).
    fn start_child(
        &mut self,
        function: String,
        args: Value,
        on_complete: Option<String>,
    ) -> Result<Value> {
        let limits = &self.engine.options.account;
        if self.started_children >= limits.max_children || self.job.depth >= limits.max_depth {
            return Err(fault(Kind::Limit, "child_execution_limit").into());
        }
        if !is_name(&function) || on_complete.as_deref().is_some_and(|c| !is_name(c)) {
            return Err(fault(Kind::Program, "unknown_function").into());
        }
        if json_bytes(&args) > self.engine.options.exec.input_bytes {
            return Err(fault(Kind::Limit, "input_too_large").into());
        }
        let id = derived_id(&self.job.id, &format!("child:{}", self.started_children));
        let spawn = spawn_hash(&function, &args, on_complete.as_deref());
        self.started_children += 1;
        let options = self.engine.options.clone();
        let job = &self.job;
        let inserted = self.engine.db.tx(|s| {
            // Never queue work for a parent that was cancelled meanwhile.
            if s.job(&job.account, &job.id)?.map(|j| j.status) != Some(JobStatus::Running) {
                return Err(fault(Kind::Permission, "cancelled").into());
            }
            if let Some(stored) = s.job_spawn(&job.account, &id)? {
                // Children stored before schema 2 have no hash: accepted.
                if stored.is_some_and(|stored| stored != spawn) {
                    return Err(fault_msg(
                        Kind::Program,
                        "child_mismatch",
                        "A retry of this execution started a different job at the same rank: \
                         keep the same ctx.jobs.start calls, in the same order, on every attempt",
                    )
                    .into());
                }
                return Ok(false);
            }
            policy::check_function(
                s,
                &job.account,
                &job.program,
                &job.version,
                &function,
                on_complete.as_deref(),
            )?;
            policy::check_queue(s, &options, &job.account, 1)?;
            s.put_job(&job.derived(
                NewJob {
                    id: Some(id.clone()),
                    function,
                    args,
                    on_complete,
                    depth: job.depth + 1,
                    ..Default::default()
                },
                now_ms(),
            ))?;
            s.set_job_spawn(&job.account, &id, &spawn)?;
            Ok(true)
        });
        let inserted =
            inserted.inspect_err(|error| self.engine.refused(&job.account, &job.program, error))?;
        if inserted {
            self.engine.job_changed();
        }
        Ok(Value::String(id))
    }

    async fn subscribe(&mut self, name: String, subscription: Value) -> Result<Value> {
        if !is_name(&name) {
            return Err(invalid("name", "invalid subscription name"));
        }
        let spec = decode_subscription(&subscription).map_err(|e| invalid("subscription", e))?;
        let old = self.engine.db.tx(|s| {
            policy::check_function(
                s,
                &self.job.account,
                &self.job.program,
                &self.job.version,
                &spec.function,
                None,
            )?;
            Ok(s.subscriptions(&self.job.account, &self.job.program)?
                .into_iter()
                .find(|sub| sub.name == name))
        })?;
        let plan = SubscriptionPlan::new(old.as_ref(), &name, spec, now_ms());
        let head = if plan.needs_head() {
            self.engine.upstream.events(0, 1).await?.head_seq
        } else {
            0
        };
        self.subs.insert(name, Some(plan.build(head)));
        Ok(Value::Null)
    }

    /// `ctx.jobs.wait`: answers once every listed job is final (following continuations) or at the
    /// timeout, from a separate task so other ops keep flowing.
    #[allow(clippy::too_many_arguments)]
    fn start_wait(
        &mut self,
        sandbox: &Arc<Sandbox>,
        exec: &str,
        call: CallId,
        ids: Vec<String>,
        timeout_ms: Option<u64>,
        wait_deadline: Instant,
        waits: &mut JoinSet<()>,
    ) -> Result<()> {
        if ids.is_empty() || ids.len() > self.engine.options.max_wait_ids {
            return Err(invalid("ids", "expected 1 to 256 execution ids"));
        }
        if let Some(bad) = ids.iter().find(|id| !is_execution_id(id)) {
            return Err(invalid("ids", format!("invalid execution id {bad}")));
        }
        let Some(mut slot) =
            Engine::enter_wait(&self.engine, &self.job.account, &self.job.workflow)
        else {
            return Err(fault_msg(
                Kind::Program,
                "job_wait_limit",
                "Too many executions of this account are waiting for jobs at once",
            )
            .into());
        };
        let deadline = match timeout_ms {
            Some(ms) => (Instant::now() + Duration::from_millis(ms)).min(wait_deadline),
            None => wait_deadline,
        };
        let engine = self.engine.clone();
        let sandbox = sandbox.clone();
        let exec = exec.to_string();
        let account = self.job.account.clone();
        let replay = self.job.replay.clone();
        waits.spawn(async move {
            let answer = wait_for_jobs(
                &engine,
                &account,
                replay.as_deref(),
                &ids,
                deadline,
                Some(&mut slot),
            )
            .await;
            drop(slot);
            let reply = answer.map_err(|error| match op_reply(error) {
                Ok(reply) => reply,
                // Keeps its kind: an outage stays retried when uncaught.
                Err(f) => op_error(f),
            });
            sandbox.op_result(&exec, call, reply).await;
        });
        Ok(())
    }

    /// Records a finished sandbox run; does nothing if the job is no longer running.
    async fn finish(mut self, outcome: Outcome, reported: SandboxUsage) {
        self.absorb(&reported);
        let value = match outcome {
            // With a continuation (staged by the `Continue` op) the value is
            // not recorded.
            Outcome::Ok(value) if self.continuation.is_none() => value,
            Outcome::Ok(_) => Value::Null,
            Outcome::Failed(failure) => return self.fail(failure_fault(&failure), None),
        };
        if self.continuation.is_none()
            && let Err(error) = self.charge_output(json_bytes(&value))
        {
            return self.fail(Engine::error_fault(&error), None);
        }
        if let Err(error) = self.engine.authorize(&self.job.account).await {
            return self.fail(Engine::error_fault(&error), None);
        }
        let engine = self.engine.clone();
        let unsettled = self.unsettled;
        let committed = engine.db.tx(|s| self.record(s, &value));
        match committed {
            Ok(outcome) => {
                engine.monitor.attempt(
                    &self.job.account,
                    &self.job.program,
                    &self.job.id,
                    outcome,
                    (outcome == Ending::Cancelled).then_some("cancelled"),
                    self.usage.cpu_ms,
                    self.usage.read_ms,
                    self.usage.wall_ms,
                );
                self.engine.job_changed()
            }
            Err(error) => {
                // The rolled-back transaction settled nothing: settle in the failure.
                self.unsettled = unsettled;
                self.fail(Engine::error_fault(&error), None)
            }
        }
    }

    /// Takes in what the sandbox reported, clamped to what is possible: the
    /// sandbox runs public code and may lie (`funrun_proto::ipc::Usage`).
    fn absorb(&mut self, reported: &SandboxUsage) {
        let reported = &self.clamp(reported);
        self.usage.cpu_ms = self.usage.cpu_ms.max(reported.cpu_ms);
        self.usage.read_ms = self.usage.read_ms.max(reported.read_ms);
        self.usage.read_bytes = reported.read_bytes;
        self.usage.read_calls = reported.read_calls;
        self.usage.compute_ms = self.usage.compute_ms.max(reported.compute_ms);
        self.usage.compute_calls = self.usage.compute_calls.max(reported.compute_calls);
        self.usage.compute_trades = self.usage.compute_trades.max(reported.compute_trades);
        self.usage.peak_memory_bytes = self.usage.peak_memory_bytes.max(reported.peak_heap_bytes);
        self.unsettled = Some(Unsettled {
            cpu_ms: reported.cpu_ms,
            read_bytes: reported.read_bytes,
            read_ms: reported.read_ms,
        });
    }

    /// What the execution's `ctx.compute` calls used so far, reported while
    /// one runs: kept (clamped like the final usage), so that a process
    /// killed in a call still charges it to the day (`fail` records it).
    fn compute_progress(&mut self, compute_ms: f64, compute_trades: u64) {
        let reported = self.clamp(&SandboxUsage {
            compute_ms,
            compute_trades,
            compute_calls: 1,
            ..SandboxUsage::default()
        });
        self.usage.compute_ms = self.usage.compute_ms.max(reported.compute_ms);
        self.usage.compute_trades = self.usage.compute_trades.max(reported.compute_trades);
        self.usage.compute_calls = self.usage.compute_calls.max(1);
    }

    fn clamp(&self, r: &SandboxUsage) -> SandboxUsage {
        let wall = (now_ms() - self.started_ms).max(0) as f64;
        clamp_usage(r, &self.reserved, &self.engine.options.exec, wall)
    }

    /// Settles the CPU and read reservations against what the sandbox
    /// reported: the unused part is refunded, an overshoot charged (a
    /// missing report keeps the reservations).
    fn settle(&mut self, s: &crate::store::Store) -> Result<()> {
        let Some(charge) = self.settlement() else {
            return Ok(());
        };
        s.charge_workflow(&self.job, &charge)
    }

    /// The settlement of the reservations, once.
    fn settlement(&mut self) -> Option<Charge> {
        let reported = self.unsettled.take()?;
        Some(Charge {
            cpu_ms: reported.cpu_ms - self.reserved.cpu_ms as f64,
            read_bytes: reported.read_bytes as i64 - self.reserved.read_bytes as i64,
            read_ms: reported.read_ms - self.reserved.read_ms as f64,
            ..Charge::default()
        })
    }

    /// The commit's checks and writes; runs inside the commit transaction.
    /// Returns the outcome measured.
    fn record(&mut self, s: &crate::store::Store, value: &Value) -> Result<Ending> {
        let options = self.engine.options.clone();
        let job = self.job.clone();
        self.settle(s)?;
        s.release_output_hold(&job)?;
        if s.job(&job.account, &job.id)?.map(|j| j.status) != Some(JobStatus::Running) {
            // Cancelled meanwhile (its children went with it).
            self.usage.wall_ms = (now_ms() - self.started_ms) as f64;
            let output = self
                .usage
                .output_bytes
                .saturating_sub(job.usage.output_bytes);
            s.measure(&job.account, &self.usage, output, Ending::Cancelled)?;
            return Ok(Ending::Cancelled);
        }
        let Some(current) = s.program(&job.account, &job.program)? else {
            return Err(fault(Kind::Program, "state_version_changed").into());
        };
        if current.state_version != self.program.state_version {
            return Err(fault(Kind::Program, "state_version_changed").into());
        }
        if !self.subs.is_empty() && current.version != job.version {
            return Err(fault(Kind::Program, "subscription_version_changed").into());
        }
        let mut resulting: BTreeMap<String, ()> = s
            .subscriptions(&job.account, &job.program)?
            .into_iter()
            .map(|sub| (sub.name, ()))
            .collect();
        for (name, sub) in &self.subs {
            if sub.is_some() {
                resulting.insert(name.clone(), ());
            } else {
                resulting.remove(name);
            }
        }
        if resulting.len() > options.account.max_subscriptions as usize {
            return Err(fault(Kind::Limit, "subscription_limit").into());
        }
        let extra = u64::from(self.continuation.is_some());
        policy::check_queue(s, &options, &job.account, extra)?;
        let owner = self.state_program();
        s.state_apply(&job.account, &owner, &self.state)?;
        if s.state_bytes(&job.account, &owner)? > options.account.state_bytes_per_program {
            return Err(fault(Kind::Limit, "state_too_large").into());
        }
        let ended = now_ms();
        let completed = self.completed(value, ended);
        for (name, sub) in &self.subs {
            match sub {
                Some(sub) => s.put_subscription(&job.account, &job.program, sub)?,
                None => s.remove_subscription(&job.account, &job.program, name)?,
            }
        }
        if let Some(next) = &self.continuation {
            s.put_job(next)?;
        }
        s.put_job(&completed)?;
        if let Some(replay) = &job.replay {
            s.charge_replay(replay, &self.usage)?;
        }
        s.measure(
            &job.account,
            &self.usage,
            self.usage
                .output_bytes
                .saturating_sub(job.usage.output_bytes),
            Ending::Ok,
        )?;
        if self.continuation.is_none() {
            policy::queue_completion(s, &options, &completed, ended)?;
        }
        Ok(Ending::Ok)
    }

    /// The record of a successful attempt that ended at `ended`.
    fn completed(&mut self, value: &Value, ended: i64) -> Job {
        self.usage.wall_ms = (ended - self.started_ms) as f64;
        // Without cloning the arguments (a failed commit still needs them).
        let args = std::mem::take(&mut self.job.args);
        let mut completed = self.job.clone();
        self.job.args = args;
        completed.logs = std::mem::take(&mut self.logs);
        completed.usage = self.usage.clone();
        completed.ended_at = Some(ended);
        completed.expires_at = Some(ended + self.engine.options.account.result_ttl_ms as i64);
        match &self.continuation {
            Some(next) => {
                completed.status = JobStatus::Continued;
                completed.next_execution_id = Some(next.id.clone());
            }
            None => {
                completed.status = JobStatus::Succeeded;
                completed.result = Some(value.clone());
            }
        }
        completed
    }

    /// [`Attempt::finish`] of an inline attempt: the same checks, recorded
    /// in memory.
    async fn finish_inline(mut self, outcome: Outcome, reported: SandboxUsage) -> InlineEnd {
        self.absorb(&reported);
        let value = match outcome {
            Outcome::Ok(value) if self.continuation.is_none() => value,
            Outcome::Ok(_) => Value::Null,
            Outcome::Failed(failure) => return self.fail_inline(failure_fault(&failure), None),
        };
        if self.continuation.is_none()
            && let Err(error) = self.charge_output(json_bytes(&value))
        {
            return self.fail_inline(Engine::error_fault(&error), None);
        }
        if let Err(error) = self.engine.authorize(&self.job.account).await {
            return self.fail_inline(Engine::error_fault(&error), None);
        }
        let unsettled = self.unsettled;
        match self.record_inline(&value) {
            Ok(next) => {
                self.engine.monitor.attempt(
                    &self.job.account,
                    &self.job.program,
                    &self.job.id,
                    Ending::Ok,
                    None,
                    self.usage.cpu_ms,
                    self.usage.read_ms,
                    self.usage.wall_ms,
                );
                InlineEnd::Done(next)
            }
            Err(error) => {
                self.unsettled = unsettled;
                self.fail_inline(Engine::error_fault(&error), None)
            }
        }
    }

    /// [`Attempt::record`] in memory: checks first, then applies.
    fn record_inline(&mut self, value: &Value) -> Result<Option<Box<Job>>> {
        let options = self.engine.options.clone();
        // The program's state version is checked by the driver at each
        // checkpoint (the replay's state is its own).
        let memory = self.inline.clone().expect("inline attempt");
        let mut m = ReplayMemory::lock(&memory);
        let mut total = m.state_bytes;
        let mut sized = Vec::with_capacity(self.state.len());
        for (key, value) in &self.state {
            if let Some((_, old)) = m.state.get(key) {
                total -= old + key.len() as u64;
            }
            let size = match value {
                Some(v) => {
                    let size = serde_json::to_string(v)?.len() as u64;
                    total += size + key.len() as u64;
                    Some(size)
                }
                None => None,
            };
            sized.push(size);
        }
        if total > options.account.state_bytes_per_program {
            return Err(fault(Kind::Limit, "state_too_large").into());
        }
        if let Some(charge) = self.settlement() {
            m.workflows
                .entry(self.job.workflow.clone())
                .or_default()
                .add(&charge);
        }
        for ((key, value), size) in std::mem::take(&mut self.state).into_iter().zip(sized) {
            match (value, size) {
                (Some(v), Some(size)) => {
                    m.state.insert(key, (v, size));
                }
                _ => {
                    m.state.remove(&key);
                }
            }
        }
        m.state_bytes = total;
        let completed = self.completed(value, now_ms());
        // Recorded: the arguments (thousands of small JSON values in a large
        // delivery) are freed off the replay's path.
        let args = std::mem::take(&mut self.job.args);
        tokio::task::spawn_blocking(move || drop(args));
        let output = self
            .usage
            .output_bytes
            .saturating_sub(self.job.usage.output_bytes);
        m.usages.push((self.usage.clone(), output, Ending::Ok));
        let item = crate::replay::execution_item(&completed);
        m.feed_bytes += json_bytes(&item);
        m.emits.push((now_ms(), item));
        Ok(self.continuation.take().map(Box::new))
    }

    /// `safe_mode_limit`: the attempt did not count. Its admission is undone
    /// (attempt and reservation), nothing is settled nor measured, and the
    /// job is queued again at once with the same attempt number. `false`
    /// when it is no longer running (then failed as usual).
    fn retry_uncounted(&mut self) -> bool {
        let engine = self.engine.clone();
        let job = self.job.clone();
        let r = self.reserved;
        let retried = engine.db.tx(|s| {
            if s.job(&job.account, &job.id)?.map(|j| j.status) != Some(JobStatus::Running) {
                return Ok(false);
            }
            s.release_output_hold(&job)?;
            s.uncharge_attempt(&job, r.cpu_ms as f64, r.read_bytes as i64, r.read_ms as f64)?;
            let mut retry = job.clone();
            retry.status = JobStatus::Queued;
            retry.attempt = retry.attempt.saturating_sub(1);
            retry.available_at = Some(now_ms());
            s.put_job(&retry)?;
            Ok(true)
        });
        let retried = matches!(retried, Ok(true));
        if retried {
            engine.job_changed();
        }
        retried
    }

    /// [`Attempt::fail`] of an inline attempt: settles in memory, then a
    /// retry, a cancelled or failed record, or [`InlineEnd::NeedsJobs`].
    fn fail_inline(mut self, reason: Fault, reported: Option<&SandboxUsage>) -> InlineEnd {
        if reason.code() == kinds::SAFE_MODE_LIMIT
            && let Some(before) = self.workflow_before.take()
        {
            // As `retry_uncounted`: the workflow as before the attempt,
            // nothing measured, run again with the same attempt number.
            let memory = self.inline.clone().expect("inline attempt");
            ReplayMemory::lock(&memory)
                .workflows
                .insert(self.job.workflow.clone(), before);
            let mut job = self.job;
            job.attempt = job.attempt.saturating_sub(1);
            return InlineEnd::Retry(0, Box::new(job));
        }
        if let Some(reported) = reported {
            self.absorb(reported);
        }
        self.usage.wall_ms = (now_ms() - self.started_ms) as f64;
        let now = now_ms();
        let options = self.engine.options.clone();
        let memory = self.inline.clone().expect("inline attempt");
        let mut m = ReplayMemory::lock(&memory);
        if let Some(charge) = self.settlement() {
            m.workflows
                .entry(self.job.workflow.clone())
                .or_default()
                .add(&charge);
        }
        let output = self
            .usage
            .output_bytes
            .saturating_sub(self.job.usage.output_bytes);
        let job = &self.job;
        if reason.code() == NEEDS_JOBS {
            // Not an outcome of the function: its usage is measured for the
            // account (as a cancelled attempt), but it costs the workflow
            // nothing (attempt, CPU, reads, output: put back as before it
            // started); its emits are dropped; the queued run is the real one.
            if let Some(before) = self.workflow_before.take() {
                m.workflows.insert(self.job.workflow.clone(), before);
            }
            let from = m.attempt_emits;
            m.emits.truncate(from);
            m.usages
                .push((self.usage.clone(), output, Ending::Cancelled));
            drop(m);
            return InlineEnd::NeedsJobs(Box::new(self.job));
        }
        let failure = reason.0.clone();
        if failure.kind == Kind::Infrastructure && failure.code == "runtime_failure" {
            self.engine.monitor.incident(
                "runtime_failure",
                Some(&job.account),
                &[("execution", &job.id)],
            );
        }
        let cancelled = failure.kind == Kind::Permission && failure.code == "cancelled";
        let outcome = if cancelled {
            Ending::Cancelled
        } else {
            Ending::of(&failure)
        };
        m.usages.push((self.usage.clone(), output, outcome));
        drop(m);
        observe_failure(&self.engine, job, &self.usage, &reason, Ok(outcome));
        if crate::error::kinds::retried_failure(
            failure.kind,
            &failure.code,
            job.attempt,
            options.account.retry_attempts,
        ) {
            let after = options.account.retry_backoff_ms * (1u64 << job.attempt.min(20));
            return InlineEnd::Retry(after, Box::new(self.job));
        }
        let mut ended = self.job;
        ended.args = Value::Null;
        ended.logs = Vec::new();
        ended.usage = self.usage.clone();
        ended.ended_at = Some(now);
        let end = if cancelled {
            ended.status = JobStatus::Cancelled;
            InlineEnd::Cancelled
        } else {
            ended.status = JobStatus::Failed;
            ended.error = Some(failure.clone());
            ended.expires_at = Some(now + options.account.result_ttl_ms as i64);
            InlineEnd::Failed(failure)
        };
        let item = crate::replay::execution_item(&ended);
        ReplayMemory::lock(&memory).emits.push((now, item));
        end
    }

    /// Records the failed execution (usage, CPU settlement, retry or failure)
    /// in one transaction.
    fn fail(mut self, reason: Fault, reported: Option<&SandboxUsage>) {
        if reason.code() == kinds::SAFE_MODE_LIMIT && self.retry_uncounted() {
            return;
        }
        if let Some(reported) = reported {
            self.absorb(reported);
        }
        self.usage.wall_ms = (now_ms() - self.started_ms) as f64;
        let engine = self.engine.clone();
        let job = self.job.clone();
        let usage = self.usage.clone();
        let result = engine.db.tx(|s| {
            self.settle(s)?;
            fail_running(
                s,
                &engine,
                &job,
                usage.clone(),
                job.usage.output_bytes,
                reason.0.clone(),
            )
        });
        observe_failure(&engine, &job, &usage, &reason, result);
        engine.job_changed();
    }
}

fn io_limit() -> Error {
    crate::storage::storage_error(
        crate::storage::StorageCode::IoLimit,
        "This execution read and wrote its user storage byte limit",
    )
}

/// `(id, workflow)` of jobs not ended yet.
type Pending = Vec<(String, String)>;

/// The records of `ids` (`JobRecord`, each one followed to its last
/// continuation), whether they are all final, and `(id, workflow)` of those
/// last continuations still to end. Only the jobs of the same context are
/// visible: a replay's from that replay, live work's from live work
/// (`replay`: the caller's).
fn snapshot(
    engine: &Engine,
    account: &str,
    replay: Option<&str>,
    ids: &[String],
) -> Result<(bool, Vec<JobRecord>, Pending)> {
    #[cfg(test)]
    tests::SNAPSHOTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    engine.db.read(|s| {
        let mut all_final = true;
        let mut out = Vec::with_capacity(ids.len());
        let mut pending = Vec::new();
        for id in ids {
            let mut job = s
                .job(account, id)?
                .filter(|j| j.replay.as_deref() == replay)
                .ok_or_else(|| fault(Kind::Program, "execution_not_found"))?;
            // Bounded: a chain longer than the attempts of a workflow is broken.
            let mut hops = 0;
            while job.status == JobStatus::Continued && hops < 10_000 {
                hops += 1;
                let next = job.next_execution_id.clone().unwrap_or_default();
                match s.job(account, &next)? {
                    Some(n) => job = n,
                    None => break,
                }
            }
            let record = job.record(id);
            all_final &= record.status.is_final();
            if !record.status.is_final() {
                pending.push((job.id.clone(), job.workflow.clone()));
            }
            out.push(record);
        }
        Ok((all_final, out, pending))
    })
}

/// Identifies what a `ctx.jobs.start` asked for: function, args (keys
/// sorted) and `onComplete`.
fn spawn_hash(function: &str, args: &Value, on_complete: Option<&str>) -> String {
    fn canonical(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                Value::Object(
                    keys.into_iter()
                        .map(|k| (k.clone(), canonical(&map[k])))
                        .collect(),
                )
            }
            Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    let text = serde_json::json!([function, canonical(args), on_complete]).to_string();
    sha256_hex(text.as_bytes())
}

/// `ctx.jobs.wait` re-reads without a change notification only this often.
const WAIT_RECHECK: Duration = Duration::from_secs(5);

async fn wait_for_jobs(
    engine: &Engine,
    account: &str,
    replay: Option<&str>,
    ids: &[String],
    deadline: Instant,
    mut slot: Option<&mut WaitSlot>,
) -> Result<Value> {
    let mut changes = engine.subscribe_changes();
    loop {
        changes.borrow_and_update();
        let (all_final, jobs, pending) = snapshot(engine, account, replay, ids)?;
        // What it waits for may start on a draining process (and only that).
        if let Some(slot) = slot.as_deref_mut() {
            slot.track(&pending);
        }
        if all_final || Instant::now() >= deadline {
            return Ok(serde_json::to_value(&jobs)?);
        }
        // Every status change bumps the counter: without one, nothing to
        // re-read before the deadline (or a slow safety-net re-check).
        let recheck = (Instant::now() + WAIT_RECHECK).min(deadline);
        tokio::select! {
            _ = changes.changed() => {}
            _ = tokio::time::sleep_until(recheck) => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::model::{NewJob, Options};
    use crate::sandbox::{Pool, PoolConfig};
    use crate::store::Db;
    use crate::testing::FakeUpstream;

    pub(crate) static SNAPSHOTS: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn reported_read_time_is_clamped() {
        let reserved = Reservation {
            cpu_ms: 2_000,
            read_bytes: 1_000,
            read_ms: 5_000,
        };
        let limits = ExecLimits::default();
        let clamp = |cpu_ms: f64, read_ms: f64, wall: f64| {
            let r = SandboxUsage {
                cpu_ms,
                read_ms,
                ..SandboxUsage::default()
            };
            let c = clamp_usage(&r, &reserved, &limits, wall);
            (c.cpu_ms, c.read_ms)
        };
        // Honest reports are kept.
        assert_eq!(clamp(100.0, 4_000.0, 10_000.0), (100.0, 4_000.0));
        // At most the reservation plus one second of slack.
        assert_eq!(clamp(100.0, 1e12, 60_000.0), (100.0, 6_000.0));
        // CPU and read time share one thread: together within the wall clock.
        assert_eq!(clamp(1_500.0, 5_000.0, 3_000.0), (1_500.0, 1_500.0));
        // Garbage costs the most possible, never less than nothing.
        assert_eq!(clamp(0.0, f64::NAN, 60_000.0), (0.0, 6_000.0));
        assert_eq!(clamp(0.0, -5.0, 60_000.0), (0.0, 0.0));
        assert_eq!(clamp(f64::INFINITY, 10.0, 1_000.0), (1_000.0, 0.0));
    }

    #[tokio::test]
    async fn a_wait_without_job_changes_does_not_poll_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(&dir.path().join("f.sqlite")).unwrap());
        let pool = Pool::new(PoolConfig {
            command: "/nonexistent".into(),
            args: Vec::new(),
            run_dir: dir.path().join("run"),
            env: Vec::new(),
            max_processes: 1,
            parallel: 1,
            rss_bytes: 0,
            idle_ms: 60_000,
            hold_ms: 0,
            start_timeout_ms: 1_000,
            rss_sample_ms: 50,
            allow_weak_isolation: true,
            accounts: None,
        });
        let engine =
            Engine::new(db.clone(), Options::default(), FakeUpstream::new(), pool).unwrap();
        let job = Job::queued(
            NewJob {
                account: "alice".into(),
                program: "p".into(),
                version: "v".into(),
                function: "main".into(),
                ..Default::default()
            },
            now_ms(),
        );
        db.tx(|s| s.put_job(&job)).unwrap();
        let before = SNAPSHOTS.load(Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_millis(1_200);
        let reply = wait_for_jobs(
            &engine,
            "alice",
            None,
            std::slice::from_ref(&job.id),
            deadline,
            None,
        )
        .await
        .unwrap();
        assert_eq!(reply[0]["status"], "queued");
        // The first read and the one at the deadline, nothing in between
        // (it used to re-read every 250 ms).
        assert_eq!(SNAPSHOTS.load(Ordering::SeqCst) - before, 2);
        // A change is seen at once.
        let engine2 = engine.clone();
        let id = job.id.clone();
        let waiting = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(10);
            wait_for_jobs(&engine2, "alice", None, &[id], deadline, None).await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        engine.cancel("alice", &job.id).unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply[0]["status"], "cancelled");
    }
}
