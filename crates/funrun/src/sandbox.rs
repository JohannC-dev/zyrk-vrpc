//! The account sandbox pool: one `funrun-sandbox` process per account, kept
//! alive between executions, spoken to over a Unix socket with
//! `funrun_proto::ipc` frames (`u32` LE length + JSON).
//!
//! Spawn convention: `funrun_proto::ipc` (socket in `FUNRUN_SOCKET`, `Ready`
//! first, with an isolation report checked here). A process that crashes is
//! replaced on the next execution; one that does not answer is killed; one
//! that goes over its resident-memory limit is killed.
//!
//! Everything a sandbox sends is untrusted (it runs public code): frames are
//! bounded, ids must be routed to this process, manifests and failures are
//! validated and truncated, usage numbers are clamped by the caller.
//!
//! Memory is bounded both ways. Frames from a sandbox go to their execution
//! through a small channel: when it is full, the reader stops reading (the
//! socket fills and the sandbox blocks), so a flood waits for the
//! orchestrator instead of piling up in it. Frames to a sandbox queue up to
//! [`WRITE_QUEUE`]; a process that stops reading its socket beyond that is
//! killed.
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use funrun_proto::ipc::{
    CallId, ExecId, FromSandbox, HostOp, IsolationReport, Manifest, OpError, Outcome, RunRequest,
    ToSandbox, Usage, env, frame_header, frame_length,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot};

use crate::error::{Fault, Kind, fault, fault_msg, kinds, log_event};
use crate::monitor::Monitor;

/// Events (ops, outcome) of one execution not yet taken by its attempt. The
/// attempt answers ops one at a time: more buffering would only hold memory.
const EXEC_EVENTS: usize = 16;
/// Frames waiting to be written to one sandbox.
pub const WRITE_QUEUE: usize = 1024;
/// A process drained for an account waiting ([`PoolConfig::hold_ms`]) and
/// still not taken this long after its last execution serves its own
/// account again (the account waiting got another place, or left).
const DRAIN_UNCLAIMED: Duration = Duration::from_secs(2);
/// A drain is called off when the account it was for has not asked for a
/// place this long (a scheduling round runs at least every 250 ms) and in
/// [`DRAIN_STALE_ROUNDS`] scheduling rounds: a round slower than that under
/// load, or a check outside the rounds, never calls it off on its own.
const DRAIN_STALE: Duration = Duration::from_secs(1);
const DRAIN_STALE_ROUNDS: u64 = 2;

/// Variables of the orchestrator passed on, as they are, to every sandbox
/// (whose environment is otherwise cleared: [`PoolConfig::env`]), so that
/// setting one on the funrun service sets it in its sandboxes:
/// - `RUST_BACKTRACE`, `FUNRUN_SANDBOX_LOG`;
/// - `HISTORY_COLUMNS_DECODER` (the sealed-frame decoder, docs/DEPLOY.md);
/// - `FUNRUN_BATCH_READS` (batched history reads, docs/READ_PATH.md section 5);
/// - `FUNRUN_ADAPTIVE_SAFE` (`0` turns off V8's efficiency mode chosen per
///   function, `funrun_sandbox::tiering`);
/// - `FUNRUN_SANDBOX_TRIM_PERCENT`, `FUNRUN_SANDBOX_SHED_PERCENT`,
///   `FUNRUN_SANDBOX_RECYCLE_PERCENT` (memory headroom of a sandbox,
///   `funrun_sandbox::headroom`, docs/DEPLOY.md);
/// - the read path switches of docs/READ_PATH.md (read queue, window plan,
///   index prefetch, read-ahead), read by `history-columns` and the read
///   queue in each sandbox process.
pub const FORWARDED_ENV: &[&str] = &[
    "RUST_BACKTRACE",
    "FUNRUN_SANDBOX_LOG",
    history_columns::DECODER_ENV,
    "FUNRUN_BATCH_READS",
    "FUNRUN_ADAPTIVE_SAFE",
    "FUNRUN_SANDBOX_TRIM_PERCENT",
    "FUNRUN_SANDBOX_SHED_PERCENT",
    "FUNRUN_SANDBOX_RECYCLE_PERCENT",
    "TOKEN_HISTORY_READ_QUEUE",
    "TOKEN_HISTORY_READ_DEPTH",
    "TOKEN_HISTORY_WINDOW_PLAN",
    "TOKEN_HISTORY_INDEX_PREFETCH",
    "TOKEN_HISTORY_READ_AHEAD",
    "TOKEN_HISTORY_READ_AHEAD_HOURS",
    "TOKEN_HISTORY_READ_AHEAD_MB",
    "TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB",
    "TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS",
    "TOKEN_HISTORY_WALLET_DAYS",
    "TOKEN_HISTORY_DERIVED_READS",
    "TOKEN_HISTORY_DERIVED_AHEAD",
    "TOKEN_HISTORY_COMPUTE_BLOCKS",
    // `ctx.compute` worker threads per sandbox (one call at a time each).
    "FUNRUN_COMPUTE_THREADS",
];

/// The [`FORWARDED_ENV`] variables that `get` (the process environment in
/// the service) has, with their values, in that order.
pub fn forwarded_env(get: impl Fn(&str) -> Option<String>) -> Vec<(String, String)> {
    FORWARDED_ENV
        .iter()
        .filter_map(|&key| Some((key.to_string(), get(key)?)))
        .collect()
}

#[derive(Clone, Debug)]
pub struct PoolConfig {
    /// The sandbox binary (`funrun-sandbox`, or the fake in tests).
    pub command: PathBuf,
    pub args: Vec<String>,
    /// Where sockets are created (a private tmpfs directory in production).
    pub run_dir: PathBuf,
    /// Environment of every sandbox (nothing is inherited).
    pub env: Vec<(String, String)>,
    /// Sandbox processes alive at once across all accounts.
    pub max_processes: usize,
    /// Executions one process runs at once (`AccountLimits::parallel_executions`).
    pub parallel: u32,
    /// Resident memory of one process (`AccountLimits::sandbox_rss_bytes`).
    pub rss_bytes: u64,
    /// An idle process is stopped after this long.
    pub idle_ms: u64,
    /// A process busy without a break for this long is given up by its
    /// account when another account needs a process and none is free: it
    /// starts no new execution of its account, those running end as usual
    /// (within their limits, nothing is stopped or retried), then the
    /// process goes to the account waiting. A few accounts never keep
    /// every process. 0: never.
    pub hold_ms: u64,
    pub start_timeout_ms: u64,
    pub rss_sample_ms: u64,
    /// Accept sandboxes whose `Ready` report is not
    /// [`IsolationReport::strict`]. Development and tests only.
    pub allow_weak_isolation: bool,
    /// Prepares the command of each account's process (its own uid, a
    /// memory cgroup…, see `crate::isolation::AccountUsers`). `None`: same
    /// user as the orchestrator (tests, development).
    pub accounts: Option<Arc<dyn AccountIsolation>>,
}

/// What the orchestrator applies to the process of one account before it
/// starts, and checks in its `Ready` report.
pub trait AccountIsolation: Send + Sync + std::fmt::Debug {
    /// Called with the command before spawning (uid/gid, cgroup…). The
    /// placement is kept until the process has exited **and been reaped**,
    /// then dropped (which releases what it holds, e.g. the uid).
    fn prepare(
        &self,
        account: &str,
        command: &mut tokio::process::Command,
    ) -> Result<Box<dyn Placement>, String>;
}

/// Where one sandbox process runs, from [`AccountIsolation::prepare`].
pub trait Placement: Send + Sync {
    /// Checks the `Ready` report (ids) against what was prepared.
    fn check(&self, report: &IsolationReport) -> Result<(), String>;
    /// After the process exited: whether the kernel killed it for memory
    /// (cgroup `memory.max`).
    fn memory_exceeded(&self) -> bool {
        false
    }
}

/// Kills a started process, and drops its placement only once it is reaped
/// (so that its uid is never handed out while it still runs).
fn discard(mut child: tokio::process::Child, placement: Option<Box<dyn Placement>>) {
    tokio::spawn(async move {
        let _ = child.kill().await;
        drop(placement);
    });
}

/// Accepts connections until one comes from `pid` (`SO_PEERCRED`); any
/// other is closed.
async fn accept_from(listener: &UnixListener, pid: u32) -> Result<tokio::net::UnixStream, String> {
    loop {
        let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        let peer = stream.peer_cred().ok().and_then(|c| c.pid());
        if peer == Some(pid as i32) {
            return Ok(stream);
        }
        log_event(
            "sandbox_foreign_connection",
            &[("message", &format!("peer pid {peer:?}, expected {pid}"))],
        );
    }
}

/// What an execution receives from its sandbox.
#[derive(Debug)]
pub enum ExecEvent {
    Op {
        call: CallId,
        op: HostOp,
    },
    Done {
        outcome: Outcome,
        usage: Usage,
    },
    /// The process died or was killed before `Done`.
    Lost(Fault),
    /// [`FromSandbox::Progress`]: the execution's `ctx.compute` usage so far.
    Progress {
        compute_ms: f64,
        compute_trades: u64,
    },
}

/// A started execution: its events, and the wall time to give back to its
/// wall limit for history reads ([`ReadWait`]).
pub struct Started {
    pub events: mpsc::Receiver<ExecEvent>,
    pub read_wait: ReadWait,
}

/// The wall time an execution has waited for history reads, as the
/// orchestrator can know it: the largest `FromSandbox::ReadWait` received,
/// plus the time the reader of its process has been held up by *other*
/// executions since it started ([`Stalls`]).
///
/// Frames of every execution of a process come through one socket, in
/// order: while the reader waits for room in the full channel of one
/// execution (a flood of ops answered slowly), the `ReadWait` frames of the
/// others wait in the socket behind it. The sandbox pushes its own deadline
/// back as soon as it has written a `ReadWait`, so without the stall time
/// the orchestrator could stop an execution the sandbox still lets run.
/// Stall time only pushes the orchestrator's deadline (a backstop) back: the
/// sandbox still applies the real limit, and the caller caps the whole by
/// `ExecLimits::read_wait_ms`. The execution that holds the reader up gets
/// none of it. Untrusted, like everything a sandbox sends.
pub struct ReadWait {
    exec: ExecId,
    reported_ms: Arc<AtomicU64>,
    /// Stalls this execution caused (its own channel full), finished ones.
    own_ns: Arc<AtomicU64>,
    stalls: Arc<Stalls>,
    stalled_at_start: Duration,
}

impl ReadWait {
    /// Reported read wait plus stall time since the start (uncapped).
    pub fn get(&self) -> Duration {
        let others = self
            .stalls
            .caused_by_others(&self.exec, &self.own_ns)
            .saturating_sub(self.stalled_at_start);
        Duration::from_millis(self.reported_ms.load(Ordering::Relaxed)) + others
    }
}

/// Time the reader of one process spent waiting for room in an execution's
/// channel (it reads nothing from the socket meanwhile).
#[derive(Default)]
pub struct Stalls {
    state: Mutex<StallState>,
}

#[derive(Default)]
struct StallState {
    done: Duration,
    /// The stall in progress, and the execution whose channel is full.
    since: Option<(Instant, ExecId)>,
}

impl Stalls {
    fn lock(&self) -> MutexGuard<'_, StallState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Stalls so far, the one in progress included.
    pub fn total(&self) -> Duration {
        let state = self.lock();
        state.done
            + state
                .since
                .as_ref()
                .map_or(Duration::ZERO, |(at, _)| at.elapsed())
    }

    /// [`Self::total`] without the stalls `exec` caused (`own_ns`, and the
    /// one in progress if it is its). Under the lock [`Self::end`] holds
    /// while it counts a stall in both.
    fn caused_by_others(&self, exec: &str, own_ns: &AtomicU64) -> Duration {
        let state = self.lock();
        let current = match &state.since {
            Some((at, by)) if by != exec => at.elapsed(),
            _ => Duration::ZERO,
        };
        (state.done + current).saturating_sub(Duration::from_nanos(own_ns.load(Ordering::Relaxed)))
    }

    fn begin(&self, exec: &str) {
        self.lock().since = Some((Instant::now(), exec.to_string()));
    }

    /// Ends the stall in progress, counted in the total and in `own_ns`
    /// (of the execution that caused it) at once.
    fn end(&self, own_ns: &AtomicU64) {
        let mut state = self.lock();
        let spent = state
            .since
            .take()
            .map_or(Duration::ZERO, |(at, _)| at.elapsed());
        state.done += spent;
        own_ns.fetch_add(spent.as_nanos() as u64, Ordering::Relaxed);
    }
}

struct Route {
    events: mpsc::Sender<ExecEvent>,
    /// The attempt routed: a `ReadWait` of another attempt is ignored.
    attempt: u32,
    read_wait: Arc<AtomicU64>,
    /// [`ReadWait::own_ns`].
    own_stall_ns: Arc<AtomicU64>,
    /// Its wall deadline when it started (read waits, in `read_wait`, push
    /// it back, by at most `read_wait_cap` ms: `ExecLimits::read_wait_ms`).
    ends: Instant,
    read_wait_cap: u64,
}

impl Route {
    fn time_left(&self) -> Duration {
        let wait = self
            .read_wait
            .load(Ordering::Relaxed)
            .min(self.read_wait_cap);
        let ends = self.ends + Duration::from_millis(wait);
        ends.saturating_duration_since(Instant::now())
    }
}

/// A process given up for another account ([`PoolConfig::hold_ms`]).
struct Drain {
    /// The account waiting: the drain is called off once it got a place
    /// or stopped asking ([`Pool::settle_drains`]).
    for_account: String,
    /// The executions (and attempts) running when the drain began. The jobs
    /// one of its executions waits for may start on the process only while
    /// one of these still runs within its limit: at most one wall limit
    /// (and the read waits given back) after the drain began. Otherwise
    /// executions waiting for each other (each one starting the next) would
    /// keep the process from ever draining.
    before: Vec<(ExecId, u32)>,
}

/// A failure reported by the sandbox, in the orchestrator's kinds. The code
/// is untrusted: anything but a short `[a-z0-9_]` word becomes
/// `sandbox_error` (the message is truncated by [`fault_msg`]).
pub fn failure_fault(failure: &funrun_proto::ipc::Failure) -> Fault {
    let code = if is_code(&failure.code) {
        failure.code.as_str()
    } else {
        "sandbox_error"
    };
    fault_msg(kinds::from_sandbox(failure.kind), code, &failure.message)
}

fn is_code(code: &str) -> bool {
    (1..=64).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

enum LoadState {
    Loaded(Manifest),
    Pending(Vec<oneshot::Sender<Result<Manifest, Fault>>>),
}

struct Shared {
    routes: HashMap<ExecId, Route>,
    /// Holders of a [`Lease`]: a process handed out is never evicted.
    leases: usize,
    /// Another account waits for this process ([`PoolConfig::hold_ms`]):
    /// no new execution of its account starts on it (but the jobs one of
    /// its executions waits for in `ctx.jobs.wait`); once idle, it goes to
    /// the account waiting.
    draining: Option<Drain>,
    /// Since when it has had a lease without a break.
    busy_since: Option<Instant>,
    loads: HashMap<String, LoadState>,
    last_used: Instant,
    /// Set once: why the process is gone (or going).
    dead: Option<Fault>,
    /// Why we killed it, reported to executions instead of a plain crash.
    kill_reason: Option<Fault>,
}

/// One account process as the admin snapshot shows it.
#[derive(Clone, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxInfo {
    pub account: String,
    pub pid: u32,
    pub started_at: i64,
    pub rss_bytes: u64,
    /// Executions routed to it plus leases held.
    pub active: usize,
    pub idle_ms: u64,
    pub bundles: usize,
}

/// One live account sandbox process.
pub struct Sandbox {
    pub account: String,
    pub pid: u32,
    serial: u64,
    started_at: i64,
    /// Frames go through one writer task, so a cancelled caller can never
    /// leave half a frame on the socket.
    writer: mpsc::Sender<Vec<u8>>,
    shared: Mutex<Shared>,
    kill: mpsc::Sender<()>,
    /// Time the reader waited for room in an execution's channel.
    stalls: Arc<Stalls>,
}

impl Sandbox {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn is_alive(&self) -> bool {
        self.lock().dead.is_none()
    }

    /// Being given up for another account ([`PoolConfig::hold_ms`]). A
    /// drained process nobody took within [`DRAIN_UNCLAIMED`] serves its
    /// account again.
    fn draining(&self) -> bool {
        let mut shared = self.lock();
        let unclaimed = shared.routes.is_empty()
            && shared.leases == 0
            && shared.last_used.elapsed() >= DRAIN_UNCLAIMED;
        if unclaimed {
            shared.draining = None;
        }
        shared.draining.is_some()
    }

    /// The account a drain is for, if it drains ([`Self::draining`]).
    fn drained_for(&self) -> Option<String> {
        if !self.draining() {
            return None;
        }
        self.lock().draining.as_ref().map(|d| d.for_account.clone())
    }

    /// While it drains, whether a job awaited by one of its executions may
    /// still start on it ([`Drain::before`]).
    fn awaited_may_start(&self) -> bool {
        let shared = self.lock();
        let Some(drain) = &shared.draining else {
            return true;
        };
        drain.before.iter().any(|(id, attempt)| {
            shared
                .routes
                .get(id)
                .is_some_and(|r| r.attempt == *attempt && !r.time_left().is_zero())
        })
    }

    /// Executions currently routed to this process.
    pub fn active(&self) -> usize {
        let shared = self.lock();
        shared.routes.len() + shared.leases
    }

    fn touch(&self) {
        self.lock().last_used = Instant::now();
    }

    pub fn info(&self) -> SandboxInfo {
        let (active, idle_ms, bundles) = {
            let shared = self.lock();
            let active = shared.routes.len() + shared.leases;
            let idle = if active == 0 {
                shared.last_used.elapsed().as_millis() as u64
            } else {
                0
            };
            (active, idle, shared.loads.len())
        };
        SandboxInfo {
            account: self.account.clone(),
            pid: self.pid,
            started_at: self.started_at,
            rss_bytes: rss_bytes(self.pid),
            active,
            idle_ms,
            bundles,
        }
    }

    async fn send(&self, message: &impl serde::Serialize) -> Result<(), Fault> {
        let bytes = serde_json::to_vec(message)
            .map_err(|_| fault(Kind::Infrastructure, "invalid_sandbox_message"))?;
        let Some(header) = frame_header(bytes.len()) else {
            return Err(fault(Kind::Limit, "sandbox_frame_too_large"));
        };
        let mut frame = Vec::with_capacity(bytes.len() + 4);
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&bytes);
        match self.writer.try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                // It stopped reading its socket: queueing more would grow
                // the orchestrator's memory for a process we do not trust.
                let reason = fault(Kind::Infrastructure, "sandbox_unresponsive");
                self.kill(reason.clone());
                Err(reason)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(fault(Kind::Infrastructure, "sandbox_crashed"))
            }
        }
    }

    /// Compiles a bundle once per process and returns its manifest; later
    /// calls return at once.
    pub async fn load(&self, code_hash: &str, code: &str) -> Result<Manifest, Fault> {
        let (receiver, first) = {
            let mut shared = self.lock();
            if let Some(reason) = &shared.dead {
                return Err(reason.clone());
            }
            let (tx, rx) = oneshot::channel();
            match shared.loads.get_mut(code_hash) {
                Some(LoadState::Loaded(manifest)) => return Ok(manifest.clone()),
                Some(LoadState::Pending(waiters)) => {
                    waiters.push(tx);
                    (rx, false)
                }
                None => {
                    shared
                        .loads
                        .insert(code_hash.to_string(), LoadState::Pending(vec![tx]));
                    (rx, true)
                }
            }
        };
        if !first {
            return receiver
                .await
                .unwrap_or_else(|_| Err(fault(Kind::Infrastructure, "sandbox_crashed")));
        }
        self.send(&ToSandbox::Load {
            code_hash: code_hash.to_string(),
            code: code.to_string(),
        })
        .await?;
        receiver
            .await
            .unwrap_or_else(|_| Err(fault(Kind::Infrastructure, "sandbox_crashed")))
    }

    /// Starts an execution; its ops and outcome arrive on the receiver.
    pub async fn start(&self, run: &RunRequest) -> Result<Started, Fault> {
        let (tx, rx) = mpsc::channel(EXEC_EVENTS);
        let reported_ms = Arc::new(AtomicU64::new(0));
        let own_ns = Arc::new(AtomicU64::new(0));
        let stalled_at_start = self.stalls.total();
        {
            let mut shared = self.lock();
            if let Some(reason) = &shared.dead {
                return Err(reason.clone());
            }
            shared.routes.insert(
                run.execution.id.clone(),
                Route {
                    events: tx,
                    attempt: run.execution.attempt,
                    read_wait: reported_ms.clone(),
                    own_stall_ns: own_ns.clone(),
                    ends: Instant::now() + Duration::from_millis(run.limits.wall_ms),
                    read_wait_cap: run.limits.read_wait_ms,
                },
            );
            shared.last_used = Instant::now();
        }
        let exec = run.execution.id.clone();
        if let Err(error) = self.send(&RunFrame::Run(run)).await {
            self.finish(&exec);
            return Err(error);
        }
        Ok(Started {
            events: rx,
            read_wait: ReadWait {
                exec,
                reported_ms,
                own_ns,
                stalls: self.stalls.clone(),
                stalled_at_start,
            },
        })
    }

    /// Forgets a bundle in this process (old or refused version).
    pub async fn unload(&self, code_hash: &str) {
        let removed = self.lock().loads.remove(code_hash);
        if let Some(LoadState::Pending(waiters)) = removed {
            // Not loaded yet: keep waiting for it.
            self.lock()
                .loads
                .insert(code_hash.to_string(), LoadState::Pending(waiters));
            return;
        }
        if removed.is_some() {
            let _ = self
                .send(&ToSandbox::Unload {
                    code_hash: code_hash.to_string(),
                })
                .await;
        }
    }

    /// Hashes of the bundles loaded in this process.
    pub fn loaded(&self) -> Vec<String> {
        self.lock()
            .loads
            .iter()
            .filter(|(_, s)| matches!(s, LoadState::Loaded(_)))
            .map(|(h, _)| h.clone())
            .collect()
    }

    pub async fn op_result(&self, exec: &str, call: CallId, result: Result<Value, OpError>) {
        let _ = self
            .send(&ToSandbox::OpResult {
                exec: exec.to_string(),
                call,
                result,
            })
            .await;
    }

    pub async fn cancel(&self, exec: &str) {
        let _ = self
            .send(&ToSandbox::Cancel {
                exec: exec.to_string(),
            })
            .await;
    }

    /// Stops routing an execution (after `Done`, or when abandoning it).
    pub fn finish(&self, exec: &str) {
        let mut shared = self.lock();
        shared.routes.remove(exec);
        shared.last_used = Instant::now();
    }

    /// Kills the process; every routed execution receives `Lost(reason)`.
    pub fn kill(&self, reason: Fault) {
        {
            let mut shared = self.lock();
            if shared.kill_reason.is_none() && shared.dead.is_none() {
                shared.kill_reason = Some(reason);
            }
        }
        // One pending signal is enough.
        let _ = self.kill.try_send(());
    }

    /// Asks the process to exit, and kills it if it has not after a second.
    pub async fn shutdown(self: &Arc<Self>) {
        let _ = self.send(&ToSandbox::Shutdown).await;
        let this = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if this.is_alive() {
                this.kill(fault(Kind::Infrastructure, "sandbox_stopped"));
            }
        });
    }

    /// Called once the process is gone: fails every routed execution and load.
    fn died(&self, crash: Fault) {
        let (routes, loads) = {
            let mut shared = self.lock();
            if shared.dead.is_some() {
                return;
            }
            let reason = shared.kill_reason.clone().unwrap_or(crash);
            shared.dead = Some(reason.clone());
            (
                std::mem::take(&mut shared.routes)
                    .into_values()
                    .map(|route| (route.events, reason.clone()))
                    .collect::<Vec<_>>(),
                std::mem::take(&mut shared.loads)
                    .into_values()
                    .map(|state| (state, reason.clone()))
                    .collect::<Vec<_>>(),
            )
        };
        for (tx, reason) in routes {
            if let Err(mpsc::error::TrySendError::Full(lost)) = tx.try_send(ExecEvent::Lost(reason))
            {
                // Delivered once the attempt has taken what is queued.
                tokio::spawn(async move {
                    let _ = tx.send(lost).await;
                });
            }
        }
        for (state, reason) in loads {
            if let LoadState::Pending(waiters) = state {
                for waiter in waiters {
                    let _ = waiter.send(Err(reason.clone()));
                }
            }
        }
    }

    /// Routes one frame. Waits while the execution's channel is full (see
    /// the module docs); a finished execution drops its receiver, which
    /// ends the wait.
    async fn dispatch(&self, message: FromSandbox) {
        match message {
            // A second `Ready` is a protocol violation.
            FromSandbox::Ready { .. } => self.kill(fault(Kind::Infrastructure, "sandbox_protocol")),
            FromSandbox::Loaded { code_hash, result } => {
                let mut shared = self.lock();
                let waiters = match shared.loads.remove(&code_hash) {
                    Some(LoadState::Pending(waiters)) => waiters,
                    Some(loaded @ LoadState::Loaded(_)) => {
                        shared.loads.insert(code_hash, loaded);
                        return;
                    }
                    // Never asked for: ignored.
                    None => return,
                };
                let result = result.map_err(|f| failure_fault(&f));
                if let Ok(manifest) = &result {
                    shared
                        .loads
                        .insert(code_hash, LoadState::Loaded(manifest.clone()));
                }
                drop(shared);
                for waiter in waiters {
                    let _ = waiter.send(result.clone());
                }
            }
            FromSandbox::Op { exec, call, op } => {
                let route = self
                    .lock()
                    .routes
                    .get(&exec)
                    .map(|r| (r.events.clone(), r.own_stall_ns.clone()));
                if let Some((events, own)) = route {
                    self.forward(&exec, &events, &own, ExecEvent::Op { call, op })
                        .await;
                }
            }
            FromSandbox::Progress {
                exec,
                compute_ms,
                compute_trades,
            } => {
                // Never waits: a later report carries as much.
                let events = self.lock().routes.get(&exec).map(|r| r.events.clone());
                if let Some(events) = events {
                    let _ = events.try_send(ExecEvent::Progress {
                        compute_ms,
                        compute_trades,
                    });
                }
            }
            FromSandbox::Done {
                exec,
                outcome,
                usage,
            } => {
                let route = self.lock().routes.remove(&exec);
                if let Some(route) = route {
                    let done = ExecEvent::Done { outcome, usage };
                    self.forward(&exec, &route.events, &route.own_stall_ns, done)
                        .await;
                }
            }
            // After `Done` (route gone) or of an earlier attempt: ignored.
            FromSandbox::ReadWait {
                exec,
                attempt,
                wait_ms,
            } => {
                if let Some(route) = self.lock().routes.get(&exec)
                    && attempt.is_none_or(|attempt| attempt == route.attempt)
                {
                    route.read_wait.fetch_max(wait_ms, Ordering::Relaxed);
                }
            }
        }
    }

    /// Hands an event to its execution, waiting while its channel is full;
    /// that wait is a stall of the reader ([`ReadWait`]).
    async fn forward(
        &self,
        exec: &str,
        events: &mpsc::Sender<ExecEvent>,
        own_stall_ns: &AtomicU64,
        event: ExecEvent,
    ) {
        match events.try_send(event) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(event)) => {
                self.stalls.begin(exec);
                let _ = events.send(event).await;
                self.stalls.end(own_stall_ns);
            }
        }
    }
}

/// [`ToSandbox::Run`] serialized from a borrowed request (the same JSON;
/// the arguments of a large delivery are not copied).
#[derive(serde::Serialize)]
enum RunFrame<'a> {
    Run(&'a RunRequest),
}

async fn write_frames(
    mut writer: OwnedWriteHalf,
    mut frames: mpsc::Receiver<Vec<u8>>,
    sandbox: std::sync::Weak<Sandbox>,
) {
    while let Some(frame) = frames.recv().await {
        let written = async {
            writer.write_all(&frame).await?;
            writer.flush().await
        }
        .await;
        if written.is_err() {
            if let Some(sandbox) = sandbox.upgrade() {
                sandbox.kill(fault(Kind::Infrastructure, "sandbox_crashed"));
            }
            return;
        }
    }
}

async fn read_frame(reader: &mut OwnedReadHalf) -> std::io::Result<FromSandbox> {
    let mut length = [0u8; 4];
    reader.read_exact(&mut length).await?;
    let Some(length) = frame_length(length) else {
        return Err(std::io::Error::other("frame too large"));
    };
    let mut bytes = vec![0u8; length];
    reader.read_exact(&mut bytes).await?;
    serde_json::from_slice(&bytes).map_err(std::io::Error::other)
}

/// Every execution of a process killed for memory fails with this and is
/// retried: the one that used the memory cannot be told apart. The last
/// resort: near its cap the sandbox stops its largest execution itself
/// (`account_memory_limit`, `funrun_sandbox::headroom`).
fn memory_limit() -> Fault {
    fault_msg(
        Kind::Infrastructure,
        "process_memory_limit",
        "The account sandbox exceeded its resident-memory limit",
    )
}

/// Resident memory of a process, from `/proc` (Linux only; 0 elsewhere).
pub fn rss_bytes(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|kb| kb.parse::<u64>().ok())
        })
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

/// Accounts refused a place: when last, and in which scheduling round
/// ([`Pool::settle_drains`] counts them).
#[derive(Default)]
struct Wanted {
    round: u64,
    accounts: HashMap<String, (Instant, u64)>,
}

/// Whether `sandbox` may be given to `account`: not while it drains for
/// another account.
fn free_for(sandbox: &Sandbox, account: &str) -> bool {
    sandbox.drained_for().is_none_or(|a| a == account)
}

/// A process handed out by [`Pool::get`]; it is not evicted or reaped while
/// the lease lives.
pub struct Lease {
    pub sandbox: Arc<Sandbox>,
}

impl Lease {
    fn new(sandbox: Arc<Sandbox>) -> Lease {
        {
            let mut shared = sandbox.lock();
            shared.leases += 1;
            shared.busy_since.get_or_insert_with(Instant::now);
        }
        Lease { sandbox }
    }
}

impl std::ops::Deref for Lease {
    type Target = Arc<Sandbox>;
    fn deref(&self) -> &Arc<Sandbox> {
        &self.sandbox
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut shared = self.sandbox.lock();
        shared.leases = shared.leases.saturating_sub(1);
        shared.last_used = Instant::now();
        if shared.leases == 0 {
            shared.busy_since = None;
        }
    }
}

pub struct Pool {
    config: PoolConfig,
    /// Set by the engine: where incidents go (else only logged).
    monitor: OnceLock<Arc<Monitor>>,
    procs: Mutex<HashMap<String, Arc<Sandbox>>>,
    /// Accounts refused a place, and when last ([`DRAIN_STALE`]).
    wanted: Mutex<Wanted>,
    spawning: tokio::sync::Mutex<()>,
    serial: AtomicU64,
    /// Processes started since the pool was created (tests check restarts).
    pub spawned: AtomicU64,
}

impl Pool {
    pub fn new(config: PoolConfig) -> Arc<Pool> {
        let _ = std::fs::create_dir_all(&config.run_dir);
        // Sandboxes of other users must reach their socket, not list them.
        {
            use std::os::unix::fs::PermissionsExt;
            let _ =
                std::fs::set_permissions(&config.run_dir, std::fs::Permissions::from_mode(0o711));
        }
        Arc::new(Pool {
            config,
            monitor: OnceLock::new(),
            procs: Mutex::new(HashMap::new()),
            wanted: Mutex::new(Wanted::default()),
            spawning: tokio::sync::Mutex::new(()),
            serial: AtomicU64::new(0),
            spawned: AtomicU64::new(0),
        })
    }

    pub fn attach(&self, monitor: Arc<Monitor>) {
        let _ = self.monitor.set(monitor);
    }

    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    /// Records an incident (and logs it).
    fn incident(&self, event: &str, account: &str, fields: &[(&str, &str)]) {
        match self.monitor.get() {
            Some(monitor) => monitor.incident(event, Some(account), fields),
            None => {
                let mut all = vec![("account", account)];
                all.extend_from_slice(fields);
                log_event(event, &all);
            }
        }
    }

    /// Every live process, as the admin snapshot shows it.
    pub fn infos(&self) -> Vec<SandboxInfo> {
        let live: Vec<Arc<Sandbox>> = self
            .procs()
            .values()
            .filter(|s| s.is_alive())
            .cloned()
            .collect();
        live.iter().map(|s| s.info()).collect()
    }

    fn procs(&self) -> MutexGuard<'_, HashMap<String, Arc<Sandbox>>> {
        self.procs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The live process of an account, if any.
    pub fn current(&self, account: &str) -> Option<Arc<Sandbox>> {
        self.procs().get(account).filter(|s| s.is_alive()).cloned()
    }

    /// Whether an execution of `account` could get a process right now:
    /// its own (unless it is being given up), a free place or an idle
    /// process. Otherwise, the process of another account busy for
    /// `hold_ms` is asked to drain (see [`PoolConfig::hold_ms`]).
    ///
    /// `awaited`: a running execution of the account waits for this job
    /// (`ctx.jobs.wait`): it may start on its own process even while that
    /// one drains, for a while ([`Drain::before`]). Otherwise the parent
    /// would hold the process to its deadline, waiting for a child that
    /// cannot start, and the drain would gain nothing.
    ///
    /// An idle process drained for another account is kept for that one.
    pub fn can_host(&self, account: &str, awaited: bool) -> bool {
        let procs = self.procs();
        self.settle(&procs);
        if let Some(own) = procs.get(account) {
            return !own.draining() || (awaited && own.awaited_may_start());
        }
        if procs.len() < self.config.max_processes
            || procs
                .values()
                .any(|s| s.active() == 0 && free_for(s, account))
        {
            return true;
        }
        self.want(account);
        self.drain_hog(&procs, account);
        false
    }

    /// Called each scheduling round with the accounts that have work due:
    /// they still want a place. Drains for an account that got one, or
    /// wants none any more, are called off.
    pub fn settle_drains<'a>(&self, due: impl IntoIterator<Item = &'a str>) {
        {
            let now = Instant::now();
            let mut wanted = self.wanted();
            wanted.round += 1;
            let round = wanted.round;
            for account in due {
                if let Some(at) = wanted.accounts.get_mut(account) {
                    *at = (now, round);
                }
            }
        }
        let procs = self.procs();
        self.settle(&procs);
    }

    fn wanted(&self) -> MutexGuard<'_, Wanted> {
        self.wanted.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn want(&self, account: &str) {
        let mut wanted = self.wanted();
        let round = wanted.round;
        wanted
            .accounts
            .insert(account.to_string(), (Instant::now(), round));
    }

    /// Calls off the drains whose account got a process or stopped asking.
    fn settle(&self, procs: &HashMap<String, Arc<Sandbox>>) {
        let mut guard = self.wanted();
        let round = guard.round;
        guard.accounts.retain(|_, (at, asked)| {
            at.elapsed() < DRAIN_STALE || round - *asked < DRAIN_STALE_ROUNDS
        });
        let wanted = &guard.accounts;
        for sandbox in procs.values() {
            let Some(for_account) = sandbox
                .lock()
                .draining
                .as_ref()
                .map(|d| d.for_account.clone())
            else {
                continue;
            };
            // (One process locked at a time.)
            let placed = procs.get(&for_account).is_some_and(|s| s.is_alive());
            if placed || !wanted.contains_key(&for_account) {
                let why = if placed { "placed" } else { "gone" };
                log_event(
                    "sandbox_drain_called_off",
                    &[
                        ("account", &sandbox.account),
                        ("for", &for_account),
                        ("why", why),
                    ],
                );
                sandbox.lock().draining = None;
            }
        }
    }

    /// Asks a process busy over `hold_ms` of another account to drain (the
    /// one whose running executions end soonest), unless one already drains
    /// (one at a time: several accounts waiting are served one drain after
    /// another).
    fn drain_hog(&self, procs: &HashMap<String, Arc<Sandbox>>, account: &str) {
        if procs.values().any(|s| s.draining()) {
            return;
        }
        if let Some(hog) = self.hogging(procs, account) {
            let mut shared = hog.lock();
            let before = shared
                .routes
                .iter()
                .map(|(id, route)| (id.clone(), route.attempt))
                .collect();
            shared.draining = Some(Drain {
                for_account: account.to_string(),
                before,
            });
            drop(shared);
            self.incident("sandbox_draining", &hog.account, &[("for", account)]);
        }
    }

    /// Of the processes busy over `hold_ms` without a break of another
    /// account than `account`, the one whose running executions end
    /// soonest (then the one busy the longest).
    fn hogging(
        &self,
        procs: &HashMap<String, Arc<Sandbox>>,
        account: &str,
    ) -> Option<Arc<Sandbox>> {
        if self.config.hold_ms == 0 {
            return None;
        }
        let hold = Duration::from_millis(self.config.hold_ms);
        procs
            .values()
            .filter(|s| s.account != account)
            .filter_map(|s| {
                let shared = s.lock();
                let busy = shared.busy_since?;
                // A process with only leases (a bundle loading) ends last.
                let left = shared.routes.values().map(Route::time_left).max();
                Some(((left.is_none(), left, busy), s))
            })
            .filter(|((_, _, busy), _)| busy.elapsed() >= hold)
            .min_by_key(|(key, _)| *key)
            .map(|(_, s)| s.clone())
    }

    /// The account's process, started (or restarted) if needed.
    pub async fn get(self: &Arc<Self>, account: &str) -> Result<Lease, Fault> {
        if let Some(lease) = self.lease_current(account) {
            return Ok(lease);
        }
        let _guard = self.spawning.lock().await;
        if let Some(lease) = self.lease_current(account) {
            return Ok(lease);
        }
        let evict = {
            let mut procs = self.procs();
            procs.retain(|_, s| s.is_alive());
            if procs.len() >= self.config.max_processes {
                // A drained process first (it was given up for an account
                // waiting, and is kept for that one), then the least
                // recently used.
                let idle = procs
                    .values()
                    .filter(|s| s.active() == 0 && free_for(s, account))
                    .min_by_key(|s| {
                        let shared = s.lock();
                        (shared.draining.is_none(), shared.last_used)
                    })
                    .cloned();
                match idle {
                    Some(idle) => {
                        procs.remove(&idle.account);
                        Some(idle)
                    }
                    None => {
                        self.want(account);
                        self.drain_hog(&procs, account);
                        return Err(fault(Kind::Infrastructure, "sandbox_capacity"));
                    }
                }
            } else {
                None
            }
        };
        if let Some(idle) = evict {
            idle.shutdown().await;
        }
        let sandbox = self.spawn(account).await?;
        let mut procs = self.procs();
        procs.insert(account.to_string(), sandbox.clone());
        Ok(Lease::new(sandbox))
    }

    /// The live process of an account, leased under the pool lock so that no
    /// concurrent `get` can evict it before its holder is done.
    fn lease_current(&self, account: &str) -> Option<Lease> {
        let procs = self.procs();
        let sandbox = procs.get(account).filter(|s| s.is_alive())?.clone();
        sandbox.touch();
        Some(Lease::new(sandbox))
    }

    async fn spawn(self: &Arc<Self>, account: &str) -> Result<Arc<Sandbox>, Fault> {
        let start_failed = |what: &str| {
            self.incident("sandbox_start_failed", account, &[("message", what)]);
            fault(Kind::Infrastructure, "sandbox_start_failed")
        };
        let serial = self.serial.fetch_add(1, Ordering::Relaxed);
        let path = self
            .config
            .run_dir
            .join(format!("sbx-{}-{serial}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).map_err(|e| start_failed(&e.to_string()))?;
        // The sandbox may run as another user (its account's): it needs to
        // connect. Only the process we start is accepted (peer pid below).
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666));
        }
        let mut command = tokio::process::Command::new(&self.config.command);
        command
            .args(&self.config.args)
            .env_clear()
            .envs(self.config.env.iter().cloned())
            .env(env::SOCKET, &path)
            .env(env::ACCOUNT, account)
            .env(env::PARALLEL, self.config.parallel.to_string())
            .env(env::RSS_BYTES, self.config.rss_bytes.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let placement = match &self.config.accounts {
            Some(accounts) => match accounts.prepare(account, &mut command) {
                Ok(placement) => Some(placement),
                Err(e) => {
                    let _ = std::fs::remove_file(&path);
                    return Err(start_failed(&e));
                }
            },
            None => None,
        };
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => {
                let _ = std::fs::remove_file(&path);
                return Err(start_failed(&e.to_string()));
            }
        };
        // The pid is the one we started, whatever the frame says.
        let Some(pid) = child.id() else {
            discard(child, placement);
            return Err(start_failed("exited at once"));
        };
        let timeout = Duration::from_millis(self.config.start_timeout_ms);
        let handshake = tokio::time::timeout(timeout, async {
            let stream = tokio::select! {
                accepted = accept_from(&listener, pid) => accepted?,
                status = child.wait() => return Err(format!("exited before connecting: {status:?}")),
            };
            let (mut reader, writer) = stream.into_split();
            match read_frame(&mut reader).await {
                Ok(FromSandbox::Ready { isolation, .. }) => Ok((reader, writer, isolation)),
                Ok(_) => Err("expected Ready".to_string()),
                Err(e) => Err(format!("expected Ready: {e}")),
            }
        })
        .await
        .unwrap_or_else(|_| Err("no Ready before the start timeout".to_string()));
        let _ = std::fs::remove_file(&path);
        drop(listener);
        let (mut reader, writer, isolation) = match handshake {
            Ok(handshake) => handshake,
            Err(e) => {
                discard(child, placement);
                return Err(start_failed(&e));
            }
        };
        let checked = match isolation.strict() {
            Err(missing) if !self.config.allow_weak_isolation => {
                Err(format!("weak isolation: {missing}"))
            }
            Err(missing) => {
                log_event(
                    "sandbox_weak_isolation",
                    &[
                        ("account", account),
                        (
                            "message",
                            &format!(
                                "FUNRUN_ALLOW_WEAK_ISOLATION=1: accepted a sandbox without {missing} (development only)"
                            ),
                        ),
                    ],
                );
                Ok(())
            }
            Ok(()) => Ok(()),
        }
        .and_then(|()| match &placement {
            Some(placement) => placement.check(&isolation),
            None => Ok(()),
        });
        if let Err(e) = checked {
            self.incident(
                "sandbox_isolation_refused",
                account,
                &[
                    ("message", &e),
                    (
                        "report",
                        &serde_json::to_string(&isolation).unwrap_or_default(),
                    ),
                ],
            );
            discard(child, placement);
            return Err(fault(Kind::Infrastructure, "sandbox_isolation"));
        }
        self.spawned.fetch_add(1, Ordering::Relaxed);
        let (kill_tx, mut kill_rx) = mpsc::channel(1);
        let (frames_tx, frames_rx) = mpsc::channel::<Vec<u8>>(WRITE_QUEUE);
        let sandbox = Arc::new(Sandbox {
            account: account.to_string(),
            pid,
            serial,
            started_at: crate::model::now_ms(),
            writer: frames_tx,
            shared: Mutex::new(Shared {
                busy_since: None,
                routes: HashMap::new(),
                leases: 0,
                loads: HashMap::new(),
                last_used: Instant::now(),
                dead: None,
                kill_reason: None,
                draining: None,
            }),
            kill: kill_tx,
            stalls: Arc::default(),
        });
        // Writer: whole frames, in order; a failed write kills the process.
        let writing = Arc::downgrade(&sandbox);
        tokio::spawn(write_frames(writer, frames_rx, writing));
        // Reader: dispatches frames until the socket closes.
        let reading = sandbox.clone();
        tokio::spawn(async move {
            while let Ok(message) = read_frame(&mut reader).await {
                reading.dispatch(message).await;
            }
            reading.kill(fault(Kind::Infrastructure, "sandbox_crashed"));
        });
        // Supervisor: owns the child; kills it on request; reports its death.
        let supervised = sandbox.clone();
        let pool = Arc::downgrade(self);
        tokio::spawn(async move {
            let status = tokio::select! {
                status = child.wait() => status.ok(),
                _ = kill_rx.recv() => {
                    // Fails with EPERM when the sandbox runs as another uid
                    // and the orchestrator lacks CAP_KILL (main checks it).
                    if let Err(error) = child.start_kill()
                        && let Some(pool) = pool.upgrade()
                    {
                        pool.incident(
                            "sandbox_kill_failed",
                            &supervised.account,
                            &[("message", &error.to_string())],
                        );
                    }
                    child.wait().await.ok()
                }
            };
            // "exit status: 134", "signal: 9 (SIGKILL)" (logs and admin page).
            let detail = status.map_or_else(|| "unknown".to_string(), |s| s.to_string());
            // The kernel's verdict wins over the end of stream the reader
            // may have reported first (`sandbox_crashed`).
            if placement.as_ref().is_some_and(|p| p.memory_exceeded()) {
                supervised.lock().kill_reason = Some(memory_limit());
            }
            let killed = supervised.lock().kill_reason.clone();
            supervised.died(fault(Kind::Infrastructure, "sandbox_crashed"));
            // Reaped: its uid and cgroup may serve another account now.
            drop(placement);
            let clean = status.is_some_and(|s| s.success());
            // A stop we asked for (idle, eviction, shutdown) is no incident.
            // The reader may have named a clean exit `sandbox_crashed` first
            // (end of stream): the exit status decides.
            let incident = match killed.as_ref().map(|k| k.code()) {
                Some("process_memory_limit") => Some("sandbox_memory_limit"),
                _ if clean => None,
                Some("sandbox_stopped") => None,
                Some("sandbox_crashed") | None => Some("sandbox_crashed"),
                Some(_) => Some("sandbox_killed"),
            };
            match (incident, pool.upgrade()) {
                (Some(event), Some(pool)) => {
                    let code = killed.as_ref().map_or("sandbox_crashed", |k| k.code());
                    pool.incident(
                        event,
                        &supervised.account,
                        &[("code", code), ("status", &detail)],
                    );
                }
                _ => log_event(
                    "sandbox_exited",
                    &[("account", &supervised.account), ("status", &detail)],
                ),
            }
            if let Some(pool) = pool.upgrade() {
                let mut procs = pool.procs();
                if procs
                    .get(&supervised.account)
                    .is_some_and(|s| s.serial == supervised.serial)
                {
                    procs.remove(&supervised.account);
                }
            }
        });
        // Resident memory watchdog, kept with a cgroup `memory.max` too (the
        // only cap without one; with one the kernel usually acts first, and
        // the supervisor names that kill from `memory.events`).
        let watched = Arc::downgrade(&sandbox);
        let limit = self.config.rss_bytes;
        let every = Duration::from_millis(self.config.rss_sample_ms.max(10));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(sandbox) = watched.upgrade() else {
                    break;
                };
                if !sandbox.is_alive() {
                    break;
                }
                if limit > 0 && rss_bytes(sandbox.pid) > limit {
                    // Every execution of the process fails and is retried:
                    // the one that used the memory cannot be told apart.
                    sandbox.kill(memory_limit());
                    break;
                }
            }
        });
        Ok(sandbox)
    }

    /// Stops processes idle for longer than the configured delay.
    pub async fn reap_idle(&self) {
        let idle_for = Duration::from_millis(self.config.idle_ms);
        let stale: Vec<Arc<Sandbox>> = {
            let mut procs = self.procs();
            let stale: Vec<String> = procs
                .iter()
                .filter(|(_, s)| {
                    let shared = s.lock();
                    shared.routes.is_empty()
                        && shared.leases == 0
                        && shared.last_used.elapsed() >= idle_for
                })
                .map(|(account, _)| account.clone())
                .collect();
            stale.iter().filter_map(|a| procs.remove(a)).collect()
        };
        for sandbox in stale {
            sandbox.shutdown().await;
        }
    }

    /// Stops every process (service shutdown).
    pub async fn shutdown_all(&self) {
        let all: Vec<Arc<Sandbox>> = self.procs().drain().map(|(_, s)| s).collect();
        for sandbox in all {
            sandbox.shutdown().await;
        }
    }

    pub fn process_count(&self) -> usize {
        self.procs().values().filter(|s| s.is_alive()).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_borrowed_run_frame_is_the_run_message() {
        let run = RunRequest {
            execution: funrun_proto::ipc::ExecutionMeta {
                id: "e".into(),
                workflow: "w".into(),
                program: "p".into(),
                version: "v".into(),
                attempt: 2,
            },
            code_hash: "v".into(),
            function: "f".into(),
            args: serde_json::json!({"events": [1, "two", {"x": null}]}),
            limits: funrun_proto::limits::ExecLimits::default(),
        };
        assert_eq!(
            serde_json::to_vec(&RunFrame::Run(&run)).unwrap(),
            serde_json::to_vec(&ToSandbox::Run(Box::new(run.clone()))).unwrap()
        );
    }

    fn sandbox() -> (Arc<Sandbox>, mpsc::Receiver<Vec<u8>>, mpsc::Receiver<()>) {
        sandbox_of("alice")
    }

    fn sandbox_of(account: &str) -> (Arc<Sandbox>, mpsc::Receiver<Vec<u8>>, mpsc::Receiver<()>) {
        let (writer, frames) = mpsc::channel(WRITE_QUEUE);
        let (kill, killed) = mpsc::channel(1);
        let sandbox = Arc::new(Sandbox {
            account: account.into(),
            pid: 0,
            serial: 0,
            started_at: 0,
            writer,
            shared: Mutex::new(Shared {
                busy_since: None,
                routes: HashMap::new(),
                leases: 0,
                loads: HashMap::new(),
                last_used: Instant::now(),
                dead: None,
                kill_reason: None,
                draining: None,
            }),
            kill,
            stalls: Arc::default(),
        });
        (sandbox, frames, killed)
    }

    fn op(exec: &str, call: CallId) -> FromSandbox {
        FromSandbox::Op {
            exec: exec.into(),
            call,
            op: HostOp::StateGet { key: "k".into() },
        }
    }

    #[tokio::test]
    async fn a_sandbox_that_stops_reading_is_killed_instead_of_queueing_forever() {
        let (sandbox, _frames, mut killed) = sandbox();
        for _ in 0..WRITE_QUEUE {
            sandbox.cancel("x").await;
        }
        assert!(killed.try_recv().is_err(), "within the queue");
        let refused = sandbox.send(&ToSandbox::Shutdown).await.unwrap_err();
        assert_eq!(refused.0.code, "sandbox_unresponsive");
        assert!(killed.try_recv().is_ok());
    }

    /// A process busy since `busy_ago` running one execution that ends in
    /// `left` (`None`: only a lease).
    fn busy(account: &str, busy_ago: Duration, left: Option<Duration>) -> Arc<Sandbox> {
        let (sandbox, _frames, _killed) = sandbox_of(account);
        {
            let mut shared = sandbox.lock();
            shared.busy_since = Some(Instant::now() - busy_ago);
            shared.leases = 1;
            if let Some(left) = left {
                let (tx, _rx) = mpsc::channel(1);
                shared.routes.insert(
                    "x".into(),
                    Route {
                        events: tx,
                        attempt: 1,
                        read_wait: Arc::default(),
                        own_stall_ns: Arc::default(),
                        ends: Instant::now() + left,
                        read_wait_cap: 0,
                    },
                );
            }
        }
        sandbox
    }

    fn pool(max_processes: usize, procs: &[Arc<Sandbox>]) -> Arc<Pool> {
        let pool = Pool::new(PoolConfig {
            command: PathBuf::from("/nonexistent"),
            args: Vec::new(),
            run_dir: std::env::temp_dir().join("funrun-pool-unit"),
            env: Vec::new(),
            max_processes,
            parallel: 4,
            rss_bytes: 1 << 30,
            idle_ms: 60_000,
            hold_ms: 100,
            start_timeout_ms: 1_000,
            rss_sample_ms: 50,
            allow_weak_isolation: true,
            accounts: None,
        });
        for s in procs {
            pool.procs().insert(s.account.clone(), s.clone());
        }
        pool
    }

    fn drain_for(sandbox: &Sandbox) -> Option<String> {
        sandbox
            .lock()
            .draining
            .as_ref()
            .map(|d| d.for_account.clone())
    }

    #[test]
    fn the_process_drained_is_the_one_whose_executions_end_soonest() {
        let s = Duration::from_secs;
        let longest = busy("alice", s(60), Some(s(50)));
        let soonest = busy("carol", s(5), Some(s(3)));
        let lease_only = busy("dave", s(90), None);
        let recent = busy("erin", Duration::ZERO, Some(Duration::from_millis(1)));
        let all = [
            longest.clone(),
            soonest.clone(),
            lease_only.clone(),
            recent.clone(),
        ];
        let pool = pool(4, &all);
        assert!(!pool.can_host("bob", false));
        // Not the one busy the longest, nor one busy for less than hold_ms.
        assert_eq!(drain_for(&soonest).as_deref(), Some("bob"));
        for other in [&longest, &lease_only, &recent] {
            assert_eq!(drain_for(other), None, "{}", other.account);
        }
        // One at a time: another account waiting comes next.
        assert!(!pool.can_host("frank", false));
        assert!(all.iter().filter(|p| drain_for(p).is_some()).count() == 1);
        // No new execution of Carol's, but the jobs one of hers waits for.
        assert!(!pool.can_host("carol", false));
        assert!(pool.can_host("carol", true));
        // Only while an execution running when the drain began still runs
        // within its limit: one started since does not count.
        let (tx, _rx) = mpsc::channel(1);
        let started_since = Route {
            events: tx,
            attempt: 1,
            read_wait: Arc::default(),
            own_stall_ns: Arc::default(),
            ends: Instant::now() + s(60),
            read_wait_cap: 0,
        };
        {
            let mut shared = soonest.lock();
            shared.routes.remove("x");
            shared.routes.insert("y".into(), started_since);
        }
        assert!(!pool.can_host("carol", true));
        // The same one past its limit (read waits given back included,
        // capped) does not either.
        let (tx, _rx) = mpsc::channel(1);
        soonest.lock().routes.insert(
            "x".into(),
            Route {
                events: tx,
                attempt: 1,
                read_wait: Arc::new(AtomicU64::new(60_000)),
                own_stall_ns: Arc::default(),
                ends: Instant::now() - s(2),
                read_wait_cap: 1_000,
            },
        );
        assert!(!pool.can_host("carol", true));
        soonest.lock().routes.get_mut("x").unwrap().read_wait_cap = 5_000;
        assert!(pool.can_host("carol", true));
        // Nor another attempt of it.
        soonest.lock().routes.get_mut("x").unwrap().attempt = 2;
        assert!(!pool.can_host("carol", true));
    }

    #[tokio::test]
    async fn a_drain_asked_by_a_refused_get_is_not_called_off_at_the_next_round() {
        let alice = busy(
            "alice",
            Duration::from_secs(60),
            Some(Duration::from_secs(5)),
        );
        let pool = pool(1, std::slice::from_ref(&alice));
        let refused = pool.get("bob").await.err().unwrap();
        assert_eq!(refused.0.code, "sandbox_capacity");
        assert_eq!(drain_for(&alice).as_deref(), Some("bob"));
        pool.settle_drains(std::iter::empty());
        assert_eq!(drain_for(&alice).as_deref(), Some("bob"));
    }

    #[test]
    fn an_idle_process_drained_for_an_account_is_kept_for_it() {
        let s = Duration::from_secs;
        let alice = busy("alice", s(60), Some(s(5)));
        let pool = pool(1, std::slice::from_ref(&alice));
        assert!(!pool.can_host("bob", false));
        assert_eq!(drain_for(&alice).as_deref(), Some("bob"));
        {
            let mut shared = alice.lock();
            shared.routes.clear();
            shared.leases = 0;
            shared.busy_since = None;
            shared.last_used = Instant::now();
        }
        // Idle now: Bob's, not Carol's (she asks after him).
        assert!(!pool.can_host("carol", false));
        assert!(pool.can_host("bob", false));
        // Nobody took it in time: free for anyone again.
        alice.lock().last_used = Instant::now() - DRAIN_UNCLAIMED;
        assert!(pool.can_host("carol", false));
    }

    #[test]
    fn a_drain_is_called_off_once_its_account_stops_asking_or_got_a_place() {
        let s = Duration::from_secs;
        let alice = busy("alice", s(60), Some(s(50)));
        let carol = busy("carol", s(60), Some(s(55)));
        let pool = pool(3, &[alice.clone(), carol.clone()]);
        // A third place is free: Bob takes it, nothing drains.
        assert!(pool.can_host("bob", false));
        let bob = busy("bob", s(60), Some(s(60)));
        pool.procs().insert("bob".into(), bob.clone());
        assert!(!pool.can_host("frank", false));
        assert_eq!(drain_for(&alice).as_deref(), Some("frank"));
        // Frank still has work due: the drain stays.
        pool.settle_drains(["frank"]);
        assert_eq!(drain_for(&alice).as_deref(), Some("frank"));
        // Frank got a place (Bob's, say): called off.
        let moved = pool.procs().remove("bob").unwrap();
        pool.procs().insert("frank".into(), moved);
        pool.settle_drains(["frank"]);
        assert_eq!(drain_for(&alice), None);
        // Erin asks, then has nothing due any more: called off once stale.
        pool.procs().remove("frank");
        pool.procs().insert("bob".into(), bob);
        assert!(!pool.can_host("erin", false));
        assert_eq!(drain_for(&alice).as_deref(), Some("erin"));
        let stale = Instant::now() - DRAIN_STALE;
        let round = pool.wanted().round;
        pool.wanted().accounts.insert("erin".into(), (stale, round));
        // Old, but no round has passed (a check outside the rounds, or one
        // slow round): the drain stays.
        assert!(!pool.can_host("frank", false));
        pool.settle_drains(std::iter::empty());
        assert_eq!(drain_for(&alice).as_deref(), Some("erin"));
        pool.settle_drains(std::iter::empty());
        assert_eq!(drain_for(&alice), None);
        // Then another account waiting can have a drain at once.
        assert!(!pool.can_host("gina", false));
        assert_eq!(drain_for(&alice).as_deref(), Some("gina"));
    }

    #[tokio::test]
    async fn a_flood_of_ops_waits_for_the_execution_instead_of_piling_up() {
        let (sandbox, _frames, _killed) = sandbox();
        let (tx, mut rx) = mpsc::channel(EXEC_EVENTS);
        sandbox.lock().routes.insert(
            "x".into(),
            Route {
                events: tx,
                attempt: 1,
                read_wait: Arc::default(),
                own_stall_ns: Arc::default(),
                ends: Instant::now(),
                read_wait_cap: 0,
            },
        );
        for call in 0..EXEC_EVENTS as u64 {
            sandbox.dispatch(op("x", call)).await;
        }
        // The reader is held back (and the socket with it) until one is taken.
        let reader = sandbox.clone();
        let mut held = tokio::spawn(async move { reader.dispatch(op("x", 99)).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut held)
                .await
                .is_err()
        );
        assert!(matches!(
            rx.recv().await,
            Some(ExecEvent::Op { call: 0, .. })
        ));
        held.await.unwrap();
        // An execution that is gone releases the reader at once.
        drop(rx);
        sandbox.dispatch(op("x", 100)).await;
    }

    fn read_wait(exec: &str, attempt: Option<u32>, wait_ms: u64) -> FromSandbox {
        FromSandbox::ReadWait {
            exec: exec.into(),
            attempt,
            wait_ms,
        }
    }

    fn started(
        sandbox: &Sandbox,
        exec: &str,
        attempt: u32,
    ) -> (mpsc::Receiver<ExecEvent>, ReadWait) {
        let (tx, rx) = mpsc::channel(EXEC_EVENTS);
        let reported_ms = Arc::new(AtomicU64::new(0));
        let own_ns = Arc::new(AtomicU64::new(0));
        sandbox.lock().routes.insert(
            exec.into(),
            Route {
                events: tx,
                attempt,
                read_wait: reported_ms.clone(),
                own_stall_ns: own_ns.clone(),
                ends: Instant::now(),
                read_wait_cap: 0,
            },
        );
        let wait = ReadWait {
            exec: exec.into(),
            own_ns,
            reported_ms,
            stalls: sandbox.stalls.clone(),
            stalled_at_start: sandbox.stalls.total(),
        };
        (rx, wait)
    }

    #[tokio::test]
    async fn the_time_the_reader_is_held_up_is_given_back_to_every_execution() {
        let (sandbox, _frames, _killed) = sandbox();
        let (mut flood, flooder) = started(&sandbox, "a", 1);
        let (_events, wait) = started(&sandbox, "b", 1);
        sandbox.dispatch(read_wait("b", Some(1), 200)).await;
        assert_eq!(wait.get(), Duration::from_millis(200));
        for call in 0..EXEC_EVENTS as u64 {
            sandbox.dispatch(op("a", call)).await;
        }
        // "a" is full: the reader waits (and b's next ReadWait with it).
        let reader = sandbox.clone();
        let held = tokio::spawn(async move { reader.dispatch(op("a", 99)).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(flooder.get(), Duration::ZERO);
        let during = wait.get();
        assert!(during >= Duration::from_millis(480), "{during:?}");
        assert!(flood.recv().await.is_some());
        held.await.unwrap();
        let after = wait.get();
        assert!(
            after >= during && after < Duration::from_millis(1_500),
            "{after:?}"
        );
        // The execution that held the reader up gets none of it.
        assert_eq!(flooder.get(), Duration::ZERO);
        // Over, it stops growing.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(wait.get(), after);
        // An execution started after the stall gets none of it.
        let (_late, late) = started(&sandbox, "c", 1);
        assert_eq!(late.get(), Duration::ZERO);
    }

    #[tokio::test]
    async fn a_read_wait_of_another_attempt_is_ignored() {
        let (sandbox, _frames, _killed) = sandbox();
        let (_events, wait) = started(&sandbox, "x", 2);
        sandbox.dispatch(read_wait("x", Some(1), 5_000)).await;
        assert_eq!(wait.get(), Duration::ZERO);
        sandbox.dispatch(read_wait("x", Some(2), 400)).await;
        // From an older sandbox (no attempt): applied.
        sandbox.dispatch(read_wait("x", None, 600)).await;
        assert_eq!(wait.get(), Duration::from_millis(600));
        sandbox.dispatch(read_wait("x", Some(2), 500)).await;
        assert_eq!(wait.get(), Duration::from_millis(600), "the largest");
    }
}
