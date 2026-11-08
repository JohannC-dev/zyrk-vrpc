//! The account sandbox pool: one `funrun-sandbox` process per account, kept
//! alive between executions, spoken to over a Unix socket with
//! `funrun_proto::ipc` frames (`u32` LE length + JSON).
//!
//! Spawn convention (not in `funrun-proto`, see the report): the orchestrator
//! binds a socket, starts the binary with `FUNRUN_SOCKET=<path>` (plus
//! `FUNRUN_ACCOUNT`, `FUNRUN_PARALLEL`, `FUNRUN_RSS_BYTES` and the configured
//! environment, e.g. `FUNRUN_THP2_DIR`), accepts one connection and expects
//! `Ready { pid }` first. A process that crashes is replaced on the next
//! execution; one that does not answer is killed; one that goes over its
//! resident-memory limit is killed.
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use funrun_proto::ipc::{
    CallId, ExecId, FailureKind, FromSandbox, HostOp, OpError, Outcome, RunRequest, ToSandbox,
    Usage,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot};

use crate::error::{Fault, Kind, fault, fault_msg, log_event};

/// Largest frame accepted either way (migrations carry up to 32 MiB of state).
pub const MAX_FRAME_BYTES: usize = 128 * 1024 * 1024;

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
    pub start_timeout_ms: u64,
    pub rss_sample_ms: u64,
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
}

/// A failure reported by the sandbox, in the orchestrator's kinds.
pub fn failure_fault(failure: &funrun_proto::ipc::Failure) -> Fault {
    let kind = match failure.kind {
        FailureKind::User => Kind::Program,
        FailureKind::Limit => Kind::Limit,
        FailureKind::Infrastructure => Kind::Infrastructure,
    };
    fault_msg(kind, &failure.code, &failure.message)
}

enum LoadState {
    Loaded,
    Pending(Vec<oneshot::Sender<Result<(), Fault>>>),
}

struct Shared {
    routes: HashMap<ExecId, mpsc::UnboundedSender<ExecEvent>>,
    /// Holders of a [`Lease`]: a process handed out is never evicted.
    leases: usize,
    loads: HashMap<String, LoadState>,
    last_used: Instant,
    /// Set once: why the process is gone (or going).
    dead: Option<Fault>,
    /// Why we killed it, reported to executions instead of a plain crash.
    kill_reason: Option<Fault>,
}

/// One live account sandbox process.
pub struct Sandbox {
    pub account: String,
    pub pid: u32,
    serial: u64,
    /// Frames go through one writer task, so a cancelled caller can never
    /// leave half a frame on the socket.
    writer: mpsc::UnboundedSender<Vec<u8>>,
    shared: Mutex<Shared>,
    kill: mpsc::UnboundedSender<()>,
}

impl Sandbox {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn is_alive(&self) -> bool {
        self.lock().dead.is_none()
    }

    /// Executions currently routed to this process.
    pub fn active(&self) -> usize {
        let shared = self.lock();
        shared.routes.len() + shared.leases
    }

    fn touch(&self) {
        self.lock().last_used = Instant::now();
    }

    async fn send(&self, message: &ToSandbox) -> Result<(), Fault> {
        let bytes = serde_json::to_vec(message)
            .map_err(|_| fault(Kind::Infrastructure, "invalid_sandbox_message"))?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err(fault(Kind::Limit, "sandbox_frame_too_large"));
        }
        let mut frame = Vec::with_capacity(bytes.len() + 4);
        frame.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(&bytes);
        self.writer
            .send(frame)
            .map_err(|_| fault(Kind::Infrastructure, "sandbox_crashed"))
    }

    /// Compiles a bundle once per process; later calls return at once.
    pub async fn load(&self, code_hash: &str, code: &str) -> Result<(), Fault> {
        let (receiver, first) = {
            let mut shared = self.lock();
            if let Some(reason) = &shared.dead {
                return Err(reason.clone());
            }
            let (tx, rx) = oneshot::channel();
            match shared.loads.get_mut(code_hash) {
                Some(LoadState::Loaded) => return Ok(()),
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
    pub async fn start(
        &self,
        run: RunRequest,
    ) -> Result<mpsc::UnboundedReceiver<ExecEvent>, Fault> {
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut shared = self.lock();
            if let Some(reason) = &shared.dead {
                return Err(reason.clone());
            }
            shared.routes.insert(run.execution.id.clone(), tx);
            shared.last_used = Instant::now();
        }
        let exec = run.execution.id.clone();
        if let Err(error) = self.send(&ToSandbox::Run(run)).await {
            self.finish(&exec);
            return Err(error);
        }
        Ok(rx)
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
        let _ = self.kill.send(());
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
                    .map(|tx| (tx, reason.clone()))
                    .collect::<Vec<_>>(),
                std::mem::take(&mut shared.loads)
                    .into_values()
                    .map(|state| (state, reason.clone()))
                    .collect::<Vec<_>>(),
            )
        };
        for (tx, reason) in routes {
            let _ = tx.send(ExecEvent::Lost(reason));
        }
        for (state, reason) in loads {
            if let LoadState::Pending(waiters) = state {
                for waiter in waiters {
                    let _ = waiter.send(Err(reason.clone()));
                }
            }
        }
    }

    fn dispatch(&self, message: FromSandbox) {
        match message {
            FromSandbox::Ready { .. } => {}
            FromSandbox::Loaded { code_hash, result } => {
                let mut shared = self.lock();
                let waiters = match shared.loads.remove(&code_hash) {
                    Some(LoadState::Pending(waiters)) => waiters,
                    Some(LoadState::Loaded) => {
                        shared.loads.insert(code_hash, LoadState::Loaded);
                        return;
                    }
                    None => return,
                };
                let result = result.map_err(|f| failure_fault(&f));
                if result.is_ok() {
                    shared.loads.insert(code_hash, LoadState::Loaded);
                }
                drop(shared);
                for waiter in waiters {
                    let _ = waiter.send(result.clone());
                }
            }
            FromSandbox::Op { exec, call, op } => {
                let route = self.lock().routes.get(&exec).cloned();
                if let Some(route) = route {
                    let _ = route.send(ExecEvent::Op { call, op });
                }
            }
            FromSandbox::Done {
                exec,
                outcome,
                usage,
            } => {
                let route = self.lock().routes.remove(&exec);
                if let Some(route) = route {
                    let _ = route.send(ExecEvent::Done { outcome, usage });
                }
            }
        }
    }
}

async fn write_frames(
    mut writer: OwnedWriteHalf,
    mut frames: mpsc::UnboundedReceiver<Vec<u8>>,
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
    let length = u32::from_le_bytes(length) as usize;
    if length > MAX_FRAME_BYTES {
        return Err(std::io::Error::other("frame too large"));
    }
    let mut bytes = vec![0u8; length];
    reader.read_exact(&mut bytes).await?;
    serde_json::from_slice(&bytes).map_err(std::io::Error::other)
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

/// A process handed out by [`Pool::get`]; it is not evicted or reaped while
/// the lease lives.
pub struct Lease {
    pub sandbox: Arc<Sandbox>,
}

impl Lease {
    fn new(sandbox: Arc<Sandbox>) -> Lease {
        sandbox.lock().leases += 1;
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
    }
}

pub struct Pool {
    config: PoolConfig,
    procs: Mutex<HashMap<String, Arc<Sandbox>>>,
    spawning: tokio::sync::Mutex<()>,
    serial: AtomicU64,
    /// Processes started since the pool was created (tests check restarts).
    pub spawned: AtomicU64,
}

impl Pool {
    pub fn new(config: PoolConfig) -> Arc<Pool> {
        let _ = std::fs::create_dir_all(&config.run_dir);
        Arc::new(Pool {
            config,
            procs: Mutex::new(HashMap::new()),
            spawning: tokio::sync::Mutex::new(()),
            serial: AtomicU64::new(0),
            spawned: AtomicU64::new(0),
        })
    }

    fn procs(&self) -> MutexGuard<'_, HashMap<String, Arc<Sandbox>>> {
        self.procs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The live process of an account, if any.
    pub fn current(&self, account: &str) -> Option<Arc<Sandbox>> {
        self.procs().get(account).filter(|s| s.is_alive()).cloned()
    }

    /// Whether an execution of `account` could get a process right now.
    pub fn can_host(&self, account: &str) -> bool {
        let procs = self.procs();
        procs.contains_key(account)
            || procs.len() < self.config.max_processes
            || procs.values().any(|s| s.active() == 0)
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
                let idle = procs
                    .values()
                    .filter(|s| s.active() == 0)
                    .min_by_key(|s| s.lock().last_used)
                    .cloned();
                match idle {
                    Some(idle) => {
                        procs.remove(&idle.account);
                        Some(idle)
                    }
                    None => return Err(fault(Kind::Infrastructure, "sandbox_capacity")),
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
            log_event(
                "sandbox_start_failed",
                &[("account", account), ("message", what)],
            );
            fault(Kind::Infrastructure, "sandbox_start_failed")
        };
        let serial = self.serial.fetch_add(1, Ordering::Relaxed);
        let path = self
            .config
            .run_dir
            .join(format!("sbx-{}-{serial}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).map_err(|e| start_failed(&e.to_string()))?;
        let mut command = tokio::process::Command::new(&self.config.command);
        command
            .args(&self.config.args)
            .env_clear()
            .envs(self.config.env.iter().cloned())
            .env("FUNRUN_SOCKET", &path)
            .env("FUNRUN_ACCOUNT", account)
            .env("FUNRUN_PARALLEL", self.config.parallel.to_string())
            .env("FUNRUN_RSS_BYTES", self.config.rss_bytes.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|e| {
            let _ = std::fs::remove_file(&path);
            start_failed(&e.to_string())
        })?;
        let timeout = Duration::from_millis(self.config.start_timeout_ms);
        let accepted = tokio::time::timeout(timeout, async {
            tokio::select! {
                accepted = listener.accept() => accepted.map(|(s, _)| s).map_err(|e| e.to_string()),
                status = child.wait() => Err(format!("exited before connecting: {status:?}")),
            }
        })
        .await;
        let _ = std::fs::remove_file(&path);
        let stream = match accepted {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => return Err(start_failed(&e)),
            Err(_) => return Err(start_failed("no connection before the start timeout")),
        };
        let (mut reader, writer) = stream.into_split();
        let pid = match tokio::time::timeout(timeout, read_frame(&mut reader)).await {
            Ok(Ok(FromSandbox::Ready { pid })) => pid,
            _ => return Err(start_failed("expected Ready")),
        };
        self.spawned.fetch_add(1, Ordering::Relaxed);
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel();
        let (frames_tx, frames_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let sandbox = Arc::new(Sandbox {
            account: account.to_string(),
            pid,
            serial,
            writer: frames_tx,
            shared: Mutex::new(Shared {
                routes: HashMap::new(),
                leases: 0,
                loads: HashMap::new(),
                last_used: Instant::now(),
                dead: None,
                kill_reason: None,
            }),
            kill: kill_tx,
        });
        // Writer: whole frames, in order; a failed write kills the process.
        let writing = Arc::downgrade(&sandbox);
        tokio::spawn(write_frames(writer, frames_rx, writing));
        // Reader: dispatches frames until the socket closes.
        let reading = sandbox.clone();
        tokio::spawn(async move {
            while let Ok(message) = read_frame(&mut reader).await {
                reading.dispatch(message);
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
                    let _ = child.start_kill();
                    child.wait().await.ok()
                }
            };
            let detail = format!("{status:?}");
            supervised.died(fault(Kind::Infrastructure, "sandbox_crashed"));
            if let Some(pool) = pool.upgrade() {
                let mut procs = pool.procs();
                if procs
                    .get(&supervised.account)
                    .is_some_and(|s| s.serial == supervised.serial)
                {
                    procs.remove(&supervised.account);
                }
            }
            log_event(
                "sandbox_exited",
                &[("account", &supervised.account), ("status", &detail)],
            );
        });
        // Resident memory watchdog.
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
                    sandbox.kill(fault_msg(
                        Kind::Infrastructure,
                        "process_memory_limit",
                        "The account sandbox exceeded its resident-memory limit",
                    ));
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
