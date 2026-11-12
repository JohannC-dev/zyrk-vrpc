//! Stops executions from outside their thread: CPU time of the worker thread,
//! wall time, cancellation and shutdown all end in `TerminateExecution`.
//!
//! The CPU time the worker thread spends inside `HistoryReader` calls is
//! accounted apart ([`ReadClock`]): guest CPU is the thread CPU minus read
//! time, and each has its own limit.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::headroom::{Headroom, Slot};
use crate::worker::WorkerMsg;

/// At most this much wall time is given back for forced GCs: under the
/// orchestrator's kill grace (`kill_grace_ms`, 2 s), with room for the
/// sandbox to stop the execution itself.
pub const MAX_SQUEEZE_EXTENSION: Duration = Duration::from_secs(1);

/// Why an execution was stopped from outside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    Cpu,
    /// CPU time spent serving history reads (`ExecLimits::read_ms`).
    ReadTime,
    Wall,
    Memory,
    /// The sandbox process was near its memory cap and this execution held
    /// the most (`crate::headroom`).
    SandboxMemory,
    Cancelled,
    Shutdown,
}

/// CPU clock of the calling thread, readable from any thread while the
/// calling thread is alive.
pub fn current_thread_clock() -> libc::clockid_t {
    let mut clock: libc::clockid_t = 0;
    // SAFETY: pthread_self is always valid for the calling thread.
    let rc = unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut clock) };
    if rc != 0 {
        return libc::CLOCK_THREAD_CPUTIME_ID;
    }
    clock
}

pub fn clock_ns(clock: libc::clockid_t) -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is a valid out pointer.
    unsafe { libc::clock_gettime(clock, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

/// CPU time of one worker thread spent inside history reads, shared by the
/// worker (which measures it) and the watchdog (which reads it).
pub struct ReadClock {
    clock: libc::clockid_t,
    /// Reads already finished.
    done_ns: AtomicU64,
    /// Thread clock at the start of the read in progress, 0 when none.
    started_ns: AtomicU64,
}

impl ReadClock {
    /// For reads made on the calling thread.
    pub fn new() -> Self {
        Self {
            clock: current_thread_clock(),
            done_ns: AtomicU64::new(0),
            started_ns: AtomicU64::new(0),
        }
    }

    /// Runs `read` (on the thread of [`Self::new`]) and accounts its CPU time.
    pub fn measure<T>(&self, read: impl FnOnce() -> T) -> T {
        let start = clock_ns(self.clock).max(1);
        self.started_ns.store(start, Ordering::SeqCst);
        let result = read();
        let spent = clock_ns(self.clock).saturating_sub(start);
        self.done_ns.fetch_add(spent, Ordering::SeqCst);
        self.started_ns.store(0, Ordering::SeqCst);
        result
    }

    /// Read time so far, the read in progress included.
    pub fn ns(&self) -> u64 {
        let started = self.started_ns.load(Ordering::SeqCst);
        let done = self.done_ns.load(Ordering::SeqCst);
        if started == 0 {
            return done;
        }
        // A read that ended between the two loads is counted in `done`.
        if self.started_ns.load(Ordering::SeqCst) != started {
            return self.done_ns.load(Ordering::SeqCst);
        }
        done + clock_ns(self.clock).saturating_sub(started)
    }
}

impl Default for ReadClock {
    fn default() -> Self {
        Self::new()
    }
}

/// One running execution, as seen by the watchdog.
pub struct Running {
    pub exec: String,
    clock: libc::clockid_t,
    cpu_start_ns: u64,
    cpu_limit_ns: u64,
    reads: Arc<ReadClock>,
    read_limit_ns: u64,
    deadline: Instant,
    isolate: v8::IsolateHandle,
    wake: Sender<WorkerMsg>,
    reason: OnceLock<StopReason>,
    /// Worker of an execution (not of a bundle load), for the headroom.
    squeeze: Option<Squeeze>,
    /// Upkeep CPU time of the worker when the execution started.
    upkeep_start_ns: u64,
    /// Wall time of the worker's squeezes when the execution started.
    squeeze_wall_start_ns: u64,
    /// Failure message set along with the stop reason.
    note: OnceLock<String>,
}

/// How the headroom reaches the isolate of a running execution.
pub struct Squeeze {
    pub slot: Arc<Slot>,
    /// Runs a pending squeeze on the isolate thread (`request_interrupt`).
    pub callback: unsafe extern "C" fn(v8::UnsafeRawIsolatePtr, *mut std::ffi::c_void),
    /// Its data: valid as long as the isolate (V8 drops pending interrupts
    /// with the isolate).
    pub data: usize,
}

impl Running {
    /// `reads` measures the reads of this execution, on the calling thread.
    pub fn new(
        exec: String,
        limits: Limits,
        reads: Arc<ReadClock>,
        isolate: v8::IsolateHandle,
        wake: Sender<WorkerMsg>,
    ) -> Self {
        let clock = current_thread_clock();
        Self {
            exec,
            clock,
            cpu_start_ns: clock_ns(clock),
            cpu_limit_ns: limits.cpu_ms.saturating_mul(1_000_000),
            reads,
            read_limit_ns: limits.read_ms.saturating_mul(1_000_000),
            deadline: Instant::now() + Duration::from_millis(limits.wall_ms),
            isolate,
            wake,
            reason: OnceLock::new(),
            squeeze: None,
            upkeep_start_ns: 0,
            squeeze_wall_start_ns: 0,
            note: OnceLock::new(),
        }
    }

    /// An execution on the worker of `squeeze.slot` (squeezed and possibly
    /// shed by the headroom). Call on the worker thread.
    pub fn with_squeeze(mut self, squeeze: Squeeze) -> Self {
        self.upkeep_start_ns = squeeze.slot.upkeep().ns();
        self.squeeze_wall_start_ns = squeeze.slot.squeeze_wall_ns();
        self.squeeze = Some(squeeze);
        self
    }

    pub fn slot_index(&self) -> Option<usize> {
        self.squeeze.as_ref().map(|s| s.slot.index)
    }

    /// Asks the isolate for a squeeze: through an interrupt while
    /// JavaScript runs, through a wake-up while it waits for an operation.
    pub fn request_squeeze(&self) {
        if let Some(squeeze) = &self.squeeze {
            self.isolate
                .request_interrupt(squeeze.callback, squeeze.data as *mut std::ffi::c_void);
            let _ = self.wake.send(WorkerMsg::Wake);
        }
    }

    /// CPU time of the worker spent in squeezes since the start.
    pub fn upkeep_ns(&self) -> u64 {
        self.squeeze.as_ref().map_or(0, |s| {
            s.slot.upkeep_ns().saturating_sub(self.upkeep_start_ns)
        })
    }

    pub fn set_note(&self, note: String) {
        let _ = self.note.set(note);
    }

    pub fn note(&self) -> Option<&str> {
        self.note.get().map(String::as_str)
    }

    /// First reason wins. Terminates JavaScript and wakes the worker if it
    /// is waiting for an operation.
    pub fn stop(&self, reason: StopReason) {
        if self.reason.set(reason).is_ok() {
            self.isolate.terminate_execution();
            let _ = self.wake.send(WorkerMsg::Wake);
        }
    }

    pub fn reason(&self) -> Option<StopReason> {
        self.reason.get().copied()
    }

    /// Thread CPU time since the start, reads included.
    pub fn cpu_ns(&self) -> u64 {
        clock_ns(self.clock).saturating_sub(self.cpu_start_ns)
    }

    /// CPU time spent in history reads since the start.
    pub fn read_ns(&self) -> u64 {
        self.reads.ns()
    }

    /// CPU time of guest code (and the runtime): thread CPU minus reads
    /// and squeezes.
    pub fn guest_cpu_ns(&self) -> u64 {
        // Read time first: a read ending in between only lowers guest CPU.
        let read = self.read_ns() + self.upkeep_ns();
        self.cpu_ns().saturating_sub(read)
    }

    /// Reads are over `read_ms`.
    pub fn read_over(&self) -> bool {
        self.read_ns() > self.read_limit_ns
    }

    /// The wall-clock deadline, pushed back by the time the worker spent
    /// in squeezes (forced GCs of the headroom) during the execution, at
    /// most [`MAX_SQUEEZE_EXTENSION`]: the orchestrator's own deadline is
    /// the wall limit plus its kill grace (2 s by default) and is not pushed
    /// back, so the sandbox must still end the execution itself before it.
    pub fn deadline(&self) -> Instant {
        let squeezed = self.squeeze.as_ref().map_or(0, |s| {
            s.slot
                .squeeze_wall_ns()
                .saturating_sub(self.squeeze_wall_start_ns)
        });
        self.deadline + Duration::from_nanos(squeezed).min(MAX_SQUEEZE_EXTENSION)
    }

    fn check(&self, now: Instant) {
        if self.reason.get().is_some() {
            return;
        }
        if self.guest_cpu_ns() > self.cpu_limit_ns {
            self.stop(StopReason::Cpu);
        } else if self.read_over() {
            self.stop(StopReason::ReadTime);
        } else if now >= self.deadline() {
            self.stop(StopReason::Wall);
        }
    }
}

/// The limits the watchdog enforces.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub cpu_ms: u64,
    pub read_ms: u64,
    pub wall_ms: u64,
}

#[derive(Default)]
struct Registry {
    running: Vec<Arc<Running>>,
    /// Stops asked for executions handed to a worker that has not
    /// registered them yet; applied at registration.
    early: Vec<(String, StopReason)>,
    /// Set by `stop_all`: every later registration stops at once.
    all: Option<StopReason>,
}

/// Registry of running executions, scanned every [`TICK`].
#[derive(Default)]
pub struct Watchdog {
    registry: Mutex<Registry>,
    headroom: Option<Arc<Headroom>>,
}

/// The headroom samples the process memory every this many ticks.
const MEMORY_TICKS: u32 = 5;

/// CPU limits overshoot by at most about one tick.
pub const TICK: Duration = Duration::from_millis(2);

impl Watchdog {
    pub fn start(headroom: Option<Arc<Headroom>>) -> Arc<Self> {
        let headroom = headroom.filter(|h| h.watching());
        let watchdog = Arc::new(Self {
            headroom,
            ..Self::default()
        });
        let weak = Arc::downgrade(&watchdog);
        std::thread::Builder::new()
            .name("watchdog".into())
            .spawn(move || {
                let mut ticks = 0u32;
                while let Some(watchdog) = weak.upgrade() {
                    ticks = ticks.wrapping_add(1);
                    watchdog.tick(ticks.is_multiple_of(MEMORY_TICKS));
                    drop(watchdog);
                    std::thread::sleep(TICK);
                }
            })
            .expect("spawn watchdog");
        watchdog
    }

    pub fn register(&self, running: Arc<Running>) {
        let mut registry = self.lock();
        if let Some(reason) = registry.all {
            running.stop(reason);
        }
        if let Some(at) = registry.early.iter().position(|(e, _)| *e == running.exec) {
            running.stop(registry.early.swap_remove(at).1);
        }
        registry.running.push(running);
    }

    /// After this returns, the watchdog never terminates this execution:
    /// the worker can safely cancel a pending termination.
    pub fn unregister(&self, running: &Arc<Running>) {
        self.lock().running.retain(|r| !Arc::ptr_eq(r, running));
    }

    /// Stops an execution that a worker runs or is about to run.
    pub fn stop(&self, exec: &str, reason: StopReason) {
        let mut registry = self.lock();
        match registry.running.iter().find(|r| r.exec == exec) {
            Some(r) => r.stop(reason),
            None => registry.early.push((exec.to_string(), reason)),
        }
    }

    /// The worker finished `exec` (possibly without registering it).
    pub fn forget(&self, exec: &str) {
        self.lock().early.retain(|(e, _)| e != exec);
    }

    pub fn stop_all(&self, reason: StopReason) {
        let mut registry = self.lock();
        registry.all = Some(reason);
        for r in &registry.running {
            r.stop(reason);
        }
    }

    fn tick(&self, memory: bool) {
        let now = Instant::now();
        let registry = self.lock();
        for r in &registry.running {
            r.check(now);
        }
        if memory && let Some(headroom) = &self.headroom {
            headroom.check(&registry.running);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }
}
