//! Stops executions from outside their thread: CPU time of the worker thread,
//! wall time, cancellation and shutdown all end in `TerminateExecution`.
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::worker::WorkerMsg;

/// Why an execution was stopped from outside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    Cpu,
    Wall,
    Memory,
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

/// One running execution, as seen by the watchdog.
pub struct Running {
    pub exec: String,
    clock: libc::clockid_t,
    cpu_start_ns: u64,
    cpu_limit_ns: u64,
    deadline: Instant,
    isolate: v8::IsolateHandle,
    wake: Sender<WorkerMsg>,
    reason: OnceLock<StopReason>,
}

impl Running {
    pub fn new(
        exec: String,
        cpu_limit_ms: u64,
        wall_limit_ms: u64,
        isolate: v8::IsolateHandle,
        wake: Sender<WorkerMsg>,
    ) -> Self {
        let clock = current_thread_clock();
        Self {
            exec,
            clock,
            cpu_start_ns: clock_ns(clock),
            cpu_limit_ns: cpu_limit_ms.saturating_mul(1_000_000),
            deadline: Instant::now() + Duration::from_millis(wall_limit_ms),
            isolate,
            wake,
            reason: OnceLock::new(),
        }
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

    pub fn cpu_ns(&self) -> u64 {
        clock_ns(self.clock).saturating_sub(self.cpu_start_ns)
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    fn check(&self, now: Instant) {
        if self.reason.get().is_some() {
            return;
        }
        if self.cpu_ns() > self.cpu_limit_ns {
            self.stop(StopReason::Cpu);
        } else if now >= self.deadline {
            self.stop(StopReason::Wall);
        }
    }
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
}

/// CPU limits overshoot by at most about one tick.
pub const TICK: Duration = Duration::from_millis(2);

impl Watchdog {
    pub fn start() -> Arc<Self> {
        let watchdog = Arc::new(Self::default());
        let weak = Arc::downgrade(&watchdog);
        std::thread::Builder::new()
            .name("watchdog".into())
            .spawn(move || {
                while let Some(watchdog) = weak.upgrade() {
                    watchdog.tick();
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

    fn tick(&self) {
        let now = Instant::now();
        for r in &self.lock().running {
            r.check(now);
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(|e| e.into_inner())
    }
}
