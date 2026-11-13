//! Stops executions from outside their thread: CPU time of the worker thread,
//! wall time, cancellation and shutdown all end in `TerminateExecution`.
//!
//! The CPU time the worker thread spends inside `HistoryReader` calls is
//! accounted apart ([`ReadClock`]): guest CPU is the thread CPU minus read
//! time, and each has its own limit.
//!
//! The wall time spent inside those calls (CPU and disk waits alike) does
//! not count in the wall limit either, up to `ExecLimits::read_wait_ms`: the
//! reporter thread ([`Watchdog::report_read_waits`]) tells the orchestrator
//! how long each execution has waited for reads, and only then the watchdog
//! pushes the wall deadline back by as much.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use funrun_proto::ipc::FromSandbox;

use crate::frame::Outbox;
use crate::headroom::{Headroom, Slot};
use crate::worker::WorkerMsg;

/// At most this much wall time is given back for forced GCs: under the
/// orchestrator's kill grace (`kill_grace_ms`, 2 s), with room for the
/// sandbox to stop the execution itself.
pub const MAX_SQUEEZE_EXTENSION: Duration = Duration::from_secs(1);

/// Read waits are reported to the orchestrator (and given back to the wall
/// limit) in steps of this much at least.
pub const READ_WAIT_STEP: Duration = Duration::from_millis(200);

/// How often the reporter thread looks at the read waits.
const REPORT_TICK: Duration = Duration::from_millis(50);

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

/// CPU and wall time of one worker thread spent inside history reads,
/// shared by the worker (which measures it) and the watchdog (which reads
/// it).
pub struct ReadClock {
    cpu: Elapsed,
    wall: Elapsed,
}

/// Time of finished spans plus the span in progress, on one clock, each
/// span counted up to `span_cap_ns`.
struct Elapsed {
    clock: libc::clockid_t,
    span_cap_ns: u64,
    /// Spans already finished.
    done_ns: AtomicU64,
    /// Clock at the start of the span in progress, 0 when none.
    started_ns: AtomicU64,
    /// The span in progress is counted whole (not up to `span_cap_ns`).
    whole: std::sync::atomic::AtomicBool,
}

impl Elapsed {
    fn new(clock: libc::clockid_t, span_cap_ns: u64) -> Self {
        Self {
            clock,
            span_cap_ns,
            done_ns: AtomicU64::new(0),
            started_ns: AtomicU64::new(0),
            whole: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn cap(&self) -> u64 {
        if self.whole.load(Ordering::SeqCst) {
            u64::MAX
        } else {
            self.span_cap_ns
        }
    }

    fn start(&self, whole: bool) -> u64 {
        let start = clock_ns(self.clock).max(1);
        self.whole.store(whole, Ordering::SeqCst);
        self.started_ns.store(start, Ordering::SeqCst);
        start
    }

    fn end(&self, start: u64) {
        let spent = clock_ns(self.clock).saturating_sub(start).min(self.cap());
        self.done_ns.fetch_add(spent, Ordering::SeqCst);
        self.started_ns.store(0, Ordering::SeqCst);
    }

    fn ns(&self) -> u64 {
        let started = self.started_ns.load(Ordering::SeqCst);
        let done = self.done_ns.load(Ordering::SeqCst);
        if started == 0 {
            return done;
        }
        // A span that ended between the two loads is counted in `done`.
        if self.started_ns.load(Ordering::SeqCst) != started {
            return self.done_ns.load(Ordering::SeqCst);
        }
        done + clock_ns(self.clock).saturating_sub(started).min(self.cap())
    }
}

impl ReadClock {
    /// For reads made on the calling thread.
    pub fn new() -> Self {
        Self::with_call_wall_cap(u64::MAX)
    }

    /// Wall time of one read counted up to `cap_ms` (`read_call_wait_ms`);
    /// CPU time is always counted whole.
    pub fn with_call_wall_cap(cap_ms: u64) -> Self {
        Self {
            cpu: Elapsed::new(current_thread_clock(), u64::MAX),
            wall: Elapsed::new(libc::CLOCK_MONOTONIC, cap_ms.saturating_mul(1_000_000)),
        }
    }

    /// Runs `read` (on the thread of [`Self::new`]) and accounts its CPU
    /// and wall time.
    pub fn measure<T>(&self, read: impl FnOnce() -> T) -> T {
        self.measure_span(false, read)
    }

    /// [`Self::measure`], its wall time counted whole, not up to
    /// `read_call_wait_ms`: a `ctx.compute` call and the wait for its turn
    /// (service time, bounded by the compute limits and `read_wait_ms`).
    pub fn measure_whole<T>(&self, read: impl FnOnce() -> T) -> T {
        self.measure_span(true, read)
    }

    fn measure_span<T>(&self, whole: bool, read: impl FnOnce() -> T) -> T {
        let wall = self.wall.start(whole);
        let cpu = self.cpu.start(whole);
        let result = read();
        self.cpu.end(cpu);
        self.wall.end(wall);
        result
    }

    /// CPU read time so far, the read in progress included.
    pub fn ns(&self) -> u64 {
        self.cpu.ns()
    }

    /// Wall time spent in reads so far (CPU, disk and read-queue waits),
    /// the read in progress included.
    pub fn wall_ns(&self) -> u64 {
        self.wall.ns()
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
    /// `ExecutionMeta::attempt`, sent with the read waits.
    attempt: Option<u32>,
    clock: libc::clockid_t,
    cpu_start_ns: u64,
    cpu_limit_ns: u64,
    reads: Arc<ReadClock>,
    read_limit_ns: u64,
    deadline: Instant,
    /// Most read wait given back to the wall limit (`read_wait_ms`).
    read_wait_limit_ns: u64,
    /// Read wait the orchestrator has been told about (at most
    /// `read_wait_limit_ns`): the wall deadline is pushed back by it.
    read_wait_sent_ns: AtomicU64,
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
            attempt: None,
            clock,
            cpu_start_ns: clock_ns(clock),
            cpu_limit_ns: limits.cpu_ms.saturating_mul(1_000_000),
            reads,
            read_limit_ns: limits.read_ms.saturating_mul(1_000_000),
            deadline: Instant::now() + Duration::from_millis(limits.wall_ms),
            read_wait_limit_ns: limits.read_wait_ms.saturating_mul(1_000_000),
            read_wait_sent_ns: AtomicU64::new(0),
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

    /// The attempt the read waits are reported for.
    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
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

    /// Wall time spent waiting for history reads since the start, at most
    /// `read_wait_ms`.
    pub fn read_wait_ns(&self) -> u64 {
        self.reads.wall_ns().min(self.read_wait_limit_ns)
    }

    /// Read wait that can still be given back to the wall limit.
    pub fn read_wait_left_ns(&self) -> u64 {
        self.read_wait_limit_ns.saturating_sub(self.reads.wall_ns())
    }

    /// The read wait the orchestrator knows about.
    pub fn read_wait_sent_ns(&self) -> u64 {
        self.read_wait_sent_ns.load(Ordering::SeqCst)
    }

    /// The wall-clock deadline, pushed back by:
    /// - the read wait sent to the orchestrator (which pushes its own
    ///   deadline back by as much), at most `read_wait_ms`;
    /// - the time the worker spent in squeezes (forced GCs of the headroom)
    ///   during the execution, at most [`MAX_SQUEEZE_EXTENSION`]: the
    ///   orchestrator's deadline is the wall limit plus the read wait plus
    ///   its kill grace (2 s by default) and does not know about squeezes,
    ///   so the sandbox must still end the execution itself before it.
    pub fn deadline(&self) -> Instant {
        let squeezed = self.squeeze.as_ref().map_or(0, |s| {
            s.slot
                .squeeze_wall_ns()
                .saturating_sub(self.squeeze_wall_start_ns)
        });
        self.deadline
            + Duration::from_nanos(self.read_wait_sent_ns())
            + Duration::from_nanos(squeezed).min(MAX_SQUEEZE_EXTENSION)
    }

    /// The read wait to send now, if it grew by a step since the last one
    /// (or reached `read_wait_ms`). `None` once the execution is stopping.
    fn read_wait_to_send(&self) -> Option<u64> {
        if self.reason.get().is_some() {
            return None;
        }
        let wait = self.read_wait_ns();
        let sent = self.read_wait_sent_ns();
        let step = READ_WAIT_STEP.as_nanos() as u64;
        (wait >= sent.saturating_add(step) || (wait == self.read_wait_limit_ns && wait > sent))
            .then_some(wait)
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
    /// Read wait given back to `wall_ms`, at most (`ExecLimits::read_wait_ms`).
    pub read_wait_ms: u64,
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

    /// Starts the thread that sends the read waits of the running
    /// executions to the orchestrator (`FromSandbox::ReadWait`), on its own
    /// thread: a write blocked on a full socket must not hold up the
    /// limits. While it is blocked, deadlines are not pushed back.
    pub fn report_read_waits(self: &Arc<Self>, out: Arc<Outbox>) -> std::io::Result<()> {
        let weak = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("read-waits".into())
            .spawn(move || {
                while let Some(watchdog) = weak.upgrade() {
                    let running = watchdog.lock().running.clone();
                    drop(watchdog);
                    for r in running {
                        if let Some(wait) = r.read_wait_to_send() {
                            out.send(&FromSandbox::ReadWait {
                                exec: r.exec.clone(),
                                attempt: r.attempt,
                                wait_ms: wait / 1_000_000,
                            });
                            // What was sent, in whole milliseconds: never
                            // more than the orchestrator knows.
                            r.read_wait_sent_ns
                                .store(wait / 1_000_000 * 1_000_000, Ordering::SeqCst);
                        }
                    }
                    std::thread::sleep(REPORT_TICK);
                }
            })?;
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::ReadClock;
    use std::time::Duration;

    /// A read counts its wall time up to `read_call_wait_ms`; a compute call
    /// (and the wait for its turn) counts it whole.
    #[test]
    fn compute_spans_count_their_wall_time_whole() {
        let c = ReadClock::with_call_wall_cap(20);
        c.measure(|| std::thread::sleep(Duration::from_millis(60)));
        let capped = c.wall_ns();
        assert!(capped <= 20_000_000, "{capped}");
        c.measure_whole(|| std::thread::sleep(Duration::from_millis(60)));
        let whole = c.wall_ns() - capped;
        assert!(whole >= 60_000_000, "{whole}");
        // The next read is capped again.
        let before = c.wall_ns();
        c.measure(|| std::thread::sleep(Duration::from_millis(60)));
        assert!(c.wall_ns() - before <= 20_000_000);
    }
}
