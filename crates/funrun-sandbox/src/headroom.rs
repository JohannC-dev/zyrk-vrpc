//! Memory headroom of an account sandbox.
//!
//! The process as a whole has a resident-memory cap (`FUNRUN_RSS_BYTES`,
//! `AccountLimits::sandbox_rss_bytes`): above it the orchestrator (or the
//! kernel, cgroup `memory.max`) kills the whole process and every execution
//! in it fails. Each worker owns one V8 isolate that keeps the pages it grew
//! to between executions, and 8 heap limits add up to the whole cap. Four
//! steps keep the process under it, all measured on the same number as the
//! orchestrator's watchdog (`VmRSS`):
//!
//! 0. **Recycle** (above [`MemoryConfig::recycle_percent`] of the cap, 50 %
//!    by default): an isolate that retains more than [`RECYCLE_RETAINED`]
//!    after its execution (heap in use, garbage included, plus array
//!    buffers), or that ran [`RECYCLE_RUNS`] executions above the
//!    threshold, is dropped after the result is sent and replaced at once by
//!    a new one, its bootstrap and bundle compiled from the code cache
//!    (`crate::worker`). A dropped isolate's pages go to the next one: the
//!    memory stays bounded by what running executions use instead of
//!    piling up (`docs/research/fresh-isolates.md`). Below the threshold
//!    nothing changes.
//! 1. **Cleanup** (above [`MemoryConfig::trim_percent`] of the cap): after an
//!    execution, its now idle isolate runs a full GC that gives its pages
//!    back to the OS (`low_memory_notification`). It runs after the result is
//!    sent and outside the execution's CPU time. A cleanup that frees little
//!    (the memory is elsewhere) backs off.
//! 2. **Squeeze** (5 points below the shed threshold): every isolate holding
//!    memory gets a critical memory-pressure GC, a running one through an
//!    interrupt or when it waits for an operation (its CPU time is excluded
//!    from the execution's and its wall time extends the execution's
//!    deadline), an idle one at once; at most once every 2 s each.
//! 3. **Shed** (above [`MemoryConfig::shed_percent`]): once the squeezes
//!    asked are over, the running execution whose isolate holds the most is
//!    stopped with `account_memory_limit` and its isolate cleaned up; the
//!    other executions go on. One at a time: the next is chosen once the
//!    memory of the previous one is back, and only if the process memory
//!    dropped by about what it held (otherwise the memory is elsewhere and
//!    shedding waits [`SHED_BACKOFF`]). Nothing is shed when the memory
//!    outside the isolates alone is over the threshold. The kill of the
//!    whole process by the orchestrator stays the last resort.
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use funrun_proto::ipc::env;

use crate::engine::BufferBudget;
use crate::watchdog::{ReadClock, Running, StopReason};
use crate::worker::WorkerMsg;

const MIB: u64 = 1 << 20;

/// `FUNRUN_SANDBOX_TRIM_PERCENT`: cleanup threshold, percent of the cap (0: off).
pub const TRIM_PERCENT_ENV: &str = "FUNRUN_SANDBOX_TRIM_PERCENT";
/// `FUNRUN_SANDBOX_SHED_PERCENT`: shed threshold, percent of the cap (0: off).
pub const SHED_PERCENT_ENV: &str = "FUNRUN_SANDBOX_SHED_PERCENT";
/// `FUNRUN_SANDBOX_RECYCLE_PERCENT`: recycle threshold, percent of the cap (0: off).
pub const RECYCLE_PERCENT_ENV: &str = "FUNRUN_SANDBOX_RECYCLE_PERCENT";

/// Above the recycle threshold, an isolate retaining more than this after
/// its execution is replaced (32 MiB: 8 busy slots 1.95 GB -> ~0.5 GB,
/// `docs/research/fresh-isolates.md`).
pub const RECYCLE_RETAINED: u64 = 32 * MIB;
/// Above the recycle threshold, an isolate is replaced after this many
/// executions there whatever it retains (garbage V8 keeps out of its
/// statistics).
pub const RECYCLE_RUNS: u32 = 20;

/// An isolate that grew or churned less than this since its last cleanup
/// is left alone.
const TRIM_MIN_GROWTH: u64 = 32 * MIB;
/// Same for a squeeze.
const SQUEEZE_MIN: u64 = 32 * MIB;
/// Smallest isolate worth stopping an execution for: below, the memory is
/// elsewhere and stopping it would not bring the process back under.
const SHED_MIN: u64 = 32 * MIB;
/// A squeeze per isolate at most this often.
const SQUEEZE_EVERY: Duration = Duration::from_secs(2);
/// A shed waits for the end of the squeezes asked, this long at most (a
/// worker inside a long history read takes its interrupt afterwards).
const SQUEEZE_WAIT: Duration = Duration::from_secs(1);
/// A stopped execution whose memory is not back after this no longer holds
/// the next shed (and the shed counts as one that did not help).
const SHED_WAIT: Duration = Duration::from_secs(2);
/// After a shed that did not lower the process memory by about what the
/// stopped execution held, no shed for this long: the memory is elsewhere,
/// stopping more executions would not help (the orchestrator's kill of the
/// whole process acts if it goes over the cap).
pub const SHED_BACKOFF: Duration = Duration::from_secs(30);
/// When the memory outside the isolates alone is over the shed threshold,
/// the check is skipped this long.
const HOPELESS_BACKOFF: Duration = Duration::from_secs(5);
/// A cleanup that freed less than this backs off.
const TRIM_FREED_ENOUGH: u64 = 16 * MIB;
/// Back-off of a cleanup that freed little.
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryConfig {
    /// Resident-memory cap of the process; 0: no cap known, nothing done.
    pub cap_bytes: u64,
    /// Cleanup between executions above this share of the cap (0: never).
    pub trim_percent: u8,
    /// Stop the largest execution above this share of the cap (0: never);
    /// squeezes start 5 points below.
    pub shed_percent: u8,
    /// Replace an isolate that retains much above this share of the cap
    /// (0: never).
    pub recycle_percent: u8,
}

impl MemoryConfig {
    pub const DEFAULT_TRIM_PERCENT: u8 = 75;
    pub const DEFAULT_SHED_PERCENT: u8 = 95;
    pub const DEFAULT_RECYCLE_PERCENT: u8 = 50;

    /// `FUNRUN_RSS_BYTES` (set by the orchestrator), [`TRIM_PERCENT_ENV`],
    /// [`SHED_PERCENT_ENV`], [`RECYCLE_PERCENT_ENV`].
    pub fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok();
        Self::parse(
            var(env::RSS_BYTES).as_deref(),
            var(TRIM_PERCENT_ENV).as_deref(),
            var(SHED_PERCENT_ENV).as_deref(),
            var(RECYCLE_PERCENT_ENV).as_deref(),
        )
    }

    /// Everything off (no cap known): the behaviour before the headroom.
    pub fn off() -> Self {
        Self {
            cap_bytes: 0,
            trim_percent: 0,
            shed_percent: 0,
            recycle_percent: 0,
        }
    }

    fn parse(
        cap: Option<&str>,
        trim: Option<&str>,
        shed: Option<&str>,
        recycle: Option<&str>,
    ) -> Self {
        let percent = |v: Option<&str>, default: u8| {
            v.and_then(|v| v.trim().parse::<u8>().ok())
                .map_or(default, |p| p.min(100))
        };
        Self {
            cap_bytes: cap.and_then(|v| v.trim().parse().ok()).unwrap_or(0),
            trim_percent: percent(trim, Self::DEFAULT_TRIM_PERCENT),
            shed_percent: percent(shed, Self::DEFAULT_SHED_PERCENT),
            recycle_percent: percent(recycle, Self::DEFAULT_RECYCLE_PERCENT),
        }
    }

    fn at(&self, percent: u8) -> u64 {
        if percent == 0 {
            0
        } else {
            (self.cap_bytes as u128 * percent as u128 / 100) as u64
        }
    }
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self::from_env()
    }
}

/// `/proc/self/statm`, opened once: Landlock refuses to open it later, so
/// the binary opens it before its isolation ([`open_probe`]).
static STATM: OnceLock<Option<File>> = OnceLock::new();

/// Opens the memory probe of this process (call it before Landlock).
pub fn open_probe() {
    STATM.get_or_init(|| File::open("/proc/self/statm").ok());
}

/// The descriptor of the probe, to keep open when the isolation closes
/// inherited ones.
pub fn probe_fd() -> Option<std::os::fd::RawFd> {
    use std::os::fd::AsRawFd;
    STATM.get()?.as_ref().map(|f| f.as_raw_fd())
}

/// Resident memory of this process (`VmRSS`, what the orchestrator's
/// watchdog measures), `None` when the probe could not be opened.
pub fn process_rss() -> Option<u64> {
    open_probe();
    let file = STATM.get()?.as_ref()?;
    let mut buf = [0u8; 128];
    let n = file.read_at(&mut buf, 0).ok()?;
    let pages: u64 = std::str::from_utf8(&buf[..n])
        .ok()?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()?;
    Some(pages * page_size())
}

fn page_size() -> u64 {
    static PAGE: OnceLock<u64> = OnceLock::new();
    // SAFETY: plain sysconf call.
    *PAGE.get_or_init(|| (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).max(4096) as u64)
}

/// [`Slot::squeeze`]: no squeeze asked or running.
const SQUEEZE_IDLE: u8 = 0;
/// Asked by the headroom, not started.
const SQUEEZE_ASKED: u8 = 1;
/// Taken by the worker, running.
const SQUEEZE_RUNNING: u8 = 2;

/// One worker and its isolate, as the headroom sees them.
pub struct Slot {
    pub index: usize,
    /// Committed heap high-water since the last cleanup plus array buffers:
    /// what the isolate holds at least. Written by the worker thread (heap
    /// callbacks), read by the watchdog.
    pub held: AtomicU64,
    /// Committed heap at the last heap observation: with the buffer budget
    /// read live, [`Self::held_now`] sees an execution that allocates big
    /// array buffers without a GC.
    pub heap_now: AtomicU64,
    /// Buffer budget of the current isolate.
    budget: Mutex<Option<Arc<BufferBudget>>>,
    /// [`Self::held`] right after the last cleanup or squeeze.
    pub base: AtomicU64,
    /// Bytes the isolate allocated since its last cleanup or squeeze. V8
    /// keeps the pages its GCs free (up to ~130 MiB per isolate measured,
    /// not in its heap statistics) until a memory-reducing GC: churn is the
    /// sign of them.
    pub churn: AtomicU64,
    /// Squeeze state ([`SQUEEZE_IDLE`], asked, running): back to idle only
    /// once the GC and the reset of the counters are over, so a shed is
    /// chosen on the memory after it.
    squeeze: AtomicU8,
    /// Wall time of the worker spent in squeezes during executions, in ns:
    /// it extends their deadline.
    squeeze_wall_ns: AtomicU64,
    /// When the last squeeze was asked (ms since [`Headroom::epoch`]).
    squeezed_at: AtomicU64,
    /// The execution of this worker was shed; cleared by the worker once
    /// its isolate is cleaned up.
    shed: AtomicBool,
    /// Wakes the worker when it is idle (or waits for an operation).
    wake: Sender<WorkerMsg>,
    /// CPU time of the worker thread spent in squeezes during executions
    /// (excluded from their `cpu_ms`); set by the worker thread.
    upkeep: OnceLock<Arc<ReadClock>>,
}

impl Slot {
    /// The CPU clock of squeezes, on the worker thread (first call there).
    pub fn upkeep(&self) -> &Arc<ReadClock> {
        self.upkeep.get_or_init(|| Arc::new(ReadClock::new()))
    }

    pub fn upkeep_ns(&self) -> u64 {
        self.upkeep.get().map_or(0, |c| c.ns())
    }

    /// Takes a pending squeeze request; the taker calls
    /// [`Self::squeeze_done`] once it is over.
    pub fn take_squeeze(&self) -> bool {
        self.squeeze
            .compare_exchange(
                SQUEEZE_ASKED,
                SQUEEZE_RUNNING,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
    }

    /// The squeeze taken is over (GC done, counters reset).
    pub fn squeeze_done(&self) {
        self.squeeze.store(SQUEEZE_IDLE, Ordering::SeqCst);
    }

    /// A squeeze is asked or running.
    pub fn squeeze_pending(&self) -> bool {
        self.squeeze.load(Ordering::SeqCst) != SQUEEZE_IDLE
    }

    /// Adds wall time spent in a squeeze during an execution.
    pub fn add_squeeze_wall(&self, spent: Duration) {
        self.squeeze_wall_ns
            .fetch_add(spent.as_nanos() as u64, Ordering::Relaxed);
    }

    pub fn squeeze_wall_ns(&self) -> u64 {
        self.squeeze_wall_ns.load(Ordering::Relaxed)
    }

    /// The buffer budget of the isolate now on this worker.
    pub fn set_budget(&self, budget: Option<Arc<BufferBudget>>) {
        *self.budget.lock().unwrap_or_else(|e| e.into_inner()) = budget;
    }

    /// What the isolate holds at least: [`Self::held`], or the last
    /// committed heap plus the array buffers now, whichever is larger.
    pub fn held_now(&self) -> u64 {
        let buffers = self
            .budget
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or(0, |b| b.used() as u64);
        self.held
            .load(Ordering::Relaxed)
            .max(self.heap_now.load(Ordering::Relaxed) + buffers)
    }

    pub fn take_shed(&self) -> bool {
        self.shed.swap(false, Ordering::SeqCst)
    }

    /// Memory the isolate may give back: growth or churn since the last
    /// cleanup or squeeze.
    pub fn reclaimable(&self) -> u64 {
        let grown = self
            .held_now()
            .saturating_sub(self.base.load(Ordering::Relaxed));
        grown.max(self.churn.load(Ordering::Relaxed))
    }

    /// After a cleanup or squeeze that left `committed` (heap and buffers),
    /// `heap` of it in the heap.
    pub fn reset(&self, committed: u64, heap: u64) {
        self.held.store(committed, Ordering::Relaxed);
        self.heap_now.store(heap, Ordering::Relaxed);
        self.base.store(committed, Ordering::Relaxed);
        self.churn.store(0, Ordering::Relaxed);
    }
}

/// The shed in progress, to judge whether it helped.
#[derive(Clone, Copy, Debug)]
struct Pending {
    index: usize,
    since: Instant,
    /// Process memory when it was chosen.
    rss_before: u64,
    /// What its isolate held.
    held: u64,
}

#[derive(Default)]
struct ShedState {
    pending: Option<Pending>,
    /// No shed before this.
    blocked_until: Option<Instant>,
}

/// Whether a shed lowered the process memory by about what the stopped
/// execution held (half of it: other executions allocate meanwhile).
fn shed_helped(rss_before: u64, rss_now: u64, held: u64) -> bool {
    rss_before.saturating_sub(rss_now) >= held / 2
}

/// Whether the memory outside the isolates alone is over the threshold:
/// stopping executions cannot bring the process under it.
fn hopeless(rss: u64, isolates: u64, shed_at: u64) -> bool {
    rss.saturating_sub(isolates) >= shed_at
}

impl ShedState {
    /// Called with the memory now when a shed may follow. `settled`: the
    /// worker of the pending shed has cleaned its isolate. `false` while
    /// the pending shed is not judged yet or shedding is blocked.
    fn may_shed(&mut self, now: Instant, rss: u64, settled: impl Fn(usize) -> bool) -> bool {
        if let Some(p) = self.pending {
            let done = settled(p.index);
            if !done && now.duration_since(p.since) < SHED_WAIT {
                return false;
            }
            self.pending = None;
            if !done || !shed_helped(p.rss_before, rss, p.held) {
                self.blocked_until = Some(now + SHED_BACKOFF);
                eprintln!(
                    "funrun-sandbox: memory: the last stop freed {} of the {} MiB held (process {} MiB): no stop for {} s",
                    p.rss_before.saturating_sub(rss) / MIB,
                    p.held / MIB,
                    rss / MIB,
                    SHED_BACKOFF.as_secs()
                );
            }
        }
        self.blocked_until.is_none_or(|t| now >= t)
    }
}

/// Counters of one sandbox (tests and benches read them).
#[derive(Debug, Default)]
pub struct SandboxStats {
    /// Isolates replaced above the recycle threshold.
    pub recycles: AtomicU64,
    /// Worker thread CPU time of the replacements (drop, new isolate,
    /// bootstrap and bundle compiled), after the results and unbilled.
    pub recycle_cpu_ns: AtomicU64,
    /// Same, wall time: how long the slot is not free.
    pub recycle_wall_ns: AtomicU64,
    /// Bundles compiled with a code cache V8 accepted.
    pub cache_hits: AtomicU64,
    /// Code caches V8 rejected (the bundle was compiled in full).
    pub cache_rejected: AtomicU64,
    /// Bundles compiled without a code cache.
    pub cache_misses: AtomicU64,
    /// Code caches produced after executions (richer than the one of Load).
    pub cache_refreshed: AtomicU64,
    /// Bundles compiled inside an execution (billed): none on a kept or
    /// prewarmed isolate.
    pub compiled_in_run: AtomicU64,
    /// Executions stopped by the headroom.
    pub sheds: AtomicU64,
    /// Isolate cleanups after executions (trim threshold).
    pub trims: AtomicU64,
}

impl SandboxStats {
    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

/// The headroom of one sandbox process: thresholds, the memory probe and
/// one [`Slot`] per worker.
pub struct Headroom {
    pub config: MemoryConfig,
    trim_at: u64,
    squeeze_at: u64,
    shed_at: u64,
    recycle_at: u64,
    slots: Vec<Arc<Slot>>,
    epoch: Instant,
    state: Mutex<ShedState>,
    pub stats: Arc<SandboxStats>,
}

/// Whether an isolate that retains `retained` after an execution, and ran
/// `runs` executions above the threshold (this one included), is replaced.
pub fn recycle_due(retained: u64, runs: u32) -> bool {
    retained > RECYCLE_RETAINED || runs >= RECYCLE_RUNS
}

impl Headroom {
    /// `wakes`: the sender of each worker, in order.
    pub fn new(
        config: MemoryConfig,
        wakes: Vec<Sender<WorkerMsg>>,
        stats: Arc<SandboxStats>,
    ) -> Arc<Self> {
        let probe = config.cap_bytes > 0 && process_rss().is_some();
        if config.cap_bytes > 0 && !probe {
            eprintln!("funrun-sandbox: memory headroom off: /proc/self/statm is not readable");
        }
        let at = |percent| if probe { config.at(percent) } else { 0 };
        let shed_at = at(config.shed_percent);
        let squeeze_at = if shed_at == 0 {
            0
        } else {
            config.at(config.shed_percent.saturating_sub(5).max(1))
        };
        Arc::new(Self {
            trim_at: at(config.trim_percent),
            squeeze_at,
            shed_at,
            recycle_at: at(config.recycle_percent),
            slots: wakes
                .into_iter()
                .enumerate()
                .map(|(index, wake)| {
                    Arc::new(Slot {
                        index,
                        held: AtomicU64::new(0),
                        heap_now: AtomicU64::new(0),
                        budget: Mutex::new(None),
                        base: AtomicU64::new(0),
                        churn: AtomicU64::new(0),
                        squeeze: AtomicU8::new(SQUEEZE_IDLE),
                        squeeze_wall_ns: AtomicU64::new(0),
                        squeezed_at: AtomicU64::new(0),
                        shed: AtomicBool::new(false),
                        wake,
                        upkeep: OnceLock::new(),
                    })
                })
                .collect(),
            config,
            epoch: Instant::now(),
            state: Mutex::new(ShedState::default()),
            stats,
        })
    }

    pub fn slot(&self, index: usize) -> Option<Arc<Slot>> {
        self.slots.get(index).cloned()
    }

    /// Whether the watchdog needs to sample the memory.
    pub fn watching(&self) -> bool {
        self.squeeze_at > 0
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64 + 1
    }

    /// Whether the isolate of `slot` should be cleaned up now that its
    /// execution is over: the process memory when it should.
    pub fn should_trim(&self, slot: &Slot) -> Option<u64> {
        if self.trim_at == 0 || slot.reclaimable() < TRIM_MIN_GROWTH {
            return None;
        }
        process_rss().filter(|rss| *rss >= self.trim_at)
    }

    /// After an execution: whether its isolate, which retains `retained`
    /// and ran `runs` executions above the recycle threshold before this
    /// one, is replaced. `runs` counts this one when the process is above.
    /// Below the threshold (or without a cap) nothing is read but the
    /// process memory and nothing changes.
    pub fn should_recycle(&self, retained: u64, runs: &mut u32) -> bool {
        if self.recycle_at == 0 {
            return false;
        }
        match process_rss() {
            Some(rss) if rss >= self.recycle_at => {
                *runs += 1;
                recycle_due(retained, *runs)
            }
            _ => false,
        }
    }

    /// Whether the process is above the trim threshold now.
    pub fn above_trim(&self) -> bool {
        self.trim_at > 0 && process_rss().is_some_and(|rss| rss >= self.trim_at)
    }

    /// Called by the watchdog every few ticks with the running executions,
    /// under its registry lock (so a chosen execution cannot unregister in
    /// between: its worker cancels a termination only after unregistering).
    pub fn check(&self, running: &[Arc<Running>]) {
        let Some(rss) = process_rss() else { return };
        if rss < self.squeeze_at {
            return;
        }
        let now = self.now_ms();
        let mut waiting = false;
        for slot in &self.slots {
            let asked = slot.squeezed_at.load(Ordering::Relaxed);
            let age = now.saturating_sub(asked);
            if asked > 0 && age < SQUEEZE_EVERY.as_millis() as u64 {
                // Shed on the memory after the squeezes asked, not before
                // their end.
                if slot.squeeze_pending() && age < SQUEEZE_WAIT.as_millis() as u64 {
                    waiting = true;
                }
                continue;
            }
            if slot.reclaimable() < SQUEEZE_MIN {
                continue;
            }
            slot.squeezed_at.store(now, Ordering::Relaxed);
            slot.squeeze.store(SQUEEZE_ASKED, Ordering::SeqCst);
            match running.iter().find(|r| r.slot_index() == Some(slot.index)) {
                Some(r) => r.request_squeeze(),
                None => {
                    let _ = slot.wake.send(WorkerMsg::Wake);
                }
            }
            waiting = true;
        }
        if self.shed_at == 0 || waiting {
            return;
        }
        // Squeezes may have lowered it.
        let Some(rss) = process_rss() else { return };
        if rss < self.shed_at {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let instant = Instant::now();
        if !state.may_shed(instant, rss, |index| {
            !self.slots[index].shed.load(Ordering::SeqCst)
        }) {
            return;
        }
        let isolates: u64 = self.slots.iter().map(|s| s.held_now()).sum();
        if hopeless(rss, isolates, self.shed_at) {
            state.blocked_until = Some(instant + HOPELESS_BACKOFF);
            eprintln!(
                "funrun-sandbox: memory: process {} MiB, isolates {} MiB: the rest alone is over the threshold, no stop",
                rss / MIB,
                isolates / MIB
            );
            return;
        }
        let victim = running
            .iter()
            .filter(|r| r.reason().is_none())
            .filter_map(|r| {
                let index = r.slot_index()?;
                Some((self.slots[index].held_now(), index, r))
            })
            .max_by_key(|(held, ..)| *held);
        let Some((held, index, r)) = victim else {
            return;
        };
        if held < SHED_MIN {
            return;
        }
        let cap = self.config.cap_bytes;
        r.set_note(format!(
            "The executions of this account together came close to the memory of their sandbox ({} of {} MiB); this one held the most ({} MiB) and was stopped",
            rss / MIB,
            cap / MIB,
            held / MIB
        ));
        self.slots[index].shed.store(true, Ordering::SeqCst);
        r.stop(StopReason::SandboxMemory);
        self.stats.sheds.fetch_add(1, Ordering::Relaxed);
        state.pending = Some(Pending {
            index,
            since: instant,
            rss_before: rss,
            held,
        });
        eprintln!(
            "funrun-sandbox: memory: stopped {} (worker {index}, {} MiB held, process {} of {} MiB)",
            r.exec,
            held / MIB,
            rss / MIB,
            cap / MIB
        );
    }
}

/// Back-off of the cleanups of one worker (owned by its thread).
#[derive(Default)]
pub struct TrimBackoff {
    delay: Duration,
    next: Option<Instant>,
}

impl TrimBackoff {
    pub fn ready(&self) -> bool {
        self.next.is_none_or(|next| Instant::now() >= next)
    }

    /// After a cleanup that lowered the process memory by `freed` (other
    /// workers allocate meanwhile: a noisy number, hence only a back-off).
    pub fn record(&mut self, freed: u64) {
        if freed >= TRIM_FREED_ENOUGH {
            self.delay = Duration::ZERO;
            self.next = None;
        } else {
            self.delay = (self.delay * 2).clamp(BACKOFF_MIN, BACKOFF_MAX);
            self.next = Some(Instant::now() + self.delay);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thresholds_come_from_the_environment_with_defaults() {
        let config = MemoryConfig::parse(Some("2147483648"), None, None, None);
        assert_eq!(config.cap_bytes, 2048 * MIB);
        assert_eq!(config.trim_percent, 75);
        assert_eq!(config.shed_percent, 95);
        assert_eq!(config.recycle_percent, 50);
        let off = MemoryConfig::parse(Some("x"), Some("0"), Some("250"), Some("0"));
        assert_eq!(
            (
                off.cap_bytes,
                off.trim_percent,
                off.shed_percent,
                off.recycle_percent
            ),
            (0, 0, 100, 0)
        );
        assert_eq!(config.at(0), 0);
        assert_eq!(config.at(50), 1024 * MIB);
    }

    #[test]
    fn the_probe_reads_this_process() {
        let rss = process_rss().unwrap();
        assert!(rss > MIB, "{rss}");
    }

    #[test]
    fn a_cleanup_that_frees_little_backs_off_and_one_that_frees_resets() {
        let mut backoff = TrimBackoff::default();
        assert!(backoff.ready());
        backoff.record(2 * MIB);
        assert!(!backoff.ready());
        assert_eq!(backoff.delay, BACKOFF_MIN);
        backoff.record(2 * MIB);
        assert_eq!(backoff.delay, BACKOFF_MIN * 2);
        for _ in 0..10 {
            backoff.record(0);
        }
        assert_eq!(backoff.delay, BACKOFF_MAX);
        backoff.record(150 * MIB);
        assert!(backoff.ready());
        assert_eq!(backoff.delay, Duration::ZERO);
    }

    #[test]
    fn a_shed_that_frees_less_than_half_of_what_it_held_blocks_the_next_ones() {
        let t0 = Instant::now();
        let mut state = ShedState::default();
        assert!(state.may_shed(t0, 1900 * MIB, |_| true));
        // A shed of 200 MiB held; the process went down by 40 MiB only.
        state.pending = Some(Pending {
            index: 3,
            since: t0,
            rss_before: 1950 * MIB,
            held: 200 * MIB,
        });
        // Not settled yet: wait.
        assert!(!state.may_shed(t0 + Duration::from_millis(10), 1950 * MIB, |_| false));
        assert!(state.pending.is_some());
        // Settled, but it did not help: no shed for SHED_BACKOFF.
        assert!(!state.may_shed(t0 + Duration::from_millis(20), 1910 * MIB, |_| true));
        assert!(state.pending.is_none());
        assert!(!state.may_shed(t0 + SHED_BACKOFF / 2, 1910 * MIB, |_| true));
        assert!(state.may_shed(
            t0 + SHED_BACKOFF + Duration::from_secs(1),
            1910 * MIB,
            |_| true
        ));
    }

    #[test]
    fn a_shed_that_freed_its_memory_lets_the_next_one_follow() {
        let t0 = Instant::now();
        let mut state = ShedState {
            pending: Some(Pending {
                index: 0,
                since: t0,
                rss_before: 1950 * MIB,
                held: 200 * MIB,
            }),
            blocked_until: None,
        };
        assert!(state.may_shed(t0 + Duration::from_millis(30), 1780 * MIB, |_| true));
        assert!(state.blocked_until.is_none());
    }

    #[test]
    fn a_shed_whose_memory_never_comes_back_counts_as_one_that_did_not_help() {
        let t0 = Instant::now();
        let mut state = ShedState {
            pending: Some(Pending {
                index: 0,
                since: t0,
                rss_before: 1950 * MIB,
                held: 200 * MIB,
            }),
            blocked_until: None,
        };
        assert!(!state.may_shed(
            t0 + SHED_WAIT + Duration::from_millis(1),
            1700 * MIB,
            |_| false
        ));
        assert!(state.blocked_until.is_some());
    }

    #[test]
    fn nothing_is_shed_when_the_memory_outside_the_isolates_is_over_the_threshold() {
        let shed_at = 1945 * MIB;
        assert!(hopeless(2000 * MIB, 40 * MIB, shed_at));
        assert!(!hopeless(2000 * MIB, 200 * MIB, shed_at));
        assert!(shed_helped(1950 * MIB, 1840 * MIB, 200 * MIB));
        assert!(!shed_helped(1950 * MIB, 1900 * MIB, 200 * MIB));
    }

    #[test]
    fn an_isolate_is_recycled_when_it_retains_much_or_ran_many_executions() {
        assert!(!recycle_due(RECYCLE_RETAINED, 1));
        assert!(recycle_due(RECYCLE_RETAINED + 1, 1));
        assert!(!recycle_due(MIB, RECYCLE_RUNS - 1));
        assert!(recycle_due(MIB, RECYCLE_RUNS));
    }

    fn headroom(config: MemoryConfig) -> Arc<Headroom> {
        let (tx, _rx) = std::sync::mpsc::channel();
        Headroom::new(config, vec![tx], Arc::default())
    }

    #[test]
    fn below_the_recycle_threshold_nothing_is_counted_or_recycled() {
        let far = headroom(MemoryConfig {
            cap_bytes: 1 << 50,
            ..MemoryConfig::from_env()
        });
        let mut runs = 0;
        for _ in 0..100 {
            assert!(!far.should_recycle(200 * MIB, &mut runs));
        }
        assert_eq!(runs, 0);
        let off = headroom(MemoryConfig {
            cap_bytes: MIB,
            recycle_percent: 0,
            ..MemoryConfig::from_env()
        });
        assert!(!off.should_recycle(200 * MIB, &mut runs));
        // Above it (a cap of 1 MiB: always above).
        let near = headroom(MemoryConfig {
            cap_bytes: MIB,
            recycle_percent: 50,
            ..MemoryConfig::from_env()
        });
        assert!(near.should_recycle(200 * MIB, &mut runs));
        let mut runs = 0;
        let small: Vec<bool> = (0..RECYCLE_RUNS)
            .map(|_| near.should_recycle(MIB, &mut runs))
            .collect();
        assert_eq!(small.iter().filter(|r| **r).count(), 1);
        assert!(small[RECYCLE_RUNS as usize - 1]);
    }

    #[test]
    fn a_squeeze_stays_pending_until_it_is_over_not_when_it_starts() {
        let h = headroom(MemoryConfig::off());
        let slot = h.slot(0).unwrap();
        assert!(!slot.take_squeeze());
        slot.squeeze.store(SQUEEZE_ASKED, Ordering::SeqCst);
        assert!(slot.squeeze_pending());
        assert!(slot.take_squeeze());
        // Taken once only, and still pending while it runs.
        assert!(!slot.take_squeeze());
        assert!(slot.squeeze_pending());
        slot.squeeze_done();
        assert!(!slot.squeeze_pending());
    }

    #[test]
    fn the_buffers_of_the_isolate_count_in_what_it_holds_without_a_gc() {
        let h = headroom(MemoryConfig::off());
        let slot = h.slot(0).unwrap();
        slot.reset(10 * MIB, 10 * MIB);
        let (_allocator, budget) = crate::engine::buffer_allocator(1 << 30);
        slot.set_budget(Some(budget.clone()));
        assert!(budget.reserve((200 * MIB) as usize));
        assert_eq!(slot.held_now(), 210 * MIB);
        assert!(slot.reclaimable() >= 200 * MIB);
        slot.set_budget(None);
        assert_eq!(slot.held_now(), 10 * MIB);
    }

    unsafe extern "C" fn no_squeeze(_: v8::UnsafeRawIsolatePtr, _: *mut std::ffi::c_void) {}

    #[test]
    fn time_spent_in_squeezes_pushes_the_wall_deadline_back() {
        crate::engine::init_v8();
        let isolate = v8::Isolate::new(Default::default());
        let h = headroom(MemoryConfig::off());
        let slot = h.slot(0).unwrap();
        slot.add_squeeze_wall(Duration::from_secs(5));
        let (tx, _rx) = std::sync::mpsc::channel();
        let running = Running::new(
            "e".into(),
            crate::watchdog::Limits {
                cpu_ms: 1000,
                read_ms: 1000,
                wall_ms: 100,
                read_wait_ms: 0,
            },
            Arc::new(ReadClock::new()),
            isolate.thread_safe_handle(),
            tx,
        )
        .with_squeeze(crate::watchdog::Squeeze {
            slot: slot.clone(),
            callback: no_squeeze,
            data: 0,
        });
        let base = running.deadline();
        // Squeezes before the execution do not count.
        assert!(base <= Instant::now() + Duration::from_millis(100));
        slot.add_squeeze_wall(Duration::from_millis(700));
        assert_eq!(running.deadline() - base, Duration::from_millis(700));
    }
}
