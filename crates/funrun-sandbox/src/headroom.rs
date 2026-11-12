//! Memory headroom of an account sandbox.
//!
//! The process as a whole has a resident-memory cap (`FUNRUN_RSS_BYTES`,
//! `AccountLimits::sandbox_rss_bytes`): above it the orchestrator (or the
//! kernel, cgroup `memory.max`) kills the whole process and every execution
//! in it fails. Each worker owns one V8 isolate that keeps the pages it grew
//! to between executions, and 8 heap limits add up to the whole cap. Three
//! steps keep the process under it, all measured on the same number as the
//! orchestrator's watchdog (`VmRSS`):
//!
//! 1. **Cleanup** (above [`MemoryConfig::trim_percent`] of the cap): after an
//!    execution, its now idle isolate runs a full GC that gives its pages
//!    back to the OS (`low_memory_notification`). It runs after the result is
//!    sent and outside the execution's CPU time. A cleanup that frees little
//!    (the memory is elsewhere) backs off. Recycling the isolate instead does
//!    not help: V8 keeps the pages of a disposed isolate (measured, see
//!    `docs/FUNCTIONS.md`, "Mémoire du compte").
//! 2. **Squeeze** (5 points below the shed threshold): every isolate holding
//!    memory gets a critical memory-pressure GC, a running one through an
//!    interrupt or when it waits for an operation (its CPU time is excluded
//!    from the execution's), an idle one at once; at most once every 2 s each.
//! 3. **Shed** (above [`MemoryConfig::shed_percent`]): the running execution
//!    whose isolate holds the most is stopped with `memory_limit` and its
//!    isolate cleaned up; the other executions go on. One at a time: the next
//!    is chosen once the memory of the previous one is back. The kill of the
//!    whole process by the orchestrator stays the last resort.
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use funrun_proto::ipc::env;

use crate::watchdog::{ReadClock, Running, StopReason};
use crate::worker::WorkerMsg;

const MIB: u64 = 1 << 20;

/// `FUNRUN_SANDBOX_TRIM_PERCENT`: cleanup threshold, percent of the cap (0: off).
pub const TRIM_PERCENT_ENV: &str = "FUNRUN_SANDBOX_TRIM_PERCENT";
/// `FUNRUN_SANDBOX_SHED_PERCENT`: shed threshold, percent of the cap (0: off).
pub const SHED_PERCENT_ENV: &str = "FUNRUN_SANDBOX_SHED_PERCENT";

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
/// A shed waits for the squeezes asked this long ago at most.
const SQUEEZE_WAIT: Duration = Duration::from_millis(100);
/// A stopped execution whose memory is not back after this no longer holds
/// the next shed.
const SHED_WAIT: Duration = Duration::from_secs(2);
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
}

impl MemoryConfig {
    pub const DEFAULT_TRIM_PERCENT: u8 = 75;
    pub const DEFAULT_SHED_PERCENT: u8 = 95;

    /// `FUNRUN_RSS_BYTES` (set by the orchestrator), [`TRIM_PERCENT_ENV`],
    /// [`SHED_PERCENT_ENV`].
    pub fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok();
        Self::parse(
            var(env::RSS_BYTES).as_deref(),
            var(TRIM_PERCENT_ENV).as_deref(),
            var(SHED_PERCENT_ENV).as_deref(),
        )
    }

    fn parse(cap: Option<&str>, trim: Option<&str>, shed: Option<&str>) -> Self {
        let percent = |v: Option<&str>, default: u8| {
            v.and_then(|v| v.trim().parse::<u8>().ok())
                .map_or(default, |p| p.min(100))
        };
        Self {
            cap_bytes: cap.and_then(|v| v.trim().parse().ok()).unwrap_or(0),
            trim_percent: percent(trim, Self::DEFAULT_TRIM_PERCENT),
            shed_percent: percent(shed, Self::DEFAULT_SHED_PERCENT),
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

/// One worker and its isolate, as the headroom sees them.
pub struct Slot {
    pub index: usize,
    /// Committed heap high-water since the last cleanup plus array buffers:
    /// what the isolate holds at least. Written by the worker thread (heap
    /// callbacks), read by the watchdog.
    pub held: AtomicU64,
    /// [`Self::held`] right after the last cleanup or squeeze.
    pub base: AtomicU64,
    /// Bytes the isolate allocated since its last cleanup or squeeze. V8
    /// keeps the pages its GCs free (up to ~130 MiB per isolate measured,
    /// not in its heap statistics) until a memory-reducing GC: churn is the
    /// sign of them.
    pub churn: AtomicU64,
    /// A squeeze was asked for; the worker clears it when it runs one.
    squeeze: AtomicBool,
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

    /// Takes a pending squeeze request.
    pub fn take_squeeze(&self) -> bool {
        self.squeeze.swap(false, Ordering::SeqCst)
    }

    pub fn take_shed(&self) -> bool {
        self.shed.swap(false, Ordering::SeqCst)
    }

    /// Memory the isolate may give back: growth or churn since the last
    /// cleanup or squeeze.
    pub fn reclaimable(&self) -> u64 {
        let grown = self
            .held
            .load(Ordering::Relaxed)
            .saturating_sub(self.base.load(Ordering::Relaxed));
        grown.max(self.churn.load(Ordering::Relaxed))
    }

    /// After a cleanup or squeeze that left `committed`.
    pub fn reset(&self, committed: u64) {
        self.held.store(committed, Ordering::Relaxed);
        self.base.store(committed, Ordering::Relaxed);
        self.churn.store(0, Ordering::Relaxed);
    }
}

struct ShedState {
    /// Worker whose execution was shed last, and when.
    pending: Option<(usize, Instant)>,
}

/// The headroom of one sandbox process: thresholds, the memory probe and
/// one [`Slot`] per worker.
pub struct Headroom {
    pub config: MemoryConfig,
    trim_at: u64,
    squeeze_at: u64,
    shed_at: u64,
    slots: Vec<Arc<Slot>>,
    epoch: Instant,
    state: Mutex<ShedState>,
}

impl Headroom {
    /// `wakes`: the sender of each worker, in order.
    pub fn new(config: MemoryConfig, wakes: Vec<Sender<WorkerMsg>>) -> Arc<Self> {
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
            slots: wakes
                .into_iter()
                .enumerate()
                .map(|(index, wake)| {
                    Arc::new(Slot {
                        index,
                        held: AtomicU64::new(0),
                        base: AtomicU64::new(0),
                        churn: AtomicU64::new(0),
                        squeeze: AtomicBool::new(false),
                        squeezed_at: AtomicU64::new(0),
                        shed: AtomicBool::new(false),
                        wake,
                        upkeep: OnceLock::new(),
                    })
                })
                .collect(),
            config,
            epoch: Instant::now(),
            state: Mutex::new(ShedState { pending: None }),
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
            if slot.reclaimable() < SQUEEZE_MIN {
                continue;
            }
            let asked = slot.squeezed_at.load(Ordering::Relaxed);
            if asked > 0 && now.saturating_sub(asked) < SQUEEZE_EVERY.as_millis() as u64 {
                if slot.squeeze.load(Ordering::SeqCst)
                    && now.saturating_sub(asked) < SQUEEZE_WAIT.as_millis() as u64
                {
                    waiting = true;
                }
                continue;
            }
            slot.squeezed_at.store(now, Ordering::Relaxed);
            slot.squeeze.store(true, Ordering::SeqCst);
            match running.iter().find(|r| r.slot_index() == Some(slot.index)) {
                Some(r) => r.request_squeeze(),
                None => {
                    let _ = slot.wake.send(WorkerMsg::Wake);
                }
            }
            waiting = true;
        }
        if self.shed_at == 0 || rss < self.shed_at || waiting {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((index, since)) = state.pending {
            if self.slots[index].shed.load(Ordering::SeqCst) && since.elapsed() < SHED_WAIT {
                return;
            }
            state.pending = None;
        }
        let victim = running
            .iter()
            .filter(|r| r.reason().is_none())
            .filter_map(|r| {
                let index = r.slot_index()?;
                Some((self.slots[index].held.load(Ordering::Relaxed), index, r))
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
        state.pending = Some((index, Instant::now()));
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
        let config = MemoryConfig::parse(Some("2147483648"), None, None);
        assert_eq!(config.cap_bytes, 2048 * MIB);
        assert_eq!(config.trim_percent, 75);
        assert_eq!(config.shed_percent, 95);
        let off = MemoryConfig::parse(Some("x"), Some("0"), Some("250"));
        assert_eq!(
            (off.cap_bytes, off.trim_percent, off.shed_percent),
            (0, 0, 100)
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
}
