//! Adaptive "Safe" mode: per `(bundle hash, function)` of this account's
//! process, run its executions in V8's efficiency mode when that is measured
//! to be faster.
//!
//! V8 flags are untouched ([`crate::engine::V8_FLAGS`]). The only knob is per
//! isolate and set before each execution:
//! - **Normal** = `Isolate::SetPriority(kUserBlocking)`, V8's default: what
//!   every execution did before this module;
//! - **Safe** = `Isolate::SetPriority(kUserVisible)`: V8's efficiency mode,
//!   which holds TurboFan back (functions stay in Maglev). Long scans that
//!   keep re-optimizing win (swr-pipeline `onWorker` −14 %), code that needs
//!   TurboFan loses (zyrkv2 `backtest` +10–38 %): hence the learning.
//!
//! Switching between the two needs no cleanup (no code cache drop, no GC):
//! both run with the same process flags, so compiled code and code caches
//! stay valid.
//!
//! Learning, per key (numbers in [`Tuning`]). Samples are kept in two
//! classes, executions that read history (cost = CPU per MiB read) and the
//! others (cost = CPU); the class with the most CPU so far decides (a busy
//! `onWorker` that scans, not its many idle polls).
//! 1. Executions run Normal until the deciding class has [`Tuning::samples`]
//!    successful Normal samples (the first execution of a key is a warm-up,
//!    not sampled).
//! 2. Then Safe probes, one at a time per key (the others run Normal), only
//!    while the deciding class's Normal median CPU is at least
//!    [`Tuning::min_cpu_ms`] (small functions stay Normal) and the slowest
//!    Normal sample of every class is below [`Tuning::limit_fraction`] of the
//!    execution's CPU and wall limits (a slower probe still finishes). A
//!    probe never reported (worker gone) is forgotten after the longest its
//!    execution could last.
//! 3. A probe is billed at most the Normal median CPU of its class
//!    ([`AdaptiveSafe::record`]): never more than today.
//! 4. With [`Tuning::samples`] Safe samples in the deciding class, the medians
//!    are compared: Safe only if at most [`Tuning::win_ratio`] of Normal; ties
//!    and losses stay Normal for good (a new bundle version is a new key). A
//!    first probe of the deciding class far slower ([`Tuning::abort_ratio`]),
//!    a probe hitting a limit or [`Tuning::max_probes`] probes without an
//!    answer end the learning at once (Normal).
//! 5. A key decided Safe is learned again (step 1) only on drift: its recent
//!    Safe median [`Tuning::drift_ratio`] above the learned one, after
//!    [`Tuning::drift_runs`] Safe executions and [`Tuning::drift_interval`].
//!    A Safe execution that hits a limit turns the key Normal for good.
//!
//! Keys are bounded ([`Tuning::max_entries`], least recently used evicted
//! one at a time). `FUNRUN_ADAPTIVE_SAFE=0` turns it all off: no
//! `SetPriority` call at all, exactly the behaviour before this module.
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// `0`, `off`, `false` or `no` turns adaptive Safe mode off (default on).
pub const ADAPTIVE_SAFE_ENV: &str = "FUNRUN_ADAPTIVE_SAFE";

/// [`ADAPTIVE_SAFE_ENV`]: on unless set to `0`, `off`, `false` or `no`.
pub fn enabled_from_env() -> bool {
    enabled_from(std::env::var(ADAPTIVE_SAFE_ENV).ok().as_deref())
}

/// [`enabled_from_env`] for the value `value` of the variable.
pub fn enabled_from(value: Option<&str>) -> bool {
    !value.is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "off" | "false" | "no"
        )
    })
}

unsafe extern "C" {
    // `void v8::Isolate::SetPriority(v8::Isolate::Priority)` (`v8-isolate.h`,
    // `enum class Priority { kBestEffort, kUserVisible, kUserBlocking }`,
    // int-sized), public and non-virtual, compiled into `librusty_v8.a` but
    // not wrapped by the `v8` crate (152.2.0). Re-check after a V8 upgrade:
    // the link fails if the symbol goes away.
    #[link_name = "_ZN2v87Isolate11SetPriorityENS0_8PriorityE"]
    fn v8_isolate_set_priority(isolate: v8::UnsafeRawIsolatePtr, priority: i32);
}

/// How one execution runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierMode {
    /// `kUserBlocking`, V8's default for a new isolate (today's behaviour).
    Normal,
    /// `kUserVisible`: V8's efficiency mode (TurboFan held back).
    Safe,
}

impl TierMode {
    /// The `v8::Isolate::Priority` value.
    fn priority(self) -> i32 {
        match self {
            TierMode::Safe => 1,
            TierMode::Normal => 2,
        }
    }
}

/// Sets `isolate`'s priority. Call it on the isolate's own thread, between
/// executions (no JavaScript running).
pub fn set_priority(isolate: &mut v8::Isolate, mode: TierMode) {
    // SAFETY: `isolate` is live and borrowed mutably on its own thread;
    // `SetPriority` only stores the priority in the isolate (and tells its
    // heap), it runs no JavaScript.
    unsafe { v8_isolate_set_priority(isolate.as_raw_isolate_ptr(), mode.priority()) };
}

/// The numbers of the learning (defaults: [`Tuning::default`]).
#[derive(Clone, Debug)]
pub struct Tuning {
    /// Normal and Safe samples needed in the deciding class.
    pub samples: usize,
    /// Below this Normal median CPU a key is never probed.
    pub min_cpu_ms: f64,
    /// Probe only while the slowest Normal sample (CPU, wall) is below this
    /// fraction of the execution's limits.
    pub limit_fraction: f64,
    /// Safe is chosen when its median cost is at most this times Normal's.
    pub win_ratio: f64,
    /// A first Safe sample of the deciding class costing more than this
    /// times Normal's median ends the learning (Normal).
    pub abort_ratio: f64,
    /// Probes of one learning at most (they may land in the other class).
    pub max_probes: u32,
    /// A key decided Safe is learned again when its recent Safe median is
    /// above this times the learned one...
    pub drift_ratio: f64,
    /// ...at least this long after the decision...
    pub drift_interval: Duration,
    /// ...and after at least this many Safe executions.
    pub drift_runs: u64,
    /// Keys kept at most (least recently used evicted).
    pub max_entries: usize,
    /// Added to the longest an execution can last before an in-flight probe
    /// is forgotten.
    pub probe_grace: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            samples: 3,
            min_cpu_ms: 3.0,
            limit_fraction: 0.5,
            win_ratio: 0.93,
            abort_ratio: 1.5,
            max_probes: 24,
            drift_ratio: 1.15,
            drift_interval: Duration::from_secs(600),
            drift_runs: 32,
            max_entries: 512,
            probe_grace: Duration::from_secs(30),
        }
    }
}

/// Samples kept per class and mode (the medians are over these).
const WINDOW: usize = 7;

/// Why a key stays Normal for good.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalReason {
    /// Safe was not at least [`Tuning::win_ratio`] cheaper.
    SafeNotFaster,
    /// A Safe probe or execution hit a limit.
    SafeHitLimit,
    /// [`Tuning::max_probes`] probes without enough samples of the deciding
    /// class.
    Inconclusive,
}

/// Where a key is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Collecting Normal samples and probing Safe.
    Learning,
    Safe,
    Normal(NormalReason),
}

/// What [`AdaptiveSafe::begin`] decides for one execution; give it back to
/// [`AdaptiveSafe::record`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ticket {
    pub mode: TierMode,
    /// Non-zero: a probe (its id).
    probe: u64,
}

impl Ticket {
    /// Today's behaviour (adaptive Safe off).
    pub const NORMAL: Ticket = Ticket {
        mode: TierMode::Normal,
        probe: 0,
    };

    const SAFE: Ticket = Ticket {
        mode: TierMode::Safe,
        probe: 0,
    };

    pub fn is_probe(&self) -> bool {
        self.probe != 0
    }
}

/// How an execution ended, for the learning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    Ok,
    /// A limit stopped it (CPU, wall, memory...).
    Limit,
    /// Any other failure: the sample is not used.
    Failed,
}

/// What one finished execution measured.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub cpu_ms: f64,
    pub wall_ms: f64,
    pub read_bytes: u64,
}

impl Sample {
    /// Class index: 1 when the execution read history.
    fn class(&self) -> usize {
        usize::from(self.read_bytes > 0)
    }

    /// CPU per MiB read when the execution read history, else CPU.
    fn cost(&self) -> f64 {
        if self.read_bytes > 0 {
            self.cpu_ms / (self.read_bytes as f64 / 1_048_576.0)
        } else {
            self.cpu_ms
        }
    }
}

/// The limits of the execution about to start.
#[derive(Clone, Copy, Debug)]
pub struct ExecBounds {
    pub cpu_ms: u64,
    pub wall_ms: u64,
    /// Longest the execution can last (wall limit plus read waits given back).
    pub max_duration_ms: u64,
}

#[derive(Default, Debug)]
struct Window(VecDeque<f64>);

impl Window {
    fn push(&mut self, v: f64) {
        if self.0.len() == WINDOW {
            self.0.pop_front();
        }
        self.0.push_back(v);
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn median(&self) -> Option<f64> {
        if self.0.is_empty() {
            return None;
        }
        let mut v: Vec<f64> = self.0.iter().copied().collect();
        v.sort_by(f64::total_cmp);
        let n = v.len();
        Some(if n % 2 == 1 {
            v[n / 2]
        } else {
            (v[n / 2 - 1] + v[n / 2]) / 2.0
        })
    }

    fn max(&self) -> Option<f64> {
        self.0.iter().copied().reduce(f64::max)
    }
}

/// Samples of one class.
#[derive(Default, Debug)]
struct Class {
    normal: Window,
    normal_cpu: Window,
    normal_wall: Window,
    safe: Window,
    /// CPU of its samples so far (which class decides).
    weight: f64,
}

#[derive(Debug)]
struct InFlight {
    id: u64,
    deadline: Instant,
}

#[derive(Debug)]
struct Learned {
    class: usize,
    normal: f64,
    safe: f64,
    at: Instant,
}

#[derive(Debug)]
struct Entry {
    phase: Phase,
    /// First successful execution seen (its sample is skipped: lazy compile).
    warm: bool,
    classes: [Class; 2],
    probe: Option<InFlight>,
    probes: u32,
    learned: Option<Learned>,
    /// Safe executions since the decision.
    safe_runs: u64,
    last_used: u64,
}

impl Entry {
    fn new() -> Self {
        Self {
            phase: Phase::Learning,
            warm: false,
            classes: Default::default(),
            probe: None,
            probes: 0,
            learned: None,
            safe_runs: 0,
            last_used: 0,
        }
    }

    /// The class with the most CPU so far.
    fn deciding(&self) -> usize {
        usize::from(self.classes[1].weight > self.classes[0].weight)
    }

    /// Restarts the learning (drift), the warm-up kept.
    fn relearn(&mut self) {
        self.phase = Phase::Learning;
        self.classes = Default::default();
        self.probe = None;
        self.probes = 0;
        self.safe_runs = 0;
    }

    /// The CPU to bill for a probe of `class` that used `cpu_ms`: at most
    /// the Normal median of its class (as measured when it has none).
    fn bill(&self, class: usize, cpu_ms: f64) -> f64 {
        self.classes[class]
            .normal_cpu
            .median()
            .map_or(cpu_ms, |m| cpu_ms.min(m))
    }
}

/// One key as seen by [`AdaptiveSafe::snapshot`] (tests, benches, logs).
#[derive(Clone, Debug, PartialEq)]
pub struct KeyView {
    pub code_hash: String,
    pub function: String,
    pub phase: Phase,
    /// The deciding class reads history (costs are CPU ms per MiB read).
    pub reads: bool,
    /// Medians of the deciding class now.
    pub normal_cost: Option<f64>,
    pub safe_cost: Option<f64>,
    pub normal_samples: usize,
    pub safe_samples: usize,
    pub probes: u32,
    /// Medians at the decision.
    pub learned_normal: Option<f64>,
    pub learned_safe: Option<f64>,
}

/// Counters, for tests, benches and logs.
#[derive(Debug, Default)]
pub struct TieringStats {
    /// `SetPriority` calls made by the workers.
    pub set_priority_calls: AtomicU64,
    pub runs_safe: AtomicU64,
    pub probes: AtomicU64,
    pub probe_timeouts: AtomicU64,
    pub decided_safe: AtomicU64,
    pub decided_normal: AtomicU64,
    pub relearns: AtomicU64,
    pub evictions: AtomicU64,
    /// CPU of probes not billed (measured minus billed), in microseconds.
    pub probe_unbilled_us: AtomicU64,
}

impl TieringStats {
    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

/// Shared by the workers of one sandbox process (one account).
#[derive(Debug)]
pub struct AdaptiveSafe {
    enabled: bool,
    /// Benches: every execution in this mode, nothing learned.
    forced: Option<TierMode>,
    tuning: Tuning,
    state: Mutex<State>,
    pub stats: TieringStats,
}

#[derive(Debug, Default)]
struct State {
    keys: HashMap<(String, String), Entry>,
    tick: u64,
    next_probe: u64,
}

impl Default for AdaptiveSafe {
    /// From the environment ([`ADAPTIVE_SAFE_ENV`]), default tuning.
    fn default() -> Self {
        Self::new(enabled_from_env(), Tuning::default())
    }
}

fn short(hash: &str) -> &str {
    &hash[..hash.len().min(12)]
}

fn fmt_cost(v: Option<f64>) -> String {
    v.map_or_else(|| "-".into(), |v| format!("{v:.3}"))
}

impl AdaptiveSafe {
    pub fn new(enabled: bool, tuning: Tuning) -> Self {
        Self {
            enabled,
            forced: None,
            tuning,
            state: Mutex::default(),
            stats: TieringStats::default(),
        }
    }

    /// Benches: every execution in `mode`, nothing learned.
    pub fn forced(mode: TierMode) -> Self {
        Self {
            forced: Some(mode),
            ..Self::new(true, Tuning::default())
        }
    }

    /// Off: the workers never call `SetPriority`.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The mode of the execution of `function` of bundle `code_hash` about to
    /// start with `bounds`.
    pub fn begin(&self, code_hash: &str, function: &str, bounds: ExecBounds) -> Ticket {
        if !self.enabled {
            return Ticket::NORMAL;
        }
        if let Some(mode) = self.forced {
            return Ticket { mode, probe: 0 };
        }
        self.begin_at(code_hash, function, bounds, Instant::now())
    }

    fn begin_at(
        &self,
        code_hash: &str,
        function: &str,
        bounds: ExecBounds,
        now: Instant,
    ) -> Ticket {
        let t = &self.tuning;
        let mut guard = self.lock();
        let state = &mut *guard;
        state.tick += 1;
        let tick = state.tick;
        let key = (code_hash.to_string(), function.to_string());
        if !state.keys.contains_key(&key) && state.keys.len() >= t.max_entries.max(1) {
            // One entry at a time: the least recently used.
            if let Some(oldest) = state
                .keys
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone())
            {
                state.keys.remove(&oldest);
                self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
        let entry = state.keys.entry(key).or_insert_with(Entry::new);
        entry.last_used = tick;
        match entry.phase {
            Phase::Safe => {
                self.stats.runs_safe.fetch_add(1, Ordering::Relaxed);
                return Ticket::SAFE;
            }
            Phase::Normal(_) => return Ticket::NORMAL,
            Phase::Learning => {}
        }
        if let Some(p) = &entry.probe {
            if now < p.deadline {
                return Ticket::NORMAL;
            }
            // Its worker never reported (gone): forgotten.
            entry.probe = None;
            self.stats.probe_timeouts.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "funrun-sandbox: adaptive-safe {} {function}: probe timed out, forgotten",
                short(code_hash)
            );
        }
        let deciding = &entry.classes[entry.deciding()];
        if deciding.normal.len() < t.samples
            || deciding
                .normal_cpu
                .median()
                .is_none_or(|m| m < t.min_cpu_ms)
        {
            return Ticket::NORMAL;
        }
        let max = |w: fn(&Class) -> &Window| {
            entry
                .classes
                .iter()
                .filter_map(|c| w(c).max())
                .fold(0.0, f64::max)
        };
        if max(|c| &c.normal_cpu) >= t.limit_fraction * bounds.cpu_ms as f64
            || max(|c| &c.normal_wall) >= t.limit_fraction * bounds.wall_ms as f64
        {
            return Ticket::NORMAL;
        }
        state.next_probe += 1;
        let id = state.next_probe;
        entry.probe = Some(InFlight {
            id,
            deadline: now
                + Duration::from_millis(bounds.max_duration_ms.max(bounds.wall_ms))
                + t.probe_grace,
        });
        entry.probes += 1;
        self.stats.probes.fetch_add(1, Ordering::Relaxed);
        self.stats.runs_safe.fetch_add(1, Ordering::Relaxed);
        Ticket {
            mode: TierMode::Safe,
            probe: id,
        }
    }

    /// What the execution of `ticket` measured; returns the CPU to bill
    /// (`sample.cpu_ms`, or less for a probe slower than Normal).
    pub fn record(
        &self,
        code_hash: &str,
        function: &str,
        ticket: Ticket,
        ended: Ended,
        sample: Sample,
    ) -> f64 {
        if !self.enabled || self.forced.is_some() {
            return sample.cpu_ms;
        }
        self.record_at(code_hash, function, ticket, ended, sample, Instant::now())
    }

    fn record_at(
        &self,
        code_hash: &str,
        function: &str,
        ticket: Ticket,
        ended: Ended,
        sample: Sample,
        now: Instant,
    ) -> f64 {
        let t = &self.tuning;
        let mut guard = self.lock();
        let Some(entry) = guard
            .keys
            .get_mut(&(code_hash.to_string(), function.to_string()))
        else {
            // Evicted meanwhile: nothing to learn, and no baseline left.
            return sample.cpu_ms;
        };
        let class = sample.class();
        let billed = if ticket.is_probe() {
            let billed = entry.bill(class, sample.cpu_ms);
            self.stats
                .probe_unbilled_us
                .fetch_add(((sample.cpu_ms - billed) * 1e3) as u64, Ordering::Relaxed);
            billed
        } else {
            sample.cpu_ms
        };
        if ticket.is_probe() && entry.probe.as_ref().is_some_and(|p| p.id == ticket.probe) {
            entry.probe = None;
        }
        let log = |entry: &Entry, what: &str| {
            let (class, normal, safe) = match &entry.learned {
                Some(l) => (l.class, Some(l.normal), Some(l.safe)),
                None => {
                    let c = entry.deciding();
                    (
                        c,
                        entry.classes[c].normal.median(),
                        entry.classes[c].safe.median(),
                    )
                }
            };
            eprintln!(
                "funrun-sandbox: adaptive-safe {} {function}: {what} (normal {}, safe {} {}, {} probes)",
                short(code_hash),
                fmt_cost(normal),
                fmt_cost(safe),
                if class == 1 {
                    "CPU ms per MiB read"
                } else {
                    "CPU ms"
                },
                entry.probes,
            );
        };
        if ticket.mode == TierMode::Safe && ended == Ended::Limit {
            if !matches!(entry.phase, Phase::Normal(_)) {
                entry.phase = Phase::Normal(NormalReason::SafeHitLimit);
                entry.probe = None;
                self.stats.decided_normal.fetch_add(1, Ordering::Relaxed);
                log(entry, "Normal for good (a Safe execution hit a limit)");
            }
            return billed;
        }
        if ended != Ended::Ok {
            return billed;
        }
        if !entry.warm {
            entry.warm = true;
            return billed;
        }
        let cost = sample.cost();
        match (ticket.mode, entry.phase) {
            (TierMode::Normal, Phase::Learning) => {
                let c = &mut entry.classes[class];
                c.normal.push(cost);
                c.normal_cpu.push(sample.cpu_ms);
                c.normal_wall.push(sample.wall_ms);
                c.weight += sample.cpu_ms;
            }
            (TierMode::Safe, Phase::Learning) if ticket.is_probe() => {
                let c = &mut entry.classes[class];
                c.safe.push(cost);
                c.weight += sample.cpu_ms;
                let deciding = entry.deciding();
                let c = &entry.classes[deciding];
                let decided = match c.normal.median() {
                    Some(normal) if class == deciding => {
                        if c.safe.len() == 1 && cost > t.abort_ratio * normal {
                            Some((Phase::Normal(NormalReason::SafeNotFaster), normal))
                        } else if c.safe.len() >= t.samples && c.normal.len() >= t.samples {
                            let safe = c.safe.median().unwrap_or(f64::INFINITY);
                            Some(if safe <= t.win_ratio * normal {
                                (Phase::Safe, normal)
                            } else {
                                (Phase::Normal(NormalReason::SafeNotFaster), normal)
                            })
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                let decided = decided.or_else(|| {
                    (entry.probes >= t.max_probes).then(|| {
                        (
                            Phase::Normal(NormalReason::Inconclusive),
                            c.normal.median().unwrap_or(0.0),
                        )
                    })
                });
                if let Some((phase, normal)) = decided {
                    entry.learned = Some(Learned {
                        class: deciding,
                        normal,
                        safe: entry.classes[deciding].safe.median().unwrap_or(f64::NAN),
                        at: now,
                    });
                    entry.phase = phase;
                    entry.probe = None;
                    entry.safe_runs = 0;
                    entry.classes[deciding].safe = Window::default();
                    if phase == Phase::Safe {
                        self.stats.decided_safe.fetch_add(1, Ordering::Relaxed);
                        log(entry, "Safe");
                    } else {
                        self.stats.decided_normal.fetch_add(1, Ordering::Relaxed);
                        log(entry, "Normal");
                    }
                }
            }
            (TierMode::Safe, Phase::Safe) => {
                entry.safe_runs += 1;
                let Some(learned) = &entry.learned else {
                    return billed;
                };
                if class != learned.class {
                    return billed;
                }
                let c = &mut entry.classes[class];
                c.safe.push(cost);
                let recent = c.safe.median().unwrap_or(0.0);
                if c.safe.len() >= t.samples
                    && recent > t.drift_ratio * learned.safe
                    && entry.safe_runs >= t.drift_runs
                    && now.duration_since(learned.at) >= t.drift_interval
                {
                    eprintln!(
                        "funrun-sandbox: adaptive-safe {} {function}: Safe drifted ({} -> {}), learning again",
                        short(code_hash),
                        fmt_cost(Some(learned.safe)),
                        fmt_cost(Some(recent)),
                    );
                    entry.relearn();
                    self.stats.relearns.fetch_add(1, Ordering::Relaxed);
                }
            }
            // A late sample from an earlier phase: not used.
            _ => {}
        }
        billed
    }

    /// Every key, for tests, benches and logs.
    pub fn snapshot(&self) -> Vec<KeyView> {
        let state = self.lock();
        let mut out: Vec<KeyView> = state
            .keys
            .iter()
            .map(|((h, f), e)| {
                let class = e.learned.as_ref().map_or(e.deciding(), |l| l.class);
                let c = &e.classes[class];
                KeyView {
                    code_hash: h.clone(),
                    function: f.clone(),
                    phase: e.phase,
                    reads: class == 1,
                    normal_cost: c.normal.median(),
                    safe_cost: c.safe.median(),
                    normal_samples: c.normal.len(),
                    safe_samples: c.safe.len(),
                    probes: e.probes,
                    learned_normal: e.learned.as_ref().map(|l| l.normal),
                    learned_safe: e.learned.as_ref().map(|l| l.safe),
                }
            })
            .collect();
        out.sort_by(|a, b| (&a.code_hash, &a.function).cmp(&(&b.code_hash, &b.function)));
        out
    }

    /// The phase of one key, if known.
    pub fn phase(&self, code_hash: &str, function: &str) -> Option<Phase> {
        self.lock()
            .keys
            .get(&(code_hash.to_string(), function.to_string()))
            .map(|e| e.phase)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOUNDS: ExecBounds = ExecBounds {
        cpu_ms: 10_000,
        wall_ms: 60_000,
        max_duration_ms: 60_000,
    };
    const MIB: u64 = 1_048_576;

    fn sample(cpu_ms: f64) -> Sample {
        Sample {
            cpu_ms,
            wall_ms: cpu_ms + 1.0,
            read_bytes: 0,
        }
    }

    fn on() -> AdaptiveSafe {
        AdaptiveSafe::new(true, Tuning::default())
    }

    /// One execution with `cpu(mode)`; returns its ticket and billed CPU.
    fn run(
        a: &AdaptiveSafe,
        f: &str,
        cpu: impl Fn(TierMode) -> f64,
        now: Instant,
    ) -> (Ticket, f64) {
        let t = a.begin_at("h", f, BOUNDS, now);
        let billed = a.record_at("h", f, t, Ended::Ok, sample(cpu(t.mode)), now);
        (t, billed)
    }

    fn learn(a: &AdaptiveSafe, f: &str, normal: f64, safe: f64, now: Instant) -> Vec<Ticket> {
        (0..12)
            .map(|_| {
                run(
                    a,
                    f,
                    |m| if m == TierMode::Safe { safe } else { normal },
                    now,
                )
                .0
            })
            .collect()
    }

    #[test]
    fn kill_switch_values() {
        for on in [None, Some(""), Some("1"), Some("on"), Some("yes")] {
            assert!(enabled_from(on), "{on:?}");
        }
        for off in ["0", "off", "OFF", " false ", "no"] {
            assert!(!enabled_from(Some(off)), "{off:?}");
        }
    }

    #[test]
    fn off_is_always_normal_and_keeps_nothing() {
        let a = AdaptiveSafe::new(false, Tuning::default());
        for _ in 0..20 {
            let t = a.begin("h", "f", BOUNDS);
            assert_eq!(t, Ticket::NORMAL);
            assert_eq!(a.record("h", "f", t, Ended::Ok, sample(50.0)), 50.0);
        }
        assert!(a.snapshot().is_empty());
    }

    #[test]
    fn small_functions_never_probe() {
        let a = on();
        let now = Instant::now();
        let tickets = learn(&a, "onTrade", 0.7, 0.1, now);
        assert!(tickets.iter().all(|t| *t == Ticket::NORMAL));
        assert_eq!(a.phase("h", "onTrade"), Some(Phase::Learning));
        assert_eq!(TieringStats::get(&a.stats.probes), 0);
    }

    #[test]
    fn needs_three_samples_of_each_and_learns_safe() {
        let a = on();
        let now = Instant::now();
        let tickets = learn(&a, "scan", 100.0, 80.0, now);
        // Warm-up + 3 Normal samples, then 3 probes, then Safe.
        let modes: Vec<_> = tickets.iter().map(|t| t.mode).collect();
        assert_eq!(&modes[..4], &[TierMode::Normal; 4]);
        assert!(tickets[4..7].iter().all(|t| t.is_probe()));
        assert_eq!(a.phase("h", "scan"), Some(Phase::Safe));
        assert!(tickets[7..].iter().all(|t| *t == Ticket::SAFE));
        assert_eq!(TieringStats::get(&a.stats.probes), 3);
        let view = &a.snapshot()[0];
        assert_eq!(
            (view.learned_normal, view.learned_safe),
            (Some(100.0), Some(80.0))
        );
    }

    #[test]
    fn ties_and_small_wins_stay_normal() {
        let a = on();
        let now = Instant::now();
        learn(&a, "tie", 100.0, 100.0, now);
        learn(&a, "small_win", 100.0, 95.0, now);
        learn(&a, "win", 100.0, 92.0, now);
        let normal = Some(Phase::Normal(NormalReason::SafeNotFaster));
        assert_eq!(a.phase("h", "tie"), normal);
        assert_eq!(a.phase("h", "small_win"), normal);
        assert_eq!(a.phase("h", "win"), Some(Phase::Safe));
        // Decided Normal: never probed again.
        let probes = TieringStats::get(&a.stats.probes);
        learn(&a, "tie", 100.0, 10.0, now);
        assert_eq!(TieringStats::get(&a.stats.probes), probes);
    }

    #[test]
    fn far_slower_first_probe_ends_learning() {
        let a = on();
        let now = Instant::now();
        learn(&a, "backtest", 100.0, 160.0, now);
        assert_eq!(
            a.phase("h", "backtest"),
            Some(Phase::Normal(NormalReason::SafeNotFaster))
        );
        assert_eq!(TieringStats::get(&a.stats.probes), 1);
    }

    #[test]
    fn probes_are_billed_at_most_the_normal_median() {
        let a = on();
        let now = Instant::now();
        let mut probes = 0;
        for _ in 0..12 {
            let (t, billed) = run(
                &a,
                "slow",
                |m| if m == TierMode::Safe { 120.0 } else { 100.0 },
                now,
            );
            if t.is_probe() {
                probes += 1;
                assert_eq!(billed, 100.0);
            } else {
                assert_eq!(billed, 100.0);
            }
        }
        assert_eq!(probes, 3);
        assert_eq!(TieringStats::get(&a.stats.probe_unbilled_us), 60_000);
        // Faster probes are billed as measured.
        let a = on();
        for _ in 0..12 {
            let (t, billed) = run(
                &a,
                "fast",
                |m| if m == TierMode::Safe { 80.0 } else { 100.0 },
                now,
            );
            assert_eq!(
                billed,
                if t.mode == TierMode::Safe {
                    80.0
                } else {
                    100.0
                }
            );
        }
    }

    #[test]
    fn no_probe_near_the_limits() {
        let a = on();
        let now = Instant::now();
        let bounds = |cpu_ms| ExecBounds {
            cpu_ms,
            wall_ms: 60_000,
            max_duration_ms: 60_000,
        };
        let tight = bounds(100);
        for _ in 0..10 {
            let t = a.begin_at("h", "big", tight, now);
            assert_eq!(t, Ticket::NORMAL);
            a.record_at("h", "big", t, Ended::Ok, sample(70.0), now);
        }
        // Below 50 % of the CPU limit: probed...
        let tight = bounds(141);
        let t = a.begin_at("h", "big", tight, now);
        assert!(t.is_probe());
        a.record_at("h", "big", t, Ended::Failed, sample(1.0), now);
        // ...but one slow Normal sample (76 ms >= 75) is enough to hold back.
        a.record_at("h", "big", Ticket::NORMAL, Ended::Ok, sample(76.0), now);
        assert_eq!(a.begin_at("h", "big", tight, now), Ticket::NORMAL);
        let wall_tight = ExecBounds {
            cpu_ms: 10_000,
            wall_ms: 150,
            max_duration_ms: 150,
        };
        assert_eq!(a.begin_at("h", "big", wall_tight, now), Ticket::NORMAL);
        assert!(a.begin_at("h", "big", BOUNDS, now).is_probe());
    }

    #[test]
    fn one_probe_at_a_time_and_lost_probes_time_out() {
        let a = on();
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        let p1 = a.begin_at("h", "f", BOUNDS, now);
        assert!(p1.is_probe());
        // Others run Normal while it is in flight.
        let n = a.begin_at("h", "f", BOUNDS, now);
        assert_eq!(n, Ticket::NORMAL);
        a.record_at("h", "f", n, Ended::Ok, sample(50.0), now);
        // Its worker never reports: after its longest duration, a new probe.
        let later = now + Duration::from_millis(BOUNDS.max_duration_ms) + Duration::from_secs(29);
        assert_eq!(a.begin_at("h", "f", BOUNDS, later), Ticket::NORMAL);
        let later = later + Duration::from_secs(2);
        let p2 = a.begin_at("h", "f", BOUNDS, later);
        assert!(p2.is_probe());
        assert_ne!(p1, p2);
        assert_eq!(TieringStats::get(&a.stats.probe_timeouts), 1);
        // The late report of the lost probe does not clear the new one.
        a.record_at("h", "f", p1, Ended::Ok, sample(40.0), later);
        assert_eq!(a.begin_at("h", "f", BOUNDS, later), Ticket::NORMAL);
        a.record_at("h", "f", p2, Ended::Ok, sample(40.0), later);
        assert!(a.begin_at("h", "f", BOUNDS, later).is_probe());
    }

    #[test]
    fn a_probe_hitting_a_limit_ends_safe_for_good() {
        let a = on();
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        let p = a.begin_at("h", "f", BOUNDS, now);
        let billed = a.record_at("h", "f", p, Ended::Limit, sample(10_000.0), now);
        assert_eq!(billed, 50.0);
        assert_eq!(
            a.phase("h", "f"),
            Some(Phase::Normal(NormalReason::SafeHitLimit))
        );
        // A failed (non-limit) probe only drops its sample.
        for _ in 0..4 {
            run(&a, "g", |_| 50.0, now);
        }
        let p = a.begin_at("h", "g", BOUNDS, now);
        a.record_at("h", "g", p, Ended::Failed, sample(1.0), now);
        assert_eq!(a.phase("h", "g"), Some(Phase::Learning));
        assert!(a.begin_at("h", "g", BOUNDS, now).is_probe());
    }

    #[test]
    fn drift_relearns_only_after_the_interval() {
        let a = on();
        let t0 = Instant::now();
        learn(&a, "f", 100.0, 80.0, t0);
        assert_eq!(a.phase("h", "f"), Some(Phase::Safe));
        // Safe gets 20 % slower, but too early: stays Safe.
        for _ in 0..40 {
            run(&a, "f", |_| 96.0, t0 + Duration::from_secs(60));
        }
        assert_eq!(a.phase("h", "f"), Some(Phase::Safe));
        // Within 15 %: no drift even later.
        let late = t0 + Duration::from_secs(700);
        learn(&a, "g", 100.0, 80.0, t0);
        for _ in 0..40 {
            run(&a, "g", |_| 90.0, late);
        }
        assert_eq!(a.phase("h", "g"), Some(Phase::Safe));
        // Late enough: the next Safe execution sees the drift.
        run(&a, "f", |_| 96.0, late);
        assert_eq!(a.phase("h", "f"), Some(Phase::Learning));
        assert_eq!(TieringStats::get(&a.stats.relearns), 1);
        // Learning again: Normal first (no warm-up again), then probes.
        let tickets = learn(&a, "f", 100.0, 120.0, late);
        let modes: Vec<_> = tickets[..3].iter().map(|t| t.mode).collect();
        assert_eq!(modes, [TierMode::Normal; 3]);
        assert!(tickets[3].is_probe());
        assert_eq!(
            a.phase("h", "f"),
            Some(Phase::Normal(NormalReason::SafeNotFaster))
        );
    }

    #[test]
    fn a_safe_execution_hitting_a_limit_turns_normal() {
        let a = on();
        let now = Instant::now();
        learn(&a, "f", 100.0, 80.0, now);
        let t = a.begin_at("h", "f", BOUNDS, now);
        assert_eq!(t, Ticket::SAFE);
        a.record_at("h", "f", t, Ended::Limit, sample(10_000.0), now);
        assert_eq!(
            a.phase("h", "f"),
            Some(Phase::Normal(NormalReason::SafeHitLimit))
        );
        assert_eq!(a.begin_at("h", "f", BOUNDS, now), Ticket::NORMAL);
    }

    /// A worker that polls often (no reads, ~10 ms, neutral) and sometimes
    /// scans (reads, seconds): the scans decide.
    #[test]
    fn the_class_with_the_most_cpu_decides() {
        let a = on();
        let now = Instant::now();
        let mut billed_scans = Vec::new();
        for i in 0..200 {
            let t = a.begin_at("h", "onWorker", BOUNDS, now);
            let scan = i % 5 == 4;
            let s = match (scan, t.mode) {
                (false, TierMode::Normal) => sample(10.0),
                (false, TierMode::Safe) => sample(10.2),
                // 2 MiB at 1000 ms/MiB Normal, 860 Safe.
                (true, TierMode::Normal) => Sample {
                    cpu_ms: 2000.0,
                    wall_ms: 2100.0,
                    read_bytes: 2 * MIB,
                },
                (true, TierMode::Safe) => Sample {
                    cpu_ms: 1720.0,
                    wall_ms: 1800.0,
                    read_bytes: 2 * MIB,
                },
            };
            let billed = a.record_at("h", "onWorker", t, Ended::Ok, s, now);
            if t.is_probe() && !scan {
                assert_eq!(
                    billed, 10.0,
                    "a slower idle probe is billed its Normal median"
                );
            }
            if scan {
                billed_scans.push(billed);
            }
        }
        assert_eq!(a.phase("h", "onWorker"), Some(Phase::Safe));
        let view = &a.snapshot()[0];
        assert!(view.reads);
        assert_eq!(view.learned_normal, Some(1000.0));
        assert_eq!(view.learned_safe, Some(860.0));
        assert!(TieringStats::get(&a.stats.probes) <= Tuning::default().max_probes as u64);
        assert!(billed_scans.iter().all(|b| *b <= 2000.0));
    }

    #[test]
    fn probes_without_enough_samples_give_up() {
        let a = AdaptiveSafe::new(
            true,
            Tuning {
                max_probes: 5,
                ..Tuning::default()
            },
        );
        let now = Instant::now();
        // Normal: heavy no-read runs; probes keep landing in the read class.
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        for _ in 0..10 {
            let t = a.begin_at("h", "f", BOUNDS, now);
            let s = if t.is_probe() {
                Sample {
                    cpu_ms: 5.0,
                    wall_ms: 6.0,
                    read_bytes: MIB,
                }
            } else {
                sample(50.0)
            };
            a.record_at("h", "f", t, Ended::Ok, s, now);
        }
        assert_eq!(
            a.phase("h", "f"),
            Some(Phase::Normal(NormalReason::Inconclusive))
        );
        assert_eq!(TieringStats::get(&a.stats.probes), 5);
    }

    #[test]
    fn lru_evicts_one_entry_at_a_time() {
        let a = AdaptiveSafe::new(
            true,
            Tuning {
                max_entries: 3,
                ..Tuning::default()
            },
        );
        let now = Instant::now();
        learn(&a, "a", 100.0, 80.0, now);
        run(&a, "b", |_| 1.0, now);
        run(&a, "c", |_| 1.0, now);
        run(&a, "a", |_| 80.0, now); // a used last
        run(&a, "d", |_| 1.0, now); // evicts b only
        let names: Vec<_> = a.snapshot().into_iter().map(|v| v.function).collect();
        assert_eq!(names, ["a", "c", "d"]);
        assert_eq!(a.phase("h", "a"), Some(Phase::Safe));
        assert_eq!(TieringStats::get(&a.stats.evictions), 1);
        // A report for an evicted key is ignored, billed as measured.
        assert_eq!(
            a.record_at("h", "b", Ticket::NORMAL, Ended::Ok, sample(5.0), now),
            5.0
        );
        assert_eq!(a.snapshot().len(), 3);
    }

    #[test]
    fn concurrent_workers_keep_one_probe_in_flight() {
        let a = std::sync::Arc::new(on());
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        let in_flight = std::sync::Arc::new(AtomicU64::new(0));
        let max = std::sync::Arc::new(AtomicU64::new(0));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (a, in_flight, max) = (a.clone(), in_flight.clone(), max.clone());
                std::thread::spawn(move || {
                    for _ in 0..200 {
                        let t = a.begin("h", "f", BOUNDS);
                        if t.is_probe() {
                            let n = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                            max.fetch_max(n, Ordering::SeqCst);
                            std::thread::yield_now();
                            in_flight.fetch_sub(1, Ordering::SeqCst);
                        }
                        let cpu = if t.mode == TierMode::Safe { 40.0 } else { 50.0 };
                        let billed = a.record("h", "f", t, Ended::Ok, sample(cpu));
                        assert!(billed <= 50.0);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(max.load(Ordering::SeqCst), 1);
        assert_eq!(a.phase("h", "f"), Some(Phase::Safe));
        assert_eq!(TieringStats::get(&a.stats.probes), 3);
    }
}
