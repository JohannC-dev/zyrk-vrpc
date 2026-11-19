//! Adaptive "Safe" mode: per `(bundle hash, function)` of this account's
//! process, run its executions in V8's efficiency mode when that is measured
//! to be faster.
//!
//! V8 flags are untouched ([`crate::engine::V8_FLAGS`]). The only knob is per
//! isolate and set before each execution:
//! - **Normal** = `Isolate::SetPriority(kUserBlocking)`, V8's default: what
//!   every execution did before this module;
//! - **Safe** = `Isolate::SetPriority(kUserVisible)`: V8's efficiency mode,
//!   which holds TurboFan back (functions stay in Maglev). Long scans
//!   OSR-compiled in each execution win, code that needs TurboFan loses:
//!   hence the learning.
//!
//! Switching between the two needs no cleanup (no code cache drop, no GC):
//! both run with the same process flags, so compiled code and code caches
//! stay valid.
//!
//! Learning, per key (numbers in [`Tuning`]):
//! - Samples are kept in two classes: executions that read history (cost =
//!   CPU per MiB read) and the others (cost = CPU). The class with the most
//!   CPU so far decides (a busy `onWorker` that scans, not its many idle
//!   polls); when that changes after a decision, the key is learned again
//!   (at most [`MAX_CLASS_SWITCHES`] times).
//! - A Safe sample is compared only with a Normal sample of the same size
//!   (arguments of about the same length, history reads within 10 %): the
//!   same wallet or the same poll, not a small one against a big one.
//! 1. Executions run Normal until the deciding class has [`Tuning::samples`]
//!    Normal samples (the first execution of a key is a warm-up, not
//!    sampled).
//! 2. Then Safe probes, one at a time per key (the others run Normal), while
//!    the deciding class's Normal median CPU is at least
//!    [`Tuning::min_cpu_ms`] (small functions stay Normal), only for
//!    arguments of a size Normal executions had, and only when the slowest
//!    of those used less than [`Tuning::limit_fraction`] of this execution's
//!    CPU and wall limits (a slower probe still finishes). A probe never
//!    reported (worker gone) is forgotten after the longest its execution
//!    could last; a key with a probe in flight is never evicted.
//!    Probes start only once the worker's isolate has the bundle's Safe copy
//!    (compiled after a run, unbilled); a run that compiled the bundle is no
//!    sample.
//! 3. A probe is billed at most what its same-size Normal run cost
//!    ([`Entry::bill`]); every other execution is billed as measured.
//! 4. With [`Tuning::pairs`] pairs of each order (Safe after Normal, Normal
//!    after Safe: a cost that changes from one run of the same work to the
//!    next cancels out) in the deciding class, the geometric mean of the two
//!    medians decides: Safe only if at most [`Tuning::win_ratio`]; ties and
//!    losses stay Normal (a new bundle version is a new key). Pairs far
//!    slower ([`Tuning::abort_ratio`]) or a probe hitting a limit end the
//!    learning at once (Normal). After [`Tuning::max_probes`] probes without
//!    enough pairs the key runs Normal for [`Tuning::drift_interval`], then
//!    learns on.
//! 5. A key decided Safe runs Normal for arguments of a size never run in
//!    Safe, or when this execution's limits are below twice its slowest Safe
//!    run of that size. It is learned again only on drift: the median
//!    Safe/Normal ratio of its Safe runs (against Normal runs of the same
//!    size) [`Tuning::drift_ratio`] above the learned one, after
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

/// Relearnings because the deciding class changed, per key at most.
pub const MAX_CLASS_SWITCHES: u32 = 2;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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
    /// Normal samples needed in the deciding class before probing.
    pub samples: usize,
    /// Safe/Normal pairs of each order needed in the deciding class.
    pub pairs: usize,
    /// Below this Normal median CPU a key is never probed.
    pub min_cpu_ms: f64,
    /// Probe only while the slowest Normal sample (CPU, wall) is below this
    /// fraction of the execution's limits.
    pub limit_fraction: f64,
    /// Safe is chosen when the median Safe/Normal ratio is at most this.
    pub win_ratio: f64,
    /// With 2 pairs of each order, all above this ratio: Normal at once.
    pub abort_ratio: f64,
    /// Probes of one round of learning at most; then the key runs Normal
    /// for [`Tuning::drift_interval`] and learns on (its pairs kept).
    pub max_probes: u32,
    /// A key decided Safe is learned again when its recent Safe median cost
    /// is above this times the learned one...
    pub drift_ratio: f64,
    /// ...at least this long after the decision...
    pub drift_interval: Duration,
    /// ...and after at least this many Safe executions.
    pub drift_runs: u64,
    /// A key decided Safe runs one execution in this many Normal (a
    /// control: the Normal baseline keeps up, drift shows).
    pub control_every: u64,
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
            pairs: 3,
            min_cpu_ms: 3.0,
            limit_fraction: 0.5,
            win_ratio: 0.93,
            abort_ratio: 1.5,
            max_probes: 32,
            drift_ratio: 1.15,
            drift_interval: Duration::from_secs(600),
            drift_runs: 32,
            control_every: 32,
            max_entries: 512,
            probe_grace: Duration::from_secs(30),
        }
    }
}

/// Values kept per window (medians are over these).
const WINDOW: usize = 7;
/// Normal samples kept per class (to find one of the same size).
const NORMALS: usize = 16;

/// Why a key stays Normal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalReason {
    /// Safe was not at least [`Tuning::win_ratio`] cheaper.
    SafeNotFaster,
    /// A Safe probe or execution hit a limit (for good).
    SafeHitLimit,
    /// [`Tuning::max_probes`] probes without enough pairs: Normal for
    /// [`Tuning::drift_interval`], then learning on.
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
    /// Length of the JSON arguments (with `read_bytes`, the size of the
    /// work: samples are compared at the same size).
    pub input_bytes: u64,
    /// The execution compiled the bundle (a new isolate): not a sample.
    pub compiled: bool,
}

impl Sample {
    /// Class index: 1 when the execution read history.
    fn class(&self) -> usize {
        usize::from(self.read_bytes > 0)
    }

    fn mib(&self) -> f64 {
        self.read_bytes as f64 / 1_048_576.0
    }

    /// CPU per MiB read when the execution read history, else CPU.
    fn cost(&self) -> f64 {
        if self.read_bytes > 0 {
            self.cpu_ms / self.mib()
        } else {
            self.cpu_ms
        }
    }

    /// Arguments of about the same length.
    fn same_input(&self, input_bytes: u64) -> bool {
        let (a, b) = (self.input_bytes, input_bytes);
        a.abs_diff(b) <= (a.max(b) / 50).max(16)
    }

    /// The same size of work as `other`.
    fn same_size(&self, other: &Sample) -> bool {
        let input = self.same_input(other.input_bytes);
        let (r, s) = (self.read_bytes as f64, other.read_bytes as f64);
        let reads = (r == 0.0 && s == 0.0) || (r > 0.0 && s > 0.0 && (r / s - 1.0).abs() <= 0.1);
        input && reads
    }
}

/// The limits of the execution about to start.
#[derive(Clone, Copy, Debug)]
pub struct ExecBounds {
    /// Length of the JSON arguments of the execution.
    pub input_bytes: u64,
    pub cpu_ms: u64,
    pub wall_ms: u64,
    /// Longest the execution can last (wall limit plus read waits given back).
    pub max_duration_ms: u64,
    /// The worker's isolate has the bundle's Safe copy compiled: without
    /// it, no Safe execution (it would compile inside a billed run).
    pub safe_ready: bool,
    /// The worker's isolate has the bundle's Normal copy (dropped while
    /// every key of the bundle runs Safe): without it, a key decided Safe
    /// runs its controls and held-back executions Safe and asks for it
    /// ([`AdaptiveSafe::uses_normal`]).
    pub normal_ready: bool,
}

fn median(values: impl Iterator<Item = f64>) -> Option<f64> {
    let mut v: Vec<f64> = values.collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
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
        median(self.0.iter().copied())
    }
}

/// Samples of one class.
#[derive(Default, Debug)]
struct Class {
    /// Recent Normal samples.
    normal: VecDeque<Sample>,
    /// Recent Safe probes, and whether a later Normal sample paired with it.
    probes: VecDeque<(Sample, bool)>,
    /// Safe/Normal cost ratios of same-size pairs (learning), Safe after
    /// Normal...
    after_normal: Window,
    /// ...and Normal after Safe: a cost that falls (or rises) from one run to
    /// the next of the same work cancels out between the two.
    after_safe: Window,
    /// Safe costs: of the probes (learning), then of Safe executions.
    safe: Window,
    /// CPU of its samples so far (which class decides).
    weight: f64,
}

fn push_bounded<T>(q: &mut VecDeque<T>, v: T) {
    if q.len() == NORMALS {
        q.pop_front();
    }
    q.push_back(v);
}

impl Class {
    fn pairs(&self) -> usize {
        self.after_normal.len() + self.after_safe.len()
    }

    /// Safe/Normal with at least `each` pairs of each order: the geometric
    /// mean of the two medians.
    fn ratio(&self, each: usize) -> Option<f64> {
        if self.after_normal.len() < each || self.after_safe.len() < each {
            return None;
        }
        Some((self.after_normal.median()? * self.after_safe.median()?).sqrt())
    }

    /// Every pair so far above `limit`.
    fn all_above(&self, limit: f64) -> bool {
        self.after_normal
            .0
            .iter()
            .chain(self.after_safe.0.iter())
            .all(|r| *r > limit)
    }

    fn normal_cost(&self) -> Option<f64> {
        median(self.normal.iter().map(Sample::cost))
    }

    fn normal_cpu(&self) -> Option<f64> {
        median(self.normal.iter().map(|s| s.cpu_ms))
    }

    /// The most recent Normal sample of the same size as `s`.
    fn matching(&self, s: &Sample) -> Option<&Sample> {
        self.normal.iter().rev().find(|n| n.same_size(s))
    }
}

#[derive(Debug)]
struct InFlight {
    id: u64,
    deadline: Instant,
}

#[derive(Debug)]
struct Learned {
    class: usize,
    /// Safe/Normal of the pairs ([`Class::ratio`]).
    ratio: Option<f64>,
    /// Median Safe cost of the probes.
    safe: Option<f64>,
    at: Instant,
}

#[derive(Debug)]
struct Entry {
    phase: Phase,
    /// First successful execution seen (its sample is skipped: lazy compile).
    warm: bool,
    classes: [Class; 2],
    probe: Option<InFlight>,
    /// The last execution begun was a probe: the next one is Normal (pairs
    /// of both orders).
    after_probe: bool,
    probes: u32,
    /// Probes whose execution fell in the deciding class (the budget).
    deciding_probes: u32,
    /// Normal samples when probing began: Normal executions during the
    /// learning are billed at most what these cost at the same size.
    baseline: Vec<Sample>,
    /// A Safe execution ran for lack of the Normal copy where Normal was
    /// wanted: the workers compile it again.
    normal_wanted: bool,
    learned: Option<Learned>,
    class_switches: u32,
    /// Safe executions since the decision.
    safe_runs: u64,
    /// Safe-eligible executions since the last Normal control.
    since_control: u64,
    last_used: u64,
}

impl Entry {
    fn new() -> Self {
        Self {
            phase: Phase::Learning,
            warm: false,
            classes: Default::default(),
            probe: None,
            after_probe: false,
            probes: 0,
            deciding_probes: 0,
            baseline: Vec::new(),
            normal_wanted: false,
            learned: None,
            class_switches: 0,
            safe_runs: 0,
            since_control: 0,
            last_used: 0,
        }
    }

    /// Normal samples (both classes) with arguments of `input_bytes`.
    fn normal_same_input(&self, input_bytes: u64) -> impl Iterator<Item = &Sample> {
        self.classes
            .iter()
            .flat_map(|c| c.normal.iter())
            .filter(move |n| n.same_input(input_bytes))
    }

    /// Safe samples (probes, then Safe executions) with arguments of
    /// `input_bytes`.
    fn safe_same_input(&self, input_bytes: u64) -> impl Iterator<Item = &Sample> {
        self.classes
            .iter()
            .flat_map(|c| c.probes.iter().map(|(p, _)| p))
            .filter(move |n| n.same_input(input_bytes))
    }

    /// The CPU to bill for a probe (`ticket`) that used `s.cpu_ms`: at most
    /// what its same-size Normal run cost (same arguments length, reads
    /// within 10 %, scaled by the MiB read); as measured without one. Every
    /// other execution as measured (Safe is learned faster: it costs less
    /// by itself).
    fn bill(&self, ticket: Ticket, s: &Sample) -> f64 {
        let at_size = |cost: f64| cost * if s.read_bytes > 0 { s.mib() } else { 1.0 };
        // While learning, never more than before it: what this size cost
        // before probing began (Normal runs between probes and probes).
        let before = (self.phase == Phase::Learning)
            .then(|| {
                median(
                    self.baseline
                        .iter()
                        .filter(|b| b.same_size(s))
                        .map(Sample::cost),
                )
            })
            .flatten()
            .map(at_size);
        let today = match ticket.mode {
            TierMode::Normal => before,
            TierMode::Safe if ticket.is_probe() => {
                let matched = self.classes[s.class()]
                    .matching(s)
                    .map(|n| at_size(n.cost()));
                match (matched, before) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                }
            }
            TierMode::Safe => None,
        };
        today.map_or(s.cpu_ms, |t| s.cpu_ms.min(t))
    }

    /// Normal samples enough to probe: [`Tuning::samples`] in the deciding
    /// class, its median CPU at least [`Tuning::min_cpu_ms`].
    fn probe_ready(&self, t: &Tuning) -> bool {
        let deciding = &self.classes[self.deciding()];
        deciding.normal.len() >= t.samples
            && deciding.normal_cpu().is_some_and(|m| m >= t.min_cpu_ms)
    }

    /// The class with the most CPU so far.
    fn deciding(&self) -> usize {
        usize::from(self.classes[1].weight > self.classes[0].weight)
    }

    /// Learns again (the warm-up and the weights kept); `keep_normal` keeps
    /// the Normal samples as the baseline.
    fn relearn(&mut self, keep_normal: bool) {
        self.phase = Phase::Learning;
        for c in &mut self.classes {
            if !keep_normal {
                c.normal.clear();
            }
            c.probes.clear();
            c.after_normal = Window::default();
            c.after_safe = Window::default();
            c.safe = Window::default();
        }
        self.probe = None;
        self.probes = 0;
        self.deciding_probes = 0;
        self.baseline.clear();
        self.learned = None;
        self.safe_runs = 0;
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
    pub pairs: usize,
    pub probes: u32,
    /// At the decision: Safe/Normal of the pairs ([`Class::ratio`]).
    pub learned_ratio: Option<f64>,
}

/// Counters, for tests, benches and logs.
#[derive(Debug, Default)]
pub struct TieringStats {
    /// `SetPriority` calls made by the workers.
    pub set_priority_calls: AtomicU64,
    pub runs_safe: AtomicU64,
    /// Executions of a key decided Safe run Normal: a size not seen in
    /// Safe, or limits below twice its slowest Safe run.
    pub safe_held_back: AtomicU64,
    /// Normal control executions of keys decided Safe
    /// ([`Tuning::control_every`]).
    pub controls: AtomicU64,
    pub probes: AtomicU64,
    pub probe_timeouts: AtomicU64,
    /// Safe copies of bundles compiled by workers after executions.
    pub safe_copies_compiled: AtomicU64,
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

/// Heads or tails from `n` (splitmix64): deterministic, unrelated to the
/// period of a key's calls.
fn coin(n: u64) -> bool {
    let mut z = n.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (z ^ (z >> 31)) & 1 == 0
}

fn short(hash: &str) -> &str {
    &hash[..hash.len().min(12)]
}

fn fmt(v: Option<f64>) -> String {
    v.map_or_else(|| "-".into(), |v| format!("{v:.3}"))
}

/// One line on the sandbox's stderr (relayed to the service's log).
fn log(entry: &Entry, code_hash: &str, function: &str, what: &str) {
    let class = entry.learned.as_ref().map_or(entry.deciding(), |l| l.class);
    let c = &entry.classes[class];
    eprintln!(
        "funrun-sandbox: adaptive-safe {} {function}: {what} (normal {}, safe {} {}, safe/normal {} = {} after Normal x {} after Safe, {}+{} pairs, {} probes)",
        short(code_hash),
        fmt(c.normal_cost()),
        fmt(entry
            .learned
            .as_ref()
            .and_then(|l| l.safe)
            .or(c.safe.median())),
        if class == 1 {
            "CPU ms per MiB read"
        } else {
            "CPU ms"
        },
        fmt(entry.learned.as_ref().and_then(|l| l.ratio).or(c.ratio(1))),
        fmt(c.after_normal.median()),
        fmt(c.after_safe.median()),
        c.after_normal.len(),
        c.after_safe.len(),
        entry.probes,
    );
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
            // One entry at a time: the least recently used, not one with a
            // probe in flight (its report bills it).
            let oldest = |probing: bool| {
                state
                    .keys
                    .iter()
                    .filter(|(_, e)| probing || e.probe.is_none())
                    .min_by_key(|(_, e)| e.last_used)
                    .map(|(k, _)| k.clone())
            };
            if let Some(oldest) = oldest(false).or_else(|| oldest(true)) {
                state.keys.remove(&oldest);
                self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
        let entry = state.keys.entry(key).or_insert_with(Entry::new);
        entry.last_used = tick;
        match entry.phase {
            Phase::Safe => {
                // Only at a size seen in Safe, with room: twice its slowest.
                let (mut seen, mut cpu, mut wall) = (false, 0.0f64, 0.0f64);
                for p in entry.safe_same_input(bounds.input_bytes) {
                    seen = true;
                    cpu = cpu.max(p.cpu_ms);
                    wall = wall.max(p.wall_ms);
                }
                let hold_back =
                    !seen || 2.0 * cpu > bounds.cpu_ms as f64 || 2.0 * wall > bounds.wall_ms as f64;
                if !bounds.safe_ready || (hold_back && bounds.normal_ready) {
                    self.stats.safe_held_back.fetch_add(1, Ordering::Relaxed);
                    return Ticket::NORMAL;
                }
                if hold_back {
                    // No Normal copy here: Safe this time, the copy is
                    // compiled after the run.
                    entry.normal_wanted = true;
                } else {
                    entry.since_control += 1;
                    if entry.since_control >= t.control_every && bounds.normal_ready {
                        entry.since_control = 0;
                        self.stats.controls.fetch_add(1, Ordering::Relaxed);
                        return Ticket::NORMAL;
                    }
                }
                self.stats.runs_safe.fetch_add(1, Ordering::Relaxed);
                return Ticket::SAFE;
            }
            Phase::Normal(NormalReason::Inconclusive)
                if entry
                    .learned
                    .as_ref()
                    .is_some_and(|l| now.duration_since(l.at) >= t.drift_interval) =>
            {
                entry.phase = Phase::Learning;
                entry.probes = 0;
                entry.deciding_probes = 0;
                entry.learned = None;
            }
            Phase::Normal(_) => return Ticket::NORMAL,
            Phase::Learning => {}
        }
        // At least one Normal execution after a probe, then a coin: both
        // orders of pairs, whatever the period of the calls.
        let after_probe = std::mem::take(&mut entry.after_probe);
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
        if after_probe || !coin(tick) || !bounds.safe_ready || !entry.probe_ready(t) {
            return Ticket::NORMAL;
        }
        // Only with Normal samples of the same arguments size, all below
        // half of this execution's limits.
        let (mut seen, mut cpu, mut wall) = (false, 0.0f64, 0.0f64);
        for n in entry.normal_same_input(bounds.input_bytes) {
            seen = true;
            cpu = cpu.max(n.cpu_ms);
            wall = wall.max(n.wall_ms);
        }
        if !seen
            || cpu >= t.limit_fraction * bounds.cpu_ms as f64
            || wall >= t.limit_fraction * bounds.wall_ms as f64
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
        if entry.baseline.is_empty() {
            entry.baseline = entry
                .classes
                .iter()
                .flat_map(|c| c.normal.iter().copied())
                .collect();
        }
        entry.probes += 1;
        entry.after_probe = true;
        self.stats.probes.fetch_add(1, Ordering::Relaxed);
        self.stats.runs_safe.fetch_add(1, Ordering::Relaxed);
        Ticket {
            mode: TierMode::Safe,
            probe: id,
        }
    }

    /// What the execution of `ticket` measured; returns the CPU to bill
    /// (`sample.cpu_ms`, or less for a probe slower than Normal would have
    /// been).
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
        let mut guard = self.lock();
        let Some(entry) = guard
            .keys
            .get_mut(&(code_hash.to_string(), function.to_string()))
        else {
            // Evicted meanwhile (never with a probe in flight): nothing to
            // learn, no baseline: as measured.
            return sample.cpu_ms;
        };
        let billed = entry.bill(ticket, &sample);
        if billed < sample.cpu_ms {
            self.stats
                .probe_unbilled_us
                .fetch_add(((sample.cpu_ms - billed) * 1e3) as u64, Ordering::Relaxed);
        }
        if ticket.is_probe() && entry.probe.as_ref().is_some_and(|p| p.id == ticket.probe) {
            entry.probe = None;
        }
        self.learn(entry, code_hash, function, ticket, ended, sample, now);
        billed
    }

    #[allow(clippy::too_many_arguments)]
    fn learn(
        &self,
        entry: &mut Entry,
        code_hash: &str,
        function: &str,
        ticket: Ticket,
        ended: Ended,
        sample: Sample,
        now: Instant,
    ) {
        let t = &self.tuning;
        let log = |entry: &Entry, what: &str| log(entry, code_hash, function, what);
        if ticket.mode == TierMode::Safe && ended == Ended::Limit {
            if entry.phase != Phase::Normal(NormalReason::SafeHitLimit) {
                entry.phase = Phase::Normal(NormalReason::SafeHitLimit);
                entry.probe = None;
                self.stats.decided_normal.fetch_add(1, Ordering::Relaxed);
                log(entry, "Normal for good (a Safe execution hit a limit)");
            }
            return;
        }
        if ended != Ended::Ok {
            return;
        }
        if !entry.warm {
            entry.warm = true;
            return;
        }
        if sample.compiled {
            return;
        }
        let class = sample.class();
        entry.classes[class].weight += sample.cpu_ms;
        match (ticket.mode, entry.phase) {
            (TierMode::Normal, Phase::Learning | Phase::Normal(_)) => {
                let learning = entry.phase == Phase::Learning;
                let c = &mut entry.classes[class];
                if learning
                    && let Some(probe) = c
                        .probes
                        .iter_mut()
                        .rev()
                        .find(|(p, paired)| !paired && p.same_size(&sample))
                {
                    probe.1 = true;
                    let ratio = probe.0.cost() / sample.cost();
                    c.after_safe.push(ratio);
                }
                push_bounded(&mut c.normal, sample);
                if learning && self.decide(entry, code_hash, function, false, now) {
                    return;
                }
            }
            (TierMode::Safe, Phase::Learning) if ticket.is_probe() => {
                if class == entry.deciding() {
                    entry.deciding_probes += 1;
                }
                let c = &mut entry.classes[class];
                c.safe.push(sample.cost());
                if let Some(n) = c.matching(&sample) {
                    let ratio = sample.cost() / n.cost();
                    c.after_normal.push(ratio);
                }
                push_bounded(&mut c.probes, (sample, false));
                if self.decide(entry, code_hash, function, true, now) {
                    return;
                }
            }
            (mode, Phase::Safe) if !ticket.is_probe() => {
                if mode == TierMode::Safe {
                    entry.safe_runs += 1;
                } else {
                    entry.normal_wanted = false;
                }
                let Some(learned) = &entry.learned else {
                    return;
                };
                let (at, learned_ratio) = (learned.at, learned.ratio);
                let c = &mut entry.classes[class];
                // Drift: Safe against Normal at the same size (so larger
                // work is no drift), from Safe runs and from the Normal
                // ones (held back, controls), which keep the baseline.
                let ratio = if mode == TierMode::Safe {
                    let r = c.matching(&sample).map(|n| sample.cost() / n.cost());
                    push_bounded(&mut c.probes, (sample, true));
                    r
                } else {
                    let r = c
                        .probes
                        .iter()
                        .rev()
                        .find(|(p, _)| p.same_size(&sample))
                        .map(|(p, _)| p.cost() / sample.cost());
                    push_bounded(&mut c.normal, sample);
                    r
                };
                let Some(ratio) = ratio else {
                    return;
                };
                c.safe.push(ratio);
                if let Some(learned_ratio) = learned_ratio {
                    let recent = c.safe.median().unwrap_or(0.0);
                    if c.safe.len() >= t.samples
                        && recent > t.drift_ratio * learned_ratio
                        && entry.safe_runs >= t.drift_runs
                        && now.duration_since(at) >= t.drift_interval
                    {
                        eprintln!(
                            "funrun-sandbox: adaptive-safe {} {function}: Safe drifted (safe/normal {} -> {}), learning again",
                            short(code_hash),
                            fmt(Some(learned_ratio)),
                            fmt(Some(recent)),
                        );
                        entry.relearn(false);
                        self.stats.relearns.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
            }
            // A late sample from an earlier phase: not used.
            _ => {}
        }
        // Decided on one class, the other one now has the most CPU.
        if let Some(learned) = &entry.learned
            && entry.phase != Phase::Normal(NormalReason::SafeHitLimit)
            && learned.class != entry.deciding()
            && entry.class_switches < MAX_CLASS_SWITCHES
        {
            entry.class_switches += 1;
            entry.relearn(true);
            self.stats.relearns.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "funrun-sandbox: adaptive-safe {} {function}: executions {} history now take the most CPU, learning again",
                short(code_hash),
                if entry.deciding() == 1 {
                    "reading"
                } else {
                    "not reading"
                },
            );
        }
    }

    /// After a new pair or probe in learning: decides when it can (`true`).
    fn decide(
        &self,
        entry: &mut Entry,
        code_hash: &str,
        function: &str,
        probe: bool,
        now: Instant,
    ) -> bool {
        let t = &self.tuning;
        let deciding = entry.deciding();
        let c = &entry.classes[deciding];
        let phase = if c.ratio(2).is_some() && c.all_above(t.abort_ratio) {
            Phase::Normal(NormalReason::SafeNotFaster)
        } else if let Some(ratio) = c.ratio(t.pairs) {
            if ratio <= t.win_ratio {
                Phase::Safe
            } else {
                Phase::Normal(NormalReason::SafeNotFaster)
            }
        } else if probe
            && (entry.deciding_probes >= t.max_probes || entry.probes >= 4 * t.max_probes)
        {
            Phase::Normal(NormalReason::Inconclusive)
        } else {
            return false;
        };
        entry.learned = Some(Learned {
            class: deciding,
            ratio: c.ratio(1),
            safe: c.safe.median(),
            at: now,
        });
        entry.phase = phase;
        entry.probe = None;
        entry.safe_runs = 0;
        entry.baseline.clear();
        if phase != Phase::Normal(NormalReason::Inconclusive) {
            entry.classes[deciding].safe = Window::default();
        }
        if phase == Phase::Safe {
            self.stats.decided_safe.fetch_add(1, Ordering::Relaxed);
            log(entry, code_hash, function, "Safe");
        } else {
            self.stats.decided_normal.fetch_add(1, Ordering::Relaxed);
            log(entry, code_hash, function, "Normal");
        }
        true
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
                    normal_cost: c.normal_cost(),
                    safe_cost: e.learned.as_ref().and_then(|l| l.safe).or(c.safe.median()),
                    normal_samples: c.normal.len(),
                    pairs: c.pairs(),
                    probes: e.probes,
                    learned_ratio: e.learned.as_ref().and_then(|l| l.ratio),
                }
            })
            .collect();
        out.sort_by(|a, b| (&a.code_hash, &a.function).cmp(&(&b.code_hash, &b.function)));
        out
    }

    /// Some key of bundle `code_hash` runs Safe or probes it: the workers
    /// keep a Safe copy of the bundle compiled (`crate::worker`).
    pub fn uses_safe(&self, code_hash: &str) -> bool {
        if !self.enabled {
            return false;
        }
        if self.forced.is_some() {
            return self.forced == Some(TierMode::Safe);
        }
        let t = &self.tuning;
        self.lock().keys.iter().any(|((h, _), e)| {
            h == code_hash
                && (e.phase == Phase::Safe || (e.phase == Phase::Learning && e.probe_ready(t)))
        })
    }

    /// Some key of bundle `code_hash` needs the bundle's Normal copy: not
    /// decided Safe, or decided Safe but asking for it. With none, the
    /// workers drop it (memory: one copy of the bundle per isolate).
    pub fn uses_normal(&self, code_hash: &str) -> bool {
        if !self.enabled || self.forced.is_some() {
            return self.forced != Some(TierMode::Safe);
        }
        let mut keys = 0;
        let used = self.lock().keys.iter().any(|((h, _), e)| {
            if h != code_hash {
                return false;
            }
            keys += 1;
            e.phase != Phase::Safe || e.normal_wanted
        });
        used || keys == 0
    }

    /// Some key of bundle `code_hash` is decided Safe.
    pub fn decided_safe(&self, code_hash: &str) -> bool {
        self.enabled
            && (self.forced == Some(TierMode::Safe)
                || self
                    .lock()
                    .keys
                    .iter()
                    .any(|((h, _), e)| h == code_hash && e.phase == Phase::Safe))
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
        input_bytes: 100,
        cpu_ms: 10_000,
        wall_ms: 60_000,
        max_duration_ms: 60_000,
        safe_ready: true,
        normal_ready: true,
    };
    const MIB: u64 = 1_048_576;

    fn sample(cpu_ms: f64) -> Sample {
        Sample {
            cpu_ms,
            wall_ms: cpu_ms + 1.0,
            read_bytes: 0,
            input_bytes: 100,
            compiled: false,
        }
    }

    fn reads(cpu_ms: f64, read_bytes: u64) -> Sample {
        Sample {
            read_bytes,
            ..sample(cpu_ms)
        }
    }

    /// Default tuning without Normal controls (tests that count modes).
    fn on() -> AdaptiveSafe {
        AdaptiveSafe::new(
            true,
            Tuning {
                control_every: u64::MAX,
                ..Tuning::default()
            },
        )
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
        (0..60)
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

    /// Begins executions (not reported: Normal ones leave nothing behind)
    /// until one is a probe.
    fn next_probe(a: &AdaptiveSafe, f: &str, bounds: ExecBounds, now: Instant) -> Ticket {
        for _ in 0..64 {
            let t = a.begin_at("h", f, bounds, now);
            if t.is_probe() {
                return t;
            }
        }
        panic!("no probe");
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
    fn needs_three_pairs_of_each_order_and_learns_safe() {
        let a = on();
        let now = Instant::now();
        let tickets = learn(&a, "scan", 100.0, 80.0, now);
        // Warm-up + 3 Normal samples first.
        assert!(tickets[..4].iter().all(|t| *t == Ticket::NORMAL));
        // Never two probes in a row.
        assert!(
            tickets
                .windows(2)
                .all(|w| !(w[0].is_probe() && w[1].is_probe()))
        );
        let decided = tickets.iter().position(|t| *t == Ticket::SAFE).unwrap();
        assert!(tickets[decided..].iter().all(|t| *t == Ticket::SAFE));
        let probes = TieringStats::get(&a.stats.probes);
        assert!((3..=6).contains(&probes), "{probes}");
        assert_eq!(a.phase("h", "scan"), Some(Phase::Safe));
        let view = &a.snapshot()[0];
        assert!((view.learned_ratio.unwrap() - 0.8).abs() < 1e-12);
        assert_eq!(view.safe_cost, Some(80.0));
    }

    /// A cost that falls on each repetition of the same work (warm caches)
    /// does not make Safe look faster: the two orders of pairs cancel it.
    #[test]
    fn order_effects_cancel_out() {
        let a = on();
        let now = Instant::now();
        for i in 1..=80 {
            // Each run of the same work 1 % cheaper than the one before,
            // Safe exactly as fast as Normal.
            run(&a, "f", |_| 100.0 * 0.99f64.powi(i), now);
        }
        let view = &a.snapshot()[0];
        assert_eq!(
            view.phase,
            Phase::Normal(NormalReason::SafeNotFaster),
            "{view:?}"
        );
        assert!((view.learned_ratio.unwrap() - 1.0).abs() < 0.01, "{view:?}");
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
    fn far_slower_first_pairs_end_learning() {
        let a = on();
        let now = Instant::now();
        learn(&a, "backtest", 100.0, 160.0, now);
        assert_eq!(
            a.phase("h", "backtest"),
            Some(Phase::Normal(NormalReason::SafeNotFaster))
        );
        // Two pairs of each order: two probes.
        assert_eq!(TieringStats::get(&a.stats.probes), 2);
    }

    /// Different wallets: a probe is compared with the same wallet only.
    #[test]
    fn pairs_are_of_the_same_size() {
        let a = on();
        let now = Instant::now();
        // Wallet w reads w MiB; Normal costs 100 ms/MiB on small wallets and
        // 20 on big ones; Safe is 10 % slower on each.
        let cost = |w: u64, m: TierMode| {
            let base = if w < 3 { 100.0 } else { 20.0 };
            base * w as f64 * if m == TierMode::Safe { 1.1 } else { 1.0 }
        };
        for _ in 0..12 {
            for w in 1..=5u64 {
                let t = a.begin_at("h", "backtest", BOUNDS, now);
                let s = reads(cost(w, t.mode), w * MIB);
                let billed = a.record_at("h", "backtest", t, Ended::Ok, s, now);
                assert!(billed <= s.cpu_ms);
            }
        }
        let view = &a.snapshot()[0];
        assert_eq!(
            view.phase,
            Phase::Normal(NormalReason::SafeNotFaster),
            "{view:?}"
        );
        assert!((view.learned_ratio.unwrap() - 1.1).abs() < 1e-9, "{view:?}");
    }

    #[test]
    fn probes_are_billed_at_most_what_normal_costs() {
        let a = on();
        let now = Instant::now();
        let mut probes = 0;
        for _ in 0..40 {
            let (t, billed) = run(
                &a,
                "slow",
                |m| if m == TierMode::Safe { 120.0 } else { 100.0 },
                now,
            );
            probes += u64::from(t.is_probe());
            assert_eq!(billed, 100.0);
        }
        assert!(probes >= 3);
        assert_eq!(
            TieringStats::get(&a.stats.probe_unbilled_us),
            probes * 20_000
        );
        // Faster probes are billed as measured.
        let a = on();
        for _ in 0..40 {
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
        // A probe whose reads match no Normal sample: as measured.
        let a = on();
        for cpu in [100.0, 100.0, 130.0, 100.0] {
            let t = a.begin_at("h", "scan", BOUNDS, now);
            a.record_at("h", "scan", t, Ended::Ok, reads(cpu, MIB), now);
        }
        let t = next_probe(&a, "scan", BOUNDS, now);
        assert_eq!(
            a.record_at("h", "scan", t, Ended::Ok, reads(500.0, 4 * MIB), now),
            500.0
        );
    }

    #[test]
    fn no_probe_near_the_limits() {
        let a = on();
        let now = Instant::now();
        let bounds = |cpu_ms| ExecBounds {
            input_bytes: 100,
            cpu_ms,
            wall_ms: 60_000,
            max_duration_ms: 60_000,
            safe_ready: true,
            normal_ready: true,
        };
        for _ in 0..20 {
            let t = a.begin_at("h", "big", bounds(100), now);
            assert_eq!(t, Ticket::NORMAL);
            a.record_at("h", "big", t, Ended::Ok, sample(70.0), now);
        }
        // Below 50 % of the CPU limit: probed...
        let t = next_probe(&a, "big", bounds(141), now);
        a.record_at("h", "big", t, Ended::Failed, sample(1.0), now);
        // ...but one slow Normal sample (76 ms >= 70.5) is enough to hold back.
        a.record_at("h", "big", Ticket::NORMAL, Ended::Ok, sample(76.0), now);
        for _ in 0..20 {
            assert_eq!(a.begin_at("h", "big", bounds(141), now), Ticket::NORMAL);
        }
        let wall_tight = ExecBounds {
            input_bytes: 100,
            cpu_ms: 10_000,
            wall_ms: 150,
            max_duration_ms: 150,
            safe_ready: true,
            normal_ready: true,
        };
        for _ in 0..20 {
            assert_eq!(a.begin_at("h", "big", wall_tight, now), Ticket::NORMAL);
        }
        next_probe(&a, "big", BOUNDS, now);
    }

    #[test]
    fn one_probe_at_a_time_and_lost_probes_time_out() {
        let a = on();
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        let p1 = next_probe(&a, "f", BOUNDS, now);
        // Others run Normal while it is in flight.
        for _ in 0..20 {
            let n = a.begin_at("h", "f", BOUNDS, now);
            assert_eq!(n, Ticket::NORMAL);
            a.record_at("h", "f", n, Ended::Ok, sample(50.0), now);
        }
        // Its worker never reports: after its longest duration, a new probe.
        let later = now + Duration::from_millis(BOUNDS.max_duration_ms) + Duration::from_secs(29);
        for _ in 0..20 {
            assert_eq!(a.begin_at("h", "f", BOUNDS, later), Ticket::NORMAL);
        }
        let later = later + Duration::from_secs(2);
        let p2 = next_probe(&a, "f", BOUNDS, later);
        assert_ne!(p1, p2);
        assert_eq!(TieringStats::get(&a.stats.probe_timeouts), 1);
        // The late report of the lost probe does not clear the new one.
        a.record_at("h", "f", p1, Ended::Ok, sample(40.0), later);
        for _ in 0..20 {
            assert_eq!(a.begin_at("h", "f", BOUNDS, later), Ticket::NORMAL);
        }
        a.record_at("h", "f", p2, Ended::Ok, sample(40.0), later);
        next_probe(&a, "f", BOUNDS, later);
    }

    #[test]
    fn a_probe_hitting_a_limit_ends_safe_for_good() {
        let a = on();
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "f", |_| 50.0, now);
        }
        let p = next_probe(&a, "f", BOUNDS, now);
        // Billed what its same-size Normal run cost (the worker reports the
        // failure as retryable: `safe_mode_limit`).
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
        let p = next_probe(&a, "g", BOUNDS, now);
        a.record_at("h", "g", p, Ended::Failed, sample(1.0), now);
        assert_eq!(a.phase("h", "g"), Some(Phase::Learning));
        next_probe(&a, "g", BOUNDS, now);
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
        assert!(tickets[..3].iter().all(|t| *t == Ticket::NORMAL));
        assert!(tickets.iter().any(|t| t.is_probe()));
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

    /// A worker that polls (no reads, ~10 ms, neutral) long before it scans
    /// (reads, seconds, Safe faster): learned Normal on the polls, then
    /// again on the scans once they take the most CPU.
    #[test]
    fn the_class_with_the_most_cpu_decides() {
        let a = on();
        let now = Instant::now();
        let exec = |scan: bool| {
            let t = a.begin_at("h", "onWorker", BOUNDS, now);
            let s = match (scan, t.mode) {
                (false, TierMode::Normal) => sample(10.0),
                (false, TierMode::Safe) => sample(10.2),
                // 2 MiB at 1000 ms/MiB Normal, 860 Safe.
                (true, TierMode::Normal) => reads(2000.0, 2 * MIB),
                (true, TierMode::Safe) => reads(1720.0, 2 * MIB),
            };
            let billed = a.record_at("h", "onWorker", t, Ended::Ok, s, now);
            if t.is_probe() {
                assert!(billed <= if scan { 2000.0 } else { 10.0 });
            }
        };
        for _ in 0..60 {
            exec(false);
        }
        assert_eq!(
            a.phase("h", "onWorker"),
            Some(Phase::Normal(NormalReason::SafeNotFaster))
        );
        for i in 0..200 {
            exec(i % 3 == 0);
        }
        assert_eq!(
            a.phase("h", "onWorker"),
            Some(Phase::Safe),
            "{:?}",
            a.snapshot()
        );
        let view = &a.snapshot()[0];
        assert!(view.reads);
        assert!((view.learned_ratio.unwrap() - 0.86).abs() < 1e-9);
        assert_eq!(TieringStats::get(&a.stats.relearns), 1);
    }

    #[test]
    fn probes_without_enough_pairs_give_up() {
        let a = AdaptiveSafe::new(
            true,
            Tuning {
                max_probes: 5,
                ..Tuning::default()
            },
        );
        let now = Instant::now();
        // Same arguments, every execution reads 20 % more: no pair.
        let mut bytes = MIB as f64;
        for _ in 0..80u64 {
            let t = a.begin_at("h", "f", BOUNDS, now);
            bytes *= 1.2;
            let s = reads(50.0, bytes as u64);
            let billed = a.record_at("h", "f", t, Ended::Ok, s, now);
            // No same-size Normal run: as measured.
            assert_eq!(billed, 50.0);
        }
        assert_eq!(
            a.phase("h", "f"),
            Some(Phase::Normal(NormalReason::Inconclusive))
        );
        assert_eq!(TieringStats::get(&a.stats.probes), 5);
        // Normal for a while, then learning on (with what it has).
        let later = now + Duration::from_secs(599);
        for _ in 0..20 {
            assert_eq!(a.begin_at("h", "f", BOUNDS, later), Ticket::NORMAL);
        }
        let later = now + Duration::from_secs(600);
        next_probe(&a, "f", BOUNDS, later);
        assert_eq!(a.phase("h", "f"), Some(Phase::Learning));
    }

    /// Arguments of a size no Normal execution had: never a probe.
    #[test]
    fn unseen_sizes_are_never_probed() {
        let a = on();
        let now = Instant::now();
        for _ in 0..10 {
            run(&a, "f", |_| 50.0, now);
        }
        let unseen = ExecBounds {
            input_bytes: 5_000,
            ..BOUNDS
        };
        for _ in 0..50 {
            assert_eq!(a.begin_at("h", "f", unseen, now), Ticket::NORMAL);
        }
        next_probe(&a, "f", BOUNDS, now);
    }

    /// The limits of this execution, not of earlier ones: a probe only when
    /// the slowest Normal run of its size used under half of them.
    #[test]
    fn probes_respect_this_executions_limits() {
        let a = on();
        let now = Instant::now();
        for cpu in [50.0, 50.0, 50.0, 90.0] {
            let t = a.begin_at("h", "f", BOUNDS, now);
            a.record_at("h", "f", t, Ended::Ok, sample(cpu), now);
        }
        let shared = ExecBounds {
            cpu_ms: 180,
            ..BOUNDS
        };
        for _ in 0..50 {
            assert_eq!(a.begin_at("h", "f", shared, now), Ticket::NORMAL);
        }
        next_probe(
            &a,
            "f",
            ExecBounds {
                cpu_ms: 181,
                ..BOUNDS
            },
            now,
        );
    }

    /// A key decided Safe is billed as measured, however heavy: only probes
    /// are discounted.
    #[test]
    fn decided_safe_runs_are_billed_as_measured() {
        let a = on();
        let now = Instant::now();
        learn(&a, "f", 100.0, 80.0, now);
        assert_eq!(a.phase("h", "f"), Some(Phase::Safe));
        for cpu in [130.0, 70.0, 4_500_000.0] {
            let t = a.begin_at("h", "f", BOUNDS, now);
            assert_eq!(t, Ticket::SAFE);
            assert_eq!(a.record_at("h", "f", t, Ended::Ok, sample(cpu), now), cpu);
        }
    }

    /// Held-back and control Normal runs of a key decided Safe keep its
    /// Normal baseline; one in [`Tuning::control_every`] runs Normal.
    #[test]
    fn decided_safe_keys_run_normal_controls() {
        let a = AdaptiveSafe::new(true, Tuning::default());
        const CONTROL_EVERY: u64 = 32;
        let now = Instant::now();
        learn(&a, "f", 100.0, 80.0, now);
        let controls = TieringStats::get(&a.stats.controls);
        let mut normal = 0;
        for _ in 0..(CONTROL_EVERY * 3) {
            let (t, _) = run(
                &a,
                "f",
                |m| if m == TierMode::Safe { 80.0 } else { 100.0 },
                now,
            );
            normal += u64::from(t == Ticket::NORMAL);
        }
        assert_eq!(normal, 3);
        assert_eq!(TieringStats::get(&a.stats.controls), controls + 3);
        // Normal got slower at the same size: the baseline follows (the
        // drift window gets Safe/Normal ratios of 80/150).
        for _ in 0..(CONTROL_EVERY * 16) {
            run(
                &a,
                "f",
                |m| if m == TierMode::Safe { 80.0 } else { 150.0 },
                now,
            );
        }
        let view = &a.snapshot()[0];
        assert_eq!(view.normal_cost, Some(150.0), "{view:?}");
    }

    /// Without the bundle's Safe copy on this isolate: no probe, no Safe run.
    #[test]
    fn nothing_runs_safe_before_the_copy_is_compiled() {
        let a = on();
        let now = Instant::now();
        let cold = ExecBounds {
            safe_ready: false,
            ..BOUNDS
        };
        for _ in 0..40 {
            let t = a.begin_at("h", "f", cold, now);
            assert_eq!(t, Ticket::NORMAL);
            a.record_at("h", "f", t, Ended::Ok, sample(50.0), now);
        }
        assert!(
            a.uses_safe("h"),
            "ready to probe: the worker compiles the copy"
        );
        next_probe(&a, "f", BOUNDS, now);
        learn(&a, "g", 100.0, 80.0, now);
        assert_eq!(a.begin_at("h", "g", cold, now), Ticket::NORMAL);
    }

    /// A run that compiled the bundle is no sample.
    #[test]
    fn runs_that_compiled_are_not_samples() {
        let a = on();
        let now = Instant::now();
        for _ in 0..20 {
            let t = a.begin_at("h", "f", BOUNDS, now);
            let s = Sample {
                compiled: true,
                ..sample(50.0)
            };
            a.record_at("h", "f", t, Ended::Ok, s, now);
        }
        assert_eq!(a.snapshot()[0].normal_samples, 0);
        assert_eq!(TieringStats::get(&a.stats.probes), 0);
    }

    /// A key decided Safe runs Normal at a size never run in Safe, or when
    /// this execution's limits are below twice its slowest Safe run.
    #[test]
    fn decided_safe_stays_within_what_it_saw() {
        let a = on();
        let now = Instant::now();
        learn(&a, "f", 100.0, 80.0, now);
        assert_eq!(a.begin_at("h", "f", BOUNDS, now), Ticket::SAFE);
        let bigger = ExecBounds {
            input_bytes: 5_000,
            ..BOUNDS
        };
        assert_eq!(a.begin_at("h", "f", bigger, now), Ticket::NORMAL);
        let tight = ExecBounds {
            cpu_ms: 159,
            ..BOUNDS
        };
        assert_eq!(a.begin_at("h", "f", tight, now), Ticket::NORMAL);
        assert_eq!(
            a.begin_at(
                "h",
                "f",
                ExecBounds {
                    cpu_ms: 160,
                    ..BOUNDS
                },
                now
            ),
            Ticket::SAFE
        );
        assert_eq!(TieringStats::get(&a.stats.safe_held_back), 2);
    }

    /// Drift compares Safe with Normal at the same size: more CPU on larger
    /// work (here more history read) is no drift.
    #[test]
    fn larger_inputs_are_no_drift() {
        let a = on();
        let t0 = Instant::now();
        learn(&a, "f", 100.0, 80.0, t0);
        let late = t0 + Duration::from_secs(700);
        for i in 0..60 {
            let t = a.begin_at("h", "f", BOUNDS, late);
            // Some more CPU on work no Normal run had the size of.
            let s = if i % 3 == 0 {
                reads(30.0, 3 * MIB)
            } else {
                sample(80.0)
            };
            a.record_at("h", "f", t, Ended::Ok, s, late);
        }
        assert_eq!(a.phase("h", "f"), Some(Phase::Safe));
    }

    #[test]
    fn keys_with_a_probe_in_flight_are_not_evicted() {
        let a = AdaptiveSafe::new(
            true,
            Tuning {
                max_entries: 2,
                ..Tuning::default()
            },
        );
        let now = Instant::now();
        for _ in 0..4 {
            run(&a, "a", |_| 50.0, now);
        }
        let p = next_probe(&a, "a", BOUNDS, now);
        run(&a, "b", |_| 1.0, now);
        run(&a, "c", |_| 1.0, now); // evicts b, not a
        let names: Vec<_> = a.snapshot().into_iter().map(|v| v.function).collect();
        assert_eq!(names, ["a", "c"]);
        assert_eq!(a.record_at("h", "a", p, Ended::Ok, sample(60.0), now), 50.0);
    }

    /// Normal executions while a key learns cost at most what their size
    /// cost before probing began; after the learning, as measured.
    #[test]
    fn learning_never_bills_normal_runs_above_before() {
        let a = on();
        let now = Instant::now();
        let mut learning = 0;
        for _ in 0..60 {
            let learning_now = a.phase("h", "f").is_none_or(|p| p == Phase::Learning);
            // Around probes, Normal runs cost 10 % more.
            let (t, billed) = run(
                &a,
                "f",
                |m| if m == TierMode::Safe { 120.0 } else { 110.0 },
                now,
            );
            if t.mode == TierMode::Normal && learning_now && TieringStats::get(&a.stats.probes) > 0
            {
                learning += 1;
                assert!(billed <= 110.0);
            }
        }
        assert!(learning > 0);
        let a = on();
        let mut before = true;
        for _ in 0..60 {
            let probes = TieringStats::get(&a.stats.probes);
            let cpu = if before { 100.0 } else { 110.0 };
            let (t, billed) = run(
                &a,
                "g",
                |m| if m == TierMode::Safe { 120.0 } else { cpu },
                now,
            );
            before &= probes == 0 && !t.is_probe();
            if !before && t.mode == TierMode::Normal && a.phase("h", "g") == Some(Phase::Learning) {
                assert_eq!(billed, 100.0, "the size cost 100 before probing");
            }
        }
        assert_eq!(
            a.phase("h", "g"),
            Some(Phase::Normal(NormalReason::SafeNotFaster))
        );
        let (_, billed) = run(&a, "g", |_| 110.0, now);
        assert_eq!(billed, 110.0);
    }

    /// Probes landing in the class that does not decide (idle polls) do not
    /// use the probe budget.
    #[test]
    fn only_probes_of_the_deciding_class_use_the_budget() {
        let a = AdaptiveSafe::new(
            true,
            Tuning {
                max_probes: 3,
                control_every: u64::MAX,
                ..Tuning::default()
            },
        );
        let now = Instant::now();
        // Scans (reads, heavy) decide; then only idle polls come.
        for _ in 0..6 {
            let t = a.begin_at("h", "w", BOUNDS, now);
            a.record_at("h", "w", t, Ended::Ok, reads(2000.0, 2 * MIB), now);
        }
        for _ in 0..20 {
            let t = a.begin_at("h", "w", BOUNDS, now);
            a.record_at("h", "w", t, Ended::Ok, sample(10.0), now);
        }
        assert!(TieringStats::get(&a.stats.probes) > 3, "{:?}", a.snapshot());
        assert_eq!(
            a.phase("h", "w"),
            Some(Phase::Learning),
            "{} {:?}",
            TieringStats::get(&a.stats.probes),
            a.snapshot()
        );
        // Up to 4 × the budget in all.
        for _ in 0..600 {
            let t = a.begin_at("h", "w", BOUNDS, now);
            a.record_at("h", "w", t, Ended::Ok, sample(10.0), now);
        }
        assert_eq!(TieringStats::get(&a.stats.probes), 12);
        assert_eq!(
            a.phase("h", "w"),
            Some(Phase::Normal(NormalReason::Inconclusive))
        );
    }

    /// The Normal copy is needed unless every key of the bundle runs Safe;
    /// a key decided Safe without it runs Safe and asks for it.
    #[test]
    fn the_normal_copy_is_needed_unless_every_key_runs_safe() {
        let a = on();
        let now = Instant::now();
        assert!(a.uses_normal("h"));
        learn(&a, "f", 100.0, 80.0, now);
        assert!(!a.uses_normal("h"));
        let bigger = ExecBounds {
            input_bytes: 5_000,
            normal_ready: false,
            ..BOUNDS
        };
        assert_eq!(a.begin_at("h", "f", bigger, now), Ticket::SAFE);
        assert!(a.uses_normal("h"));
        let held = ExecBounds {
            input_bytes: 5_000,
            ..BOUNDS
        };
        let t = a.begin_at("h", "f", held, now);
        assert_eq!(t, Ticket::NORMAL);
        a.record_at(
            "h",
            "f",
            t,
            Ended::Ok,
            Sample {
                input_bytes: 5_000,
                ..sample(100.0)
            },
            now,
        );
        assert!(!a.uses_normal("h"));
        run(&a, "other", |_| 1.0, now);
        assert!(a.uses_normal("h"));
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
        assert!(TieringStats::get(&a.stats.probes) <= Tuning::default().max_probes as u64);
    }
}
