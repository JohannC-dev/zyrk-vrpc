//! `ctx.compute`: plans run over one read of their hours, natively.
//!
//! A call reads each hour of its window once for all its plans (and all
//! tokens): from the hour's pre-decoded columns when they are current
//! (`crate::derived`), else from its blocks (`crate::allhours`, same
//! pieces), or from the live index for an open hour. When every plan names
//! its tokens (a few), each token is read as `ctx.data` reads it instead.
//!
//! Passes over the hours, each on `budget.threads` workers, outputs merged
//! in increasing hour (or token) order whatever the threads (deterministic):
//! 1. creations, when a plan needs them (`ageMs`, `isCreator`, an age key,
//!    `created`): from the tail of derived files (a few KB an hour);
//! 2. stages (`with`), when a plan has some: their measures per token;
//! 3. the plans.
//!
//! Bounded: CPU time of every thread and trades read (from the caller's
//! budget, checked between pieces), memory (estimated: see [`Run::memory`]),
//! rows of a result; cancellation checked between pieces.
pub(crate) mod anchor;
pub(crate) mod eval;
pub(crate) mod hour;

use crate::{ColumnsReader, HOUR, Index, Target, allhours, batch::Scan, derived, row};
use anyhow::{Context, Result};
use eval::{CPlan, Creation, Creations, Groups, HourPlan, Shared, StageValues};
use funrun_proto::columns::{BatchSource, ReadError, ReadRequest, Scope, SideFilter};
use funrun_proto::compute::{self as pc, ComputeResult, Control, Plan, Stats, Window};
use hour::{Create, Key, Keys, Piece};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use token_history::serve::{
    open::{LiveCoverage, RowRef},
    query,
};

/// A call's error with its stable code (`funrun_proto::compute::codes`).
#[derive(Debug, Clone)]
pub struct ComputeError {
    pub code: &'static str,
    pub message: String,
}
impl ComputeError {
    pub fn new(code: &'static str, message: String) -> ComputeError {
        ComputeError { code, message }
    }
}
impl std::fmt::Display for ComputeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for ComputeError {}

/// A read error carried through `anyhow`.
#[derive(Debug)]
struct ReadErrorBox(ReadError);
impl std::fmt::Display for ReadErrorBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.0.code, self.0.message)
    }
}
impl std::error::Error for ReadErrorBox {}

/// `ReadError` of a call's error.
pub(crate) fn call_error(e: anyhow::Error) -> ReadError {
    if let Some(c) = e.downcast_ref::<ComputeError>() {
        return ReadError {
            code: c.code.into(),
            message: c.message.clone(),
            retry_after_ms: None,
        };
    }
    if let Some(r) = e.downcast_ref::<ReadErrorBox>() {
        return r.0.clone();
    }
    crate::read_error(e)
}

/// Plans whose tokens are all named, at most this many in all, are run
/// over token reads (`ctx.data`'s reads) instead of whole hours.
pub const TOKEN_READS_MAX: usize = 64;
/// Trades of an open hour per piece.
const OPEN_PIECE: usize = 1 << 16;

/// The columns of a token read that [`Piece::push_rows`] takes (all
/// pre-decoded: [`column::FAST`]), `trader` aside (only when a plan reads it:
/// [`reads_trader`]).
const TOKEN_COLUMNS: u64 = {
    use funrun_proto::columns::column::*;
    TIME_MS
        | SIDE
        | PROTOCOL
        | QUOTE_MINT
        | QUOTE_RAW
        | TOKEN_RAW
        | TOKEN_DECIMALS
        | QUOTE_DECIMALS
        | LINE
        | OP
        | SLOT
};
const _: () = assert!(
    (TOKEN_COLUMNS
        | funrun_proto::columns::column::TRADER
        | funrun_proto::columns::column::M_FLAGS)
        & !funrun_proto::columns::column::FAST
        == 0
);

/// Whether `p` reads the trader of a trade: groups by it, filters or
/// measures it, `isCreator` (the trader against the creator), anchors (their
/// items carry it).
fn reads_trader(p: &Plan) -> bool {
    p.anchors.is_some()
        || p.group_by.iter().any(|k| matches!(k, pc::GroupKey::Trader))
        || p.needs(pc::Field::Trader)
        || p.needs(pc::Field::IsCreator)
}

/// Plans scanning hours whose trades can only be of known mints (their
/// `tokens`, those created in their `created` window): at most this many
/// per sealed hour of the call, at most [`BLOCK_FILTER_MAX`] in all, and at
/// most [`BLOCK_FILTER_LISTED_PER_HOUR`] per hour from `tokens` lists, the
/// call reads of each hour's derived file only the chunks of the blocks the
/// mints' postings name. Postings cost random index reads per mint, large
/// for a busy token (its rows list many blocks), small for a token created
/// in the window: listed mints are held to fewer. Most chunks wanted: the
/// file is read whole (`DerivedHour::open_blocks`).
const BLOCK_FILTER_PER_HOUR: usize = 1024;
const BLOCK_FILTER_LISTED_PER_HOUR: usize = 128;
const BLOCK_FILTER_MAX: usize = 2048;

/// CPU time of the calling thread, ns.
pub fn thread_cpu_ns() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: plain clock read into a local.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// Threads a call's finishing work may use, and where their CPU time is
/// charged (the call's).
#[derive(Clone, Copy)]
pub(crate) struct Par<'a> {
    pub threads: usize,
    pub cpu: &'a AtomicU64,
}

impl Par<'_> {
    /// Runs `f` (on a thread of its own), charging its CPU time.
    pub fn charged<T>(&self, f: impl FnOnce() -> T) -> T {
        let c = thread_cpu_ns();
        let r = f();
        self.cpu
            .fetch_add(thread_cpu_ns().saturating_sub(c), Ordering::Relaxed);
        r
    }
}

/// What a call reads: an hour of the store or of the live index, or one
/// token (token reads).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Job {
    Sealed(i64),
    Open(i64),
    Token(String),
}

/// Where a job's trades come from, loaded.
enum Loaded {
    /// A derived file of an hour: its chunks decoded one at a time.
    Derived(i64, Box<derived::DerivedHour>),
    /// Pieces in memory, each with the hour of its file.
    Mem(Vec<(i64, Piece)>),
}

/// One job's input: its dictionary, creations (with their hours), trades.
struct Input {
    /// The job's hour file (`None`: a token read).
    hour: Option<i64>,
    /// Bytes the read left held besides the pieces ([`SEALED_READ_BYTES`]
    /// for an hour read from its blocks).
    read_bytes: u64,
    keys: Keys,
    creates: Vec<(i64, Create)>,
    trades: Loaded,
    /// A sealed hour's on-chain order, when a plan reads `orderFlags`.
    order: Option<Order>,
    /// The signals of each hour of the input, when a plan reads
    /// `signalFlags` (`None` for an hour: every trade `unchecked`).
    signals: Option<Signals>,
}

/// `crate::signals` marks of the hours of a job.
type Signals = Vec<(i64, Option<Arc<crate::signals::HourSignals>>)>;

/// `order.t2` of a sealed hour joined to its trades by row.
pub(crate) struct Order {
    /// `None`: no current file (every trade `unknownNotCovered`).
    reader: Option<token_history::order::OrderReader>,
    /// First row of each block.
    starts: hour::FxMap<u32, u32>,
}
impl Order {
    pub(crate) fn open(
        dir: &std::path::Path,
        files: &token_history::thp2::HourFiles,
    ) -> Result<Order> {
        use token_history::order::{OrderFile, OrderReader, order_revision};
        let row = &files.row;
        let rev = order_revision(&row.name, row.rows, &row.receipt);
        let reader = OrderFile::open_hour(dir, &row.name)?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
            .map(OrderReader::new);
        Ok(Order {
            reader,
            starts: files.blocks.iter().map(|b| (b.id, b.row_start)).collect(),
        })
    }
    /// Fills the order columns of a piece of a sealed hour as a read with
    /// `withOrder` gives them: the flags and transaction of the trade's
    /// row, the rank of its operation's event.
    pub(crate) fn fill(&mut self, p: &mut Piece) -> Result<()> {
        use token_history::order::{NO_EVENT, NO_TX};
        p.order_flags.clear();
        p.order_tx.clear();
        p.order_event.clear();
        let start = self.starts.get(&p.block).copied();
        for (i, &pos) in p.pos.iter().enumerate() {
            let (f, tx, ev) = match (&mut self.reader, start) {
                (Some(r), Some(s)) if pos != hour::NONE => {
                    let o = r.get(s + pos)?;
                    (o.flags, o.tx, o.event_of(p.op[i] as usize))
                }
                _ => (hour::ORDER_UNKNOWN, NO_TX, NO_EVENT),
            };
            p.order_flags.push(f);
            p.order_tx.push(tx);
            p.order_event.push(ev);
        }
        Ok(())
    }
}

/// The blocks of sealed hours where some mints have trades (their postings),
/// with what each hour was when they were read: used for an hour only while
/// it is still that seal.
struct HourBlocks {
    hours: HashMap<i64, ([u8; 32], derived::Content, BTreeSet<u32>)>,
}
impl HourBlocks {
    /// The blocks of the hour `files` planned, whose content hash is `seal`
    /// (`None`: sealed again since, or not known).
    fn of(
        &self,
        files: &token_history::thp2::HourFiles,
        seal: derived::Content,
    ) -> Option<&BTreeSet<u32>> {
        let (revision, s, blocks) = self.hours.get(&files.hour)?;
        (*revision == files.revision && *s == seal).then_some(blocks)
    }
}

/// Every mint whose trades some plan can count (`HourPlan::tok`: in its
/// `tokens`, created in its `created` window), and how many mints `tokens`
/// lists name; `None`: any mint can be.
fn passing_mints(plans: &[Plan], creations: &Creations) -> Option<(Vec<String>, usize)> {
    let mut out: BTreeSet<String> = BTreeSet::new();
    let mut listed: BTreeSet<&str> = BTreeSet::new();
    for p in plans {
        let created = |k: &Key| creations.first_in(k, p.creation_window()).is_some();
        match (&p.tokens, p.created) {
            (Some(t), None) => {
                out.extend(t.iter().cloned());
                listed.extend(t.iter().map(String::as_str));
            }
            (Some(t), Some(_)) => {
                out.extend(t.iter().filter(|m| created(&Key::of(m))).cloned());
                listed.extend(t.iter().map(String::as_str));
            }
            (None, Some(_)) => out.extend(
                creations
                    .by_mint
                    .keys()
                    .filter(|k| created(k))
                    .map(Key::text),
            ),
            (None, None) => return None,
        }
    }
    let listed = listed.len();
    Some((out.into_iter().collect(), listed))
}

/// Hours read by a call, by source.
#[derive(Default, Clone, Copy)]
struct Count {
    derived: u64,
    sealed: u64,
    open: u64,
    trades: u64,
}

/// Estimated bytes are multiplied by this (in 1/16) before they are
/// compared with the budget: what the allocator keeps around the tables
/// and vectors (headers, freed pages not returned, a table and its copy
/// while it grows). Measured on a real day (`docs/research/compute-memory.md`).
const GROWTH_16THS: u64 = 20;
/// Bytes a worker holds while it reads a sealed hour from its blocks (no
/// current derived file): its blocks decompressed, rows, the hour's pieces
/// and dictionary, what the allocator keeps of them. Measured on a real
/// day (about 0.9 M trades an hour): 210 to 250 MiB per worker, with the
/// growth factor applied to this as to the rest.
const SEALED_READ_BYTES: u64 = 160 << 20;

/// Tokens of an open hour read between two memory checks of its load.
const LOAD_CHECK_MINTS: usize = 256;
/// Bytes of one creation held by a load (hour, mint, time, line, creator).
const CREATE_BYTES: u64 = std::mem::size_of::<(i64, Create)>() as u64;

/// What a load holds so far: its dictionary, pieces and creations.
fn loading_bytes(keys: &Keys, pieces: &[Piece], creates: usize) -> u64 {
    keys.bytes() + pieces.iter().map(Piece::bytes).sum::<u64>() + creates as u64 * CREATE_BYTES
}

/// Rows of a result below which its texts, order and columns are built on
/// one thread (tests lower it: the result is the same either way).
#[doc(hidden)]
pub static PARALLEL_FINISH_MIN_ROWS: AtomicUsize = AtomicUsize::new(1 << 16);

/// Largest estimate a call of this process reached (tests, benches).
#[doc(hidden)]
pub static PEAK_ESTIMATE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The state every thread of a call shares.
struct Run<'a> {
    control: &'a Control<'a>,
    /// A plan reads `orderFlags`.
    order: bool,
    /// A plan reads `signalFlags`.
    signals: bool,
    /// A plan reads the trader ([`reads_trader`]).
    trader: bool,
    /// A plan reads `marketFlags` (else a token read leaves the column out:
    /// a window cutting an hour is then still served from the derived file).
    market_flags: bool,
    /// The blocks of the sealed hours the plans of the call can need
    /// (`None`: every block).
    blocks: Option<HourBlocks>,
    abort: AtomicBool,
    error: Mutex<Option<anyhow::Error>>,
    count: Mutex<Count>,
    /// Bytes held by the call between passes (creations, stage values).
    kept: AtomicU64,
    /// Bytes of the pass's merged state (the call's groups, anchors, keys).
    merged: AtomicU64,
    /// Bytes of the jobs' outputs waiting to be merged.
    pending: AtomicU64,
    /// Bytes of the anchored plans' streams and the batches queued for them
    /// (`anchor::Shards`).
    streams: AtomicU64,
    /// Bytes of each worker's job in progress (its input and groups).
    working: Vec<AtomicU64>,
}

impl Run<'_> {
    fn stopped(&self) -> bool {
        self.abort.load(Ordering::Relaxed) || (self.control.cancelled)()
    }
    fn fail(&self, e: anyhow::Error) {
        let mut g = self.error.lock().unwrap();
        if g.is_none() {
            *g = Some(e);
        }
        self.abort.store(true, Ordering::Relaxed);
    }
    /// Charges the CPU the calling thread used since `last`, and checks the
    /// budgets and cancellation.
    fn charge(&self, last: &mut u64) -> Result<()> {
        let now = thread_cpu_ns();
        let c = self.control;
        let spent = now.saturating_sub(*last);
        *last = now;
        let used = c.cpu_ns.fetch_add(spent, Ordering::Relaxed) + spent;
        if (c.cancelled)() {
            anyhow::bail!(ComputeError::new(
                "cancelled",
                "the execution was stopped".into()
            ));
        }
        if used > c.budget.cpu_ns {
            anyhow::bail!(ComputeError::new(
                pc::codes::LIMIT,
                format!(
                    "the call used its {} s of server time: narrow the range or the tokens, or split the work into several calls",
                    c.budget.cpu_ns / 1_000_000_000
                ),
            ));
        }
        if c.trades.load(Ordering::Relaxed) > c.budget.trades {
            anyhow::bail!(ComputeError::new(
                pc::codes::LIMIT,
                format!(
                    "the call read more than {} trades: narrow the range or the tokens",
                    c.budget.trades
                ),
            ));
        }
        Ok(())
    }
    /// Every byte the call holds, estimated: what was kept from earlier
    /// passes, the merged state, the outputs waiting, the jobs in progress,
    /// and `extra` (what the caller is about to allocate).
    fn held(&self, extra: u64) -> u64 {
        self.kept.load(Ordering::Relaxed)
            + self.merged.load(Ordering::Relaxed)
            + self.pending.load(Ordering::Relaxed)
            + self.streams.load(Ordering::Relaxed)
            + self
                .working
                .iter()
                .map(|w| w.load(Ordering::Relaxed))
                .sum::<u64>()
            + extra
    }
    /// Checks [`Run::held`] (the tables times the allocator's growth, plus
    /// `extra`: rows and texts about to be built, sized as allocated)
    /// against the budget.
    fn memory(&self, extra: u64) -> Result<()> {
        let bytes = (self.held(0).saturating_mul(GROWTH_16THS) / 16).saturating_add(extra);
        PEAK_ESTIMATE.fetch_max(bytes, Ordering::Relaxed);
        if bytes > self.control.budget.memory_bytes {
            anyhow::bail!(ComputeError::new(
                pc::codes::MEMORY_LIMIT,
                format!(
                    "the call needs more than {} MiB (groups, distinct values, rows of the result): group less finely, narrow the range, or filter more",
                    self.control.budget.memory_bytes >> 20
                ),
            ));
        }
        Ok(())
    }
    fn trades(&self, n: u64) {
        self.control.trades.fetch_add(n, Ordering::Relaxed);
        self.count.lock().unwrap().trades += n;
    }
}

/// What a pass does with each job, on the workers.
trait Work: Sync {
    type Out: Send;
    /// `slot`: where the job publishes the bytes it holds as it goes.
    fn work(&self, input: Input, run: &Run, slot: &AtomicU64) -> Result<Self::Out>;
    /// Bytes an output holds until it is merged.
    fn out_bytes(&self, _out: &Self::Out) -> u64 {
        0
    }
    /// The pass reads only creations.
    fn creations_only(&self) -> bool {
        false
    }
}

/// What a pass's threads do besides their jobs and the merge: feeding the
/// anchored plans' streams (`anchor::Shards`).
trait Helper: Sync {
    /// Does one piece of it on thread `who`; answers whether there was one.
    fn help(&self, who: usize) -> Result<bool>;
    /// Nothing left to do (once every output is merged).
    fn idle(&self) -> bool;
}

/// [`Helper`] of the anchored plans of a pass.
struct StreamHelp<'a> {
    shards: &'a anchor::Shards,
    plans: &'a [CPlan],
    run: &'a Run<'a>,
}

impl Helper for StreamHelp<'_> {
    fn help(&self, who: usize) -> Result<bool> {
        let trades = |n: u64| {
            self.run.control.trades.fetch_add(n, Ordering::Relaxed);
        };
        if !self.shards.help(self.plans, who, &trades) {
            return Ok(false);
        }
        self.shards.publish(&self.run.streams);
        self.run.memory(0)?;
        Ok(true)
    }
    fn idle(&self) -> bool {
        self.shards.inflight() == 0
    }
}

impl ColumnsReader {
    /// `HistoryReader::compute`.
    pub fn compute_plans(
        &self,
        plans: &[Plan],
        control: &Control,
    ) -> Result<Vec<ComputeResult>, ReadError> {
        let started = Instant::now();
        let mut cpu = thread_cpu_ns();
        let out = self.compute_inner(plans, control);
        let spent = thread_cpu_ns().saturating_sub(cpu);
        cpu = control.cpu_ns.fetch_add(spent, Ordering::Relaxed) + spent;
        let mut out = out.map_err(call_error)?;
        let wall = started.elapsed().as_secs_f64() * 1e3;
        for r in &mut out {
            r.stats.cpu_ms = cpu as f64 / 1e6;
            r.stats.wall_ms = wall;
        }
        Ok(out)
    }

    fn compute_inner(&self, plans: &[Plan], control: &Control) -> Result<Vec<ComputeResult>> {
        anyhow::ensure!(!plans.is_empty(), "no plan");
        // Coverage of each plan's window, checked before any work.
        let mut c = self.conn(None)?;
        crate::reload_hours(&mut c.store)?;
        let mut sealed: Vec<i64> = c.store.hours.keys().copied().collect();
        sealed.sort_unstable();
        let live: LiveCoverage = self
            .open
            .as_ref()
            .map(|o| o.curves().coverage(&c.store.hours))
            .unwrap_or_default();
        let mut coverages = Vec::with_capacity(plans.len());
        for p in plans {
            let w = p.hull();
            let cov = query::coverage_live(&c.store, &live, w.since, w.until)?;
            crate::require(&cov, p.allow_partial).map_err(ReadErrorBox)?;
            coverages.push(cov);
        }
        self.give(c);
        // Plans and their stages.
        let arcs: Vec<Arc<Plan>> = plans.iter().map(|p| Arc::new(p.clone())).collect();
        let mut stages: Vec<CPlan> = Vec::new();
        let mut mains: Vec<CPlan> = Vec::new();
        for p in &arcs {
            let ids: Vec<usize> = (0..p.stages.len()).map(|s| stages.len() + s).collect();
            for s in 0..p.stages.len() {
                stages.push(CPlan::new(p, Some(s), Vec::new()));
            }
            mains.push(CPlan::new(p, None, ids));
        }
        let hull = Window {
            since: plans.iter().map(|p| p.hull().since).min().unwrap(),
            until: plans.iter().map(|p| p.hull().until).max().unwrap(),
        };
        // Token reads when every plan names a few tokens, else hours.
        let tokens: Option<Vec<String>> = {
            let mut all: Vec<String> = Vec::new();
            let mut every = true;
            for p in plans {
                match &p.tokens {
                    Some(t) => all.extend(t.iter().cloned()),
                    None => every = false,
                }
            }
            all.sort();
            all.dedup();
            (every && all.len() <= TOKEN_READS_MAX).then_some(all)
        };
        let jobs: Vec<Job> = match &tokens {
            Some(t) => t.iter().cloned().map(Job::Token).collect(),
            None => {
                let (first, last) = (
                    hull.since.div_euclid(HOUR) - 1,
                    (hull.until - 1).div_euclid(HOUR) + 1,
                );
                let mut v: BTreeMap<i64, Job> = BTreeMap::new();
                for h in sealed.iter().filter(|h| (first..=last).contains(*h)) {
                    v.insert(*h, Job::Sealed(*h));
                }
                for h in live.hours.iter().filter(|h| (first..=last).contains(*h)) {
                    v.entry(*h).or_insert(Job::Open(*h));
                }
                v.into_values().collect()
            }
        };
        let mut run = Run {
            control,
            order: plans
                .iter()
                .any(|p| p.needs(pc::Field::OrderFlags) || p.needs_sequence()),
            signals: plans.iter().any(|p| p.needs(pc::Field::SignalFlags)),
            trader: plans.iter().any(reads_trader),
            market_flags: plans.iter().any(|p| p.needs(pc::Field::MarketFlags)),
            blocks: None,
            abort: AtomicBool::new(false),
            error: Mutex::new(None),
            count: Mutex::new(Count::default()),
            kept: AtomicU64::new(0),
            merged: AtomicU64::new(0),
            pending: AtomicU64::new(0),
            streams: AtomicU64::new(0),
            working: (0..64).map(|_| AtomicU64::new(0)).collect(),
        };
        let mut passes = 0u64;
        // 1. Creations.
        let mut creations = Creations::default();
        if mains.iter().chain(&stages).any(|p| p.needs_creations) {
            let work = CreationsWork { window: hull };
            self.run_pass(
                &jobs,
                hull,
                &work,
                &run,
                &mut |out: Vec<(Key, Creation)>| {
                    for (k, c) in out {
                        creations.add(k, c);
                    }
                    Ok(())
                },
                None,
            )?;
            creations.finish();
            passes += 1;
            run.kept.store(creations.bytes(), Ordering::Relaxed);
            run.memory(0)?;
            // Hours read again by the next pass: counted once.
            *run.count.lock().unwrap() = Count::default();
        }
        // The blocks the next passes can need, once the creations are known.
        if tokens.is_none() && self.options.compute_blocks {
            let sealed_hours: Vec<i64> = jobs
                .iter()
                .filter_map(|j| match j {
                    Job::Sealed(h) => Some(*h),
                    _ => None,
                })
                .collect();
            let n = sealed_hours.len();
            if let Some((mints, listed)) = passing_mints(plans, &creations)
                && listed <= n * BLOCK_FILTER_LISTED_PER_HOUR
                && mints.len() <= (n * BLOCK_FILTER_PER_HOUR).min(BLOCK_FILTER_MAX)
                && n > 0
            {
                // Postings that cannot be read: every block, as before.
                run.blocks = self
                    .hour_blocks(&mints, &sealed_hours, control.budget.threads, &run)
                    .ok();
            }
        }
        // 2. Stages.
        let mut stage_values: Vec<StageValues> = Vec::new();
        if !stages.is_empty() {
            let shared = Shared {
                creations: &creations,
                stages: &[],
            };
            let (groups, mut keys) = self.run_plans(&jobs, hull, &stages, &shared, &run)?;
            passes += 1;
            let mut left: u64 = groups.iter().map(Groups::mem).sum();
            for (p, g) in stages.iter().zip(groups) {
                left = left.saturating_sub(g.mem());
                let done: u64 = stage_values.iter().map(eval::stage_bytes).sum();
                run.merged
                    .store(left + keys.bytes() + done, Ordering::Relaxed);
                stage_values.push(eval::finish_stage(p, g, &mut keys, &|extra| {
                    run.memory(extra)
                })?);
            }
            run.merged.store(0, Ordering::Relaxed);
            run.kept.fetch_add(
                stage_values.iter().map(eval::stage_bytes).sum::<u64>(),
                Ordering::Relaxed,
            );
            run.memory(0)?;
            *run.count.lock().unwrap() = Count::default();
        }
        // 3. The plans.
        let shared = Shared {
            creations: &creations,
            stages: &stage_values,
        };
        let (groups, mut keys) = self.run_plans(&jobs, hull, &mains, &shared, &run)?;
        passes += 1;
        let count = *run.count.lock().unwrap();
        let par = Par {
            threads: pass_threads(&run, &jobs),
            cpu: control.cpu_ns,
        };
        let mut out = Vec::with_capacity(plans.len());
        // Finishing: the groups of the plans not finished yet, the call's
        // keys and the results so far are held; each plan's rows and texts
        // are checked before they are built (`eval::finish`).
        let mut left: u64 = groups.iter().map(Groups::mem).sum();
        let mut results = 0u64;
        for ((p, g), cov) in mains.iter().zip(groups).zip(coverages) {
            let skipped = g.skipped;
            let ngroups = g.len() as u64;
            if skipped > 0 && !p.plan.allow_partial {
                anyhow::bail!(ReadErrorBox(ReadError {
                    code: "partial_coverage".into(),
                    message: format!(
                        "the range holds {skipped} operation(s) of the tokens read that normalization rejects; retry with allowPartial"
                    ),
                    retry_after_ms: None,
                }));
            }
            left = left.saturating_sub(g.mem());
            run.merged
                .store(left + keys.bytes() + results, Ordering::Relaxed);
            let (columns, length) =
                eval::finish(p, g, &mut keys, control.budget.result_rows, par, &|extra| {
                    run.memory(extra)
                })?;
            results += columns
                .iter()
                .map(|(n, c)| n.len() as u64 + c.bytes() + 24)
                .sum::<u64>();
            let complete = cov["complete"] == true && skipped == 0;
            out.push(ComputeResult {
                length,
                keys: p
                    .plan
                    .group_by
                    .iter()
                    .map(|k| k.name().to_string())
                    .collect(),
                measures: p.plan.measures.iter().map(|m| m.name.clone()).collect(),
                columns,
                coverage: cov,
                complete,
                skipped,
                stats: Stats {
                    hours: count.derived + count.sealed + count.open,
                    derived_hours: count.derived,
                    sealed_hours: count.sealed,
                    open_hours: count.open,
                    passes,
                    trades: count.trades,
                    groups: ngroups,
                    cpu_ms: 0.0,
                    wall_ms: 0.0,
                },
            });
        }
        Ok(out)
    }

    /// Runs compiled plans over the jobs: their groups, ids of the
    /// returned dictionary.
    fn run_plans(
        &self,
        jobs: &[Job],
        hull: Window,
        plans: &[CPlan],
        shared: &Shared,
        run: &Run,
    ) -> Result<(Vec<Groups>, Keys)> {
        let threads = pass_threads(run, jobs);
        // Anchored plans: their streams cut by token, fed on the pass's
        // threads (the merger only interns their keys, in job order).
        let shards = plans
            .iter()
            .any(|p| p.anchored)
            .then(|| anchor::Shards::new(plans, threads * 2));
        let work = PlansWork {
            plans,
            shared,
            shards: shards.as_ref().map_or(1, anchor::Shards::len),
        };
        let mut groups: Vec<Groups> = plans.iter().map(Groups::new).collect();
        let mut keys = Keys::default();
        let helper = shards
            .as_ref()
            .map(|shards| StreamHelp { shards, plans, run });
        self.run_pass(
            jobs,
            hull,
            &work,
            run,
            &mut |(hg, hk, hour, mut splits): PlansOut| {
                let mut fed = Vec::with_capacity(plans.len());
                for (((p, g), h), split) in plans
                    .iter()
                    .zip(groups.iter_mut())
                    .zip(hg)
                    .zip(splits.iter_mut())
                {
                    match split.take() {
                        Some(s) => {
                            // The ids a single stream gave, in its order.
                            fed.push(Some((anchor::intern(&s.used, &hk, &mut keys), s.parts)));
                            g.skipped += h.skipped;
                            g.trades += h.trades;
                        }
                        None => {
                            fed.push(None);
                            g.merge(p, h, &hk, &mut keys);
                        }
                    }
                }
                if let (Some(shards), Some(helper)) = (&shards, &helper) {
                    // At most two jobs queued ahead of each shard's streams
                    // (memory): counted per shard, so one slow shard (a token
                    // with most of the trades) cannot queue more.
                    while shards.deepest() >= 2 && !run.stopped() {
                        if !helper.help(threads)? {
                            std::thread::sleep(Duration::from_micros(200));
                        }
                    }
                    shards.push(hour, fed);
                    shards.publish(&run.streams);
                }
                let mem = groups.iter().map(Groups::mem).sum::<u64>() + keys.bytes();
                run.merged.store(mem, Ordering::Relaxed);
                run.memory(0)
            },
            helper.as_ref().map(|h| h as &dyn Helper),
        )?;
        if let Some(shards) = shards {
            let rows = shards.finish(
                plans,
                Par {
                    threads,
                    cpu: run.control.cpu_ns,
                },
            );
            for (g, rows) in groups.iter_mut().zip(rows) {
                if rows.is_some() {
                    g.anchor_rows = rows;
                }
            }
            run.streams.store(0, Ordering::Relaxed);
        }
        Ok((groups, keys))
    }

    /// Runs `work` over `jobs` on the call's workers; `merge` takes the
    /// outputs in job order, on a thread of its own. `helper`: more work
    /// the workers and the merger do when they would wait (and before a
    /// new job), until it is idle once every output is merged.
    fn run_pass<W: Work>(
        &self,
        jobs: &[Job],
        hull: Window,
        work: &W,
        run: &Run,
        merge: &mut (dyn FnMut(W::Out) -> Result<()> + Send),
        helper: Option<&dyn Helper>,
    ) -> Result<()> {
        let threads = pass_threads(run, jobs);
        let next = AtomicUsize::new(0);
        // Outputs waiting for their turn (`None`: nothing to merge), and the
        // next job to merge.
        type Waiting<O> = (BTreeMap<usize, (Option<O>, u64)>, usize);
        let state: Mutex<Waiting<W::Out>> = Mutex::new((BTreeMap::new(), 0));
        let turn = Condvar::new();
        let ahead = threads * 2;
        let creations_only = work.creations_only();
        // Every output merged (the merger only helps from then on).
        let merged_all = AtomicBool::new(false);
        // One piece of the helper's work on thread `who` (false: none, or
        // the call failed).
        let assist = |who: usize, cpu: &mut u64| -> bool {
            let Some(h) = helper else { return false };
            match h.help(who).and_then(|did| run.charge(cpu).map(|_| did)) {
                Ok(did) => did,
                Err(e) => {
                    run.fail(e);
                    turn.notify_all();
                    false
                }
            }
        };
        // Helps until the helper is idle once every output is merged.
        let drain = |who: usize, cpu: &mut u64| {
            let Some(h) = helper else { return };
            loop {
                if run.stopped() || (merged_all.load(Ordering::Acquire) && h.idle()) {
                    break;
                }
                if !assist(who, cpu) {
                    let g = state.lock().unwrap();
                    drop(turn.wait_timeout(g, Duration::from_millis(2)).unwrap());
                }
            }
        };
        let wait = if helper.is_some() {
            Duration::from_millis(2)
        } else {
            Duration::from_millis(20)
        };
        std::thread::scope(|s| {
            for w in 0..threads {
                let next = &next;
                let state = &state;
                let turn = &turn;
                let (assist, drain) = (&assist, &drain);
                s.spawn(move || {
                    let slot = &run.working[w];
                    let mut cpu = thread_cpu_ns();
                    let mut all = match allhours::AllHours::open(&self.dir) {
                        Ok(a) => a,
                        Err(e) => {
                            run.fail(e);
                            turn.notify_all();
                            return;
                        }
                    };
                    while !run.stopped() {
                        if assist(w, &mut cpu) {
                            continue;
                        }
                        let k = next.fetch_add(1, Ordering::Relaxed);
                        let Some(job) = jobs.get(k) else {
                            drain(w, &mut cpu);
                            break;
                        };
                        {
                            // Not too far ahead of the merge (memory).
                            let mut g = state.lock().unwrap();
                            while k >= g.1 + ahead && !run.stopped() {
                                drop(g);
                                let did = assist(w, &mut cpu);
                                g = state.lock().unwrap();
                                if !did && k >= g.1 + ahead {
                                    g = turn.wait_timeout(g, wait).unwrap().0;
                                }
                            }
                        }
                        // Until the job publishes what it holds: a sealed
                        // hour may be read from its blocks.
                        slot.store(
                            if matches!(job, Job::Sealed(_)) {
                                SEALED_READ_BYTES
                            } else {
                                0
                            },
                            Ordering::Relaxed,
                        );
                        let out = self
                            .load(&mut all, job, hull, creations_only, run, slot)
                            .and_then(|input| input.map(|i| work.work(i, run, slot)).transpose())
                            .and_then(|o| run.charge(&mut cpu).map(|_| o));
                        match out {
                            Ok(o) => {
                                let bytes = o.as_ref().map_or(0, |o| work.out_bytes(o));
                                let mut g = state.lock().unwrap();
                                run.pending.fetch_add(bytes, Ordering::Relaxed);
                                slot.store(0, Ordering::Relaxed);
                                g.0.insert(k, (o, bytes));
                                drop(g);
                                turn.notify_all();
                            }
                            Err(e) => {
                                run.fail(e);
                                turn.notify_all();
                                break;
                            }
                        }
                    }
                    let _ = run.charge(&mut cpu);
                });
            }
            let merger = s.spawn(|| {
                let mut cpu = thread_cpu_ns();
                loop {
                    let item = {
                        let mut g = state.lock().unwrap();
                        loop {
                            if run.stopped() || g.1 >= jobs.len() {
                                break None;
                            }
                            let at = g.1;
                            if let Some((o, bytes)) = g.0.remove(&at) {
                                g.1 += 1;
                                turn.notify_all();
                                break Some((o, bytes));
                            }
                            drop(g);
                            let did = assist(threads, &mut cpu);
                            g = state.lock().unwrap();
                            if !did && !g.0.contains_key(&g.1) {
                                g = turn.wait_timeout(g, wait).unwrap().0;
                            }
                        }
                    };
                    let Some((o, bytes)) = item else { break };
                    let merged = o.map_or(Ok(()), &mut *merge);
                    run.pending.fetch_sub(bytes, Ordering::Relaxed);
                    if let Err(e) = merged {
                        run.fail(e);
                        turn.notify_all();
                        break;
                    }
                    // Helpers waiting: the merge may have queued work.
                    turn.notify_all();
                    if let Err(e) = run.charge(&mut cpu) {
                        run.fail(e);
                        turn.notify_all();
                        break;
                    }
                }
                merged_all.store(true, Ordering::Release);
                turn.notify_all();
                drain(threads, &mut cpu);
                let _ = run.charge(&mut cpu);
            });
            let _ = merger.join();
        });
        run.pending.store(0, Ordering::Relaxed);
        for w in &run.working {
            w.store(0, Ordering::Relaxed);
        }
        if let Some(e) = run.error.lock().unwrap().take() {
            return Err(e);
        }
        if run.stopped() {
            anyhow::bail!(ComputeError::new(
                "cancelled",
                "the execution was stopped".into()
            ));
        }
        Ok(())
    }

    /// Loads one job's input (`None`: nothing there).
    fn load(
        &self,
        all: &mut allhours::AllHours,
        job: &Job,
        hull: Window,
        creations_only: bool,
        run: &Run,
        slot: &AtomicU64,
    ) -> Result<Option<Input>> {
        let mut input = match job {
            Job::Sealed(h) => self.load_sealed(all, *h, creations_only, run)?,
            Job::Open(h) => Some(self.load_open(*h, run, slot)?),
            Job::Token(m) => Some(self.load_token(m, hull, creations_only, run, slot)?),
        };
        if run.signals
            && !creations_only
            && let Some(i) = input.as_mut()
        {
            // Each hour of the input joined to its signals file, as a read
            // naming `signalFlags` joins it (an hour not sealed: none).
            let mut hours: Vec<i64> = match &i.trades {
                Loaded::Derived(h, _) => vec![*h],
                Loaded::Mem(pieces) => pieces.iter().map(|(h, _)| *h).collect(),
            };
            hours.dedup();
            let mut v = Vec::with_capacity(hours.len());
            for h in hours {
                v.push((h, crate::signals::load(&self.dir, &all.store.db, h)?));
            }
            i.signals = Some(v);
        }
        Ok(input)
    }

    fn load_sealed(
        &self,
        all: &mut allhours::AllHours,
        hour: i64,
        creations_only: bool,
        run: &Run,
    ) -> Result<Option<Input>> {
        let Some((files, seal)) = derived::files_and_seal(all, hour)? else {
            return Ok(None);
        };
        let with_hour = |v: Vec<Create>| v.into_iter().map(|c| (hour, c)).collect();
        if creations_only {
            let mut keys = Keys::default();
            let read = derived::read_creates(&self.dir, &files.name, &files, seal, &mut keys);
            if let Err(u) = &read {
                derived::report(&files.name, u);
            }
            if let Ok(creates) = read {
                run.count.lock().unwrap().derived += 1;
                return Ok(Some(Input {
                    hour: Some(hour),
                    read_bytes: 0,
                    keys,
                    creates: with_hour(creates),
                    trades: Loaded::Mem(Vec::new()),
                    order: None,
                    signals: None,
                }));
            }
        } else if let Ok(d) = match run.blocks.as_ref().and_then(|b| b.of(&files, seal)) {
            Some(blocks) => {
                derived::DerivedHour::open_blocks(&self.dir, &files.name, blocks, run.trader)
            }
            None => derived::DerivedHour::open(&self.dir, &files.name),
        }
        .and_then(|d| d.check(&files, seal).map(|_| d))
        .inspect_err(|u| derived::report(&files.name, u))
            && let Ok(mut keys) = d.keys().inspect_err(|e| {
                derived::report(&files.name, &derived::Unusable::Corrupt(format!("{e:#}")))
            })
            && let Ok(creates) = d.creates(&mut keys).inspect_err(|e| {
                derived::report(&files.name, &derived::Unusable::Corrupt(format!("{e:#}")))
            })
        {
            run.count.lock().unwrap().derived += 1;
            run.trades(d.trades());
            return Ok(Some(Input {
                hour: Some(hour),
                read_bytes: 0,
                keys,
                creates: with_hour(creates),
                trades: Loaded::Derived(hour, Box::new(d)),
                order: if run.order {
                    Some(Order::open(&self.dir, &files)?)
                } else {
                    None
                },
                signals: None,
            }));
        }
        let stop = || run.stopped();
        let Some(h) = all.read(&files, &stop)? else {
            return Ok(None);
        };
        run.count.lock().unwrap().sealed += 1;
        if !creations_only {
            run.trades(h.pieces.iter().map(|p| p.len() as u64).sum());
        }
        Ok(Some(Input {
            hour: Some(hour),
            read_bytes: SEALED_READ_BYTES,
            keys: h.keys,
            creates: with_hour(h.creates),
            trades: Loaded::Mem(if creations_only {
                Vec::new()
            } else {
                h.pieces.into_iter().map(|p| (hour, p)).collect()
            }),
            order: if run.order && !creations_only {
                Some(Order::open(&self.dir, &files)?)
            } else {
                None
            },
            signals: None,
        }))
    }

    /// Every token of an open hour, as `live_hour` reads each one. What it
    /// holds so far is published in `slot` as it grows (every
    /// [`LOAD_CHECK_MINTS`] tokens), so the memory limit stops it before it
    /// has read everything.
    fn load_open(&self, hour: i64, run: &Run, slot: &AtomicU64) -> Result<Input> {
        let mut keys = Keys::default();
        let mut creates = Vec::new();
        let mut pieces = vec![Piece::new(u32::MAX)];
        let mints = match &self.open {
            Some(Index::Open(o)) => o.mints(hour),
            Some(Index::Snapshot(s)) => s.mints(hour),
            None => Vec::new(),
        };
        for (n, mint) in mints.iter().enumerate() {
            if n % LOAD_CHECK_MINTS == 0 {
                if run.stopped() {
                    break;
                }
                if n > 0 {
                    slot.store(
                        loading_bytes(&keys, &pieces, creates.len()),
                        Ordering::Relaxed,
                    );
                    run.memory(0)?;
                }
            }
            let t = all_target(mint);
            let mut scan = Scan::new(&t);
            let mut found: Vec<(i64, u64, Option<String>)> = Vec::new();
            let mut each =
                |refs: &[RowRef], get: &dyn Fn(u32) -> Result<Arc<Vec<u8>>>| -> Result<()> {
                    let mut frame: Option<(u32, Arc<Vec<u8>>)> = None;
                    for r in refs {
                        if frame.as_ref().is_none_or(|f| f.0 != r.frame) {
                            frame = Some((r.frame, get(r.frame)?));
                        }
                        let raw = &frame.as_ref().unwrap().1;
                        // Refs come from mapped segments: a corrupt one errors.
                        let line = r
                            .start
                            .checked_add(r.len)
                            .and_then(|end| raw.get(r.start as usize..end as usize))
                            .context("journal row out of frame")?;
                        let row = row::from_json(line)?;
                        scan.row(&t, hour, &row, (r.frame, 0), None)?;
                        if row::as_str(row.get(row::MINT)) == Some(mint.as_str())
                            && let Some((time, l, signer)) = allhours::create_of(&row)
                        {
                            found.push((time, l, signer.map(str::to_owned)));
                        }
                    }
                    Ok(())
                };
            match &self.open {
                Some(Index::Open(o)) => {
                    if let Some(p) = o.postings(hour, mint, false) {
                        each(&p.refs, &|f| Ok(o.frame(&p, f)?.0))?;
                    }
                }
                Some(Index::Snapshot(s)) => {
                    if let Some(p) = s.postings(hour, mint, false) {
                        each(&p.refs, &|f| s.frame(&p, f))?;
                    }
                }
                None => {}
            }
            let skipped = scan.skipped_times();
            let batch = scan.finish(hour, BatchSource::Live, true);
            let id = keys.text_id(mint);
            let last = pieces.last_mut().unwrap();
            last.push_batch(&mut keys, id, &batch, skipped, &|_| None)?;
            if last.len() >= OPEN_PIECE {
                pieces.push(Piece::new(u32::MAX));
            }
            for (time, l, signer) in found {
                let creator = signer.map(|s| keys.text_id(&s));
                creates.push((
                    hour,
                    Create {
                        mint: id,
                        time,
                        line: u32::try_from(l).context("provider line")?,
                        creator,
                    },
                ));
            }
        }
        run.count.lock().unwrap().open += 1;
        run.trades(pieces.iter().map(|p| p.len() as u64).sum());
        Ok(Input {
            hour: Some(hour),
            read_bytes: 0,
            keys,
            creates,
            trades: Loaded::Mem(pieces.into_iter().map(|p| (hour, p)).collect()),
            // No on-chain order for an open hour: `unknownNotCovered`.
            order: None,
            signals: None,
        })
    }

    /// The blocks of sealed hours `hours` where `mints` have trades: the
    /// hours' rows (revision, content hash) in one read transaction, then
    /// the mints' postings on `threads` connections at once (random index
    /// reads: a cold read waits on the disk for several together). Postings
    /// read after a new seal of an hour are not used for it: that seal has
    /// another revision than the one read first ([`HourBlocks::of`]).
    fn hour_blocks(
        &self,
        mints: &[String],
        hours: &[i64],
        threads: usize,
        run: &Run,
    ) -> Result<HourBlocks> {
        let (first, last) = (
            hours.iter().min().copied().unwrap_or(0),
            hours.iter().max().copied().unwrap_or(0),
        );
        let c = self.conn(None)?;
        let read = token_history::thp2::in_read_tx(&c.store.db, || {
            let db = &c.store.db;
            let mut hours_of: HashMap<i64, ([u8; 32], derived::Content, BTreeSet<u32>)> =
                HashMap::new();
            for &h in hours {
                if let Some(row) = token_history::thp2::hour_row(db, h)? {
                    hours_of.insert(
                        h,
                        (
                            row.revision(),
                            derived::content_hash(db, h)?,
                            BTreeSet::new(),
                        ),
                    );
                }
            }
            Ok(hours_of)
        });
        let mut hours_of = read?;
        self.give(c);
        // Each day's rows of the hours scanned only (an older index: the
        // day's row), as `sealed::token_plan` reads them.
        let days: Vec<(i64, i64, i64)> = (first.div_euclid(24)..=last.div_euclid(24))
            .map(|d| (d, (first - d * 24).max(0), (last - d * 24).min(23)))
            .collect();
        let postings = |mints: &[String]| -> Result<Vec<(i64, u32)>> {
            // Its CPU charged to the call; stopped with it.
            let mut cpu = thread_cpu_ns();
            let c = self.conn(None)?;
            let s = &c.store;
            let out = token_history::thp2::in_read_tx(&s.db, || {
                let table = token_history::thp2::TokenLayout::of(&s.db)?.blocks();
                let mut day_rows = s.db.prepare_cached(&format!(
                    "SELECT hod,blocks FROM {table} WHERE mint=?1 AND day=?2 AND hod=-1"
                ))?;
                let mut hour_rows = s.db.prepare_cached(&format!(
                    "SELECT hod,blocks FROM {table} WHERE mint=?1 AND day=?2 AND hod>=?3 AND hod<=?4"
                ))?;
                let mut ids: Vec<u32> = Vec::with_capacity(mints.len());
                for m in mints {
                    if let Some(id) = s.id(m)? {
                        ids.push(id);
                    }
                }
                // In id order: a mint's rows are next to each other.
                ids.sort_unstable();
                let mut out = Vec::new();
                for id in ids {
                    if run.stopped() {
                        anyhow::bail!("stopped");
                    }
                    for &(day, lo, hi) in &days {
                        for mut q in [
                            day_rows.query(rusqlite::params![id, day])?,
                            hour_rows.query(rusqlite::params![id, day, lo, hi])?,
                        ] {
                            while let Some(row) = q.next()? {
                                let (hod, data): (i64, Vec<u8>) = (row.get(0)?, row.get(1)?);
                                for e in token_history::thp2::parse_entries(&data, 4)? {
                                    if e[0] < 24 && (hod == -1 || hod as u64 == e[0]) {
                                        out.push((day * 24 + e[0] as i64, u32::try_from(e[1])?));
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(out)
            });
            if out.is_ok() {
                self.give(c);
            }
            run.charge(&mut cpu)?;
            out
        };
        let per = mints.len().div_ceil(threads.clamp(1, 16)).max(1);
        let found: Vec<Result<Vec<(i64, u32)>>> = std::thread::scope(|sc| {
            let handles: Vec<_> = mints
                .chunks(per)
                .map(|part| sc.spawn(move || postings(part)))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(anyhow::anyhow!("postings thread")))
                })
                .collect()
        });
        for part in found {
            for (h, b) in part? {
                if let Some(x) = hours_of.get_mut(&h) {
                    x.2.insert(b);
                }
            }
        }
        Ok(HourBlocks { hours: hours_of })
    }

    /// One token over the call's window, read as `ctx.data` reads it: one
    /// piece per hour (plain reads), or its creations (reads with events).
    /// What it holds so far is published in `slot` after every hour read,
    /// so the memory limit stops a long window before it is all in memory.
    fn load_token(
        &self,
        mint: &str,
        hull: Window,
        creations_only: bool,
        run: &Run,
        slot: &AtomicU64,
    ) -> Result<Input> {
        let mut keys = Keys::default();
        let mut creates = Vec::new();
        let mut pieces = Vec::new();
        let id = keys.text_id(mint);
        let mut after = None;
        let mut held = 0u64;
        let far = Instant::now() + Duration::from_secs(365 * 86_400);
        // Creations need the events, the on-chain order its own columns
        // (and its `market.flags` chain bits follow it): both read whole, as
        // every read with derived reads off (`ReadOptions::derived_reads`).
        let fast = self.options.derived_reads && !creations_only && !run.order;
        while !run.stopped() {
            let r = ReadRequest {
                scope: Scope::Token(mint.to_owned()),
                since_ms: hull.since,
                until_ms: hull.until,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: after,
                // Trades are a plain read's (a read with events makes the
                // operations of some event rows, a migration's buy, events);
                // creations come from a read with events.
                with_market: !fast,
                with_events: creations_only,
                with_order: run.order && !creations_only,
                with_tx: false,
                // Only the columns a piece takes (`Piece::push_rows`): the
                // read is then served from the derived files when current
                // (`crate::slim`, same values), else from the blocks.
                columns: fast.then_some({
                    use funrun_proto::columns::column::{M_FLAGS, TRADER};
                    TOKEN_COLUMNS
                        | if run.trader { TRADER } else { 0 }
                        | if run.market_flags { M_FLAGS } else { 0 }
                }),
                market_columns_listed: false,
            };
            let got = self.read_export(&r, u32::MAX, far).map_err(ReadErrorBox)?;
            let Some(b) = got.batch else { break };
            after = Some(b.hour);
            if let Some(m) = &b.market {
                for i in 0..b.len {
                    if b.side[i] == funrun_proto::columns::SIDE_EVENT
                        && m.event[i] == funrun_proto::columns::market_flags::EVENT_CREATE
                    {
                        let creator = (m.signer[i] >= 0)
                            .then(|| keys.text_id(&b.addresses[m.signer[i] as usize]));
                        creates.push((
                            b.hour,
                            Create {
                                mint: id,
                                time: b.time_ms[i] as i64,
                                line: b.line[i],
                                creator,
                            },
                        ));
                    }
                }
            }
            if !creations_only {
                let mut p = Piece::new(u32::MAX);
                p.push_batch(&mut keys, id, &b, got.skipped_times, &|_| None)?;
                run.trades(p.len() as u64);
                held += p.bytes();
                pieces.push((b.hour, p));
            }
            slot.store(
                held + keys.bytes() + creates.len() as u64 * CREATE_BYTES,
                Ordering::Relaxed,
            );
            run.memory(0)?;
        }
        Ok(Input {
            hour: None,
            read_bytes: 0,
            keys,
            creates,
            trades: Loaded::Mem(pieces),
            order: None,
            signals: None,
        })
    }
}

/// Workers of a pass over `jobs`.
fn pass_threads(run: &Run, jobs: &[Job]) -> usize {
    run.control
        .budget
        .threads
        .clamp(1, 64)
        .min(jobs.len().max(1))
}

/// A token read's target for every trade of `key`.
fn all_target(key: &str) -> Target<'_> {
    Target {
        key,
        wallet: false,
        side: SideFilter::Any,
        since: i64::MIN,
        until: i64::MAX,
        with_signatures: false,
        market: true,
        events: false,
        order: false,
        tx: false,
        signed_virtual: false,
        quote_price_sol: false,
        token_owner: false,
    }
}

// ---- passes ----------------------------------------------------------------------

/// The creations of each job in a window.
struct CreationsWork {
    window: Window,
}

impl Work for CreationsWork {
    type Out = Vec<(Key, Creation)>;
    fn creations_only(&self) -> bool {
        true
    }
    fn out_bytes(&self, out: &Self::Out) -> u64 {
        eval::vec_bytes(out) + out.len() as u64 * 32
    }
    fn work(&self, input: Input, _run: &Run, _slot: &AtomicU64) -> Result<Self::Out> {
        let mut out = Vec::new();
        for (h, c) in &input.creates {
            if !self.window.contains(c.time) {
                continue;
            }
            out.push((
                input.keys.list[c.mint as usize].clone(),
                Creation::new(
                    *h,
                    c.line,
                    c.time,
                    c.creator.map(|k| input.keys.list[k as usize].clone()),
                ),
            ));
        }
        Ok(out)
    }
}

/// Runs plans (or stages) over a job: per plan its groups, ids of the job's
/// dictionary.
struct PlansWork<'a> {
    plans: &'a [CPlan],
    shared: &'a Shared<'a>,
    /// Shards of the anchored plans' items (`anchor::Shards`).
    shards: usize,
}

/// A job's groups per plan, its dictionary and hour file, and per anchored
/// plan its items cut by shard.
type PlansOut = (Vec<Groups>, Keys, Option<i64>, Vec<Option<anchor::Split>>);

impl Work for PlansWork<'_> {
    type Out = PlansOut;
    fn out_bytes(&self, out: &Self::Out) -> u64 {
        out.0.iter().map(Groups::mem).sum::<u64>()
            + out.1.bytes()
            + out
                .3
                .iter()
                .flatten()
                .map(anchor::Split::bytes)
                .sum::<u64>()
    }
    fn work(&self, mut input: Input, run: &Run, slot: &AtomicU64) -> Result<Self::Out> {
        let mut groups: Vec<Groups> = self.plans.iter().map(Groups::new).collect();
        // The input: the hour's pieces in memory, or its derived file.
        let base = input.keys.bytes()
            + input.read_bytes
            + match &input.trades {
                Loaded::Mem(pieces) => pieces.iter().map(|(_, p)| p.bytes()).sum::<u64>(),
                Loaded::Derived(_, d) => d.bytes() as u64,
            };
        let mut order = input.order.take();
        let want_order = run.order;
        let signals = input.signals.take();
        let marks = |h: i64| -> Option<&crate::signals::HourSignals> {
            signals
                .as_ref()?
                .iter()
                .find(|x| x.0 == h)
                .and_then(|x| x.1.as_deref())
        };
        let mut hp: Vec<HourPlan> = Vec::new();
        let mut current = i64::MIN;
        let keys = &input.keys;
        // A derived file's chunk is decoded into a piece of its own.
        let decoded = matches!(input.trades, Loaded::Derived(..));
        let mut each = |h: i64, p: &Piece, groups: &mut Vec<Groups>| -> Result<()> {
            if h != current || hp.is_empty() {
                hp.clear();
                hp.extend(self.plans.iter().map(|c| HourPlan::new(c, h, keys)));
                current = h;
            }
            for (k, g) in hp.iter_mut().zip(groups.iter_mut()) {
                k.consume(p, keys, self.shared, g);
            }
            slot.store(
                base + if decoded { p.bytes() } else { 0 }
                    + groups.iter().map(Groups::mem).sum::<u64>(),
                Ordering::Relaxed,
            );
            run.memory(0)
        };
        let mut flags = |h: i64, p: &mut Piece| -> Result<()> {
            if signals.is_some() {
                let mut v = std::mem::take(&mut p.signal_flags);
                crate::signals::fill(marks(h), &p.line, &p.op, &mut v);
                p.signal_flags = v;
            }
            match order.as_mut() {
                Some(o) => o.fill(p),
                None if want_order => {
                    // Open hours and token reads carry theirs (or none).
                    if p.order_flags.len() != p.len() {
                        p.order_flags = vec![hour::ORDER_UNKNOWN; p.len()];
                        p.order_tx = vec![token_history::order::NO_TX; p.len()];
                        p.order_event = vec![token_history::order::NO_EVENT; p.len()];
                    }
                    Ok(())
                }
                None => Ok(()),
            }
        };
        match &mut input.trades {
            Loaded::Mem(pieces) => {
                for (h, p) in pieces.iter_mut() {
                    if run.stopped() {
                        break;
                    }
                    flags(*h, p)?;
                    each(*h, p, &mut groups)?;
                }
            }
            Loaded::Derived(h, d) => {
                for i in 0..d.chunks() {
                    if run.stopped() {
                        break;
                    }
                    // Not read: none of its trades can pass a plan.
                    if !d.has(i) {
                        continue;
                    }
                    let mut p = d.piece(i, keys)?;
                    flags(*h, &mut p)?;
                    each(*h, &p, &mut groups)?;
                }
            }
        }
        let mut splits = Vec::with_capacity(self.plans.len());
        for (p, g) in self.plans.iter().zip(groups.iter_mut()) {
            splits.push(p.anchored.then(|| {
                anchor::finish_items(&mut g.items);
                anchor::split(std::mem::take(&mut g.items), &input.keys, self.shards)
            }));
        }
        Ok((groups, input.keys, input.hour, splits))
    }
}
