//! `funrun_proto::columns::HistoryReader` straight over the THP2 files.
//!
//! One `read_hour` returns the operations of one stored hour, in provider
//! order `(hour, line, op)`, as columns. It follows the rules of
//! `serve::query::page` (same sources, filters, rejected-operation counting
//! and coverage), so a guest iterating the hours of a window sees exactly the
//! operations the paginated HTTP route returns; `tests/equivalence.rs` checks
//! it on the same stores.
//!
//! What it does not do: build a `serde_json::Value` per row, hash ids, or
//! hold a SQLite read transaction while it decompresses. Each call reads the
//! index in short transactions (a few primary-key lookups each) and the block
//! files outside them; a sealed hour whose index row changes meanwhile is read
//! again (see [`sealed`]).
//!
//! Open (unsealed) live hours come from `serve::open::OpenHours`, rebuilt from
//! the journal files: either by this process ([`Live::Ticker`]) or once for
//! every sandbox by a publisher whose index is mapped read-only
//! ([`Live::Snapshot`], see [`snapshot`]).
use anyhow::Result;
use funrun_proto::columns::{
    BatchSource, HistoryReader, HourBatch, ReadError, ReadRequest, ReadResult, Scope, SideFilter,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};
use token_history::{
    serve::{
        open::{LiveCoverage, LiveCurves, OpenHours, RowRef},
        query::{self, ApiError, MAX_WINDOW_MS},
    },
    thp2::Store,
};

mod ahead;
mod allhours;
mod b58;
mod batch;
pub mod checks;
pub mod compute;
mod days;
pub mod derived;
pub mod export;
mod flat;
mod hint;
mod many;
#[doc(hidden)]
pub mod profile;
mod row;
mod sealed;
pub mod signals;
mod slim;
pub mod snapshot;
pub mod token_snap;

/// Test knobs.
#[doc(hidden)]
pub mod testing {
    /// How many trades and creations each sealed hour files `d` hours
    /// after the hour of their time (`file hour - floor(timeMs / 1 h)`):
    /// the token snapshots' `carry` and wakes rely on `d` in `-1..=1`, as
    /// token reads do.
    pub fn filing_offsets(
        dir: &std::path::Path,
    ) -> anyhow::Result<std::collections::BTreeMap<i64, u64>> {
        const H: i64 = 3_600_000;
        let mut a = crate::allhours::AllHours::open(dir)?;
        let hours: Vec<i64> = a.store.hours.keys().copied().collect();
        let mut out = std::collections::BTreeMap::new();
        for hour in hours {
            let Some(files) = a.files(hour)? else {
                continue;
            };
            let x = a.read(&files, &|| false)?.unwrap();
            let times = x
                .pieces
                .iter()
                .flat_map(|p| p.time.iter().copied())
                .chain(x.creates.iter().map(|c| c.time));
            for t in times {
                *out.entry(hour - t.div_euclid(H)).or_default() += 1;
            }
        }
        Ok(out)
    }

    /// SHA-256 (hex) of what every sealed hour of the store gives the
    /// derived files (`allhours`: every column of every trade, rejected
    /// times, creations, addresses by text), hours in order: the reader's
    /// output that `derived::RULES` versions (`tests/derived_rules.rs`).
    pub fn derived_rules_digest(dir: &std::path::Path) -> anyhow::Result<String> {
        use sha2::{Digest, Sha256};
        let mut a = crate::allhours::AllHours::open(dir)?;
        let mut hours: Vec<i64> = a.store.hours.keys().copied().collect();
        hours.sort_unstable();
        let mut h = Sha256::new();
        let none = crate::compute::hour::NONE;
        for hour in hours {
            let Some(files) = a.files(hour)? else {
                continue;
            };
            let x = a.read(&files, &|| false)?.unwrap();
            let k = |id: u32| {
                if id == none {
                    String::new()
                } else {
                    x.keys.list[id as usize].text()
                }
            };
            h.update(hour.to_le_bytes());
            for p in &x.pieces {
                h.update(format!("piece {} {}\n", p.block, p.runs.len()));
                let mut at = 0usize;
                for r in &p.runs {
                    h.update(format!("run {} {} {:?}\n", k(r.mint), r.n, r.skipped));
                    for i in at..at + r.n as usize {
                        h.update(format!(
                            "{} {} {} {} {} {} {} {} {} {} {} {} {} {}\n",
                            p.time[i],
                            p.side[i],
                            p.protocol[i],
                            k(p.quote[i]),
                            p.quote_raw[i],
                            p.token_raw[i],
                            p.token_decimals[i],
                            p.quote_decimals[i],
                            p.line[i],
                            p.op[i],
                            k(p.trader[i]),
                            p.market_flags[i],
                            p.pos[i],
                            p.slot[i]
                        ));
                    }
                    at += r.n as usize;
                }
            }
            for c in &x.creates {
                h.update(format!(
                    "create {} {} {} {:?}\n",
                    k(c.mint),
                    c.time,
                    c.line,
                    c.creator.map(k)
                ));
            }
        }
        Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
    }

    /// Serves the per-day wallet indexes' hints (file probes, read-ahead of
    /// their tables and chunks) on the reading thread instead of the read
    /// queue's I/O threads: a read then uses an index whose bytes are cached
    /// from its first hour, deterministically. For the calling thread.
    pub fn inline_day_hints(on: bool) {
        crate::days::inline_hints(on);
    }

    /// The per-day wallet indexes' hints served on the reading thread
    /// without reading anything ahead: a probe still records the file, but
    /// no hint ever brings its bytes into the page cache. A read then uses
    /// an index only if its bytes were cached otherwise (never by a
    /// blocking read of its own). For the calling thread.
    pub fn day_hints_without_read_ahead(on: bool) {
        crate::days::no_read_ahead(on);
    }

    /// `(jobs, bytes, refused)` of the per-day wallet index hints of the
    /// calling thread so far: jobs taken by the read queue (or served
    /// inline) and their bytes, one job per day's index; jobs refused.
    pub fn day_hints() -> (u64, u64, u64) {
        crate::days::hinted()
    }
}

pub use ahead::ReadAhead;
pub use batch::batch_bytes;
pub use flat::{
    DECODER_ENV, FrameCounts, batch_difference, decoder_choice, frame_counts, set_flat,
};
/// The process-wide read queue (`funrun-sandbox --probe` checks it starts
/// under seccomp).
#[doc(hidden)]
pub use token_history::read_queue;
/// Lets this process read the store's index (WAL mode) without writing its
/// `-shm`: funrun's orchestrator and sandboxes, which must write nothing in
/// the store ([`token_history::index_file::allow_readonly_shm`]). Call
/// before the first [`ColumnsReader::open`].
pub fn allow_readonly_index_shm() {
    token_history::index_file::allow_readonly_shm();
}

pub const HOUR: i64 = 3_600_000;

/// Tests only: a hook run by a sealed hour's read between its plan and the
/// opening of its files (both ways: the window's plan and the per-hour
/// plan), to change the index there. One relaxed load when unset.
#[doc(hidden)]
pub mod test_hooks {
    use std::{
        path::Path,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering::Relaxed},
        },
    };

    /// Called with the store's directory and the hour about to be opened.
    pub type Hook = Arc<dyn Fn(&Path, i64) + Send + Sync>;
    static SET: AtomicBool = AtomicBool::new(false);
    static HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    /// Sets (or, `None`, removes) the hook, for the whole process: a hook
    /// should act only on its test's own store directory.
    pub fn set_before_open(hook: Option<Hook>) {
        let mut h = HOOK.lock().unwrap_or_else(|e| e.into_inner());
        SET.store(hook.is_some(), Relaxed);
        *h = hook;
    }

    pub(crate) fn before_open(dir: &Path, hour: i64) {
        if SET.load(Relaxed) {
            let hook = HOOK.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if let Some(hook) = hook {
                hook(dir, hour);
            }
        }
    }

    static BLOCKS_SET: AtomicBool = AtomicBool::new(false);
    static BLOCKS_HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    /// Like [`set_before_open`], called on a wallet hour read the per-hour
    /// way, between its `hours` row and its block locations (two read
    /// transactions).
    pub fn set_before_blocks(hook: Option<Hook>) {
        let mut h = BLOCKS_HOOK.lock().unwrap_or_else(|e| e.into_inner());
        BLOCKS_SET.store(hook.is_some(), Relaxed);
        *h = hook;
    }

    pub(crate) fn before_blocks(dir: &Path, hour: i64) {
        if BLOCKS_SET.load(Relaxed) {
            let hook = BLOCKS_HOOK
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(hook) = hook {
                hook(dir, hour);
            }
        }
    }
}

/// Where the open live hours come from.
pub enum Live {
    /// Sealed hours only.
    Off,
    /// An index ticked by the caller (`token-api`, tests).
    Shared(Arc<OpenHours>),
    /// The reader keeps its own index, ticked by a thread at this interval.
    /// `OpenHours::tick` only reads files (`live/*.jsonl.zst`, `live/last_rx`,
    /// `live/sealed/`, the index read-only), so a read-only sandbox can run it.
    /// Every process pays the whole index: see `examples/live_cost.rs`.
    Ticker(Duration),
    /// The index published in this directory by [`snapshot::Publisher`]
    /// (`funrun-live-index`), read in place; no thread, no journal parsing.
    Snapshot(PathBuf),
}

/// The open-hours index a reader uses.
enum Index {
    Open(Arc<OpenHours>),
    Snapshot(snapshot::Reader),
}
impl Index {
    fn curves(&self) -> &dyn LiveCurves {
        match self {
            Index::Open(o) => &**o,
            Index::Snapshot(s) => s,
        }
    }
}

struct Ticker {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}
impl Drop for Ticker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// A read connection with the hour list it last saw.
struct Conn {
    store: Store,
    version: Option<i64>,
    /// A token's postings of the last plan, reused by the next `read_hour`
    /// calls (and their hours' plans) while the index did not change.
    postings: Option<sealed::TokenPostings>,
    /// The block plan of the window last read ([`ReadOptions::window_plan`]).
    window: Option<sealed::WindowPlan>,
    /// Whether `window`'s block locations were read (`WindowPlan::locate`).
    located: bool,
    /// `index.sqlite` (the file of `store.db`), read to prefetch index pages
    /// ([`ReadOptions::index_prefetch`]).
    /// A shared descriptor, never closed while in use
    /// ([`token_history::index_file::handle`]).
    index: Option<std::sync::Arc<std::fs::File>>,
    /// Root page and page size of table `blocks`, as of the plan's version.
    tree: Option<sealed::Tree>,
    /// What the last plan read of the index for its window, reused by the
    /// next `read_hour` calls while the index did not change
    /// ([`ReadOptions::window_plan`]).
    cached: Cached,
    /// Per-day wallet indexes read so far ([`ReadOptions::wallet_days`]).
    days: days::Days,
}

/// Index reads kept by a connection, each as of index version `.0`.
#[derive(Default)]
struct Cached {
    /// Dictionary id of a key.
    key: Option<(i64, String, Option<u32>)>,
    /// `query::stored_gaps` of a window `(since, until)`.
    gaps: Option<(i64, (i64, i64), Vec<Value>)>,
}

/// What a reader does beyond reading each hour on its own. Every part can
/// be turned off; [`ReadOptions::from_env`] reads the switches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    /// Plan the sealed hours of a window once (their `hours` rows, a
    /// token's block locations: one query per table) and reuse it, with the
    /// key's id and the window's stored gaps, while `PRAGMA data_version`
    /// does not change. Off: each hour planned by its own queries.
    /// `TOKEN_HISTORY_WINDOW_PLAN=off`.
    pub window_plan: bool,
    /// Before the index lookups of a window's blocks (or of a wallet's
    /// blocks in an hour), read the `blocks` B-tree pages they will visit,
    /// overlapped, instead of letting SQLite wait on them one by one.
    /// A hint only (SQLite still reads them). `TOKEN_HISTORY_INDEX_PREFETCH=off`.
    pub index_prefetch: bool,
    /// Read-ahead of the next hours of a read, once a caller has read two
    /// hours in a row (see `ahead.rs`): readahead hints only, sent by the
    /// read queue's I/O threads. `None`: off (`TOKEN_HISTORY_READ_AHEAD=off`).
    /// Needs `window_plan` for a token's blocks.
    pub read_ahead: Option<ReadAhead>,
    /// A wallet read skips, without opening them, the hours where the day's
    /// wallet index (`days/<day>/wallets.idx`, `token_history::wallet_day_index`)
    /// says the wallet has no entry, when it is current for the hour; any
    /// other hour is read the per-hour way. `TOKEN_HISTORY_WALLET_DAYS=off`.
    pub wallet_days: bool,
    /// A token read with only pre-decoded columns (`ReadRequest::fast`)
    /// reads each sealed hour from its derived file when current
    /// (`crate::slim`), else from its blocks. `TOKEN_HISTORY_DERIVED_READS=off`.
    pub derived_reads: bool,
    /// `ctx.compute` over hours, when its plans can count the trades of a
    /// few known mints only (`tokens`, `created`): reads of each hour's
    /// derived file only the chunks of the blocks their postings name.
    /// `TOKEN_HISTORY_COMPUTE_BLOCKS=off`.
    pub compute_blocks: bool,
    /// After a token's hour read from its derived file, a readahead hint of
    /// the token's chunks of its next planned hour when that hour's file
    /// was opened lately (nothing read to plan it): read while the caller
    /// handles this hour. `TOKEN_HISTORY_DERIVED_AHEAD=off`.
    pub derived_ahead: bool,
}

impl Default for ReadOptions {
    fn default() -> Self {
        ReadOptions {
            window_plan: true,
            index_prefetch: true,
            read_ahead: Some(ReadAhead::default()),
            wallet_days: true,
            derived_reads: true,
            compute_blocks: true,
            derived_ahead: true,
        }
    }
}

/// Positive integer switch `name`, if set.
fn number(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.trim().parse().ok()
}

/// Whether switch `name` is off (`off`, `0` or `false`).
fn off(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| matches!(v.trim(), "off" | "0" | "false"))
}

impl ReadOptions {
    /// The defaults, with the environment's switches applied.
    pub fn from_env() -> Self {
        let d = ReadAhead::default();
        let read_ahead = ReadAhead {
            hours: number("TOKEN_HISTORY_READ_AHEAD_HOURS").map_or(d.hours, |h| h as usize),
            bytes: number("TOKEN_HISTORY_READ_AHEAD_MB").map_or(d.bytes, |mb| mb << 20),
        };
        ReadOptions {
            window_plan: !off("TOKEN_HISTORY_WINDOW_PLAN"),
            index_prefetch: !off("TOKEN_HISTORY_INDEX_PREFETCH"),
            read_ahead: (!off("TOKEN_HISTORY_READ_AHEAD")
                && read_ahead.hours > 0
                && read_ahead.bytes > 0)
                .then_some(read_ahead),
            wallet_days: !off("TOKEN_HISTORY_WALLET_DAYS"),
            derived_reads: !off("TOKEN_HISTORY_DERIVED_READS"),
            compute_blocks: !off("TOKEN_HISTORY_COMPUTE_BLOCKS"),
            derived_ahead: !off("TOKEN_HISTORY_DERIVED_AHEAD"),
        }
    }
}

pub struct ColumnsReader {
    dir: PathBuf,
    /// Where `derived/<hour>/cols.t2` lives (defaults to `dir`).
    derived_dir: PathBuf,
    open: Option<Index>,
    pool: Mutex<Vec<Conn>>,
    options: ReadOptions,
    /// Each caller's read in progress ([`ReadOptions::read_ahead`]).
    ahead: ahead::Callers,
    /// Hint streams of the last batch of each caller ([`HistoryReader::hint_reads`]).
    batches: hint::Batches,
    /// Blocks planned per window at most (`sealed::PLANNED_BLOCKS`; lowered
    /// by tests).
    planned_blocks: usize,
    /// CPU time a batch hint plans at most (`hint::CPU_BUDGET_NS`; changed
    /// by tests).
    hint_budget_ns: u64,
    /// Window plans made so far (tests, measurements).
    window_plans: std::sync::atomic::AtomicU64,
    /// Derived files opened for reads of a few chunks, by hour.
    derived: Mutex<DerivedCache>,
    /// Hours read from derived files so far (tests, measurements).
    derived_hours: std::sync::atomic::AtomicU64,
    /// Trades a group of a `tokenTradesMany` hour gathers at most
    /// (`many::GROUP_TRADES`; lowered by tests).
    many_group_trades: u64,
    _ticker: Option<Ticker>,
}

const POOL: usize = 16;
/// Derived files a reader keeps open for reads of a few chunks: well under
/// a sandbox's open-file limit (256), whatever the window read.
const DERIVED_OPEN: usize = 32;
/// Bytes of derived files' tails ([`derived::Meta`]: about 60 KB per real
/// hour) a reader keeps, files closed: a 30-day window (720 hours) read
/// token after token opens each file once, then reopens it (no read).
const DERIVED_META_BYTES: usize = 64 << 20;

/// The derived files of the hours read lately: their tails checked and
/// decoded (many hours, no file held), a few of them open.
#[derive(Default)]
struct DerivedCache {
    meta: HashMap<i64, Arc<derived::Meta>>,
    meta_bytes: usize,
    open: HashMap<i64, Arc<derived::Partial>>,
    /// Bounds (0: the defaults; changed by tests and measurements).
    max_open: usize,
    max_meta_bytes: usize,
}

impl DerivedCache {
    fn get(
        &self,
        hour: i64,
        row: &token_history::thp2::HourRow,
        seal: derived::Content,
    ) -> Option<Arc<derived::Meta>> {
        self.meta
            .get(&hour)
            .filter(|m| m.row == *row && m.seal == seal)
            .cloned()
    }

    fn put(&mut self, hour: i64, p: &Arc<derived::Partial>) {
        let max_open = if self.max_open == 0 {
            DERIVED_OPEN
        } else {
            self.max_open
        };
        let max_bytes = if self.max_meta_bytes == 0 {
            DERIVED_META_BYTES
        } else {
            self.max_meta_bytes
        };
        // Each holds a file open: the oldest hour goes first (a window read
        // token after token goes on reading the later ones).
        self.open.remove(&hour);
        while self.open.len() >= max_open {
            let Some(&oldest) = self.open.keys().min() else {
                break;
            };
            self.open.remove(&oldest);
        }
        self.open.insert(hour, p.clone());
        if !self
            .meta
            .get(&hour)
            .is_some_and(|m| Arc::ptr_eq(m, &p.meta))
        {
            if let Some(old) = self.meta.remove(&hour) {
                self.meta_bytes -= old.bytes();
            }
            let bytes = p.meta.bytes();
            while self.meta_bytes + bytes > max_bytes {
                let Some(&oldest) = self.meta.keys().min() else {
                    break;
                };
                let old = self.meta.remove(&oldest).unwrap();
                self.meta_bytes -= old.bytes();
            }
            self.meta_bytes += bytes;
            self.meta.insert(hour, p.meta.clone());
        }
    }
}

impl ColumnsReader {
    pub fn open(dir: &Path, live: Live) -> Result<Self> {
        let (open, ticker) = match live {
            Live::Off => (None, None),
            Live::Shared(o) => (Some(Index::Open(o)), None),
            Live::Snapshot(d) => (Some(Index::Snapshot(snapshot::Reader::new(&d, dir))), None),
            Live::Ticker(every) => {
                let o = Arc::new(OpenHours::new());
                let stop = Arc::new(AtomicBool::new(false));
                let handle = {
                    let (o, stop, dir) = (o.clone(), stop.clone(), dir.to_owned());
                    std::thread::Builder::new()
                        .name("history-columns-live".into())
                        .spawn(move || {
                            while !stop.load(Ordering::Relaxed) {
                                // Errors stay inside the index (last good state served).
                                let _ = o.tick(&dir, query::now_ms());
                                std::thread::sleep(every);
                            }
                        })?
                };
                (
                    Some(Index::Open(o)),
                    Some(Ticker {
                        stop,
                        handle: Some(handle),
                    }),
                )
            }
        };
        let reader = Self {
            dir: dir.to_owned(),
            derived_dir: dir.to_owned(),
            open,
            pool: Mutex::new(Vec::new()),
            options: ReadOptions::from_env(),
            ahead: ahead::Callers::default(),
            batches: hint::Batches::default(),
            planned_blocks: sealed::PLANNED_BLOCKS,
            hint_budget_ns: hint::CPU_BUDGET_NS,
            window_plans: Default::default(),
            derived: Mutex::new(DerivedCache::default()),
            derived_hours: Default::default(),
            many_group_trades: many::GROUP_TRADES,
            _ticker: ticker,
        };
        // Fail early on a directory that is not a THP2 store.
        let c = reader.conn(None)?;
        reader.give(c);
        Ok(reader)
    }

    /// This reader with `options` instead of [`ReadOptions::from_env`].
    pub fn with_options(mut self, options: ReadOptions) -> Self {
        self.options = options;
        self
    }

    /// Reads `derived/<hour>/cols.t2` from `derived_dir` instead of the store
    /// directory (for read-only benchmarks).
    #[doc(hidden)]
    pub fn with_derived_dir(mut self, derived_dir: PathBuf) -> Self {
        self.derived_dir = derived_dir;
        self
    }

    pub fn options(&self) -> &ReadOptions {
        &self.options
    }

    /// This reader with at most `n` blocks planned per window (tests).
    #[doc(hidden)]
    pub fn with_planned_blocks(mut self, n: usize) -> Self {
        self.planned_blocks = n.max(1);
        self
    }

    /// This reader with batch hints planning `ns` of CPU time at most
    /// (tests, measurements).
    #[doc(hidden)]
    pub fn with_hint_budget_ns(mut self, ns: u64) -> Self {
        self.hint_budget_ns = ns;
        self
    }

    /// This reader with `tokenTradesMany` groups of at most `n` trades
    /// (tests: groups of one token each with `n = 1`).
    #[doc(hidden)]
    pub fn with_many_group_trades(mut self, n: u64) -> Self {
        self.many_group_trades = n;
        self
    }

    /// Hint streams the calling thread's last batch hint opened and its
    /// reads have not closed yet (tests).
    #[doc(hidden)]
    pub fn open_hint_streams(&self) -> usize {
        self.batches.open_here()
    }

    /// Window plans made so far (tests, measurements).
    #[doc(hidden)]
    pub fn window_plans(&self) -> u64 {
        self.window_plans.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Starts recording the hours read ahead (tests, measurements).
    #[doc(hidden)]
    pub fn record_read_ahead(&self) {
        *self.ahead.log.lock().unwrap() = Some(Vec::new());
    }

    /// The hours read ahead since [`Self::record_read_ahead`], and what.
    #[doc(hidden)]
    pub fn read_ahead_log(&self) -> Vec<(i64, &'static str)> {
        self.read_ahead_log_by_scope()
            .into_iter()
            .map(|(_, h, w)| (h, w))
            .collect()
    }

    /// [`Self::read_ahead_log`] with the scope (mint or wallet) of each entry.
    #[doc(hidden)]
    pub fn read_ahead_log_by_scope(&self) -> Vec<(String, i64, &'static str)> {
        self.ahead.log.lock().unwrap().clone().unwrap_or_default()
    }

    /// A pooled connection (a new one when none fits): preferably one whose
    /// last read was of `key`, which keeps that read's plan.
    fn conn(&self, key: Option<&str>) -> Result<Conn> {
        // A connection to an index replaced since (`history2 drop-wallet-tables`)
        // would never see new hours.
        let ino = Store::index_inode(&self.dir)?;
        {
            let mut pool = self.pool.lock().unwrap();
            pool.retain(|c| c.store.index_ino == ino);
            let same = key.and_then(|k| {
                pool.iter()
                    .rposition(|c| c.cached.key.as_ref().is_some_and(|(_, kk, _)| kk == k))
            });
            if let Some(i) = same {
                return Ok(pool.remove(i));
            }
            if let Some(c) = pool.pop() {
                return Ok(c);
            }
        }
        #[allow(unused_mut)]
        let mut store = Store::open(&self.dir)?;
        #[cfg(feature = "profile")]
        store.db.trace(Some(profile::sql));
        // The same file as the connection's (the index can be replaced by a rename).
        let index =
            token_history::index_file::handle(&self.dir.join("index.sqlite"), store.index_ino);
        Ok(Conn {
            store,
            version: None,
            postings: None,
            window: None,
            located: true,
            index,
            tree: None,
            cached: Cached::default(),
            days: days::Days::default(),
        })
    }
    /// `f` on a pooled connection's store, as [`Store::open`] would give it
    /// (hours current, counters at zero), with statement-level reads (no
    /// snapshot transaction held for the request): no new connection, index
    /// schema and hour list read per request.
    fn with_store(&self, f: impl FnOnce(&mut Store) -> Result<Value>) -> Result<Value, ReadError> {
        let mut c = self.conn(None).map_err(read_error)?;
        let out = (|| {
            let version: i64 = c
                .store
                .db
                .query_row("PRAGMA data_version", [], |r| r.get(0))?;
            if c.version != Some(version) {
                reload_hours(&mut c.store)?;
                c.version = Some(version);
            }
            c.store.begin_request();
            f(&mut c.store)
        })()
        .map_err(read_error);
        // As after a read: a storage failure drops the connection; one left
        // inside a transaction is never reused.
        if c.store.db.is_autocommit()
            && out
                .as_ref()
                .err()
                .is_none_or(|e| !STORAGE.contains(&e.code.as_str()))
        {
            self.give(c);
        }
        out
    }

    fn give(&self, c: Conn) {
        let mut pool = self.pool.lock().unwrap();
        if pool.len() < POOL {
            pool.push(c);
        }
    }

    fn read(&self, r: &ReadRequest) -> ReadResult {
        // Hinted by the caller's last batch: done once read, whatever the outcome.
        let hinted = self.batches.take(r);
        let out = self.read_unhinted(r);
        if let Some(stream) = hinted {
            hint::end(stream);
        }
        out
    }

    /// Hours read from derived files so far.
    pub fn derived_hours(&self) -> u64 {
        self.derived_hours.load(Ordering::Relaxed)
    }

    /// Whether `r` is read from derived files when they are current.
    pub(crate) fn reads_derived(&self, r: &ReadRequest) -> bool {
        self.options.derived_reads && r.fast() && matches!(r.scope, Scope::Token(_))
    }

    /// The derived file of sealed `hour` (planned as `row`), current for it.
    fn derived_hour(
        &self,
        db: &rusqlite::Connection,
        hour: i64,
        row: &token_history::thp2::HourRow,
    ) -> Result<Arc<derived::Partial>, derived::Unusable> {
        let corrupt = |e: anyhow::Error| derived::Unusable::Corrupt(format!("{e:#}"));
        let seal = derived::content_hash(db, hour).map_err(corrupt)?;
        let known = {
            let cache = self.derived.lock().unwrap();
            if let Some(p) = cache.open.get(&hour)
                && p.meta.row == *row
                && p.meta.seal == seal
            {
                return Ok(p.clone());
            }
            cache.get(hour, row, seal)
        };
        // Known, closed since: opened again, nothing read when it is still
        // the same file.
        let p = match known.and_then(|m| derived::Partial::reopen(&self.derived_dir, &m)) {
            Some(p) => Arc::new(p),
            None => Arc::new(derived::Partial::open_planned(
                &self.derived_dir,
                db,
                row,
                hour,
                seal,
            )?),
        };
        self.derived.lock().unwrap().put(hour, &p);
        Ok(p)
    }

    /// Asks the kernel for the chunks of the token's next planned hour
    /// after `hour` (up to `last`) in its derived file, when that file was
    /// opened lately (its tail known: no read here): the next read finds
    /// them cached, read while the caller handles this hour.
    fn derived_ahead(&self, c: &Conn, id: Option<u32>, hour: i64, last: i64) {
        let (Some(id), Some(w)) = (id, c.window.as_ref()) else {
            return;
        };
        let Some((next, row, blocks, _)) = w.token_hours_after(c.version, id, hour, last).next()
        else {
            return;
        };
        let Ok(seal) = derived::content_hash(&c.store.db, next) else {
            return;
        };
        let (open, known) = {
            let cache = self.derived.lock().unwrap();
            let open = cache
                .open
                .get(&next)
                .filter(|p| p.meta.row == *row && p.meta.seal == seal)
                .cloned();
            (open, cache.get(next, row, seal))
        };
        let p = match open {
            Some(p) => p,
            None => {
                let Some(p) = known.and_then(|m| derived::Partial::reopen(&self.derived_dir, &m))
                else {
                    return;
                };
                let p = Arc::new(p);
                self.derived.lock().unwrap().put(next, &p);
                p
            }
        };
        let ids: Vec<u32> = blocks.iter().map(|b| b.id).collect();
        p.will_need_blocks(&self.derived_dir, &ids, next);
    }

    /// Bounds of the derived files kept: open, and bytes of tails kept
    /// closed (tests, measurements).
    #[doc(hidden)]
    pub fn with_derived_cache(self, open: usize, meta_bytes: usize) -> Self {
        {
            let mut c = self.derived.lock().unwrap();
            c.max_open = open.max(1);
            c.max_meta_bytes = meta_bytes.max(1);
        }
        self
    }

    fn read_unhinted(&self, r: &ReadRequest) -> ReadResult {
        // Read-ahead reads blocks: not for reads of derived files.
        if self.reads_derived(r) {
            return self.read_bounded(r, None, None).map(|o| o.batch);
        }
        let Some(limits) = &self.options.read_ahead else {
            return self.read_bounded(r, None, None).map(|o| o.batch);
        };
        let mut streak = self.ahead.take(r);
        let out = self.read_bounded(r, None, streak.as_mut().map(|s| (limits, s)));
        let hour = out
            .as_ref()
            .ok()
            .and_then(|o| o.batch.as_ref())
            .map(|b| b.hour);
        self.ahead.put(r, streak, hour);
        out.map(|o| o.batch)
    }

    /// One request of an export (`export::hour_response`): the next hour
    /// with data after `after_hour`, scanning at most `max_hours` hours and
    /// stopping between hours once `deadline` is past. When it stops before
    /// the end of the window, `resume_after` is the last hour scanned (the
    /// next request's `after_hour`). Also gives the window's coverage, as
    /// computed for the read, and the timestamps of the rejected operations.
    pub fn read_export(
        &self,
        r: &ReadRequest,
        max_hours: u32,
        deadline: std::time::Instant,
    ) -> Result<ExportRead, ReadError> {
        self.read_bounded(r, Some((max_hours.max(1), deadline)), None)
    }

    /// `ahead`: this read is the second hour in a row (or later) of its
    /// caller, read ahead as far as these limits allow.
    fn read_bounded(
        &self,
        r: &ReadRequest,
        stop: Option<(u32, std::time::Instant)>,
        ahead: Option<(&ReadAhead, &mut ahead::Streak)>,
    ) -> Result<ExportRead, ReadError> {
        let (key, wallet) = match &r.scope {
            Scope::Wallet(w) => (w.as_str(), true),
            Scope::Token(m) => (m.as_str(), false),
        };
        let (since, until) = (r.since_ms, r.until_ms);
        if since < 0 || until <= since || until.saturating_sub(since) > MAX_WINDOW_MS {
            return Err(error(
                "invalid_window",
                format!(
                    "window must be non-empty, start at 0 or later and span at most {MAX_WINDOW_MS} ms"
                ),
                None,
            ));
        }
        let t = Target {
            key,
            wallet,
            side: r.side,
            since,
            until,
            with_signatures: r.with_signatures,
            market: r.reads_market(),
            events: r.with_events,
            order: r.with_order,
            tx: r.with_tx,
            signed_virtual: r
                .columns
                .is_some_and(|m| m & funrun_proto::columns::column::MARKET_SIGNED != 0),
            quote_price_sol: r
                .columns
                .is_some_and(|m| m & funrun_proto::columns::column::QUOTE_PRICE_SOL != 0),
            token_owner: r
                .columns
                .is_some_and(|m| m & funrun_proto::columns::column::TOKEN_OWNER != 0),
        };
        let mut c = self.conn(Some(key)).map_err(read_error)?;
        let out = self.read_with(&mut c, &t, r, stop, ahead);
        // A connection whose read failed for a storage reason is not reused.
        if out.as_ref().is_ok()
            || out
                .as_ref()
                .is_err_and(|e| !STORAGE.contains(&e.code.as_str()))
        {
            self.give(c);
        }
        out
    }

    fn read_with(
        &self,
        c: &mut Conn,
        t: &Target,
        r: &ReadRequest,
        stop: Option<(u32, std::time::Instant)>,
        mut ahead: Option<(&ReadAhead, &mut ahead::Streak)>,
    ) -> Result<ExportRead, ReadError> {
        let t0 = std::time::Instant::now();
        c.days
            .next_call(t.wallet && self.options.wallet_days, &self.dir, &c.store.db);
        let (first, last) = (
            t.since.div_euclid(HOUR) - 1,
            (t.until - 1).div_euclid(HOUR) + 1,
        );
        let first = first.max(r.after_hour.map_or(i64::MIN, |a| a.saturating_add(1)));
        // A read ahead plans at least the hours it reads ahead.
        let min_span = ahead.as_ref().map_or(1, |(l, _)| 1 + l.hours);
        let plan = self
            .plan(c, t, (first, last), min_span)
            .map_err(read_error)?;
        let done = |batch, skipped_times, resume_after, coverage| ExportRead {
            batch,
            skipped_times,
            resume_after,
            coverage,
        };
        profile::add(0, t0);
        require(&plan.coverage, r.allow_partial)?;
        // Sealed hours win over a journal still lingering after its seal.
        let mut sources: BTreeMap<i64, BatchSource> = BTreeMap::new();
        for h in &plan.sealed {
            sources.insert(*h, BatchSource::Sealed);
        }
        for h in &plan.live.hours {
            sources.entry(*h).or_insert(BatchSource::Live);
        }
        if first > last {
            return Ok(done(None, Vec::new(), None, plan.coverage));
        }
        let mut ext = HashMap::new();
        // Hours that intersect the window: one without operations but with a
        // coverage gap is still returned, empty and incomplete.
        let window = t.since.div_euclid(HOUR)..=(t.until - 1).div_euclid(HOUR);
        for (scanned, hour) in (first..=last).enumerate() {
            if let Some((max, deadline)) = stop
                && scanned > 0
                && (scanned >= max as usize || std::time::Instant::now() >= deadline)
            {
                return Ok(done(None, Vec::new(), Some(hour - 1), plan.coverage));
            }
            let source = sources.get(&hour).copied();
            let from_derived = |db: &rusqlite::Connection,
                                row: &token_history::thp2::HourRow,
                                blocks: &[(u32, u32)]|
             -> Option<slim::Slim> {
                let mut mask = r.batch_columns().unwrap_or(0);
                {
                    use funrun_proto::columns::column::{LINE, OP, SIGNAL_FLAGS};
                    // `signalFlags` is not in the files: joined afterwards,
                    // by line and operation.
                    if mask & SIGNAL_FLAGS != 0 {
                        mask = (mask & !SIGNAL_FLAGS) | LINE | OP;
                    }
                }
                let read = self.derived_hour(db, hour, row).and_then(|p| {
                    slim::token_hour(&p, &self.dir, row, t, mask, blocks)
                        .map_err(|e| derived::Unusable::Corrupt(format!("{e:#}")))
                });
                match read {
                    Ok(Some(s)) => {
                        self.derived_hours.fetch_add(1, Ordering::Relaxed);
                        Some(s)
                    }
                    Ok(None) => None,
                    Err(u) => {
                        derived::report(&row.name, &u);
                        None
                    }
                }
            };
            let derived: Option<sealed::FromDerived> =
                self.reads_derived(r).then_some(&from_derived);
            let scan = match source {
                Some(BatchSource::Sealed) => {
                    sealed::hour(c, &self.dir, t, hour, plan.id, &mut ext, derived)
                        .map_err(read_error)?
                }
                Some(BatchSource::Live) => Some(slim::HourScan::Blocks(Box::new(
                    self.live_hour(t, hour).map_err(read_error)?,
                ))),
                // Removed since the plan, or nothing stored for the scope.
                None => None,
            };
            let Some(scan) = scan.filter(|s| !s.is_empty()) else {
                if window.contains(&hour) && !hour_complete(&plan.coverage, hour, t.since, t.until)
                {
                    let source = source.unwrap_or(if c.store.hours.contains_key(&hour) {
                        BatchSource::Sealed
                    } else {
                        BatchSource::Live
                    });
                    let batch = empty_batch(r, t, hour, source);
                    if let Some((limits, streak)) = ahead.as_mut() {
                        ahead::send(&self.ahead, limits, &self.dir, c, t, plan.id, hour, streak);
                    }
                    return Ok(done(Some(batch), Vec::new(), None, plan.coverage));
                }
                continue;
            };
            let source = source.unwrap_or_default();
            if matches!(scan, slim::HourScan::Derived(_)) && self.options.derived_ahead {
                self.derived_ahead(c, plan.id, hour, last);
            }
            let t0 = std::time::Instant::now();
            let (batch, skipped_times) =
                self.scan_batch(c, r, t, &plan.coverage, hour, source, scan, stop.is_some())?;
            profile::add(9, t0);
            if let Some((limits, streak)) = ahead.as_mut() {
                ahead::send(&self.ahead, limits, &self.dir, c, t, plan.id, hour, streak);
            }
            return Ok(done(Some(batch), skipped_times, None, plan.coverage));
        }
        Ok(done(None, Vec::new(), None, plan.coverage))
    }

    /// The batch of a non-empty scan of `hour` (and, with `times`, the
    /// timestamps of its rejected operations): `partial_coverage` when it
    /// holds rejected operations and the read does not allow them.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn scan_batch(
        &self,
        c: &Conn,
        r: &ReadRequest,
        t: &Target,
        coverage: &Value,
        hour: i64,
        source: BatchSource,
        scan: slim::HourScan,
        times: bool,
    ) -> Result<(HourBatch, Vec<Option<i64>>), ReadError> {
        let skipped = scan.skipped();
        if skipped > 0 && !r.allow_partial {
            return Err(error(
                "partial_coverage",
                format!(
                    "hour {hour} holds {skipped} operation(s) of this scope that normalization rejects; retry with allowPartial"
                ),
                None,
            ));
        }
        let complete = skipped == 0 && hour_complete(coverage, hour, t.since, t.until);
        let skipped_times = if times {
            scan.skipped_times()
        } else {
            Vec::new()
        };
        let mut batch = scan.finish(hour, source, complete);
        if r.columns
            .is_some_and(|m| m & funrun_proto::columns::column::SIGNAL_FLAGS != 0)
        {
            let marks = match source {
                BatchSource::Sealed => {
                    signals::load(&self.dir, &c.store.db, hour).map_err(read_error)?
                }
                BatchSource::Live => None,
            };
            signals::fill(
                marks.as_deref(),
                &batch.line,
                &batch.op,
                &mut batch.signal_flags,
            );
        }
        if let Some(mask) = r.batch_columns() {
            batch = batch.select(mask);
        }
        Ok((batch, skipped_times))
    }

    /// One short read transaction: hour list, coverage, postings, table
    /// readiness; and the window's block plan from hour `scan.0` to `scan.1`.
    /// Then, outside that transaction, the locations of a token's planned
    /// blocks (`WindowPlan::locate`: index pages prefetched without holding
    /// the read lock, one query in a short transaction of its own).
    fn plan(&self, c: &mut Conn, t: &Target, scan: (i64, i64), min_span: usize) -> Result<Plan> {
        c.store.db.execute_batch("BEGIN")?;
        let t0 = std::time::Instant::now();
        let plan = self.plan_in(c, t, scan, min_span);
        let end = c
            .store
            .db
            .execute_batch(if plan.is_ok() { "COMMIT" } else { "ROLLBACK" });
        profile::tx(t0);
        let plan = plan?;
        end?;
        if !c.located {
            c.located = true;
            if let Some(w) = c.window.as_mut() {
                let tree = c.index.as_deref().zip(c.tree.as_ref());
                if !w.locate(&c.store.db, tree)? {
                    // A commit since the plan: hours planned one by one.
                    c.window = None;
                }
            }
        }
        Ok(plan)
    }

    fn plan_in(&self, c: &mut Conn, t: &Target, scan: (i64, i64), min_span: usize) -> Result<Plan> {
        let version: i64 = c
            .store
            .db
            .query_row("PRAGMA data_version", [], |r| r.get(0))?;
        if c.version != Some(version) {
            let t0 = std::time::Instant::now();
            reload_hours(&mut c.store)?;
            profile::add(1, t0);
            c.version = Some(version);
        }
        let keep = self.options.window_plan;
        if !keep {
            c.cached = Cached::default();
            c.window = None;
        }
        let s = &c.store;
        let live = self
            .open
            .as_ref()
            .map(|o| o.curves().coverage(&s.hours))
            .unwrap_or_default();
        let window = (t.since, t.until);
        let gaps = match &c.cached.gaps {
            Some((v, w, g)) if (*v, *w) == (version, window) => g.clone(),
            _ => {
                let g = query::stored_gaps(s, t.since, t.until)?;
                if keep {
                    c.cached.gaps = Some((version, window, g.clone()));
                }
                g
            }
        };
        let coverage = query::coverage_with_gaps(s, &live, t.since, t.until, gaps)?;
        let id = match &c.cached.key {
            Some((v, k, id)) if *v == version && k == t.key => *id,
            _ => {
                let id = s.id(t.key)?;
                if keep {
                    c.cached.key = Some((version, t.key.to_owned(), id));
                }
                id
            }
        };
        let mut sealed = BTreeSet::new();
        // Same days around the window as `query::page`: a token's hours from
        // its postings, a wallet's are every stored hour (probed in `wallets.t2`).
        let (first_day, last_day) = (t.since / HOUR / 24 - 1, t.until / HOUR / 24 + 1);
        if let Some(id) = id {
            if t.wallet {
                sealed.extend(
                    s.hours
                        .keys()
                        .filter(|h| (first_day * 24..(last_day + 1) * 24).contains(*h)),
                );
            } else {
                let days = (first_day, last_day);
                if !c
                    .postings
                    .as_ref()
                    .is_some_and(|p| p.matches(version, id, days))
                {
                    c.postings = Some(sealed::TokenPostings::read(&s.db, version, id, days)?);
                }
                sealed.extend(c.postings.as_ref().unwrap().hours.keys());
                // Rows written ahead of their hour's publication.
                sealed.retain(|h| s.hours.contains_key(h));
            }
            if self.options.index_prefetch {
                if c.tree.as_ref().is_none_or(|tr| tr.version != version) {
                    c.tree = sealed::Tree::read(&s.db, version)?;
                }
            } else {
                c.tree = None;
            }
            // Nothing to scan (resumed after the window's end): nothing to
            // plan. Planned again when the plan does not cover the hours to
            // read (and to read ahead).
            if keep
                && scan.0 <= scan.1
                && !c.window.as_ref().is_some_and(|w| {
                    w.covers(version, id, t.wallet, scan.0) && w.reaches(scan.0, min_span, scan.1)
                })
            {
                // A token's hours are planned a span at a time, doubling as the
                // read goes on (a read of one hour plans one); a wallet's rows,
                // one query whatever the span, at once.
                let span = match &c.window {
                    _ if t.wallet => usize::MAX,
                    Some(w) if w.continued(version, id, t.wallet, scan.0) => w.span() * 2,
                    _ => 1,
                }
                .max(min_span);
                let all: Vec<i64> = sealed.range(scan.0..=scan.1).copied().collect();
                let hours = &all[..all.len().min(span)];
                // Up to the scan's end when every sealed hour of it is planned.
                let end = match hours.last() {
                    Some(&h) if hours.len() < all.len() => h,
                    _ => scan.1,
                };
                c.window = sealed::WindowPlan::read(
                    version,
                    id,
                    t.wallet,
                    (scan.0, end),
                    hours,
                    c.postings.as_ref(),
                    self.planned_blocks,
                )?;
                c.located = false;
                self.window_plans
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        Ok(Plan {
            live,
            coverage,
            id,
            sealed,
        })
    }

    fn live_hour(&self, t: &Target, hour: i64) -> Result<batch::Scan> {
        let mut scan = batch::Scan::new(t);
        let mut each = |refs: &[RowRef], get: &dyn Fn(u32) -> Result<Arc<Vec<u8>>>| {
            Self::live_rows(t, hour, &mut scan, refs, get)
        };
        match &self.open {
            None => {}
            Some(Index::Open(o)) => {
                if let Some(p) = o.postings(hour, t.key, t.wallet) {
                    each(&p.refs, &|f| Ok(o.frame(&p, f)?.0))?;
                }
            }
            Some(Index::Snapshot(s)) => {
                if let Some(p) = s.postings(hour, t.key, t.wallet) {
                    each(&p.refs, &|f| s.frame(&p, f))?;
                }
            }
        }
        Ok(scan)
    }

    fn live_rows(
        t: &Target,
        hour: i64,
        scan: &mut batch::Scan,
        refs: &[RowRef],
        get: &dyn Fn(u32) -> Result<Arc<Vec<u8>>>,
    ) -> Result<()> {
        let mut frame: Option<(u32, Arc<Vec<u8>>)> = None;
        for r in refs {
            if frame.as_ref().is_none_or(|f| f.0 != r.frame) {
                frame = Some((r.frame, get(r.frame)?));
            }
            let raw = &frame.as_ref().unwrap().1;
            // Refs come from mapped segments: a corrupt one errors, never panics.
            let line = r
                .start
                .checked_add(r.len)
                .and_then(|end| raw.get(r.start as usize..end as usize))
                .ok_or_else(|| anyhow::anyhow!("journal row out of frame"))?;
            let row = row::from_json(line)?;
            // Journal rows always carry a line: (blk, pos) is never used.
            scan.live_tx(r.tx);
            scan.row(t, hour, &row, (r.frame, 0), None)?;
        }
        Ok(())
    }
}

struct Plan {
    live: LiveCoverage,
    coverage: Value,
    id: Option<u32>,
    /// Stored hours around the window: with postings of a token, every one
    /// for a wallet.
    sealed: BTreeSet<i64>,
}

/// What [`ColumnsReader::read_export`] answers.
pub struct ExportRead {
    /// The next hour with data, `None` when the scan stopped or ended.
    pub batch: Option<HourBatch>,
    /// Timestamp of each operation counted in `batch.skipped` (`None`:
    /// unknown, always counted).
    pub skipped_times: Vec<Option<i64>>,
    /// Set when the scan stopped early: the last hour scanned.
    pub resume_after: Option<i64>,
    /// `query::coverage_live` of the window, the one the read checked.
    pub coverage: Value,
}

/// What one read selects.
pub(crate) struct Target<'a> {
    pub key: &'a str,
    pub wallet: bool,
    pub side: SideFilter,
    pub since: i64,
    pub until: i64,
    pub with_signatures: bool,
    /// `ReadRequest::with_market` (or `with_events`).
    pub market: bool,
    /// `ReadRequest::with_events`.
    pub events: bool,
    /// `ReadRequest::with_order`.
    pub order: bool,
    /// `ReadRequest::with_tx`.
    pub tx: bool,
    /// `ReadRequest::columns` names a `column::MARKET_SIGNED` column: the
    /// batch's market holds the signed virtual reserves.
    pub signed_virtual: bool,
    /// `ReadRequest::columns` names `column::QUOTE_PRICE_SOL`: the batch
    /// holds `quote_price_sol`.
    pub quote_price_sol: bool,
    /// `ReadRequest::columns` names `column::TOKEN_OWNER`: the batch holds
    /// `token_owner`.
    pub token_owner: bool,
}
impl Target<'_> {
    /// Side code: 0 buy, 1 sell.
    pub fn accepts(&self, side: u8) -> bool {
        match self.side {
            SideFilter::Any => true,
            SideFilter::Buy => side == 0,
            SideFilter::Sell => side == 1,
        }
    }
    pub fn in_window(&self, ts: i64) -> bool {
        (self.since..self.until).contains(&ts)
    }
}

/// `Store::open_inner`'s hour list, read again after another connection committed.
fn reload_hours(s: &mut Store) -> Result<()> {
    let mut hours = HashMap::new();
    let mut widths = HashMap::new();
    let mut st =
        s.db.prepare_cached("SELECT hour,name,rows,sig_bytes FROM hours")?;
    let mut q = st.query([])?;
    while let Some(r) = q.next()? {
        let (hour, name, rows, sig): (i64, String, u64, u64) =
            (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
        let w =
            sealed::width(rows, sig).ok_or_else(|| anyhow::anyhow!("signature width of {name}"))?;
        hours.insert(hour, name);
        widths.insert(hour, w);
    }
    drop(q);
    drop(st);
    s.hours = hours;
    s.widths = widths;
    Ok(())
}

/// `query::require_coverage` as a read error.
fn require(cov: &Value, allow_partial: bool) -> Result<(), ReadError> {
    if cov["complete"] == true || allow_partial {
        return Ok(());
    }
    if cov["preparing"] == true {
        // `query::retry_after`: only the live edge (≤ 2 s) is missing.
        let edge = cov["gaps"].as_array().is_some_and(Vec::is_empty)
            && cov["beforeRetention"] == false
            && cov["liveUntilMs"]
                .as_i64()
                .zip(cov["untilMs"].as_i64())
                .is_some_and(|(served, until)| until - served <= 2000);
        return Err(error(
            "history_preparing",
            "History for the requested period is still being prepared. Please retry later, or read with allowPartial.".into(),
            Some(if edge { 1000 } else { 30_000 }),
        ));
    }
    Err(error(
        "partial_coverage",
        format!("the window is not fully covered; retry with allowPartial (coverage: {cov})"),
        None,
    ))
}

/// `coverage_live(...)["complete"]` of the part of the window in `hour`,
/// derived from the window's coverage (same gaps, horizon and live edge).
fn hour_complete(cov: &Value, hour: i64, since: i64, until: i64) -> bool {
    let (a, b) = (since.max(hour * HOUR), until.min((hour + 1) * HOUR));
    if a >= b {
        // Rows stored in a neighbouring hour's file: the window decides.
        return cov["complete"] == true;
    }
    let horizon = cov["retentionHorizonMs"].as_i64().unwrap_or(i64::MAX);
    let sealed = cov["sealedUntilMs"].as_i64().unwrap_or(0);
    let served = cov["liveUntilMs"]
        .as_i64()
        .map_or(sealed, |u| u.max(sealed));
    let gap = cov["gaps"].as_array().is_none_or(|gaps| {
        gaps.iter().any(|g| {
            g["fromMs"].as_i64().is_none_or(|f| f < b) && g["toMs"].as_i64().is_none_or(|t| t > a)
        })
    });
    a >= horizon && b <= served && !gap
}

/// The batch of an hour of the window with nothing to deliver but its
/// (incomplete) coverage.
pub(crate) fn empty_batch(
    r: &ReadRequest,
    t: &Target,
    hour: i64,
    source: BatchSource,
) -> HourBatch {
    let batch = HourBatch::empty(hour, source, t.with_signatures);
    match r.batch_columns() {
        Some(mask) => batch.select(mask),
        None => batch,
    }
}

const STORAGE: [&str; 2] = ["storage_busy", "history_unavailable"];

fn error(code: &str, message: String, retry_after_ms: Option<u64>) -> ReadError {
    ReadError {
        code: code.into(),
        message,
        retry_after_ms,
    }
}

/// Stable codes for guest code; anything unexpected is `history_unavailable`.
fn read_error(e: anyhow::Error) -> ReadError {
    if let Some(a) = e.downcast_ref::<ApiError>() {
        let message = a.detail["message"]
            .as_str()
            .map_or_else(|| format!("{} {}", a.code, a.detail), str::to_owned);
        let retry = a.detail["retryAfterSeconds"].as_u64().map(|s| s * 1000);
        return error(a.code, message, retry);
    }
    if e.is::<token_history::thp2::Changed>() {
        return error(
            "storage_busy",
            "History is being updated. Please retry shortly.".into(),
            Some(1000),
        );
    }
    let busy = e.chain().any(|cause| {
        matches!(cause.downcast_ref::<rusqlite::Error>(),
            Some(rusqlite::Error::SqliteFailure(code, _))
                if matches!(code.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
    });
    if busy {
        return error(
            "storage_busy",
            "History is being updated. Please retry shortly.".into(),
            Some(5000),
        );
    }
    error("history_unavailable", format!("{e:#}"), Some(5000))
}

impl HistoryReader for ColumnsReader {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult {
        self.read(request)
    }

    fn hint_reads(&self, requests: &[ReadRequest]) {
        self.hint_batch(requests)
    }

    fn read_many(
        &self,
        cursor: &mut funrun_proto::many::ManyCursor,
    ) -> Result<funrun_proto::many::ManyStep, ReadError> {
        self.read_many_cursor(cursor)
    }

    fn token_totals(&self, mint: &str, quote: Option<&str>) -> Result<Value, ReadError> {
        let mut p = query::Params::new();
        if let Some(q) = quote {
            p.insert("quote".into(), q.into());
        }
        self.with_store(|s| match &self.open {
            Some(o) => query::token_totals_live(s, o.curves(), mint, &p),
            None => query::token_totals(s, mint, &p),
        })
    }

    fn token_info(&self, mint: &str) -> Result<Value, ReadError> {
        self.with_store(|s| match &self.open {
            Some(o) => query::token_info_live(s, o.curves(), mint),
            None => query::token_info(s, mint),
        })
    }

    fn compute(
        &self,
        plans: &[funrun_proto::compute::Plan],
        control: &funrun_proto::compute::Control<'_>,
    ) -> Result<Vec<funrun_proto::compute::ComputeResult>, ReadError> {
        self.compute_plans(plans, control)
    }

    fn token_snapshots(
        &self,
        query: &funrun_proto::snapshots::Query,
        control: &funrun_proto::snapshots::Control<'_>,
    ) -> Result<funrun_proto::compute::ComputeResult, ReadError> {
        token_snap::read::answer(self, &self.dir, query, control)
    }

    fn volume_search(&self, params: &[(String, String)]) -> Result<Value, ReadError> {
        let s = Store::open(&self.dir).map_err(read_error)?;
        let p: query::Params = params.iter().cloned().collect();
        match &self.open {
            Some(o) => query::volume_search_live(&s, o.curves(), &p),
            None => query::volume_search(&s, &p),
        }
        .map_err(read_error)
    }
}
