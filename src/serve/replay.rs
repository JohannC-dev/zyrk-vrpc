//! History replays of hosted functions (`funrun` replays).
//!
//! `GET /internal/v1/replay/events`: the operations and pool events of sealed
//! hours, of up to [`MAX_MINTS`] tokens or of every token, merged in chain
//! order within each hour file (provider order in an hour without a current
//! `order.t2`), hour files in sequence. Items are the JSON of the live
//! publication (`query::operation`, `query::pool_event`).
//!
//! A window reads its own hours and one neighbour on each side (a row can
//! sit in the file of a neighbouring hour), except a neighbour whose row
//! bounds (`hours.ts_min`, `ts_max`, [`crate::hour_bounds`]) prove it holds
//! no row of the window ([`plan_hours`]): that one is neither prepared nor
//! merged, which only removes hours from a window's list (a skipped hour is
//! prepared later, in full and under its usual key, by a window that needs
//! it). `TOKEN_API_REPLAY_HOUR_BOUNDS=0` reads every neighbour.
//!
//! An hour is prepared once per (store, hour revision, tokens), whatever the
//! window: one pass over its blocks (every block for every token, the
//! postings otherwise) writes sorted runs of items (`key\ttime\tjson` lines)
//! to compressed temporary files; pages then merge the runs from a cursor,
//! reading a few frames each and keeping the window by item time. Blocks are
//! located in one query and read in bounded groups, after which the
//! preparation no longer holds the index snapshot. Memory stays bounded by
//! one run under construction ([`RUN_ITEMS`] items) and one group of blocks;
//! [`cache_hours`] prepared hours are kept (files deleted once evicted and no
//! longer read).
//!
//! Preparations (an hour of every token takes minutes) and price replays run
//! only on a dedicated pool ([`replay_threads`] threads, a queue of
//! [`queue_capacity`] jobs): an HTTP request never waits for one. It gets its
//! page if the hours it needs are ready, else `503 replay_preparing` (the job
//! is queued, once), `429 replay_busy` (queue full, or [`MERGES`] pages
//! already merging) or `502 replay_prepare_failed` (reported once). When the
//! replay directory ([`root`]) cannot be written, checked once at startup
//! ([`check_dir`]), every replay request fails at once with `503
//! replay_unavailable` (a deployment setting, not a transient failure).
//!
//! `GET /internal/v1/replay/price-signals`: the live price engine, fresh and
//! private to the job, fed with the same stream on a simulated clock.
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::ops::{Op, Side};
use super::price_signals::{Engine, Factor, Mode, RuleSpec};
use super::query::{self, HOUR, PageKey, Params, api_err};
use crate::thp2::Store;

/// Longest window of one replay request.
pub const MAX_WINDOW_MS: i64 = 7 * 24 * HOUR;
/// Longest window of a price replay.
pub const MAX_PRICE_WINDOW_MS: i64 = 6 * HOUR;
/// Tokens of one request (`mints`); none means every token (events only).
pub const MAX_MINTS: usize = 100;
/// Items of a run kept in memory before it is sorted and written.
pub const RUN_ITEMS: usize = 16_384;
const FRAME_ITEMS: usize = 256;
/// Signals and coverage gaps returned at most by a price replay.
pub const MAX_ITEMS: usize = 10_000;
/// Pages merging at once (on HTTP threads); more get `429 replay_busy`.
pub const MERGES: usize = 2;
/// Wall limit of one price replay job.
pub const PRICE_WALL: Duration = Duration::from_secs(600);
/// A price result not fetched within this long is dropped.
pub const PRICE_KEEP: Duration = Duration::from_secs(600);
/// Price results kept waiting for their request.
pub const PRICE_RESULTS: usize = 4;

/// Test hook: every preparation sleeps this long first.
#[doc(hidden)]
pub static PREPARE_DELAY_MS: AtomicU64 = AtomicU64::new(0);
/// Test hook: items per run instead of [`RUN_ITEMS`] (0: default).
#[doc(hidden)]
pub static TEST_RUN_ITEMS: AtomicUsize = AtomicUsize::new(0);
/// Test hook: hours are read as before grouped reads (one query and one
/// read per block, the index snapshot held), under keys of their own: the
/// pages of both ways can be compared in one process. The items prepared
/// are the same; only the reads differ.
#[doc(hidden)]
pub static LEGACY_PREPARE: AtomicBool = AtomicBool::new(false);
/// Test hook: neighbours are read whatever their bounds, as with
/// `TOKEN_API_REPLAY_HOUR_BOUNDS=0` (pages of both ways compared in one
/// process: the keys are the same).
#[doc(hidden)]
pub static HOUR_BOUNDS_OFF: AtomicBool = AtomicBool::new(false);
/// Test hook: a page waits for the preparation of the hours it reads (on the
/// calling thread, as a price replay does) instead of answering
/// `503 replay_preparing` or ending at an hour not ready, and prefetches
/// nothing: its content, and the cache after it, then depend on the
/// requests only.
#[doc(hidden)]
pub static WAIT_PREPARED: AtomicBool = AtomicBool::new(false);
/// Test hook: called by a page once it planned its hours, before their
/// keys are read.
#[doc(hidden)]
#[allow(clippy::type_complexity)]
pub static AFTER_PLAN: Mutex<Option<Box<dyn Fn() + Send>>> = Mutex::new(None);

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Prepared hours kept (`TOKEN_API_REPLAY_CACHE_HOURS`, default 12).
pub fn cache_hours() -> usize {
    env_usize("TOKEN_API_REPLAY_CACHE_HOURS", 12).max(1)
}
/// Replay pool threads (`TOKEN_API_REPLAY_THREADS`, default 1, at most 2).
pub fn replay_threads() -> usize {
    env_usize("TOKEN_API_REPLAY_THREADS", 1).clamp(1, 2)
}
/// Jobs waiting for the pool (`TOKEN_API_REPLAY_QUEUE`, default 4).
pub fn queue_capacity() -> usize {
    env_usize("TOKEN_API_REPLAY_QUEUE", 4).max(1)
}
/// Neighbours left out by their row bounds (`TOKEN_API_REPLAY_HOUR_BOUNDS`,
/// default on, `0` off: every neighbour read, as before the bounds).
pub fn hour_bounds_enabled() -> bool {
    static ENV: OnceLock<bool> = OnceLock::new();
    *ENV.get_or_init(|| std::env::var("TOKEN_API_REPLAY_HOUR_BOUNDS").map_or(true, |v| v != "0"))
        && !HOUR_BOUNDS_OFF.load(Ordering::Relaxed)
}

fn root() -> PathBuf {
    std::env::var_os("TOKEN_API_REPLAY_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

/// Whether the replay directory can be written: created if missing, then a
/// probe file written and deleted. The error is the system's.
#[doc(hidden)]
pub fn probe_dir(dir: &Path) -> std::result::Result<(), String> {
    let probe = dir.join(format!(".token-api-replay-probe-{}", std::process::id()));
    std::fs::create_dir_all(dir)
        .and_then(|_| std::fs::write(&probe, b"probe"))
        .and_then(|_| std::fs::remove_file(&probe))
        .map_err(|e| e.to_string())
}

/// [`probe_dir`] of the replay directory, once per process: at startup
/// ([`super::http::serve`]), which logs one error when it fails, or on the
/// first replay request. Preparations need the directory: without it
/// replay requests fail at once ([`unavailable`]).
pub fn check_dir() -> std::result::Result<(), String> {
    static DIR: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = root();
        let r = probe_dir(&dir);
        if let Err(e) = &r {
            eprintln!(
                "{}",
                json!({"error": "replay_dir_unwritable", "dir": dir.to_string_lossy(), "detail": e,
                    "hint": "replays are unavailable: set TOKEN_API_REPLAY_DIR to a writable directory (docs/DEPLOY.md)"})
            );
        }
        r
    })
    .clone()
}

/// What `/health/ready` says of replays (not part of `ready`: the other
/// reads do not need the directory).
pub fn dir_status() -> Value {
    match check_dir() {
        Ok(()) => json!({"available": true}),
        Err(_) => json!({"available": false, "error": "replay_dir_unwritable"}),
    }
}

/// `503 replay_unavailable`: the replay directory cannot be written.
fn unavailable() -> anyhow::Error {
    api_err(
        503,
        "replay_unavailable",
        json!({"reason": "replay_dir_unwritable",
            "message": "History replays are unavailable on this server: its replay directory cannot be written. Other history reads are not affected; retrying does not help until the operator fixes it."}),
    )
}

/// Deletes the run directories of processes that ended (a crash, a restart)
/// and, before this process prepared anything, its own. Called at startup.
pub fn cleanup_stale() {
    let own = std::process::id().to_string();
    for entry in std::fs::read_dir(root()).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(pid) = name.strip_prefix("token-api-replay-")
            && ((pid == own && POOL.get().is_none())
                || (pid != own && !Path::new("/proc").join(pid).exists()))
        {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/// Where the runs of a store's prepared hours are written.
#[doc(hidden)]
pub fn runs_dir(store: &Path) -> PathBuf {
    let tag = format!("{:x}", Sha256::digest(store.as_os_str().as_encoded_bytes()));
    root()
        .join(format!("token-api-replay-{}", std::process::id()))
        .join(&tag[..16])
}

/// Hours prepared so far for a store (test visible).
#[doc(hidden)]
pub fn prepare_count(store: &Path) -> u64 {
    pool().lock().prepares.get(store).copied().unwrap_or(0)
}

/// Cache keys of a store's hours, queued, building, ready or failed, sorted
/// (test visible).
#[doc(hidden)]
pub fn hour_ids(store: &Path) -> Vec<String> {
    let prefix = format!("{}|", store.display());
    let mut v: Vec<String> = pool()
        .lock()
        .hours
        .keys()
        .filter(|k| k.starts_with(&prefix))
        .cloned()
        .collect();
    v.sort();
    v
}

struct Frame {
    first: PageKey,
    offset: u64,
    len: u32,
}

struct Run {
    file: File,
    frames: Vec<Frame>,
}

/// One hour, ready to page. Its files are deleted when the last reader
/// drops it (the cache may evict it while a page still merges it).
pub struct Prepared {
    pub hour: i64,
    pub ordered: bool,
    pub skipped: u64,
    pub items: u64,
    pub bytes: u64,
    pub build_ms: f64,
    pub blocks_read: u64,
    /// Block and signature reads issued.
    pub block_preads: u64,
    runs: Vec<Run>,
    paths: Vec<PathBuf>,
    /// A page already reported its preparation cost.
    reported: AtomicBool,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        for p in &self.paths {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Runs written by a preparation in progress: deleted unless it completes.
struct Partial(Vec<PathBuf>);

impl Drop for Partial {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// A preparation to run: one hour of a store for a token set.
struct HourJob {
    id: String,
    dir: PathBuf,
    hour: i64,
    generation: String,
    mints: Option<Arc<HashSet<String>>>,
    /// [`LEGACY_PREPARE`] when queued.
    legacy: bool,
}

struct PriceJob {
    id: String,
    dir: PathBuf,
    window: (i64, i64),
    mints: Arc<HashSet<String>>,
    specs: Vec<RuleSpec>,
}

enum Job {
    Hour(Arc<HourJob>),
    Price(Arc<PriceJob>),
}

impl Job {
    fn id(&self) -> &str {
        match self {
            Job::Hour(j) => &j.id,
            Job::Price(j) => &j.id,
        }
    }
}

enum Slot {
    Queued,
    Building,
    Ready(Arc<Prepared>),
    Failed(String),
}

enum PriceSlot {
    Queued,
    Running,
    Done(Value, Instant),
    Failed(String, Instant),
}

#[derive(Default)]
struct State {
    hours: HashMap<String, Slot>,
    /// Ready hours, least recently used first.
    lru: VecDeque<String>,
    queue: VecDeque<Job>,
    prices: HashMap<String, PriceSlot>,
    prepares: HashMap<PathBuf, u64>,
}

struct Pool {
    state: Mutex<State>,
    /// A job was queued.
    wake: Condvar,
    /// A preparation ended.
    done: Condvar,
    seq: AtomicU64,
    merges: AtomicUsize,
    threads: usize,
    capacity: usize,
    keep: usize,
}

static POOL: OnceLock<Pool> = OnceLock::new();

fn pool() -> &'static Pool {
    let mut fresh = false;
    let p = POOL.get_or_init(|| {
        fresh = true;
        Pool {
            state: Mutex::new(State::default()),
            wake: Condvar::new(),
            done: Condvar::new(),
            seq: AtomicU64::new(0),
            merges: AtomicUsize::new(0),
            threads: replay_threads(),
            capacity: queue_capacity(),
            keep: cache_hours(),
        }
    });
    if fresh {
        for i in 0..p.threads {
            std::thread::Builder::new()
                .name(format!("replay-{i}"))
                .spawn(move || p.work())
                .expect("replay thread");
        }
    }
    p
}

fn retry_detail(ms: u64) -> Value {
    json!({"retryAfterMs": ms, "retryAfterSeconds": ms.div_ceil(1000)})
}

impl Pool {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Suggested wait of a job with `ahead` jobs before it.
    fn retry_ms(&self, ahead: usize) -> u64 {
        (2000 * (1 + ahead / self.threads) as u64).min(30_000)
    }

    fn preparing(&self, st: &State, id: &str, hour: Option<i64>) -> anyhow::Error {
        let ahead = st.queue.iter().position(|j| j.id() == id).unwrap_or(0);
        let mut detail = retry_detail(self.retry_ms(ahead));
        if let Some(h) = hour {
            detail["hour"] = h.into();
        }
        api_err(503, "replay_preparing", detail)
    }

    fn busy(&self, st: &State) -> anyhow::Error {
        api_err(
            429,
            "replay_busy",
            retry_detail(self.retry_ms(st.queue.len())),
        )
    }

    /// The prepared hour of `job` if ready; else it is queued (once) and the
    /// error says when to ask again. A failure is reported (and forgotten)
    /// only when `take_failure`.
    fn hour(&self, job: HourJob, take_failure: bool) -> Result<Arc<Prepared>> {
        let mut st = self.lock();
        match st.hours.get(&job.id) {
            Some(Slot::Ready(p)) => {
                let p = p.clone();
                touch(&mut st.lru, &job.id);
                Ok(p)
            }
            Some(Slot::Failed(m)) if take_failure => {
                let message = m.clone();
                st.hours.remove(&job.id);
                Err(api_err(
                    502,
                    "replay_prepare_failed",
                    json!({"message": message, "hour": job.hour}),
                ))
            }
            Some(_) => Err(self.preparing(&st, &job.id, Some(job.hour))),
            None => {
                if st.queue.len() >= self.capacity {
                    return Err(self.busy(&st));
                }
                let (id, hour) = (job.id.clone(), job.hour);
                st.hours.insert(id.clone(), Slot::Queued);
                st.queue.push_back(Job::Hour(Arc::new(job)));
                self.wake.notify_one();
                Err(self.preparing(&st, &id, Some(hour)))
            }
        }
    }

    /// Marks a prepared hour as just used (as reading it would), if ready:
    /// a window that leaves a neighbour out keeps the cache's order what it
    /// would have been had it read it, so that no later window finds an
    /// hour evicted that it would have found prepared.
    fn touch_ready(&self, id: &str) {
        let mut st = self.lock();
        if matches!(st.hours.get(id), Some(Slot::Ready(_))) {
            touch(&mut st.lru, id);
        }
    }

    /// Queues `job` ahead of need when the pool is idle.
    fn prefetch(&self, job: HourJob) {
        let mut st = self.lock();
        if st.queue.is_empty() && !st.hours.contains_key(&job.id) {
            st.hours.insert(job.id.clone(), Slot::Queued);
            st.queue.push_back(Job::Hour(Arc::new(job)));
            self.wake.notify_one();
        }
    }

    /// The result of a price replay if done; else it is queued (once).
    fn price(&self, job: PriceJob) -> Result<Value> {
        let mut st = self.lock();
        st.prices.retain(|_, s| match s {
            PriceSlot::Done(_, t) | PriceSlot::Failed(_, t) => t.elapsed() < PRICE_KEEP,
            _ => true,
        });
        match st.prices.get(&job.id) {
            Some(PriceSlot::Done(..)) => match st.prices.remove(&job.id) {
                Some(PriceSlot::Done(v, _)) => Ok(v),
                _ => unreachable!(),
            },
            Some(PriceSlot::Failed(m, _)) => {
                let message = m.clone();
                st.prices.remove(&job.id);
                Err(api_err(
                    502,
                    "replay_prepare_failed",
                    json!({"message": message}),
                ))
            }
            Some(_) => Err(self.preparing(&st, &job.id, None)),
            None => {
                if st.queue.len() >= self.capacity {
                    return Err(self.busy(&st));
                }
                let id = job.id.clone();
                st.prices.insert(id.clone(), PriceSlot::Queued);
                st.queue.push_back(Job::Price(Arc::new(job)));
                self.wake.notify_one();
                Err(self.preparing(&st, &id, None))
            }
        }
    }

    /// A page merge slot, or `429 replay_busy`.
    fn merge_slot(&self) -> Result<MergeSlot<'_>> {
        let ok = self
            .merges
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < MERGES).then_some(n + 1)
            })
            .is_ok();
        if !ok {
            bail!(api_err(429, "replay_busy", retry_detail(250)));
        }
        Ok(MergeSlot(&self.merges))
    }

    fn work(&self) {
        loop {
            let job = {
                let mut st = self.lock();
                loop {
                    if let Some(job) = st.queue.pop_front() {
                        match &job {
                            Job::Hour(j) => {
                                st.hours.insert(j.id.clone(), Slot::Building);
                            }
                            Job::Price(j) => {
                                st.prices.insert(j.id.clone(), PriceSlot::Running);
                            }
                        }
                        break job;
                    }
                    st = self.wake.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            };
            match job {
                Job::Hour(j) => {
                    let _ = self.build_into_cache(&j);
                }
                Job::Price(j) => {
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.run_price(&j)
                    }))
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("price replay panicked")));
                    let mut st = self.lock();
                    let slot = match r {
                        Ok(v) => PriceSlot::Done(v, Instant::now()),
                        Err(e) => PriceSlot::Failed(format!("{e:#}"), Instant::now()),
                    };
                    st.prices.insert(j.id.clone(), slot);
                    // A few results at most: the oldest go first.
                    let mut done: Vec<(Instant, String)> = st
                        .prices
                        .iter()
                        .filter_map(|(k, s)| match s {
                            PriceSlot::Done(_, t) | PriceSlot::Failed(_, t) => {
                                Some((*t, k.clone()))
                            }
                            _ => None,
                        })
                        .collect();
                    done.sort();
                    while done.len() > PRICE_RESULTS {
                        let (_, k) = done.remove(0);
                        st.prices.remove(&k);
                    }
                }
            }
        }
    }

    /// Prepares `job` (state already `Building`) and records the outcome.
    fn build_into_cache(&self, job: &HourJob) -> Result<Arc<Prepared>> {
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.build(job)))
            .unwrap_or_else(|_| Err(anyhow::anyhow!("replay preparation panicked")));
        let mut st = self.lock();
        let out = match r {
            Ok(p) => {
                let p = Arc::new(p);
                *st.prepares.entry(job.dir.clone()).or_default() += 1;
                st.hours.insert(job.id.clone(), Slot::Ready(p.clone()));
                touch(&mut st.lru, &job.id);
                while st.lru.len() > self.keep {
                    if let Some(old) = st.lru.pop_front() {
                        st.hours.remove(&old);
                    }
                }
                Ok(p)
            }
            Err(e) => {
                let message = format!("{e:#}");
                eprintln!(
                    "{}",
                    json!({"replay_prepare_error": message, "hour": job.hour})
                );
                st.hours
                    .insert(job.id.clone(), Slot::Failed(message.clone()));
                Err(anyhow::anyhow!(message))
            }
        };
        drop(st);
        self.done.notify_all();
        out
    }

    fn build(&self, job: &HourJob) -> Result<Prepared> {
        let mut s = Store::snapshot(&job.dir)?;
        if format!(
            "{}|{}",
            query::generation(&s, job.hour)?,
            query::sidecars(&s, job.hour)?
        ) != job.generation
        {
            bail!("hour {} changed while queued", job.hour);
        }
        let delay = PREPARE_DELAY_MS.load(Ordering::Relaxed);
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        let start = Instant::now();
        let (blocks_before, preads_before) = (s.blocks_read, s.block_preads);
        let dir = runs_dir(&job.dir);
        std::fs::create_dir_all(&dir)?;
        let per_run = match TEST_RUN_ITEMS.load(Ordering::Relaxed) {
            0 => RUN_ITEMS,
            n => n,
        };
        let mut partial = Partial(Vec::new());
        let mut runs = Vec::new();
        let (mut items, mut bytes) = (0u64, 0u64);
        let mut chunk: Vec<(PageKey, i64, Vec<u8>)> = Vec::new();
        let mut flush =
            |chunk: &mut Vec<(PageKey, i64, Vec<u8>)>, partial: &mut Partial| -> Result<()> {
                if chunk.is_empty() {
                    return Ok(());
                }
                let seq = self.seq.fetch_add(1, Ordering::Relaxed);
                let (run, size) = write_run(&dir, seq, std::mem::take(chunk), &mut partial.0)?;
                runs.push(run);
                bytes += size;
                Ok(())
            };
        let mut failed = None;
        let mut sink = |k, v: Value| {
            items += 1;
            let time = v["time"]["ms"].as_i64().unwrap_or(i64::MIN);
            chunk.push((k, time, serde_json::to_vec(&v)?));
            if chunk.len() >= per_run
                && let Err(e) = flush(&mut chunk, &mut partial)
            {
                failed = Some(e);
                bail!("replay run write failed");
            }
            Ok(())
        };
        let mints = job.mints.as_deref();
        let (ordered, skipped) = if job.legacy {
            query::replay_hour_legacy(&mut s, job.hour, mints, &mut sink)
        } else {
            query::replay_hour(&mut s, job.hour, mints, &mut sink)
        }
        .map_err(|e| failed.take().unwrap_or(e))?;
        flush(&mut chunk, &mut partial)?;
        Ok(Prepared {
            hour: job.hour,
            ordered,
            skipped,
            items,
            bytes,
            build_ms: start.elapsed().as_secs_f64() * 1000.0,
            blocks_read: s.blocks_read - blocks_before,
            block_preads: s.block_preads - preads_before,
            runs,
            paths: std::mem::take(&mut partial.0),
            reported: AtomicBool::new(false),
        })
    }

    /// An hour for a price job on a pool thread: ready, prepared here (taken
    /// from the queue if waiting), or awaited if another thread builds it.
    fn hour_for_worker(&self, job: HourJob) -> Result<Arc<Prepared>> {
        let mut st = self.lock();
        loop {
            match st.hours.get(&job.id) {
                Some(Slot::Ready(p)) => {
                    let p = p.clone();
                    touch(&mut st.lru, &job.id);
                    return Ok(p);
                }
                Some(Slot::Building) => {
                    st = self
                        .done
                        .wait_timeout(st, Duration::from_secs(1))
                        .unwrap_or_else(|e| e.into_inner())
                        .0;
                }
                _ => {
                    st.queue.retain(|j| j.id() != job.id);
                    st.hours.insert(job.id.clone(), Slot::Building);
                    drop(st);
                    return self.build_into_cache(&job);
                }
            }
        }
    }

    fn run_price(&self, job: &PriceJob) -> Result<Value> {
        let start = Instant::now();
        let s = Store::snapshot(&job.dir)?;
        let w = job.window;
        let scope = scope_id(Some(&job.mints));
        let mut engine = Engine::new(w.0);
        let specs = &job.specs;
        let renew = |engine: &mut Engine, now: i64| -> Result<()> {
            for (i, spec) in specs.iter().enumerate() {
                engine.upsert(&format!("replay-{i}"), spec.clone(), now)?;
            }
            Ok(())
        };
        renew(&mut engine, w.0)?;
        let (mut renewed, mut now) = (w.0, w.0);
        let (mut seq, mut after) = (0i64, 0i64);
        let mut items = Vec::new();
        let mut truncated = false;
        let mut failed = None;
        for u in plan_hours(&s, w, Reader::Price)? {
            let hj = hour_job(&s, u.hour, Some(&job.mints), &scope)?;
            if u.skips(&hj) {
                self.touch_ready(&hj.id);
                continue;
            }
            let prep = self.hour_for_worker(hj)?;
            merge(&prep, None, w, &mut |_, v| {
                if start.elapsed() > PRICE_WALL {
                    failed = Some(anyhow::anyhow!(
                        "price replay over its {} s wall limit: narrow the window",
                        PRICE_WALL.as_secs()
                    ));
                    return Ok(false);
                }
                seq += 1;
                let Some(op) = op_of(&serde_json::from_str(&v)?) else {
                    return Ok(true);
                };
                // A monotonic simulated clock: the latest operation time seen.
                now = now.max(op.ts_ms);
                if now - renewed >= 20_000 {
                    if let Err(e) = renew(&mut engine, now) {
                        failed = Some(e);
                        return Ok(false);
                    }
                    renewed = now;
                }
                engine.observe(&op, seq, now, 30_000);
                if seq % 1000 == 0 {
                    truncated |= drain(&mut engine, &mut after, now, &mut items);
                }
                Ok(!truncated)
            })?;
            if let Some(e) = failed {
                return Err(e);
            }
            if truncated {
                break;
            }
        }
        truncated |= drain(&mut engine, &mut after, now, &mut items);
        Ok(
            json!({"items": items, "truncated": truncated, "rules": specs,
            "window": {"sinceMs": w.0, "untilMs": w.1}, "simulatedUntilMs": now,
            "coverage": query::coverage(&s, w.0, w.1)?,
            "workCost": {"operations": seq, "ms": start.elapsed().as_secs_f64() * 1000.0}}),
        )
    }
}

fn touch(lru: &mut VecDeque<String>, id: &str) {
    lru.retain(|x| x != id);
    lru.push_back(id.to_owned());
}

struct MergeSlot<'a>(&'a AtomicUsize);

impl Drop for MergeSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn key_text(k: &PageKey) -> String {
    let (h, (slot, tx, ev), line, op) = *k;
    format!("{h},{slot},{tx},{ev},{line},{op}")
}

fn parse_key(t: &str) -> Option<PageKey> {
    let n: Vec<&str> = t.split(',').collect();
    if n.len() != 6 {
        return None;
    }
    Some((
        n[0].parse().ok()?,
        (n[1].parse().ok()?, n[2].parse().ok()?, n[3].parse().ok()?),
        n[4].parse().ok()?,
        n[5].parse().ok()?,
    ))
}

/// Tokens of a request: `mints=a,b` (at most [`MAX_MINTS`]), or every token.
fn mints_of(p: &Params) -> Result<Option<HashSet<String>>> {
    let Some(text) = p.get("mints").filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    let set: HashSet<String> = text.split(',').map(str::to_owned).collect();
    if set.len() > MAX_MINTS || set.iter().any(|m| m.is_empty() || m.len() > 64) {
        bail!(api_err(
            400,
            "invalid_parameter",
            json!({"parameter": "mints", "max": MAX_MINTS})
        ));
    }
    Ok(Some(set))
}

fn sorted(m: &HashSet<String>) -> Vec<&str> {
    let mut v: Vec<&str> = m.iter().map(String::as_str).collect();
    v.sort();
    v
}

fn scope_id(mints: Option<&HashSet<String>>) -> String {
    match mints {
        None => "all".into(),
        Some(m) => format!("{:x}", Sha256::digest(sorted(m).join(",")))[..24].to_owned(),
    }
}

fn hour_job(
    s: &Store,
    hour: i64,
    mints: Option<&Arc<HashSet<String>>>,
    scope: &str,
) -> Result<HourJob> {
    // The order and transactions of the hour are part of what is prepared:
    // an `order.t2` computed since is a different preparation.
    let generation = format!(
        "{}|{}",
        query::generation(s, hour)?,
        query::sidecars(s, hour)?
    );
    let dir = s.directory().to_path_buf();
    let id = format!("{}|{hour}|{generation}|{scope}", dir.display());
    let legacy = LEGACY_PREPARE.load(Ordering::Relaxed);
    Ok(HourJob {
        id: match legacy {
            true => format!("legacy|{id}"),
            false => id,
        },
        dir,
        hour,
        generation,
        mints: mints.cloned(),
        legacy,
    })
}

fn write_run(
    dir: &Path,
    seq: u64,
    mut items: Vec<(PageKey, i64, Vec<u8>)>,
    paths: &mut Vec<PathBuf>,
) -> Result<(Run, u64)> {
    items.sort_by(|a, b| a.0.cmp(&b.0));
    let path = dir.join(format!("run-{seq}.zst"));
    let mut file = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .with_context(|| format!("replay run {}", path.display()))?;
    paths.push(path);
    let mut frames = Vec::new();
    let mut offset = 0u64;
    for chunk in items.chunks(FRAME_ITEMS) {
        let mut raw = Vec::new();
        for (k, t, v) in chunk {
            raw.extend_from_slice(key_text(k).as_bytes());
            raw.push(b'\t');
            raw.extend_from_slice(t.to_string().as_bytes());
            raw.push(b'\t');
            raw.extend_from_slice(v);
            raw.push(b'\n');
        }
        let packed = zstd::encode_all(&raw[..], 1)?;
        file.write_all(&packed)?;
        frames.push(Frame {
            first: chunk[0].0,
            offset,
            len: u32::try_from(packed.len())?,
        });
        offset += packed.len() as u64;
    }
    Ok((Run { file, frames }, offset))
}

/// Items of one run after a key and inside a window, frame by frame.
struct RunCursor<'a> {
    run: &'a Run,
    frame: usize,
    window: (i64, i64),
    lines: VecDeque<(PageKey, String)>,
}

impl<'a> RunCursor<'a> {
    fn open(run: &'a Run, after: Option<PageKey>, window: (i64, i64)) -> Result<RunCursor<'a>> {
        let frame = match after {
            None => 0,
            Some(a) => run
                .frames
                .partition_point(|f| f.first <= a)
                .saturating_sub(1),
        };
        let mut c = RunCursor {
            run,
            frame,
            window,
            lines: VecDeque::new(),
        };
        c.load()?;
        while c
            .lines
            .front()
            .is_some_and(|l| after.is_some_and(|a| l.0 <= a))
        {
            c.lines.pop_front();
            if c.lines.is_empty() {
                c.frame += 1;
                c.load()?;
            }
        }
        Ok(c)
    }
    /// Loads the next frame holding lines of the window.
    fn load(&mut self) -> Result<()> {
        while self.lines.is_empty() {
            let Some(f) = self.run.frames.get(self.frame) else {
                return Ok(());
            };
            let mut packed = vec![0; f.len as usize];
            self.run.file.read_exact_at(&mut packed, f.offset)?;
            let raw = String::from_utf8(zstd::decode_all(&packed[..])?)?;
            for line in raw.lines() {
                let mut parts = line.splitn(3, '\t');
                let (Some(k), Some(t), Some(v)) = (parts.next(), parts.next(), parts.next()) else {
                    bail!("replay run line");
                };
                let t: i64 = t.parse().context("replay run time")?;
                if t >= self.window.0 && t < self.window.1 {
                    self.lines
                        .push_back((parse_key(k).context("replay run key")?, v.to_owned()));
                }
            }
            if self.lines.is_empty() {
                self.frame += 1;
            }
        }
        Ok(())
    }
    fn head(&self) -> Option<PageKey> {
        self.lines.front().map(|l| l.0)
    }
    fn pop(&mut self) -> Result<Option<(PageKey, String)>> {
        let item = self.lines.pop_front();
        if self.lines.is_empty() && item.is_some() {
            self.frame += 1;
            self.load()?;
        }
        Ok(item)
    }
}

/// Merges the runs of `p` after `after`, items of `window` only; `f`
/// returns false to stop. Returns whether items remain.
fn merge(
    p: &Prepared,
    after: Option<PageKey>,
    window: (i64, i64),
    f: &mut dyn FnMut(PageKey, String) -> Result<bool>,
) -> Result<bool> {
    let mut cursors = p
        .runs
        .iter()
        .map(|r| RunCursor::open(r, after, window))
        .collect::<Result<Vec<_>>>()?;
    let mut heap: BinaryHeap<std::cmp::Reverse<(PageKey, usize)>> = cursors
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.head().map(|k| std::cmp::Reverse((k, i))))
        .collect();
    while let Some(std::cmp::Reverse((_, i))) = heap.pop() {
        let (k, v) = cursors[i].pop()?.context("replay merge")?;
        if let Some(next) = cursors[i].head() {
            heap.push(std::cmp::Reverse((next, i)));
        }
        if !f(k, v)? {
            return Ok(!heap.is_empty());
        }
    }
    Ok(false)
}

fn window(p: &Params, max: i64) -> Result<(i64, i64)> {
    let get = |k: &'static str| {
        p.get(k)
            .and_then(|v| v.parse::<i64>().ok())
            .ok_or_else(|| api_err(400, "invalid_parameter", json!({"parameter": k})))
    };
    let (since, until) = (get("since_ms")?, get("until_ms")?);
    if since < 0 || until <= since || until - since > max {
        bail!(api_err(400, "invalid_window", json!({"maxMs": max})));
    }
    Ok((since, until))
}

/// Who reads a window's hours: what a neighbour left out must still give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    /// `replay/events`: `all` without `mints`.
    Events { all: bool },
    /// A price replay: nothing but the items.
    Price,
}

/// A stored hour file a window may read.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HourUse {
    hour: i64,
    skip: Option<Skip>,
}

/// A neighbour whose row bounds prove it holds no row of the window.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Skip {
    /// Generation of the revision the bounds were read with.
    generation: String,
    /// Its `normalizationSkipped` for the window's tokens when known without
    /// preparing it (listed in `hours` then): every token, or an hour where
    /// a replay of every token rejects nothing.
    listed: Option<u64>,
}

impl HourUse {
    /// Left out, `job` (its key) being of the content the bounds describe.
    fn skips(&self, job: &HourJob) -> bool {
        self.skip
            .as_ref()
            .is_some_and(|k| job.generation.split('|').next() == Some(k.generation.as_str()))
    }
}

/// Stored hour files that may hold rows of the window, ascending: its own
/// hours, always read, and one neighbour on each side (a row can sit in the
/// file of a neighbouring hour), left out ([`Skip`]) when its row bounds
/// `[ts_min, ts_max]` prove it holds no row whose time is in `[since,
/// until)`: `ts_max < since` or `ts_min >= until` (unknown bounds: read).
/// Before the window that is all; after it, `replay/events` also needs the
/// hour's `normalizationSkipped` (funrun marks since-creation totals
/// incomplete when a listed hour has one): left out only when it is known
/// ([`Skip::listed`]). The neighbour before is always in the first page of a
/// replay, before any item, where funrun has no total yet. The bounds and the
/// revision come from one read of the hour's row: `HourUse::skips` checks
/// that revision is the one of the hour's key.
fn plan_hours(s: &Store, (since, until): (i64, i64), reader: Reader) -> Result<Vec<HourUse>> {
    let (a, b) = (since.div_euclid(HOUR) - 1, (until - 1).div_euclid(HOUR) + 1);
    let mut v: Vec<i64> = s
        .hours
        .keys()
        .copied()
        .filter(|h| (a..=b).contains(h))
        .collect();
    v.sort();
    let on = hour_bounds_enabled();
    let columns = on && crate::hour_bounds::has_columns(&s.db)?;
    v.into_iter()
        .map(|hour| {
            let neighbour = hour == a || hour == b;
            let skip = match neighbour && columns {
                false => None,
                true => crate::hour_bounds::planned(&s.db, hour, true)?.and_then(|p| {
                    if !p.stats.none_in((since, until)) {
                        return None;
                    }
                    // An hour sealed with rows sent before
                    // `QUOTE_DECIMALS_SINCE_MS` may have counted trades that
                    // `ops::archived_quote_decimals` now reads: its count is
                    // trusted only when 0 (reads reject no more than then).
                    let norm_skips = p
                        .stats
                        .norm_skips
                        // One hour of margin: an hour's file can hold late
                        // rows stamped before its start.
                        .filter(|n| {
                            *n == 0 || (hour - 1) * HOUR > super::ops::QUOTE_DECIMALS_SINCE_MS
                        });
                    let listed = match (reader, norm_skips) {
                        (Reader::Events { all: true }, n) => n,
                        (_, Some(0)) => Some(0),
                        _ => None,
                    };
                    let after = hour == b && reader != Reader::Price;
                    (!after || listed.is_some()).then(|| Skip {
                        generation: query::generation_of(&p.revision),
                        listed,
                    })
                }),
            };
            Ok(HourUse { hour, skip })
        })
        .collect()
}

/// CPU time of this process so far, user and system, in ms.
fn cpu_ms() -> f64 {
    // SAFETY: `getrusage` fills the zeroed struct it is given.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let ms = |t: libc::timeval| t.tv_sec as f64 * 1000.0 + t.tv_usec as f64 / 1000.0;
    ms(u.ru_utime) + ms(u.ru_stime)
}

/// Read syscalls, bytes read and bytes read from storage of this process so
/// far (`/proc/self/io`).
fn proc_io() -> (u64, u64, u64) {
    let text = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let field = |name: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(name)?.trim().parse().ok())
            .unwrap_or(0)
    };
    (field("syscr:"), field("rchar:"), field("read_bytes:"))
}

/// The stored hours a window reads, ascending, and whether each is read or
/// left out by its row bounds ([`plan_hours`], as `replay/events` plans them
/// for every token when `all`, else for a token list) (the `replay_prep`
/// example).
#[doc(hidden)]
pub fn window_hours(dir: &Path, window: (i64, i64), all: bool) -> Result<Vec<(i64, bool)>> {
    let s = Store::snapshot(dir)?;
    let scope = scope_id(None);
    plan_hours(&s, window, Reader::Events { all })?
        .into_iter()
        .map(|u| Ok((u.hour, !u.skips(&hour_job(&s, u.hour, None, &scope)?))))
        .collect()
}

/// Prepares hour `hour` for `window` now, on this thread (the
/// `replay_prep` example): its counts, and a digest of the items the
/// window merges (key and JSON of each, in page order). `legacy`: read as
/// before grouped reads. Not cached.
#[doc(hidden)]
pub fn prepare_stats(
    dir: &Path,
    hour: i64,
    mints: Option<HashSet<String>>,
    window: (i64, i64),
    legacy: bool,
) -> Result<Value> {
    let s = Store::snapshot(dir)?;
    let mints = mints.map(Arc::new);
    let scope = scope_id(mints.as_deref());
    let mut job = hour_job(&s, hour, mints.as_ref(), &scope)?;
    drop(s);
    job.legacy = legacy;
    let (io, cpu) = (proc_io(), cpu_ms());
    let p = pool().build(&job)?;
    let (after, cpu) = (proc_io(), cpu_ms() - cpu);
    let (mut merged, mut digest) = (0u64, Sha256::new());
    merge(&p, None, window, &mut |k, v| {
        merged += 1;
        digest.update(key_text(&k));
        digest.update(b"\t");
        digest.update(v.as_bytes());
        digest.update(b"\n");
        Ok(true)
    })?;
    Ok(json!({"hour": hour, "legacy": legacy,
        "operations": p.items, "itemsInWindow": merged,
        "normalizationSkipped": p.skipped, "ordered": p.ordered,
        "blocksRead": p.blocks_read, "blockPreads": p.block_preads,
        "readSyscalls": after.0 - io.0, "readBytes": after.1 - io.1,
        "storageReadBytes": after.2 - io.2,
        "preparedBytes": p.bytes, "ms": p.build_ms, "cpuMs": cpu,
        "digest": format!("{:x}", digest.finalize())}))
}

/// `GET /internal/v1/replay/events?since_ms&until_ms&mints&cursor&limit`.
/// Never prepares: see the module documentation.
pub fn events(s: &mut Store, p: &Params) -> Result<Value> {
    let start = Instant::now();
    let w = window(p, MAX_WINDOW_MS)?;
    check_dir().map_err(|_| unavailable())?;
    let mints = mints_of(p)?.map(Arc::new);
    let scope = scope_id(mints.as_deref());
    let limit: usize = match p.get("limit").map(|l| l.parse()) {
        None => 500,
        Some(Ok(n)) if (1..=1000).contains(&n) => n,
        _ => bail!(api_err(400, "invalid_limit", json!({"max": 1000}))),
    };
    let bad = || api_err(400, "invalid_cursor", json!({}));
    let cursor: Option<Value> = match p.get("cursor") {
        None => None,
        Some(c) => {
            let v: Value =
                serde_json::from_slice(&B64.decode(c).map_err(|_| bad())?).map_err(|_| bad())?;
            if v["scope"] != scope || v["since"] != w.0 || v["until"] != w.1 {
                bail!(bad());
            }
            Some(v)
        }
    };
    let from_hour = cursor.as_ref().and_then(|c| c["h"].as_i64());
    let after = match cursor.as_ref().map(|c| &c["k"]) {
        Some(Value::String(k)) => Some(parse_key(k).ok_or_else(bad)?),
        _ => None,
    };
    let pool = pool();
    let todo: Vec<HourUse> = plan_hours(
        s,
        w,
        Reader::Events {
            all: mints.is_none(),
        },
    )?
    .into_iter()
    .filter(|u| from_hour.is_none_or(|f| u.hour >= f))
    .collect();
    if let Some(hook) = AFTER_PLAN
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
    {
        hook();
    }
    let wait = WAIT_PREPARED.load(Ordering::Relaxed);
    // The next hour read after position `n` (a neighbour left out is not).
    let next_read = |n: usize| todo[n..].iter().find(|u| u.skip.is_none()).map(|u| u.hour);
    let mut items = Vec::new();
    let mut hours = Vec::new();
    let mut next = None;
    let mut slot = None;
    let (mut built, mut build_ms, mut blocks) = (0u64, 0.0f64, 0u64);
    // Hours this page merged.
    let mut merged = 0usize;
    for (n, u) in todo.iter().enumerate() {
        let hour = u.hour;
        let resume = from_hour == Some(hour);
        if resume
            && let Some(g) = cursor.as_ref().and_then(|c| c["g"].as_str())
            && g != query::generation(s, hour)?
        {
            bail!(api_err(
                409,
                "cursor_expired",
                json!({"hint": "the hour was repaired or left retention: restart the replay"})
            ));
        }
        // Mid-hour, the rest of the hour must come in the same order as its
        // start: an `order.t2` (or `tx.t2`) written since changes positions.
        let job = hour_job(s, hour, mints.as_ref(), &scope)?;
        if resume
            && let Some(o) = cursor.as_ref().and_then(|c| c["o"].as_str())
            && o != job.generation
        {
            bail!(api_err(
                409,
                "cursor_expired",
                json!({"hint": "the chain order of the hour was computed meanwhile: restart the replay (it then follows chain order)"})
            ));
        }
        // A neighbour without a row of the window: nothing to merge (the
        // cursor checks above still apply, as to an hour read).
        if u.skips(&job) {
            pool.touch_ready(&job.id);
            if let Some(skipped) = u.skip.as_ref().and_then(|k| k.listed) {
                hours.push(
                    json!({"hour": hour, "prepared": false, "normalizationSkipped": skipped}),
                );
            }
            continue;
        }
        let prepared_as = job.generation.clone();
        let ready = match wait {
            true => pool.hour_for_worker(job),
            false => pool.hour(job, items.is_empty()),
        };
        let prep = match ready {
            Ok(prep) => prep,
            // Hours read already, without items (the tokens were quiet):
            // a page without items whose cursor keeps them read. Waiting
            // instead would read them again, and more such hours than the
            // cache keeps would never end.
            Err(_) if items.is_empty() && merged > 0 => {
                next = Some(json!({"h": hour, "k": null}));
                break;
            }
            Err(e) if items.is_empty() => {
                // Waiting anyway: the following hour too, if the pool idles.
                if let Some(h) = next_read(n + 1) {
                    pool.prefetch(hour_job(s, h, mints.as_ref(), &scope)?);
                }
                return Err(e);
            }
            // Items already: they are this page, the hour comes next.
            Err(_) => {
                next = Some(json!({"h": hour, "k": null}));
                break;
            }
        };
        if slot.is_none() {
            slot = Some(pool.merge_slot()?);
        }
        merged += 1;
        if !prep.reported.swap(true, Ordering::Relaxed) {
            built += 1;
            build_ms += prep.build_ms;
            blocks += prep.blocks_read;
        }
        hours.push(
            json!({"hour": hour, "ordered": prep.ordered, "operations": prep.items,
            "normalizationSkipped": prep.skipped, "preparedBytes": prep.bytes}),
        );
        let mut last = None;
        let more = merge(&prep, if resume { after } else { None }, w, &mut |k, v| {
            items.push(serde_json::from_str::<Value>(&v)?);
            last = Some(k);
            Ok(items.len() < limit)
        })?;
        if items.len() >= limit {
            if more {
                next = Some(json!({"h": hour, "k": last.map(|k| key_text(&k)), "o": prepared_as}));
            } else {
                next = Some(json!({"h": hour + 1, "k": null}));
            }
            break;
        }
    }
    drop(slot);
    // The hour of the next page, prepared while this one is read.
    if !wait
        && let Some(h) = next.as_ref().and_then(|c| c["h"].as_i64())
        && let Some(h) = todo
            .iter()
            .find(|u| u.hour >= h && u.skip.is_none())
            .map(|u| u.hour)
    {
        pool.prefetch(hour_job(s, h, mints.as_ref(), &scope)?);
    }
    let next = next.map(|mut c| {
        let h = c["h"].as_i64().unwrap_or(0);
        c["g"] = query::generation(s, h)
            .map(Value::String)
            .unwrap_or(Value::Null);

        c["scope"] = scope.clone().into();
        c["since"] = w.0.into();
        c["until"] = w.1.into();
        B64.encode(c.to_string())
    });
    let (horizon, sealed) = query::bounds(s);
    let coverage = if cursor.is_none() {
        query::coverage(s, w.0, w.1)?
    } else {
        Value::Null
    };
    Ok(
        json!({"items": items, "nextCursor": next, "hours": hours, "coverage": coverage,
        "retentionHorizonMs": horizon, "sealedUntilMs": sealed,
        "window": {"sinceMs": w.0, "untilMs": w.1},
        "sort": "chain_within_hour",
        "workCost": {"hoursPrepared": built, "prepareMs": build_ms, "blocksRead": blocks,
            "pageMs": start.elapsed().as_secs_f64() * 1000.0}}),
    )
}

/// The engine input of an operation item (`query::operation`): what the
/// price model reads. Reception is the operation time (simulated clock).
fn op_of(item: &Value) -> Option<Op> {
    if item.get("type").is_some() {
        return None;
    }
    let protocol = crate::pumpapi::protocol_from_public(item["protocol"].as_str()?)?;
    let raw = |v: &Value| v.as_str().and_then(|s| s.parse::<i64>().ok());
    let ts = item["time"]["ms"].as_i64()?;
    Some(Op {
        mint: item["mint"].as_str()?.to_owned(),
        pool_id: item["pool"].as_str()?.to_owned(),
        protocol: protocol.to_owned(),
        quote_mint: item["quote"]["mint"].as_str()?.to_owned(),
        trader: item["trader"].as_str().map(str::to_owned),
        token_owner: item
            .get("recipient")
            .or(item.get("source"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        side: if item["side"] == "buy" {
            Side::Buy
        } else {
            Side::Sell
        },
        token_raw: raw(&item["token"]["raw"])?,
        quote_raw: raw(&item["quote"]["raw"])?,
        decimals: u8::try_from(item["token"]["decimals"].as_u64()?).ok()?,
        quote_decimals: u8::try_from(item["quote"]["decimals"].as_u64()?).ok()?,
        ts_ms: ts,
        slot: item["order"]["slot"].as_i64().unwrap_or(0),
        op_index: 0,
        ops_in_row: 1,
        signature: None,
        received_ms: Some(ts),
        price: None,
        price_sol: None,
        price_usd: None,
        quote_price_usd: None,
        quote_price_sol: None,
        usd_micro: None,
        market: None,
    })
}

/// `GET /internal/v1/replay/price-signals?since_ms&until_ms&mints&mode&factor&duration_ms`:
/// one token rule per listed token (`mints` required). The replay runs as a
/// pool job: `503 replay_preparing` until its result is ready, then the
/// result once (asking again starts a new job).
pub fn price_signals(s: &mut Store, p: &Params) -> Result<Value> {
    let w = window(p, MAX_PRICE_WINDOW_MS)?;
    check_dir().map_err(|_| unavailable())?;
    let Some(mints) = mints_of(p)? else {
        bail!(api_err(
            400,
            "invalid_parameter",
            json!({"parameter": "mints", "required": true, "max": MAX_MINTS})
        ));
    };
    let mode: Mode = serde_json::from_value(json!(p.get("mode")))
        .map_err(|_| api_err(400, "invalid_parameter", json!({"parameter": "mode"})))?;
    let factor = p
        .get("factor")
        .and_then(|f| Factor::parse(f))
        .ok_or_else(|| api_err(400, "invalid_parameter", json!({"parameter": "factor"})))?;
    let duration_ms = p
        .get("duration_ms")
        .and_then(|d| d.parse().ok())
        .ok_or_else(|| {
            api_err(
                400,
                "invalid_parameter",
                json!({"parameter": "duration_ms"}),
            )
        })?;
    let specs: Vec<RuleSpec> = sorted(&mints)
        .into_iter()
        .map(|m| RuleSpec {
            scope: "token".into(),
            mint: Some(m.to_owned()),
            mode,
            factor,
            duration_ms,
        })
        .collect();
    // Refused now rather than by the job.
    Engine::new(w.0).upsert("replay-check", specs[0].clone(), w.0)?;
    let dir = s.directory().to_path_buf();
    let id = format!(
        "{:x}",
        Sha256::digest(format!(
            "{}|{}|{}|{}",
            dir.display(),
            w.0,
            w.1,
            serde_json::to_string(&specs)?
        ))
    );
    pool().price(PriceJob {
        id,
        dir,
        window: w,
        mints: Arc::new(mints),
        specs,
    })
}

/// Moves the engine's new signals and gaps to `items`; true when full.
fn drain(engine: &mut Engine, after: &mut i64, now: i64, items: &mut Vec<Value>) -> bool {
    let page = engine.events(*after, MAX_ITEMS, now, None);
    for mut e in page["items"].as_array().cloned().unwrap_or_default() {
        *after = (*after).max(e["publishSeq"].as_i64().unwrap_or(*after));
        // Deterministic: two replays of the same window are equal.
        e["instance"] = "replay".into();
        if items.len() >= MAX_ITEMS {
            return true;
        }
        items.push(e);
    }
    false
}
