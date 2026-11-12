//! One fair queue for the blocking reads of the whole process.
//!
//! Every read that misses the page cache ([`crate::pread`]) goes through
//! [`Queue::global`]: a pool of I/O threads, and one process-wide limit of
//! reads in flight ([`DEPTH`], `TOKEN_HISTORY_READ_DEPTH`). Waiting work is
//! kept per caller (the calling thread: one guest execution in a sandbox)
//! and served round robin between callers, so that one heavy reader cannot
//! starve another, while a caller alone still gets the whole depth. Reads
//! are jobs run by the pool ([`Queue::run_all`]) or *permits*, a slot taken
//! by a caller that reads inline itself ([`Queue::with_permit`]: a single
//! blocking read, no thread hop).
//!
//! Readahead hints ([`Queue::hint_push`], `posix_fadvise(WILLNEED)` of the
//! hours a read will reach next) take no read slot: one hint thread sends
//! them, one small step at a time ([`crate::pread::HINT_STEP`]), and only
//! when
//! - no read waits in the queue (reads always go first), and
//! - the bytes hinted and not known to be read yet, for the whole process,
//!   stay within [`HintLimits::in_flight`] (`TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB`,
//!   default 128 KiB, one step): the kernel reads a hint asynchronously, after the
//!   call returned, and the disk serves the reads queued before a new one
//!   first (the scheduler is `none`). Bounding what hints keep queued at the
//!   disk bounds what they add to the wait of any other read, of this
//!   process or another.
//!
//! The kernel tells nothing when a hint is read. Bytes hinted are counted in
//! flight until, whichever comes first:
//! - the caller has read their hour ([`Queue::hints_read_past`]): its read
//!   found them in the cache or waited for them;
//! - the last page of the step is in the cache and read (`preadv2(RWF_NOWAIT)`
//!   of one byte, looked at by the hint thread [`POLL`] after the step, then
//!   twice as late each time, [`POLL_MAX`] apart at most);
//! - when the file system cannot tell (no `RWF_NOWAIT`), or for a step whose
//!   pages are not known, the time an assumed device throughput takes to read
//!   them ([`HintLimits::throughput`], `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS`,
//!   default 100 MB/s);
//! - [`MAX_HOLD`] in any case (pages read then evicted at once).
//!
//! Hints waiting are kept per caller, then per *stream* (one read of one
//! scope), served round robin at both levels one step at a time: one caller
//! reading 60 scopes at once does not take the budget from another, and its
//! first scope does not take it from the 59 others. Waiting hints are
//! bounded (per stream, per caller, in all, the last shared fairly between
//! the callers that have some); beyond, they are refused and the reader
//! sends them again on its next read, or never. The hints of a read that
//! neither queued a hint nor read an hour for [`STALE`] are dropped (the read
//! was abandoned).
//!
//! Descriptors: a waiting hint holds none (a range hint keeps its path; each
//! step opens the file, checks it is still the file of the first step,
//! hints, and closes it, or keeps it to look at its pages while the step is
//! in flight). The hint thread holds [`HINT_FILES`] descriptors at most.
//!
//! The pool is started lazily, on the first cold read, and grows only while
//! reads wait with no free thread, [`DEPTH`] threads at most (the hint thread
//! starts on the first hint): in the sandbox, after
//! seccomp, whose allow-list lets threads be created (`clone` with
//! `CLONE_THREAD`, see `funrun-sandbox/src/isolation.rs`; `--probe` checks
//! it). If threads cannot be created, reads fall back to the calling thread.
//!
//! `TOKEN_HISTORY_READ_QUEUE=off` turns the queue off: each batch of reads
//! then starts its own threads with its own limit, as before the queue, and
//! hints are not sent.
use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, MutexGuard, OnceLock,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

/// Reads in flight at most in the process, by default.
pub const DEPTH: usize = 8;
/// Hint jobs kept waiting at most: per stream, per caller, in all (more are
/// refused).
pub const HINTS_PER_STREAM: usize = 16;
pub const HINTS_PER_CALLER: usize = 256;
pub const HINTS_WAITING: usize = 1024;
/// How soon after a step the hint thread first looks whether it was read
/// (when another step waits for it); then twice as late each time, up to
/// [`POLL_MAX`] apart.
pub const POLL: Duration = Duration::from_micros(500);
pub const POLL_MAX: Duration = Duration::from_millis(2);
/// A hinted step is counted in flight this long at most.
pub const MAX_HOLD: Duration = Duration::from_millis(250);
/// A hint still waiting this long after its read last queued a hint or
/// read an hour is dropped (the read was abandoned).
pub const STALE: Duration = Duration::from_secs(10);
/// Descriptors the hint thread holds at most: the files of steps in flight
/// kept to see their pages read ([`HINT_PROBES`]), plus what the step being
/// sent opens (one file for a range; a [`HintWork::Once`] opens two at most).
/// A waiting hint holds none.
pub const HINT_FILES: usize = 8;
/// Steps in flight whose file is kept open (to look at their last page) at
/// most; no step is sent while that many are.
pub const HINT_PROBES: usize = HINT_FILES - 2;

/// How much read-ahead the process keeps queued at the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HintLimits {
    /// Bytes hinted and not known to be read, at most (a step is sent when
    /// none is in flight, whatever its size).
    pub in_flight: u64,
    /// Device throughput assumed, bytes per second, for steps whose
    /// completion cannot be seen.
    pub throughput: u64,
}

impl Default for HintLimits {
    fn default() -> Self {
        HintLimits {
            in_flight: 128 << 10,
            throughput: 100_000_000,
        }
    }
}

impl HintLimits {
    /// The defaults with `TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB` and
    /// `TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS` applied (positive integers).
    pub fn from_env() -> Self {
        let n = |name: &str| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|&v| v > 0)
        };
        let d = HintLimits::default();
        HintLimits {
            in_flight: n("TOKEN_HISTORY_READ_AHEAD_INFLIGHT_KB").map_or(d.in_flight, |k| k << 10),
            throughput: n("TOKEN_HISTORY_READ_AHEAD_ASSUMED_MBPS")
                .map_or(d.throughput, |m| m.saturating_mul(1_000_000)),
        }
    }
}

/// What a hint job sends.
///
/// Neither kind holds a descriptor while it waits:
/// - a hint of known bytes of one file is [`HintWork::Ranges`] (or
///   [`HintWork::range`] for a single range: a small one-shot hint, counted
///   in the in-flight bound with its real byte count). It keeps the path;
///   each step opens the file, hints, and closes it (or keeps it while the
///   step is in flight, [`HINT_PROBES`] at most). A file missing, or not the
///   one of the job's first step (deleted, or replaced by a rename), drops
///   the job silently.
/// - a hint whose pages are found when it runs is [`HintWork::Once`]: `run`
///   opens what it needs itself (two files at once at most), drops them
///   before it returns, and returns the bytes it hinted; `bytes`, the bytes
///   it is expected to hint, are counted at least. Its closure must not
///   capture an open file (it would be held while the hint waits).
pub enum HintWork {
    /// `posix_fadvise(WILLNEED)` of `ranges` of the file at `path`, one
    /// [`crate::pread::HINT_STEP`] at a time (a missing file is skipped).
    Ranges {
        path: PathBuf,
        ranges: VecDeque<(u64, u64)>,
    },
    /// One step whose pages are found when it runs (a wallet's lookup):
    /// `run` returns the bytes it hinted; `bytes` are counted at least.
    Once {
        bytes: u64,
        run: Box<dyn FnOnce() -> u64 + Send>,
    },
}

impl HintWork {
    /// `posix_fadvise(WILLNEED)` of `len` bytes at `offset` of the file at
    /// `path` (one job; [`crate::pread::HINT_STEP`] per step), counted with
    /// its real size.
    pub fn range(path: PathBuf, offset: u64, len: u64) -> HintWork {
        HintWork::Ranges {
            path,
            ranges: VecDeque::from([(offset, len)]),
        }
    }
}

/// A new stream id (one read of one scope, for [`Queue::hint_push`]).
pub fn new_stream() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A job of [`Queue::run_all`]: it gives its read slot back by calling the
/// function it is passed (once, before it tells its caller it is done, so
/// that a caller that wakes up finds the slot free); a job that does not
/// (it panicked) has it given back by the I/O thread after it.
type Job = BorrowedJob<'static>;
/// A [`Job`] that may borrow (as built by [`Queue::run_all`]).
type BorrowedJob<'a> = Box<dyn FnOnce(&dyn Fn()) + Send + 'a>;

enum Item {
    Job(Job),
    /// A slot for a caller that reads itself.
    Permit(Arc<Grant>),
}

#[derive(Default)]
struct Grant {
    given: Mutex<bool>,
    cv: Condvar,
}

/// Work waiting per caller, callers served round robin.
#[derive(Default)]
struct Ring {
    turn: VecDeque<u64>,
    waiting: HashMap<u64, VecDeque<Item>>,
    len: usize,
}

impl Ring {
    fn push(&mut self, caller: u64, item: Item) {
        let q = self.waiting.entry(caller).or_default();
        if q.is_empty() {
            self.turn.push_back(caller);
        }
        q.push_back(item);
        self.len += 1;
    }
    fn is_empty(&self) -> bool {
        self.turn.is_empty()
    }
    /// The next item of the caller whose turn it is; that caller goes to the
    /// back of the line when it has more.
    fn pop(&mut self) -> Option<Item> {
        let caller = self.turn.pop_front()?;
        let q = self.waiting.get_mut(&caller).expect("caller in turn");
        let item = q.pop_front().expect("caller with work");
        self.len -= 1;
        if q.is_empty() {
            self.waiting.remove(&caller);
        } else {
            self.turn.push_back(caller);
        }
        Some(item)
    }
}

#[derive(Default)]
struct State {
    in_flight: usize,
    reads: Ring,
    /// I/O threads started (lazily, as many as the reads waiting need, the
    /// depth at most), waiting for work, and starting.
    workers: usize,
    idle: usize,
    starting: usize,
    /// Most reads in flight at once so far (tests, measurements).
    peak: usize,
}

pub struct Queue {
    depth: usize,
    state: Mutex<State>,
    /// I/O threads wait here for work and a free slot.
    work: Condvar,
    hints: Hints,
}

/// The hint class: one thread, its own lock (never taken on a read's path
/// but by [`Queue::hints_read_past`]), within [`HintLimits`].
struct Hints {
    limits: HintLimits,
    state: Mutex<HintState>,
    /// The hint thread waits here.
    cv: Condvar,
    /// The hint thread waits for the reads queued to be taken: the I/O
    /// thread that takes the last one wakes it up.
    after_reads: AtomicBool,
}

struct HintJob {
    /// Unique among the jobs of the process, increasing.
    id: u64,
    tag: i64,
    work: HintWork,
    /// (device, inode) of the file of `HintWork::Ranges` at its first step:
    /// the next steps reopen the path and drop the job when it changed.
    ident: Option<(u64, u64)>,
    /// When its stream last queued a hint or read an hour.
    touched: Instant,
}

/// A caller's waiting hints, by stream, streams served round robin.
#[derive(Default)]
struct CallerHints {
    turn: VecDeque<u64>,
    streams: HashMap<u64, VecDeque<HintJob>>,
    waiting: usize,
}

/// A step sent and not known to be read yet.
struct Sending {
    stream: u64,
    tag: i64,
    bytes: u64,
    at: Instant,
    /// The file of the step and the byte whose page shows it read, when
    /// known ([`HINT_PROBES`] at most).
    probe: Option<(File, u64)>,
}

#[derive(Default)]
struct HintState {
    /// Callers with waiting hints, round robin.
    turn: VecDeque<u64>,
    callers: HashMap<u64, CallerHints>,
    waiting: usize,
    grants: Vec<Sending>,
    /// Bytes of `grants`.
    in_flight: u64,
    /// When waiting jobs were last looked at for [`STALE`] ones.
    stale_scan: Option<Instant>,
    /// A step taken from the waiting jobs is being sent (without the lock).
    sending: bool,
    /// Tests: steps are never seen read (a slow disk).
    #[cfg(test)]
    unseen: bool,
    /// The hint thread: not started, started, or could not start.
    thread: Option<bool>,
    stats: HintStats,
}

/// What the hint thread did so far (tests, measurements).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HintStats {
    /// Steps sent.
    pub steps: u64,
    /// Bytes sent.
    pub bytes: u64,
    /// Most bytes in flight at once.
    pub peak_in_flight: u64,
    /// Most files held by the hint queue at once (steps in flight kept open,
    /// and the file of the range step being sent).
    pub peak_files: u64,
    /// Hints refused, and waiting hints dropped to admit another caller's
    /// (fair share), or because stale.
    pub refused: u64,
    pub evicted: u64,
    pub stale: u64,
    /// Times the hint thread woke up (CPU it spends while hints wait).
    pub wakeups: u64,
}

thread_local! {
    static CALLER: u64 = {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    };
}

/// The caller id of this thread.
fn caller() -> u64 {
    CALLER.with(|c| *c)
}

/// `TOKEN_HISTORY_READ_DEPTH` (1..=64, default [`DEPTH`]).
pub fn configured_depth() -> usize {
    std::env::var("TOKEN_HISTORY_READ_DEPTH")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&d| d > 0)
        .map_or(DEPTH, |d| d.min(64))
}

/// Whether `TOKEN_HISTORY_READ_QUEUE` leaves the queue on (anything but
/// `off`, `0` or `false`).
fn configured_on() -> bool {
    !std::env::var("TOKEN_HISTORY_READ_QUEUE")
        .is_ok_and(|v| matches!(v.trim(), "off" | "0" | "false"))
}

impl Queue {
    /// The process-wide queue, its threads started on the first call; `None`
    /// when turned off or when no I/O thread could be started.
    pub fn global() -> Option<&'static Queue> {
        static GLOBAL: OnceLock<Option<&'static Queue>> = OnceLock::new();
        *GLOBAL.get_or_init(|| {
            if !configured_on() {
                return None;
            }
            let q: &'static Queue = Box::leak(Box::new(Queue::with_hint_limits(
                configured_depth(),
                HintLimits::from_env(),
            )));
            (q.start() > 0).then_some(q)
        })
    }

    /// A queue of `depth` slots; no thread until [`Queue::start`].
    pub fn new(depth: usize) -> Queue {
        Queue::with_hint_limits(depth, HintLimits::default())
    }

    /// [`Queue::new`] with these hint limits.
    pub fn with_hint_limits(depth: usize, limits: HintLimits) -> Queue {
        Queue {
            depth: depth.max(1),
            state: Mutex::new(State::default()),
            work: Condvar::new(),
            hints: Hints {
                limits,
                state: Mutex::new(HintState::default()),
                cv: Condvar::new(),
                after_reads: AtomicBool::new(false),
            },
        }
    }

    pub fn depth(&self) -> usize {
        self.depth
    }

    /// Starts the first I/O thread; how many started (0 or 1). More start
    /// when reads wait and no thread is free, the depth at most.
    pub fn start(&'static self) -> usize {
        let mut s = self.lock();
        if s.workers == 0 {
            self.spawn(&mut s);
        }
        s.workers
    }

    /// One more I/O thread; `false` when it cannot start.
    fn spawn(&'static self, s: &mut State) -> bool {
        let started = std::thread::Builder::new()
            .name(format!("read-queue-{}", s.workers))
            // Jobs are a pread: no deep stacks.
            .stack_size(256 << 10)
            .spawn(move || self.serve())
            .is_ok();
        if started {
            s.workers += 1;
            s.starting += 1;
        }
        started
    }

    /// Starts I/O threads while the reads waiting that a free slot lets run
    /// outnumber the threads free to take them (the depth at most).
    fn grow(&'static self, s: &mut State) {
        let runnable = s
            .reads
            .len
            .min(self.depth.saturating_sub(s.in_flight).max(1));
        while s.idle + s.starting < runnable && s.workers < self.depth {
            if !self.spawn(s) {
                break;
            }
        }
    }

    /// I/O threads started so far.
    pub fn threads(&self) -> usize {
        self.lock().workers
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A job never runs under the lock: a poisoned lock is still consistent.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The loop of an I/O thread: the next read when a slot is free.
    fn serve(&self) {
        self.lock().starting -= 1;
        loop {
            let mut s = self.lock();
            let item = loop {
                if s.in_flight < self.depth
                    && let Some(item) = s.reads.pop()
                {
                    break item;
                }
                s.idle += 1;
                s = self.work.wait(s).unwrap_or_else(|e| e.into_inner());
                s.idle -= 1;
            };
            s.in_flight += 1;
            s.peak = s.peak.max(s.in_flight);
            let idle = s.reads.is_empty();
            drop(s);
            if idle && self.hints.after_reads.swap(false, SeqCst) {
                // Hints may go on. Taking the lock first: the hint thread
                // looked at the reads under it, and waits under it.
                drop(self.hints.lock());
                self.hints.cv.notify_one();
            }
            match item {
                // The caller gives the slot back (`release`).
                Item::Permit(g) => {
                    *g.given.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    g.cv.notify_one();
                }
                Item::Job(job) => {
                    let released = std::cell::Cell::new(false);
                    let release = || {
                        if !released.replace(true) {
                            self.lock().in_flight -= 1;
                        }
                    };
                    // A panic is reported to the waiting caller by the job itself.
                    let _ = catch_unwind(AssertUnwindSafe(|| job(&release)));
                    release();
                }
            }
        }
    }

    fn release(&self) {
        self.lock().in_flight -= 1;
        self.work.notify_one();
    }

    /// Runs `read` on the calling thread once a slot is free (at once when
    /// none is free and nobody waits: no thread involved).
    pub fn with_permit<T>(&'static self, read: impl FnOnce() -> T) -> T {
        let grant = {
            let mut s = self.lock();
            if s.in_flight < self.depth && s.reads.is_empty() {
                s.in_flight += 1;
                s.peak = s.peak.max(s.in_flight);
                None
            } else {
                let g = Arc::new(Grant::default());
                s.reads.push(caller(), Item::Permit(g.clone()));
                self.grow(&mut s);
                Some(g)
            }
        };
        if let Some(g) = grant {
            self.work.notify_one();
            let mut given = g.given.lock().unwrap_or_else(|e| e.into_inner());
            while !*given {
                given = g.cv.wait(given).unwrap_or_else(|e| e.into_inner());
            }
        }
        struct Release<'a>(&'a Queue);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        let _release = Release(self);
        read()
    }

    /// `f` of each item, run by the I/O threads within the process-wide
    /// limit, fair with the other callers; results in order. Returns once
    /// every item ran (or was skipped after an error): `f` and the items may
    /// borrow from the caller.
    pub fn run_all<I: Send, T: Send>(
        &'static self,
        items: Vec<I>,
        f: impl Fn(I) -> anyhow::Result<T> + Sync,
    ) -> anyhow::Result<Vec<T>> {
        let n = items.len();
        // Shared with the jobs: the last one may still hold it (unlocking)
        // when the caller wakes up and returns.
        let batch = Arc::new(Batch::<T> {
            state: Mutex::new(((0..n).map(|_| None).collect(), 0, false)),
            done: Condvar::new(),
        });
        {
            let wait = Wait(&batch);
            let me = caller();
            let mut s = self.lock();
            for (k, item) in items.into_iter().enumerate() {
                // Counted before it can run (the queue is locked meanwhile).
                batch.lock().1 += 1;
                let (batch, f) = (batch.clone(), &f);
                let job: BorrowedJob<'_> = Box::new(move |release| {
                    let failed = batch.lock().2;
                    let out = if failed {
                        // Skipped after an error; dropped while borrows hold.
                        drop(item);
                        None
                    } else {
                        Some(
                            catch_unwind(AssertUnwindSafe(|| f(item)))
                                .unwrap_or_else(|_| Err(anyhow::anyhow!("read job panicked"))),
                        )
                    };
                    // The slot first (the queue's lock is never taken under
                    // the batch's): a caller woken below finds it free.
                    release();
                    let mut b = batch.lock();
                    if out.as_ref().is_some_and(|o| o.is_err()) {
                        b.2 = true;
                    }
                    b.0[k] = out;
                    b.1 -= 1;
                    if b.1 == 0 {
                        batch.done.notify_all();
                    }
                });
                // SAFETY: the job borrows `f` and what `item` and `f` borrow,
                // all of which outlive `wait`. `wait` returns (on any path,
                // unwinding included) only once every job pushed here counted
                // itself done, which each does last, after `f` returned and
                // `item` was consumed or dropped; what a job touches after
                // that (`batch`) it owns a reference to.
                let job: Job = unsafe { std::mem::transmute(job) };
                s.reads.push(me, Item::Job(job));
            }
            self.grow(&mut s);
            drop(s);
            for _ in 0..n.min(self.depth) {
                self.work.notify_one();
            }
            drop(wait);
        }
        let results = std::mem::take(&mut batch.lock().0);
        let mut out = Vec::with_capacity(n);
        let mut first_err = None;
        for r in results {
            match r {
                Some(Ok(v)) => out.push(v),
                Some(Err(e)) => {
                    first_err.get_or_insert(e);
                }
                None => {}
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(out),
        }
    }

    /// Queues hint `work` of stream `stream` (one read of one scope, from
    /// [`new_stream`]) for the hint thread, `tag` the hour it is for (see
    /// [`Queue::hints_read_past`]). `false` when refused: the hints waiting
    /// of this stream or of this caller are at their bound, or those of all
    /// callers are and this caller already has its fair share of them (else
    /// the newest hint of the caller that has the most is dropped for it),
    /// or the hint thread cannot start. See [`HintWork`] for what a hint
    /// holds while it waits (no descriptor).
    pub fn hint_push(&'static self, stream: u64, tag: i64, work: HintWork) -> bool {
        let me = caller();
        let mut h = self.hints.lock();
        if h.thread.is_none() {
            let started = std::thread::Builder::new()
                .name("read-queue-hints".into())
                .stack_size(256 << 10)
                .spawn(move || self.serve_hints())
                .is_ok();
            h.thread = Some(started);
        }
        if h.thread != Some(true) {
            return false;
        }
        let work = match work {
            HintWork::Ranges { path, mut ranges } => {
                ranges.retain(|r| r.1 > 0);
                if ranges.is_empty() {
                    return true;
                }
                HintWork::Ranges { path, ranges }
            }
            once => once,
        };
        let (mine, full_stream) = h.callers.get(&me).map_or((0, false), |c| {
            let s = c.streams.get(&stream);
            (c.waiting, s.is_some_and(|q| q.len() >= HINTS_PER_STREAM))
        });
        if mine >= HINTS_PER_CALLER
            || full_stream
            || (h.waiting >= HINTS_WAITING && !h.evict_for(me, mine))
        {
            h.stats.refused += 1;
            return false;
        }
        let c = h.callers.entry(me).or_default();
        let fresh = c.waiting == 0;
        let q = c.streams.entry(stream).or_default();
        if q.is_empty() {
            c.turn.push_back(stream);
        }
        let now = Instant::now();
        for j in q.iter_mut() {
            j.touched = now;
        }
        q.push_back(HintJob {
            id: new_stream(),
            tag,
            work,
            ident: None,
            touched: now,
        });
        c.waiting += 1;
        h.waiting += 1;
        if fresh {
            h.turn.push_back(me);
        }
        drop(h);
        self.hints.cv.notify_one();
        true
    }

    /// The caller of `stream` has read its hour `tag`: its hints up to that
    /// hour are dropped if waiting, and no longer counted in flight if sent.
    pub fn hints_read_past(&self, stream: u64, tag: i64) {
        let mut h = self.hints.lock();
        let before = (h.waiting, h.in_flight);
        h.drop_waiting(stream, |t| t <= tag);
        h.release(|g| g.stream == stream && g.tag <= tag);
        let changed = before != (h.waiting, h.in_flight);
        drop(h);
        if changed {
            self.hints.cv.notify_one();
        }
    }

    /// `stream` ended (its read ended, or is no longer followed): its waiting
    /// hints are dropped (those sent stay counted until read).
    pub fn hints_end(&self, stream: u64) {
        self.hints.lock().drop_waiting(stream, |_| true);
    }

    /// Sends `hint` once on the hint thread (a stream of its own, counted as
    /// one step of 0 bytes). `false` when refused. `hint` must not capture an
    /// open file: it would be held while the hint waits. A hint of known
    /// bytes is better sent as [`HintWork::range`] (counted with its size in
    /// the in-flight bound, its file opened only when sent), or as
    /// [`HintWork::Once`] with the bytes it hints, through
    /// [`Queue::hint_push`] or [`crate::pread::will_need_later`].
    pub fn hint(&'static self, hint: impl FnOnce() + Send + 'static) -> bool {
        self.hint_push(
            new_stream(),
            0,
            HintWork::Once {
                bytes: 0,
                run: Box::new(move || {
                    hint();
                    0
                }),
            },
        )
    }

    /// The loop of the hint thread: the next step of the next stream when no
    /// read waits and the bytes in flight allow it. It sleeps until woken up
    /// (a hint queued or read, the last read queued taken) but to look at
    /// the steps in flight: [`POLL`] after a step when another waits for it,
    /// then twice as late each time ([`POLL_MAX`] apart at most); otherwise
    /// only to release them when their time is up.
    fn serve_hints(&self) {
        let limits = self.hints.limits;
        let mut h = self.hints.lock();
        let mut poll = POLL;
        loop {
            let now = Instant::now();
            h.settle(now, limits.throughput);
            h.drop_stale(now);
            let full = h.in_flight > 0
                && (h.in_flight.saturating_add(crate::pread::HINT_STEP) > limits.in_flight
                    || h.probes() >= HINT_PROBES);
            let wait = if h.waiting > 0 && !full {
                // Set before looking: the I/O thread that takes the last read
                // queued after this look sees it, and wakes this thread up.
                self.hints.after_reads.store(true, SeqCst);
                if self.lock().reads.is_empty() {
                    let step = h.next_step().expect("a hint waits");
                    if matches!(step, Step::Range { .. }) {
                        let files = h.probes() as u64 + 1;
                        h.stats.peak_files = h.stats.peak_files.max(files);
                    }
                    h.sending = true;
                    drop(h);
                    let sent = step.run();
                    h = self.hints.lock();
                    h.sending = false;
                    h.sent(sent);
                    poll = POLL;
                    continue;
                }
                // Reads go first: woken up when the last is taken.
                h.deadline(now, limits.throughput)
            } else if h.waiting > 0 {
                // A step waits for those in flight: look again soon.
                let p = poll;
                poll = (poll * 2).min(POLL_MAX);
                Some(p)
            } else {
                h.deadline(now, limits.throughput)
            };
            h = match wait {
                None => self.hints.cv.wait(h).unwrap_or_else(|e| e.into_inner()),
                Some(t) => self
                    .hints
                    .cv
                    .wait_timeout(h, t)
                    .map_or_else(|e| e.into_inner().0, |r| r.0),
            };
            h.stats.wakeups += 1;
        }
    }

    /// Most reads in flight at once since the queue started.
    pub fn peak(&self) -> usize {
        self.lock().peak
    }

    /// Hints waiting, all callers.
    pub fn hints_waiting(&self) -> usize {
        self.hints.lock().waiting
    }

    /// Bytes hinted and not known to be read yet.
    pub fn hints_in_flight(&self) -> u64 {
        self.hints.lock().in_flight
    }

    /// No hint waiting, being sent, or in flight.
    pub fn hints_idle(&self) -> bool {
        let h = self.hints.lock();
        h.waiting == 0 && !h.sending && h.in_flight == 0
    }

    /// What the hint thread did so far.
    pub fn hint_stats(&self) -> HintStats {
        self.hints.lock().stats
    }

    pub fn hint_limits(&self) -> HintLimits {
        self.hints.limits
    }
}

impl Hints {
    fn lock(&self) -> MutexGuard<'_, HintState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// One step taken from a waiting job, sent without the lock.
enum Step {
    Range {
        stream: u64,
        tag: i64,
        job: u64,
        path: PathBuf,
        /// The file of the job's first step, when it had one.
        ident: Option<(u64, u64)>,
        offset: u64,
        len: u64,
    },
    Once {
        stream: u64,
        tag: i64,
        bytes: u64,
        run: Box<dyn FnOnce() -> u64 + Send>,
    },
}

/// What a step sent: the grant to count, and for a range what it opened.
struct Sent {
    stream: u64,
    tag: i64,
    bytes: u64,
    probe: Option<(File, u64)>,
    /// (job, the file it opened: `None` when missing or not the file of the
    /// job's first step) for a range.
    opened: Option<(u64, Option<(u64, u64)>)>,
}

impl Step {
    fn run(self) -> Sent {
        match self {
            Step::Range {
                stream,
                tag,
                job,
                path,
                ident,
                offset,
                len,
            } => {
                use std::os::unix::fs::MetadataExt;
                // Opened for this step only: a deleted or replaced file
                // drops the job.
                let file = File::open(&path).ok().and_then(|f| {
                    let m = f.metadata().ok()?;
                    let id = (m.dev(), m.ino());
                    ident.is_none_or(|i| i == id).then_some((f, id))
                });
                let Some((f, id)) = file else {
                    return Sent {
                        stream,
                        tag,
                        bytes: 0,
                        probe: None,
                        opened: Some((job, None)),
                    };
                };
                let n = crate::pread::will_need_step(&f, offset, len);
                Sent {
                    stream,
                    tag,
                    bytes: n,
                    probe: Some((f, offset + n.max(1) - 1)),
                    opened: Some((job, Some(id))),
                }
            }
            Step::Once {
                stream,
                tag,
                bytes,
                run,
            } => {
                let ran = catch_unwind(AssertUnwindSafe(run)).unwrap_or(0);
                Sent {
                    stream,
                    tag,
                    bytes: bytes.max(ran),
                    probe: None,
                    opened: None,
                }
            }
        }
    }
}

impl HintState {
    /// The next step of the next stream of the next caller, round robin at
    /// both levels; a job keeps its place in its stream while steps are
    /// left.
    fn next_step(&mut self) -> Option<Step> {
        let me = self.turn.pop_front()?;
        let c = self.callers.get_mut(&me).expect("caller in turn");
        let stream = c.turn.pop_front().expect("caller with hints");
        let q = c.streams.get_mut(&stream).expect("stream in turn");
        let job = q.front_mut().expect("stream with hints");
        let (step, finished) = match &mut job.work {
            HintWork::Ranges { path, ranges } => {
                let (o, l) = ranges.front_mut().expect("ranges left");
                let n = (*l).min(crate::pread::HINT_STEP);
                let offset = *o;
                *o += n;
                *l -= n;
                if *l == 0 {
                    ranges.pop_front();
                }
                let step = Step::Range {
                    stream,
                    tag: job.tag,
                    job: job.id,
                    path: path.clone(),
                    ident: job.ident,
                    offset,
                    len: n,
                };
                (Some(step), ranges.is_empty())
            }
            HintWork::Once { .. } => (None, true),
        };
        let step = if finished {
            let job = q.pop_front().expect("the front job");
            c.waiting -= 1;
            self.waiting -= 1;
            match (step, job.work) {
                (Some(step), _) => step,
                (None, HintWork::Once { bytes, run }) => Step::Once {
                    stream,
                    tag: job.tag,
                    bytes,
                    run,
                },
                (None, HintWork::Ranges { .. }) => unreachable!("a range step"),
            }
        } else {
            step.expect("a range step")
        };
        if q.is_empty() {
            c.streams.remove(&stream);
        } else {
            c.turn.push_back(stream);
        }
        if c.waiting == 0 {
            self.callers.remove(&me);
        } else {
            self.turn.push_back(me);
        }
        Some(step)
    }

    /// Steps in flight whose file is kept open.
    fn probes(&self) -> usize {
        self.grants.iter().filter(|g| g.probe.is_some()).count()
    }

    /// Counts what a step sent; for a range, records the file of its job's
    /// first step (the job dropped when its file is missing or replaced).
    fn sent(&mut self, s: Sent) {
        if let Some((job, ident)) = s.opened {
            let mut dropped = 0;
            for c in self.callers.values_mut() {
                if let Some(q) = c.streams.get_mut(&s.stream) {
                    match ident {
                        None => {
                            let n = q.len();
                            q.retain(|j| j.id != job);
                            dropped = n - q.len();
                            c.waiting -= dropped;
                            if q.is_empty() {
                                c.streams.remove(&s.stream);
                                c.turn.retain(|&t| t != s.stream);
                            }
                        }
                        Some(id) => {
                            if let Some(j) = q.iter_mut().find(|j| j.id == job) {
                                j.ident.get_or_insert(id);
                            }
                        }
                    }
                    break;
                }
            }
            if dropped > 0 {
                self.waiting -= dropped;
                self.forget_idle_callers();
            }
        }
        if s.bytes == 0 {
            return;
        }
        self.stats.steps += 1;
        self.stats.bytes += s.bytes;
        self.in_flight += s.bytes;
        self.stats.peak_in_flight = self.stats.peak_in_flight.max(self.in_flight);
        self.grants.push(Sending {
            stream: s.stream,
            tag: s.tag,
            bytes: s.bytes,
            at: Instant::now(),
            probe: s.probe,
        });
        let files = self.probes() as u64;
        self.stats.peak_files = self.stats.peak_files.max(files);
    }

    /// For a hint of caller `me`, which has `mine` waiting, when all callers'
    /// are at their bound: drops the newest waiting hint of the caller that
    /// has the most, when it has more than `me` would with the new one
    /// (each caller converges to an equal share). Whether one was dropped.
    fn evict_for(&mut self, me: u64, mine: usize) -> bool {
        let Some((&other, _)) = self
            .callers
            .iter()
            .filter(|(c, _)| **c != me)
            .max_by_key(|(_, c)| c.waiting)
            .filter(|(_, c)| c.waiting > mine + 1)
        else {
            return false;
        };
        let c = self.callers.get_mut(&other).expect("caller found");
        let (&stream, _) = c
            .streams
            .iter()
            .max_by_key(|(_, q)| q.back().map_or(0, |j| j.id))
            .expect("caller with hints");
        let q = c.streams.get_mut(&stream).expect("stream found");
        q.pop_back();
        c.waiting -= 1;
        if q.is_empty() {
            c.streams.remove(&stream);
            c.turn.retain(|&t| t != stream);
        }
        self.waiting -= 1;
        self.stats.evicted += 1;
        self.forget_idle_callers();
        true
    }

    /// Drops the waiting jobs whose stream was last touched [`STALE`] ago or
    /// more (looked at every quarter of it at most).
    fn drop_stale(&mut self, now: Instant) {
        if self.waiting == 0
            || self
                .stale_scan
                .is_some_and(|t| now.saturating_duration_since(t) < STALE / 4)
        {
            return;
        }
        self.stale_scan = Some(now);
        let mut dropped = 0;
        for c in self.callers.values_mut() {
            let mut gone = Vec::new();
            for (&stream, q) in c.streams.iter_mut() {
                let n = q.len();
                q.retain(|j| now.saturating_duration_since(j.touched) < STALE);
                c.waiting -= n - q.len();
                dropped += n - q.len();
                if q.is_empty() {
                    gone.push(stream);
                }
            }
            for stream in gone {
                c.streams.remove(&stream);
                c.turn.retain(|&t| t != stream);
            }
        }
        if dropped > 0 {
            self.waiting -= dropped;
            self.stats.stale += dropped as u64;
            self.forget_idle_callers();
        }
    }

    /// Drops the waiting jobs of `stream` whose tag `drop` selects; the
    /// others are touched (their read goes on).
    fn drop_waiting(&mut self, stream: u64, drop: impl Fn(i64) -> bool) {
        let mut dropped = 0;
        let now = Instant::now();
        for c in self.callers.values_mut() {
            if let Some(q) = c.streams.get_mut(&stream) {
                let n = q.len();
                q.retain_mut(|j| {
                    j.touched = now;
                    !drop(j.tag)
                });
                dropped = n - q.len();
                c.waiting -= dropped;
                if q.is_empty() {
                    c.streams.remove(&stream);
                    c.turn.retain(|&t| t != stream);
                }
                break;
            }
        }
        if dropped > 0 {
            self.waiting -= dropped;
            self.forget_idle_callers();
        }
    }

    fn forget_idle_callers(&mut self) {
        let callers = &mut self.callers;
        callers.retain(|_, c| c.waiting > 0);
        self.turn.retain(|t| callers.contains_key(t));
    }

    /// No longer counts the grants `done` selects.
    fn release(&mut self, done: impl Fn(&Sending) -> bool) {
        let mut freed = 0;
        self.grants.retain(|g| {
            let d = done(g);
            if d {
                freed += g.bytes;
            }
            !d
        });
        self.in_flight -= freed;
    }

    /// Releases the grants read by now: their last page in the cache, else
    /// (when that cannot be told) the time `throughput` takes, at most
    /// [`MAX_HOLD`]. A file whose pages cannot be looked at is closed.
    fn settle(&mut self, now: Instant, throughput: u64) {
        if self.grants.is_empty() {
            return;
        }
        let mut freed = 0;
        #[cfg(test)]
        let unseen = self.unseen;
        self.grants.retain_mut(|g| {
            let age = now.saturating_duration_since(g.at);
            let seen = if age >= MAX_HOLD {
                Some(true)
            } else {
                let seen = g
                    .probe
                    .as_ref()
                    .and_then(|(f, at)| crate::pread::is_cached(f, *at));
                #[cfg(test)]
                let seen = if unseen { Some(false) } else { seen };
                if seen.is_none() {
                    g.probe = None;
                }
                seen
            };
            let done = seen.unwrap_or_else(|| age >= hold(g.bytes, throughput));
            if done {
                freed += g.bytes;
            }
            !done
        });
        self.in_flight -= freed;
    }

    /// How long until the first step in flight is released by its time
    /// (`None`: none in flight).
    fn deadline(&self, now: Instant, throughput: u64) -> Option<Duration> {
        self.grants
            .iter()
            .map(|g| {
                let by = if g.probe.is_some() {
                    MAX_HOLD
                } else {
                    hold(g.bytes, throughput).min(MAX_HOLD)
                };
                (g.at + by).saturating_duration_since(now)
            })
            .min()
            .map(|d| d.max(POLL))
    }
}

/// The time a device reading `throughput` bytes per second takes to read
/// `bytes`.
fn hold(bytes: u64, throughput: u64) -> Duration {
    let ns = (bytes as u128 * 1_000_000_000) / throughput.max(1) as u128;
    Duration::from_nanos(ns.min(u64::MAX as u128) as u64)
}

/// (result of each item, items not done, an item failed).
type BatchState<T> = (Vec<Option<anyhow::Result<T>>>, usize, bool);

struct Batch<T> {
    state: Mutex<BatchState<T>>,
    done: Condvar,
}
impl<T> Batch<T> {
    fn lock(&self) -> MutexGuard<'_, BatchState<T>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Waits, when dropped, for every job of a batch.
struct Wait<'a, T>(&'a Batch<T>);
impl<T> Drop for Wait<'_, T> {
    fn drop(&mut self) {
        let mut b = self.0.lock();
        while b.1 > 0 {
            b = self.0.done.wait(b).unwrap_or_else(|e| e.into_inner());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    /// Ends the whole test process when a test runs longer than `limit`: a
    /// test that hangs (threads blocked on each other) fails instead.
    struct Deadline(Arc<AtomicBool>);
    impl Drop for Deadline {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    fn deadline(name: &'static str, limit: Duration) -> Deadline {
        let done = Arc::new(AtomicBool::new(false));
        let d = done.clone();
        std::thread::spawn(move || {
            let t = Instant::now();
            while !d.load(SeqCst) {
                if t.elapsed() > limit {
                    eprintln!("{name}: still running after {limit:?}, aborting");
                    std::process::abort();
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        Deadline(done)
    }
    const LIMIT: Duration = Duration::from_secs(120);

    fn queue(depth: usize) -> &'static Queue {
        let q: &'static Queue = Box::leak(Box::new(Queue::new(depth)));
        assert_eq!(q.start(), 1);
        q
    }

    #[track_caller]
    fn wait_for(what: impl Fn() -> bool) {
        let t = Instant::now();
        while !what() {
            assert!(t.elapsed() < Duration::from_secs(60), "timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Every I/O thread back waiting for work.
    fn all_idle(q: &Queue) {
        wait_for(|| {
            let s = q.lock();
            s.idle == s.workers && s.starting == 0
        });
    }

    #[test]
    fn io_threads_start_as_reads_need_them() {
        let _d = deadline("io_threads_start_as_reads_need_them", LIMIT);
        let q = queue(6);
        assert_eq!(q.threads(), 1);
        // Inline reads and one job at a time, each once the thread is back
        // waiting (a thread that has just signalled its job done, not yet
        // waiting again, would let a second start: harmless, not tested):
        // one thread is enough.
        for _ in 0..20 {
            all_idle(q);
            q.with_permit(|| ());
            all_idle(q);
            q.run_all(vec![1], Ok).unwrap();
        }
        all_idle(q);
        assert_eq!(q.threads(), 1);
        // Batches of 3, then of 40: as many threads as can run, the depth at most.
        q.run_all((0..3).collect(), |_| {
            std::thread::sleep(Duration::from_millis(5));
            Ok(())
        })
        .unwrap();
        assert!(q.threads() <= 3, "{}", q.threads());
        q.run_all((0..40).collect(), |_| {
            std::thread::sleep(Duration::from_millis(2));
            Ok(())
        })
        .unwrap();
        assert!(q.threads() <= 6);
        // Hints start their own thread, once.
        let before = q.threads();
        assert!(q.hint(|| ()));
        assert!(q.hint(|| ()));
        assert_eq!(q.threads(), before);
    }

    /// Counts jobs running at once.
    #[derive(Default)]
    struct Gauge {
        now: AtomicUsize,
        max: AtomicUsize,
    }
    impl Gauge {
        fn run(&self, ms: u64) {
            let n = self.now.fetch_add(1, SeqCst) + 1;
            self.max.fetch_max(n, SeqCst);
            std::thread::sleep(Duration::from_millis(ms));
            self.now.fetch_sub(1, SeqCst);
        }
    }

    #[test]
    fn a_lone_caller_gets_the_whole_depth_and_results_come_in_order() {
        let _d = deadline("a_lone_caller_gets_the_whole_depth", LIMIT);
        let q = queue(8);
        let g = Gauge::default();
        let out = q
            .run_all((0..40u64).collect(), |i| {
                g.run(5);
                Ok(i * 3)
            })
            .unwrap();
        assert_eq!(out, (0..40u64).map(|i| i * 3).collect::<Vec<_>>());
        // Never more than the depth at once (how many ran together depends
        // on timing).
        let most = g.max.load(SeqCst);
        assert!((1..=8).contains(&most), "{most}");
        assert!(q.peak() <= 8);
        assert!(q.run_all(Vec::<u8>::new(), |_| Ok(())).unwrap().is_empty());
    }

    #[test]
    fn callers_share_one_limit_permits_included() {
        let _d = deadline("callers_share_one_limit_permits_included", LIMIT);
        let q = queue(4);
        let g = Gauge::default();
        std::thread::scope(|s| {
            for _ in 0..6 {
                s.spawn(|| {
                    for _ in 0..5 {
                        q.run_all((0..7).collect(), |_| {
                            g.run(1);
                            Ok(())
                        })
                        .unwrap();
                        q.with_permit(|| g.run(1));
                    }
                });
            }
        });
        assert!(g.max.load(SeqCst) <= 4, "{}", g.max.load(SeqCst));
        assert!(q.peak() <= 4);
        // Every slot given back before its caller woke up (job or permit).
        assert_eq!(q.lock().in_flight, 0);
    }

    fn waiting_reads(q: &Queue) -> usize {
        q.lock().reads.waiting.values().map(VecDeque::len).sum()
    }

    /// A gate jobs wait on until it is opened, opened when dropped too (a
    /// failed assertion then ends the test instead of leaving the jobs
    /// blocked).
    #[derive(Clone, Default)]
    struct Gate(Arc<(Mutex<bool>, Condvar)>);
    impl Gate {
        fn open(&self) {
            let (m, cv) = &*self.0;
            *m.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
        fn pass(&self) {
            let (m, cv) = &*self.0;
            let mut open = m.lock().unwrap_or_else(|e| e.into_inner());
            while !*open {
                open = cv.wait(open).unwrap_or_else(|e| e.into_inner());
            }
        }
    }
    /// Opens its gate when dropped.
    struct Opens(Gate);
    impl Drop for Opens {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    #[test]
    fn a_heavy_caller_does_not_starve_a_light_one() {
        let _d = deadline("a_heavy_caller_does_not_starve_a_light_one", LIMIT);
        let q = queue(2);
        let heavy_done = AtomicUsize::new(0);
        let gate = Gate::default();
        let _opens = Opens(gate.clone());
        std::thread::scope(|s| {
            s.spawn(|| {
                q.run_all((0..200).collect(), |_| {
                    gate.pass();
                    std::thread::sleep(Duration::from_millis(1));
                    heavy_done.fetch_add(1, SeqCst);
                    Ok(())
                })
                .unwrap();
            });
            // The heavy caller's reads wait at the gate until the light
            // caller's first batch is queued behind them.
            let (gate, heavy_done) = (gate.clone(), &heavy_done);
            s.spawn(move || {
                let _opens = Opens(gate.clone());
                // Both slots taken by heavy reads blocked at the gate, the
                // 198 others waiting: nothing more is taken while it is shut.
                wait_for(|| q.lock().in_flight == 2 && waiting_reads(q) == 198);
                s.spawn(move || {
                    // Opened on any path (a panic here included), once the
                    // light caller's first batch is queued behind them.
                    let _opens = Opens(gate);
                    wait_for(|| waiting_reads(q) >= 198 + 4);
                });
                for _ in 0..3 {
                    q.run_all((0..4).collect(), |_| Ok(())).unwrap();
                    q.with_permit(|| ());
                }
                // Round robin: served between the heavy caller's reads,
                // not after them.
                let behind = heavy_done.load(SeqCst);
                assert!(
                    behind < 100,
                    "light caller served after {behind} heavy reads"
                );
            });
        });
        assert_eq!(heavy_done.load(SeqCst), 200);
    }

    #[test]
    fn errors_and_panics_are_returned_after_every_job_ran() {
        let _d = deadline("errors_and_panics_are_returned", LIMIT);
        let q = queue(3);
        let ran = AtomicUsize::new(0);
        let local = [1u8; 10];
        let r = q.run_all((0..30).collect(), |i: usize| {
            ran.fetch_add(1, SeqCst);
            std::thread::sleep(Duration::from_millis(1));
            anyhow::ensure!(i != 4, "item {i}");
            Ok(local[i % 10])
        });
        assert_eq!(r.unwrap_err().to_string(), "item 4");
        // Items queued after the error are skipped, not run.
        assert!(ran.load(SeqCst) < 30);
        let r = q.run_all((0..5).collect(), |i: usize| {
            assert!(i != 2, "boom");
            Ok(i)
        });
        assert_eq!(r.unwrap_err().to_string(), "read job panicked");
        // The pool survives both.
        assert_eq!(q.run_all(vec![1, 2], |i| Ok(i + 1)).unwrap(), vec![2, 3]);
        // Every job's slot is given back before its caller wakes up.
        assert_eq!(q.lock().in_flight, 0);
    }

    /// A queue whose `depth` slots are taken by reads held until `open` (or
    /// until dropped: a failing test does not hang), and with one more read
    /// waiting: hints cannot start meanwhile.
    struct Held {
        gate: Gate,
    }
    impl Held {
        fn open(&self) {
            self.gate.open();
        }
    }
    impl Drop for Held {
        fn drop(&mut self) {
            self.gate.open();
        }
    }
    fn hold<'s>(q: &'static Queue, s: &'s std::thread::Scope<'s, '_>) -> Held {
        let held = Held {
            gate: Gate::default(),
        };
        let g = held.gate.clone();
        s.spawn(move || {
            q.run_all((0..q.depth()).collect(), |_| {
                g.pass();
                Ok(())
            })
            .unwrap();
        });
        wait_for(|| q.lock().in_flight >= q.depth());
        s.spawn(move || q.run_all(vec![0], |_| Ok(())).unwrap());
        wait_for(|| waiting_reads(q) >= 1);
        held
    }

    fn once(f: impl FnOnce() + Send + 'static) -> HintWork {
        HintWork::Once {
            bytes: 1,
            run: Box::new(move || {
                f();
                1
            }),
        }
    }

    #[test]
    fn hints_wait_for_reads_run_one_at_a_time_and_are_bounded() {
        let _d = deadline("hints_wait_for_reads", LIMIT);
        let q = queue(2);
        // Each hint notes whether a read was waiting when it ran, and how
        // many hints ran at once.
        let log: Arc<Mutex<Vec<bool>>> = Arc::default();
        let running = Arc::new(Gauge::default());
        std::thread::scope(|s| {
            let held = hold(q, s);
            let stream = new_stream();
            let mut accepted = 0;
            for _ in 0..HINTS_PER_STREAM + 5 {
                let (log, running) = (log.clone(), running.clone());
                accepted += q.hint_push(
                    stream,
                    0,
                    once(move || {
                        let waiting = !q.lock().reads.is_empty();
                        running.run(1);
                        log.lock().unwrap().push(waiting)
                    }),
                ) as usize;
            }
            assert_eq!(accepted, HINTS_PER_STREAM);
            // Other streams of this caller, up to the caller's bound.
            let mut more = 0;
            while q.hint_push(new_stream(), 0, once(|| ())) {
                more += 1;
            }
            assert_eq!(more + HINTS_PER_STREAM, HINTS_PER_CALLER);
            // Reads queued and nothing in flight: the hint thread sleeps
            // until the last read is taken (no polling).
            let woke = q.hint_stats().wakeups;
            std::thread::sleep(Duration::from_millis(100));
            assert!(
                log.lock().unwrap().is_empty(),
                "a hint ran before the reads"
            );
            let woke = q.hint_stats().wakeups - woke;
            assert!(woke <= 2, "the hint thread woke up {woke} times");
            held.open();
            wait_for(|| log.lock().unwrap().len() == HINTS_PER_STREAM);
        });
        let log = log.lock().unwrap();
        assert_eq!(log.len(), HINTS_PER_STREAM);
        assert!(log.iter().all(|waiting| !waiting));
        assert_eq!(running.max.load(SeqCst), 1);
    }

    #[test]
    fn a_lone_reader_keeps_every_slot_while_hints_wait() {
        let _d = deadline("a_lone_reader_keeps_every_slot", LIMIT);
        let q = queue(4);
        let hinted = Arc::new(AtomicUsize::new(0));
        let stream = new_stream();
        for _ in 0..HINTS_PER_STREAM {
            let h = hinted.clone();
            q.hint_push(
                stream,
                0,
                once(move || {
                    std::thread::sleep(Duration::from_millis(2));
                    h.fetch_add(1, SeqCst);
                }),
            );
        }
        let g = Gauge::default();
        q.run_all((0..40).collect(), |_| {
            g.run(3);
            Ok(())
        })
        .unwrap();
        // Hints never take a read slot: the reads alone are bounded by the
        // depth, and while they waited no hint started (one at most was
        // running when they arrived).
        assert!(g.max.load(SeqCst) <= 4);
        assert!(q.peak() <= 4);
        wait_for(|| hinted.load(SeqCst) == HINTS_PER_STREAM);
    }

    #[test]
    fn streams_and_callers_take_turns_one_step_each() {
        let _d = deadline("streams_and_callers_take_turns", LIMIT);
        let q = queue(1);
        let order: Arc<Mutex<Vec<(u8, u8)>>> = Arc::default();
        std::thread::scope(|s| {
            let held = hold(q, s);
            // Caller 1 with streams a and b, caller 2 with stream c.
            let push = |who: u8, stream: u64| {
                for _ in 0..3 {
                    let o = order.clone();
                    let me = (who, stream as u8);
                    assert!(q.hint_push(stream, 0, once(move || o.lock().unwrap().push(me))));
                }
            };
            let (a, b, c) = (new_stream(), new_stream(), new_stream());
            push(1, a);
            push(1, b);
            s.spawn(move || push(2, c)).join().unwrap();
            held.open();
            wait_for(|| order.lock().unwrap().len() == 9);
            let order = order.lock().unwrap();
            let who: Vec<u8> = order.iter().map(|o| o.0).collect();
            // Callers alternate while both have hints; within caller 1, its
            // streams alternate.
            assert_eq!(&who[..6], &[1, 2, 1, 2, 1, 2]);
            let streams: Vec<u8> = order.iter().filter(|o| o.0 == 1).map(|o| o.1).collect();
            assert_eq!(streams, [a, b, a, b, a, b].map(|x| x as u8));
        });
    }

    #[test]
    fn the_hint_slots_are_shared_fairly_between_callers() {
        let _d = deadline("the_hint_slots_are_shared_fairly", LIMIT);
        let q = queue(1);
        std::thread::scope(|s| {
            let _held = hold(q, s);
            // 4 callers take every slot of the process.
            let fill = || {
                let mut n = 0;
                while q.hint_push(new_stream(), 0, once(|| ())) {
                    n += 1;
                }
                n
            };
            let filled: Vec<usize> = (0..4).map(|_| s.spawn(fill).join().unwrap()).collect();
            assert_eq!(filled, vec![HINTS_PER_CALLER; 4]);
            assert_eq!(q.hints_waiting(), HINTS_WAITING);
            // A fifth gets its share of them, the newest of the others'
            // dropped for it; then the shares stay even.
            let fifth = s.spawn(fill).join().unwrap();
            let share = HINTS_WAITING / 5;
            assert!((share - 1..=share + 1).contains(&fifth), "{fifth}");
            assert_eq!(q.hints_waiting(), HINTS_WAITING);
            let h = q.hints.lock();
            for c in h.callers.values() {
                assert!(c.waiting.abs_diff(share) <= 2, "{}", c.waiting);
            }
            assert_eq!(h.stats.evicted as usize, fifth);
            // A sixth caller: every share lowered to a sixth.
            drop(h);
            let sixth = s.spawn(fill).join().unwrap();
            let share = HINTS_WAITING / 6;
            assert!((share - 1..=share + 1).contains(&sixth), "{sixth}");
            let h = q.hints.lock();
            for c in h.callers.values() {
                assert!(c.waiting.abs_diff(share) <= 2, "{}", c.waiting);
            }
        });
    }

    /// A directory on the file system of the build (`/tmp` may be tmpfs,
    /// which neither evicts nor reads ahead).
    fn scratch() -> tempfile::TempDir {
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        std::fs::create_dir_all(&base).unwrap();
        tempfile::tempdir_in(base).unwrap()
    }

    /// Drops `path` from the page cache; whether it is out of it (a file
    /// system that does not evict, or without `RWF_NOWAIT`, cannot tell).
    fn evict(path: &std::path::Path) -> bool {
        use std::os::fd::AsRawFd;
        let f = File::open(path).unwrap();
        f.sync_all().unwrap();
        // SAFETY: plain syscall on a valid descriptor.
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        let len = f.metadata().unwrap().len();
        (0..len / 4096)
            .step_by(37)
            .all(|p| crate::pread::is_cached(&f, p * 4096) == Some(false))
    }

    /// Files of `dir` open in this process.
    fn open_in(dir: &std::path::Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .flatten()
            .filter(|e| std::fs::read_link(e.path()).is_ok_and(|p| p.starts_with(dir)))
            .count()
    }

    #[test]
    fn hinted_bytes_in_flight_stay_within_the_limit_and_reads_release_them() {
        let _d = deadline("hinted_bytes_in_flight", LIMIT);
        // A slow assumed device (1 MB/s: a 128 KiB step holds ~130 ms when
        // its pages cannot be seen).
        let limits = HintLimits {
            in_flight: 300 << 10,
            throughput: 1_000_000,
        };
        let q: &'static Queue = Box::leak(Box::new(Queue::with_hint_limits(2, limits)));
        q.start();
        let dir = scratch();
        let path = dir.path().join("f");
        std::fs::write(&path, vec![7u8; 4 << 20]).unwrap();
        let stream = new_stream();
        for hour in 0..4i64 {
            let o = hour as u64 * (1 << 20);
            assert!(q.hint_push(
                stream,
                hour,
                HintWork::Ranges {
                    path: path.clone(),
                    ranges: VecDeque::from(vec![(o, 1 << 20), (o, 0)]),
                },
            ));
        }
        // Steps of one `posix_fadvise` each, never more than the limit in
        // flight (two steps of 128 KiB fit 300 KiB, three do not).
        wait_for(|| q.hint_stats().steps >= 2);
        let st = q.hint_stats();
        assert!(st.peak_in_flight <= limits.in_flight, "{st:?}");
        assert_eq!(st.bytes, st.steps * crate::pread::HINT_STEP);
        // Hour 0 read, and 1: their steps no longer count; what waits of
        // them is dropped; hours 2 and 3 go on.
        q.hints_read_past(stream, 1);
        let left = q.hints_waiting();
        assert!(left <= 2, "{left}");
        wait_for(|| q.hint_stats().steps >= 4);
        assert!(q.hint_stats().peak_in_flight <= limits.in_flight);
        q.hints_end(stream);
        assert_eq!(q.hints_waiting(), 0);
        // Sent steps settle by themselves (page seen, or the assumed time),
        // and their files are closed.
        wait_for(|| q.hints_idle());
        assert_eq!(open_in(dir.path()), 0);
        // A missing file: its job is dropped, nothing counted.
        let before = q.hint_stats();
        assert!(q.hint_push(
            stream,
            9,
            HintWork::Ranges {
                path: dir.path().join("none"),
                ranges: VecDeque::from(vec![(0, 1 << 20)]),
            },
        ));
        wait_for(|| q.hints_idle());
        assert_eq!(q.hint_stats().steps, before.steps);
        assert_eq!(q.hint_stats().bytes, before.bytes);
    }

    #[test]
    fn steps_of_a_cold_file_wait_for_the_disk_within_the_in_flight_cap() {
        let _d = deadline("steps_of_a_cold_file_wait", LIMIT);
        // One step in flight at most; a step that cannot be seen read is
        // held 250 ms (1 MB/s assumed): only the pages read by the disk
        // let the next go.
        let limits = HintLimits {
            in_flight: crate::pread::HINT_STEP,
            throughput: 1_000_000,
        };
        let q: &'static Queue = Box::leak(Box::new(Queue::with_hint_limits(2, limits)));
        q.start();
        let dir = scratch();
        let path = dir.path().join("cold");
        std::fs::write(&path, vec![3u8; 4 << 20]).unwrap();
        if !evict(&path) {
            eprintln!(
                "SKIPPED: the page cache of {} cannot be emptied",
                path.display()
            );
            return;
        }
        let stream = new_stream();
        for k in 0..8u64 {
            assert!(q.hint_push(
                stream,
                k as i64,
                HintWork::range(path.clone(), k * (512 << 10), 512 << 10),
            ));
        }
        wait_for(|| q.hints_idle());
        let st = q.hint_stats();
        assert_eq!(st.steps, 8 * 4, "{st:?}");
        // Each step was read by the disk before the next went: never two
        // in flight (without the cap, the hint thread sends them back to
        // back, faster than the disk reads them).
        assert_eq!(st.peak_in_flight, crate::pread::HINT_STEP, "{st:?}");
        assert!(st.peak_files <= 1, "{st:?}");
        assert_eq!(open_in(dir.path()), 0);
    }

    #[test]
    fn waiting_hints_hold_no_file() {
        let _d = deadline("waiting_hints_hold_no_file", LIMIT);
        let q = queue(1);
        let dir = scratch();
        let stream_of = |k: usize| dir.path().join(format!("f{k}"));
        for k in 0..64 {
            std::fs::write(stream_of(k), vec![1u8; 512 << 10]).unwrap();
        }
        // 64 scopes of 512 KiB each (4 steps), served round robin, then a
        // one-shot hint of another scope, which runs once the first step of
        // each of the 64 is sent and before any second step: it counts the
        // files open meanwhile (those of the 64 pending hints included).
        for k in 0..64 {
            assert!(q.hint_push(new_stream(), 0, HintWork::range(stream_of(k), 0, 512 << 10)));
        }
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        let (seen2, path) = (seen.clone(), dir.path().to_owned());
        assert!(q.hint_push(
            new_stream(),
            0,
            once(move || seen2.store(open_in(&path), SeqCst))
        ));
        wait_for(|| q.hints_idle());
        assert_eq!(q.hint_stats().steps, 64 * 4 + 1);
        let open = seen.load(SeqCst);
        assert!(open <= HINT_PROBES, "{open} files open");
        assert_eq!(open_in(dir.path()), 0);
        assert!(q.hint_stats().peak_files <= HINT_FILES as u64);
    }

    #[test]
    fn steps_in_flight_keep_few_files_open() {
        let _d = deadline("steps_in_flight_keep_few_files_open", LIMIT);
        // Small steps of many files, all of them fitting the bytes in
        // flight, on a disk that never shows them read (each held MAX_HOLD):
        // only HINT_PROBES of them keep their file, and no more are sent.
        let limits = HintLimits {
            in_flight: 4 << 20,
            throughput: 1,
        };
        let q: &'static Queue = Box::leak(Box::new(Queue::with_hint_limits(1, limits)));
        q.start();
        q.hints.lock().unseen = true;
        let dir = scratch();
        for k in 0..32 {
            let p = dir.path().join(format!("f{k}"));
            std::fs::write(&p, vec![1u8; 64 << 10]).unwrap();
            assert!(q.hint_push(new_stream(), 0, HintWork::range(p, 0, 4096)));
        }
        let mut most = 0;
        let t = Instant::now();
        while !q.hints_idle() {
            most = most.max(open_in(dir.path()));
            assert!(t.elapsed() < Duration::from_secs(60), "timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
        let st = q.hint_stats();
        assert_eq!(st.steps, 32, "{st:?}");
        assert!(st.peak_files <= HINT_FILES as u64, "{st:?}");
        assert!(most <= HINT_FILES, "{most} open");
        assert_eq!(open_in(dir.path()), 0);
    }

    /// A hint state with one job of ranges of `path` in stream 1.
    fn one_job(path: &std::path::Path, len: u64) -> HintState {
        let mut h = HintState::default();
        let mut c = CallerHints::default();
        c.turn.push_back(1);
        c.streams.insert(
            1,
            VecDeque::from([HintJob {
                id: 1,
                tag: 0,
                work: HintWork::range(path.to_owned(), 0, len),
                ident: None,
                touched: Instant::now(),
            }]),
        );
        c.waiting = 1;
        h.callers.insert(7, c);
        h.turn.push_back(7);
        h.waiting = 1;
        h
    }

    #[test]
    fn a_file_deleted_or_replaced_between_steps_drops_its_hint() {
        let _d = deadline("a_file_deleted_or_replaced", LIMIT);
        let dir = scratch();
        let path = dir.path().join("hour");
        for replace in [false, true] {
            std::fs::write(&path, vec![1u8; 1 << 20]).unwrap();
            let mut h = one_job(&path, 1 << 20);
            let step = h.next_step().unwrap();
            h.sent(step.run());
            assert_eq!((h.waiting, h.stats.steps), (1, 1));
            // The same file: the next step goes.
            let step = h.next_step().unwrap();
            h.sent(step.run());
            assert_eq!((h.waiting, h.stats.steps), (1, 2));
            if replace {
                let new = dir.path().join("new");
                std::fs::write(&new, vec![2u8; 1 << 20]).unwrap();
                std::fs::rename(&new, &path).unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
            // Dropped silently, nothing sent of the other file.
            let step = h.next_step().unwrap();
            h.sent(step.run());
            assert_eq!((h.waiting, h.stats.steps), (0, 2), "replace {replace}");
            assert!(h.callers.is_empty() && h.turn.is_empty());
            h.grants.clear();
        }
    }

    #[test]
    fn stale_hints_are_dropped() {
        let dir = scratch();
        let mut h = one_job(&dir.path().join("f"), 1 << 20);
        let t0 = Instant::now();
        h.drop_stale(t0);
        assert_eq!(h.waiting, 1);
        h.drop_stale(t0 + STALE + Duration::from_millis(1));
        assert_eq!((h.waiting, h.stats.stale), (0, 1));
        assert!(h.callers.is_empty() && h.turn.is_empty());
    }

    #[test]
    fn the_hint_thread_backs_off_while_a_step_is_in_flight() {
        let _d = deadline("the_hint_thread_backs_off", LIMIT);
        // Steps whose pages cannot be seen, each held MAX_HOLD (1 byte/s).
        let limits = HintLimits {
            in_flight: 1,
            throughput: 1,
        };
        let q: &'static Queue = Box::leak(Box::new(Queue::with_hint_limits(1, limits)));
        q.start();
        let stream = new_stream();
        for _ in 0..3 {
            assert!(q.hint_push(stream, 0, once(|| ())));
        }
        wait_for(|| q.hint_stats().steps == 1);
        let woke = q.hint_stats().wakeups;
        let t = Instant::now();
        wait_for(|| q.hint_stats().steps == 2);
        let (woke, took) = (q.hint_stats().wakeups - woke, t.elapsed());
        // One look every 0.5 ms would be ~500 over the 250 ms held; backing
        // off to POLL_MAX apart, ~125 at most.
        let most = (took.as_micros() / POLL_MAX.as_micros()) as u64 + 12;
        assert!(woke <= most, "{woke} wake-ups in {took:?}");
        // Nothing waiting: it sleeps until the step's time is up.
        wait_for(|| q.hint_stats().steps == 3);
        wait_for(|| q.hints_idle());
        let woke = q.hint_stats().wakeups;
        std::thread::sleep(Duration::from_millis(100));
        assert!(q.hint_stats().wakeups - woke <= 1);
    }

    #[test]
    fn steps_are_counted_until_their_pages_are_seen_or_the_time_passes() {
        let mut h = HintState::default();
        let t0 = Instant::now();
        h.in_flight = 3;
        for (stream, bytes) in [(1, 1), (2, 2)] {
            h.grants.push(Sending {
                stream,
                tag: 0,
                bytes,
                at: t0,
                probe: None,
            });
        }
        // 1 byte/s: 1 s and 2 s.
        h.settle(t0 + Duration::from_millis(100), 1);
        assert_eq!(h.in_flight, 3);
        // Bound by `MAX_HOLD` whatever the throughput says.
        h.settle(t0 + MAX_HOLD, 1);
        assert_eq!(h.in_flight, 0);
        assert_eq!(
            super::hold(128 << 10, 100_000_000),
            Duration::from_nanos(1_310_720)
        );
    }
}
