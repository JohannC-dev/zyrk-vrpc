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
//!   of one byte, checked every [`POLL`] by the hint thread);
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
//! bounded (per stream, per caller, in all); beyond, they are refused and
//! the reader sends them again on its next read, or never.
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
    sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock},
    time::{Duration, Instant},
};

/// Reads in flight at most in the process, by default.
pub const DEPTH: usize = 8;
/// Hint jobs kept waiting at most: per stream, per caller, in all (more are
/// refused).
pub const HINTS_PER_STREAM: usize = 16;
pub const HINTS_PER_CALLER: usize = 256;
pub const HINTS_WAITING: usize = 1024;
/// How often the hint thread looks whether the steps it sent were read.
pub const POLL: Duration = Duration::from_micros(500);
/// A hinted step is counted in flight this long at most.
pub const MAX_HOLD: Duration = Duration::from_millis(250);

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

/// A new stream id (one read of one scope, for [`Queue::hint_push`]).
pub fn new_stream() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

type Job = Box<dyn FnOnce() + Send + 'static>;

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
}

struct HintJob {
    /// Unique among the jobs of the process.
    id: u64,
    tag: i64,
    work: HintWork,
    /// The file of `HintWork::Ranges`, once opened.
    file: Option<Arc<File>>,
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
    /// The byte whose page shows the step read, when known.
    probe: Option<(Arc<File>, u64)>,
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
            if idle {
                // Hints may go on (the hint thread also looks every `POLL`).
                self.hints.cv.notify_one();
            }
            match item {
                // The caller gives the slot back (`release`).
                Item::Permit(g) => {
                    *g.given.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    g.cv.notify_one();
                }
                Item::Job(job) => {
                    // A panic is reported to the waiting caller by the job itself.
                    let _ = catch_unwind(AssertUnwindSafe(job));
                    self.lock().in_flight -= 1;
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
                let job: Box<dyn FnOnce() + Send + '_> = Box::new(move || {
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
    /// of this stream, of this caller or in all are at their bound, or the
    /// hint thread cannot start.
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
        if h.thread != Some(true) || h.waiting >= HINTS_WAITING {
            return false;
        }
        let c = h.callers.entry(me).or_default();
        let fresh = c.waiting == 0;
        if c.waiting >= HINTS_PER_CALLER
            || c.streams
                .get(&stream)
                .is_some_and(|q| q.len() >= HINTS_PER_STREAM)
        {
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
        let q = c.streams.entry(stream).or_default();
        if q.is_empty() {
            c.turn.push_back(stream);
        }
        q.push_back(HintJob {
            id: new_stream(),
            tag,
            work,
            file: None,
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
    /// one step). `false` when refused.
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
    /// read waits and the bytes in flight allow it.
    fn serve_hints(&self) {
        let limits = self.hints.limits;
        let mut h = self.hints.lock();
        loop {
            h.settle(Instant::now(), limits.throughput);
            let full = h.in_flight > 0
                && h.in_flight.saturating_add(crate::pread::HINT_STEP) > limits.in_flight;
            if h.waiting == 0 || full || !self.lock().reads.is_empty() {
                h = if h.waiting == 0 && h.grants.is_empty() {
                    self.hints.cv.wait(h).unwrap_or_else(|e| e.into_inner())
                } else {
                    // Grants are settled by looking, not by a wake-up.
                    self.hints
                        .cv
                        .wait_timeout(h, POLL)
                        .map_or_else(|e| e.into_inner().0, |r| r.0)
                };
                continue;
            }
            let step = h.next_step().expect("a hint waits");
            drop(h);
            let sent = step.run();
            h = self.hints.lock();
            h.sent(sent);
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
        file: Option<Arc<File>>,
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

/// What a step sent: the grant to count, and for a range the file opened.
struct Sent {
    stream: u64,
    tag: i64,
    bytes: u64,
    probe: Option<(Arc<File>, u64)>,
    /// (job, its file: `None` when missing) when the step opened it.
    opened: Option<(u64, Option<Arc<File>>)>,
}

impl Step {
    fn run(self) -> Sent {
        match self {
            Step::Range {
                stream,
                tag,
                job,
                path,
                file,
                offset,
                len,
            } => {
                let (file, opened) = match file {
                    Some(f) => (Some(f), None),
                    None => {
                        let f = File::open(&path).ok().map(Arc::new);
                        (f.clone(), Some((job, f)))
                    }
                };
                let (bytes, probe) = match file {
                    Some(f) => {
                        let n = crate::pread::will_need_step(&f, offset, len);
                        (n, Some((f, offset + n.max(1) - 1)))
                    }
                    None => (0, None),
                };
                Sent {
                    stream,
                    tag,
                    bytes,
                    probe,
                    opened,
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
                    file: job.file.clone(),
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

    /// Counts what a step sent; keeps the file it opened for the next steps
    /// of its job (the job dropped when the file is missing).
    fn sent(&mut self, s: Sent) {
        if let Some((job, file)) = s.opened {
            let missing = file.is_none();
            let mut dropped = 0;
            for c in self.callers.values_mut() {
                if let Some(q) = c.streams.get_mut(&s.stream) {
                    if missing {
                        let n = q.len();
                        q.retain(|j| j.id != job);
                        dropped = n - q.len();
                        c.waiting -= dropped;
                        if q.is_empty() {
                            c.streams.remove(&s.stream);
                            c.turn.retain(|&t| t != s.stream);
                        }
                    } else if let Some(j) = q.iter_mut().find(|j| j.id == job) {
                        j.file = file.clone();
                    }
                    break;
                }
            }
            self.waiting -= dropped;
            self.forget_idle_callers();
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
    }

    /// Drops the waiting jobs of `stream` whose tag `drop` selects.
    fn drop_waiting(&mut self, stream: u64, drop: impl Fn(i64) -> bool) {
        let mut dropped = 0;
        for c in self.callers.values_mut() {
            if let Some(q) = c.streams.get_mut(&stream) {
                let n = q.len();
                q.retain(|j| !drop(j.tag));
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
    /// [`MAX_HOLD`].
    fn settle(&mut self, now: Instant, throughput: u64) {
        if self.grants.is_empty() {
            return;
        }
        self.release(|g| {
            let age = now.saturating_duration_since(g.at);
            if age >= MAX_HOLD {
                return true;
            }
            let seen = g
                .probe
                .as_ref()
                .and_then(|(f, at)| crate::pread::is_cached(f, *at));
            seen.unwrap_or_else(|| age >= hold(g.bytes, throughput))
        });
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
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::time::{Duration, Instant};

    fn queue(depth: usize) -> &'static Queue {
        let q: &'static Queue = Box::leak(Box::new(Queue::new(depth)));
        assert_eq!(q.start(), 1);
        q
    }

    #[test]
    fn io_threads_start_as_reads_need_them() {
        let q = queue(6);
        assert_eq!(q.threads(), 1);
        // Inline reads and one job at a time: one thread is enough.
        for _ in 0..20 {
            q.with_permit(|| ());
            q.run_all(vec![1], Ok).unwrap();
        }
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
        wait_for(|| q.lock().in_flight == 0);
    }

    fn waiting_reads(q: &Queue) -> usize {
        q.lock().reads.waiting.values().map(VecDeque::len).sum()
    }

    #[test]
    fn a_heavy_caller_does_not_starve_a_light_one() {
        let q = queue(2);
        let heavy_done = AtomicUsize::new(0);
        std::thread::scope(|s| {
            s.spawn(|| {
                q.run_all((0..200).collect(), |_| {
                    std::thread::sleep(Duration::from_millis(1));
                    heavy_done.fetch_add(1, SeqCst);
                    Ok(())
                })
                .unwrap();
            });
            s.spawn(|| {
                // Queued behind most of the heavy caller's 200 reads.
                while waiting_reads(q) < 150 {
                    std::thread::yield_now();
                }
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
        // The last job's slot is given back just after its caller woke up.
        wait_for(|| q.lock().in_flight == 0);
    }

    /// A queue whose `depth` slots are taken by reads held until `open`, and
    /// with one more read waiting: hints cannot start meanwhile.
    struct Held {
        gate: Arc<(Mutex<bool>, Condvar)>,
    }
    impl Held {
        fn open(&self) {
            let (m, cv) = &*self.gate;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
    }
    fn hold<'s>(q: &'static Queue, s: &'s std::thread::Scope<'s, '_>) -> Held {
        let gate: Arc<(Mutex<bool>, Condvar)> = Arc::default();
        let g = gate.clone();
        s.spawn(move || {
            q.run_all((0..q.depth()).collect(), |_| {
                let (m, cv) = &*g;
                let mut open = m.lock().unwrap();
                while !*open {
                    open = cv.wait(open).unwrap();
                }
                Ok(())
            })
            .unwrap();
        });
        while q.lock().in_flight < q.depth() {
            std::thread::yield_now();
        }
        s.spawn(move || q.run_all(vec![0], |_| Ok(())).unwrap());
        while waiting_reads(q) < 1 {
            std::thread::yield_now();
        }
        Held { gate }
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

    fn wait_for(what: impl Fn() -> bool) {
        let t = Instant::now();
        while !what() {
            assert!(t.elapsed() < Duration::from_secs(20), "timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn hints_wait_for_reads_run_one_at_a_time_and_are_bounded() {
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
            std::thread::sleep(Duration::from_millis(20));
            assert!(
                log.lock().unwrap().is_empty(),
                "a hint ran before the reads"
            );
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

    /// A directory on the file system of the build (`/tmp` may be tmpfs,
    /// which neither evicts nor reads ahead).
    fn scratch() -> tempfile::TempDir {
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        std::fs::create_dir_all(&base).unwrap();
        tempfile::tempdir_in(base).unwrap()
    }

    #[test]
    fn hinted_bytes_in_flight_stay_within_the_limit_and_reads_release_them() {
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
        // Sent steps settle by themselves (page seen, or the assumed time).
        wait_for(|| q.hints_in_flight() == 0);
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
        wait_for(|| q.hints_waiting() == 0);
        assert_eq!(q.hint_stats(), before);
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
