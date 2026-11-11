//! One fair queue for the blocking reads of the whole process.
//!
//! Every read that misses the page cache ([`crate::pread`]) and every
//! readahead hint goes through [`Queue::global`]: a fixed pool of I/O threads
//! started on first use, and one process-wide limit of reads in flight
//! ([`DEPTH`], `TOKEN_HISTORY_READ_DEPTH`). Waiting work is kept per caller
//! (the calling thread: one guest execution in a sandbox) and served round
//! robin between callers, so that one heavy reader cannot starve another,
//! while a caller alone still gets the whole depth.
//!
//! Two classes of work, each fair between callers:
//! - *reads*, which a caller waits for: jobs run by the pool ([`Queue::run_all`])
//!   and *permits*, a slot taken by a caller that reads inline itself
//!   ([`Queue::with_permit`]: a single blocking read, no thread hop);
//! - *hints* ([`Queue::hint`]): fire-and-forget readahead (`posix_fadvise`),
//!   served only when no read waits, at most half the depth at once, and
//!   dropped beyond [`HINTS_PER_CALLER`] waiting per caller.
//!
//! The pool is started lazily, on the first cold read: in the sandbox, after
//! seccomp, whose allow-list lets threads be created (`clone` with
//! `CLONE_THREAD`, see `funrun-sandbox/src/isolation.rs`; `--probe` checks
//! it). If threads cannot be created, reads fall back to the calling thread.
//!
//! `TOKEN_HISTORY_READ_QUEUE=off` turns the queue off: each batch of reads
//! then starts its own threads with its own limit, as before the queue, and
//! hints are not sent.
use std::{
    collections::{HashMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock},
};

/// Reads in flight at most in the process, by default.
pub const DEPTH: usize = 8;
/// Hints kept waiting per caller at most (more are dropped).
pub const HINTS_PER_CALLER: usize = 64;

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
}

impl Ring {
    fn push(&mut self, caller: u64, item: Item) {
        let q = self.waiting.entry(caller).or_default();
        if q.is_empty() {
            self.turn.push_back(caller);
        }
        q.push_back(item);
    }
    fn waiting_of(&self, caller: u64) -> usize {
        self.waiting.get(&caller).map_or(0, VecDeque::len)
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
    hints_in_flight: usize,
    reads: Ring,
    hints: Ring,
    /// Most reads in flight at once so far (tests, measurements).
    peak: usize,
}

pub struct Queue {
    depth: usize,
    hint_depth: usize,
    state: Mutex<State>,
    /// I/O threads wait here for work and a free slot.
    work: Condvar,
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
            let q: &'static Queue = Box::leak(Box::new(Queue::new(configured_depth())));
            (q.start() > 0).then_some(q)
        })
    }

    /// A queue of `depth` slots; no thread until [`Queue::start`].
    pub fn new(depth: usize) -> Queue {
        let depth = depth.max(1);
        Queue {
            depth,
            hint_depth: (depth / 2).max(1),
            state: Mutex::new(State::default()),
            work: Condvar::new(),
        }
    }

    pub fn depth(&self) -> usize {
        self.depth
    }

    /// Starts the I/O threads (one per slot); how many started.
    pub fn start(&'static self) -> usize {
        (0..self.depth)
            .filter(|i| {
                std::thread::Builder::new()
                    .name(format!("read-queue-{i}"))
                    // Jobs are a pread or a hint: no deep stacks.
                    .stack_size(256 << 10)
                    .spawn(move || self.serve())
                    .is_ok()
            })
            .count()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A job never runs under the lock: a poisoned lock is still consistent.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The loop of an I/O thread: the next read (else hint) when a slot is free.
    fn serve(&self) {
        loop {
            let mut s = self.lock();
            let (item, hint) = loop {
                if s.in_flight < self.depth {
                    if let Some(item) = s.reads.pop() {
                        break (item, false);
                    }
                    if s.hints_in_flight < self.hint_depth
                        && let Some(item) = s.hints.pop()
                    {
                        break (item, true);
                    }
                }
                s = self.work.wait(s).unwrap_or_else(|e| e.into_inner());
            };
            s.in_flight += 1;
            s.peak = s.peak.max(s.in_flight);
            if hint {
                s.hints_in_flight += 1;
            }
            drop(s);
            match item {
                // The caller gives the slot back (`release`).
                Item::Permit(g) => {
                    *g.given.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    g.cv.notify_one();
                }
                Item::Job(job) => {
                    // A panic is reported to the waiting caller by the job itself.
                    let _ = catch_unwind(AssertUnwindSafe(job));
                    let mut s = self.lock();
                    s.in_flight -= 1;
                    if hint {
                        s.hints_in_flight -= 1;
                    }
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
    pub fn with_permit<T>(&self, read: impl FnOnce() -> T) -> T {
        let grant = {
            let mut s = self.lock();
            if s.in_flight < self.depth && s.reads.is_empty() {
                s.in_flight += 1;
                s.peak = s.peak.max(s.in_flight);
                None
            } else {
                let g = Arc::new(Grant::default());
                s.reads.push(caller(), Item::Permit(g.clone()));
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
        &self,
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

    /// Queues readahead `hint` for the I/O threads (served when no read
    /// waits); `false` when the caller already has [`HINTS_PER_CALLER`]
    /// waiting (dropped).
    pub fn hint(&self, hint: impl FnOnce() + Send + 'static) -> bool {
        let me = caller();
        let mut s = self.lock();
        if s.hints.waiting_of(me) >= HINTS_PER_CALLER {
            return false;
        }
        s.hints.push(me, Item::Job(Box::new(hint)));
        drop(s);
        self.work.notify_one();
        true
    }

    /// Most reads in flight at once since the queue started.
    pub fn peak(&self) -> usize {
        self.lock().peak
    }

    /// Hints waiting, all callers.
    pub fn hints_waiting(&self) -> usize {
        self.lock().hints.waiting.values().map(VecDeque::len).sum()
    }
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
        assert_eq!(q.start(), depth);
        q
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
        assert_eq!(g.max.load(SeqCst), 8);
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
        assert_eq!(q.lock().in_flight, 0);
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
        assert_eq!(q.lock().in_flight, 0);
    }

    #[test]
    fn hints_wait_for_reads_and_are_bounded_per_caller() {
        let q = queue(2);
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        // Both slots busy with reads; hints and more reads queue meanwhile.
        std::thread::scope(|s| {
            s.spawn(|| {
                q.run_all(vec![0, 1], |_| {
                    let (m, cv) = &*gate;
                    let mut open = m.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                    Ok(())
                })
                .unwrap();
            });
            while q.lock().in_flight < 2 {
                std::thread::yield_now();
            }
            // Each hint notes whether a read was still waiting when it ran.
            let hinted: Arc<Mutex<Vec<bool>>> = Arc::default();
            let mut accepted = 0;
            for _ in 0..HINTS_PER_CALLER + 10 {
                let h = hinted.clone();
                accepted += q.hint(move || {
                    let waiting = !q.lock().reads.is_empty();
                    h.lock().unwrap().push(waiting)
                }) as usize;
            }
            assert_eq!(accepted, HINTS_PER_CALLER);
            s.spawn(|| {
                q.run_all(vec![0, 1, 2], |_| Ok(())).unwrap();
            });
            while waiting_reads(q) < 3 {
                std::thread::yield_now();
            }
            let (m, cv) = &*gate;
            *m.lock().unwrap() = true;
            cv.notify_all();
            let t = Instant::now();
            while hinted.lock().unwrap().len() < HINTS_PER_CALLER {
                assert!(t.elapsed() < Duration::from_secs(10));
                std::thread::sleep(Duration::from_millis(1));
            }
            // Reads waiting went first.
            let h = hinted.lock().unwrap();
            assert_eq!(h.len(), HINTS_PER_CALLER);
            assert!(h.iter().all(|waiting| !waiting));
        });
        assert_eq!(q.hints_waiting(), 0);
    }
}
