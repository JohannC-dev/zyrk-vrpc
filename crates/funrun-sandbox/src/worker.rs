//! One worker thread = one V8 isolate. Each execution gets a fresh context
//! (and its own microtask queue) that is dropped when it ends; only compiled
//! code is kept between executions. Near the memory cap an isolate that
//! retains much is replaced after its execution (`crate::headroom`), its
//! bootstrap and bundle compiled at once from the bundle's code cache.
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::ffi::c_void;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use funrun_proto::columns::{HistoryReader, ReadRequest};
use funrun_proto::ipc::{
    CallId, ExecId, Failure, FailureKind, FromSandbox, Manifest, OpError, Outcome, RunRequest,
    SDK_VERSION, Usage,
};
use funrun_proto::limits::ExecLimits;
use serde_json::Value;

use crate::codes;
use crate::engine::{BufferBudget, buffer_allocator};
use crate::frame::Outbox;
use crate::headroom::{Headroom, SandboxStats, Slot, TrimBackoff, process_rss};
use crate::natives;
use crate::tiering::{AdaptiveSafe, Ended, ExecBounds, Sample, TierMode};
use crate::watchdog::{
    Limits, ReadClock, Running, Squeeze, StopReason, Watchdog, clock_ns, current_thread_clock,
};

/// `ctx.invoke` nesting, as in v1.
pub const MAX_INVOKE_DEPTH: u32 = 32;
/// Compiled bundles kept per isolate.
const MAX_SCRIPTS: usize = 64;
/// Safe copies of bundles kept per isolate (`crate::tiering`), apart: they
/// never push out a Normal one.
const MAX_SAFE_SCRIPTS: usize = 16;
/// Validation of a bundle at `Load` (top-level code only), as v1.
pub const LOAD_CPU_MS: u64 = 1_500;
/// Largest JSON program declaration (`describe()`) accepted at `Load`, as
/// large as a whole bundle: far below `MAX_FRAME_BYTES`, so `Loaded` is
/// always sent.
pub const MAX_MANIFEST_BYTES: usize = 1024 * 1024;
const BOOTSTRAP: &str = include_str!("bootstrap.js");

/// Code caches kept by this process at most, all bundles together (a
/// bundle is at most 1 MiB, its code cache about as large): over it a
/// bundle is compiled without one.
pub const CODE_CACHE_MAX_BYTES: usize = 64 << 20;
static CODE_CACHE_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Bytes of code cache this process keeps now.
pub fn code_cache_bytes() -> usize {
    CODE_CACHE_BYTES.load(Ordering::Relaxed)
}

/// A bundle sent with `Load`, shared by every worker.
pub struct Bundle {
    pub hash: String,
    pub code: String,
    /// V8 code cache of the bundle, produced by a plain isolate (no
    /// snapshot here, so every isolate of the process accepts it): at
    /// `Load` first, then once more from an isolate that ran executions
    /// ([`Self::refreshed`]), which also holds the functions compiled
    /// lazily by them. New isolates compile the bundle from it.
    cache: Mutex<Option<Arc<[u8]>>>,
    /// The cache was produced after executions.
    refreshed: AtomicBool,
}

impl Bundle {
    pub fn new(hash: String, code: String) -> Self {
        Self {
            hash,
            code,
            cache: Mutex::new(None),
            refreshed: AtomicBool::new(false),
        }
    }

    pub fn cache(&self) -> Option<Arc<[u8]>> {
        self.cache.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn has_cache(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// Replaces the cache; `false` (the old one kept) over
    /// [`CODE_CACHE_MAX_BYTES`].
    fn store_cache(&self, bytes: &[u8]) -> bool {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let old = cache.as_ref().map_or(0, |c| c.len());
        let mut total = CODE_CACHE_BYTES.load(Ordering::Relaxed);
        loop {
            let next = total - old + bytes.len();
            if next > CODE_CACHE_MAX_BYTES {
                return false;
            }
            match CODE_CACHE_BYTES.compare_exchange_weak(
                total,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => total = now,
            }
        }
        *cache = Some(Arc::from(bytes));
        true
    }

    /// V8 rejected the cache: dropped, a later one replaces it.
    fn drop_cache(&self) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(old) = cache.take() {
            CODE_CACHE_BYTES.fetch_sub(old.len(), Ordering::Relaxed);
        }
        self.refreshed.store(false, Ordering::Relaxed);
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        if let Some(old) = self.cache.get_mut().ok().and_then(|c| c.take()) {
            CODE_CACHE_BYTES.fetch_sub(old.len(), Ordering::Relaxed);
        }
    }
}

pub enum WorkerMsg {
    Run(Box<RunRequest>, Arc<Bundle>),
    Load(Arc<Bundle>, ExecLimits),
    OpResult {
        exec: ExecId,
        call: CallId,
        result: Result<Value, OpError>,
    },
    /// Re-check the stop reason (watchdog, cancel, shutdown).
    Wake,
    Stop,
}

/// What a worker tells the dispatcher.
pub enum WorkerEvent {
    Finished {
        worker: usize,
    },
    Loaded {
        hash: String,
        result: Result<Manifest, Failure>,
    },
}

pub struct Shared {
    pub reader: Arc<dyn HistoryReader>,
    pub out: Arc<Outbox>,
    pub watchdog: Arc<Watchdog>,
    pub events: Sender<crate::server::Event>,
    /// [`crate::SandboxConfig::batch_reads`].
    pub batch_reads: bool,
    /// One slot per worker (`crate::headroom`).
    pub headroom: Arc<Headroom>,
    /// [`crate::SandboxConfig::code_cache`].
    pub code_cache: bool,
    /// [`crate::SandboxConfig::tiering`]: Normal or Safe per execution.
    pub tiering: Arc<AdaptiveSafe>,
}

/// Runs a worker until `Stop` or until its channel closes.
pub fn worker_loop(
    index: usize,
    shared: Arc<Shared>,
    rx: Receiver<WorkerMsg>,
    tx: Sender<WorkerMsg>,
) {
    let slot = shared.headroom.slot(index).expect("one slot per worker");
    // The clock of squeezes is this thread's.
    slot.upkeep();
    let mut engine: Option<Engine> = None;
    let mut backoff = TrimBackoff::default();
    while let Ok(message) = rx.recv() {
        match message {
            WorkerMsg::Run(request, bundle) => {
                let exec = request.execution.id.clone();
                let (outcome, usage, after) =
                    run_execution(&mut engine, &shared, &slot, &rx, &tx, &request, &bundle);
                shared.out.send(&FromSandbox::Done {
                    exec,
                    outcome,
                    usage,
                });
                // After the reply and outside the execution's usage; before
                // `Finished`, so the dispatcher hands queued work to another
                // idle worker meanwhile, and the next execution on this one
                // finds its isolate ready (a recycle included).
                after_run(&mut engine, &shared, &slot, &mut backoff, after, &bundle);
                let _ = shared
                    .events
                    .send(crate::server::Event::Worker(WorkerEvent::Finished {
                        worker: index,
                    }));
                // After `Finished` (a copy compiles in about a millisecond):
                // the next execution waits for it here, on this isolate,
                // rather than going to another one (whose heap would add to
                // the account's memory). Unbilled: its clock starts later.
                if let Some(e) = engine.as_mut() {
                    e.sync_safe_copy(&bundle, &shared.tiering);
                }
            }
            WorkerMsg::Load(bundle, limits) => {
                let result = load_bundle(&mut engine, &shared, &slot, &tx, &bundle, &limits);
                let _ = shared
                    .events
                    .send(crate::server::Event::Worker(WorkerEvent::Loaded {
                        hash: bundle.hash.clone(),
                        result,
                    }));
            }
            // A squeeze of an idle isolate: a full cleanup.
            WorkerMsg::Wake => {
                if slot.take_squeeze() {
                    if let Some(engine) = engine.as_mut() {
                        engine.clean();
                    }
                    slot.squeeze_done();
                }
            }
            WorkerMsg::Stop => break,
            WorkerMsg::OpResult { .. } => {}
        }
    }
}

/// What the isolate needs once its execution has replied.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum After {
    /// A cleanup if the process is over the trim threshold.
    Keep,
    /// Shed by the headroom: cleaned up at once, then reused.
    Clean,
    /// Reached its heap limit: cleaned up (a dropped isolate keeps its
    /// pages), then dropped.
    Drop,
}

fn after_run(
    engine: &mut Option<Engine>,
    shared: &Shared,
    slot: &Arc<Slot>,
    backoff: &mut TrimBackoff,
    after: After,
    bundle: &Bundle,
) {
    let asked = slot.take_squeeze();
    let mut recycle = false;
    if let Some(e) = engine.as_mut() {
        match after {
            After::Drop => {
                e.clean();
                *engine = None;
                slot.reset(0, 0);
            }
            After::Clean => e.clean(),
            After::Keep => {
                let retained = e.used_bytes();
                if shared.headroom.should_recycle(retained, &mut e.runs_above) {
                    recycle = true;
                } else if asked {
                    e.clean();
                } else if backoff.ready()
                    && let Some(before) = shared.headroom.should_trim(slot)
                {
                    e.clean();
                    shared.headroom.stats.trims.fetch_add(1, Ordering::Relaxed);
                    let freed = process_rss().map_or(0, |after| before.saturating_sub(after));
                    backoff.record(freed);
                }
            }
        }
    }
    if recycle {
        recycle_engine(engine, shared, slot, bundle);
    }
    if asked {
        slot.squeeze_done();
    }
    // The memory of a shed execution is back: the headroom may choose again.
    slot.take_shed();
}

/// Replaces the isolate of this worker by a new one, ready for the next
/// execution: the bundle's code cache refreshed from the old isolate (once
/// per bundle), the old one dropped (its pages given back to the OS first
/// above the trim threshold; otherwise V8 hands them to the next isolate),
/// the new one with its bootstrap and the bundle compiled. Runs after the
/// result, before the worker is free again: unbilled, and an execution
/// queued meanwhile goes to another free worker or waits for it.
fn recycle_engine(engine: &mut Option<Engine>, shared: &Shared, slot: &Arc<Slot>, bundle: &Bundle) {
    let Some(mut old) = engine.take() else { return };
    let started = Instant::now();
    let clock = current_thread_clock();
    let cpu0 = clock_ns(clock);
    let stats = &shared.headroom.stats;
    if shared.code_cache {
        old.refresh_cache(bundle, stats);
    }
    if shared.headroom.above_trim() {
        old.isolate.low_memory_notification();
    }
    let heap_bytes = old.heap_bytes;
    drop(old);
    let mut fresh = Engine::new(heap_bytes, slot, shared);
    let mut modes = Vec::new();
    if !shared.tiering.enabled() || shared.tiering.uses_normal(&bundle.hash) {
        modes.push(TierMode::Normal);
    }
    if shared.tiering.uses_safe(&bundle.hash) {
        modes.push(TierMode::Safe);
    }
    fresh.prewarm_modes(bundle, &modes);
    *engine = Some(fresh);
    stats.recycles.fetch_add(1, Ordering::Relaxed);
    stats
        .recycle_cpu_ns
        .fetch_add(clock_ns(clock).saturating_sub(cpu0), Ordering::Relaxed);
    stats
        .recycle_wall_ns
        .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
}

/// Shared with the heap callbacks of one isolate.
struct HeapGuard {
    /// Set by the near-heap-limit callback.
    hit: AtomicBool,
    isolate: v8::IsolateHandle,
    /// Largest heap still in use after a GC since the last reset: the live
    /// size of the running execution (garbage of earlier contexts is gone).
    live_peak: AtomicU64,
    /// The worker's slot: [`Slot::held`] and [`Slot::churn`] follow the heap.
    slot: Arc<Slot>,
    budget: Arc<BufferBudget>,
    /// `total_allocated_bytes` at the last cleanup or squeeze.
    allocated_mark: AtomicU64,
}

impl HeapGuard {
    /// Records the heap in the slot (high-water and churn).
    fn observe(&self, stats: &v8::HeapStatistics) {
        self.slot
            .heap_now
            .store(stats.total_heap_size() as u64, Ordering::Relaxed);
        self.slot.held.fetch_max(
            (stats.total_heap_size() + self.budget.used()) as u64,
            Ordering::Relaxed,
        );
        let churn = stats
            .total_allocated_bytes()
            .saturating_sub(self.allocated_mark.load(Ordering::Relaxed));
        self.slot.churn.store(churn, Ordering::Relaxed);
    }

    /// After a cleanup or squeeze: what is left is the new base.
    fn reset(&self, isolate: &mut v8::Isolate) -> u64 {
        let stats = isolate.get_heap_statistics();
        let heap = stats.total_heap_size() as u64;
        let committed = heap + self.budget.used() as u64;
        self.allocated_mark
            .store(stats.total_allocated_bytes(), Ordering::Relaxed);
        self.slot.reset(committed, heap);
        committed
    }
}

/// A squeeze taken by the isolate thread during an execution: a critical
/// memory-pressure GC (cheaper than a full cleanup with live data, and it
/// gives back the freed pages too). Its CPU time is the worker's upkeep,
/// not the execution's; its wall time extends the execution's deadline.
/// The headroom sees it over once the counters are reset.
fn squeeze(isolate: &mut v8::Isolate, guard: &HeapGuard) {
    let started = Instant::now();
    guard
        .slot
        .upkeep()
        .measure(|| isolate.memory_pressure_notification(v8::MemoryPressureLevel::Critical));
    guard.reset(isolate);
    guard.slot.add_squeeze_wall(started.elapsed());
    guard.slot.squeeze_done();
}

/// Interrupt asked by the headroom while JavaScript runs.
unsafe extern "C" fn squeeze_interrupt(mut isolate: v8::UnsafeRawIsolatePtr, data: *mut c_void) {
    // SAFETY: called by V8 on the isolate thread with this isolate; `data`
    // is the `HeapGuard` that outlives the isolate (pending interrupts are
    // dropped with it).
    let (isolate, guard) = unsafe {
        (
            v8::Isolate::ref_from_raw_isolate_ptr_mut(&mut isolate),
            &*(data as *const HeapGuard),
        )
    };
    if guard.slot.take_squeeze() {
        squeeze(isolate, guard);
    }
}

unsafe extern "C" fn after_gc(
    mut isolate: v8::UnsafeRawIsolatePtr,
    _type: v8::GCType,
    _flags: v8::GCCallbackFlags,
    data: *mut c_void,
) {
    // SAFETY: called by V8 on the isolate thread with this isolate; `data`
    // is the `HeapGuard` that outlives the isolate.
    let (isolate, guard) = unsafe {
        (
            v8::Isolate::ref_from_raw_isolate_ptr_mut(&mut isolate),
            &*(data as *const HeapGuard),
        )
    };
    let stats = isolate.get_heap_statistics();
    guard
        .live_peak
        .fetch_max(stats.used_heap_size() as u64, Ordering::Relaxed);
    guard.observe(&stats);
}

unsafe extern "C" fn near_heap_limit(data: *mut c_void, current: usize, initial: usize) -> usize {
    // SAFETY: `data` is the `HeapGuard` boxed in `Engine`, which outlives the isolate.
    let guard = unsafe { &*(data as *const HeapGuard) };
    guard.hit.store(true, Ordering::SeqCst);
    guard.isolate.terminate_execution();
    // Room to unwind to the next interrupt check (the isolate is dropped
    // afterwards), at most twice the limit: past that V8 aborts the process
    // and the orchestrator sees it end.
    (current + current / 2)
        .min(initial.saturating_mul(2))
        .max(current)
}

/// Compiled bundles of an isolate, by hash and mode: Safe executions
/// (`crate::tiering`) run their own copy of the bundle (its own functions,
/// type feedback and tiering decisions), so that Normal executions of the
/// same isolate never change how a Safe one runs, nor the reverse.
type Scripts = ScriptCache<v8::Global<v8::UnboundScript>>;

/// Compiled bundles by hash and mode, bounded per mode: over
/// [`MAX_SCRIPTS`] Normal ones everything is dropped (as before Safe
/// copies existed), over [`MAX_SAFE_SCRIPTS`] Safe copies the least
/// recently used one.
struct ScriptCache<T> {
    map: HashMap<(String, TierMode), T>,
    /// Hashes of the Safe copies, least recently used first.
    safe_order: VecDeque<String>,
}

impl<T> ScriptCache<T> {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            safe_order: VecDeque::new(),
        }
    }

    /// A Safe copy used now.
    fn touch(&mut self, hash: &str, mode: TierMode) {
        if mode == TierMode::Safe
            && let Some(i) = self.safe_order.iter().position(|h| h == hash)
            && let Some(h) = self.safe_order.remove(i)
        {
            self.safe_order.push_back(h);
        }
    }

    fn full(&self, mode: TierMode) -> bool {
        self.count(mode)
            >= match mode {
                TierMode::Normal => MAX_SCRIPTS,
                TierMode::Safe => MAX_SAFE_SCRIPTS,
            }
    }

    fn get(&self, hash: &str, mode: TierMode) -> Option<&T> {
        self.map.get(&(hash.to_string(), mode))
    }

    fn contains(&self, hash: &str, mode: TierMode) -> bool {
        self.get(hash, mode).is_some()
    }

    fn count(&self, mode: TierMode) -> usize {
        self.map.keys().filter(|k| k.1 == mode).count()
    }

    fn insert(&mut self, hash: String, mode: TierMode, value: T) {
        if !self.contains(&hash, mode) && self.full(mode) {
            match mode {
                TierMode::Normal => {
                    self.map.clear();
                    self.safe_order.clear();
                }
                TierMode::Safe => {
                    if let Some(oldest) = self.safe_order.pop_front() {
                        self.map.remove(&(oldest, TierMode::Safe));
                    }
                }
            }
        }
        if mode == TierMode::Safe {
            self.safe_order.retain(|h| *h != hash);
            self.safe_order.push_back(hash.clone());
        }
        self.map.insert((hash, mode), value);
    }

    fn remove(&mut self, hash: &str, mode: TierMode) -> bool {
        if mode == TierMode::Safe {
            self.safe_order.retain(|h| h != hash);
        }
        self.map.remove(&(hash.to_string(), mode)).is_some()
    }
}

/// Field order matters: handles are dropped before the isolate, the isolate
/// before the guard its callback points to.
struct Engine {
    scripts: Scripts,
    bootstrap: Option<v8::Global<v8::UnboundScript>>,
    isolate: v8::OwnedIsolate,
    guard: Box<HeapGuard>,
    budget: Arc<BufferBudget>,
    heap_bytes: u64,
    /// Executions that ended with the process above the recycle threshold.
    runs_above: u32,
    /// Compile bundles from their code cache.
    code_cache: bool,
    stats: Arc<SandboxStats>,
    /// Priority the isolate has now (`crate::tiering`); a new isolate is
    /// Normal (V8's default).
    mode: TierMode,
    /// The current execution compiled the bundle (no learning sample).
    compiled: bool,
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.guard.slot.set_budget(None);
    }
}

impl Engine {
    fn new(heap_bytes: u64, slot: &Arc<Slot>, shared: &Shared) -> Self {
        let (allocator, budget) = buffer_allocator(heap_bytes as usize);
        let params = v8::CreateParams::default()
            .heap_limits(0, heap_bytes as usize)
            .array_buffer_allocator(allocator);
        let mut isolate = v8::Isolate::new(params);
        isolate.set_microtasks_policy(v8::MicrotasksPolicy::Explicit);
        isolate.set_allow_atomics_wait(false);
        isolate.set_allow_wasm_code_generation_callback(crate::engine::deny_wasm);
        let guard = Box::new(HeapGuard {
            hit: AtomicBool::new(false),
            isolate: isolate.thread_safe_handle(),
            live_peak: AtomicU64::new(0),
            slot: slot.clone(),
            budget: budget.clone(),
            allocated_mark: AtomicU64::new(0),
        });
        let data = &*guard as *const HeapGuard as *mut c_void;
        isolate.add_near_heap_limit_callback(near_heap_limit, data);
        isolate.add_gc_epilogue_callback(after_gc, data, v8::GCType::kGCTypeAll);
        slot.set_budget(Some(budget.clone()));
        let mut engine = Self {
            scripts: ScriptCache::new(),
            bootstrap: None,
            isolate,
            guard,
            budget,
            heap_bytes,
            runs_above: 0,
            code_cache: shared.code_cache,
            stats: shared.headroom.stats.clone(),
            mode: TierMode::Normal,
            compiled: false,
        };
        engine.guard.reset(&mut engine.isolate);
        engine
    }

    /// The isolate to use for this heap limit (the limit is fixed at creation).
    fn ready<'e>(
        engine: &'e mut Option<Engine>,
        heap_bytes: u64,
        slot: &Arc<Slot>,
        shared: &Shared,
    ) -> &'e mut Engine {
        if engine.as_ref().is_none_or(|e| e.heap_bytes != heap_bytes) {
            *engine = None;
            *engine = Some(Engine::new(heap_bytes, slot, shared));
        }
        engine.as_mut().unwrap()
    }

    /// A new isolate, before its first execution: the bootstrap and
    /// `bundle` compiled (the bundle from its code cache) in a scratch
    /// context, so the next execution starts as on a kept isolate; its
    /// Safe copy too with `safe`.
    fn prewarm(&mut self, bundle: &Bundle, safe: bool) {
        let modes: &[TierMode] = if safe {
            &[TierMode::Normal, TierMode::Safe]
        } else {
            &[TierMode::Normal]
        };
        self.prewarm_modes(bundle, modes);
    }

    /// [`Self::prewarm`] of the copies `modes`.
    fn prewarm_modes(&mut self, bundle: &Bundle, modes: &[TierMode]) {
        let Engine {
            scripts,
            bootstrap,
            isolate,
            code_cache,
            stats,
            ..
        } = self;
        v8::scope!(let scope, isolate);
        let context = v8::Context::new(scope, Default::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        if bootstrap.is_none()
            && let Some(script) = compile(scope, BOOTSTRAP, "funrun:bootstrap", None)
        {
            *bootstrap = Some(v8::Global::new(scope, script));
        }
        for &mode in modes {
            if !scripts.contains(&bundle.hash, mode) {
                compile_bundle(scope, scripts, bundle, *code_cache, stats, mode);
            }
        }
    }

    /// After an execution of `bundle` (unbilled): its Safe copy compiled
    /// when a key of the bundle runs Safe, dropped when none does; its
    /// Normal copy dropped while every key runs Safe, compiled again when
    /// one needs it.
    fn sync_safe_copy(&mut self, bundle: &Bundle, tiering: &AdaptiveSafe) {
        if !tiering.enabled() {
            return;
        }
        let normal = tiering.uses_normal(&bundle.hash);
        let has_normal = self.scripts.contains(&bundle.hash, TierMode::Normal);
        if normal && !has_normal {
            self.prewarm_modes(bundle, &[TierMode::Normal]);
        } else if !normal && has_normal {
            self.scripts.remove(&bundle.hash, TierMode::Normal);
        }
        let wanted = tiering.uses_safe(&bundle.hash);
        let compiled = self.scripts.contains(&bundle.hash, TierMode::Safe);
        // A full Safe cache gives room only to a bundle decided Safe (not to
        // one still learning: it would push out a copy in use).
        if wanted
            && !compiled
            && (!self.scripts.full(TierMode::Safe) || tiering.decided_safe(&bundle.hash))
        {
            self.prewarm(bundle, true);
            tiering
                .stats
                .safe_copies_compiled
                .fetch_add(1, Ordering::Relaxed);
        } else if !wanted && compiled {
            self.scripts.remove(&bundle.hash, TierMode::Safe);
        }
    }

    /// Before this isolate is dropped: a code cache of `bundle` produced
    /// from it, once per bundle. It holds the functions the executions
    /// compiled lazily too (the cache of `Load` only has what `describe`
    /// ran), so the next isolates compile less.
    fn refresh_cache(&mut self, bundle: &Bundle, stats: &SandboxStats) {
        if bundle.refreshed.load(Ordering::Relaxed) {
            return;
        }
        let Some(global) = self.scripts.get(&bundle.hash, TierMode::Normal) else {
            return;
        };
        v8::scope!(let scope, &mut self.isolate);
        let script = v8::Local::new(scope, global);
        if let Some(cache) = script.create_code_cache()
            && bundle.store_cache(&cache)
        {
            bundle.refreshed.store(true, Ordering::Relaxed);
            stats.cache_refreshed.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Between executions: a full GC that gives the freed pages back to the
    /// OS (no context is alive: only compiled code survives).
    fn clean(&mut self) {
        self.isolate.low_memory_notification();
        self.guard.reset(&mut self.isolate);
    }

    /// Gives the isolate `mode` before an execution (no call when it has it
    /// already: with adaptive Safe off, never).
    fn set_mode(&mut self, mode: TierMode, tiering: &AdaptiveSafe) {
        if tiering.enabled() && self.mode != mode {
            crate::tiering::set_priority(&mut self.isolate, mode);
            self.mode = mode;
            tiering
                .stats
                .set_priority_calls
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Heap in use plus array buffers, garbage included.
    fn used_bytes(&mut self) -> u64 {
        let stats = self.isolate.get_heap_statistics();
        (stats.used_heap_size() + self.budget.used()) as u64
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Load,
    Run,
}

pub struct PendingOp {
    pub resolver: v8::Global<v8::PromiseResolver>,
    /// `HostOp::ComputeAllowance` (`N.computeAsk`): its answer sets the
    /// execution's `ctx.compute` budget, then settles the promise.
    pub allowance: bool,
}

/// Per-execution state reachable from native callbacks (isolate slot).
pub struct ExecState {
    pub mode: Mode,
    pub exec: ExecId,
    pub limits: ExecLimits,
    pub reader: Arc<dyn HistoryReader>,
    pub out: Arc<Outbox>,
    pub next_call: CallId,
    pub pending: HashMap<CallId, PendingOp>,
    pub host_ops: u64,
    pub read_bytes: u64,
    pub read_calls: u64,
    pub read_over: bool,
    /// CPU and wall time spent inside `HistoryReader` calls (shared with
    /// the watchdog): the CPU counts in `read_ms`, not in `cpu_ms`; the wall
    /// time is given back to `wall_ms` (up to `read_wait_ms`).
    pub reads: Arc<ReadClock>,
    /// Array buffer budget of the isolate: natives charge the buffers they
    /// hand to the guest (history columns, `TextEncoder`) to it.
    pub budget: Arc<BufferBudget>,
    /// [`crate::SandboxConfig::batch_reads`]: the bootstrap batches reads.
    pub batch_reads: bool,
    /// Reads of the batch being handed to the reader (`N.hint`), bounded.
    pub hints: Vec<ReadRequest>,
    /// `ctx.compute`: server CPU (every thread) and trades of its calls so
    /// far, against `ExecLimits::compute_ms` and `compute_trades`.
    pub compute_ns: u64,
    pub compute_trades: u64,
    pub compute_calls: u64,
    /// The orchestrator granted this execution its `ctx.compute` time
    /// (`limits.compute_ms` is then the grant, at most the execution's cap).
    pub compute_granted: bool,
    /// The orchestrator's last refusal, kept until its `retryAfterMs`: the
    /// calls in between are refused here, without asking again.
    pub compute_refused: Option<(Instant, funrun_proto::ipc::ComputeRefused)>,
    /// `HostOp::ComputeAllowance` sent.
    pub compute_asks: u64,
    /// The orchestrator refused an ask in this execution: asks from then on
    /// count as context operations (`host_ops`), so refused asks stay
    /// bounded; asks sent together before any answer do not.
    pub compute_was_refused: bool,
    /// Results written to storage, streamed by the bootstrap (`N.computeChunk`).
    pub outputs: HashMap<u32, crate::natives::Output>,
    pub next_output: u32,
    /// The execution as the watchdog sees it: a compute call stops when it
    /// is stopped (cancelled, out of time, shutdown).
    pub running: Option<Arc<Running>>,
}

pub type ExecSlot = Rc<RefCell<ExecState>>;

fn run_execution(
    engine: &mut Option<Engine>,
    shared: &Shared,
    slot: &Arc<Slot>,
    rx: &Receiver<WorkerMsg>,
    tx: &Sender<WorkerMsg>,
    request: &RunRequest,
    bundle: &Bundle,
) -> (Outcome, Usage, After) {
    let started = Instant::now();
    let clock = current_thread_clock();
    let cpu0 = clock_ns(clock);
    let limits = &request.limits;
    let usage = |state: Option<&ExecState>, peak: u64, output_bytes: u64, upkeep_ns: u64| {
        let read_ns = state.map_or(0, |s| s.reads.ns());
        let cpu_ns = clock_ns(clock)
            .saturating_sub(cpu0)
            .saturating_sub(read_ns)
            .saturating_sub(upkeep_ns);
        Usage {
            cpu_ms: cpu_ns as f64 / 1e6,
            read_ms: read_ns as f64 / 1e6,
            wall_ms: started.elapsed().as_secs_f64() * 1e3,
            read_bytes: state.map_or(0, |s| s.read_bytes),
            read_calls: state.map_or(0, |s| s.read_calls),
            host_ops: state.map_or(0, |s| s.host_ops),
            peak_heap_bytes: peak,
            output_bytes,
            compute_ms: state.map_or(0.0, |s| s.compute_ns as f64 / 1e6),
            compute_calls: state.map_or(0, |s| s.compute_calls),
            compute_trades: state.map_or(0, |s| s.compute_trades),
        }
    };
    let args_text = match serde_json::to_string(&request.args) {
        Ok(text) => text,
        Err(e) => {
            return (
                Outcome::Failed(codes::user(codes::INVALID_ARGUMENT, e.to_string())),
                usage(None, 0, 0, 0),
                After::Keep,
            );
        }
    };
    if args_text.len() as u64 > limits.input_bytes {
        let failure = codes::limit(
            codes::INPUT_LIMIT,
            format!("Arguments are larger than {} bytes", limits.input_bytes),
        );
        return (Outcome::Failed(failure), usage(None, 0, 0, 0), After::Keep);
    }
    let execution_text = serde_json::json!({
        "id": request.execution.id,
        "workflow": request.execution.workflow,
        "program": request.execution.program,
        "version": request.execution.version,
        "attempt": request.execution.attempt,
    })
    .to_string();

    let engine_ref = Engine::ready(engine, limits.heap_bytes, slot, shared);
    // Normal or Safe (`crate::tiering`): no cleanup either way, both run the
    // same compiled code.
    let ticket = shared.tiering.begin(
        &bundle.hash,
        &request.function,
        ExecBounds {
            input_bytes: args_text.len() as u64,
            cpu_ms: limits.cpu_ms,
            wall_ms: limits.wall_ms,
            max_duration_ms: limits.wall_ms.saturating_add(limits.read_wait_ms),
            safe_ready: engine_ref.scripts.contains(&bundle.hash, TierMode::Safe),
            normal_ready: engine_ref.scripts.contains(&bundle.hash, TierMode::Normal),
        },
    );
    engine_ref.set_mode(ticket.mode, &shared.tiering);
    engine_ref.compiled = false;
    let reads = Arc::new(ReadClock::with_call_wall_cap(limits.read_call_wait_ms));
    let state: ExecSlot = Rc::new(RefCell::new(ExecState {
        mode: Mode::Run,
        exec: request.execution.id.clone(),
        limits: limits.clone(),
        reader: shared.reader.clone(),
        out: shared.out.clone(),
        next_call: 0,
        pending: HashMap::new(),
        host_ops: 0,
        read_bytes: 0,
        read_calls: 0,
        read_over: false,
        reads: reads.clone(),
        budget: engine_ref.budget.clone(),
        batch_reads: shared.batch_reads,
        hints: Vec::new(),
        compute_ns: 0,
        compute_trades: 0,
        compute_calls: 0,
        compute_granted: false,
        compute_refused: None,
        compute_asks: 0,
        compute_was_refused: false,
        outputs: HashMap::new(),
        next_output: 0,
        running: None,
    }));
    let running = Arc::new(
        Running::new(
            request.execution.id.clone(),
            Limits {
                cpu_ms: limits.cpu_ms,
                read_ms: limits.read_ms,
                wall_ms: limits.wall_ms,
                read_wait_ms: limits.read_wait_ms,
            },
            reads,
            engine_ref.isolate.thread_safe_handle(),
            tx.clone(),
        )
        .with_attempt(request.execution.attempt)
        .with_squeeze(Squeeze {
            slot: slot.clone(),
            callback: squeeze_interrupt,
            data: &*engine_ref.guard as *const HeapGuard as usize,
        }),
    );
    shared.watchdog.register(running.clone());
    state.borrow_mut().running = Some(running.clone());
    engine_ref.isolate.set_slot(state.clone());

    // Peak = the larger of the live heap after each GC and the growth since
    // the start (when no GC ran): garbage of earlier contexts is not counted.
    let baseline = engine_ref.used_bytes();
    engine_ref.guard.live_peak.store(0, Ordering::Relaxed);
    let mut peak = baseline;
    let result = run_in_context(
        engine_ref,
        bundle,
        Call::Start {
            function: &request.function,
            args: &args_text,
            execution: &execution_text,
        },
        &state,
        &running,
        rx,
        &mut peak,
    );

    shared.watchdog.unregister(&running);
    engine_ref.isolate.cancel_terminate_execution();
    engine_ref.isolate.remove_slot::<ExecSlot>();
    peak = peak
        .max(engine_ref.used_bytes())
        .saturating_sub(baseline)
        .max(engine_ref.guard.live_peak.load(Ordering::Relaxed) + engine_ref.budget.used() as u64);
    let memory_hit = engine_ref.guard.hit.load(Ordering::SeqCst);
    // Every handle of the execution is released before a possible isolate drop.
    let unawaited = {
        let mut s = state.borrow_mut();
        let n = s.pending.len();
        s.pending.clear();
        n
    };
    let after = if memory_hit {
        // An isolate that reached its heap limit is not reused.
        After::Drop
    } else if running.reason() == Some(StopReason::SandboxMemory) {
        // Even when it finished first: its memory is what the process needs.
        After::Clean
    } else {
        After::Keep
    };

    let output_bytes = result.as_ref().map_or(0, |text| text.len() as u64);
    let outcome = match result {
        Err(failure) => Outcome::Failed(failure),
        Ok(_) if memory_hit => Outcome::Failed(memory_failure(limits)),
        Ok(text) => {
            if unawaited > 0 {
                Outcome::Failed(codes::user(
                    codes::UNAWAITED_OPERATION,
                    "Unawaited context operations: await every ctx call before returning",
                ))
            } else if text.len() as u64 > limits.output_bytes {
                Outcome::Failed(codes::limit(
                    codes::OUTPUT_LIMIT,
                    format!("The result is larger than {} bytes", limits.output_bytes),
                ))
            } else {
                match serde_json::from_str::<Value>(&text) {
                    Ok(value) => Outcome::Ok(value),
                    Err(e) => Outcome::Failed(codes::user(codes::INVALID_RESULT, e.to_string())),
                }
            }
        }
    };
    let outcome = match outcome {
        Outcome::Failed(f) if memory_hit && f.kind != FailureKind::Limit => {
            Outcome::Failed(memory_failure(limits))
        }
        other => other,
    };
    let mut usage = usage(
        Some(&state.borrow()),
        peak,
        output_bytes,
        running.upkeep_ns(),
    );
    // A Safe probe is billed at most what its same-size Normal run cost.
    let ended = ended(&outcome);
    usage.cpu_ms = shared.tiering.record(
        &bundle.hash,
        &request.function,
        ticket,
        ended,
        Sample {
            cpu_ms: usage.cpu_ms,
            wall_ms: usage.wall_ms,
            read_bytes: usage.read_bytes,
            input_bytes: args_text.len() as u64,
            compiled: engine_ref.compiled,
        },
    );
    // Out of CPU, wall time or stack in Safe where Normal might have
    // passed: the key is Normal for good now (`crate::tiering`); the attempt
    // is billed nothing and does not count (funrun runs it again at once,
    // in Normal: `funrun::error::kinds::SAFE_MODE_LIMIT`).
    let outcome = match outcome {
        Outcome::Failed(f)
            if ticket.mode == TierMode::Safe
                && f.kind == FailureKind::Limit
                && [codes::CPU_LIMIT, codes::WALL_LIMIT, codes::STACK_LIMIT]
                    .contains(&f.code.as_str()) =>
        {
            usage.cpu_ms = 0.0;
            Outcome::Failed(codes::infrastructure(
                codes::SAFE_MODE_LIMIT,
                format!(
                    "{} in V8's efficiency mode; retried in normal mode",
                    f.message
                ),
            ))
        }
        other => other,
    };
    (outcome, usage, after)
}

/// For the learning: limits the mode can change (time, memory, stack).
fn ended(outcome: &Outcome) -> Ended {
    match outcome {
        Outcome::Ok(_) => Ended::Ok,
        Outcome::Failed(f)
            if f.kind == FailureKind::Limit
                && [
                    codes::CPU_LIMIT,
                    codes::WALL_LIMIT,
                    codes::MEMORY_LIMIT,
                    codes::STACK_LIMIT,
                ]
                .contains(&f.code.as_str()) =>
        {
            Ended::Limit
        }
        Outcome::Failed(_) => Ended::Failed,
    }
}

pub fn read_time_failure(limits: &ExecLimits) -> Failure {
    codes::limit(
        codes::READ_TIME_LIMIT,
        format!("History read time limit of {} ms exceeded", limits.read_ms),
    )
}

fn memory_failure(limits: &ExecLimits) -> Failure {
    codes::limit(
        codes::MEMORY_LIMIT,
        format!(
            "The JavaScript heap reached its limit of {} MiB",
            limits.heap_bytes >> 20
        ),
    )
}

/// Compiles and evaluates the bundle in a scratch context, checks that it
/// defines a program, and records the code cache for the workers.
fn load_bundle(
    engine: &mut Option<Engine>,
    shared: &Shared,
    slot: &Arc<Slot>,
    tx: &Sender<WorkerMsg>,
    bundle: &Bundle,
    limits: &ExecLimits,
) -> Result<Manifest, Failure> {
    let engine_ref = Engine::ready(engine, limits.heap_bytes, slot, shared);
    // Bundles are validated as today.
    engine_ref.set_mode(TierMode::Normal, &shared.tiering);
    let reads = Arc::new(ReadClock::with_call_wall_cap(limits.read_call_wait_ms));
    let state: ExecSlot = Rc::new(RefCell::new(ExecState {
        mode: Mode::Load,
        exec: String::new(),
        limits: limits.clone(),
        reader: shared.reader.clone(),
        out: shared.out.clone(),
        next_call: 0,
        pending: HashMap::new(),
        host_ops: 0,
        read_bytes: 0,
        read_calls: 0,
        read_over: false,
        reads: reads.clone(),
        budget: engine_ref.budget.clone(),
        batch_reads: shared.batch_reads,
        hints: Vec::new(),
        compute_ns: 0,
        compute_trades: 0,
        compute_calls: 0,
        compute_granted: false,
        compute_refused: None,
        compute_asks: 0,
        compute_was_refused: false,
        outputs: HashMap::new(),
        next_output: 0,
        running: None,
    }));
    let running = Arc::new(Running::new(
        format!("load:{}", bundle.hash),
        Limits {
            cpu_ms: LOAD_CPU_MS,
            // Reads are refused at load.
            read_ms: 0,
            wall_ms: limits.wall_ms.min(LOAD_CPU_MS * 4),
            read_wait_ms: 0,
        },
        reads,
        engine_ref.isolate.thread_safe_handle(),
        tx.clone(),
    ));
    shared.watchdog.register(running.clone());
    engine_ref.isolate.set_slot(state.clone());
    // `describe` never waits for an operation: an empty channel.
    let (_sender, rx) = std::sync::mpsc::channel();
    let mut peak = 0;
    let result = run_in_context(
        engine_ref,
        bundle,
        Call::Describe,
        &state,
        &running,
        &rx,
        &mut peak,
    );
    shared.watchdog.unregister(&running);
    engine_ref.isolate.cancel_terminate_execution();
    engine_ref.isolate.remove_slot::<ExecSlot>();
    state.borrow_mut().pending.clear();
    let memory_hit = engine_ref.guard.hit.load(Ordering::SeqCst);
    if memory_hit {
        // A dropped isolate keeps its pages: give them back first.
        engine_ref.clean();
        *engine = None;
        slot.reset(0, 0);
        return Err(codes::user(
            codes::INVALID_PROGRAM,
            "The bundle reached the heap limit while loading",
        ));
    }
    let text = result.map_err(|f| match f.kind {
        FailureKind::Infrastructure => f,
        _ if f.code == codes::INVALID_PROGRAM => f,
        _ => codes::user(codes::INVALID_PROGRAM, format!("{}: {}", f.code, f.message)),
    })?;
    if text.len() > MAX_MANIFEST_BYTES {
        return Err(codes::user(
            codes::INVALID_PROGRAM,
            format!(
                "The program declaration is larger than {MAX_MANIFEST_BYTES} bytes (functions, subscriptions, migration)"
            ),
        ));
    }
    let manifest: Manifest = serde_json::from_str(&text).map_err(|e| {
        codes::user(
            codes::INVALID_PROGRAM,
            format!("Invalid program declaration: {e}"),
        )
    })?;
    // v1 bundles (and hand-made ones) carry no SDK mark.
    if manifest.sdk != SDK_VERSION {
        return Err(codes::user(
            codes::SDK_VERSION_UNSUPPORTED,
            format!(
                "This bundle was not built with @johannc-dev/zyrk {SDK_VERSION} (found {:?}); rebuild it with the 0.2 SDK",
                manifest.sdk
            ),
        ));
    }
    Ok(manifest)
}

enum Call<'a> {
    Start {
        function: &'a str,
        args: &'a str,
        execution: &'a str,
    },
    Describe,
}

/// Creates the context, runs bootstrap + bundle, calls the program and
/// drives its promise to the end. Returns the JSON text of the result.
#[allow(clippy::too_many_arguments)]
fn run_in_context(
    engine: &mut Engine,
    bundle: &Bundle,
    call: Call<'_>,
    state: &ExecSlot,
    running: &Arc<Running>,
    rx: &Receiver<WorkerMsg>,
    peak: &mut u64,
) -> Result<String, Failure> {
    let Engine {
        scripts,
        bootstrap,
        isolate,
        guard,
        code_cache,
        stats,
        mode,
        compiled,
        ..
    } = engine;
    let guard: &HeapGuard = guard;
    let stopped = |running: &Running| -> Option<Failure> {
        if guard.hit.load(Ordering::SeqCst) {
            return Some(codes::limit(
                codes::MEMORY_LIMIT,
                "The JavaScript heap reached its limit",
            ));
        }
        running.reason().map(|r| match (r, running.note()) {
            (StopReason::SandboxMemory, Some(note)) => {
                codes::limit(codes::ACCOUNT_MEMORY_LIMIT, note)
            }
            _ => stop_failure(r, &state.borrow().limits),
        })
    };

    v8::scope!(let scope, isolate);
    let queue = v8::MicrotaskQueue::new(scope, v8::MicrotasksPolicy::Explicit);
    let context = v8::Context::new(
        scope,
        v8::ContextOptions {
            microtask_queue: Some(&*queue as *const v8::MicrotaskQueue as *mut v8::MicrotaskQueue),
            ..Default::default()
        },
    );
    let scope = &mut v8::ContextScope::new(scope, context);
    v8::tc_scope!(let tc, scope);

    // Bootstrap: compiled once per isolate, run in every context.
    let boot = match bootstrap {
        Some(script) => v8::Local::new(tc, &*script),
        None => {
            let script = compile(tc, BOOTSTRAP, "funrun:bootstrap", None).ok_or_else(|| {
                codes::infrastructure(codes::SANDBOX_ERROR, "bootstrap does not compile")
            })?;
            *bootstrap = Some(v8::Global::new(tc, script));
            script
        }
    };
    let setup = boot
        .bind_to_current_context(tc)
        .run(tc)
        .and_then(|f| v8::Local::<v8::Function>::try_from(f).ok());
    let Some(setup) = setup else {
        return Err(stopped(running)
            .unwrap_or_else(|| codes::infrastructure(codes::SANDBOX_ERROR, "bootstrap failed")));
    };
    let natives = natives::install(tc, MAX_INVOKE_DEPTH);
    let undefined = v8::undefined(tc).into();
    let Some(api) = setup
        .call(tc, undefined, &[natives.into()])
        .and_then(|v| v.to_object(tc))
    else {
        return Err(stopped(running).unwrap_or_else(|| {
            codes::infrastructure(codes::SANDBOX_ERROR, "bootstrap setup failed")
        }));
    };

    // Program bundle: compiled once per isolate (from its code cache).
    scripts.touch(&bundle.hash, *mode);
    let program = match scripts.get(&bundle.hash, *mode) {
        Some(script) => Some(v8::Local::new(tc, script)),
        None => {
            if matches!(call, Call::Start { .. }) {
                stats.compiled_in_run.fetch_add(1, Ordering::Relaxed);
                *compiled = true;
            }
            compile_bundle(tc, scripts, bundle, *code_cache, stats, *mode)
        }
    };
    let evaluated = program.and_then(|p| p.bind_to_current_context(tc).run(tc));
    if evaluated.is_none() {
        if let Some(f) = stopped(running) {
            return Err(f);
        }
        let message = exception_text(tc);
        return Err(codes::user(codes::INVALID_PROGRAM, message));
    }

    match call {
        Call::Describe => {
            let name = js_str(tc, "describe");
            let text = api
                .get(tc, name)
                .and_then(|f| v8::Local::<v8::Function>::try_from(f).ok())
                .and_then(|f| f.call(tc, undefined, &[]));
            match text {
                Some(text) => {
                    if !bundle.has_cache()
                        && let Some(script) = scripts.get(&bundle.hash, *mode)
                    {
                        let script = v8::Local::new(tc, script);
                        if let Some(cache) = script.create_code_cache() {
                            bundle.store_cache(&cache);
                        }
                    }
                    Ok(text.to_rust_string_lossy(tc))
                }
                None => Err(stopped(running).unwrap_or_else(|| classify_exception(tc))),
            }
        }
        Call::Start {
            function,
            args,
            execution,
        } => {
            let name = js_str(tc, "start");
            let start = api
                .get(tc, name)
                .and_then(|f| v8::Local::<v8::Function>::try_from(f).ok())
                .ok_or_else(|| {
                    codes::infrastructure(codes::SANDBOX_ERROR, "bootstrap has no start")
                })?;
            let argv = [
                js_str(tc, function),
                js_str(tc, args),
                js_str(tc, execution),
            ];
            let Some(promise) = start
                .call(tc, undefined, &argv)
                .and_then(|p| v8::Local::<v8::Promise>::try_from(p).ok())
            else {
                return Err(stopped(running).unwrap_or_else(|| classify_exception(tc)));
            };
            drive(
                tc, &queue, promise, state, running, rx, peak, guard, &stopped,
            )
        }
    }
}

/// Event loop of one execution: microtasks, then wait for operation results.
#[allow(clippy::too_many_arguments)]
fn drive(
    tc: &mut v8::PinnedRef<'_, v8::TryCatch<'_, '_, v8::HandleScope<'_>>>,
    queue: &v8::MicrotaskQueue,
    promise: v8::Local<'_, v8::Promise>,
    state: &ExecSlot,
    running: &Arc<Running>,
    rx: &Receiver<WorkerMsg>,
    peak: &mut u64,
    guard: &HeapGuard,
    stopped: &dyn Fn(&Running) -> Option<Failure>,
) -> Result<String, Failure> {
    let budget = &guard.budget;
    let exec = state.borrow().exec.clone();
    loop {
        queue.perform_checkpoint(tc);
        if let Some(f) = stopped(running) {
            return Err(f);
        }
        match promise.state() {
            v8::PromiseState::Fulfilled => {
                let value = promise.result(tc);
                return Ok(value.to_rust_string_lossy(tc));
            }
            v8::PromiseState::Rejected => {
                let value = promise.result(tc);
                let failure = classify_value(tc, value);
                return Err(stopped(running).unwrap_or(failure));
            }
            v8::PromiseState::Pending => {}
        }
        if state.borrow().pending.is_empty() {
            return Err(codes::user(
                codes::PROGRAM_STALLED,
                "The function awaits a promise that nothing can settle (no context operation is pending)",
            ));
        }
        let stats = tc.get_heap_statistics();
        *peak = (*peak).max((stats.used_heap_size() + budget.used()) as u64);
        guard.observe(&stats);
        let message =
            match rx.recv_timeout(running.deadline().saturating_duration_since(Instant::now())) {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => {
                    // The deadline may have moved meanwhile (read waits
                    // reported by another thread, squeezes): wait again.
                    if Instant::now() < running.deadline() {
                        continue;
                    }
                    running.stop(StopReason::Wall);
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    running.stop(StopReason::Shutdown);
                    continue;
                }
            };
        // A squeeze asked while waiting (the wake-up came with it).
        if guard.slot.take_squeeze() {
            squeeze(tc, guard);
        }
        match message {
            WorkerMsg::OpResult {
                exec: target,
                call,
                result,
            } if target == exec => {
                let pending = state.borrow_mut().pending.remove(&call);
                let Some(pending) = pending else { continue };
                let resolver = v8::Local::new(tc, &pending.resolver);
                if pending.allowance {
                    settle_allowance(tc, state, resolver, result);
                    continue;
                }
                match result {
                    Ok(value) => {
                        let text = value.to_string();
                        let parsed =
                            v8::String::new(tc, &text).and_then(|s| v8::json::parse(tc, s));
                        match parsed {
                            Some(v) => {
                                resolver.resolve(tc, v);
                            }
                            None => {
                                return Err(stopped(running).unwrap_or_else(|| {
                                    codes::infrastructure(
                                        codes::SANDBOX_ERROR,
                                        "invalid operation result",
                                    )
                                }));
                            }
                        }
                    }
                    Err(error) => {
                        let e = natives::sdk_error_of_kind(
                            tc,
                            error.kind,
                            &error.code,
                            &error.message,
                            None,
                        );
                        resolver.reject(tc, e);
                    }
                }
            }
            WorkerMsg::Stop => running.stop(StopReason::Shutdown),
            // Results of earlier executions or of `console` calls, wake-ups.
            WorkerMsg::OpResult { .. } | WorkerMsg::Wake => {}
            WorkerMsg::Run(..) | WorkerMsg::Load(..) => {
                unreachable!("the dispatcher only sends work to idle workers")
            }
        }
    }
}

/// The orchestrator's answer to `HostOp::ComputeAllowance`: the grant
/// becomes the execution's `ctx.compute` budget (never more than its cap);
/// a refusal (or an answer that is not a grant) rejects the call.
fn settle_allowance(
    scope: &mut v8::PinScope<'_, '_>,
    state: &ExecSlot,
    resolver: v8::Local<'_, v8::PromiseResolver>,
    result: Result<serde_json::Value, funrun_proto::ipc::OpError>,
) {
    use funrun_proto::ipc::ComputeGrant;
    let refused = match result {
        Ok(value) => match serde_json::from_value::<ComputeGrant>(value) {
            Ok(grant) if grant.ms > 0 => {
                let mut s = state.borrow_mut();
                if !s.compute_granted {
                    s.compute_granted = true;
                    s.limits.compute_ms = s.limits.compute_ms.min(grant.ms);
                }
                drop(s);
                let undefined = v8::undefined(scope);
                resolver.resolve(scope, undefined.into());
                return;
            }
            Ok(grant) => {
                let r = grant.refused.unwrap_or(funrun_proto::ipc::ComputeRefused {
                    code: codes::COMPUTE_LIMIT.into(),
                    message: "No ctx.compute time is left for this execution".into(),
                    retry_after_ms: None,
                });
                let error = natives::sdk_error(scope, &r.code, &r.message, r.retry_after_ms);
                state.borrow_mut().compute_was_refused = true;
                if let Some(ms) = r.retry_after_ms.filter(|ms| *ms > 0) {
                    state.borrow_mut().compute_refused =
                        Some((Instant::now() + std::time::Duration::from_millis(ms), r));
                }
                error
            }
            Err(_) => natives::sdk_error(
                scope,
                codes::SANDBOX_ERROR,
                "invalid ctx.compute allowance",
                None,
            ),
        },
        Err(error) => {
            natives::sdk_error_of_kind(scope, error.kind, &error.code, &error.message, None)
        }
    };
    resolver.reject(scope, refused);
}

pub fn stop_failure(reason: StopReason, limits: &ExecLimits) -> Failure {
    match reason {
        StopReason::Cpu => codes::limit(
            codes::CPU_LIMIT,
            format!("CPU time limit of {} ms exceeded", limits.cpu_ms),
        ),
        StopReason::ReadTime => read_time_failure(limits),
        StopReason::Wall => codes::limit(
            codes::WALL_LIMIT,
            format!("Wall time limit of {} ms exceeded", limits.wall_ms),
        ),
        StopReason::Memory => memory_failure(limits),
        StopReason::SandboxMemory => codes::limit(
            codes::ACCOUNT_MEMORY_LIMIT,
            "The executions of this account together came close to the memory of their sandbox; this one held the most and was stopped",
        ),
        StopReason::Cancelled => codes::cancelled("The execution was cancelled"),
        StopReason::Shutdown => codes::infrastructure(
            codes::SANDBOX_SHUTDOWN,
            "The sandbox stopped during the execution",
        ),
    }
}

fn js_str<'s>(scope: &mut v8::PinScope<'s, '_>, text: &str) -> v8::Local<'s, v8::Value> {
    v8::String::new(scope, text)
        .unwrap_or_else(|| v8::String::empty(scope))
        .into()
}

/// Compiles `bundle` into this isolate's cache of scripts, from the
/// bundle's code cache when `use_cache` and it has one (a rejected cache is
/// dropped: the next one produced replaces it).
fn compile_bundle<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    scripts: &mut Scripts,
    bundle: &Bundle,
    use_cache: bool,
    stats: &SandboxStats,
    mode: TierMode,
) -> Option<v8::Local<'s, v8::UnboundScript>> {
    let cache = if use_cache { bundle.cache() } else { None };
    let (compiled, rejected) =
        compile_checked(scope, &bundle.code, "program.js", cache.as_deref(), mode);
    let counter = match (&cache, rejected) {
        (None, _) => &stats.cache_misses,
        (Some(_), false) => &stats.cache_hits,
        (Some(_), true) => {
            bundle.drop_cache();
            &stats.cache_rejected
        }
    };
    counter.fetch_add(1, Ordering::Relaxed);
    if let Some(script) = compiled {
        scripts.insert(bundle.hash.clone(), mode, v8::Global::new(scope, script));
    }
    compiled
}

fn compile<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    code: &str,
    name: &str,
    cache: Option<&[u8]>,
) -> Option<v8::Local<'s, v8::UnboundScript>> {
    compile_checked(scope, code, name, cache, TierMode::Normal).0
}

/// Also says whether V8 rejected `cache` (another V8 version or flags, a
/// different source). A Safe copy differs from the Normal one only by its
/// host-defined options (`[1]`), part of the key of V8's compilation cache:
/// another script for V8, the same name and positions in stack traces.
fn compile_checked<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    code: &str,
    name: &str,
    cache: Option<&[u8]>,
    mode: TierMode,
) -> (Option<v8::Local<'s, v8::UnboundScript>>, bool) {
    let (Some(source), Some(name)) = (v8::String::new(scope, code), v8::String::new(scope, name))
    else {
        return (None, false);
    };
    let host_options = (mode == TierMode::Safe).then(|| {
        let options = v8::PrimitiveArray::new(scope, 1);
        let one = v8::Integer::new(scope, 1);
        options.set(scope, 0, one.into());
        v8::Local::<v8::Data>::from(options)
    });
    let origin = v8::ScriptOrigin::new(
        scope,
        name.into(),
        0,
        0,
        false,
        0,
        None,
        false,
        false,
        false,
        host_options,
    );
    match cache {
        Some(bytes) => {
            let mut source = v8::script_compiler::Source::new_with_cached_data(
                source,
                Some(&origin),
                v8::CachedData::new(bytes),
            );
            let script = v8::script_compiler::compile_unbound_script(
                scope,
                &mut source,
                v8::script_compiler::CompileOptions::ConsumeCodeCache,
                v8::script_compiler::NoCacheReason::NoReason,
            );
            let rejected = source.get_cached_data().is_some_and(|c| c.rejected());
            (script, rejected)
        }
        None => {
            let mut source = v8::script_compiler::Source::new(source, Some(&origin));
            let script = v8::script_compiler::compile_unbound_script(
                scope,
                &mut source,
                v8::script_compiler::CompileOptions::NoCompileOptions,
                v8::script_compiler::NoCacheReason::NoReason,
            );
            (script, false)
        }
    }
}

fn exception_text(tc: &mut v8::PinnedRef<'_, v8::TryCatch<'_, '_, v8::HandleScope<'_>>>) -> String {
    match tc.exception() {
        Some(e) => describe_value(tc, e),
        None => "unknown error".to_string(),
    }
}

fn classify_exception(
    tc: &mut v8::PinnedRef<'_, v8::TryCatch<'_, '_, v8::HandleScope<'_>>>,
) -> Failure {
    match tc.exception() {
        Some(e) => classify_value(tc, e),
        None => codes::infrastructure(codes::SANDBOX_ERROR, "call failed without an exception"),
    }
}

/// Failure for an uncaught value. Runs guest getters (`stack`, `toString`):
/// call it while the watchdog still covers the execution.
fn classify_value(scope: &mut v8::PinScope<'_, '_>, value: v8::Local<'_, v8::Value>) -> Failure {
    if let Some((kind, code, message)) = natives::sdk_error_parts(scope, value) {
        return codes::failure(kind, &code, message);
    }
    let text = describe_value(scope, value);
    if value.is_native_error() && text.contains("Maximum call stack size exceeded") {
        return codes::limit(codes::STACK_LIMIT, text);
    }
    codes::user(codes::PROGRAM_ERROR, text)
}

fn describe_value(scope: &mut v8::PinScope<'_, '_>, value: v8::Local<'_, v8::Value>) -> String {
    v8::tc_scope!(let tc, scope);
    if let Some(object) = value.to_object(tc).filter(|_| value.is_object()) {
        let key = v8::String::new(tc, "stack").unwrap();
        if let Some(stack) = object.get(tc, key.into()).filter(|s| s.is_string()) {
            return stack.to_rust_string_lossy(tc);
        }
    }
    value
        .to_string(tc)
        .map(|s| s.to_rust_string_lossy(tc))
        .unwrap_or_else(|| "uncaught exception".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_copies_never_push_out_normal_scripts() {
        let mut c = ScriptCache::new();
        for i in 0..10 {
            c.insert(format!("n{i}"), TierMode::Normal, i);
        }
        for i in 0..40 {
            c.insert(format!("s{i}"), TierMode::Safe, i);
            assert!(c.count(TierMode::Safe) <= MAX_SAFE_SCRIPTS);
            // s0 stays in use: never the least recently used one.
            c.touch("s0", TierMode::Safe);
        }
        assert_eq!(c.count(TierMode::Normal), 10);
        assert!(c.contains("n0", TierMode::Normal));
        assert!(c.contains("s39", TierMode::Safe));
        assert!(c.contains("s0", TierMode::Safe));
        // One at a time: the least recently used.
        assert!(!c.contains("s24", TierMode::Safe));
        assert!(c.contains("s25", TierMode::Safe));
        // Over the Normal cap: everything dropped, as before.
        for i in 10..MAX_SCRIPTS + 1 {
            c.insert(format!("n{i}"), TierMode::Normal, i);
        }
        assert_eq!(c.count(TierMode::Normal), 1);
        assert_eq!(c.count(TierMode::Safe), 0);
        assert!(c.remove(&format!("n{MAX_SCRIPTS}"), TierMode::Normal));
    }
}
