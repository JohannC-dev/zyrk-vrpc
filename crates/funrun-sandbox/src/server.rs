//! Dispatcher of one account sandbox: reads frames, keeps bundles, queues
//! runs on idle workers, routes operation results and cancellations.
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::mpsc::{self, Sender};
use std::thread::JoinHandle;

use funrun_proto::columns::HistoryReader;
use funrun_proto::ipc::{
    ExecId, Failure, FromSandbox, IsolationReport, Manifest, Outcome, RunRequest, ToSandbox, Usage,
};
use funrun_proto::limits::ExecLimits;

use crate::codes;
use crate::frame::{Outbox, read_frame};
use crate::headroom::{Headroom, MemoryConfig, SandboxStats};
use crate::tiering::AdaptiveSafe;
use crate::watchdog::{StopReason, Watchdog};
use crate::worker::{Bundle, Shared, WorkerEvent, WorkerMsg, worker_loop};

#[derive(Clone, Debug)]
pub struct SandboxConfig {
    /// Worker threads, one isolate each (`AccountLimits::parallel_executions`).
    pub workers: usize,
    /// Limits used to validate bundles at `Load`.
    pub load_limits: ExecLimits,
    /// History reads a guest issues before yielding are read as one batch,
    /// their disk work overlapped (`docs/READ_PATH.md`, "Lectures en lot").
    /// Default: `FUNRUN_BATCH_READS` (`on`, `1` or `true`), off when unset.
    pub batch_reads: bool,
    /// Memory cap of the process and what is done near it
    /// (`crate::headroom`). Default: from the environment.
    pub memory: MemoryConfig,
    /// New isolates compile bundles from a V8 code cache (default on; off
    /// only to measure it).
    pub code_cache: bool,
    /// Counters of this sandbox (recycles, code cache), for tests and
    /// benches.
    pub stats: Arc<SandboxStats>,
    /// Adaptive Safe mode (`crate::tiering`). Default: on unless
    /// `FUNRUN_ADAPTIVE_SAFE=0`.
    pub tiering: Arc<AdaptiveSafe>,
}

/// `FUNRUN_BATCH_READS`: `on`, `1` or `true` turns the batched reads on.
pub fn batch_reads_from_env() -> bool {
    std::env::var("FUNRUN_BATCH_READS").is_ok_and(|v| matches!(v.trim(), "on" | "1" | "true"))
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            workers: 8,
            load_limits: ExecLimits::default(),
            batch_reads: batch_reads_from_env(),
            memory: MemoryConfig::from_env(),
            code_cache: true,
            stats: Arc::default(),
            tiering: Arc::default(),
        }
    }
}

pub enum Event {
    Frame(ToSandbox),
    /// End of stream or unreadable frame: the orchestrator is gone.
    Closed,
    Worker(WorkerEvent),
}

/// Worker threads, started before the seccomp filter (no thread is created
/// afterwards).
pub struct Workers {
    shared: Arc<Shared>,
    events: mpsc::Receiver<Event>,
    senders: Vec<Sender<WorkerMsg>>,
    handles: Vec<JoinHandle<()>>,
    loader: usize,
    /// Shut down at the end so the reader thread and the peer see the end.
    stream: UnixStream,
}

/// Thread stacks are large enough for V8's default stack limit (~1 MiB).
const WORKER_STACK: usize = 8 * 1024 * 1024;

impl Workers {
    pub fn start(
        stream: &UnixStream,
        reader: Arc<dyn HistoryReader>,
        config: &SandboxConfig,
    ) -> io::Result<Self> {
        crate::engine::init_v8();
        let (events_tx, events) = mpsc::channel();
        // Workers 0..n run executions; the last one only validates bundles.
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..=config.workers.max(1)).map(|_| mpsc::channel()).unzip();
        let headroom = Headroom::new(config.memory.clone(), senders.clone(), config.stats.clone());
        let out = Arc::new(Outbox::new(stream.try_clone()?));
        let watchdog = Watchdog::start(Some(headroom.clone()));
        watchdog.report_read_waits(out.clone())?;
        let shared = Arc::new(Shared {
            reader,
            out,
            watchdog,
            events: events_tx,
            batch_reads: config.batch_reads,
            headroom,
            code_cache: config.code_cache,
            tiering: config.tiering.clone(),
        });
        let mut handles = Vec::new();
        for (index, rx) in receivers.into_iter().enumerate() {
            let shared = shared.clone();
            let own = senders[index].clone();
            let handle = std::thread::Builder::new()
                .name(format!("worker-{index}"))
                .stack_size(WORKER_STACK)
                .spawn(move || worker_loop(index, shared, rx, own))?;
            handles.push(handle);
        }
        let events_tx = shared.events.clone();
        let mut input = stream.try_clone()?;
        std::thread::Builder::new()
            .name("socket-reader".into())
            .spawn(move || {
                loop {
                    match read_frame::<ToSandbox>(&mut input) {
                        Ok(Some(frame)) => {
                            if events_tx.send(Event::Frame(frame)).is_err() {
                                return;
                            }
                        }
                        Ok(None) | Err(_) => {
                            let _ = events_tx.send(Event::Closed);
                            return;
                        }
                    }
                }
            })?;
        let loader = senders.len() - 1;
        Ok(Self {
            shared,
            events,
            senders,
            handles,
            loader,
            stream: stream.try_clone()?,
        })
    }

    /// Serves the socket until `Shutdown` or end of stream. `Ready` (first
    /// frame) reports `isolation`.
    pub fn serve(self, config: &SandboxConfig, isolation: IsolationReport) -> io::Result<()> {
        self.shared.out.send(&FromSandbox::Ready {
            pid: std::process::id(),
            isolation,
        });
        let mut dispatcher = Dispatcher {
            idle: (0..self.loader).rev().collect(),
            busy: HashMap::new(),
            queue: VecDeque::new(),
            bundles: HashMap::new(),
            waiting_load: Vec::new(),
            stopping: false,
            workers: &self,
            config,
        };
        while let Ok(event) = self.events.recv() {
            if dispatcher.handle(event) {
                break;
            }
        }
        for tx in &self.senders {
            let _ = tx.send(WorkerMsg::Stop);
        }
        for handle in self.handles {
            let _ = handle.join();
        }
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
        Ok(())
    }
}

enum BundleState {
    Loading(Arc<Bundle>),
    Ready(Arc<Bundle>, Manifest),
    Failed(Failure),
}

struct Dispatcher<'a> {
    idle: Vec<usize>,
    /// Running execution of each busy worker.
    busy: HashMap<usize, ExecId>,
    queue: VecDeque<RunRequest>,
    bundles: HashMap<String, BundleState>,
    /// Runs received while their bundle was still loading.
    waiting_load: Vec<RunRequest>,
    stopping: bool,
    workers: &'a Workers,
    config: &'a SandboxConfig,
}

impl Dispatcher<'_> {
    fn send_done(&self, exec: ExecId, failure: Failure) {
        self.workers.shared.out.send(&FromSandbox::Done {
            exec,
            outcome: Outcome::Failed(failure),
            usage: Usage::default(),
        });
    }

    fn known(&self, exec: &str) -> bool {
        self.busy.values().any(|e| e == exec)
            || self.queue.iter().any(|r| r.execution.id == exec)
            || self.waiting_load.iter().any(|r| r.execution.id == exec)
    }

    /// Returns `true` when the sandbox must stop.
    fn handle(&mut self, event: Event) -> bool {
        match event {
            Event::Frame(ToSandbox::Load { code_hash, code }) => {
                match self.bundles.get(&code_hash) {
                    Some(BundleState::Ready(_, manifest)) => {
                        self.workers.shared.out.send(&FromSandbox::Loaded {
                            code_hash: code_hash.clone(),
                            result: Ok(manifest.clone()),
                        });
                        return false;
                    }
                    Some(BundleState::Loading(_)) => return false,
                    Some(BundleState::Failed(_)) | None => {}
                }
                let bundle = Arc::new(Bundle::new(code_hash.clone(), code));
                self.bundles
                    .insert(code_hash, BundleState::Loading(bundle.clone()));
                let _ = self.workers.senders[self.workers.loader]
                    .send(WorkerMsg::Load(bundle, self.config.load_limits.clone()));
            }
            Event::Frame(ToSandbox::Unload { code_hash }) => {
                // Running executions keep their `Arc<Bundle>`; workers drop
                // their compiled copy when it falls out of their cache.
                if !matches!(self.bundles.get(&code_hash), Some(BundleState::Loading(_))) {
                    self.bundles.remove(&code_hash);
                }
            }
            Event::Frame(ToSandbox::Run(request)) => {
                if self.stopping {
                    self.send_done(
                        request.execution.id,
                        codes::infrastructure(codes::SANDBOX_SHUTDOWN, "The sandbox is stopping"),
                    );
                } else if self.known(&request.execution.id) {
                    self.send_done(
                        request.execution.id,
                        codes::infrastructure(
                            codes::DUPLICATE_EXECUTION,
                            "This execution is already queued or running",
                        ),
                    );
                } else {
                    self.admit(*request);
                }
            }
            Event::Frame(ToSandbox::OpResult { exec, call, result }) => {
                if let Some((&worker, _)) = self.busy.iter().find(|(_, e)| **e == exec) {
                    let _ = self.workers.senders[worker].send(WorkerMsg::OpResult {
                        exec,
                        call,
                        result,
                    });
                }
            }
            Event::Frame(ToSandbox::Cancel { exec }) => {
                if self.busy.values().any(|e| *e == exec) {
                    self.workers
                        .shared
                        .watchdog
                        .stop(&exec, StopReason::Cancelled);
                } else {
                    let before = self.queue.len() + self.waiting_load.len();
                    self.queue.retain(|r| r.execution.id != exec);
                    self.waiting_load.retain(|r| r.execution.id != exec);
                    if self.queue.len() + self.waiting_load.len() < before {
                        self.send_done(exec, codes::cancelled("The execution was cancelled"));
                    }
                }
            }
            Event::Frame(ToSandbox::Shutdown) | Event::Closed => {
                self.stopping = true;
                for request in self.queue.drain(..).chain(self.waiting_load.drain(..)) {
                    self.workers.shared.out.send(&FromSandbox::Done {
                        exec: request.execution.id,
                        outcome: Outcome::Failed(codes::infrastructure(
                            codes::SANDBOX_SHUTDOWN,
                            "The sandbox stopped before the execution started",
                        )),
                        usage: Usage::default(),
                    });
                }
                self.workers.shared.watchdog.stop_all(StopReason::Shutdown);
            }
            Event::Worker(WorkerEvent::Finished { worker }) => {
                if let Some(exec) = self.busy.remove(&worker) {
                    self.workers.shared.watchdog.forget(&exec);
                }
                self.idle.push(worker);
                self.pump();
            }
            Event::Worker(WorkerEvent::Loaded { hash, result }) => {
                let state = match (&result, self.bundles.remove(&hash)) {
                    (Ok(manifest), Some(BundleState::Loading(bundle))) => {
                        BundleState::Ready(bundle, manifest.clone())
                    }
                    (Err(f), _) => BundleState::Failed(f.clone()),
                    (Ok(_), Some(other)) => other,
                    (Ok(_), None) => return false,
                };
                self.bundles.insert(hash.clone(), state);
                self.workers.shared.out.send(&FromSandbox::Loaded {
                    code_hash: hash.clone(),
                    result,
                });
                let (ready, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.waiting_load)
                    .into_iter()
                    .partition(|r| r.code_hash == hash);
                self.waiting_load = rest;
                for request in ready {
                    self.admit(request);
                }
            }
        }
        self.stopping && self.busy.is_empty()
    }

    fn admit(&mut self, request: RunRequest) {
        match self.bundles.get(&request.code_hash) {
            Some(BundleState::Ready(..)) => {
                self.queue.push_back(request);
                self.pump();
            }
            Some(BundleState::Loading(_)) => self.waiting_load.push(request),
            Some(BundleState::Failed(failure)) => {
                let failure = failure.clone();
                self.send_done(request.execution.id, failure);
            }
            None => self.send_done(
                request.execution.id,
                codes::infrastructure(
                    codes::UNKNOWN_BUNDLE,
                    format!(
                        "Bundle {} was not loaded in this sandbox",
                        request.code_hash
                    ),
                ),
            ),
        }
    }

    fn pump(&mut self) {
        while !self.queue.is_empty() {
            let Some(worker) = self.idle.pop() else {
                return;
            };
            let request = self.queue.pop_front().unwrap();
            let Some(BundleState::Ready(bundle, _)) = self.bundles.get(&request.code_hash) else {
                self.idle.push(worker);
                self.send_done(
                    request.execution.id,
                    codes::infrastructure(codes::UNKNOWN_BUNDLE, "Bundle is not loaded"),
                );
                continue;
            };
            self.busy.insert(worker, request.execution.id.clone());
            let _ = self.workers.senders[worker]
                .send(WorkerMsg::Run(Box::new(request), bundle.clone()));
        }
    }
}

/// Runs a sandbox on `stream` in this process: tests and benchmarks. The
/// binary does the same with OS isolation between [`Workers::start`] and
/// [`Workers::serve`].
pub fn serve(
    stream: UnixStream,
    reader: Arc<dyn HistoryReader>,
    config: SandboxConfig,
) -> io::Result<()> {
    let workers = Workers::start(&stream, reader, &config)?;
    workers.serve(&config, crate::isolation::unisolated())
}
