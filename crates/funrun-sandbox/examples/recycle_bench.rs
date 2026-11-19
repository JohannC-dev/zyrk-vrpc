//! Memory and CPU of the isolate recycling near the memory cap
//! (`src/headroom.rs`, step 0), against today and the headroom alone.
//! Adapted from the research bench of `docs/research/fresh-isolates.md`.
//!
//! ```text
//! (cd funrun/sdk && npm ci && npm run build)
//! node crates/funrun-sandbox/bench/build-fresh.mjs /tmp/rb-bundles
//! cargo build --release -p funrun-sandbox --example recycle_bench
//! taskset -c 2-5 target/release/examples/recycle_bench /tmp/rb-bundles [rounds] [modes,...] [workloads,...]
//! ```
//! Modes (the sandbox's `SandboxConfig`, the cap is the process's):
//! - `today`: no cap known, nothing done (before the headroom);
//! - `headroom`: cap 2 GiB, cleanup 75 %, shed 95 %, no recycling;
//! - `recycle`: cap 2 GiB, the defaults (recycling above 50 %);
//! - `always`: a cap of 1 MiB, recycling only: every execution ends above
//!   the threshold, so isolates are recycled as often as the guards allow
//!   (the CPU of the execution right after a recycle);
//! - `+nocache` after a mode: new isolates compile bundles without a code
//!   cache;
//! - `+off`, `+on`, `+safe` at the end: adaptive Safe mode
//!   (`src/tiering.rs`) off (today), on (learned), or every execution Safe;
//!   without one, `FUNRUN_ADAPTIVE_SAFE` decides (on by default).
//!
//! Each (mode, workload) runs in its own child process, modes alternated
//! within each round, order rotated between rounds. The sandbox runs
//! in-process (no OS isolation) with 8 workers and an in-memory history;
//! this process plays the orchestrator, including `ctx.jobs`. Prints one
//! JSON line per child (with the CPU pressure before and after), then
//! medians.
use std::collections::{BTreeMap, HashMap};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use funrun_proto::columns::HourBatch;
use funrun_proto::ipc::{
    ExecutionMeta, FromSandbox, HostOp, JobRecord, JobState, Outcome, RunRequest, ToSandbox, Usage,
};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::{read_frame, write_frame};
use funrun_sandbox::headroom::{MemoryConfig, SandboxStats};
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::tiering::{AdaptiveSafe, TierMode, TieringStats};
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};

const HOUR_MS: i64 = 3_600_000;
/// 2025-11-01T00:00Z, in hours.
const H0: i64 = 488_160;
const HOURS: i64 = 4;
const ROWS: usize = 50_000;
const MINT: &str = "MintBench1111111111111111111111111111111111";
const SMALL: &str = "MintSmall111111111111111111111111111111111";

const MODES: &str = "today,headroom,recycle,recycle+nocache,always,always+nocache";
const WORKLOADS: &str = "start:fresh.js,start:fresh-effect-small.js,tiny,medium,driver,rss8";
const GIB: u64 = 1 << 30;

fn config(mode: &str) -> SandboxConfig {
    let (mode, tiering) = if let Some(m) = mode.strip_suffix("+off") {
        (m, AdaptiveSafe::new(false, Default::default()))
    } else if let Some(m) = mode.strip_suffix("+on") {
        (m, AdaptiveSafe::new(true, Default::default()))
    } else if let Some(m) = mode.strip_suffix("+safe") {
        (m, AdaptiveSafe::forced(TierMode::Safe))
    } else {
        (mode, AdaptiveSafe::default())
    };
    let (base, nocache) = match mode.strip_suffix("+nocache") {
        Some(base) => (base, true),
        None => (mode, false),
    };
    let memory = |cap_bytes, trim_percent, shed_percent, recycle_percent| MemoryConfig {
        cap_bytes,
        trim_percent,
        shed_percent,
        recycle_percent,
    };
    let memory = match base {
        "today" => MemoryConfig::off(),
        "headroom" => memory(2 * GIB, 75, 95, 0),
        "recycle" => memory(2 * GIB, 75, 95, 50),
        "always" => memory(1 << 20, 0, 0, 50),
        other => panic!("unknown mode {other}"),
    };
    SandboxConfig {
        workers: 8,
        memory,
        code_cache: !nocache,
        stats: Arc::default(),
        tiering: Arc::new(tiering),
        ..SandboxConfig::default()
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("--child") {
        let result = child(&args[2], std::path::Path::new(&args[3]), &args[4]);
        println!("RESULT {result}");
        return;
    }
    let dir = args.get(1).expect("bundles dir");
    let rounds: usize = args.get(2).map_or(5, |r| r.parse().unwrap());
    let modes: Vec<&str> = args
        .get(3)
        .map_or(MODES, |s| s.as_str())
        .split(',')
        .collect();
    let workloads: Vec<&str> = args
        .get(4)
        .map_or(WORKLOADS, |s| s.as_str())
        .split(',')
        .filter(|w| {
            let ok = w
                .strip_prefix("start:")
                .is_none_or(|b| std::path::Path::new(dir).join(b).exists());
            if !ok {
                eprintln!("skip {w}: no bundle");
            }
            ok
        })
        .collect();
    let exe = std::env::current_exe().unwrap();
    let mut all: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
    for workload in &workloads {
        for round in 0..rounds {
            let n = modes.len();
            for k in 0..n {
                let mode = modes[(k + round) % n];
                let psi0 = psi();
                let output = std::process::Command::new(&exe)
                    .args(["--child", workload, dir, mode])
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                let Some(line) = stdout.lines().find_map(|l| l.strip_prefix("RESULT ")) else {
                    eprintln!(
                        "{mode} {workload}: no result ({})\n{}",
                        output.status,
                        String::from_utf8_lossy(&output.stderr)
                    );
                    continue;
                };
                let mut value: Value = serde_json::from_str(line).unwrap();
                value["psi_some_avg10"] = json!([psi0, psi()]);
                println!("{mode}\t{workload}\t{value}");
                all.entry((workload.to_string(), mode.to_string()))
                    .or_default()
                    .push(value);
            }
        }
    }
    println!("\n== medians over rounds ==");
    for ((workload, mode), values) in &all {
        let keys: Vec<String> = values[0]
            .get("summary")
            .and_then(Value::as_object)
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default();
        let cells: Vec<String> = keys
            .iter()
            .map(|k| {
                let mut xs: Vec<f64> = values
                    .iter()
                    .filter_map(|v| v["summary"][k].as_f64())
                    .collect();
                format!("{k}={:.3}", median(&mut xs))
            })
            .collect();
        println!(
            "{workload}\t{mode}\tn={}\t{}",
            values.len(),
            cells.join(" ")
        );
    }
}

fn psi() -> f64 {
    std::fs::read_to_string("/proc/pressure/cpu")
        .ok()
        .and_then(|t| {
            t.lines()
                .next()?
                .split_whitespace()
                .find_map(|f| f.strip_prefix("avg10="))?
                .parse()
                .ok()
        })
        .unwrap_or(f64::NAN)
}

fn median(xs: &mut [f64]) -> f64 {
    if xs.is_empty() {
        return f64::NAN;
    }
    xs.sort_by(|a, b| a.total_cmp(b));
    let m = xs.len() / 2;
    if xs.len() % 2 == 1 {
        xs[m]
    } else {
        (xs[m - 1] + xs[m]) / 2.0
    }
}

fn percentile(xs: &mut [f64], p: f64) -> f64 {
    if xs.is_empty() {
        return f64::NAN;
    }
    xs.sort_by(|a, b| a.total_cmp(b));
    xs[((xs.len() - 1) as f64 * p).round() as usize]
}

/// A token with a random-walk price, 300 traders, `rows` trades per hour.
fn token_batch(hour: i64, rows: usize, mint: &str, seed: &mut u64) -> HourBatch {
    let mut next = || {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*seed >> 33) as f64 / (1u64 << 31) as f64
    };
    let mut b = sample_batch(hour, rows, "Trader0", mint);
    b.signatures = None;
    let traders = 300;
    for t in 0..traders {
        b.addresses.push(format!("Trader{t}x"));
    }
    let base = hour * HOUR_MS;
    let mut price = 1e-6;
    for i in 0..rows {
        price *= 1.0 + (next() - 0.5) * 0.01;
        let tokens = 1.0 + (next() * 1e6).floor();
        b.time_ms[i] = (base + (i as i64 * HOUR_MS) / rows as i64) as f64;
        b.token_amount[i] = tokens;
        b.quote_amount[i] = tokens * price;
        b.price[i] = price;
        b.price_sol[i] = price;
        b.trader[i] = 3 + (next() * traders as f64) as i32 % traders;
    }
    b
}

fn history() -> MemoryHistory {
    let mut h = MemoryHistory::default();
    let mut seed = 42;
    for hour in H0..H0 + HOURS {
        h.add_token(MINT, token_batch(hour, ROWS, MINT, &mut seed));
    }
    h.add_token(SMALL, token_batch(H0, 300, SMALL, &mut seed));
    h
}

fn rss_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse::<u64>().ok())
        .unwrap_or(0)
        * 1024
}

fn process_cpu_ns() -> u64 {
    // SAFETY: getrusage fills the struct.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let ns = |t: libc::timeval| t.tv_sec as u64 * 1_000_000_000 + t.tv_usec as u64 * 1000;
    ns(usage.ru_utime) + ns(usage.ru_stime)
}

struct Done {
    exec: String,
    outcome: Outcome,
    usage: Usage,
    wall_ms: f64,
    child: bool,
}

/// The orchestrator side: runs, op answers, `ctx.jobs` children.
struct Orchestrator {
    stream: UnixStream,
    next: u64,
    started: HashMap<String, Instant>,
    children: HashMap<String, Option<JobRecord>>,
    /// (exec, call, ids) of `ctx.jobs.wait` not answered yet.
    waits: Vec<(String, u64, Vec<String>)>,
}

impl Orchestrator {
    fn send(&mut self, m: &ToSandbox) {
        write_frame(&mut self.stream, m).unwrap();
    }

    fn load(&mut self, hash: &str, code: &str) {
        self.send(&ToSandbox::Load {
            code_hash: hash.into(),
            code: code.into(),
        });
        match read_frame::<FromSandbox>(&mut self.stream).unwrap() {
            Some(FromSandbox::Loaded { result, .. }) => {
                if let Err(f) = result {
                    panic!("load {hash}: {f:?}");
                }
            }
            other => panic!("expected Loaded, got {other:?}"),
        }
    }

    fn submit(&mut self, hash: &str, function: &str, args: Value) -> String {
        self.next += 1;
        let id = format!("exec-{}", self.next);
        let request = RunRequest {
            execution: ExecutionMeta {
                id: id.clone(),
                workflow: "wf".into(),
                program: "bench".into(),
                version: "v1".into(),
                attempt: 1,
            },
            code_hash: hash.into(),
            function: function.into(),
            args,
            limits: ExecLimits::default(),
        };
        self.started.insert(id.clone(), Instant::now());
        self.send(&ToSandbox::Run(Box::new(request)));
        id
    }

    fn answer_waits(&mut self) {
        let mut i = 0;
        while i < self.waits.len() {
            let ready = self.waits[i]
                .2
                .iter()
                .all(|id| self.children.get(id).is_some_and(Option::is_some));
            if ready {
                let (exec, call, ids) = self.waits.remove(i);
                let records: Vec<&JobRecord> = ids
                    .iter()
                    .map(|id| self.children[id].as_ref().unwrap())
                    .collect();
                let result = Ok(serde_json::to_value(records).unwrap());
                self.send(&ToSandbox::OpResult { exec, call, result });
            } else {
                i += 1;
            }
        }
    }

    /// Frames until the next `Done` (children's included).
    fn next_done(&mut self) -> Done {
        loop {
            match read_frame::<FromSandbox>(&mut self.stream).unwrap() {
                Some(FromSandbox::Op { exec, call, op }) => {
                    let result = match op {
                        HostOp::JobStart { function, args, .. } => {
                            let id = self.submit("fresh", &function, args);
                            self.children.insert(id.clone(), None);
                            Ok(Value::String(id))
                        }
                        HostOp::JobWait { ids, .. } => {
                            self.waits.push((exec, call, ids));
                            self.answer_waits();
                            continue;
                        }
                        HostOp::Log { .. } => continue,
                        _ => Ok(Value::Null),
                    };
                    self.send(&ToSandbox::OpResult { exec, call, result });
                }
                Some(FromSandbox::Done {
                    exec,
                    outcome,
                    usage,
                }) => {
                    let wall_ms = self.started.remove(&exec).unwrap().elapsed().as_secs_f64() * 1e3;
                    let child = self.children.contains_key(&exec);
                    if child {
                        let (status, result) = match &outcome {
                            Outcome::Ok(v) => (JobState::Succeeded, Some(v.clone())),
                            _ => (JobState::Failed, None),
                        };
                        self.children.insert(
                            exec.clone(),
                            Some(JobRecord {
                                id: exec.clone(),
                                status,
                                result,
                                error: None,
                            }),
                        );
                        self.answer_waits();
                    }
                    return Done {
                        exec,
                        outcome,
                        usage,
                        wall_ms,
                        child,
                    };
                }
                Some(other) => panic!("unexpected {other:?}"),
                None => panic!("sandbox closed"),
            }
        }
    }

    fn run(&mut self, hash: &str, function: &str, args: Value) -> Done {
        let id = self.submit(hash, function, args);
        loop {
            let done = self.next_done();
            if done.exec == id {
                return done;
            }
        }
    }
}

fn check(done: &Done, allow_failure: bool) {
    if let Outcome::Failed(f) = &done.outcome
        && !allow_failure
    {
        panic!("{} failed: {f:?}", done.exec);
    }
}

fn delivery(seed: u64) -> Value {
    let events: Vec<Value> = (0..5)
        .map(|i| {
            json!({
                "price": 1e-6 * (1.0 + ((seed + i) % 7) as f64 / 100.0),
                "amount": 1000 + (seed * 31 + i * 7) % 5000,
                "side": if (seed + i).is_multiple_of(2) { "buy" } else { "sell" },
                "trader": format!("Trader{}x", (seed * 13 + i) % 300),
            })
        })
        .collect();
    json!({ "kind": "events", "events": events })
}

fn scan_args(hours: i64, passes: u32, keep: bool) -> Value {
    json!({
        "mint": MINT,
        "sinceMs": H0 * HOUR_MS,
        "untilMs": (H0 + hours) * HOUR_MS,
        "passes": passes,
        "keepObjects": keep,
    })
}

fn spread(xs: &[f64]) -> Value {
    let mut v = xs.to_vec();
    json!({
        "median": median(&mut v),
        "p10": percentile(&mut v, 0.1),
        "p90": percentile(&mut v, 0.9),
        "first": xs.first(),
        "n": xs.len(),
    })
}

/// Executions of a sequential workload are tagged "after a recycle" when
/// the recycle counter moved since the previous one (the recycle runs
/// after the result: give it this long before the next submit; the wait
/// is in every mode, it does not count in the CPU time measured).
const SETTLE: Duration = Duration::from_millis(15);

fn child(workload: &str, dir: &std::path::Path, mode: &str) -> Value {
    let rss_idle = rss_bytes();
    let (ours, theirs) = UnixStream::pair().unwrap();
    let history: Arc<dyn funrun_proto::columns::HistoryReader> = Arc::new(history());
    let rss_history = rss_bytes();
    let config = config(mode);
    let stats = config.stats.clone();
    let tiering = config.tiering.clone();
    std::thread::spawn(move || funrun_sandbox::serve(theirs, history, config));
    let mut o = Orchestrator {
        stream: ours,
        next: 0,
        started: HashMap::new(),
        children: HashMap::new(),
        waits: Vec::new(),
    };
    match read_frame::<FromSandbox>(&mut o.stream).unwrap() {
        Some(FromSandbox::Ready { .. }) => {}
        other => panic!("expected Ready, got {other:?}"),
    }
    // RSS sampler.
    let peak = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (peak, stop) = (peak.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut samples = Vec::new();
            let t0 = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                let rss = rss_bytes();
                peak.fetch_max(rss, Ordering::Relaxed);
                samples.push((t0.elapsed().as_millis() as u64, rss >> 20));
                std::thread::sleep(Duration::from_millis(50));
            }
            samples
        })
    };
    let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
    let load_t0 = Instant::now();
    let bundle_name = workload.strip_prefix("start:").unwrap_or("fresh.js");
    o.load("fresh", &read(bundle_name));
    let load_ms = load_t0.elapsed().as_secs_f64() * 1e3;
    let cpu0 = process_cpu_ns();
    let t0 = Instant::now();
    let mut cpu = Vec::new();
    let mut wall = Vec::new();
    let mut extra = json!({});
    let mut executions = 0u64;
    let record = |d: &Done, cpu: &mut Vec<f64>, wall: &mut Vec<f64>| {
        cpu.push(d.usage.cpu_ms + d.usage.read_ms);
        wall.push(d.wall_ms);
    };
    // Sequential workloads: CPU of the executions right after a recycle
    // and of the others.
    let mut after_recycle: Vec<f64> = Vec::new();
    let mut kept: Vec<f64> = Vec::new();
    // Sequential runs all land on the same worker (the dispatcher reuses
    // the last one freed); its first execution is a cold start, apart.
    let mut seen = SandboxStats::get(&stats.recycles);
    let mut follows_recycle: Option<bool> = None;
    let mut tagged = |d: &Done| {
        let x = d.usage.cpu_ms + d.usage.read_ms;
        match follows_recycle {
            None => {}
            Some(true) => after_recycle.push(x),
            Some(false) => kept.push(x),
        }
        std::thread::sleep(SETTLE);
        let now = SandboxStats::get(&stats.recycles);
        follows_recycle = Some(now > seen);
        seen = now;
    };
    match workload {
        w if w.starts_with("start:") => {
            // Context start: `noop` when the program has it, else an unknown
            // function (it fails after bootstrap + bundle evaluation).
            let function = if bundle_name.starts_with("fresh") {
                "noop"
            } else {
                "__none"
            };
            for _ in 0..200 {
                let d = o.run("fresh", function, json!(null));
                check(&d, function == "__none");
                record(&d, &mut cpu, &mut wall);
                tagged(&d);
                executions += 1;
            }
        }
        "tiny" => {
            for i in 0..300 {
                let d = o.run("fresh", "onTrade", delivery(i));
                check(&d, false);
                record(&d, &mut cpu, &mut wall);
                tagged(&d);
                executions += 1;
            }
        }
        "medium" => {
            for _ in 0..12 {
                let d = o.run("fresh", "scan", scan_args(3, 2, false));
                check(&d, false);
                record(&d, &mut cpu, &mut wall);
                tagged(&d);
                executions += 1;
            }
            extra["cpu_each"] = json!(cpu);
        }
        "driver" => {
            let mut children_cpu = Vec::new();
            let mut driver_cpu = Vec::new();
            for _ in 0..3 {
                let id = o.submit(
                    "fresh",
                    "driver",
                    json!({ "rounds": 4, "k": 8, "mint": MINT, "sinceMs": H0 * HOUR_MS }),
                );
                loop {
                    let d = o.next_done();
                    check(&d, false);
                    executions += 1;
                    if d.child {
                        children_cpu.push(d.usage.cpu_ms + d.usage.read_ms);
                    } else if d.exec == id {
                        driver_cpu.push(d.usage.cpu_ms);
                        wall.push(d.wall_ms);
                        break;
                    }
                }
                o.children.clear();
            }
            cpu = children_cpu.clone();
            extra["driver_cpu_ms"] = json!(driver_cpu);
        }
        "rss8" => {
            // 8 streams for 20 s: a 1-3 hour scan keeping row objects, then 5
            // deliveries; then 3 s idle.
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut streams: HashMap<String, u64> = HashMap::new();
            for s in 0..8u64 {
                let id = o.submit("fresh", "scan", scan_args(1 + (s % 3) as i64, 1, true));
                streams.insert(id, 0);
            }
            while !streams.is_empty() {
                let d = o.next_done();
                check(&d, false);
                record(&d, &mut cpu, &mut wall);
                executions += 1;
                let step = streams.remove(&d.exec).unwrap() + 1;
                if Instant::now() < deadline {
                    let id = if step.is_multiple_of(6) {
                        o.submit("fresh", "scan", scan_args(1 + (step % 3) as i64, 1, true))
                    } else {
                        o.submit("fresh", "onTrade", delivery(step))
                    };
                    streams.insert(id, step);
                }
            }
            let rss_busy_end = rss_bytes();
            std::thread::sleep(Duration::from_secs(3));
            extra["rss_end_mib"] = json!(rss_busy_end >> 20);
            extra["rss_after_idle_mib"] = json!(rss_bytes() >> 20);
        }
        other => panic!("unknown workload {other}"),
    }
    let elapsed = t0.elapsed().as_secs_f64();
    let process_cpu_ms = (process_cpu_ns() - cpu0) as f64 / 1e6;
    stop.store(true, Ordering::Relaxed);
    let samples = sampler.join().unwrap();
    let recycles = SandboxStats::get(&stats.recycles);
    let per_recycle = |ns: u64| {
        if recycles > 0 {
            ns as f64 / 1e6 / recycles as f64
        } else {
            0.0
        }
    };
    let mut c = cpu.clone();
    let mut w = wall.clone();
    let mut ar = after_recycle.clone();
    let mut kp = kept.clone();
    let summary = json!({
        "cpu_ms_median": median(&mut c),
        "cpu_ms_p90": percentile(&mut c, 0.9),
        "cpu_after_recycle_median": median(&mut ar),
        "cpu_kept_median": median(&mut kp),
        "wall_ms_median": median(&mut w),
        "process_cpu_ms_per_exec": process_cpu_ms / executions.max(1) as f64,
        "recycles": recycles as f64,
        "recycle_cpu_ms": per_recycle(SandboxStats::get(&stats.recycle_cpu_ns)),
        "recycle_wall_ms": per_recycle(SandboxStats::get(&stats.recycle_wall_ns)),
        "sheds": SandboxStats::get(&stats.sheds) as f64,
        "trims": SandboxStats::get(&stats.trims) as f64,
        "rss_peak_mib": ((peak.load(Ordering::Relaxed).saturating_sub(rss_history)) >> 20) as f64,
        "load_ms": load_ms,
        "execs_per_s": executions as f64 / elapsed,
        "probes": TieringStats::get(&tiering.stats.probes) as f64,
        "runs_safe": TieringStats::get(&tiering.stats.runs_safe) as f64,
        "probe_unbilled_ms": TieringStats::get(&tiering.stats.probe_unbilled_us) as f64 / 1e3,
    });
    let mut value = json!({
        "workload": workload,
        "executions": executions,
        "cpu_ms": spread(&cpu),
        "wall_ms": spread(&wall),
        "summary": summary,
        "rss_idle_mib": rss_idle >> 20,
        "rss_history_mib": rss_history >> 20,
        "after_recycle_n": after_recycle.len(),
        "kept_n": kept.len(),
        "code_cache_hits": SandboxStats::get(&stats.cache_hits),
        "code_cache_rejected": SandboxStats::get(&stats.cache_rejected),
        "code_cache_misses": SandboxStats::get(&stats.cache_misses),
        "code_cache_refreshed": SandboxStats::get(&stats.cache_refreshed),
        "code_cache_bytes": funrun_sandbox::worker::code_cache_bytes(),
        "tiering": format!("{:?}", tiering.snapshot()),
        "rss_samples_mib": samples.iter().step_by(10).map(|s| s.1).collect::<Vec<_>>(),
    });
    if let (Some(v), Some(e)) = (value.as_object_mut(), extra.as_object()) {
        for (k, x) in e {
            v.insert(k.clone(), x.clone());
        }
    }
    o.send(&ToSandbox::Shutdown);
    value
}
