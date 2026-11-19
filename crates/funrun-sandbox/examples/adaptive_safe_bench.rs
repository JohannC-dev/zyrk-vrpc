//! Adaptive Safe mode (`src/tiering.rs`) against today, on synthetic
//! workloads run through the in-process sandbox (8 workers, cap 2 GiB,
//! recycling at 50 %, as production).
//!
//! ```text
//! cargo build --release -p funrun-sandbox --example adaptive_safe_bench
//! taskset -c 2-5 target/release/examples/adaptive_safe_bench [rounds] [workloads,...] [modes,...]
//! ```
//! Modes: `off` (today: no `SetPriority` call), `on` (learned), `safe`
//! (every execution Safe, to see what Safe alone does). Each (mode,
//! workload) runs in its own child process, modes rotated between rounds,
//! the CPU pressure (`some avg10`) printed before each child.
//!
//! Per child: [`RUNS`] sequential executions; `steady` = median CPU of the
//! last [`STEADY`] (after learning), `learn_ms` = real CPU of the first
//! `RUNS - STEADY` (probes included at their measured cost, not the billed
//! one), compared between modes in the summary.
use std::collections::BTreeMap;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use funrun_proto::ipc::{ExecutionMeta, FromSandbox, Outcome, RunRequest, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::frame::{read_frame, write_frame};
use funrun_sandbox::headroom::{MemoryConfig, SandboxStats};
use funrun_sandbox::tiering::{AdaptiveSafe, TierMode, TieringStats, Tuning};
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};

const GIB: u64 = 1 << 30;
const RUNS: usize = 24;
const STEADY: usize = 12;
const WORKLOADS: &str =
    "osr_scan,hot_scan,poly_hot,adv_300x1000,adv_50x3000,hybrid,poly_deopt,tiny";

fn wrap(prefix: &str, body: &str) -> String {
    format!(
        "{prefix}\nvar __app = (() => {{ const functions = {{ bench: async () => {{ {body} }} }}; return {{ default: {{ __zyrkSdk: \"0.2\", functions }} }}; }})();"
    )
}

fn many(n: usize, salt: usize) -> String {
    let mut p = String::new();
    for i in 0..n {
        p.push_str(&format!(
            "function f{i}(x, y) {{ let s = x + {i}; for (let j = 0; j < 4; j++) s = ((s * 3 + y + j) ^ {k}) & 0x7fffffff; return s; }}\n",
            k = (i * salt + 5) & 255
        ));
    }
    p.push_str("const FNS = [");
    p.push_str(
        &(0..n)
            .map(|i| format!("f{i}"))
            .collect::<Vec<_>>()
            .join(","),
    );
    p.push_str("];\n");
    p
}

const CALLS: &str = "let acc = 0; for (let k = 0; k < FNS.length; k++) { const fn = FNS[k]; for (let c = 0; c < CALLS_N; c++) acc = (acc + fn(c, acc & 15)) & 0x7fffffff; }";

/// A long scan loop over row objects (the shape of swr-pipeline `onWorker`:
/// one function, rows of a few shapes, state in a map).
pub const HOT_SCAN: &str = r#"
function makeRows(n) {
  const rows = [];
  for (let i = 0; i < n; i++) {
    const r = { t: i * 1000, q: 10 + (i & 63), p: 1 + ((i * 7) & 31) * 0.01, side: i & 1, who: i % 97 };
    if (i % 3 === 0) r.extra = i;
    if (i % 5 === 0) r.tag = "x";
    rows.push(r);
  }
  return rows;
}
function scan(rows, state) {
  let fast = 0, slow = 0, peak = 0, crossings = 0, maxDd = 0, above = false;
  for (let i = 0; i < rows.length; i++) {
    const r = rows[i];
    const p = r.p * (r.side ? 1.001 : 0.999);
    fast = fast === 0 ? p : fast + 0.2 * (p - fast);
    slow = slow === 0 ? p : slow + 0.02 * (p - slow);
    const now = fast > slow;
    if (now !== above) crossings++;
    above = now;
    if (p > peak) peak = p;
    const dd = peak > 0 ? 1 - p / peak : 0;
    if (dd > maxDd) maxDd = dd;
    const s = state.get(r.who);
    if (s === undefined) state.set(r.who, { n: 1, vol: r.q * p });
    else { s.n++; s.vol += r.q * p; }
  }
  return crossings + maxDd;
}
"#;

/// The `scan` of `bench/build-fresh.mjs` (`fresh.js`) without the history:
/// one async function, its loops over typed-array batches OSR-compiled in
/// each execution (fresh context). Safe wins here.
pub const OSR_SCAN: &str = r#"
function batch(h, n) {
  const b = { hour: h, length: n, timeMs: new Float64Array(n), tokenAmount: new Float64Array(n), quoteAmount: new Float64Array(n), trader: new Int32Array(n) };
  let price = 1e-6, seed = h * 7919 + 1;
  for (let i = 0; i < n; i++) {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    price *= 1 + ((seed % 1000) / 1000 - 0.5) * 0.01;
    const tokens = 1 + (seed % 1000000);
    b.timeMs[i] = h * 3600000 + i * 72; b.tokenAmount[i] = tokens; b.quoteAmount[i] = tokens * price; b.trader[i] = seed % 300;
  }
  return b;
}
const BATCHES = [];
for (let h = 0; h < 3; h++) BATCHES.push(batch(h, 50000));
async function scan(passes) {
  let rows = 0, notional = 0, volume = 0, crossings = 0, maxDrawdown = 0;
  const traders = new Set();
  const candles = new Map();
  for (const b of BATCHES) {
    await null;
    const n = b.length;
    rows += n;
    for (let pass = 0; pass < passes; pass++) {
      let fast = 0, slow = 0, peak = 0, above = false;
      for (let i = 0; i < n; i++) {
        const tokens = b.tokenAmount[i];
        const quote = b.quoteAmount[i];
        if (!(tokens > 0)) continue;
        const price = quote / tokens;
        notional += quote; volume += tokens;
        fast = fast === 0 ? price : fast + 0.2 * (price - fast);
        slow = slow === 0 ? price : slow + 0.02 * (price - slow);
        const now = fast > slow;
        if (now !== above) crossings++;
        above = now;
        if (price > peak) peak = price;
        const dd = peak > 0 ? 1 - price / peak : 0;
        if (dd > maxDrawdown) maxDrawdown = dd;
      }
    }
    for (let i = 0; i < n; i++) {
      traders.add(b.trader[i] + b.hour * 1e6);
      const minute = Math.floor(b.timeMs[i] / 6e4);
      const tokens = b.tokenAmount[i];
      const price = tokens > 0 ? b.quoteAmount[i] / tokens : 0;
      const c = candles.get(minute);
      if (!c) candles.set(minute, { o: price, h: price, l: price, c: price, v: tokens });
      else { if (price > c.h) c.h = price; if (price < c.l) c.l = price; c.c = price; c.v += tokens; }
    }
  }
  let up = 0;
  for (const c of candles.values()) if (c.c >= c.o) up++;
  return { rows, vwap: notional / Math.max(volume, 1e-9), traders: traders.size, candles: candles.size, up, crossings, maxDrawdown };
}
"#;

fn bundle(workload: &str) -> String {
    match workload {
        "osr_scan" => wrap(OSR_SCAN, "return await scan(2);"),
        "hot_scan" => wrap(
            HOT_SCAN,
            "const rows = makeRows(60000); let t = 0; for (let r = 0; r < 20; r++) { const st = new Map(); t += scan(rows, st); } return t;",
        ),
        "adv_300x1000" => wrap(
            &many(300, 17),
            &(CALLS.replace("CALLS_N", "1000") + " return acc;"),
        ),
        "adv_50x3000" => wrap(
            &many(50, 19),
            &(CALLS.replace("CALLS_N", "3000") + " return acc;"),
        ),
        "hybrid" => wrap(
            &(many(300, 17)
                + r#"
function hotKernel(arr) {
  let sum = 0, mx = 0;
  for (let i = 0; i < arr.length; i++) { const v = arr[i]; const w = v * 1.01 - 0.005 * (i & 31); sum += w; if (w > mx) mx = w; }
  return sum + mx;
}
"#),
            &(CALLS.replace("CALLS_N", "1000")
                + " const arr = new Float64Array(8000); for (let i = 0; i < arr.length; i++) arr[i] = (i % 97) * 0.13 + 1.0; for (let r = 0; r < 4000; r++) acc += hotKernel(arr); return acc;"),
        ),
        "poly_hot" => wrap(
            r#"
function score(o, k) { return o.a * 1.1 + o.b * 0.7 + (k & 7); }
const SHAPES = [{ a: 1, b: 2 }, { a: 1, b: 2, c: 3 }, { a: 1, b: 2, d: 4 }, { a: 1, b: 2, e: 5 }, { a: 1, b: 2, f: 6 }, { a: 1, b: 2, g: 7 }];
"#,
            "let s = 0; for (let i = 0; i < 600000; i++) s += score(SHAPES[i % 6], i); return s;",
        ),
        "poly_deopt" => wrap(
            r#"
function score(o) { return o.a * 1.1 + o.b * 0.7; }
const S0 = { a: 1, b: 2 }; const S1 = { b: 2, a: 1, c: 3 }; const S2 = { a: 1, x: 9, b: 2 }; const S3 = { y: 4, a: 1, b: 2 }; const S4 = { a: 1, b: 2, z: 5, w: 6 };
"#,
            "let s = 0; for (let i = 0; i < 600000; i++) { const o = i < 5000 ? S0 : (i < 10000 ? S1 : (i < 15000 ? S2 : (i % 2 === 0 ? S3 : S4))); s += score(o); } return s;",
        ),
        // An onTrade-like handler: tiny.
        "tiny" => wrap(
            "function fee(q, p) { return q * p * 0.01; }",
            "let s = 0; for (let i = 0; i < 200; i++) s += fee(i, 1.5); return s;",
        ),
        other => panic!("unknown workload {other}"),
    }
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmHWM:"))
                .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok())
        })
        .unwrap_or(0)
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
    xs.sort_by(f64::total_cmp);
    let m = xs.len() / 2;
    if xs.len() % 2 == 1 {
        xs[m]
    } else {
        (xs[m - 1] + xs[m]) / 2.0
    }
}

fn child(workload: &str, mode: &str) -> Value {
    let tiering = Arc::new(match mode {
        "off" => AdaptiveSafe::new(false, Tuning::default()),
        "on" => AdaptiveSafe::new(true, Tuning::default()),
        "safe" => AdaptiveSafe::forced(TierMode::Safe),
        other => panic!("unknown mode {other}"),
    });
    let stats = Arc::new(SandboxStats::default());
    let config = SandboxConfig {
        workers: 8,
        memory: MemoryConfig {
            cap_bytes: 2 * GIB,
            trim_percent: 75,
            shed_percent: 95,
            recycle_percent: 50,
        },
        stats: stats.clone(),
        tiering: tiering.clone(),
        ..SandboxConfig::default()
    };
    let (mut ours, theirs) = UnixStream::pair().unwrap();
    let history: Arc<dyn funrun_proto::columns::HistoryReader> = Arc::new(MemoryHistory::default());
    std::thread::spawn(move || funrun_sandbox::serve(theirs, history, config));
    match read_frame::<FromSandbox>(&mut ours).unwrap() {
        Some(FromSandbox::Ready { .. }) => {}
        other => panic!("expected Ready, got {other:?}"),
    }
    write_frame(
        &mut ours,
        &ToSandbox::Load {
            code_hash: workload.into(),
            code: bundle(workload),
        },
    )
    .unwrap();
    match read_frame::<FromSandbox>(&mut ours).unwrap() {
        Some(FromSandbox::Loaded { result: Ok(_), .. }) => {}
        other => panic!("load failed: {other:?}"),
    }
    let mut billed = Vec::new();
    let mut results = Vec::new();
    for i in 0..RUNS {
        let request = RunRequest {
            execution: ExecutionMeta {
                id: format!("exec-{i}"),
                workflow: "wf".into(),
                program: workload.into(),
                version: "v1".into(),
                attempt: 1,
            },
            code_hash: workload.into(),
            function: "bench".into(),
            args: json!({}),
            limits: ExecLimits::default(),
        };
        write_frame(&mut ours, &ToSandbox::Run(Box::new(request))).unwrap();
        match read_frame::<FromSandbox>(&mut ours).unwrap() {
            Some(FromSandbox::Done { outcome, usage, .. }) => {
                match outcome {
                    Outcome::Ok(v) => results.push(v),
                    Outcome::Failed(f) => panic!("{workload} {mode}: {f:?}"),
                }
                billed.push(usage.cpu_ms);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    assert!(
        results.windows(2).all(|w| w[0] == w[1]),
        "{workload}: results differ"
    );
    write_frame(&mut ours, &ToSandbox::Shutdown).unwrap();
    let unbilled = TieringStats::get(&tiering.stats.probe_unbilled_us) as f64 / 1e3;
    let learn: f64 = billed[..RUNS - STEADY].iter().sum::<f64>() + unbilled;
    let mut steady = billed[RUNS - STEADY..].to_vec();
    let phase = tiering
        .snapshot()
        .first()
        .map_or("-".to_string(), |v| format!("{:?}", v.phase));
    json!({
        "steady": median(&mut steady),
        "learn_ms": learn,
        "billed_learn_ms": billed[..RUNS - STEADY].iter().sum::<f64>(),
        "unbilled_ms": unbilled,
        "probes": TieringStats::get(&tiering.stats.probes),
        "set_priority_calls": TieringStats::get(&tiering.stats.set_priority_calls),
        "phase": phase,
        "peak_rss_mib": rss_kib() as f64 / 1024.0,
        "cache_rejected": SandboxStats::get(&stats.cache_rejected),
        "cpu": billed,
    })
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("--child") {
        println!("RESULT {}", child(&args[2], &args[3]));
        return;
    }
    let rounds: usize = args.get(1).map_or(3, |r| r.parse().unwrap());
    let workloads: Vec<String> = args
        .get(2)
        .map_or(WORKLOADS, String::as_str)
        .split(',')
        .map(String::from)
        .collect();
    let modes: Vec<String> = args
        .get(3)
        .map_or("off,on,safe", String::as_str)
        .split(',')
        .map(String::from)
        .collect();
    let exe = std::env::current_exe().unwrap();
    let mut all: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
    for workload in &workloads {
        for round in 0..rounds {
            for k in 0..modes.len() {
                let mode = &modes[(k + round) % modes.len()];
                let p0 = psi();
                let out = std::process::Command::new(&exe)
                    .args(["--child", workload, mode])
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&out.stdout);
                let Some(line) = stdout.lines().find_map(|l| l.strip_prefix("RESULT ")) else {
                    eprintln!(
                        "{workload} {mode}: no result\n{}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                    continue;
                };
                let v: Value = serde_json::from_str(line).unwrap();
                println!(
                    "r{round} {workload:13} {mode:5} psi {p0:5.2} steady {:8.2} ms learn {:8.1} ms (billed {:8.1}) probes {} setprio {} {} rss {:.0} MiB",
                    v["steady"].as_f64().unwrap(),
                    v["learn_ms"].as_f64().unwrap(),
                    v["billed_learn_ms"].as_f64().unwrap(),
                    v["probes"],
                    v["set_priority_calls"],
                    v["phase"].as_str().unwrap_or(""),
                    v["peak_rss_mib"].as_f64().unwrap(),
                );
                all.entry((workload.clone(), mode.clone()))
                    .or_default()
                    .push(v);
            }
        }
    }
    println!("\n== medians over {rounds} rounds ==");
    println!(
        "{:13} {:>10} {:>10} {:>10} {:>8} {:>8} {:>12} {:>9} {:>9}",
        "workload",
        "off ms",
        "on ms",
        "safe ms",
        "on/off",
        "safe/off",
        "learn on-off",
        "rss off",
        "rss on"
    );
    for workload in &workloads {
        let get = |m: &str, k: &str| {
            let mut xs: Vec<f64> = all
                .get(&(workload.clone(), m.to_string()))
                .map(|vs| vs.iter().filter_map(|v| v[k].as_f64()).collect())
                .unwrap_or_default();
            median(&mut xs)
        };
        let off = get("off", "steady");
        let on = get("on", "steady");
        let safe = get("safe", "steady");
        println!(
            "{:13} {:>10.2} {:>10.2} {:>10.2} {:>+7.1}% {:>+7.1}% {:>+10.1}ms {:>9.0} {:>9.0}",
            workload,
            off,
            on,
            safe,
            (on / off - 1.0) * 100.0,
            (safe / off - 1.0) * 100.0,
            get("on", "learn_ms") - get("off", "learn_ms"),
            get("off", "peak_rss_mib"),
            get("on", "peak_rss_mib"),
        );
    }
}
