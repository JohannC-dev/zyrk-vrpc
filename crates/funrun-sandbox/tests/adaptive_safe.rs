//! Adaptive Safe mode (`src/tiering.rs`) on a kept isolate (one worker):
//! what it learns, what it bills, and that off means no `SetPriority` call.
mod common;

use std::sync::Arc;

use common::*;
use funrun_sandbox::headroom::{MemoryConfig, SandboxStats};
use funrun_sandbox::tiering::{AdaptiveSafe, NormalReason, Phase, TierMode, TieringStats, Tuning};
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};

/// `scan`: one async function whose loops over typed-array batches are
/// OSR-compiled in each execution (the shape of the `scan` of
/// `bench/build-fresh.mjs`): Safe is faster. `many`: 300 medium-hot
/// functions, then a hot kernel (`hybrid` of `examples/adaptive_safe_bench.rs`):
/// Safe is far slower. `tiny`: an `onTrade`-sized handler.
fn bundle() -> String {
    let mut code = String::from(
        r#"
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
async function scan(batches, passes) {
  let rows = 0, crossings = 0, maxDrawdown = 0;
  const traders = new Set();
  const candles = new Map();
  for (const b of batches) {
    await null;
    const n = b.length;
    rows += n;
    for (let pass = 0; pass < passes; pass++) {
      let fast = 0, slow = 0, peak = 0, above = false;
      for (let i = 0; i < n; i++) {
        const tokens = b.tokenAmount[i];
        if (!(tokens > 0)) continue;
        const price = b.quoteAmount[i] / tokens;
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
  return { rows, traders: traders.size, candles: candles.size, crossings, maxDrawdown };
}
function hotKernel(arr) {
  let sum = 0, mx = 0;
  for (let i = 0; i < arr.length; i++) { const w = arr[i] * 1.01 - 0.005 * (i & 31); sum += w; if (w > mx) mx = w; }
  return sum + mx;
}
"#,
    );
    for i in 0..300 {
        code.push_str(&format!(
            "function f{i}(x, y) {{ let s = x + {i}; for (let j = 0; j < 4; j++) s = ((s * 3 + y + j) ^ {k}) & 0x7fffffff; return s; }}\n",
            k = (i * 17 + 5) & 255
        ));
    }
    code.push_str("const FNS = [");
    code.push_str(
        &(0..300)
            .map(|i| format!("f{i}"))
            .collect::<Vec<_>>()
            .join(","),
    );
    code.push_str("];\n");
    code + &program(
        r#"
        scan: async () => {
            const before = typeof globalThis.mark;
            globalThis.mark = 1;
            const batches = [];
            for (let h = 0; h < 3; h++) batches.push(batch(h, 50000));
            return { before, ...(await scan(batches, 2)) };
        },
        many: async () => {
            let acc = 0;
            for (let k = 0; k < FNS.length; k++) { const fn = FNS[k]; for (let c = 0; c < 1000; c++) acc = (acc + fn(c, acc & 15)) & 0x7fffffff; }
            const arr = new Float64Array(8000);
            for (let i = 0; i < arr.length; i++) arr[i] = (i % 97) * 0.13 + 1.0;
            for (let r = 0; r < 4000; r++) acc += hotKernel(arr);
            return acc;
        },
        tiny: async (ctx, args) => (args.q ?? 1) * 2,
        deep: async () => { const f = (n) => n === 0 ? 0 : 1 + f(n - 1); return f(1e7); },
        boom: async () => { function inner() { throw new Error("boom"); } inner(); }
        "#,
    )
}

fn sandbox(tiering: &Arc<AdaptiveSafe>) -> (Fake, Arc<SandboxStats>) {
    let stats = Arc::new(SandboxStats::default());
    let config = SandboxConfig {
        workers: 1,
        tiering: tiering.clone(),
        stats: stats.clone(),
        ..SandboxConfig::default()
    };
    let mut fake = Fake::with_config(Arc::new(MemoryHistory::default()), config);
    fake.load("b", &bundle()).unwrap();
    (fake, stats)
}

/// Runs `function` `n` times: (results, billed CPU, probe or not).
fn runs(fake: &mut Fake, t: &AdaptiveSafe, function: &str, n: usize) -> Vec<(Value, f64, bool)> {
    (0..n)
        .map(|_| {
            let probes = TieringStats::get(&t.stats.probes);
            let ran = fake.run("b", function, json!({}));
            let probe = TieringStats::get(&t.stats.probes) > probes;
            (ran.ok().clone(), ran.usage.cpu_ms, probe)
        })
        .collect()
}

#[test]
fn learns_safe_for_a_long_scan_and_normal_for_many_functions() {
    let tiering = Arc::new(AdaptiveSafe::new(true, Tuning::default()));
    let (mut fake, stats) = sandbox(&tiering);

    // Tiny: never probed, never Safe.
    for q in 0..20 {
        assert_eq!(fake.run("b", "tiny", json!({ "q": q })).ok(), &json!(q * 2));
    }
    assert_eq!(TieringStats::get(&tiering.stats.probes), 0);
    assert_eq!(TieringStats::get(&tiering.stats.set_priority_calls), 0);
    assert_eq!(tiering.phase("b", "tiny"), Some(Phase::Learning));

    // Many functions + hot kernel: Safe is far slower, the key stays Normal;
    // every probe is billed at most the Normal median.
    let many = runs(&mut fake, &tiering, "many", 30);
    assert!(many.windows(2).all(|w| w[0].0 == w[1].0));
    assert_eq!(
        tiering.phase("b", "many"),
        Some(Phase::Normal(NormalReason::SafeNotFaster)),
        "{:?}",
        tiering.snapshot()
    );
    let mut normal: Vec<f64> = many[1..].iter().filter(|r| !r.2).map(|r| r.1).collect();
    normal.sort_by(f64::total_cmp);
    let probes: Vec<f64> = many.iter().filter(|r| r.2).map(|r| r.1).collect();
    assert!(!probes.is_empty());
    assert!(
        probes.iter().all(|p| *p <= normal[normal.len() - 1]),
        "probes billed {probes:?}, Normal {normal:?}"
    );
    assert!(TieringStats::get(&tiering.stats.probe_unbilled_us) > 0);

    // Long scan in the same bundle: learns Safe, same results, fresh
    // context each time.
    let scan = runs(&mut fake, &tiering, "scan", 40);
    assert!(scan.windows(2).all(|w| w[0].0 == w[1].0));
    assert_eq!(scan[0].0["before"], json!("undefined"));
    assert_eq!(scan[0].0["rows"], json!(150_000));
    let view = tiering
        .snapshot()
        .into_iter()
        .find(|v| v.function == "scan")
        .unwrap();
    assert_eq!(view.phase, Phase::Safe, "{view:?}");
    assert!(view.learned_ratio.unwrap() <= 0.93, "{view:?}");
    // After learning, the scan runs Safe; the other keys keep their mode.
    let safe_runs = TieringStats::get(&tiering.stats.runs_safe);
    runs(&mut fake, &tiering, "scan", 2);
    assert_eq!(TieringStats::get(&tiering.stats.runs_safe), safe_runs + 2);
    let probes = TieringStats::get(&tiering.stats.probes);
    runs(&mut fake, &tiering, "many", 2);
    assert_eq!(fake.run("b", "tiny", json!({ "q": 2 })).ok(), &json!(4));
    assert_eq!(TieringStats::get(&tiering.stats.probes), probes);
    assert_eq!(TieringStats::get(&tiering.stats.decided_safe), 1);
    assert_eq!(SandboxStats::get(&stats.cache_rejected), 0);
    fake.shutdown();
}

/// Safe executions run their own copy of the bundle: compiled from the same
/// code cache, the same stack traces.
#[test]
fn the_safe_copy_keeps_stack_traces_and_the_code_cache() {
    let failure = |tiering: AdaptiveSafe| {
        let (mut fake, stats) = sandbox(&Arc::new(tiering));
        let failure = fake.run("b", "boom", json!({})).failure().clone();
        assert_eq!(fake.run("b", "tiny", json!({ "q": 3 })).ok(), &json!(6));
        assert_eq!(SandboxStats::get(&stats.cache_rejected), 0);
        assert!(SandboxStats::get(&stats.cache_hits) >= 1);
        fake.shutdown();
        failure
    };
    let normal = failure(AdaptiveSafe::new(false, Tuning::default()));
    let safe = failure(AdaptiveSafe::forced(TierMode::Safe));
    assert!(normal.message.contains("program.js:"), "{}", normal.message);
    assert_eq!(normal, safe);
}

#[test]
fn off_never_calls_set_priority() {
    let tiering = Arc::new(AdaptiveSafe::new(false, Tuning::default()));
    let (mut fake, _) = sandbox(&tiering);
    for function in ["tiny", "many", "scan", "many", "scan"] {
        for _ in 0..6 {
            fake.run("b", function, json!({})).ok();
        }
    }
    assert_eq!(TieringStats::get(&tiering.stats.set_priority_calls), 0);
    assert_eq!(TieringStats::get(&tiering.stats.probes), 0);
    assert!(tiering.snapshot().is_empty());
    fake.shutdown();
}

/// Isolates recycled after every execution (a 1 MiB cap): once the scan is
/// learned Safe, each new isolate is prewarmed with the bundle's Safe copy
/// too, so no execution compiles the bundle in its billed time.
#[test]
fn a_safe_key_survives_recycles_without_compiling_in_executions() {
    let tiering = Arc::new(AdaptiveSafe::new(true, Tuning::default()));
    let stats = Arc::new(SandboxStats::default());
    let config = SandboxConfig {
        workers: 1,
        memory: MemoryConfig {
            cap_bytes: 1 << 20,
            trim_percent: 0,
            shed_percent: 0,
            recycle_percent: 50,
        },
        tiering: tiering.clone(),
        stats: stats.clone(),
        ..SandboxConfig::default()
    };
    let mut fake = Fake::with_config(Arc::new(MemoryHistory::default()), config);
    fake.load("b", &bundle()).unwrap();
    for _ in 0..60 {
        fake.run("b", "scan", json!({})).ok();
        if tiering.phase("b", "scan") == Some(Phase::Safe) {
            break;
        }
    }
    assert_eq!(
        tiering.phase("b", "scan"),
        Some(Phase::Safe),
        "{:?}",
        tiering.snapshot()
    );
    // One more run (its after-run work prewarms the Safe copy), then none
    // compiles in its execution.
    fake.run("b", "scan", json!({})).ok();
    let compiled = SandboxStats::get(&stats.compiled_in_run);
    let recycles = SandboxStats::get(&stats.recycles);
    let safe_runs = TieringStats::get(&tiering.stats.runs_safe);
    for _ in 0..25 {
        assert_eq!(
            fake.run("b", "scan", json!({})).ok()["rows"],
            json!(150_000)
        );
    }
    assert!(SandboxStats::get(&stats.recycles) > recycles, "no recycle");
    assert_eq!(TieringStats::get(&tiering.stats.runs_safe), safe_runs + 25);
    assert_eq!(SandboxStats::get(&stats.compiled_in_run), compiled);
    assert_eq!(SandboxStats::get(&stats.cache_rejected), 0);
    fake.shutdown();
}

/// A kept isolate: the Safe copy is compiled after the decision, outside
/// the executions, and dropped once no key of the bundle runs Safe.
#[test]
fn the_safe_copy_is_compiled_after_runs_and_dropped_when_unused() {
    let tiering = Arc::new(AdaptiveSafe::new(true, Tuning::default()));
    let (mut fake, stats) = sandbox(&tiering);
    runs(&mut fake, &tiering, "many", 30);
    assert_eq!(
        tiering.phase("b", "many"),
        Some(Phase::Normal(NormalReason::SafeNotFaster))
    );
    // The probes of `many` got a Safe copy compiled after a run, dropped
    // after its decision; the scan gets it again the same way: never
    // inside an execution.
    let copies = TieringStats::get(&tiering.stats.safe_copies_compiled);
    assert!(copies >= 1);
    let compiled = SandboxStats::get(&stats.compiled_in_run);
    runs(&mut fake, &tiering, "scan", 40);
    assert_eq!(tiering.phase("b", "scan"), Some(Phase::Safe));
    assert!(TieringStats::get(&tiering.stats.safe_copies_compiled) > copies);
    runs(&mut fake, &tiering, "scan", 5);
    assert_eq!(SandboxStats::get(&stats.compiled_in_run), compiled);
    fake.shutdown();
}

/// Out of CPU in Safe: reported as a retryable infrastructure failure
/// (`safe_mode_limit`); in Normal the usual `cpu_limit`.
#[test]
fn a_safe_run_out_of_cpu_is_retryable() {
    let limits = funrun_proto::limits::ExecLimits {
        cpu_ms: 15,
        ..funrun_proto::limits::ExecLimits::default()
    };
    let failure = |tiering: AdaptiveSafe| {
        let (mut fake, _) = sandbox(&Arc::new(tiering));
        let f = fake
            .run_limited("b", "many", json!({}), limits.clone())
            .failure()
            .clone();
        fake.shutdown();
        f
    };
    let normal = failure(AdaptiveSafe::new(false, Tuning::default()));
    assert_eq!(normal.code, "cpu_limit");
    let safe = failure(AdaptiveSafe::forced(TierMode::Safe));
    assert_eq!(safe.code, "safe_mode_limit");
    assert_eq!(safe.kind, funrun_proto::ipc::FailureKind::Infrastructure);
}

/// Out of stack in Safe: `safe_mode_limit` too, billed nothing.
#[test]
fn a_safe_run_out_of_stack_is_retryable_and_free() {
    let (mut normal, _) = sandbox(&Arc::new(AdaptiveSafe::new(false, Tuning::default())));
    assert_eq!(
        normal.run("b", "deep", json!({})).failure().code,
        "stack_limit"
    );
    normal.shutdown();
    let (mut safe, _) = sandbox(&Arc::new(AdaptiveSafe::forced(TierMode::Safe)));
    let ran = safe.run("b", "deep", json!({}));
    assert_eq!(ran.failure().code, "safe_mode_limit");
    assert_eq!(ran.usage.cpu_ms, 0.0);
    safe.shutdown();
}
