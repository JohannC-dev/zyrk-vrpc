//! Every limit of `ExecLimits`, with its stable code and `FailureKind`.
mod common;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use funrun_proto::columns::{HistoryReader, ReadError, ReadRequest, ReadResult};
use funrun_proto::ipc::FailureKind;
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::MemoryHistory;
use funrun_sandbox::memory::sample_batch;
use serde_json::json;

const WALLET: &str = "Wallet111111111111111111111111111111111111";
const H0: i64 = 498_192;

fn sandbox(functions: &str) -> Fake {
    let mut history = MemoryHistory::default();
    for h in 0..20 {
        history.add_wallet(WALLET, sample_batch(H0 + h, 1000, WALLET, "Mint"));
    }
    let mut fake = Fake::in_process(history, 1);
    fake.load("p", &program(functions)).unwrap();
    fake
}

fn assert_limit(ran: &Ran, code: &str) {
    let f = ran.failure();
    assert_eq!(
        (f.kind, f.code.as_str()),
        (FailureKind::Limit, code),
        "{f:?}"
    );
}

#[test]
fn cpu_limit_stops_busy_loops() {
    let mut fake = sandbox(
        r#"spin: async () => { for (;;) {} },
           spinCatch: async () => { for (;;) { try { for (;;) {} } catch {} } },
           microtasks: async () => { for (;;) await null; },
           afterOp: async (ctx) => { await ctx.log(1); for (;;) {} }"#,
    );
    for function in ["spin", "spinCatch", "microtasks", "afterOp"] {
        let started = Instant::now();
        let ran = fake.run_limited("p", function, json!({}), small_limits());
        assert_limit(&ran, "cpu_limit");
        assert!(
            ran.usage.cpu_ms >= 300.0 && ran.usage.cpu_ms < 600.0,
            "{function}: {:?}",
            ran.usage
        );
        assert!(started.elapsed().as_millis() < 2_000, "{function}");
    }
    // The isolate is still usable.
    let mut ok = sandbox("fine: async () => 1");
    assert_eq!(ok.run("p", "fine", json!({})).ok(), &json!(1));
}

#[test]
fn waiting_does_not_spend_cpu_but_wall_time_is_bounded() {
    let mut fake = sandbox(r#"wait: async (ctx) => ctx.state.get("never")"#);
    let limits = ExecLimits {
        cpu_ms: 50,
        wall_ms: 400,
        ..ExecLimits::default()
    };
    let request = fake.request("p", "wait", json!({}), limits);
    let exec = fake.start(request);
    let started = Instant::now();
    let ran = fake.finish_with(&exec, |_| None);
    assert_limit(&ran, "wall_limit");
    assert!(started.elapsed().as_millis() >= 400);
    assert!(ran.usage.cpu_ms < 50.0);
}

#[test]
fn heap_limit_fails_the_execution_not_the_sandbox() {
    let mut fake = sandbox(
        r#"grow: async () => { const keep = []; for (;;) keep.push({ a: Math.random(), b: [1, 2, 3] }); },
           strings: async () => { let s = "x"; const keep = []; for (;;) { keep.push(s + Math.random()); } },
           after: async () => "alive""#,
    );
    let limits = ExecLimits {
        heap_bytes: 64 << 20,
        ..ExecLimits::default()
    };
    for function in ["grow", "strings"] {
        let ran = fake.run_limited("p", function, json!({}), limits.clone());
        assert_limit(&ran, "memory_limit");
        assert!(ran.usage.peak_heap_bytes > 32 << 20, "{:?}", ran.usage);
    }
    assert_eq!(
        fake.run_limited("p", "after", json!({}), limits).ok(),
        &json!("alive")
    );
}

#[test]
fn array_buffers_are_budgeted() {
    // Array buffer contents live outside the V8 heap; the sandbox allocator
    // caps them at `heap_bytes` and V8 then stops the execution.
    let mut fake = sandbox(
        r#"buffers: async () => {
            const keep = [];
            try { for (;;) keep.push(new ArrayBuffer(16 << 20)); } catch (e) { return [e instanceof RangeError, keep.length]; }
        },
        after: async () => new ArrayBuffer(1 << 20).byteLength"#,
    );
    let limits = ExecLimits {
        heap_bytes: 64 << 20,
        ..ExecLimits::default()
    };
    let ran = fake.run_limited("p", "buffers", json!({}), limits.clone());
    assert_limit(&ran, "memory_limit");
    assert!(ran.usage.peak_heap_bytes >= 48 << 20, "{:?}", ran.usage);
    assert_eq!(
        fake.run_limited("p", "after", json!({}), limits).ok(),
        &json!(1 << 20)
    );
}

#[test]
fn input_and_output_are_bounded() {
    let mut fake =
        sandbox(r#"echo: async (_ctx, args) => args, big: async () => "x".repeat(70000)"#);
    let input = fake.run("p", "echo", json!("x".repeat(40_000)));
    assert_limit(&input, "input_limit");
    let output = fake.run("p", "big", json!({}));
    assert_limit(&output, "output_limit");
    assert_eq!(
        fake.run("p", "echo", json!({ "ok": 1 })).ok(),
        &json!({ "ok": 1 })
    );
}

#[test]
fn read_bytes_limit_is_catchable_then_sticky() {
    let since = H0 * 3_600_000;
    let w = format!(
        "{{ sinceMs: {since}, untilMs: {} }}",
        since + 20 * 3_600_000
    );
    let mut fake = sandbox(&format!(
        r#"catchIt: async (ctx) => {{
            let hours = 0, code;
            try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) hours++; }} catch (e) {{ code = e.code; }}
            let again;
            try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{}} }} catch (e) {{ again = e.code; }}
            return {{ hours, code, again }};
        }},
        leave: async (ctx) => {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) {{}} }}"#
    ));
    let limits = ExecLimits {
        read_bytes: 500_000,
        ..ExecLimits::default()
    };
    let ran = fake.run_limited("p", "catchIt", json!({}), limits.clone());
    assert_eq!(
        ran.ok(),
        &json!({ "hours": 3, "code": "read_limit", "again": "read_limit" })
    );
    let left = fake.run_limited("p", "leave", json!({}), limits);
    assert_limit(&left, "read_limit");
    assert!(left.usage.read_bytes > 500_000);
}

/// A reader that burns `burn` of CPU on the calling thread per call, like
/// zstd decompression of the hour blocks of an active wallet.
struct SlowHistory {
    inner: MemoryHistory,
    burn: Duration,
}

fn burn_cpu(duration: Duration) {
    let clock = funrun_sandbox::watchdog::current_thread_clock();
    let start = funrun_sandbox::watchdog::clock_ns(clock);
    let mut x = 0u64;
    while funrun_sandbox::watchdog::clock_ns(clock) - start < duration.as_nanos() as u64 {
        x = std::hint::black_box(x.wrapping_mul(31).wrapping_add(7));
    }
}

impl HistoryReader for SlowHistory {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult {
        burn_cpu(self.burn);
        self.inner.read_hour(request)
    }
    fn token_totals(
        &self,
        mint: &str,
        quote: Option<&str>,
    ) -> Result<serde_json::Value, ReadError> {
        burn_cpu(self.burn);
        self.inner.token_totals(mint, quote)
    }
    fn volume_search(&self, params: &[(String, String)]) -> Result<serde_json::Value, ReadError> {
        burn_cpu(self.burn);
        self.inner.volume_search(params)
    }
}

fn slow_sandbox(functions: &str, burn_ms: u64) -> Fake {
    let mut inner = MemoryHistory::default();
    for h in 0..20 {
        inner.add_wallet(WALLET, sample_batch(H0 + h, 100, WALLET, "Mint"));
    }
    inner.totals.insert("Mint".into(), json!({ "trades": 1 }));
    let history = SlowHistory {
        inner,
        burn: Duration::from_millis(burn_ms),
    };
    let mut fake = Fake::with_reader(Arc::new(history), 1);
    fake.load("p", &program(functions)).unwrap();
    fake
}

fn hours_reader(hours: i64) -> String {
    let since = H0 * 3_600_000;
    let w = format!(
        "{{ sinceMs: {since}, untilMs: {} }}",
        since + hours * 3_600_000
    );
    format!(
        r#"read: async (ctx) => {{
            let hours = 0;
            for await (const b of ctx.data.walletTrades("{WALLET}", {w})) hours++;
            return hours;
        }},
        catchIt: async (ctx) => {{
            let hours = 0;
            try {{ for await (const b of ctx.data.walletTrades("{WALLET}", {w})) hours++; }}
            catch (e) {{ return ["caught", e.code]; }}
            return hours;
        }},
        totals: async (ctx) => {{ await ctx.data.tokenTotals("Mint"); return 1; }}"#
    )
}

#[test]
fn guest_cpu_excludes_history_read_time() {
    // 4 hours × 200 ms of reader CPU: 800 ms of reads under a 300 ms CPU limit.
    let mut fake = slow_sandbox(&hours_reader(4), 200);
    let ran = fake.run_limited("p", "read", json!({}), small_limits());
    assert_eq!(ran.ok(), &json!(4), "{:?}", ran.usage);
    assert!(ran.usage.read_ms >= 800.0, "{:?}", ran.usage);
    assert!(ran.usage.cpu_ms < 150.0, "{:?}", ran.usage);
    assert_eq!(ran.usage.read_calls, 5, "{:?}", ran.usage);
    let ran = fake.run_limited("p", "totals", json!({}), small_limits());
    assert_eq!(ran.ok(), &json!(1));
    assert!(ran.usage.read_ms >= 200.0, "{:?}", ran.usage);
    assert!(ran.usage.cpu_ms < 100.0, "{:?}", ran.usage);
}

#[test]
fn read_time_limit_stops_the_execution() {
    let mut fake = slow_sandbox(&hours_reader(20), 100);
    let limits = ExecLimits {
        read_ms: 350,
        ..small_limits()
    };
    for function in ["read", "catchIt"] {
        let started = Instant::now();
        let ran = fake.run_limited("p", function, json!({}), limits.clone());
        assert_limit(&ran, "read_time_limit");
        // The read in progress finishes, then the watchdog stops it.
        assert!(
            ran.usage.read_ms > 350.0 && ran.usage.read_ms < 600.0,
            "{function}: {:?}",
            ran.usage
        );
        assert!(ran.usage.cpu_ms < 150.0, "{function}: {:?}", ran.usage);
        assert!(started.elapsed().as_millis() < 2_000, "{function}");
    }
    // The next execution starts with a fresh read clock.
    let ran = fake.run_limited("p", "totals", json!({}), limits);
    assert_eq!(ran.ok(), &json!(1));
}

/// A `tokenTradesMany` read stops between its token reads once the read
/// time is used up: not after every token's first read (64 here, 1.3 s).
#[test]
fn read_time_limit_stops_a_many_tokens_read_between_its_reads() {
    let since = H0 * 3_600_000;
    let mut fake = slow_sandbox(
        &format!(
            r#"many: async (ctx) => {{
                const tokens = Array.from({{ length: 64 }}, (_, i) => "Nope" + i);
                let n = 0;
                for await (const b of ctx.data.tokenTradesMany({{ tokens, sinceMs: {since}, untilMs: {} }})) n++;
                return n;
            }}"#,
            since + 4 * 3_600_000
        ),
        20,
    );
    let limits = ExecLimits {
        read_ms: 200,
        ..small_limits()
    };
    let started = Instant::now();
    let ran = fake.run_limited("p", "many", json!({}), limits);
    assert_limit(&ran, "read_time_limit");
    assert!(ran.usage.read_ms < 500.0, "{:?}", ran.usage);
    assert!(started.elapsed().as_millis() < 1_000);
}

/// A reader that waits `wait` per call without spending CPU, like a cold
/// read of a busy disk (or the read queue).
struct WaitingHistory {
    inner: MemoryHistory,
    wait: Duration,
}

impl HistoryReader for WaitingHistory {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult {
        std::thread::sleep(self.wait);
        self.inner.read_hour(request)
    }
    fn token_totals(
        &self,
        mint: &str,
        quote: Option<&str>,
    ) -> Result<serde_json::Value, ReadError> {
        std::thread::sleep(self.wait);
        self.inner.token_totals(mint, quote)
    }
    fn volume_search(&self, params: &[(String, String)]) -> Result<serde_json::Value, ReadError> {
        std::thread::sleep(self.wait);
        self.inner.volume_search(params)
    }
}

fn waiting_sandbox(functions: &str, wait_ms: u64) -> Fake {
    let mut inner = MemoryHistory::default();
    for h in 0..20 {
        inner.add_wallet(WALLET, sample_batch(H0 + h, 100, WALLET, "Mint"));
    }
    let history = WaitingHistory {
        inner,
        wait: Duration::from_millis(wait_ms),
    };
    let mut fake = Fake::with_reader(Arc::new(history), 1);
    fake.load("p", &program(functions)).unwrap();
    fake
}

/// Reads 20 hours (+ the final `null`), then waits for `ctx.state.get` if
/// asked to (an op the test answers late, or never).
fn reads_then(wait_after: bool) -> String {
    let since = H0 * 3_600_000;
    let w = format!(
        "{{ sinceMs: {since}, untilMs: {} }}",
        since + 20 * 3_600_000
    );
    format!(
        r#"read: async (ctx) => {{
            let hours = 0;
            for await (const b of ctx.data.walletTrades("{WALLET}", {w})) hours++;
            {}
            return hours;
        }}"#,
        if wait_after {
            r#"await ctx.state.get("late");"#
        } else {
            ""
        }
    )
}

#[test]
fn history_read_waits_do_not_count_in_the_wall_limit() {
    // 21 reads × 150 ms of waiting (≈ 3.2 s) under a 1.2 s wall limit.
    let mut fake = waiting_sandbox(&reads_then(false), 150);
    let limits = ExecLimits {
        wall_ms: 1_200,
        ..small_limits()
    };
    let started = Instant::now();
    let ran = fake.run_limited("p", "read", json!({}), limits.clone());
    assert_eq!(ran.ok(), &json!(20), "{:?}", ran.usage);
    // Measured as before: the whole wall time, and the reads' CPU only.
    assert!(ran.usage.wall_ms >= 3_000.0, "{:?}", ran.usage);
    assert!(started.elapsed() >= Duration::from_millis(3_000));
    assert!(ran.usage.read_ms < 500.0, "{:?}", ran.usage);
    // The orchestrator was told before the deadline moved: increasing
    // totals, the last one close to the whole wait.
    let waits: Vec<u64> = fake.read_waits.iter().map(|(_, w)| *w).collect();
    assert!(waits.windows(2).all(|w| w[0] < w[1]), "{waits:?}");
    assert!(*waits.last().unwrap() >= 2_500, "{waits:?}");
    assert!(fake.read_waits.iter().all(|(e, _)| e == "exec-1"));

    // With `read_wait_ms: 0` reads count, as before.
    let ran = fake.run_limited(
        "p",
        "read",
        json!({}),
        ExecLimits {
            read_wait_ms: 0,
            ..limits
        },
    );
    assert_limit(&ran, "wall_limit");
    assert!(ran.usage.wall_ms < 1_600.0, "{:?}", ran.usage);
}

#[test]
fn waits_other_than_reads_still_count_in_the_wall_limit() {
    // ≈ 3.2 s of reads, then an op answered never: stopped about 1.2 s of
    // wall time after the start, not counting the reads.
    let mut fake = waiting_sandbox(&reads_then(true), 150);
    let limits = ExecLimits {
        wall_ms: 1_200,
        ..small_limits()
    };
    let request = fake.request("p", "read", json!({}), limits);
    let exec = fake.start(request);
    let started = Instant::now();
    let ran = fake.finish_with(&exec, |_| None);
    assert_limit(&ran, "wall_limit");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(3_500) && elapsed < Duration::from_millis(5_500),
        "{elapsed:?}"
    );
    assert!(ran.usage.cpu_ms < 150.0, "{:?}", ran.usage);
}

#[test]
fn read_waits_given_back_are_capped() {
    // 3.2 s of reads, at most 1 s of it given back: stopped at ≈ 1.2 + 1 s.
    let mut fake = waiting_sandbox(&reads_then(false), 150);
    let limits = ExecLimits {
        wall_ms: 1_200,
        read_wait_ms: 1_000,
        ..small_limits()
    };
    let ran = fake.run_limited("p", "read", json!({}), limits);
    assert_limit(&ran, "wall_limit");
    assert!(
        ran.usage.wall_ms >= 2_100.0 && ran.usage.wall_ms < 2_800.0,
        "{:?}",
        ran.usage
    );
    assert_eq!(fake.read_waits.last().unwrap().1, 1_000);
}

#[test]
fn read_wait_given_back_per_call_is_capped() {
    // 21 reads × 150 ms, but at most 50 ms of each given back: 100 ms a
    // read counts, ≈ 2.1 s over the 1.2 s wall limit (a hung reader is
    // stopped by the wall limit, not after the whole `read_wait_ms`).
    let mut fake = waiting_sandbox(&reads_then(false), 150);
    let limits = ExecLimits {
        wall_ms: 1_200,
        read_call_wait_ms: 50,
        ..small_limits()
    };
    let ran = fake.run_limited("p", "read", json!({}), limits);
    assert_limit(&ran, "wall_limit");
    assert!(ran.usage.wall_ms < 2_200.0, "{:?}", ran.usage);
    let given_back = fake.read_waits.last().map_or(0, |(_, w)| *w);
    assert!(given_back <= 21 * 50, "{:?}", fake.read_waits);
}

#[test]
fn host_operation_count_is_bounded() {
    let mut fake = sandbox(
        r#"many: async (ctx) => { let n = 0; try { for (;;) { await ctx.log(n); n++; } } catch (e) { return [n, e.code]; } },
           leave: async (ctx) => { for (;;) await ctx.log(0); },
           chatty: async () => { for (let i = 0; i < 100; i++) console.log(i); return 1; }"#,
    );
    let limits = ExecLimits {
        host_ops: 20,
        ..ExecLimits::default()
    };
    let ran = fake.run_limited("p", "many", json!({}), limits.clone());
    assert_eq!(ran.ok(), &json!([20, "op_limit"]));
    assert_eq!(ran.ops.len(), 20);
    assert_limit(
        &fake.run_limited("p", "leave", json!({}), limits.clone()),
        "op_limit",
    );
    // console calls beyond the limit are dropped, not fatal.
    let chatty = fake.run_limited("p", "chatty", json!({}), limits);
    assert_eq!(chatty.ok(), &json!(1));
    assert_eq!(chatty.ops.len(), 20);
}

#[test]
fn stack_overflow_is_a_limit_when_uncaught() {
    let mut fake = sandbox(
        r#"deep: async () => { const f = (n) => f(n + 1) + 1; return f(0); },
           caught: async () => { const f = (n) => f(n + 1) + 1; try { return f(0); } catch (e) { return e instanceof RangeError; } }"#,
    );
    assert_limit(&fake.run("p", "deep", json!({})), "stack_limit");
    assert_eq!(fake.run("p", "caught", json!({})).ok(), &json!(true));
}

#[test]
fn loading_runs_top_level_code_under_a_cpu_limit() {
    let mut fake = Fake::in_process(MemoryHistory::default(), 1);
    let started = Instant::now();
    let failure = fake
        .load("loop", "for (;;) {}")
        .expect_err("an endless top level must not load");
    assert_eq!(failure.code, "invalid_program");
    assert!(failure.message.contains("cpu_limit"), "{failure:?}");
    assert!(started.elapsed().as_millis() < 3_000);
    // The sandbox keeps loading other bundles.
    fake.load("ok", &program("f: async () => 1")).unwrap();
    assert_eq!(fake.run("ok", "f", json!({})).ok(), &json!(1));
}

/// CPU time (ms) of V8's own background threads in this process.
fn v8_background_cpu_ms() -> f64 {
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    let mut total = 0.0;
    for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
        if !comm.starts_with("V8 ") {
            continue;
        }
        let stat = std::fs::read_to_string(task.path().join("stat")).unwrap_or_default();
        // Fields after the `(comm)`: utime and stime are the 12th and 13th.
        let rest = stat.rsplit_once(')').map_or("", |(_, r)| r);
        let fields: Vec<&str> = rest.split_whitespace().collect();
        let time: f64 = fields[11..13]
            .iter()
            .map(|f| f.parse::<f64>().unwrap())
            .sum();
        total += time / ticks * 1e3;
    }
    total
}

#[test]
fn garbage_collection_and_compilation_run_on_the_measured_thread() {
    // Background GC and JIT threads would escape `cpu_ms` (about 40% of the
    // CPU of this function): V8 runs with `--single-threaded` and a platform
    // without a worker pool, so all of it lands on the worker thread.
    let mut fake = sandbox(
        r#"churn: async () => {
            let keep = [];
            let sum = 0;
            const hot = (o) => o.a * 2 + o.b.length;
            for (let i = 0; i < 3e6; i++) {
              const o = { a: i, b: "x" + (i % 100), c: [i, i + 1] };
              sum += hot(o);
              keep.push(o);
              if (keep.length > 2e5) keep = [];
            }
            return sum > 0;
        }"#,
    );
    let before = v8_background_cpu_ms();
    let ran = fake.run("p", "churn", json!({}));
    let background = v8_background_cpu_ms() - before;
    assert_eq!(ran.ok(), &json!(true));
    assert!(ran.usage.cpu_ms > 50.0, "{:?}", ran.usage);
    assert!(
        background == 0.0,
        "V8 background threads used {background} ms for {} ms on the worker",
        ran.usage.cpu_ms
    );
}
