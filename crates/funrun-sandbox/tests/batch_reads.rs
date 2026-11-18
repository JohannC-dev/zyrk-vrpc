//! Batched history reads (`SandboxConfig::batch_reads`, `FUNRUN_BATCH_READS`):
//! in these programs, the same reads in the same order, with the same
//! results and errors on the same promises as with the switch off; and, one
//! test each, what user code can see change, the global order of reads
//! across tasks included (docs/READ_PATH.md section 4, "Garanti" / "Pas
//! garanti"; random programs: tests/batch_prop.rs).
mod common;
use common::*;
use funrun_proto::columns::{HistoryReader, ReadError, ReadRequest, ReadResult, Scope};
use funrun_proto::ipc::{FailureKind, Outcome, ToSandbox};
use funrun_proto::limits::ExecLimits;
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const WALLET: &str = "Wallet111111111111111111111111111111111111";
const H0: i64 = 498_192;
const MINTS: [&str; 5] = ["MintA", "MintB", "MintC", "MintD", "MintE"];

/// A reader that logs every call (and the hints), and can fail, sleep or
/// burn CPU in its reads.
#[derive(Default)]
struct Logged {
    inner: MemoryHistory,
    log: Mutex<Vec<String>>,
    sleep: Duration,
    burn: Duration,
}

fn key(r: &ReadRequest) -> String {
    match &r.scope {
        Scope::Token(m) | Scope::Wallet(m) => m.clone(),
    }
}

impl HistoryReader for Logged {
    fn read_hour(&self, r: &ReadRequest) -> ReadResult {
        let after = r
            .after_hour
            .map_or("-".to_string(), |h| (h - H0).to_string());
        self.log
            .lock()
            .unwrap()
            .push(format!("read {}@{after}", key(r)));
        std::thread::sleep(self.sleep);
        let clock = funrun_sandbox::watchdog::current_thread_clock();
        let start = funrun_sandbox::watchdog::clock_ns(clock);
        while funrun_sandbox::watchdog::clock_ns(clock) - start < self.burn.as_nanos() as u64 {
            std::hint::black_box(0);
        }
        if key(r) == "Bad" {
            return Err(ReadError {
                code: "history_unavailable".into(),
                message: "bad scope".into(),
                retry_after_ms: Some(5000),
            });
        }
        self.inner.read_hour(r)
    }
    fn hint_reads(&self, requests: &[ReadRequest]) {
        let keys: Vec<String> = requests.iter().map(key).collect();
        self.log
            .lock()
            .unwrap()
            .push(format!("hint {}", keys.join(",")));
    }
    fn token_totals(&self, mint: &str, quote: Option<&str>) -> Result<Value, ReadError> {
        self.log.lock().unwrap().push(format!("totals {mint}"));
        self.inner.token_totals(mint, quote)
    }
    fn token_info(&self, mint: &str) -> Result<Value, ReadError> {
        self.log.lock().unwrap().push(format!("info {mint}"));
        Ok(json!({ "mint": mint }))
    }
    fn volume_search(&self, params: &[(String, String)]) -> Result<Value, ReadError> {
        self.log.lock().unwrap().push("volume".into());
        self.inner.volume_search(params)
    }
}

fn reader(sleep: u64, burn: u64) -> Arc<Logged> {
    let mut inner = MemoryHistory::default();
    for m in MINTS {
        for h in 0..3 {
            inner.add_token(m, sample_batch(H0 + h, 2 + h as usize, WALLET, m));
        }
    }
    inner.totals.insert("MintA".into(), json!({ "trades": 1 }));
    inner.volume = Some(json!({ "items": [], "nextCursor": null }));
    Arc::new(Logged {
        inner,
        sleep: Duration::from_millis(sleep),
        burn: Duration::from_millis(burn),
        ..Logged::default()
    })
}

const W: &str = "{ sinceMs: 498192 * 3600000, untilMs: 498195 * 3600000 }";

fn program_text() -> String {
    let it = |k: &str| format!("ctx.data.tokenTrades({k}, {W})[Symbol.asyncIterator]()");
    let functions = format!(
        r#"
        all: async (ctx, a) => Promise.all(a.mints.map(async (m) => {{ const r = await {it_m}.next(); return r.done ? "end" : [m, r.value.hour - 498192, r.value.length]; }})),
        two: async (ctx, a) => Promise.all(a.mints.map(async (m) => {{ const i = {it_m}; const x = await i.next(); const y = await i.next(); return [x.value.hour - 498192, y.value.hour - 498192]; }})),
        tasks: async (ctx, a) => {{ const order = []; await Promise.all(a.mints.map(async (m) => {{ for await (const b of ctx.data.tokenTrades(m, {W})) order.push(m + (b.hour - 498192)); }})); return order; }},
        seq: async (ctx, a) => {{ const out = []; for (const m of a.mints) for await (const b of ctx.data.tokenTrades(m, {W})) out.push(m + (b.hour - 498192)); return out; }},
        sameIterator: async (ctx) => {{ {it_a}.next(); const i = {it_b}; const order = []; const ps = [i.next(), i.next(), i.return(7), i.next(), {it_c}.next()].map((p, k) => p.then((r) => order.push(k + ":" + (r.done ? "end" + (r.value ?? "") : r.value.hour - 498192)))); await Promise.all(ps); return order; }},
        pastEnd: async (ctx) => {{ {it_a}.next(); const i = {it_b}; const r = await Promise.all([1, 2, 3, 4, 5].map(() => i.next())); return r.map((x) => x.done ? "end" : x.value.hour - 498192); }},
        errors: async (ctx) => {{ const order = []; const r = await Promise.all(["MintA", "Bad", "MintC"].map((m) => {it_m}.next().then((x) => {{ order.push(m); return "ok" + x.value.length; }}, (e) => {{ order.push("E" + m); return e.code; }}))); return [r, order]; }},
        others: async (ctx) => {{ {it_a}.next(); const p = {it_b}.next(); const t = ctx.data.tokenTotals("MintA"); const i = ctx.data.tokenInfo("MintC"); const v = ctx.data.volumeSearch({{ q: 1 }})[Symbol.asyncIterator]().next(); const q = {it_c}.next(); await Promise.all([p, t, i, v, q]); return (await t).trades; }},
        badArgs: async (ctx) => {{ {it_a}.next(); const out = []; try {{ ctx.data.tokenTrades(1, {W}); }} catch (e) {{ out.push("threw " + e.code); }} await ctx.data.tokenTotals(5).catch((e) => out.push("rejected " + e.code)); return out; }},
        logs: async (ctx) => {{ {it_a}.next(); const p = {it_b}.next(); console.log("between"); await ctx.log("op"); await p; return 1; }},
        race: async (ctx) => {{ {it_a}.next(); const w = await Promise.race([{it_b}.next(), Promise.resolve("resolved")]); return typeof w === "string" ? w : "read"; }},
        raceFirst: async (ctx) => {{ const w = await Promise.race([{it_b}.next(), Promise.resolve("resolved")]); return typeof w === "string" ? w : "read"; }},
        pushOrder: async (ctx) => {{ const out = []; const cached = async (k) => k; await Promise.all([(async () => out.push((await {it_a}.next()).value.length))(), (async () => out.push((await {it_b}.next()).value.length))(), (async () => out.push(await cached("cached")))()]); return out; }},
        microtask: async (ctx) => {{ {it_a}.next(); const order = []; const p = {it_b}.next(); p.then(() => order.push("read")); Promise.resolve().then(() => order.push("other")); await p; return order; }},
        thenGetter: async (ctx) => {{ const c = {it_c}; let n = 0; Object.defineProperty(Object.prototype, "then", {{ configurable: true, get() {{ n++; c.next(); return undefined; }} }}); {it_a}.next(); try {{ await {it_b}.next(); }} catch (e) {{}} delete Object.prototype.then; return n > 0; }},
        thenGetterKept: async (ctx) => {{ const c = {it_c}; let n = 0; Object.defineProperty(Object.prototype, "then", {{ configurable: true, get() {{ n++; c.next(); return undefined; }} }}); {it_a}.next(); try {{ await {it_b}.next(); }} catch (e) {{}} return n > 0; }},
        acrossTasks: async (ctx) => {{ const o = {it_a}; const b = {it_b}; const y = {it_c}; const z = ctx.data.tokenTrades("MintD", {W})[Symbol.asyncIterator](); o.next(); await Promise.all([(async () => {{ await b.next(); await y.next(); }})(), (async () => {{ await 1; await z.next(); }})()]); return 1; }},
        resolvedAwait: async (ctx) => {{ const order = []; await Promise.all([(async () => {{ await {it_a}.next(); order.push("a"); }})(), (async () => {{ await {it_b}.next(); order.push("b"); }})(), (async () => {{ await 1; order.push("one"); }})()]); return order; }},
        "#,
        it_m = it("m"),
        it_a = it("\"MintA\""),
        it_b = it("\"MintB\""),
        it_c = it("\"MintC\""),
    );
    program(&functions)
}

/// Outcome, usage counters and the reader's log of one run.
struct Seen {
    outcome: Value,
    read_calls: u64,
    read_bytes: u64,
    host_ops: u64,
    log: Vec<String>,
}

fn outcome(o: &Outcome) -> Value {
    match o {
        Outcome::Ok(v) => v.clone(),
        Outcome::Failed(f) => json!({ "failed": f.code }),
    }
}

fn run(batch: bool, r: Arc<Logged>, function: &str, args: Value, limits: ExecLimits) -> Seen {
    let mut fake = Fake::with_config(
        r.clone(),
        SandboxConfig {
            workers: 1,
            batch_reads: batch,
            ..SandboxConfig::default()
        },
    );
    fake.load("p", &program_text()).unwrap();
    let ran = fake.run_limited("p", function, args, limits);
    Seen {
        outcome: outcome(&ran.outcome),
        read_calls: ran.usage.read_calls,
        read_bytes: ran.usage.read_bytes,
        host_ops: ran.usage.host_ops,
        log: r.log.lock().unwrap().clone(),
    }
}

fn both(function: &str, args: Value) -> (Seen, Seen) {
    let off = run(
        false,
        reader(0, 0),
        function,
        args.clone(),
        ExecLimits::default(),
    );
    let on = run(true, reader(0, 0), function, args, ExecLimits::default());
    (off, on)
}

fn reads(log: &[String]) -> Vec<String> {
    log.iter()
        .filter(|l| !l.starts_with("hint"))
        .cloned()
        .collect()
}

fn hints(log: &[String]) -> Vec<String> {
    log.iter()
        .filter(|l| l.starts_with("hint"))
        .cloned()
        .collect()
}

/// Same result, same reads in the same order, same usage.
fn same(function: &str, args: Value) -> (Seen, Seen) {
    let (off, on) = both(function, args);
    assert_eq!(off.outcome, on.outcome, "{function}");
    assert_eq!(reads(&off.log), reads(&on.log), "{function}");
    assert_eq!(
        (off.read_calls, off.read_bytes, off.host_ops),
        (on.read_calls, on.read_bytes, on.host_ops),
        "{function}"
    );
    assert!(hints(&off.log).is_empty(), "{function}: no hint when off");
    (off, on)
}

fn mints() -> Value {
    json!({ "mints": MINTS })
}

#[test]
fn concurrent_reads_are_one_batch_hinted_after_the_first_read() {
    let (_, on) = same("all", mints());
    assert_eq!(
        on.log,
        [
            "read MintA@-",
            "hint MintB,MintC,MintD,MintE",
            "read MintB@-",
            "read MintC@-",
            "read MintD@-",
            "read MintE@-"
        ]
    );
    let (_, on) = same("two", mints());
    assert_eq!(hints(&on.log).len(), 2, "{:?}", on.log);
    let (_, on) = same("tasks", mints());
    // One batch per round of the five tasks (the last round reads the ends).
    assert_eq!(hints(&on.log).len(), 4, "{:?}", on.log);
}

#[test]
fn sequential_code_never_waits_nor_hints() {
    let (_, on) = same("seq", mints());
    assert!(hints(&on.log).is_empty(), "{:?}", on.log);
    // A read alone in its turn is made in the call: it still wins a race.
    let (off, on) = same("raceFirst", json!({}));
    assert_eq!(off.outcome, json!("read"));
    assert!(hints(&on.log).is_empty());
}

#[test]
fn one_iterator_keeps_its_order_and_results() {
    let (off, on) = same("sameIterator", json!({}));
    assert_eq!(off.outcome, json!(["0:0", "1:1", "2:end7", "3:end", "4:0"]));
    // A later read of one iterator depends on the earlier: hinted once.
    assert_eq!(hints(&on.log), ["hint MintB,MintC"]);
    let (off, _) = same("pastEnd", json!({}));
    assert_eq!(off.outcome, json!([0, 1, 2, "end", "end"]));
}

#[test]
fn errors_settle_their_own_promise_in_call_order() {
    let (off, _) = same("errors", json!({}));
    assert_eq!(
        off.outcome,
        json!([
            ["ok2", "history_unavailable", "ok2"],
            ["MintA", "EBad", "MintC"]
        ])
    );
    let (off, _) = same("badArgs", json!({}));
    assert_eq!(
        off.outcome,
        json!(["threw invalid_argument", "rejected invalid_argument"])
    );
}

#[test]
fn totals_info_and_volume_keep_their_place_among_the_reads() {
    let (off, _) = same("others", json!({}));
    assert_eq!(
        reads(&off.log),
        [
            "read MintA@-",
            "read MintB@-",
            "totals MintA",
            "info MintC",
            "volume",
            "read MintC@-"
        ]
    );
    same("logs", json!({}));
}

#[test]
fn changed_orders_with_the_switch_on() {
    for (function, today, batched) in [
        // The read of the batch settles after a value already resolved.
        ("race", json!("read"), json!("resolved")),
        // A task awaiting no read overtakes a task awaiting a batched one.
        (
            "pushOrder",
            json!([2, 2, "cached"]),
            json!([2, "cached", 2]),
        ),
        // A microtask queued after the call runs before the read settles.
        (
            "microtask",
            json!(["read", "other"]),
            json!(["other", "read"]),
        ),
        // `await` of a resolved value resumes before a batched read.
        (
            "resolvedAwait",
            json!(["a", "b", "one"]),
            json!(["a", "one", "b"]),
        ),
    ] {
        let (off, on) = both(function, json!({}));
        assert_eq!(off.outcome, today, "{function} off");
        assert_eq!(on.outcome, batched, "{function} on");
        assert_eq!(reads(&off.log), reads(&on.log), "{function}");
    }
}

#[test]
fn read_bytes_limit_hits_the_same_read() {
    let limits = ExecLimits {
        read_bytes: 1_500,
        ..ExecLimits::default()
    };
    let off = run(false, reader(0, 0), "all", mints(), limits.clone());
    let on = run(true, reader(0, 0), "all", mints(), limits);
    assert_eq!(
        off.outcome,
        json!({ "failed": "read_limit" }),
        "{:?}",
        off.log
    );
    assert_eq!(off.outcome, on.outcome);
    assert_eq!(reads(&off.log), reads(&on.log));
    assert_eq!(
        (off.read_calls, off.read_bytes),
        (on.read_calls, on.read_bytes)
    );
}

#[test]
fn read_time_and_wall_limits_stop_a_batch_the_same_way() {
    let read_time = ExecLimits {
        read_ms: 60,
        ..ExecLimits::default()
    };
    // Read waits counted in the wall time (they are given back by default).
    let wall = ExecLimits {
        wall_ms: 250,
        read_wait_ms: 0,
        ..ExecLimits::default()
    };
    for (limits, sleep, burn, code) in [
        (read_time, 0, 25, "read_time_limit"),
        (wall, 100, 0, "wall_limit"),
    ] {
        let off = run(false, reader(sleep, burn), "all", mints(), limits.clone());
        let on = run(true, reader(sleep, burn), "all", mints(), limits);
        assert_eq!(off.outcome["failed"], code, "{:?}", off.log);
        assert_eq!(off.outcome, on.outcome);
        // Stopped at the same read, give or take the read in progress.
        let (a, b) = (reads(&off.log).len() as i64, reads(&on.log).len() as i64);
        assert!((a - b).abs() <= 1, "{:?} / {:?}", off.log, on.log);
    }
}

#[test]
fn cancel_stops_a_batch() {
    for batch in [false, true] {
        let r = reader(80, 0);
        let mut fake = Fake::with_config(
            r.clone(),
            SandboxConfig {
                workers: 1,
                batch_reads: batch,
                ..SandboxConfig::default()
            },
        );
        fake.load("p", &program_text()).unwrap();
        let request = fake.request("p", "all", mints(), ExecLimits::default());
        let started = Instant::now();
        let exec = fake.start(request);
        std::thread::sleep(Duration::from_millis(120));
        fake.send(&ToSandbox::Cancel { exec: exec.clone() });
        let ran = fake.finish(&exec);
        assert_eq!(
            ran.failure().kind,
            FailureKind::Cancelled,
            "{:?}",
            ran.outcome
        );
        // The read in progress ends, no other starts.
        assert!(
            reads(&r.log.lock().unwrap()).len() < MINTS.len(),
            "batch {batch}"
        );
        assert!(started.elapsed() < Duration::from_millis(1_000));
    }
}

#[test]
fn more_reads_than_one_slice_all_settle() {
    // The checkpoint makes every call it found, slice after slice of 64.
    for n in [63, 64, 65, 66, 130, 200] {
        let ms: Vec<&str> = (0..n).map(|i| MINTS[i % MINTS.len()]).collect();
        let (off, on) = same("all", json!({ "mints": ms }));
        assert_eq!(off.outcome.as_array().map(Vec::len), Some(n), "{n}");
        assert_eq!(reads(&on.log).len(), n, "{n}");
        // The first read is made in the call; the n - 1 others wait, hinted
        // 64 at a time (a slice of one read is not hinted).
        let sizes: Vec<usize> = hints(&on.log)
            .iter()
            .map(|h| h.split(',').count())
            .collect();
        let expected: Vec<usize> = (0..n - 1)
            .collect::<Vec<_>>()
            .chunks(64)
            .map(<[usize]>::len)
            .filter(|&k| k >= 2)
            .collect();
        assert_eq!(sizes, expected, "{n}");
    }
}

/// A `then` getter on Object.prototype that reads at each call: every
/// settlement of a read runs it. Off, the reads recurse until the stack
/// overflows (a rejection the program ignores) and the function ends; on, a
/// call made during a checkpoint goes to the next one, and past
/// `MAX_REENTRY` checkpoints in a row such calls are made at once, as off.
#[test]
fn reads_made_by_settlements_go_to_the_next_batch() {
    let limits = ExecLimits {
        cpu_ms: 3_000,
        wall_ms: 10_000,
        ..ExecLimits::default()
    };
    for function in ["thenGetter", "thenGetterKept"] {
        let off = run(false, reader(0, 0), function, json!({}), limits.clone());
        let on = run(true, reader(0, 0), function, json!({}), limits.clone());
        assert_eq!(off.outcome, json!(true), "{function} off");
        assert_eq!(on.outcome, json!(true), "{function} on");
    }
}

/// What is not kept across tasks: the global order of the reads (each
/// iterator keeps its own).
#[test]
fn order_of_reads_across_tasks_can_change() {
    let (off, on) = both("acrossTasks", json!({}));
    assert_eq!(off.outcome, on.outcome);
    let order = [
        "read MintA@-",
        "read MintB@-",
        "read MintC@-",
        "read MintD@-",
    ];
    assert_eq!(reads(&off.log), order);
    assert_eq!(
        reads(&on.log),
        [
            "read MintA@-",
            "read MintB@-",
            "read MintD@-",
            "read MintC@-"
        ]
    );
}

/// The process reads the switch from its environment (funrun clears it and
/// passes `FUNRUN_BATCH_READS` on: crates/funrun/tests/sandbox_env.rs).
#[test]
fn the_sandbox_process_follows_its_environment() {
    let probe = program("probe: async (ctx) => ctx.data.tokenTotals.constructor.name,");
    for (env, expected) in [
        (vec![], "AsyncFunction"),
        (vec![("FUNRUN_BATCH_READS", "off")], "AsyncFunction"),
        (vec![("FUNRUN_BATCH_READS", "yes")], "AsyncFunction"),
        (vec![("FUNRUN_BATCH_READS", "on")], "Function"),
        (vec![("FUNRUN_BATCH_READS", "1")], "Function"),
        (vec![("FUNRUN_BATCH_READS", " true ")], "Function"),
    ] {
        let mut fake = Fake::process_env(&[], &env);
        fake.load("p", &probe).unwrap();
        let ran = fake.run("p", "probe", json!({}));
        assert_eq!(outcome(&ran.outcome), json!(expected), "{env:?}");
    }
}
