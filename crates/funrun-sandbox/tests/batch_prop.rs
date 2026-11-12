//! Random programs run with batched reads off and on
//! (`SandboxConfig::batch_reads`): what docs/READ_PATH.md (section 4,
//! "Garanties") promises, checked on each program.
//!
//! - Every iterator used by one task only: the same reads of each scope in
//!   the same order, the same values and errors on each promise, the same
//!   task results, the same failures, the same `read_calls`/`host_ops`.
//! - Iterators shared by tasks (one task calls `return()` on an iterator
//!   another reads, tasks race on one iterator): only the task results
//!   (here, how many steps each task logged) and the failures are promised;
//!   the number of reads and the values a racing task sees may change.
//! - Neither: the global order of reads across tasks (counted, not checked).
//!
//! Bounded (a fixed seed, 300 programs per mode). Long mode:
//! `PROP_N=3600 cargo test -p funrun-sandbox --test batch_prop -- --ignored`
//! (`PROP_SEED` for another seed, `PROP_SHOW=1` prints each difference).
mod common;
use common::*;
use funrun_proto::columns::{HistoryReader, ReadError, ReadRequest, ReadResult, Scope};
use funrun_proto::ipc::Outcome;
use funrun_sandbox::memory::sample_batch;
use funrun_sandbox::{MemoryHistory, SandboxConfig};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const WALLET: &str = "Wallet111111111111111111111111111111111111";
const H0: i64 = 498_192;
const MINTS: usize = 10;
const W: &str = "{ sinceMs: 498192 * 3600000, untilMs: 498195 * 3600000 }";

#[derive(Default)]
struct Logged {
    inner: MemoryHistory,
    log: Mutex<Vec<String>>,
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
        if key(r).starts_with("Bad") {
            return Err(ReadError {
                code: "history_unavailable".into(),
                message: "bad".into(),
                retry_after_ms: None,
            });
        }
        self.inner.read_hour(r)
    }
    fn hint_reads(&self, _: &[ReadRequest]) {}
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

fn reader() -> Arc<Logged> {
    let mut inner = MemoryHistory::default();
    for m in 0..MINTS {
        for h in 0..3 {
            inner.add_token(
                &format!("M{m}"),
                sample_batch(H0 + h, 1 + h as usize, WALLET, "x"),
            );
        }
    }
    inner.totals.insert("M0".into(), json!({ "trades": 1 }));
    inner.volume = Some(json!({ "items": [], "nextCursor": null }));
    Arc::new(Logged {
        inner,
        ..Logged::default()
    })
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// One random program: tasks run in parallel, each a random list of steps
/// (reads awaited or not, `return()`, races, logs, state and storage ops,
/// totals, info, volume pages, bad arguments, a throw). `shared`: a task may
/// use any iterator; otherwise task `t` owns iterators `t` and `t + tasks`.
fn make(rng: &mut Rng, shared: bool) -> String {
    let n_tasks = 1 + rng.below(5) as usize;
    let n_it = if shared {
        2 + rng.below(6) as usize
    } else {
        2 * n_tasks
    };
    let its: Vec<String> = (0..n_it)
        .map(|i| {
            let m = if rng.below(8) == 0 {
                format!("Bad{i}")
            } else {
                format!("M{}", i % MINTS)
            };
            format!("ctx.data.tokenTrades(\"{m}\", {W})[Symbol.asyncIterator]()")
        })
        .collect();
    let mut tasks = Vec::new();
    for t in 0..n_tasks {
        let pick = |rng: &mut Rng| {
            if shared {
                rng.below(n_it as u64) as usize
            } else {
                t + n_tasks * rng.below(2) as usize
            }
        };
        let mut body = String::new();
        for _ in 0..1 + rng.below(8) {
            let i = pick(rng);
            let s = match rng.below(16) {
                0..=2 => format!(
                    "try {{ const r = await rec({i}, its[{i}].next()); T[{t}].push('{i}:' + (r.done ? 'end' : r.value.hour - 498192)); }} catch (e) {{ T[{t}].push('{i}:E' + e.code); }}"
                ),
                3 => format!("rec({i}, its[{i}].next()).catch(() => {{}});"),
                4 => format!(
                    "{}rec({i}, its[{i}].return(9)).catch(() => {{}});",
                    if rng.below(2) == 0 { "await " } else { "" }
                ),
                5 => format!(
                    "await Promise.race([rec({i}, its[{i}].next()).catch(() => null), Promise.resolve(0)]);"
                ),
                6 => format!("await ctx.log('l{t}'); T[{t}].push('log');"),
                7 => format!("console.log('c{t}');"),
                8 => format!(
                    "try {{ await ctx.state.get('{}'); T[{t}].push('sg'); }} catch (e) {{ T[{t}].push('E' + e.code); }}",
                    if rng.below(2) == 0 { "a" } else { "missing" }
                ),
                9 => format!(
                    "T[{t}].push('tot' + JSON.stringify(await ctx.data.tokenTotals('M{}')));",
                    rng.below(2)
                ),
                10 => format!("T[{t}].push('info' + (await ctx.data.tokenInfo('M{i}')).mint);"),
                11 => "await null;".to_string(),
                12 => format!(
                    "await ctx.data.tokenTotals(5).catch((e) => T[{t}].push('E' + e.code));"
                ),
                13 => format!(
                    "{{ const v = await ctx.data.volumeSearch({{ q: 1 }})[Symbol.asyncIterator]().next(); T[{t}].push('vol' + v.done); }}"
                ),
                14 => {
                    let (j, k) = (pick(rng), pick(rng));
                    format!(
                        "{{ const rs = await Promise.all([{i}, {j}, {k}].map((x) => rec(x, its[x].next()).then((r) => r.done ? 'end' : r.value.hour - 498192, (e) => 'E'))); T[{t}].push('all' + rs.join(',')); }}"
                    )
                }
                _ => format!("await ctx.storage.short.head('k{t}'); T[{t}].push('sh');"),
            };
            body.push_str(&s);
            body.push('\n');
        }
        if rng.below(10) == 0 {
            body.push_str(&format!(
                "if (T[{t}].length >= 0) throw new Error('boom{t}');\n"
            ));
        }
        tasks.push(format!("async () => {{ {body} return T[{t}].length; }}"));
    }
    format!(
        "async (ctx) => {{ const its = [{}]; const L = its.map(() => []); const T = [{}];
        const rec = (i, p) => p.then((r) => {{ L[i].push(r.done ? 'end' + (r.value ?? '') : r.value.hour - 498192); return r; }}, (e) => {{ L[i].push('E' + e.code); throw e; }});
        const res = await Promise.allSettled([{}].map((f) => f()));
        return {{ L, T, res: res.map((r) => r.status === 'fulfilled' ? r.value : 'E' + (r.reason && (r.reason.code || r.reason.message))) }}; }}",
        its.join(", "),
        vec!["[]"; n_tasks].join(", "),
        tasks.join(",\n"),
    )
}

struct Seen {
    outcome: Value,
    /// Reads, totals, info and volume calls, in the order made.
    log: Vec<String>,
    read_calls: u64,
    host_ops: u64,
}

fn run_all(batch: bool, functions: &[String]) -> Vec<Seen> {
    let r = reader();
    let mut fake = Fake::with_config(
        r.clone(),
        SandboxConfig {
            workers: 1,
            batch_reads: batch,
            ..SandboxConfig::default()
        },
    );
    let text: String = functions
        .iter()
        .enumerate()
        .map(|(k, f)| format!("f{k}: {f},\n"))
        .collect();
    fake.load("p", &program(&text)).unwrap();
    (0..functions.len())
        .map(|k| {
            r.log.lock().unwrap().clear();
            let ran = fake.run("p", &format!("f{k}"), json!({}));
            Seen {
                outcome: match &ran.outcome {
                    Outcome::Ok(v) => v.clone(),
                    Outcome::Failed(f) => json!({ "failed": f.code, "message": f.message }),
                },
                log: r.log.lock().unwrap().clone(),
                read_calls: ran.usage.read_calls,
                host_ops: ran.usage.host_ops,
            }
        })
        .collect()
}

/// The log of each scope (every iterator reads its own: `read M3`), and of
/// each other call (`totals M0`, `volume`…).
fn by_scope(log: &[String]) -> BTreeMap<String, Vec<String>> {
    let mut m = BTreeMap::<String, Vec<String>>::new();
    for l in log {
        let k = l.split('@').next().unwrap_or("").to_string();
        m.entry(k).or_default().push(l.clone());
    }
    m
}

#[derive(Debug, Default)]
struct Counts {
    global_order: usize,
    reads: usize,
    values: usize,
    task_logs: usize,
}

fn check(n: usize, seed: u64, shared: bool) -> Counts {
    let mut rng = Rng(seed);
    let functions: Vec<String> = (0..n).map(|_| make(&mut rng, shared)).collect();
    let off = run_all(false, &functions);
    let on = run_all(true, &functions);
    let mut c = Counts::default();
    let mut broken = Vec::new();
    for (k, (a, b)) in off.iter().zip(&on).enumerate() {
        let show = |what: &str| {
            if std::env::var("PROP_SHOW").is_ok() {
                eprintln!(
                    "=== f{k} {what}\n{}\nOFF {}\n{:?}\nON  {}\n{:?}",
                    functions[k], a.outcome, a.log, b.outcome, b.log
                );
            }
        };
        let mut promised = |ok: bool, what: &str| {
            if !ok {
                show(what);
                broken.push(format!("f{k}: {what}"));
            }
        };
        // Promised in every program: failures and task results.
        promised(
            a.outcome.get("failed") == b.outcome.get("failed"),
            "failure",
        );
        if a.outcome.get("failed").is_some() {
            continue;
        }
        promised(a.outcome["res"] == b.outcome["res"], "task results");
        if a.log != b.log {
            c.global_order += 1;
        }
        if a.outcome["T"] != b.outcome["T"] {
            c.task_logs += 1;
        }
        if by_scope(&a.log) != by_scope(&b.log)
            || (a.read_calls, a.host_ops) != (b.read_calls, b.host_ops)
        {
            c.reads += 1;
        }
        if a.outcome["L"] != b.outcome["L"] {
            c.values += 1;
        }
        if !shared {
            // One task per iterator: everything but the global order.
            promised(by_scope(&a.log) == by_scope(&b.log), "reads of a scope");
            promised(a.outcome["L"] == b.outcome["L"], "values of an iterator");
            promised(a.outcome["T"] == b.outcome["T"], "task log");
            promised(
                (a.read_calls, a.host_ops) == (b.read_calls, b.host_ops),
                "usage",
            );
        }
    }
    eprintln!("programs {n} seed {seed:#x} shared {shared}: {c:?}");
    assert!(broken.is_empty(), "{}", broken.join("\n"));
    c
}

const SEED: u64 = 0x1234_5678_9abc_def1;

#[test]
fn one_task_per_iterator_keeps_everything_but_the_global_order() {
    let c = check(300, SEED, false);
    // The global order of reads does change across tasks (5-8 % of programs).
    assert!(c.global_order > 0, "{c:?}");
}

#[test]
fn shared_iterators_keep_results_and_failures() {
    check(300, SEED, true);
}

#[test]
#[ignore = "long: thousands of programs"]
fn long_mode() {
    let n = std::env::var("PROP_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3_600);
    let seed = std::env::var("PROP_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(SEED);
    check(n, seed, false);
    check(n, seed ^ 0x5eed, true);
}
