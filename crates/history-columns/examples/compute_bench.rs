//! `ctx.compute` on a real store: checks against the reference (each token
//! read as `ctx.data` reads it) and measures.
//!
//! ```text
//! compute_bench check STORE SINCE UNTIL [--threads T] [--plans FILE]
//! compute_bench run STORE PLAN.json [--threads T] [--cold] [--now MS] [--print N] [--dump FILE]
//! compute_bench reference STORE PLAN.json [--threads T] [--cold] [--now MS]
//! ```
//!
//! - `check`: the use-case plans (or those of FILE, a JSON array) over
//!   `[SINCE, UNTIL)` in ms, compute against the reference, row by row.
//! - `run`: one call of a plan (file or inline JSON), one JSON line: thread
//!   CPU of the call, wall time, hours by source, rows, CPU pressure before
//!   and after.
//! - `reference`: the same plan over token reads (today's way, in Rust:
//!   a JavaScript loop over `ctx.data` costs ~6 % more).
//! - `--cold`: drops the page cache of the store's files first
//!   (`posix_fadvise DONTNEED`): use it on a copy of a store, never on one
//!   that others read.
#[path = "../tests/reference/mod.rs"]
mod reference;

use anyhow::{Context, Result, bail};
use funrun_proto::columns::HistoryReader;
use funrun_proto::compute::{self as pc, Budget, Column, Control, Plan};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

fn opt<'a>(a: &'a [String], k: &str) -> Option<&'a str> {
    a.iter()
        .position(|x| x == k)
        .and_then(|i| a.get(i + 1))
        .map(String::as_str)
}

fn pressure() -> Value {
    let p = std::fs::read_to_string("/proc/pressure/cpu").unwrap_or_default();
    let avg10 = p
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().find(|w| w.starts_with("avg10=")))
        .and_then(|w| w[6..].parse::<f64>().ok());
    json!(avg10)
}

/// `read_bytes` and `rchar` of `/proc/self/io`: bytes this process made the
/// disk read (page cache misses), and bytes it asked for.
fn proc_io() -> (u64, u64) {
    let t = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let get = |k: &str| {
        t.lines()
            .find_map(|l| l.strip_prefix(k))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    };
    (get("read_bytes:"), get("rchar:"))
}

/// SHA-256 of everything a call returns but its timings: each result's
/// rows (JSON lines), length, skipped, completeness, coverage and counts.
fn digest(r: &[pc::ComputeResult]) -> String {
    use sha2::Digest;
    let mut h = sha2::Sha256::new();
    for x in r {
        let mut rows = Vec::new();
        x.jsonl(0, usize::MAX, &mut rows);
        h.update(&rows);
        let s = &x.stats;
        h.update(
            json!([
                x.length,
                x.skipped,
                x.complete,
                x.coverage,
                x.keys,
                x.measures,
                s.hours,
                s.derived_hours,
                s.sealed_hours,
                s.open_hours,
                s.passes,
                s.trades,
                s.groups
            ])
            .to_string(),
        );
    }
    format!("{:x}", h.finalize())
}

fn process_cpu_ms() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: plain call into a local.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |v: libc::timeval| v.tv_sec as f64 * 1e3 + v.tv_usec as f64 / 1e3;
    t(u.ru_utime) + t(u.ru_stime)
}

/// Drops the page cache of every file under `dir`.
fn drop_cache(dir: &Path) -> Result<()> {
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let p = e.path();
        if e.file_type()?.is_dir() {
            drop_cache(&p)?;
        } else if let Ok(f) = std::fs::File::open(&p) {
            // SAFETY: valid descriptor, whole file.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
    Ok(())
}

fn plans_of(text: &str, now: i64) -> Result<Vec<Plan>> {
    let v: Value = if text.trim_start().starts_with(['{', '[']) {
        serde_json::from_str(text)?
    } else {
        serde_json::from_str(&std::fs::read_to_string(text)?)?
    };
    pc::parse(&v, now).map_err(|e| anyhow::anyhow!("{e}"))
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.parse().ok())
}

/// Largest resident set of the process so far, MiB.
fn max_rss_mib() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: plain call into a local.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    u.ru_maxrss as f64 / 1024.0
}

fn call(
    reader: &ColumnsReader,
    plans: &[Plan],
    threads: usize,
    now: i64,
) -> Result<(Vec<pc::ComputeResult>, u64)> {
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let control = Control {
        budget: Budget {
            threads,
            cpu_ns: 3600 * 1_000_000_000,
            trades: 10_000_000_000,
            // `COMPUTE_BENCH_MEMORY_MB`, `COMPUTE_BENCH_ROWS`: the budget
            // of a call (estimate against RSS: `peak_estimate_mib`).
            memory_bytes: env_u64("COMPUTE_BENCH_MEMORY_MB").map_or(4 << 30, |m| m << 20),
            result_rows: env_u64("COMPUTE_BENCH_ROWS").map_or(pc::MAX_RESULT_ROWS, |r| r as usize),
        },
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now,
    };
    let r = reader
        .compute_plans(plans, &control)
        .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
    Ok((r, cpu.load(std::sync::atomic::Ordering::Relaxed)))
}

/// The mints with token rows on the days of `[since, until)`.
fn mints(dir: &Path, since: i64, until: i64) -> Result<Vec<String>> {
    let s = token_history::thp2::Store::open(dir)?;
    let layout = token_history::thp2::TokenLayout::of(&s.db)?;
    let (d0, d1) = (since / 86_400_000 - 1, until / 86_400_000 + 1);
    let mut ids = std::collections::BTreeSet::new();
    for p in layout.places() {
        let mut st = s.db.prepare(&format!(
            "SELECT DISTINCT mint FROM {} WHERE day BETWEEN ?1 AND ?2",
            p.blocks
        ))?;
        for id in st.query_map([d0, d1], |r| r.get::<_, u32>(0))? {
            ids.insert(id?);
        }
    }
    let ids: Vec<u32> = ids.into_iter().collect();
    Ok(s.addresses(&ids)?.into_iter().map(|(_, a)| a).collect())
}

fn use_cases(since: i64, until: i64) -> Value {
    let h = 3_600_000;
    json!([
        {"range": {"since": since, "until": until}, "created": {"since": since, "until": until - 2 * h}, "allowPartial": true,
         "groupBy": ["token"],
         "measures": {"early": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 300_000}}},
                      "next": {"sum": "quoteAmount", "where": {"ageMs": {"gte": 300_000, "lt": 3_900_000}}},
                      "earlyBuyers": {"countDistinct": "trader", "where": {"side": "buy", "ageMs": {"lt": 300_000}}}},
         "having": {"early": {"gt": 0}}},
        {"range": {"since": until - 15 * 60_000, "until": until}, "groupBy": ["token"], "allowPartial": true,
         "measures": {"volume": {"sum": "quoteAmount"}, "buyers": {"countDistinct": "trader", "where": {"side": "buy"}}},
         "having": {"buyers": {"gte": 30}}, "top": {"by": "volume", "n": 20}},
        {"range": {"since": since, "until": until}, "created": {"since": since, "until": until - h}, "allowPartial": true,
         "with": {"outcome": {"measures": {"vol1h": {"sum": "quoteAmount", "where": {"ageMs": {"lt": h}}}}}},
         "where": {"side": "buy", "ageMs": {"lt": 30_000}}, "groupBy": ["trader"],
         "measures": {"sniped": {"countDistinct": "token"}, "winners": {"countDistinct": "token", "where": {"outcome.vol1h": {"gt": 100}}}},
         "having": {"sniped": {"gte": 5}}, "orderBy": [{"by": "winners", "desc": true}, {"by": "sniped", "desc": true}], "limit": 1000},
        {"range": {"since": since, "until": until}, "created": {"since": since, "until": until - 600_000}, "allowPartial": true,
         "where": {"isCreator": true, "ageMs": {"lt": 600_000}}, "groupBy": ["token"],
         "measures": {"bought": {"sum": "tokenRaw", "where": {"side": "buy"}}, "sold": {"sum": "tokenRaw", "where": {"side": "sell"}},
                      "soldShare": {"ratio": ["sold", "bought"]}},
         "having": {"soldShare": {"gte": 0.8}}},
        {"range": {"since": since, "until": until}, "allowPartial": true, "groupBy": ["token", {"time": "1m"}],
         "measures": {"trades": {"count": true}, "volume": {"sum": "quoteRaw"}}, "having": {"trades": {"gte": 50}}},
        {"range": {"since": since, "until": until}, "allowPartial": true, "groupBy": [{"time": "1h"}],
         "measures": {"tokens": {"countDistinct": "token"}, "traders": {"countDistinct": "trader"}, "volume": {"sum": "quoteAmount"},
                      "avg": {"avg": "quoteAmount"}, "first": {"first": "execPrice"}, "last": {"last": "timeMs"}}}
    ])
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs())
}

fn check(dir: &Path, a: &[String]) -> Result<()> {
    let since: i64 = a[0].parse()?;
    let until: i64 = a[1].parse()?;
    let threads: usize = opt(a, "--threads").map_or(Ok(4), str::parse)?;
    let plans = match opt(a, "--plans") {
        Some(f) => plans_of(f, until)?,
        None => pc::parse(&use_cases(since, until), until).map_err(|e| anyhow::anyhow!("{e}"))?,
    };
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let all = mints(dir, since, until)?;
    eprintln!("{}", json!({"mints": all.len()}));
    let mut bad = 0;
    for (i, p) in plans.iter().enumerate() {
        let t = Instant::now();
        let (got, cpu) = call(&reader, std::slice::from_ref(p), threads, until)?;
        let ct = t.elapsed().as_secs_f64();
        let t = Instant::now();
        let (want, skipped) =
            reference::reference(&reader as &(dyn HistoryReader + Sync), p, &all, threads)?;
        let rt = t.elapsed().as_secs_f64();
        let r = &got[0];
        let mut diffs = Vec::new();
        if r.length != want.len() {
            diffs.push(format!("rows {} != {}", r.length, want.len()));
        }
        if r.skipped != skipped {
            diffs.push(format!("skipped {} != {skipped}", r.skipped));
        }
        let nk = p.group_by.len();
        for (row, (keys, vals)) in want.iter().enumerate().take(r.length) {
            for (j, k) in keys.iter().enumerate() {
                let ok = match (&r.columns[j].1, k) {
                    (Column::Text(v), reference::KV::Text(t)) => &v[row] == t,
                    (Column::F64(v), reference::KV::Num(n)) => v[row] == *n as f64,
                    (Column::Text(v), reference::KV::Code(c)) => {
                        v[row].is_some()
                            && (v[row].as_deref() == Some(["buy", "sell"][*c as usize])
                                || v[row].as_deref() == Some(["pumpfun", "pumpswap"][*c as usize]))
                    }
                    _ => false,
                };
                if !ok {
                    diffs.push(format!("row {row} key {j}"));
                }
            }
            for (m, v) in vals.iter().enumerate() {
                let ok = match (&r.columns[nk + m].1, v) {
                    (Column::F64(c), reference::V::Count(n)) => c[row] == *n as f64,
                    (Column::Int(c), reference::V::Int(x)) => c[row].map(u128::from) == *x,
                    (Column::F64(c), reference::V::F(x)) => close(c[row], *x),
                    _ => false,
                };
                if !ok {
                    let got = match &r.columns[nk + m].1 {
                        Column::F64(c) => format!("{}", c[row]),
                        Column::Int(c) => format!("{:?}", c[row]),
                        Column::Text(c) => format!("{:?}", c[row]),
                    };
                    diffs.push(format!(
                        "row {row} keys {keys:?} measure {}: compute {got}, reference {v:?}",
                        p.measures[m].name
                    ));
                }
            }
            if diffs.len() > 10 {
                break;
            }
        }
        if !diffs.is_empty() {
            bad += 1;
        }
        println!(
            "{}",
            json!({"plan": i, "rows": r.length, "skipped": r.skipped, "stats": r.stats, "compute_cpu_s": cpu as f64 / 1e9,
                "compute_wall_s": ct, "reference_wall_s": rt, "differences": diffs})
        );
    }
    if bad > 0 {
        bail!("{bad} plan(s) differ");
    }
    Ok(())
}

fn run(dir: &Path, a: &[String], reference_way: bool) -> Result<()> {
    let threads: usize = opt(a, "--threads").map_or(Ok(4), str::parse)?;
    let now: i64 = opt(a, "--now").map_or(Ok(token_history::serve::query::now_ms()), str::parse)?;
    let plans = plans_of(&a[0], now)?;
    if a.iter().any(|x| x == "--cold") {
        drop_cache(dir)?;
    }
    let before = pressure();
    let io0 = proc_io();
    let (p0, t0) = (process_cpu_ms(), Instant::now());
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let out = if reference_way {
        let p = &plans[0];
        let all = mints(dir, p.hull().since, p.hull().until)?;
        let (rows, skipped) =
            reference::reference(&reader as &(dyn HistoryReader + Sync), p, &all, threads)?;
        json!({"way": "token_reads", "rows": rows.len(), "skipped": skipped, "mints": all.len()})
    } else {
        let (r, cpu) = match call(&reader, &plans, threads, now) {
            Ok(x) => x,
            Err(e) => {
                println!(
                    "{}",
                    json!({"error": e.to_string(), "wall_s": t0.elapsed().as_secs_f64(),
                        "peak_estimate_mib": history_columns::compute::PEAK_ESTIMATE.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1048576.0,
                        "max_rss_mib": max_rss_mib()})
                );
                return Ok(());
            }
        };
        // `--dump FILE`: every row of every result, JSON lines (to compare
        // two builds).
        if let Some(f) = opt(a, "--dump") {
            let mut all = Vec::new();
            for x in &r {
                x.jsonl(0, usize::MAX, &mut all);
            }
            std::fs::write(f, all)?;
        }
        let shown: usize = opt(a, "--print").map_or(Ok(0), str::parse)?;
        let mut first = Vec::new();
        r[0].jsonl(0, usize::MAX, &mut first);
        let first: Vec<Value> = String::from_utf8(first)?
            .lines()
            .take(shown)
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        json!({"way": "compute", "rows": r.iter().map(|r| r.length).collect::<Vec<_>>(), "stats": r[0].stats,
            "call_cpu_s": cpu as f64 / 1e9, "first_rows": first, "digest": digest(&r)})
    };
    println!(
        "{}",
        json!({"result": out, "process_cpu_s": (process_cpu_ms() - p0) / 1e3, "wall_s": t0.elapsed().as_secs_f64(),
            "disk_read_bytes": proc_io().0 - io0.0, "read_call_bytes": proc_io().1 - io0.1,
            "threads": threads, "cpu_pressure_avg10_before": before, "cpu_pressure_avg10_after": pressure(),
            "peak_estimate_mib": history_columns::compute::PEAK_ESTIMATE.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1048576.0,
            "max_rss_mib": max_rss_mib()})
    );
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(a.get(2).context("STORE")?);
    match a.get(1).map(String::as_str) {
        Some("check") => check(dir, &a[3..]),
        Some("run") => run(dir, &a[3..], false),
        Some("reference") => run(dir, &a[3..], true),
        _ => bail!("usage: compute_bench check|run|reference STORE ..."),
    }
}
