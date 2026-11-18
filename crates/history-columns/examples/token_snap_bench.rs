//! Token snapshots on a real store: checks against the reference (each
//! token read as `ctx.data` reads it, `tests/snapref`) and measures reads.
//!
//! ```text
//! token_snap_bench check STORE [--sample N] [--busiest N]
//! token_snap_bench read STORE QUERY.json|'{...}' [--cold] [--repeat N] [--dump FILE]
//! token_snap_bench filed STORE
//! token_snap_bench digest STORE
//! ```
//!
//! - `check`: N tokens (every k-th creation of the store, 300 by default):
//!   their rows in the current files against the reference, row by row;
//!   and the N (20) busiest tokens.
//! - `read`: `HistoryReader::token_snapshots` of a query, one JSON line per
//!   run (thread CPU, wall, files and chunks read, rows); `--cold` drops the
//!   page cache of the store's `derived/` first (a copy of a store only);
//!   also the answer's bytes, its JSON text's (as the export writes it)
//!   and the process's peak RSS.
//! - `digest`: a hash of each hour's rows and creations.
//! - `filed`: trades and creations by `file hour - hour of their time`
//!   (`carry` and wakes assume -1 to 1).
#[path = "../tests/snapref/mod.rs"]
mod snapref;

use anyhow::{Context, Result, bail};
use funrun_proto::columns::HistoryReader;
use history_columns::token_snap;
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::time::Instant;

const H: i64 = 3_600_000;

fn opt<'a>(a: &'a [String], k: &str) -> Option<&'a str> {
    a.iter()
        .position(|x| x == k)
        .and_then(|i| a.get(i + 1))
        .map(String::as_str)
}

fn pressure() -> Value {
    let p = std::fs::read_to_string("/proc/pressure/cpu").unwrap_or_default();
    json!(
        p.lines()
            .next()
            .and_then(|l| l.split_whitespace().find(|w| w.starts_with("avg10=")))
            .and_then(|w| w[6..].parse::<f64>().ok())
    )
}

/// Peak resident memory of this process so far (`VmHWM`, KiB).
fn peak_rss_kb() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
}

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

fn check(store: &Path, args: &[String]) -> Result<()> {
    let sample: usize = opt(args, "--sample").map_or(Ok(300), str::parse)?;
    let (rows, creations) = token_snap::dump(store)?;
    let s = token_history::thp2::Store::open(store)?;
    let hours: Vec<i64> = s.hours.keys().copied().collect();
    let (first, last) = (*hours.iter().min().unwrap(), *hours.iter().max().unwrap());
    *snapref::WINDOW.lock().unwrap() = ((first - 2) * H, (last + 2) * H);
    let mut bad: BTreeSet<i64> = (first..=last).filter(|h| !hours.contains(h)).collect();
    let mut st = s.db.prepare("SELECT from_ms, to_ms FROM gaps")?;
    for g in st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))? {
        let (a, b) = g?;
        bad.extend(a.div_euclid(H).max(first)..=(b - 1).div_euclid(H).min(last));
    }
    let step = (creations.len() / sample.max(1)).max(1);
    let mut mints: Vec<String> = creations
        .iter()
        .step_by(step)
        .map(|c| c.1.clone())
        .collect();
    // And the busiest tokens (most trades in the token's quote).
    let busiest: usize = opt(args, "--busiest").map_or(Ok(20), str::parse)?;
    let mut trades: BTreeMap<&String, u64> = BTreeMap::new();
    for d in &rows {
        let r = d.rows.last().unwrap();
        let n = r[token_snap::F::BUYS] + r[token_snap::F::SELLS];
        let e = trades.entry(&d.mint).or_default();
        *e = (*e).max(n);
    }
    let mut top: Vec<(&String, u64)> = trades.into_iter().collect();
    top.sort_by_key(|x| std::cmp::Reverse(x.1));
    eprintln!(
        "busiest: {:?}",
        top.iter().take(3).map(|x| x.1).collect::<Vec<_>>()
    );
    mints.extend(top.iter().take(busiest).map(|x| x.0.clone()));
    mints.sort();
    mints.dedup();
    let set: BTreeSet<&String> = mints.iter().collect();
    let reader = ColumnsReader::open(store, Live::Off)?;
    let t = Instant::now();
    let want = snapref::expected(&reader, &mints, &bad);
    let got: BTreeMap<(i64, String), token_snap::Dumped> = rows
        .into_iter()
        .filter(|d| set.contains(&d.mint))
        .map(|d| ((d.hour, d.mint.clone()), d))
        .collect();
    let mut diffs = 0;
    for (k, w) in &want {
        if got.get(k) != Some(w) {
            diffs += 1;
            if diffs <= 5 {
                eprintln!("differs {k:?}:\n  got  {:?}\n  want {:?}", got.get(k), w);
            }
        }
    }
    let extra = got.keys().filter(|k| !want.contains_key(*k)).count();
    let n_rows: usize = want.values().map(|d| d.rows.len()).sum();
    println!(
        "{}",
        json!({"tokens": mints.len(), "tokenHours": want.len(), "rows": n_rows,
            "differ": diffs, "extra": extra, "referenceSeconds": t.elapsed().as_secs_f64()})
    );
    if diffs > 0 || extra > 0 {
        bail!("snapshots differ from the reference");
    }
    Ok(())
}

fn read(store: &Path, args: &[String]) -> Result<()> {
    let text = args.first().context("QUERY")?;
    let v: Value = if text.trim_start().starts_with('{') {
        serde_json::from_str(text)?
    } else {
        serde_json::from_str(&std::fs::read_to_string(text)?)?
    };
    let q = funrun_proto::snapshots::parse(&v, i64::MAX / 4)
        .map_err(|e| anyhow::anyhow!("{}", e.message))?;
    let repeat: usize = opt(args, "--repeat").map_or(Ok(1), str::parse)?;
    let reader = ColumnsReader::open(store, Live::Off)?;
    for _ in 0..repeat {
        if args.iter().any(|a| a == "--cold") {
            drop_cache(&store.join("derived"))?;
        }
        let p0 = pressure();
        let t = Instant::now();
        let cpu0 = history_columns::compute::thread_cpu_ns();
        if let Some(w) = opt(args, "--work-limit") {
            history_columns::token_snap::read::test_limits(Some((
                funrun_proto::snapshots::MAX_ROWS,
                w.parse()?,
            )));
        }
        let r = funrun_proto::snapshots::Control::free(|c| reader.token_snapshots(&q, c))
            .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
        let cpu = history_columns::compute::thread_cpu_ns() - cpu0;
        let (rows, files, chunks, chunk_bytes, coverage) = (
            r.length,
            r.stats.hours,
            r.stats.derived_hours,
            r.stats.trades,
            r.coverage.clone(),
        );
        let result_bytes = r.bytes();
        // As the export answers it (`POST /v1/functions/snapshots`).
        let text = r.into_json_text();
        let json_bytes = text.len();
        if let Some(path) = opt(args, "--dump") {
            std::fs::write(path, &text)?;
        }
        drop(text);
        println!(
            "{}",
            json!({"rows": rows, "cpuMs": cpu as f64 / 1e6, "wallMs": t.elapsed().as_secs_f64() * 1e3,
                "files": files, "chunks": chunks, "chunkBytes": chunk_bytes,
                "decompressed": history_columns::token_snap::read::test_last_work(),
                "resultBytes": result_bytes, "jsonBytes": json_bytes, "peakRssKb": peak_rss_kb(),
                "coverage": coverage, "pressure": [p0, pressure()]})
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let (Some(cmd), Some(store)) = (a.get(1), a.get(2)) else {
        bail!("usage: token_snap_bench check|read|filed STORE ...");
    };
    match cmd.as_str() {
        "check" => check(Path::new(store), &a[3..]),
        "read" => read(Path::new(store), &a[3..]),
        "digest" => {
            // The rows and creations of every current file, hour by hour
            // (not the files: their footers hold the build generation).
            use sha2::Digest;
            let (rows, creations) = token_snap::dump(Path::new(store))?;
            let mut by_hour: BTreeMap<i64, sha2::Sha256> = BTreeMap::new();
            for d in &rows {
                by_hour
                    .entry(d.hour)
                    .or_default()
                    .update(format!("{d:?}\n"));
            }
            for c in &creations {
                by_hour.entry(c.0).or_default().update(format!("{c:?}\n"));
            }
            for (h, d) in by_hour {
                println!("{h} {:x}", d.finalize());
            }
            Ok(())
        }
        "filed" => {
            let o = history_columns::testing::filing_offsets(Path::new(store))?;
            println!("{}", json!({"fileHourMinusTimeHour": o}));
            Ok(())
        }
        _ => bail!("unknown command {cmd}"),
    }
}
