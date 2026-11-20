//! Cost of the reads served from derived files, on a real store (a copy with
//! per-hour token rows, `examples/volume_search_cost.rs hourly`, derived
//! files built by `thp2-derived fill`):
//!
//!   derived_reads_cost search DIR SINCE_S UNTIL_S on|off RUNS cold|warm [k=v...]
//!   derived_reads_cost totals DIR on|off RUNS cold|warm MINT...
//!   derived_reads_cost loop DIR SINCE_MS UNTIL_MS TOKENS THREADS columns|full RUNS cold|warm
//!
//!   derived_reads_cost diff DIR SINCE_MS UNTIL_MS TOKENS
//!     Reads with `columns` of the TOKENS most active tokens and as many
//!     drawn among the others (column sets, sides, windows cut inside hours),
//!     from derived files and from blocks: every batch compared (JSON), and
//!     with a read without `columns` kept to those columns.
//!
//! `off` sets `TOKEN_HISTORY_DERIVED_READS=off` (index and blocks only);
//! `loop` reads the TOKENS tokens with the most SOL volume of the window
//! hour by hour, as a `ctx.data.tokenTrades` loop does, on THREADS threads,
//! with the columns of a backtest (`columns`; `columns-off`: the same without
//! derived files) or every column (`full`).
//! `columns-order` and `columns-tx`: `columns` with `withOrder` or `withTx`.
//!
//!   derived_reads_cost info DIR RUNS cold|warm MINT...
//!     `tokenInfo` and `tokenTotals` through a reader, call by call.
//!
//! `MINTS=a,b,...` (`loop`, `diff`): these tokens instead of a search
//! (`MINTS_OUT=FILE` writes the searched ones). `DERIVED_CACHE=OPEN,BYTES`
//! (`loop`): the derived files a reader keeps (a long window emulated on a
//! short store). `loop` and `info` also give the bytes read from the disk
//! (`disk_read`) and the read calls (`syscr`) of the run (`/proc/self/io`).
//! `cold` drops the page cache of the store (index, hours, derived files)
//! before each run. One JSON line per run: wall and CPU time, the CPU
//! pressure (`/proc/pressure/cpu` avg10) before and after, a digest of the
//! answer.
use anyhow::{Context, Result};
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, column};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::time::Instant;

fn thread_cpu_ms() -> f64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: plain call into a local.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as f64 * 1e3 + t.tv_nsec as f64 / 1e6
}

fn process_cpu_ms() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: plain call into a local.
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |v: libc::timeval| v.tv_sec as f64 * 1e3 + v.tv_usec as f64 / 1e3;
    t(u.ru_utime) + t(u.ru_stime)
}

fn psi() -> f64 {
    std::fs::read_to_string("/proc/pressure/cpu")
        .ok()
        .and_then(|s| {
            s.lines()
                .next()?
                .split_whitespace()
                .find_map(|w| w.strip_prefix("avg10=")?.parse().ok())
        })
        .unwrap_or(f64::NAN)
}

/// Drops the page cache of every file under `dir`, symlinks followed.
fn drop_cache(dir: &Path) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if std::fs::metadata(&p).is_ok_and(|m| m.is_dir()) {
            drop_cache(&p);
        } else if let Ok(f) = std::fs::File::open(&p) {
            // SAFETY: valid descriptor, whole file; advice only.
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
}

/// `(read_bytes, syscr)` of this process (`/proc/self/io`): bytes read from
/// the disk, read syscalls.
fn io() -> (u64, u64) {
    let s = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let get = |k: &str| {
        s.lines()
            .find_map(|l| l.strip_prefix(k)?.trim().parse().ok())
            .unwrap_or(0)
    };
    (get("read_bytes:"), get("syscr:"))
}

fn digest(v: &str) -> String {
    let h = Sha256::digest(v.as_bytes());
    h[..8].iter().map(|b| format!("{b:02x}")).collect()
}

fn set_mode(mode: &str) {
    if mode == "off" || mode == "full" || mode == "columns-off" {
        // SAFETY: set before any thread starts.
        unsafe { std::env::set_var("TOKEN_HISTORY_DERIVED_READS", "off") };
    }
}

fn search(
    dir: &Path,
    since: i64,
    until: i64,
    mode: &str,
    runs: usize,
    cold: bool,
    extra: &[String],
) -> Result<()> {
    use token_history::serve::query;
    set_mode(mode);
    for run in 0..runs {
        if cold {
            drop_cache(dir);
        }
        let p0 = psi();
        let s = token_history::thp2::Store::open(dir)?;
        let mut p = query::Params::new();
        p.insert("since".into(), since.to_string());
        p.insert("until".into(), until.to_string());
        p.insert("allowPartial".into(), "true".into());
        for kv in extra {
            let (k, v) = kv.split_once('=').context("k=v")?;
            p.insert(k.into(), v.into());
        }
        let used = query::SUMMARY_HOURS.load(std::sync::atomic::Ordering::Relaxed);
        let (t, c) = (Instant::now(), thread_cpu_ms());
        let v = query::volume_search(&s, &p)?;
        let (ms, cpu) = (t.elapsed().as_secs_f64() * 1e3, thread_cpu_ms() - c);
        println!(
            "{}",
            json!({"what":"search","mode":mode,"cold":cold,"run":run,"since":since,"until":until,
                "wall_ms":ms,"cpu_ms":cpu,"psi_before":p0,"psi_after":psi(),
                "summary_hours": query::SUMMARY_HOURS.load(std::sync::atomic::Ordering::Relaxed) - used,
                "items":v["items"].as_array().map_or(0, Vec::len),"digest":digest(&v.to_string())})
        );
    }
    Ok(())
}

fn totals(dir: &Path, mode: &str, runs: usize, cold: bool, mints: &[String]) -> Result<()> {
    use token_history::serve::query;
    set_mode(mode);
    for run in 0..runs {
        for m in mints {
            if cold {
                drop_cache(dir);
            }
            let p0 = psi();
            let mut s = token_history::thp2::Store::open(dir)?;
            let (t, c) = (Instant::now(), thread_cpu_ms());
            let v = query::token_totals(&mut s, m, &query::Params::new())?;
            let (ms, cpu) = (t.elapsed().as_secs_f64() * 1e3, thread_cpu_ms() - c);
            let mut steady = v.clone();
            steady["coverage"] = Value::Null;
            println!(
                "{}",
                json!({"what":"totals","mode":mode,"cold":cold,"run":run,"mint":m,
                    "wall_ms":ms,"cpu_ms":cpu,"psi_before":p0,"psi_after":psi(),
                    "blocks_read": s.blocks_read, "created": v["sinceCreation"]["createdMs"],
                    "digest":digest(&steady.to_string())})
            );
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reads(
    dir: &Path,
    since: i64,
    until: i64,
    tokens: usize,
    threads: usize,
    mode: &str,
    runs: usize,
    cold: bool,
) -> Result<()> {
    use token_history::serve::query;
    // The tokens with the most SOL volume of the window (read before any
    // switch: the same list for both modes).
    // `MINTS=a,b,...`: these tokens, the ranking skipped.
    let listed: Option<Vec<String>> = std::env::var("MINTS")
        .ok()
        .map(|v| v.split(',').take(tokens).map(String::from).collect());
    let mints: Vec<String> = match listed {
        Some(l) => l,
        None => {
            let s = token_history::thp2::Store::open(dir)?;
            let mut p = query::Params::new();
            // Ranked over the window's last day at most (the stored hours).
            p.insert(
                "since".into(),
                (since.max(until - 86_400_000) / 1000).to_string(),
            );
            p.insert("until".into(), (until / 1000).to_string());
            p.insert("allowPartial".into(), "true".into());
            p.insert("limit".into(), tokens.min(1000).to_string());
            let v = query::volume_search(&s, &p)?;
            let mints: Vec<String> = v["items"]
                .as_array()
                .context("items")?
                .iter()
                .filter_map(|i| i["mint"].as_str().map(String::from))
                .take(tokens)
                .collect();
            if let Ok(out) = std::env::var("MINTS_OUT") {
                std::fs::write(out, mints.join(","))?;
            }
            mints
        }
    };

    set_mode(mode);
    let lite =
        column::TIME_MS | column::SIDE | column::TOKEN_RAW | column::QUOTE_RAW | column::QUOTE_MINT;
    let columns = match mode {
        // Without traders (a price and volume backtest).
        "lite" => Some(lite),
        m if m.starts_with("columns") => Some(lite | column::TRADER),
        _ => None,
    };
    let nohash = std::env::var("NOHASH").is_ok();
    let (with_order, with_tx) = (mode.ends_with("-order"), mode.ends_with("-tx"));
    for run in 0..runs {
        if cold {
            drop_cache(dir);
        }
        let mut reader = ColumnsReader::open(dir, Live::Off)?;
        // `DERIVED_CACHE=open,bytes`: the derived files kept (a long window
        // emulated on a short store).
        if let Ok(v) = std::env::var("DERIVED_CACHE") {
            let (o, b) = v.split_once(',').context("DERIVED_CACHE=open,bytes")?;
            reader = reader.with_derived_cache(o.parse()?, b.parse()?);
        }
        let p0 = psi();
        let io0 = io();
        let (t, c) = (Instant::now(), process_cpu_ms());
        let next = std::sync::atomic::AtomicUsize::new(0);
        type Out = (u64, u64, Vec<(String, Vec<u8>)>);
        let outs: Vec<Out> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..threads)
                .map(|_| {
                    sc.spawn(|| {
                        let (mut trades, mut bytes) = (0u64, 0u64);
                        let mut done = Vec::new();
                        loop {
                            let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let Some(m) = mints.get(i) else { break };
                            let mut h = Sha256::new();
                            let mut r = ReadRequest {
                                scope: Scope::Token(m.clone()),
                                since_ms: since,
                                until_ms: until,
                                side: SideFilter::Any,
                                with_signatures: false,
                                allow_partial: true,
                                after_hour: None,
                                with_market: false,
                                with_events: false,
                                with_order,
                                with_tx,
                                columns,
                                market_columns_listed: false,
                            };
                            while let Some(b) = reader.read_hour(&r).expect("read") {
                                r.after_hour = Some(b.hour);
                                trades += b.len as u64;
                                bytes += (b.len * b.row_bytes()) as u64;
                                // What a backtest uses, the same in both modes
                                // (`NOHASH=1`: only a sum, the read's cost alone).
                                h.update(m.as_bytes());
                                if nohash {
                                    let v: u64 =
                                        b.quote_raw.iter().fold(0u64, |a, x| a.wrapping_add(*x));
                                    h.update(v.to_le_bytes());
                                    continue;
                                }
                                if let Some(o) = &b.order {
                                    h.update(format!("{:?}", o).as_bytes());
                                }
                                if let Some(x) = &b.tx {
                                    h.update(format!("{:?}", x).as_bytes());
                                }
                                for k in 0..b.len {
                                    h.update(b.time_ms[k].to_le_bytes());
                                    h.update(b.quote_raw[k].to_le_bytes());
                                    h.update(b.token_raw[k].to_le_bytes());
                                    h.update([b.side[k]]);
                                    let tr = b.trader.get(k).copied().unwrap_or(-1);
                                    if tr >= 0 {
                                        h.update(b.addresses[tr as usize].as_bytes());
                                    }
                                }
                            }
                            done.push((m.clone(), h.finalize().to_vec()));
                        }
                        (trades, bytes, done)
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let (ms, cpu) = (t.elapsed().as_secs_f64() * 1e3, process_cpu_ms() - c);
        let io1 = io();
        let trades: u64 = outs.iter().map(|o| o.0).sum();
        let bytes: u64 = outs.iter().map(|o| o.1).sum();
        let mut all: Vec<&(String, Vec<u8>)> = outs.iter().flat_map(|o| &o.2).collect();
        all.sort();
        println!(
            "{}",
            json!({"what":"loop","mode":mode,"cold":cold,"run":run,"tokens":mints.len(),"threads":threads,
                "wall_ms":ms,"cpu_ms":cpu,"psi_before":p0,"psi_after":psi(),"trades":trades,"batch_bytes":bytes,
                "disk_read":io1.0-io0.0,"syscr":io1.1-io0.1,
                "derived_hours":reader.derived_hours(),
                "digest": digest(&format!("{all:?}"))})
        );
    }
    Ok(())
}

/// `tokenInfo` and `tokenTotals` through the reader, MINT by MINT (cold:
/// the store's cache dropped before each call).
fn info(dir: &Path, runs: usize, cold: bool, mints: &[String]) -> Result<()> {
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for run in 0..runs {
        for m in mints {
            for what in ["info", "totals"] {
                if cold {
                    drop_cache(dir);
                }
                let io0 = io();
                let t = Instant::now();
                let v = match what {
                    "info" => reader.token_info(m),
                    _ => reader.token_totals(m, None),
                }
                .map_err(|e| anyhow::anyhow!(e.code))?;
                let ms = t.elapsed().as_secs_f64() * 1e3;
                let io1 = io();
                let mut steady = v.clone();
                steady["coverage"] = Value::Null;
                println!(
                    "{}",
                    json!({"what":what,"cold":cold,"run":run,"mint":m,"wall_ms":ms,
                        "disk_read":io1.0-io0.0,"syscr":io1.1-io0.1,
                        "digest":digest(&steady.to_string())})
                );
            }
        }
    }
    Ok(())
}

fn diff(dir: &Path, since: i64, until: i64, tokens: usize) -> Result<()> {
    use history_columns::ReadOptions;
    use token_history::serve::query;
    let s = token_history::thp2::Store::open(dir)?;
    let mut p = query::Params::new();
    p.insert("since".into(), (since / 1000).to_string());
    p.insert("until".into(), (until / 1000).to_string());
    p.insert("allowPartial".into(), "true".into());
    p.insert("limit".into(), "1000".into());
    // `MINTS=a,b,...`: these tokens, ranked, instead of a search.
    let mut all: Vec<String> = std::env::var("MINTS")
        .map(|v| v.split(',').map(String::from).collect())
        .unwrap_or_default();
    let mut cursor: Option<String> = None;
    if all.is_empty() {
        loop {
            if let Some(c) = &cursor {
                p.insert("cursor".into(), c.clone());
            }
            let v = query::volume_search(&s, &p)?;
            all.extend(
                v["items"]
                    .as_array()
                    .context("items")?
                    .iter()
                    .filter_map(|i| i["mint"].as_str().map(String::from)),
            );
            match v["nextCursor"].as_str() {
                Some(c) => cursor = Some(c.into()),
                None => break,
            }
        }
    }
    let mut mints: Vec<String> = all.iter().take(tokens).cloned().collect();
    // As many others, evenly over the ranking (small tokens).
    let rest = &all[tokens.min(all.len())..];
    let step = (rest.len() / tokens.max(1)).max(1);
    mints.extend(rest.iter().step_by(step).take(tokens).cloned());
    let with = ColumnsReader::open(dir, Live::Off)?;
    let without = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
        derived_reads: false,
        ..ReadOptions::default()
    });
    let masks = [
        column::FAST,
        column::FAST & !column::M_FLAGS,
        column::TIME_MS
            | column::SIDE
            | column::TRADER
            | column::TOKEN_RAW
            | column::QUOTE_RAW
            | column::QUOTE_MINT,
    ];
    let h = 3_600_000;
    let windows = [
        (since, until),
        (since + 17 * 60_000, since + 5 * h + 41 * 60_000),
        (since + 9 * h, since + 9 * h + 60_000),
    ];
    let (mut reads, mut batches, mut trades, mut differ) = (0u64, 0u64, 0u64, 0u64);
    let used = with.derived_hours();
    let read = |reader: &ColumnsReader, mut r: ReadRequest| -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        loop {
            match reader.read_hour(&r) {
                Ok(Some(b)) => {
                    r.after_hour = Some(b.hour);
                    out.push(serde_json::to_string(&b).unwrap());
                }
                Ok(None) => return Ok(out),
                Err(e) => return Err(e.code),
            }
        }
    };
    for (k, m) in mints.iter().enumerate() {
        for (w, &(a, b)) in windows.iter().enumerate() {
            for (j, &mask) in masks.iter().enumerate() {
                for (side, order, tx) in [
                    (SideFilter::Any, false, false),
                    (SideFilter::Sell, false, false),
                    (SideFilter::Any, true, false),
                    (SideFilter::Buy, false, true),
                    (SideFilter::Any, true, true),
                ] {
                    if (k + w + j) % 2 == 1 && side == SideFilter::Sell {
                        continue;
                    }
                    let r = ReadRequest {
                        scope: Scope::Token(m.clone()),
                        since_ms: a,
                        until_ms: b,
                        side,
                        with_signatures: false,
                        allow_partial: true,
                        after_hour: None,
                        with_market: false,
                        with_events: false,
                        with_order: order,
                        with_tx: tx,
                        columns: Some(mask),
                        market_columns_listed: false,
                    };
                    let x = read(&with, r.clone());
                    let y = read(&without, r.clone());
                    let mut full = r.clone();
                    full.columns = None;
                    full.with_market = mask & column::MARKET != 0;
                    let mut z = Vec::new();
                    {
                        let mut f = full.clone();
                        while let Some(bt) =
                            without.read_hour(&f).map_err(|e| anyhow::anyhow!(e.code))?
                        {
                            f.after_hour = Some(bt.hour);
                            z.push(serde_json::to_string(&bt.select(mask)).unwrap());
                        }
                    }
                    reads += 1;
                    if let Ok(v) = &x {
                        batches += v.len() as u64;
                        trades += v
                            .iter()
                            .map(|b| b.matches("\"line\"").count() as u64)
                            .sum::<u64>();
                    }
                    if x != y || x.as_ref().ok() != Some(&z) {
                        differ += 1;
                        if differ <= 3 {
                            eprintln!(
                                "differs: {m} {a}..{b} mask {mask:#x} {side:?} order {order} tx {tx}"
                            );
                        }
                    }
                }
            }
        }
    }
    let _ = trades;
    println!(
        "{}",
        json!({"what":"diff","tokens":mints.len(),"reads":reads,"batches":batches,
            "derived_hours": with.derived_hours() - used,"differ":differ})
    );
    Ok(())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let num = |i: usize| -> Result<i64> { Ok(a.get(i).context("argument")?.parse()?) };
    let dir = Path::new(a.get(2).context("DIR")?);
    match a.get(1).map(String::as_str) {
        Some("search") => search(
            dir,
            num(3)?,
            num(4)?,
            &a[5],
            num(6)? as usize,
            a[7] == "cold",
            &a[8..],
        ),
        Some("totals") => totals(dir, &a[3], num(4)? as usize, a[5] == "cold", &a[6..]),
        Some("loop") => reads(
            dir,
            num(3)?,
            num(4)?,
            num(5)? as usize,
            num(6)? as usize,
            &a[7],
            num(8)? as usize,
            a[9] == "cold",
        ),
        Some("info") => info(dir, num(3)? as usize, a[4] == "cold", &a[5..]),
        Some("diff") => diff(dir, num(3)?, num(4)?, num(5)? as usize),
        _ => anyhow::bail!("usage: see the file's header"),
    }
}
