//! Benchmark & real-store equivalence check for v4 `cols.t2` + `marketColumns: "listed"`.
//!
//! Reads `STORE` strictly READ-ONLY; writes v4 `cols.t2` files into `DERIVED_OUT`.
//!
//! Usage:
//!   taskset -c 2-5 cargo run --release -p history-columns --example v4_fast_path_bench -- \
//!     ~/coldbench/snapbench/store /tmp/v4-bench-derived [TOKENS=200] [THREADS=4]
use anyhow::{Context, Result, ensure};
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, column};
use history_columns::derived::{Builder, Built, Verified};
use history_columns::{ColumnsReader, HOUR, Live, ReadOptions};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

fn proc_io() -> (u64, u64) {
    let Ok(s) = std::fs::read_to_string("/proc/self/io") else {
        return (0, 0);
    };
    let mut rchar = 0u64;
    let mut read_bytes = 0u64;
    for line in s.lines() {
        if let Some(v) = line.strip_prefix("rchar:") {
            rchar = v.trim().parse().unwrap_or(0);
        } else if let Some(v) = line.strip_prefix("read_bytes:") {
            read_bytes = v.trim().parse().unwrap_or(0);
        }
    }
    (rchar, read_bytes)
}

fn process_cpu_ms() -> f64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let t = |v: libc::timeval| v.tv_sec as f64 * 1e3 + v.tv_usec as f64 / 1e3;
    t(u.ru_utime) + t(u.ru_stime)
}

fn drop_cache(dir: &Path) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if std::fs::metadata(&p).is_ok_and(|m| m.is_dir()) {
            drop_cache(&p);
        } else if let Ok(f) = std::fs::File::open(&p) {
            unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
}

fn zyrkv2_cols() -> u64 {
    column::LINE
        | column::OP
        | column::SLOT
        | column::TIME_MS
        | column::SIDE
        | column::PROTOCOL
        | column::MINT
        | column::TRADER
        | column::QUOTE_MINT
        | column::TOKEN_RAW
        | column::QUOTE_RAW
        | column::POOL
        | column::M_FLAGS
        | column::M_EVENT
        | column::M_TOKEN_RESERVE
        | column::M_QUOTE_RESERVE
        | column::M_VIRTUAL_TOKEN_RESERVE
        | column::M_VIRTUAL_QUOTE_RESERVE
        | column::M_VIRTUAL_TOKEN_RESERVE_SIGNED
        | column::M_VIRTUAL_QUOTE_RESERVE_SIGNED
        | column::M_POOL_FEE_BPS
        | column::M_ROUTE_FEE_BPS
}

struct RunStats {
    wall_ms: f64,
    cpu_ms: f64,
    rchar_bytes: u64,
    disk_read_bytes: u64,
    derived_hours: u64,
    batches: u64,
    rows: u64,
    digests: Vec<String>,
}

fn run_workload(
    store: &Path,
    derived_dir: Option<&Path>,
    mints: &[String],
    since_ms: i64,
    until_ms: i64,
    listed: bool,
    threads: usize,
) -> Result<RunStats> {
    drop_cache(store);
    if let Some(d) = derived_dir {
        drop_cache(d);
    }
    let mut reader = ColumnsReader::open(store, Live::Off)?;
    if let Some(d) = derived_dir {
        reader = reader.with_derived_dir(d.to_owned());
    } else {
        reader = reader.with_options(ReadOptions {
            derived_reads: false,
            ..ReadOptions::default()
        });
    }
    let cols = zyrkv2_cols();
    let next = AtomicUsize::new(0);
    let results = std::sync::Mutex::new(vec![(0u64, 0u64, String::new()); mints.len()]);

    let (rchar0, read0) = proc_io();
    let cpu0 = process_cpu_ms();
    let t0 = Instant::now();

    std::thread::scope(|s| -> Result<()> {
        let mut handles = Vec::new();
        for _ in 0..threads.min(mints.len().max(1)) {
            let reader = &reader;
            let next = &next;
            let results = &results;
            handles.push(s.spawn(move || -> Result<()> {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= mints.len() {
                        break;
                    }
                    let mut req = ReadRequest {
                        scope: Scope::Token(mints[i].clone()),
                        since_ms,
                        until_ms,
                        side: SideFilter::Any,
                        with_signatures: false,
                        allow_partial: true,
                        after_hour: None,
                        with_market: true,
                        with_events: true,
                        with_order: true,
                        with_tx: false,
                        columns: Some(cols),
                        market_columns_listed: listed,
                    };
                    let mut h = Sha256::new();
                    let (mut nb, mut nr) = (0u64, 0u64);
                    while let Some(b) = reader
                        .read_hour(&req)
                        .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?
                    {
                        req.after_hour = Some(b.hour);
                        // Project both paths to `cols` for exact digest equivalence.
                        let b = if listed { b } else { b.select(cols) };
                        nb += 1;
                        nr += b.len as u64;
                        h.update(serde_json::to_vec(&b)?);
                    }
                    let hex: String = h.finalize()[..8]
                        .iter()
                        .map(|x| format!("{x:02x}"))
                        .collect();
                    results.lock().unwrap()[i] = (nb, nr, hex);
                }
                Ok(())
            }));
        }
        for h in handles {
            h.join().unwrap()?;
        }
        Ok(())
    })?;

    let wall_ms = t0.elapsed().as_secs_f64() * 1e3;
    let cpu_ms = process_cpu_ms() - cpu0;
    let (rchar1, read1) = proc_io();
    let res = results.into_inner().unwrap();
    let batches: u64 = res.iter().map(|x| x.0).sum();
    let rows: u64 = res.iter().map(|x| x.1).sum();
    let digests: Vec<String> = res.into_iter().map(|x| x.2).collect();
    Ok(RunStats {
        wall_ms,
        cpu_ms,
        rchar_bytes: rchar1.saturating_sub(rchar0),
        disk_read_bytes: read1.saturating_sub(read0),
        derived_hours: reader.derived_hours(),
        batches,
        rows,
        digests,
    })
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(
        args.len() >= 3,
        "usage: v4_fast_path_bench STORE DERIVED_OUT [TOKENS=200] [THREADS=4]"
    );
    let store = Path::new(&args[1]);
    let derived_out = PathBuf::from(&args[2]);
    let n_tokens: usize = args.get(3).map_or(200, |s| s.parse().unwrap());
    let threads: usize = args.get(4).map_or(4, |s| s.parse().unwrap());

    let b0 = Builder::open(store)?;
    let mut hours = b0.hours()?;
    hours.sort_unstable();
    ensure!(hours.len() >= 6, "need at least 6 hours in store");

    // Pick a window: 1 min before to 150 min after a time (cuts first and last hour).
    let anchor = hours[2] * HOUR + 17 * 60_000;
    let since_ms = anchor - 60_000;
    let until_ms = anchor + 150 * 60_000;
    let first_h = since_ms.div_euclid(HOUR) - 1;
    let last_h = (until_ms - 1).div_euclid(HOUR) + 1;
    let build_hours: Vec<i64> = hours
        .iter()
        .copied()
        .filter(|h| (first_h..=last_h).contains(h))
        .collect();

    // Pick ~200 active tokens in [since_ms, until_ms] via volume_search.
    let reader = ColumnsReader::open(store, Live::Off)?;
    let mut params = vec![
        ("since".into(), (since_ms / 1000).to_string()),
        ("until".into(), (until_ms / 1000).to_string()),
        ("limit".into(), n_tokens.to_string()),
        ("allowPartial".into(), "true".into()),
    ];
    let mut mints: Vec<String> = Vec::new();
    while mints.len() < n_tokens {
        let v = reader
            .volume_search(&params)
            .map_err(|e| anyhow::anyhow!("{}: {}", e.code, e.message))?;
        let items = v["items"].as_array().context("items")?;
        for it in items {
            if let Some(m) = it["mint"].as_str() {
                mints.push(m.to_owned());
                if mints.len() >= n_tokens {
                    break;
                }
            }
        }
        let Some(cur) = v["nextCursor"].as_str() else {
            break;
        };
        params.retain(|(k, _)| k != "cursor");
        params.push(("cursor".into(), cur.to_owned()));
    }
    drop(reader);
    eprintln!(
        "Selected {} tokens in [{}, {}) covering {} hours: {:?}",
        mints.len(),
        since_ms,
        until_ms,
        build_hours.len(),
        build_hours
    );

    // Build v4 cols.t2 into `derived_out` (never writing into `store`).
    let t_build = Instant::now();
    let next_h = AtomicUsize::new(0);
    let sizes = std::sync::Mutex::new(Vec::<(i64, String, u64, u64)>::new());
    std::thread::scope(|s| -> Result<()> {
        let mut hs = Vec::new();
        for _ in 0..threads.min(build_hours.len().max(1)) {
            let next_h = &next_h;
            let build_hours = &build_hours;
            let sizes = &sizes;
            let derived_out = &derived_out;
            hs.push(s.spawn(move || -> Result<()> {
                let mut b = Builder::open(store)?.with_derived_dir(derived_out.clone());
                loop {
                    let i = next_h.fetch_add(1, Ordering::Relaxed);
                    if i >= build_hours.len() {
                        break;
                    }
                    let h = build_hours[i];
                    let name = b.name(h)?.context("hour name")?;
                    let v3_bytes = std::fs::metadata(history_columns::derived::path(store, &name))
                        .map_or(0, |m| m.len());
                    match b.build(h, false)? {
                        Built::Written(_) | Built::Current => {}
                        Built::Skipped(w) => anyhow::bail!("skipped hour {h}: {w}"),
                    }
                    let v = b.verify(h)?;
                    ensure!(v == Verified::Same, "verify failed for hour {h}: {v:?}");
                    let v4_bytes =
                        std::fs::metadata(history_columns::derived::path(derived_out, &name))
                            .map_or(0, |m| m.len());
                    sizes.lock().unwrap().push((h, name, v3_bytes, v4_bytes));
                }
                Ok(())
            }));
        }
        for h in hs {
            h.join().unwrap()?;
        }
        Ok(())
    })?;
    let build_ms = t_build.elapsed().as_secs_f64() * 1e3;
    let mut sizes = sizes.into_inner().unwrap();
    sizes.sort_by_key(|x| x.0);
    let v3_total: u64 = sizes.iter().map(|x| x.2).sum();
    let v4_total: u64 = sizes.iter().map(|x| x.3).sum();
    let growth_pct = if v3_total > 0 {
        (v4_total as f64 - v3_total as f64) / v3_total as f64 * 100.0
    } else {
        0.0
    };
    eprintln!(
        "Built & verified {} v4 hours in {:.0} ms: v3={:.2} MB -> v4={:.2} MB ({:+.2}%)",
        sizes.len(),
        build_ms,
        v3_total as f64 / 1e6,
        v4_total as f64 / 1e6,
        growth_pct
    );

    // Cold-cache measurement: Old path (blocks, market_columns_listed: false) vs New path (v4 cols.t2, market_columns_listed: true).
    let old = run_workload(store, None, &mints, since_ms, until_ms, false, threads)?;
    let new = run_workload(
        store,
        Some(&derived_out),
        &mints,
        since_ms,
        until_ms,
        true,
        threads,
    )?;

    // Verify 100% byte-for-byte equivalence across all 200 real tokens!
    let mut diffs = 0usize;
    for (i, (a, b)) in old.digests.iter().zip(&new.digests).enumerate() {
        if a != b {
            eprintln!("DIFF on token {}: old={} new={}", mints[i], a, b);
            diffs += 1;
        }
    }
    ensure!(
        diffs == 0 && old.batches == new.batches && old.rows == new.rows,
        "equivalence failed: diffs={diffs}, batches={} vs {}, rows={} vs {}",
        old.batches,
        new.batches,
        old.rows,
        new.rows
    );

    let report = json!({
        "tokens": mints.len(),
        "threads": threads,
        "window_ms": [since_ms, until_ms],
        "hours_built": sizes.len(),
        "build_and_verify_ms": build_ms.round(),
        "cols_size": {
            "v3_bytes": v3_total,
            "v4_bytes": v4_total,
            "growth_pct": (growth_pct * 100.0).round() / 100.0,
        },
        "old_path_blocks": {
            "wall_ms": old.wall_ms.round(),
            "cpu_ms": old.cpu_ms.round(),
            "disk_read_bytes": old.disk_read_bytes,
            "rchar_bytes": old.rchar_bytes,
            "derived_hours": old.derived_hours,
            "batches": old.batches,
            "rows": old.rows,
        },
        "new_path_v4_cols": {
            "wall_ms": new.wall_ms.round(),
            "cpu_ms": new.cpu_ms.round(),
            "disk_read_bytes": new.disk_read_bytes,
            "rchar_bytes": new.rchar_bytes,
            "derived_hours": new.derived_hours,
            "batches": new.batches,
            "rows": new.rows,
        },
        "speedup": {
            "wall_x": ((old.wall_ms / new.wall_ms) * 100.0).round() / 100.0,
            "cpu_x": ((old.cpu_ms / new.cpu_ms) * 100.0).round() / 100.0,
            "disk_read_reduction_x": if new.disk_read_bytes > 0 {
                ((old.disk_read_bytes as f64 / new.disk_read_bytes as f64) * 100.0).round() / 100.0
            } else { 0.0 },
        },
        "real_store_equivalence_ok": diffs == 0,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
