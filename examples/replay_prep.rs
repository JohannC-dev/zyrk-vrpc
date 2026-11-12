//! Cost of preparing the hours of a replay window (`/internal/v1/replay/events`)
//! on a real store, the current way (blocks read in groups) against the
//! previous one (one query and one read per block): reads issued, time, and
//! whether both give the same items for the window.
//!
//!   cargo run --release --example replay_prep -- STORE SINCE_MS UNTIL_MS (MINT,..|top:N[@HOUR]|all) [RUNS]
//!
//! `top:N` picks the N busiest tokens of the window's first hour (of hour
//! `HOUR` with `@HOUR`, e.g. the neighbour before, to see its rows).
//! Each hour file the window reads (its own hours and one neighbour on each
//! side) is prepared RUNS times each way (default 3), alternating; the best
//! CPU time is kept (the wall time is printed too: it varies with the load).
//! Runs are written under `$TOKEN_API_REPLAY_DIR` (default the temporary
//! directory) and deleted. `REPLAY_GROUP_BYTES=N` reads blocks N compressed
//! bytes at a time instead of `thp2::BLOCK_GROUP_BYTES`; `REPLAY_ONLY=new`
//! (or `old`) prepares one way only. `REPLAY_PRINT_MINTS=1` prints the
//! tokens `top:N` picks (to pass them by name to a cold run) and stops.
//! The hours are those `replay/events` reads: a neighbour whose row bounds
//! prove it holds no row of the window is left out (and listed as such);
//! `REPLAY_BOUNDS=off` reads every neighbour, as before the bounds. A last
//! line sums the hours prepared, CPU, bytes read, bytes read from storage
//! (cold: evict the store's pages first) of the way prepared last.
use anyhow::{Result, ensure};
use serde_json::Value;
use std::{collections::HashMap, collections::HashSet, path::Path, time::Instant};
use token_history::{serve::replay, thp2::Store};

const HOUR: i64 = 3_600_000;

fn busiest(s: &mut Store, hour: i64, n: usize) -> Result<HashSet<String>> {
    let blocks: u32 =
        s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let mut count: HashMap<String, u64> = HashMap::new();
    for b in 0..blocks {
        for row in s.block(hour, b)?.1 {
            if let Some(m) = row["mint"].as_str() {
                *count.entry(m.to_owned()).or_default() += 1;
            }
        }
    }
    let mut v: Vec<(String, u64)> = count.into_iter().collect();
    v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    Ok(v.into_iter().take(n).map(|x| x.0).collect())
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let runs: usize = a.get(5).map_or(Ok(3), |r| r.parse())?;
    if let Ok(n) = std::env::var("REPLAY_GROUP_BYTES") {
        token_history::thp2::TEST_BLOCK_GROUP_BYTES
            .store(n.parse()?, std::sync::atomic::Ordering::Relaxed);
    }
    let only = std::env::var("REPLAY_ONLY").ok();
    let mut s = Store::snapshot(dir)?;
    let mints = match a[4].as_str() {
        "all" => None,
        t if t.starts_with("top:") => {
            let t0 = Instant::now();
            let (n, hour) = match t[4..].split_once('@') {
                Some((n, h)) => (n.parse()?, h.parse()?),
                None => (t[4..].parse()?, since.div_euclid(HOUR)),
            };
            let m = busiest(&mut s, hour, n)?;
            eprintln!("picked {} tokens in {:?}", m.len(), t0.elapsed());
            if std::env::var_os("REPLAY_PRINT_MINTS").is_some() {
                let mut v: Vec<&String> = m.iter().collect();
                v.sort();
                println!("{}", v.into_iter().cloned().collect::<Vec<_>>().join(","));
                return Ok(());
            }
            Some(m)
        }
        m => Some(m.split(',').map(str::to_owned).collect()),
    };
    drop(s);
    if std::env::var("REPLAY_BOUNDS").is_ok_and(|v| v == "off") {
        replay::HOUR_BOUNDS_OFF.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let plan = replay::window_hours(dir, (since, until), mints.is_none())?;
    let mut total = (0u64, 0.0f64, 0u64, 0u64, 0u64);
    for &(hour, read) in &plan {
        if !read {
            println!("hour {hour} left out: no row of the window (row bounds)");
            continue;
        }
        let mut best: [Option<Value>; 2] = [None, None];
        for _ in 0..runs {
            for (i, legacy) in [true, false].into_iter().enumerate() {
                if only.as_deref().is_some_and(|o| (o == "new") == legacy) {
                    best[i] = Some(Value::Null);
                    continue;
                }
                let r = replay::prepare_stats(dir, hour, mints.clone(), (since, until), legacy)?;
                if best[i]
                    .as_ref()
                    .is_none_or(|b| r["cpuMs"].as_f64() < b["cpuMs"].as_f64())
                {
                    best[i] = Some(r);
                }
            }
        }
        let [Some(old), Some(new)] = best else {
            unreachable!()
        };
        let both = !old.is_null() && !new.is_null();
        for k in [
            "digest",
            "preparedBytes",
            "operations",
            "normalizationSkipped",
            "ordered",
            "itemsInWindow",
        ] {
            ensure!(
                !both || old[k] == new[k],
                "hour {hour}: {k} differs: {} vs {}",
                old[k],
                new[k]
            );
        }
        let last = if new.is_null() { &old } else { &new };
        total.0 += 1;
        total.1 += last["cpuMs"].as_f64().unwrap_or(0.0);
        total.2 += last["readBytes"].as_u64().unwrap_or(0);
        total.3 += last["storageReadBytes"].as_u64().unwrap_or(0);
        total.4 += last["itemsInWindow"].as_u64().unwrap_or(0);
        for r in [&old, &new].into_iter().filter(|r| !r.is_null()) {
            println!(
                "hour {hour} {:6} | items {:>7} in window {:>7} | blocks {:>4} preads {:>4} read syscalls {:>6} | storage read {:>10} bytes | cpu {:>9.1} ms wall {:>9.1} ms | {:>9} bytes",
                if r["legacy"] == true {
                    "before"
                } else {
                    "after"
                },
                r["operations"],
                r["itemsInWindow"],
                r["blocksRead"],
                r["blockPreads"],
                r["readSyscalls"],
                r["storageReadBytes"],
                r["cpuMs"].as_f64().unwrap_or(0.0),
                r["ms"].as_f64().unwrap_or(0.0),
                r["preparedBytes"],
            );
        }
    }
    println!(
        "{}",
        serde_json::json!({"hoursPrepared": total.0, "hoursListed": plan.len(), "cpuMs": total.1,
            "readBytes": total.2, "storageReadBytes": total.3, "itemsInWindow": total.4})
    );
    Ok(())
}
