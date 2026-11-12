//! Cost of `/totals` (with `metadata`) and `/info` on a real store: blocks
//! read and best-of-N ms (fresh store each run, so no block cache is shared
//! between runs). `--pick N` adds the N busiest tokens (largest posting lists).
//! `--migrate` upgrades a version 0 index first: run it on a copy.
//!
//!   cargo run --release --example token_info_cost -- STORE RUNS [--migrate] [--pick N] [MINT...]
use anyhow::Result;
use serde_json::json;
use std::{path::Path, time::Instant};
use token_history::{serve::query, thp2::Store};

fn measure(
    dir: &Path,
    runs: usize,
    f: &dyn Fn(&mut Store) -> Result<serde_json::Value>,
) -> Result<(f64, u64, serde_json::Value)> {
    let (mut best, mut blocks, mut out) = (f64::MAX, 0, serde_json::Value::Null);
    for _ in 0..runs {
        let mut s = Store::snapshot(dir)?;
        let t = Instant::now();
        // An error (`query_work_limit`) is reported with its cost.
        out = f(&mut s).unwrap_or_else(|e| json!({"error": e.to_string()}));
        best = best.min(t.elapsed().as_secs_f64() * 1000.0);
        blocks = s.blocks_read;
    }
    Ok((best, blocks, out))
}

fn busiest(dir: &Path, n: usize) -> Result<Vec<String>> {
    let db = rusqlite::Connection::open_with_flags(
        dir.join("index.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut st = db.prepare(&format!(
        "SELECT k.addr FROM {} t JOIN keys k ON k.id=t.mint GROUP BY t.mint ORDER BY sum(length(t.blocks)) DESC LIMIT ?1",
        token_history::thp2::TokenLayout::of(&db)?.blocks()
    ))?;
    let addrs = st.query_map([n], |r| r.get::<_, Vec<u8>>(0))?;
    addrs.map(|a| Ok(bs58::encode(a?).into_string())).collect()
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let runs: usize = a[2].parse()?;
    if a.iter().any(|x| x == "--migrate") {
        token_history::thp2::migrate_index(&rusqlite::Connection::open(dir.join("index.sqlite"))?)?;
    }
    let pick = a.iter().position(|x| x == "--pick");
    let mut mints: Vec<String> = a[3..]
        .iter()
        .enumerate()
        .filter(|(i, x)| !x.starts_with("--") && pick.is_none_or(|p| i + 3 != p + 1))
        .map(|(_, x)| x.clone())
        .collect();
    if let Some(p) = pick {
        mints.extend(busiest(dir, a[p + 1].parse()?)?);
    }
    for mint in &mints {
        let (totals_ms, totals_blocks, t) = measure(dir, runs, &|s| {
            query::token_totals(s, mint, &Default::default())
        })?;
        let (info_ms, info_blocks, i) = measure(dir, runs, &|s| query::token_info(s, mint))?;
        println!(
            "{}",
            json!({"mint":mint,"buys":t["buys"],"sells":t["sells"],"error":t["error"],
                "totals":{"ms":(totals_ms*1000.0).round()/1000.0,"blocks":totals_blocks},
                "info":{"ms":(info_ms*1000.0).round()/1000.0,"blocks":info_blocks},
                "metadata":i["metadata"],
                "created":i["createdMs"].is_number(),"sameMetadata":t["metadata"]==i["metadata"]})
        );
    }
    Ok(())
}
