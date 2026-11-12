//! Token reads on a real store (best of N, ms): every page of the token's
//! operations, its totals, and the market volume search over the window and
//! over its first hour. With `--split-hours`, first rewrites the token rows as
//! one row per (mint, day, hour), from the blocks, as THP2 storage v2 seals
//! them (to compare with whole-day rows of index version 0).
//!
//!   cargo run --release --example token_cost -- STORE SINCE_MS UNTIL_MS RUNS MINT... [--split-hours]
use anyhow::Result;
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Instant};
use token_history::{
    history::{Curves, mint_key},
    serve::{http::parse_query, query},
    thp2::{Store, TokenLayout, delete_token_rows, put_token_row},
};

type TokenRow = (u32, i64, i64, Vec<u8>, Vec<u8>);

fn split_hours(dir: &Path) -> Result<()> {
    let mut s = Store::open(dir)?;
    let mut hours: Vec<i64> = s.hours.keys().copied().collect();
    hours.sort_unstable();
    // (mint, day, hod, blocks, curves)
    let mut out: Vec<TokenRow> = Vec::new();
    for hour in hours {
        let n: u32 =
            s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                r.get(0)
            })?;
        let mut rows: BTreeMap<String, (Vec<u8>, Curves)> = BTreeMap::new();
        for b in 0..n {
            let block = s.block(hour, b)?.1.to_vec();
            let mut start = 0;
            while start < block.len() {
                let mint = mint_key(&block[start]).to_owned();
                let mut end = start;
                while end < block.len() && mint_key(&block[end]) == mint {
                    end += 1;
                }
                let e = rows.entry(mint.clone()).or_default();
                for x in [
                    hour.rem_euclid(24) as u128,
                    b as u128,
                    start as u128,
                    (end - start) as u128,
                ] {
                    token_history::packed2::uint(&mut e.0, x);
                }
                if !mint.is_empty() {
                    for r in &block[start..end] {
                        e.1.add_row(r);
                    }
                }
                start = end;
            }
        }
        for (mint, (blocks, curves)) in rows {
            let Some(id) = s.id(&mint)? else { continue };
            out.push((
                id,
                hour.div_euclid(24),
                hour.rem_euclid(24),
                blocks,
                curves.encode()?,
            ));
        }
    }
    drop(s);
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    while delete_token_rows(&db, "1", rusqlite::params![], 500)? > 0 {}
    let t = db.unchecked_transaction()?;
    let layout = TokenLayout::of(&t)?;
    for r in out {
        put_token_row(&t, layout, (r.0, r.1, r.2), &r.3, &r.4)?;
    }
    t.commit()?;
    Ok(())
}

fn best(runs: usize, f: &mut dyn FnMut() -> Result<()>) -> Result<f64> {
    let mut b = f64::MAX;
    for _ in 0..runs {
        let t = Instant::now();
        f()?;
        b = b.min(t.elapsed().as_secs_f64() * 1000.0);
    }
    Ok(b)
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let runs: usize = a[4].parse()?;
    if a.iter().any(|x| x == "--split-hours") {
        let t = Instant::now();
        split_hours(dir)?;
        eprintln!("{}", json!({"split_seconds": t.elapsed().as_secs_f64()}));
    }
    for mint in a[5..].iter().filter(|x| !x.starts_with("--")) {
        let pages = best(runs, &mut || {
            let mut cursor: Option<String> = None;
            loop {
                let mut q =
                    format!("since_ms={since}&until_ms={until}&limit=1000&allow_partial=true");
                if let Some(c) = &cursor {
                    q.push_str(&format!("&cursor={c}"));
                }
                let v =
                    query::token_operations(&mut Store::snapshot(dir)?, mint, &parse_query(&q))?;
                cursor = v["nextCursor"].as_str().map(str::to_owned);
                if cursor.is_none() {
                    return Ok(());
                }
            }
        })?;
        let totals = best(runs, &mut || {
            query::token_totals(&mut Store::snapshot(dir)?, mint, &Default::default())?;
            Ok(())
        })?;
        println!(
            "{}",
            json!({"mint": mint, "pages_ms": pages, "totals_ms": totals})
        );
    }
    for (name, (s, u)) in [
        ("window", (since, until)),
        ("first_hour", (since, since + 3_600_000)),
    ] {
        let v = best(runs, &mut || {
            let q = format!(
                "since={}&until={}&limit=1000&allow_partial=true",
                s / 1000,
                u / 1000
            );
            query::volume_search(&Store::snapshot(dir)?, &parse_query(&q))?;
            Ok(())
        })?;
        println!("{}", json!({"volume_search": name, "ms": v}));
    }
    Ok(())
}
