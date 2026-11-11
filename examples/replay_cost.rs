//! Speed of the replay source (`/internal/v1/replay/events`) on a real store:
//! every page of a window, for one token, the N busiest tokens of the first
//! hour, or every token. Prints events/s and simulated hours per minute (of
//! the read side only: funrun adds its executions, see docs/FUNCTIONS.md).
//! Hours are prepared on the replay pool, as in token-api: a call answered
//! `503 replay_preparing` (or `429 replay_busy`) is retried after its
//! `retryAfterMs`, so the time includes the preparations. A price replay
//! needs tokens (not `all`).
//!
//!   cargo run --release --example replay_cost -- STORE SINCE_MS UNTIL_MS (MINT|top:N|all) [price]
//!
//! `REPLAY_DUMP=FILE` also writes every page, one JSON per line (the input
//! of funrun's `replay_bench`). `REPLAY_LEGACY=1` prepares hours the
//! previous way (every row built, one read per block), to compare.
use anyhow::{Result, bail};
use serde_json::Value;
use std::{collections::HashMap, path::Path, thread, time::Duration, time::Instant};
use token_history::{
    serve::{
        query::{ApiError, Params},
        replay,
    },
    thp2::Store,
};

/// Calls `f` until it is no longer preparing; returns the result and the
/// time spent waiting.
fn poll(
    f: fn(&mut Store, &Params) -> Result<Value>,
    s: &mut Store,
    p: &Params,
) -> Result<(Value, Duration)> {
    let mut waited = Duration::ZERO;
    loop {
        match f(s, p) {
            Ok(v) => return Ok((v, waited)),
            Err(e) => {
                let Some(a) = e.downcast_ref::<ApiError>() else {
                    return Err(e);
                };
                if !matches!(a.code, "replay_preparing" | "replay_busy") {
                    return Err(e);
                }
                if waited.as_secs().is_multiple_of(30) && waited.subsec_millis() < 250 {
                    eprintln!("waiting {:?}: {} {}", waited, a.code, a.detail);
                }
                // Polled faster than advised: the measure is the point here.
                let ms = a.detail["retryAfterMs"].as_u64().unwrap_or(1000).min(250);
                thread::sleep(Duration::from_millis(ms));
                waited += Duration::from_millis(ms);
            }
        }
    }
}

fn busiest(s: &mut Store, hour: i64, n: usize) -> Result<Vec<String>> {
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
    if std::env::var_os("REPLAY_LEGACY").is_some() {
        replay::LEGACY_PREPARE.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let mut s = Store::snapshot(dir)?;
    let mints = match a[4].as_str() {
        "all" => None,
        t if t.starts_with("top:") => {
            let n = t[4..].parse()?;
            let t0 = Instant::now();
            let m = busiest(&mut s, since.div_euclid(3_600_000), n)?;
            eprintln!("picked {} tokens in {:?}", m.len(), t0.elapsed());
            Some(m.join(","))
        }
        m => Some(m.to_owned()),
    };
    let mut p: Params = [
        ("since_ms", since.to_string()),
        ("until_ms", until.to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    if let Some(m) = &mints {
        p.insert("mints".into(), m.clone());
    }
    let price = a.get(5).is_some_and(|x| x == "price");
    let t0 = Instant::now();
    if price {
        if mints.is_none() {
            bail!("a price replay needs tokens (MINT or top:N)");
        }
        p.insert("mode".into(), "both".into());
        p.insert("factor".into(), "1.5".into());
        p.insert("duration_ms".into(), "60000".into());
        let (r, _) = poll(replay::price_signals, &mut s, &p)?;
        let secs = t0.elapsed().as_secs_f64();
        let ops = r["workCost"]["operations"].as_f64().unwrap_or(0.0);
        println!(
            "price replay: {} signals/gaps, {ops} items, {secs:.2} s, {:.0} items/s, {:.1} simulated h/min",
            r["items"].as_array().map_or(0, Vec::len),
            ops / secs,
            (until - since) as f64 / 3_600_000.0 / (secs / 60.0)
        );
        return Ok(());
    }
    p.insert("limit".into(), "1000".into());
    let mut dump = match std::env::var("REPLAY_DUMP") {
        Ok(path) => Some(std::io::BufWriter::new(std::fs::File::create(path)?)),
        Err(_) => None,
    };
    let (mut items, mut pages, mut prepare_ms, mut blocks) = (0u64, 0u64, 0.0, 0u64);
    let mut first_page_ms = None;
    let mut fallback = 0u64;
    let mut waited = Duration::ZERO;
    // Chain order check: (hour file, slot, txIndex, eventIndex) never goes back.
    let (mut last, mut disorder) = ((0i64, 0u64, 0u64, 0u64), 0u64);
    loop {
        let (r, w) = poll(replay::events, &mut s, &p)?;
        waited += w;
        pages += 1;
        if let Some(d) = &mut dump {
            use std::io::Write;
            serde_json::to_writer(&mut *d, &r)?;
            d.write_all(b"\n")?;
        }
        for i in r["items"].as_array().into_iter().flatten() {
            let o = &i["order"];
            let Some(tx) = o["txIndex"].as_u64() else {
                continue;
            };
            let hour: i64 = o["ord"]
                .as_str()
                .unwrap_or("0")
                .split(':')
                .next()
                .unwrap_or("0")
                .parse()?;
            let k = (
                hour,
                o["slot"].as_u64().unwrap_or(0),
                tx,
                o["eventIndex"].as_u64().unwrap_or(u64::from(u16::MAX)),
            );
            if k < last {
                disorder += 1;
            }
            last = k;
        }
        let n = r["items"].as_array().map_or(0, Vec::len) as u64;
        fallback += r["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|i| i["order"]["txIndex"].is_null())
            .count() as u64;
        items += n;
        prepare_ms += r["workCost"]["prepareMs"].as_f64().unwrap_or(0.0);
        blocks += r["workCost"]["blocksRead"].as_u64().unwrap_or(0);
        first_page_ms.get_or_insert(t0.elapsed().as_secs_f64() * 1000.0);
        match r["nextCursor"].as_str() {
            Some(c) => {
                p.insert("cursor".into(), c.to_owned());
            }
            None => break,
        }
    }
    let secs = t0.elapsed().as_secs_f64();
    println!(
        "{} : {items} events ({fallback} without chain position, {disorder} out of chain order), {pages} pages, {secs:.2} s \
         (first page {:.0} ms, preparing {prepare_ms:.0} ms on the pool, {:.0} ms waited, {blocks} blocks), \
         {:.0} events/s, {:.1} simulated h/min",
        a[4],
        first_page_ms.unwrap_or(0.0),
        waited.as_secs_f64() * 1000.0,
        items as f64 / secs,
        (until - since) as f64 / 3_600_000.0 / (secs / 60.0)
    );
    Ok(())
}
