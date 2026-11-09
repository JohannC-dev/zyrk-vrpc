//! Cost of reading a whole window hour by hour (`read_hour` + `after_hour`), as a
//! funrun guest does, on a real store slice. Prints the time of each scope (best
//! of N, plus first run) and where it goes (feature `profile`).
//!
//!   cargo run --release -p history-columns --features profile --example wallet_cost -- \
//!       STORE_DIR SINCE_MS UNTIL_MS RUNS [wallet:ADDR|token:MINT|auto-tokens]...
//!
//! `auto-tokens` picks, from `token_days` of the window: the busiest mint, the
//! mints at the 99th, 90th and 50th percentile of rows.
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, profile};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{collections::HashMap, os::unix::fs::FileExt, path::Path, time::Instant};
use token_history::thp2::parse_entries;

fn auto_tokens(dir: &Path, since: i64, until: i64) -> Result<Vec<(String, u64)>> {
    let db = Connection::open(dir.join("index.sqlite"))?;
    let (h0, h1) = (since / 3_600_000, until / 3_600_000);
    let mut rows: HashMap<u32, u64> = HashMap::new();
    let mut st = db.prepare("SELECT mint,day,blocks FROM token_days")?;
    let mut q = st.query([])?;
    while let Some(r) = q.next()? {
        let (mint, day, blob): (u32, i64, Vec<u8>) = (r.get(0)?, r.get(1)?, r.get(2)?);
        for e in parse_entries(&blob, 4)? {
            let h = day * 24 + e[0] as i64;
            if (h0..h1).contains(&h) {
                *rows.entry(mint).or_default() += e[3];
            }
        }
    }
    let mut v: Vec<(u32, u64)> = rows.into_iter().collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.1));
    let addrs = std::fs::File::open(dir.join("addrs.bin"))?;
    let pick = [0, v.len() / 100, v.len() / 10, v.len() / 2];
    pick.iter()
        .map(|&i| {
            let mut k = [0u8; 32];
            addrs.read_exact_at(&mut k, v[i].0 as u64 * 32)?;
            Ok((bs58::encode(k).into_string(), v[i].1))
        })
        .collect()
}

fn run(reader: &ColumnsReader, scope: &Scope, since: i64, until: i64) -> (usize, usize, f64) {
    let mut r = ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
    };
    let (mut hours, mut ops) = (0, 0);
    let t = Instant::now();
    while let Some(b) = reader.read_hour(&r).unwrap() {
        r.after_hour = Some(b.hour);
        hours += 1;
        ops += b.len;
    }
    (hours, ops, t.elapsed().as_secs_f64() * 1000.0)
}

/// A batch with address indices replaced by the addresses (dictionary order is
/// not part of the contract), as JSON.
fn normalized(b: &HourBatch) -> Value {
    let mut v = serde_json::to_value(b).unwrap();
    let a = &b.addresses;
    let o = v.as_object_mut().unwrap();
    o.remove("addresses");
    let name = |i: i64| {
        if i < 0 {
            Value::Null
        } else {
            Value::String(a[i as usize].clone())
        }
    };
    o.insert(
        "mint".into(),
        b.mint.iter().map(|&i| name(i as i64)).collect(),
    );
    o.insert(
        "quote_mint".into(),
        b.quote_mint.iter().map(|&i| name(i as i64)).collect(),
    );
    o.insert(
        "pool".into(),
        b.pool.iter().map(|&i| name(i as i64)).collect(),
    );
    o.insert(
        "trader".into(),
        b.trader.iter().map(|&i| name(i as i64)).collect(),
    );
    v
}

fn batches(
    reader: &ColumnsReader,
    scope: &Scope,
    since: i64,
    until: i64,
    sigs: bool,
) -> Vec<HourBatch> {
    let mut r = ReadRequest {
        scope: scope.clone(),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: sigs,
        allow_partial: true,
        after_hour: None,
    };
    let mut out = Vec::new();
    while let Some(b) = reader.read_hour(&r).unwrap() {
        r.after_hour = Some(b.hour);
        out.push(b);
    }
    out
}

fn main() -> Result<()> {
    if std::env::var("COMPARE").is_ok() {
        // Same reads with and without the wallet file: every batch must be equal.
        let a: Vec<String> = std::env::args().collect();
        let dir = Path::new(&a[1]);
        let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
        let reader = ColumnsReader::open(dir, Live::Off)?;
        for w in &a[5..] {
            let w = w.strip_prefix("wallet:").unwrap_or(w);
            for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
                for (s, u) in [(since, until), (since + 1_234_567, until - 7_654_321)] {
                    let scope = Scope::Wallet(w.into());
                    let mut r = ReadRequest {
                        scope: scope.clone(),
                        since_ms: s,
                        until_ms: u,
                        side,
                        with_signatures: false,
                        allow_partial: true,
                        after_hour: None,
                    };
                    let mut run = |file: bool| {
                        unsafe {
                            std::env::set_var("THP2_WALLET_FILE", if file { "1" } else { "0" })
                        };
                        r.after_hour = None;
                        let mut out = Vec::new();
                        while let Some(b) = reader.read_hour(&r).unwrap() {
                            r.after_hour = Some(b.hour);
                            out.push(normalized(&b));
                        }
                        out
                    };
                    let (old, new) = (run(false), run(true));
                    let ops: u64 = old.iter().map(|b| b["len"].as_u64().unwrap()).sum();
                    println!(
                        "{}",
                        json!({"wallet": w, "side": format!("{side:?}"), "window": [s, u], "hours": old.len(), "ops": ops, "equal": old == new})
                    );
                    assert!(old == new, "batches differ");
                }
            }
        }
        let _ = batches;
        return Ok(());
    }
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let runs: usize = a[4].parse()?;
    let mut scopes = Vec::new();
    for s in &a[5..] {
        if s == "auto-tokens" {
            for (m, rows) in auto_tokens(dir, since, until)? {
                eprintln!("token {m}: {rows} rows in window");
                scopes.push(Scope::Token(m));
            }
        } else if let Some(w) = s.strip_prefix("wallet:") {
            scopes.push(Scope::Wallet(w.into()));
        } else if let Some(m) = s.strip_prefix("token:") {
            scopes.push(Scope::Token(m.into()));
        }
    }
    for scope in scopes {
        // A fresh reader per scope: first run includes opening the connection.
        let reader = ColumnsReader::open(dir, Live::Off)?;
        profile::take();
        let first = run(&reader, &scope, since, until);
        let first_profile = profile::take();
        let mut best = f64::MAX;
        let mut best_profile = Vec::new();
        for _ in 0..runs {
            let r = run(&reader, &scope, since, until);
            let p = profile::take();
            if r.2 < best {
                best = r.2;
                best_profile = p;
            }
        }
        let fmt = |p: &[(&str, u64)]| {
            p.iter()
                .map(|(n, v)| {
                    if n.ends_with("(count)") {
                        json!([n, v])
                    } else {
                        json!([n, (*v as f64 / 1e6 * 100.0).round() / 100.0])
                    }
                })
                .collect::<Vec<_>>()
        };
        println!(
            "{}",
            json!({"scope": format!("{scope:?}"), "hours": first.0, "ops": first.1,
                "first_ms": first.2, "best_ms": best, "first_profile_ms": fmt(&first_profile),
                "best_profile_ms": fmt(&best_profile)})
        );
    }
    Ok(())
}
