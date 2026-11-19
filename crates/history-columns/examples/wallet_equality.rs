//! Fingerprints of wallet reads on a real store, to compare two builds of the
//! readers (the `wallet_trades` table before THP2 storage v2, `wallets.t2`
//! after): every hour batch of `read_hour` (funrun) and every page of the HTTP
//! routes, for each wallet, window and side. Run it with the old binary, then
//! with the new one, and diff the two outputs.
//!
//!   cargo run --release -p history-columns --example wallet_equality -- \
//!       STORE_DIR WALLETS_FILE > out.jsonl
//!
//! What a page keeps: items, coverage and `partial`. Cursors are followed but
//! not compared (their generation hashes the hour revision, whose definition
//! changed), nor is `workCost`. Batches have their address indices replaced by
//! the addresses (dictionary order is not part of the contract).
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, HourBatch, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Instant};
use token_history::{
    serve::{http::parse_query, query},
    thp2::Store,
};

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
    for (k, col) in [("mint", &b.mint), ("quote_mint", &b.quote_mint)] {
        o.insert(k.into(), col.iter().map(|&i| name(i as i64)).collect());
    }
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

fn digest(v: &Value) -> String {
    format!("{:x}", Sha256::digest(v.to_string()))[..24].to_owned()
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let wallets: Vec<String> = std::fs::read_to_string(&a[2])?
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
        .collect();
    let s = Store::open(dir)?;
    let lo = *s.hours.keys().min().unwrap() * 3_600_000;
    let hi = (*s.hours.keys().max().unwrap() + 1) * 3_600_000;
    drop(s);
    let windows = [
        (lo, hi),
        (lo + 2_234_567, hi - 1_654_321),
        (lo + 10 * 3_600_000 + 61_000, lo + 13 * 3_600_000 - 59_000),
    ];
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let (mut funrun_ms, mut http_ms) = (0f64, 0f64);
    for w in &wallets {
        for (since, until) in windows {
            for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
                let mut r = ReadRequest {
                    scope: Scope::Wallet(w.clone()),
                    since_ms: since,
                    until_ms: until,
                    side,
                    with_signatures: true,
                    allow_partial: true,
                    after_hour: None,
                    with_market: false,
                    with_events: false,
                    with_order: false,
                    with_tx: false,
                    columns: None,
                    market_columns_listed: false,
                };
                let t = Instant::now();
                let mut out = Vec::new();
                let mut ops = 0;
                loop {
                    match reader.read_hour(&r) {
                        Ok(Some(b)) => {
                            r.after_hour = Some(b.hour);
                            ops += b.len;
                            out.push(normalized(&b));
                        }
                        Ok(None) => break,
                        Err(e) => {
                            out.push(json!({"error": e.code}));
                            break;
                        }
                    }
                }
                funrun_ms += t.elapsed().as_secs_f64() * 1000.0;
                println!(
                    "{}",
                    json!({"wallet": w, "path": "read_hour", "window": [since, until], "side": format!("{side:?}"),
                        "batches": out.len(), "ops": ops, "digest": digest(&Value::Array(out))})
                );
            }
            for buys in [false, true] {
                let t = Instant::now();
                let mut cursor: Option<String> = None;
                let mut pages = Vec::new();
                let mut items = 0;
                loop {
                    let mut q =
                        format!("since_ms={since}&until_ms={until}&limit=500&allow_partial=true");
                    if let Some(c) = &cursor {
                        q.push_str(&format!("&cursor={c}"));
                    }
                    let p = parse_query(&q);
                    let mut s = Store::snapshot(dir)?;
                    let page = if buys {
                        query::wallet_buys(&mut s, w, &p)
                    } else {
                        query::wallet_operations(&mut s, w, &p)
                    };
                    let page = match page {
                        Ok(v) => v,
                        Err(e) => {
                            pages.push(json!({"error": format!("{e:#}")}));
                            break;
                        }
                    };
                    items += page["items"].as_array().map_or(0, Vec::len);
                    pages.push(json!({"items": page["items"], "coverage": page["coverage"], "partial": page["partial"]}));
                    match page["nextCursor"].as_str() {
                        Some(c) => cursor = Some(c.to_owned()),
                        None => break,
                    }
                }
                http_ms += t.elapsed().as_secs_f64() * 1000.0;
                println!(
                    "{}",
                    json!({"wallet": w, "path": if buys {"http_buys"} else {"http_operations"}, "window": [since, until],
                        "pages": pages.len(), "items": items, "digest": digest(&Value::Array(pages))})
                );
            }
        }
    }
    eprintln!("{}", json!({"read_hour_ms": funrun_ms, "http_ms": http_ms}));
    Ok(())
}
