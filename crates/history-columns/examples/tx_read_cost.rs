//! Read cost of `with_tx` (and `with_order`): token reads of the most active
//! mints of one hour, best of N, per option set.
//!
//!   cargo run --release -p history-columns --example tx_read_cost -- \
//!       STORE_DIR HOUR_NAME MINTS RUNS
use anyhow::{Context, Result};
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use std::{collections::HashMap, path::Path, time::Instant};
use token_history::thp2::{Store, hour_id};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(a.get(1).context("STORE_DIR")?);
    let hour = hour_id(a.get(2).context("HOUR_NAME")?)?;
    let n: usize = a.get(3).map_or(Ok(20), |s| s.parse())?;
    let runs: usize = a.get(4).map_or(Ok(3), |s| s.parse())?;
    // Most active mints of the hour.
    let mut store = Store::open(dir)?;
    let files = store.hour_files(hour)?.context("hour")?;
    let mut count: HashMap<String, u64> = HashMap::new();
    for b in &files.blocks {
        for r in store.block(hour, b.id)?.1 {
            if let Some(m) = r["mint"].as_str() {
                *count.entry(m.to_owned()).or_default() += 1;
            }
        }
    }
    let mut mints: Vec<(String, u64)> = count.into_iter().collect();
    mints.sort_by(|x, y| y.1.cmp(&x.1).then(x.0.cmp(&y.0)));
    mints.truncate(n);
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let (since, until) = (hour * 3_600_000, (hour + 1) * 3_600_000);
    let mut out = json!({"hour": a[2], "mints": mints.len(),
        "rows_of_these_mints": mints.iter().map(|m| m.1).sum::<u64>()});
    for (name, order, tx) in [
        ("plain", false, false),
        ("withTx", false, true),
        ("withOrder", true, false),
        ("withOrder+withTx", true, true),
    ] {
        let mut best = f64::MAX;
        let mut trades = 0usize;
        for _ in 0..runs {
            let t0 = Instant::now();
            trades = 0;
            for (m, _) in &mints {
                let r = ReadRequest {
                    scope: Scope::Token(m.clone()),
                    since_ms: since,
                    until_ms: until,
                    side: SideFilter::Any,
                    with_signatures: false,
                    allow_partial: true,
                    after_hour: None,
                    with_market: false,
                    with_events: false,
                    with_order: order,
                    with_tx: tx,
                    columns: None,
                    market_columns_listed: false,
                };
                if let Some(b) = reader.read_hour(&r).map_err(|e| anyhow::anyhow!("{e:?}"))? {
                    trades += b.len;
                }
            }
            best = best.min(t0.elapsed().as_secs_f64());
        }
        out[name] = json!({"seconds": best, "trades": trades,
            "us_per_trade": best * 1e6 / trades.max(1) as f64});
    }
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}
