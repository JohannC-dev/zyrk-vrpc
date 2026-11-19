//! Pool events of token reads with `with_events` on a real store: count per
//! `MarketEvent` kind, fee events with their recipient and amount, read time.
//!
//!   cargo run --release -p history-columns --example fee_events -- \
//!       STORE_DIR SINCE_MS UNTIL_MS MINT...
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, SIDE_EVENT, Scope, SideFilter};
use history_columns::{ColumnsReader, Live};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, time::Instant};

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let (since, until): (i64, i64) = (a[2].parse()?, a[3].parse()?);
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for mint in &a[4..] {
        let mut q = ReadRequest {
            scope: Scope::Token(mint.clone()),
            since_ms: since,
            until_ms: until,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: None,
            with_market: true,
            with_events: true,
            with_order: true,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        let t = Instant::now();
        let mut kinds: BTreeMap<u8, u64> = BTreeMap::new();
        let mut order_known: BTreeMap<u8, u64> = BTreeMap::new();
        let mut samples = Vec::new();
        while let Some(b) = reader.read_hour(&q).map_err(|e| anyhow::anyhow!("{e:?}"))? {
            q.after_hour = Some(b.hour);
            let (m, o) = (b.market.as_ref().unwrap(), b.order.as_ref().unwrap());
            for i in 0..b.len {
                if b.side[i] != SIDE_EVENT {
                    continue;
                }
                let k = m.event[i];
                *kinds.entry(k).or_default() += 1;
                *order_known.entry(k).or_default() += u64::from(o.flags[i] & 1);
                if k >= 6 && samples.len() < 3 {
                    samples.push(json!({
                        "kind": k, "line": b.line[i], "op": b.op[i],
                        "trader": usize::try_from(b.trader[i]).ok().map(|t| &b.addresses[t]),
                        "feeMint": b.addresses[b.quote_mint[i] as usize],
                        "quoteRaw": b.quote_raw[i], "quoteDecimals": b.quote_decimals[i],
                        "flags": m.flags[i], "orderFlags": o.flags[i], "txIndex": o.tx_index[i],
                    }));
                }
            }
        }
        println!(
            "{}",
            json!({"mint": mint, "ms": t.elapsed().as_secs_f64() * 1000.0, "events_by_kind": kinds,
                "order_known_by_kind": order_known, "fee_samples": samples})
        );
    }
    Ok(())
}
