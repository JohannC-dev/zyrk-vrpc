//! Inside one transaction, does PumpAPI's order of trades (line, then
//! breakdown index) follow the chain's execution order (`order.t2`
//! `eventIndex`)? `cargo run --release --example tx_order_audit -- STORE
//! [HOUR_NAMES,..]` on hours with a current `order.t2` and `tx.t2`.
//!
//! Counts consecutive trade pairs of a transaction in provider order: in
//! chain order or not, overall and for pairs on different pools; and
//! transactions whose trades are all in chain order.
use anyhow::{Context, Result};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;
use token_history::{
    order::{self, NO_EVENT, OrderFile, OrderReader, RowKeys},
    thp2::{Store, hour_id},
    tx::TxFile,
};

/// A trade of a transaction: line, op, pool, chain event rank.
type TxTrade = (u64, u16, Option<[u8; 32]>, u16);

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = Path::new(args.get(1).context("STORE")?);
    let mut store = Store::open(dir)?;
    let hours: Vec<i64> = match args.get(2) {
        Some(h) => h.split(',').map(hour_id).collect::<Result<_>>()?,
        None => {
            let mut h: Vec<i64> = store.hours.keys().copied().collect();
            h.sort();
            h
        }
    };
    let mut total = json!({});
    let (mut pairs, mut ok, mut cross, mut cross_ok, mut txs, mut txs_ok, mut same_line) =
        (0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    for hour in hours {
        let Some(files) = store.hour_files(hour)? else {
            continue;
        };
        let hdir = dir.join("hours").join(&files.row.name);
        let rev = order::order_revision(&files.row.name, files.row.rows, &files.row.receipt);
        let Some(of) = OrderFile::open(&hdir)?.filter(|f| f.revision == rev) else {
            continue;
        };
        let Some(tf) = TxFile::current(dir, &files.row)? else {
            continue;
        };
        let txrows = tf.all()?;
        let mut orders = OrderReader::new(of);
        // id -> trades (line, op, pool, eventIndex)
        let mut by_tx: HashMap<u32, Vec<TxTrade>> = HashMap::new();
        for b in &files.blocks {
            let (start, block) = store.block(hour, b.id)?;
            for (k, r) in block.iter().enumerate() {
                let n = start + k as u32;
                let t = txrows[n as usize];
                if !t.known() {
                    continue;
                }
                let keys = RowKeys::of(n, r);
                let o = orders.get(n)?;
                if !o.known() {
                    continue;
                }
                let id = t.id(keys.line);
                for op in &keys.ops {
                    let e = o.event_of(op.index as usize);
                    if e != NO_EVENT {
                        by_tx
                            .entry(id)
                            .or_default()
                            .push((keys.line, op.index, keys.pool, e));
                    }
                }
            }
        }
        let (p0, o0, c0, co0, t0, to0) = (pairs, ok, cross, cross_ok, txs, txs_ok);
        for (_, mut v) in by_tx {
            if v.len() < 2 {
                continue;
            }
            v.sort_by_key(|x| (x.0, x.1));
            txs += 1;
            let mut all = true;
            for w in v.windows(2) {
                pairs += 1;
                let good = w[0].3 < w[1].3;
                ok += u64::from(good);
                all &= good;
                if w[0].0 == w[1].0 {
                    same_line += 1;
                }
                if w[0].2 != w[1].2 {
                    cross += 1;
                    cross_ok += u64::from(good);
                }
            }
            txs_ok += u64::from(all);
        }
        total[&files.row.name] = json!({"tx_with_2_trades": txs - t0, "tx_in_chain_order": txs_ok - to0,
            "pairs": pairs - p0, "pairs_in_chain_order": ok - o0,
            "cross_pool_pairs": cross - c0, "cross_pool_pairs_in_chain_order": cross_ok - co0});
    }
    let pct = |a: u64, b: u64| {
        if b == 0 {
            0.0
        } else {
            100.0 * a as f64 / b as f64
        }
    };
    total["all"] = json!({"tx_with_2_trades": txs, "tx_in_chain_order": txs_ok,
        "tx_pct": pct(txs_ok, txs), "pairs": pairs, "pairs_in_chain_order": ok, "pairs_pct": pct(ok, pairs),
        "pairs_same_line": same_line,
        "cross_pool_pairs": cross, "cross_pool_pairs_in_chain_order": cross_ok, "cross_pool_pct": pct(cross_ok, cross)});
    println!("{}", serde_json::to_string_pretty(&total)?);
    Ok(())
}
