//! Audit of an hour's `order.t2` against its rows (read-only):
//! status per action, samples of unjoined rows, and an independent check of
//! the order: the token reserve a PumpSwap row reports (state after the row)
//! must follow from the previous row of the pool and this row's amount.
//! The share of pairs that chain is compared in provider order and in
//! on-chain order.
//!
//! usage: order_audit THP2_DIR HOUR_NAME
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use token_history::{
    history::dec,
    order::{OrderFile, OrderReader, flags},
    thp2::Store,
};

/// (line, chain key, token reserve after, signed token delta).
type PoolRow = (u64, (u64, u32, u16), i128, i128);

fn raw(v: &Value, d: u32) -> Option<i128> {
    let (n, s) = dec(v)?;
    (s <= d).then(|| n * 10i128.pow(d - s))
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = std::path::Path::new(&a[1]);
    let mut store = Store::open(dir)?;
    let hour = *store
        .hours
        .iter()
        .find(|(_, n)| **n == a[2])
        .context("hour")?
        .0;
    let files = store.hour_files(hour)?.context("hour files")?;
    let mut orders =
        OrderReader::new(OrderFile::open(&dir.join("hours").join(&a[2]))?.context("no order.t2")?);
    let mut status: BTreeMap<String, BTreeMap<&str, u64>> = BTreeMap::new();
    let mut samples: Vec<Value> = Vec::new();
    // slot -> [(line, tx, event, pool)] of the joined rows
    let mut slots: HashMap<u64, Vec<(u64, u32, u16, String)>> = HashMap::new();
    // pool -> [(line, chain key, token reserve after, signed token delta)]
    let mut pools: HashMap<String, Vec<PoolRow>> = HashMap::new();
    for b in &files.blocks {
        let (start, rows) = store.block(hour, b.id)?;
        let rows = rows.to_vec();
        for (k, r) in rows.iter().enumerate() {
            let o = orders.get(start + k as u32)?;
            let action = format!(
                "{}/{}",
                r["action"].as_str().unwrap_or("?"),
                r["pool"].as_str().unwrap_or("?")
            );
            let s = if o.known() {
                if o.flags & flags::AMBIGUOUS != 0 {
                    "known_ambiguous"
                } else {
                    "known"
                }
            } else if o.flags & flags::NOT_FINALIZED != 0 {
                "not_finalized"
            } else if o.flags & flags::UNKNOWN_NO_KEY != 0 {
                "no_key"
            } else if o.flags & flags::UNKNOWN_NOT_COVERED != 0 {
                "not_covered"
            } else {
                "no_match"
            };
            *status
                .entry(action.clone())
                .or_default()
                .entry(s)
                .or_default() += 1;
            if !o.known()
                && samples
                    .iter()
                    .filter(|x| x["action"] == action.as_str() && x["status"] == s)
                    .count()
                    < 2
            {
                let mut r = r.clone();
                for k in [
                    "tokenExtensions",
                    "quoteTokenExtensions",
                    "price",
                    "priceUsd",
                    "priceSol",
                ] {
                    r.as_object_mut().unwrap().remove(k);
                }
                samples.push(json!({"action": action, "status": s, "row": r}));
            }
            if o.known() && o.flags & flags::AMBIGUOUS == 0 {
                let line = r["_liveLine"]
                    .as_u64()
                    .or(r["_archiveLine"].as_u64())
                    .unwrap_or(0);
                let pool = r["poolId"]
                    .as_str()
                    .or(r["mint"].as_str())
                    .unwrap_or("")
                    .to_owned();
                slots
                    .entry(r["block"].as_u64().unwrap_or(0))
                    .or_default()
                    .push((line, o.tx, o.event_of(0), pool));
            }
            let bd = r["breakdown"].as_array();
            if r["pool"] == "pump-amm" && bd.is_some_and(|b| b.len() == 1) && o.known() {
                let op = &bd.unwrap()[0];
                let d = r["decimals"].as_u64().unwrap_or(6) as u32;
                let (Some(res), Some(t)) = (raw(&r["tokensInPool"], d), raw(&op["tokenAmount"], d))
                else {
                    continue;
                };
                let delta = match op["action"].as_str() {
                    Some("buy") => -t,
                    Some("sell") => t,
                    _ => continue,
                };
                let line = r["_liveLine"]
                    .as_u64()
                    .or(r["_archiveLine"].as_u64())
                    .unwrap_or(0);
                let slot = r["block"].as_u64().unwrap_or(0);
                pools
                    .entry(r["poolId"].as_str().unwrap_or("").to_owned())
                    .or_default()
                    .push((line, (slot, o.tx, o.event_of(0)), res, delta));
            }
        }
    }
    let chain_rate = |by_chain: bool| {
        let (mut ok, mut n, mut before) = (0u64, 0u64, 0u64);
        for v in pools.values() {
            let mut v = v.clone();
            if by_chain {
                v.sort_by_key(|x| (x.1, x.0));
            } else {
                v.sort_by_key(|x| x.0);
            }
            for w in v.windows(2) {
                n += 1;
                // State after the row, or before it.
                ok += u64::from(w[0].2 + w[1].3 == w[1].2);
                before += u64::from(w[0].2 + w[0].3 == w[1].2);
            }
        }
        json!({"pairs": n, "chained_after": ok, "chained_before": before, "rate_after": ok as f64 / n.max(1) as f64, "rate_before": before as f64 / n.max(1) as f64})
    };
    // Provider order against chain order inside each slot: adjacent rows
    // whose transactions go backwards, all pools, and within one pool.
    let (mut adjacent, mut back, mut back_pool, mut slots_back, mut pairs_pool) =
        (0u64, 0u64, 0u64, 0u64, 0u64);
    for v in slots.values_mut() {
        v.sort_by_key(|x| x.0);
        let before = back;
        for w in v.windows(2) {
            adjacent += 1;
            back += u64::from((w[1].1, w[1].2) < (w[0].1, w[0].2));
        }
        slots_back += u64::from(back > before);
        let mut by_pool: HashMap<&str, Vec<(u32, u16)>> = HashMap::new();
        for x in v.iter() {
            by_pool.entry(&x.3).or_default().push((x.1, x.2));
        }
        for p in by_pool.values() {
            for w in p.windows(2) {
                pairs_pool += 1;
                back_pool += u64::from(w[1] < w[0]);
            }
        }
    }
    // Pairs of consecutive rows of a pool whose order differs.
    let mut moved = 0u64;
    for v in pools.values() {
        let mut a = v.clone();
        a.sort_by_key(|x| x.0);
        let mut b = v.clone();
        b.sort_by_key(|x| (x.1, x.0));
        moved += a.iter().zip(&b).filter(|(x, y)| x.0 != y.0).count() as u64;
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "hour": a[2], "status_by_action": status,
            "pumpswap_token_reserve_chaining": {"provider_order": chain_rate(false), "chain_order": chain_rate(true), "rows_at_another_place": moved},
            "unjoined_samples": samples,
            "provider_vs_chain_in_slot": {"slots": slots.len(), "slots_with_reversal": slots_back, "adjacent_pairs": adjacent, "reversed": back, "same_pool_pairs": pairs_pool, "same_pool_reversed": back_pool},
        }))?
    );
    Ok(())
}
