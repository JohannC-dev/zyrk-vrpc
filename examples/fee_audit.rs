//! Fee distributions (`distributeFees`) of a stored hour (read-only): rows
//! per pool, type and fee mint, rows without mint, recipients, what indexing
//! their recipients in `wallets.t2` would add, and how often the creator of
//! a creator fee without mint names a single token in the hour (a guess the
//! readers do not make).
//!
//! usage: fee_audit THP2_DIR HOUR_NAME
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use token_history::{packed2, thp2::Store};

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
    let mut by_kind: BTreeMap<String, u64> = BTreeMap::new();
    let mut fee_rows: Vec<Value> = Vec::new();
    let mut other_rows_with_fee_fields = 0u64;
    // creatorFeeAddress of the trades -> their mints.
    let mut creator_mints: HashMap<String, HashSet<String>> = HashMap::new();
    for b in &files.blocks {
        let (_, rows) = store.block(hour, b.id)?;
        for r in rows.iter() {
            if let (Some(c), Some(m)) = (r["creatorFeeAddress"].as_str(), r["mint"].as_str()) {
                creator_mints.entry(c.into()).or_default().insert(m.into());
            }
            if r["action"] != "distributeFees" {
                if ["type", "feeMint", "recipients"]
                    .iter()
                    .any(|k| r.get(*k).is_some())
                {
                    other_rows_with_fee_fields += 1;
                }
                continue;
            }
            let fee = match r["feeMint"].as_str() {
                Some("sol" | "So11111111111111111111111111111111111111112") => "sol",
                Some(m) if Some(m) == r["mint"].as_str() => "the token",
                Some("pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn") => "PUMP",
                Some(m) if m.ends_with("pump") => "a pump token",
                Some(_) => "other",
                None => "none",
            };
            let k = format!(
                "{}/{}/{}/fee={fee}",
                r["pool"].as_str().unwrap_or("?"),
                r["type"].as_str().unwrap_or("?"),
                if r["mint"].is_string() {
                    "mint"
                } else {
                    "no mint"
                },
            );
            *by_kind.entry(k).or_default() += 1;
            fee_rows.push(r.clone());
        }
    }
    let recipients: u64 = fee_rows
        .iter()
        .map(|r| r["recipients"].as_object().map_or(0, |o| o.len() as u64))
        .sum();
    let distinct: HashSet<&str> = fee_rows
        .iter()
        .flat_map(|r| r["recipients"].as_object().into_iter().flatten())
        .map(|(k, _)| k.as_str())
        .collect();
    // Upper bound of copying every fee row into wallets.t2 (zstd 19 frames
    // of 4 096 rows, addresses as text: the real file uses global ids).
    let mut packed = 0usize;
    for chunk in fee_rows.chunks(4096) {
        packed += zstd::bulk::compress(&packed2::encode(chunk)?, 19)?.len();
    }
    let mut guess: BTreeMap<String, u64> = BTreeMap::new();
    for r in &fee_rows {
        if r["type"] != "creator" || r["mint"].is_string() {
            continue;
        }
        for w in r["recipients"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|e| e.0)
        {
            let n = creator_mints.get(w).map_or(0, |s| s.len());
            let k = match n {
                0 => "0 token",
                1 => "1 token",
                _ => "2+ tokens",
            };
            *guess.entry(k.into()).or_default() += 1;
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "hour": a[2],
            "fee_rows": fee_rows.len(),
            "by_pool_type_mint_fee": by_kind,
            "recipient_entries": recipients,
            "distinct_recipients": distinct.len(),
            "fee_rows_zstd19_packed_bytes": packed,
            "non_fee_rows_with_fee_fields": other_rows_with_fee_fields,
            "creator_fee_without_mint_recipient_named_by_trades_of": guess,
        }))?
    );
    Ok(())
}
