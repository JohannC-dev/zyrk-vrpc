//! Census of router hops (`token_history::router_hops`) on a PumpAPI
//! archive hour: how many accepted trade rows get one, through which
//! programs, the owner (signer or not), the cost of the extra transfer rows
//! and of the `recipient` / `source` field, and the rows left out.
//!
//! `cargo run --release --example router_hops_census -- ARCHIVE.jsonl[.zst] [SAMPLES]`
use anyhow::Result;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Read};
use token_history::router_hops;
use token_history::transfers::TransferRow;

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let path = &args[1];
    let samples: usize = args.get(2).map_or(Ok(8), |s| s.parse())?;
    let f = std::fs::File::open(path)?;
    let input: Box<dyn Read> = if path.ends_with(".zst") {
        let mut d = zstd::stream::read::Decoder::new(f)?;
        d.window_log_max(31)?;
        Box::new(d)
    } else {
        Box::new(f)
    };
    let (mut lines, mut trades, mut with_bal, mut hop_rows, mut hop_ops, mut ops) =
        (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut owner_signer, mut owner_other, mut buys, mut sells) = (0u64, 0u64, 0u64, 0u64);
    let mut by_program: BTreeMap<String, u64> = BTreeMap::new();
    let mut by_pool: BTreeMap<String, u64> = BTreeMap::new();
    // Rows whose trader's balance does not follow the trade and get no hop.
    let mut unexplained = 0u64;
    // ... of a transaction with one row / several rows.
    let (mut unexplained_single, mut unexplained_multi) = (0u64, 0u64);
    let mut pending: Option<(String, bool)> = None;
    let mut prev_sig = String::new();
    let mut hops: Vec<TransferRow> = Vec::new();
    let mut real: HashSet<(String, String, String, String)> = HashSet::new();
    let mut others: Vec<String> = Vec::new();
    let mut real_rows: Vec<TransferRow> = Vec::new();
    // Projected rows, without and with the field, for the block cost.
    let (mut plain, mut marked): (Vec<u8>, Vec<u8>) = (Vec::new(), Vec::new());
    let (mut plain_z, mut marked_z, mut block_rows) = (0usize, 0usize, 0usize);
    let flush = |plain: &mut Vec<u8>, marked: &mut Vec<u8>, pz: &mut usize, mz: &mut usize| {
        *pz += zstd::bulk::compress(plain, 9).unwrap().len();
        *mz += zstd::bulk::compress(marked, 9).unwrap().len();
        plain.clear();
        marked.clear();
    };
    for line in BufReader::with_capacity(1 << 20, input).split(b'\n') {
        let line = line?;
        lines += 1;
        if line.is_empty() {
            continue;
        }
        let mut v: Value = serde_json::from_slice(&line)?;
        let this_sig = v["signature"].as_str().unwrap_or("").to_owned();
        let shares_prev = this_sig == prev_sig;
        if let Some((s, multi)) = pending.take() {
            if s == this_sig || multi {
                unexplained_multi += 1;
            } else {
                unexplained_single += 1;
            }
        }
        prev_sig = this_sig;
        if !token_history::pumpapi::accept_row(&v) {
            for t in token_history::transfers::extract_pumpapi_transfers(&v) {
                real_rows.push(t.clone());
                real.insert((t.signature.unwrap_or_default(), t.mint, t.from, t.to));
            }
            continue;
        }
        let n_ops = v["breakdown"].as_array().map_or(0, |a| {
            a.iter()
                .filter(|o| matches!(o["action"].as_str(), Some("buy" | "sell")))
                .count()
        }) as u64;
        if n_ops > 0 {
            trades += 1;
            ops += n_ops;
            if v.get("preBalances").is_some() && v.get("postBalances").is_some() {
                with_bal += 1;
            }
        }
        let programs: Vec<String> = v["programsUsed"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|p| p.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let pool = v["pool"].as_str().unwrap_or("").to_owned();
        let signer = v["txSigner"].as_str().unwrap_or("").to_owned();
        let sig = v["signature"].as_str().unwrap_or("").to_owned();
        let found = router_hops::find(&v);
        if found.is_empty() && n_ops > 0 && trader_moved_elsewhere(&v) {
            unexplained += 1;
            pending = Some((sig.clone(), shares_prev));
            if let Ok(dump) = std::env::var("UNEXPLAINED_DUMP")
                && !shares_prev
                && unexplained % 97 == 1
            {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dump)?;
                let keep = serde_json::json!({"signature": v["signature"], "pool": v["pool"],
                    "poolId": v["poolId"], "mint": v["mint"], "txSigner": v["txSigner"],
                    "decimals": v["decimals"], "breakdown": v["breakdown"],
                    "programsUsed": v["programsUsed"], "pre": v["preBalances"], "post": v["postBalances"]});
                writeln!(f, "{keep}")?;
            }
        }
        let mut projected = v.clone();
        let t = router_hops::apply(&mut v);
        if !found.is_empty() {
            hop_rows += 1;
            for h in &found {
                hop_ops += h.ops.len() as u64;
                if h.buy {
                    buys += 1
                } else {
                    sells += 1
                }
                // Every 500th hop, to check against the chain.
                if (buys + sells) % 500 == 1 {
                    eprintln!(
                        "hop {sig} mint {} trader {} owner {} raw {} buy {}",
                        v["mint"], h.trader, h.owner, h.raw, h.buy
                    );
                }
                if h.owner == signer {
                    owner_signer += 1
                } else {
                    owner_other += 1;
                    if others.len() < samples {
                        others.push(format!("{sig} owner {} trader {}", h.owner, h.trader));
                    }
                }
            }
            for p in &programs {
                *by_program.entry(p.clone()).or_default() += 1;
            }
            *by_pool.entry(pool).or_default() += 1;
            hops.extend(t);
        }
        // `projected`: as before the hops (no balances: no hop, no field).
        if let Some(o) = projected.as_object_mut() {
            o.remove("preBalances");
        }
        for r in [&mut projected, &mut v] {
            if let Some(o) = r.as_object_mut() {
                let _ = token_history::pumpapi::project(o);
                token_history::token_meta::take(o);
            }
        }
        serde_json::to_writer(&mut plain, &projected)?;
        plain.push(b'\n');
        serde_json::to_writer(&mut marked, &v)?;
        marked.push(b'\n');
        block_rows += 1;
        if block_rows == 2048 {
            flush(&mut plain, &mut marked, &mut plain_z, &mut marked_z);
            block_rows = 0;
        }
    }
    flush(&mut plain, &mut marked, &mut plain_z, &mut marked_z);
    let dup = hops
        .iter()
        .filter(|t| {
            real.contains(&(
                t.signature.clone().unwrap_or_default(),
                t.mint.clone(),
                t.from.clone(),
                t.to.clone(),
            ))
        })
        .count();
    // What the sidecar keeps (`drop_duplicate_hops`).
    let n_real = real_rows.len();
    real_rows.extend(hops.iter().cloned());
    token_history::transfers::drop_duplicate_hops(&mut real_rows);
    let hops_kept = real_rows.len() - n_real;
    let mut raw = Vec::new();
    for t in &hops {
        serde_json::to_writer(&mut raw, t)?;
        raw.push(b'\n');
    }
    let hop_bytes = zstd::bulk::compress(&raw, 19)?.len();
    let mut top: Vec<_> = by_program.into_iter().collect();
    top.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    top.truncate(12);
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "file": path, "lines": lines, "trade_rows": trades, "trade_ops": ops,
            "trade_rows_with_balances": with_bal,
            "hop_rows": hop_rows, "hop_rows_share": hop_rows as f64 / trades.max(1) as f64,
            "hop_ops": hop_ops, "hops": hops.len(), "hop_buys": buys, "hop_sells": sells,
            "owner_is_signer": owner_signer, "owner_other": owner_other,
            "hops_already_real_transfers": dup,
            "hops_kept_after_dedup": hops_kept,
            "unexplained_rows_without_hop": unexplained,
            "unexplained_single_row_tx": unexplained_single,
            "unexplained_multi_row_tx": unexplained_multi,
            "programs_of_hop_rows": top, "pools_of_hop_rows": by_pool,
            "hop_transfer_bytes_zstd19": hop_bytes,
            "rows_bytes_zstd9_blocks2048": plain_z, "rows_with_field_bytes": marked_z,
            "field_extra_bytes": marked_z as i64 - plain_z as i64,
            "other_owner_samples": others,
        }))?
    );
    Ok(())
}

/// A trader of the row whose balance in the mint did not change while it
/// bought or sold (listed in the balances): the tokens went elsewhere.
fn trader_moved_elsewhere(v: &Value) -> bool {
    let (Some(pre), Some(post), Some(mint)) = (
        v["preBalances"].as_object(),
        v["postBalances"].as_object(),
        v["mint"].as_str(),
    ) else {
        return false;
    };
    let Some(ops) = v["breakdown"].as_array() else {
        return false;
    };
    // Net expected change per trader (buys − sells).
    let mut net: BTreeMap<&str, f64> = BTreeMap::new();
    for o in ops {
        let (Some(t), Some(a)) = (o["trader"].as_str(), o["tokenAmount"].as_f64()) else {
            continue;
        };
        match o["action"].as_str() {
            Some("buy") => *net.entry(t).or_default() += a,
            Some("sell") => *net.entry(t).or_default() -= a,
            _ => {}
        }
    }
    net.iter().any(|(t, exp)| {
        if !(pre.contains_key(*t) || post.contains_key(*t)) {
            return false;
        }
        let g = |s: &serde_json::Map<String, Value>| {
            s.get(*t).and_then(|x| x[mint].as_f64()).unwrap_or(0.0)
        };
        let obs = g(post) - g(pre);
        (exp - obs).abs() > exp.abs() * 0.02 + 1e-6
    })
}
