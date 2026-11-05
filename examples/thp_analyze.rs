//! Per-field compressed cost of one THP1 hour, in archive order and mint order.
//! Measurement tool only: rows are held as compact JSON text to bound memory.
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};

fn rows_of(dir: &std::path::Path) -> Result<Vec<String>> {
    let db = Connection::open(dir.join("index.sqlite"))?;
    let mut st = db.prepare("SELECT offset,length FROM frames ORDER BY id")?;
    let frames: Vec<(u64, u64)> = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut f = std::fs::File::open(dir.join("events.thp.zst"))?;
    let mut out = Vec::new();
    for (off, len) in frames {
        f.seek(SeekFrom::Start(off))?;
        let mut c = vec![0; len as usize];
        f.read_exact(&mut c)?;
        for r in token_history::packed::decode(&zstd::stream::decode_all(c.as_slice())?)? {
            out.push(serde_json::to_string(&r)?);
        }
    }
    Ok(out)
}

fn cost(rows: &[String], label: &str) -> Result<()> {
    let mut per: BTreeMap<String, u64> = BTreeMap::new();
    let mut total = 0u64;
    for chunk in rows.chunks(16384) {
        let vals: Vec<Value> = chunk
            .iter()
            .map(|s| serde_json::from_str(s))
            .collect::<Result<_, _>>()?;
        let full = zstd::stream::encode_all(token_history::packed::encode(&vals)?.as_slice(), 9)?;
        total += full.len() as u64;
        let mut keys = HashSet::new();
        for v in &vals {
            keys.extend(v.as_object().unwrap().keys().cloned());
        }
        for k in keys {
            let col: Vec<Value> = vals
                .iter()
                .map(|v| {
                    let mut m = Map::new();
                    if let Some(x) = v.get(&k) {
                        m.insert(k.clone(), x.clone());
                    }
                    Value::Object(m)
                })
                .collect();
            let c = zstd::stream::encode_all(token_history::packed::encode(&col)?.as_slice(), 9)?;
            *per.entry(k).or_default() += c.len() as u64;
        }
    }
    let mut v: Vec<_> = per.into_iter().collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.1));
    println!("== {label}: whole-frame total {total}");
    for (k, n) in v {
        println!("{n:>12} {k}");
    }
    Ok(())
}

fn main() -> Result<()> {
    let dir = std::path::PathBuf::from(std::env::args().nth(1).unwrap());
    let mut rows = rows_of(&dir)?;
    // Shape statistics relevant to the wallet index and identities.
    let mut sigs = HashSet::new();
    let mut traders = HashSet::new();
    let mut signers = HashSet::new();
    let mut pairs = HashSet::new();
    let mut ops = 0u64;
    let mut stats: HashMap<String, u64> = HashMap::new();
    for s in &rows {
        let v: Value = serde_json::from_str(s)?;
        sigs.insert(v["signature"].as_str().unwrap_or("").to_owned());
        let signer = v["txSigner"].as_str().unwrap_or("").to_owned();
        signers.insert(signer.clone());
        let act = v["action"].as_str().unwrap_or("?").to_owned();
        if let Some(b) = v.get("breakdown").and_then(Value::as_array) {
            *stats
                .entry(format!("bd_len_{}", b.len().min(5)))
                .or_default() += 1;
            for op in b {
                ops += 1;
                let t = op["trader"].as_str();
                match t {
                    Some(t) => {
                        traders.insert(t.to_owned());
                        pairs.insert((t.to_owned(), v["mint"].to_string()));
                        if t != signer {
                            *stats.entry("op_trader_ne_signer".into()).or_default() += 1;
                        }
                    }
                    None => *stats.entry("op_no_trader".into()).or_default() += 1,
                }
                *stats
                    .entry(format!(
                        "op_{}_{}",
                        act,
                        op["action"].as_str().unwrap_or("?")
                    ))
                    .or_default() += 1;
            }
        } else {
            *stats.entry(format!("nobd_{act}")).or_default() += 1;
        }
        if act == "create" {
            let ib = v
                .get("initialBuy")
                .map(|x| x.to_string())
                .unwrap_or_default();
            let k = if v.get("breakdown").is_some() {
                "bd"
            } else {
                "nobd"
            };
            *stats
                .entry(format!(
                    "create_{k}_ib_{}",
                    if ib == "0.0" || ib == "0" { "0" } else { "pos" }
                ))
                .or_default() += 1;
        }
    }
    println!(
        "rows {} distinct_sigs {} ops {} traders {} signers {} wallet_mint_pairs {}",
        rows.len(),
        sigs.len(),
        ops,
        traders.len(),
        signers.len(),
        pairs.len()
    );
    let mut st: Vec<_> = stats.into_iter().collect();
    st.sort();
    for (k, n) in st {
        println!("  {k} {n}");
    }
    drop(sigs);
    cost(&rows, "archive order")?;
    rows.sort_by_cached_key(|s| {
        let v: Value = serde_json::from_str(s).unwrap();
        v["mint"].to_string()
    });
    cost(&rows, "mint order")?;
    Ok(())
}
