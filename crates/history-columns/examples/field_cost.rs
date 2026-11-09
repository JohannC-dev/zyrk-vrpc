//! What each field of a stored row costs on disk: the blocks of one real hour are
//! re-encoded (packed2 + zstd 9, same grouping) without one top-level key, or
//! without one key of the breakdown operations, and the size difference is
//! reported. Also prints key frequencies.
//!
//!   cargo run --release -p history-columns --example field_cost -- STORE HOUR [MAX_BLOCKS]
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    os::unix::fs::FileExt,
    path::Path,
};
use token_history::{packed2, thp2::Store};

fn size(groups: &[Vec<Value>], ext: &HashMap<[u8; 32], u32>) -> Result<u64> {
    let mut n = 0;
    for g in groups {
        let raw = packed2::encode_with(g, &mut |k| ext.get(k).copied())?;
        n += zstd::bulk::compress(&raw, 9)?.len() as u64;
    }
    Ok(n)
}

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let dir = Path::new(&a[1]);
    let hour: i64 = a[2].parse()?;
    let max: usize = a.get(3).map_or(Ok(usize::MAX), |s| s.parse())?;
    let store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let name = store.hours[&hour].clone();
    let file = std::fs::File::open(dir.join("hours").join(&name).join("blocks.t2"))?;
    let mut st = db.prepare("SELECT offset,length FROM blocks WHERE hour=?1 ORDER BY id")?;
    let blocks: Vec<(u64, u64)> = st
        .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let ext: RefCell<HashMap<[u8; 32], u32>> = RefCell::new(HashMap::new());
    let mut groups = Vec::new();
    let mut stored = 0;
    // every k-th block so the sample spans big and small mints
    let step = (blocks.len() / max.min(blocks.len())).max(1);
    for &(off, len) in blocks.iter().step_by(step) {
        let mut c = vec![0; len as usize];
        file.read_exact_at(&mut c, off)?;
        stored += len;
        let raw = zstd::stream::decode_all(c.as_slice())?;
        groups.push(packed2::decode_with(&raw, &|e| {
            let mut k = [0u8; 32];
            store.addrs.read_exact_at(&mut k, e as u64 * 32)?;
            ext.borrow_mut().insert(k, e);
            Ok(bs58::encode(k).into_string())
        })?);
    }
    let ext = ext.into_inner();
    let rows: usize = groups.iter().map(Vec::len).sum();
    let mut top: BTreeMap<String, u64> = BTreeMap::new();
    let mut sub: BTreeMap<String, u64> = BTreeMap::new();
    let mut ops_hist: BTreeMap<usize, u64> = BTreeMap::new();
    for r in groups.iter().flatten() {
        for (k, v) in r.as_object().unwrap() {
            *top.entry(k.clone()).or_default() += 1;
            if k == "breakdown" {
                if let Some(a) = v.as_array() {
                    *ops_hist.entry(a.len()).or_default() += 1;
                    for op in a {
                        if let Some(o) = op.as_object() {
                            for k in o.keys() {
                                *sub.entry(k.clone()).or_default() += 1;
                            }
                        }
                    }
                }
            }
        }
    }
    let base = size(&groups, &ext)?;
    println!(
        "{}",
        json!({"hour": name, "blocks": groups.len(), "rows": rows, "stored_bytes": stored, "reencoded_bytes": base,
        "bytes_per_row": base as f64 / rows as f64, "breakdown_len_hist": ops_hist})
    );
    let mut costs = Vec::new();
    for k in top.keys() {
        let g: Vec<Vec<Value>> = groups
            .iter()
            .map(|g| {
                g.iter()
                    .map(|r| {
                        let mut r = r.clone();
                        r.as_object_mut().unwrap().remove(k);
                        r
                    })
                    .collect()
            })
            .collect();
        let s = size(&g, &ext)?;
        costs.push((k.clone(), top[k], base as i64 - s as i64));
    }
    for k in sub.keys() {
        let g: Vec<Vec<Value>> = groups
            .iter()
            .map(|g| {
                g.iter()
                    .map(|r| {
                        let mut r = r.clone();
                        if let Some(a) = r.get_mut("breakdown").and_then(Value::as_array_mut) {
                            for op in a {
                                if let Some(o) = op.as_object_mut() {
                                    o.remove(k);
                                }
                            }
                        }
                        r
                    })
                    .collect()
            })
            .collect();
        let s = size(&g, &ext)?;
        costs.push((format!("breakdown[].{k}"), sub[k], base as i64 - s as i64));
    }
    costs.sort_by_key(|c| -c.2);
    for (k, n, d) in costs {
        println!(
            "{}",
            json!({"field": k, "present": n, "bytes": d, "share": (d as f64 / base as f64 * 1000.0).round() / 10.0, "bytes_per_row": (d as f64 / rows as f64 * 100.0).round() / 100.0})
        );
    }
    Ok(())
}
