//! The writer's cut (rows sorted by (mint, line); small mints packed up to 512
//! rows; a big mint cut every MAX rows) for several MAX, on real hours: size, and
//! the read cost of wallets (rows of the wallet, through their blocks) and of
//! tokens (every row of every block holding the mint). zstd 9, no dictionary.
//!
//!   cargo run --release -p history-columns --example block_cut -- STORE HOUR... -- WALLET... -- MINT...
use anyhow::{Context, Result};
use history_columns::profile::decode_cost;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    os::unix::fs::FileExt,
    path::Path,
    time::Instant,
};
use token_history::{
    history::{expand_stored, mint_key},
    packed2,
    thp2::Store,
    wallet_trades::row_trades,
};

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut parts = args.split(|a| a == "--");
    let head = parts.next().context("store")?;
    let wallets: Vec<String> = parts.next().unwrap_or_default().to_vec();
    let mints: Vec<String> = parts.next().unwrap_or_default().to_vec();
    let dir = Path::new(&head[0]);
    let hours: Vec<i64> = head[1..]
        .iter()
        .map(|h| h.parse())
        .collect::<Result<_, _>>()?;
    let store = Store::open(dir)?;
    let db = Connection::open(dir.join("index.sqlite"))?;
    let mut tot: BTreeMap<String, f64> = BTreeMap::new();
    let mut add = |k: String, v: f64| *tot.entry(k).or_default() += v;
    for &hour in &hours {
        let file = std::fs::File::open(
            dir.join("hours")
                .join(&store.hours[&hour])
                .join("blocks.t2"),
        )?;
        let mut st = db.prepare("SELECT offset,length FROM blocks WHERE hour=?1 ORDER BY id")?;
        let blocks: Vec<(u64, u64)> = st
            .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let ext: RefCell<HashMap<[u8; 32], u32>> = RefCell::new(HashMap::new());
        let mut rows: Vec<Value> = Vec::new();
        for (off, len) in blocks {
            let mut c = vec![0; len as usize];
            file.read_exact_at(&mut c, off)?;
            let raw = zstd::stream::decode_all(c.as_slice())?;
            rows.extend(packed2::decode_with(&raw, &|e| {
                let mut k = [0u8; 32];
                store.addrs.read_exact_at(&mut k, e as u64 * 32)?;
                ext.borrow_mut().insert(k, e);
                Ok(bs58::encode(k).into_string())
            })?);
        }
        let ext = ext.into_inner();
        // Stored order is already (mint, line) within each of the 32 buckets; re-sort globally.
        let line = |r: &Value| {
            r.get("_liveLine")
                .or(r.get("_archiveLine"))
                .and_then(Value::as_i64)
                .unwrap_or(-1)
        };
        rows.sort_by(|a, b| (mint_key(a), line(a)).cmp(&(mint_key(b), line(b))));
        let mut traders: Vec<Vec<String>> = Vec::with_capacity(rows.len());
        let mut tr = Vec::new();
        for r in &rows {
            tr.clear();
            row_trades(&expand_stored(r.clone(), &[])?, hour, 0, 0, &mut tr);
            traders.push(tr.iter().map(|t| t.0.clone()).collect());
        }
        for max in [8192usize, 2048, 1024, 512, 256] {
            // groups of row indices
            let mut groups: Vec<Vec<usize>> = Vec::new();
            let mut pending: Vec<usize> = Vec::new();
            let mut i = 0;
            while i < rows.len() {
                let m = mint_key(&rows[i]);
                let mut j = i;
                while j < rows.len() && mint_key(&rows[j]) == m {
                    j += 1;
                }
                let mut a = i;
                while j - a > max {
                    if !pending.is_empty() {
                        groups.push(std::mem::take(&mut pending));
                    }
                    groups.push((a..a + max).collect());
                    a += max;
                }
                if pending.len() + (j - a) > 512 && !pending.is_empty() {
                    groups.push(std::mem::take(&mut pending));
                }
                pending.extend(a..j);
                i = j;
            }
            if !pending.is_empty() {
                groups.push(pending);
            }
            let t = Instant::now();
            let mut frames = Vec::new();
            let mut place = vec![(0usize, 0u32); rows.len()];
            for (g, idx) in groups.iter().enumerate() {
                let v: Vec<Value> = idx.iter().map(|&k| rows[k].clone()).collect();
                frames.push(zstd::bulk::compress(
                    &packed2::encode_with(&v, &mut |k| ext.get(k).copied())?,
                    9,
                )?);
                for (p, &k) in idx.iter().enumerate() {
                    place[k] = (g, p as u32);
                }
            }
            add(
                format!("build_ms:max{max}"),
                t.elapsed().as_secs_f64() * 1000.0,
            );
            add(
                format!("size:max{max}"),
                frames.iter().map(|f| f.len() as f64).sum(),
            );
            add(format!("blocks:max{max}"), frames.len() as f64);
            let read = |want: &BTreeMap<usize, Option<Vec<u32>>>| -> Result<(f64, u64)> {
                let mut best = f64::MAX;
                let mut n = 0;
                for _ in 0..3 {
                    let mut e = HashMap::new();
                    let t = Instant::now();
                    n = 0;
                    for (f, p) in want {
                        let raw = zstd::bulk::decompress(&frames[*f], 64 << 20)?;
                        n += packed2::row_count(&raw)? as u64;
                        decode_cost(&raw, p.as_deref(), &store, &mut e)?;
                    }
                    best = best.min(t.elapsed().as_secs_f64() * 1000.0);
                }
                Ok((best, n))
            };
            for w in &wallets {
                let mut want: BTreeMap<usize, Option<Vec<u32>>> = BTreeMap::new();
                for (k, ts) in traders.iter().enumerate() {
                    if ts.iter().any(|t| t == w) {
                        want.entry(place[k].0)
                            .or_insert_with(|| Some(Vec::new()))
                            .as_mut()
                            .unwrap()
                            .push(place[k].1);
                    }
                }
                let (ms, n) = read(&want)?;
                add(format!("read_ms:{}:max{max}", &w[..6]), ms);
                add(format!("rows_decoded:{}:max{max}", &w[..6]), n as f64);
            }
            for m in &mints {
                let want: BTreeMap<usize, Option<Vec<u32>>> = (0..rows.len())
                    .filter(|&k| mint_key(&rows[k]) == m)
                    .map(|k| (place[k].0, None))
                    .collect();
                let (ms, n) = read(&want)?;
                add(format!("read_ms:{}:max{max}", &m[..6]), ms);
                add(format!("rows_decoded:{}:max{max}", &m[..6]), n as f64);
            }
        }
        eprintln!("hour {hour} done");
    }
    let n = hours.len() as f64;
    let out: BTreeMap<String, f64> = tot
        .into_iter()
        .map(|(k, v)| (k, (v / n * 100.0).round() / 100.0))
        .collect();
    println!("{}", serde_json::to_string_pretty(&json!(out))?);
    Ok(())
}
