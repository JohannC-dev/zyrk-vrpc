//! Layout prototypes on real THP2 hours: size on disk, build time, and the read
//! cost (zstd + `profile::decode_cost`, i.e. projection, words, rows, ops) of a
//! wallet and of tokens, for:
//!
//! - `base`: the hour as stored (blocks by mint, 512..8192 rows, zstd 9);
//! - `base19`: the same packed frames recompressed at zstd 19 (cold tier);
//! - `mintR`: rows re-sorted by (mint, first trader, line), frames of at most R rows,
//!   zstd 9, optionally with a dictionary trained on the hour;
//! - `walletF`: a wallet-sorted copy (one reduced row per (trader, row)), frames of
//!   about F rows, full row or only the fields the column reader needs.
//!
//!   cargo run --release -p history-columns --example layout_proto -- STORE HOUR... -- WALLET... -- MINT...
// Research benchmark kept as measured: style lints only.
#![allow(
    clippy::collapsible_if,
    clippy::type_complexity,
    clippy::needless_range_loop
)]
use anyhow::{Context, Result};
use history_columns::profile::decode_cost;
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    os::unix::fs::FileExt,
    path::Path,
    time::Instant,
};
use token_history::{
    history::{expand_stored, mint_key},
    packed2,
    thp2::{Store, parse_entries},
    wallet_trades::row_trades,
};

/// Fields the column reader projects (`row::ROW_SPEC`), and of each breakdown op.
const KEEP: [&str; 22] = [
    "mint",
    "pool",
    "poolId",
    "quoteMint",
    "timestamp",
    "block",
    "_archiveLine",
    "_liveLine",
    "_receivedMs",
    "decimals",
    "quoteDecimals",
    "action",
    "initialBuy",
    "txSigner",
    "quoteAmount",
    "tokenAmount",
    "priceSol",
    "priceUsd",
    "quotePriceUsd",
    "signature",
    "price",
    "breakdown",
];
const KEEP_OP: [&str; 5] = ["action", "trader", "tokenAmount", "quoteAmount", "~"];

#[allow(dead_code)] // kept for experiments: what was measured
struct Hour {
    hour: i64,
    /// Reduced rows as stored, with their (block, position).
    rows: Vec<(u32, u32, Value)>,
    base_bytes: u64,
    base_blocks: Vec<(u32, u64, u64, u32)>,
}

struct Frames {
    bytes: u64,
    /// Compressed frames.
    frames: Vec<Vec<u8>>,
    dict: Option<Vec<u8>>,
    build_ms: f64,
}

fn compress(raws: &[Vec<u8>], level: i32, dict: Option<&[u8]>) -> Result<Vec<Vec<u8>>> {
    let mut c = match dict {
        Some(d) => zstd::bulk::Compressor::with_dictionary(level, d)?,
        None => zstd::bulk::Compressor::new(level)?,
    };
    raws.iter().map(|r| Ok(c.compress(r)?)).collect()
}

fn decompress(c: &[u8], dict: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut d = match dict {
        Some(d) => zstd::bulk::Decompressor::with_dictionary(d)?,
        None => zstd::bulk::Decompressor::new()?,
    };
    Ok(d.decompress(c, 64 << 20)?)
}

fn encode_frames(
    groups: &[Vec<&Value>],
    level: i32,
    dict: bool,
    ext: &HashMap<[u8; 32], u32>,
) -> Result<Frames> {
    let t = Instant::now();
    let raws: Vec<Vec<u8>> = groups
        .iter()
        .map(|g| {
            let rows: Vec<Value> = g.iter().map(|v| (*v).clone()).collect();
            packed2::encode_with(&rows, &mut |k| ext.get(k).copied())
        })
        .collect::<Result<_>>()?;
    let d = if dict {
        let sizes: Vec<usize> = raws.iter().map(Vec::len).collect();
        let flat: Vec<u8> = raws.concat();
        Some(zstd::dict::from_continuous(&flat, &sizes, 112 * 1024)?)
    } else {
        None
    };
    let frames = compress(&raws, level, d.as_deref())?;
    let bytes = frames.iter().map(|f| f.len() as u64).sum::<u64>()
        + d.as_ref().map_or(0, |d| d.len() as u64);
    Ok(Frames {
        bytes,
        frames,
        dict: d,
        build_ms: t.elapsed().as_secs_f64() * 1000.0,
    })
}

/// Read cost of `want` (frame -> positions; None = all rows) in ms, best of 3.
fn read_ms(
    f: &Frames,
    want: &BTreeMap<usize, Option<Vec<u32>>>,
    store: &Store,
) -> Result<(f64, usize, u64)> {
    let mut best = f64::MAX;
    let mut out = (0, 0);
    for _ in 0..3 {
        let mut ext = HashMap::new();
        let t = Instant::now();
        let (mut ops, mut rows) = (0, 0u64);
        for (i, pos) in want {
            let raw = decompress(&f.frames[*i], f.dict.as_deref())?;
            rows += packed2::row_count(&raw)? as u64;
            ops += decode_cost(&raw, pos.as_deref(), store, &mut ext)?;
        }
        best = best.min(t.elapsed().as_secs_f64() * 1000.0);
        out = (ops, rows);
    }
    Ok((best, out.0, out.1))
}

fn trim(row: &Value) -> Value {
    let mut o = Map::new();
    for (k, v) in row.as_object().unwrap() {
        if !KEEP.contains(&k.as_str()) {
            continue;
        }
        if k == "breakdown" {
            if let Some(a) = v.as_array() {
                let ops = a
                    .iter()
                    .map(|op| match op.as_object() {
                        Some(m) => Value::Object(
                            m.iter()
                                .filter(|(k, _)| KEEP_OP.contains(&k.as_str()))
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        ),
                        None => op.clone(),
                    })
                    .collect();
                o.insert(k.clone(), Value::Array(ops));
                continue;
            }
        }
        o.insert(k.clone(), v.clone());
    }
    Value::Object(o)
}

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
    let mut totals: BTreeMap<String, f64> = BTreeMap::new();
    let mut add = |k: String, v: f64| *totals.entry(k).or_default() += v;
    for &hour in &hours {
        // ---- load the hour as stored
        let name = store.hours[&hour].clone();
        let file = std::fs::File::open(dir.join("hours").join(&name).join("blocks.t2"))?;
        let mut st =
            db.prepare("SELECT id,offset,length,rows FROM blocks WHERE hour=?1 ORDER BY id")?;
        let blocks: Vec<(u32, u64, u64, u32)> = st
            .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<Result<_, _>>()?;
        let ext: RefCell<HashMap<[u8; 32], u32>> = RefCell::new(HashMap::new());
        let mut h = Hour {
            hour,
            rows: Vec::new(),
            base_bytes: 0,
            base_blocks: blocks.clone(),
        };
        let mut raws = Vec::new();
        let mut max_ext = 0u32;
        for &(id, off, len, _) in &blocks {
            let mut c = vec![0; len as usize];
            file.read_exact_at(&mut c, off)?;
            let raw = zstd::stream::decode_all(c.as_slice())?;
            let rows = packed2::decode_with(&raw, &|e| {
                let mut k = [0u8; 32];
                store.addrs.read_exact_at(&mut k, e as u64 * 32)?;
                ext.borrow_mut().insert(k, e);
                Ok(bs58::encode(k).into_string())
            })?;
            for (p, r) in rows.into_iter().enumerate() {
                h.rows.push((id, p as u32, r));
            }
            h.base_bytes += len;
            raws.push(raw);
        }
        let ext = ext.into_inner();
        max_ext = max_ext.max(ext.values().copied().max().unwrap_or(0));
        let n = h.rows.len();
        // ---- per-row facts: trades by trader
        let mut trades = Vec::new();
        let mut traders_of: Vec<Vec<String>> = Vec::with_capacity(n);
        let mut nops = 0usize;
        for (b, p, r) in &h.rows {
            let full = expand_stored(r.clone(), &[])?;
            trades.clear();
            row_trades(&full, hour, *b, *p, &mut trades);
            nops += trades.len();
            let mut ts: Vec<String> = trades.iter().map(|t| t.0.clone()).collect();
            ts.dedup();
            let mut seen = HashSet::new();
            ts.retain(|t| seen.insert(t.clone()));
            traders_of.push(ts);
        }
        let distinct: HashSet<&String> = traders_of.iter().flatten().collect();
        println!(
            "{}",
            json!({"hour": name, "rows": n, "trade_ops": nops, "traders": distinct.len(),
            "base_bytes": h.base_bytes, "base_blocks": blocks.len(), "raw_packed_bytes": raws.iter().map(Vec::len).sum::<usize>(),
            "max_external_id": max_ext})
        );
        add("rows".into(), n as f64);
        add("trade_ops".into(), nops as f64);
        add("traders".into(), distinct.len() as f64);
        add("size:base".into(), h.base_bytes as f64);

        // ---- base: same blocks; read costs from the stored frames
        let base = Frames {
            bytes: h.base_bytes,
            frames: {
                let mut v = Vec::new();
                for &(_, off, len, _) in &blocks {
                    let mut c = vec![0; len as usize];
                    file.read_exact_at(&mut c, off)?;
                    v.push(c);
                }
                v
            },
            dict: None,
            build_ms: 0.0,
        };
        // index of rows: (blk,pos) -> row index
        let at: HashMap<(u32, u32), usize> = h
            .rows
            .iter()
            .enumerate()
            .map(|(i, (b, p, _))| ((*b, *p), i))
            .collect();
        let _ = &at;
        // base build time: encode + zstd 9 of the same groups
        {
            let mut groups: Vec<Vec<&Value>> = vec![Vec::new(); blocks.len()];
            for (b, _, r) in &h.rows {
                groups[*b as usize].push(r);
            }
            let f = encode_frames(&groups, 9, false, &ext)?;
            add("build_ms:base".into(), f.build_ms);
            let t = Instant::now();
            let c19 = compress(&raws, 19, None)?;
            add("build_ms:base19".into(), t.elapsed().as_secs_f64() * 1000.0);
            add(
                "size:base19".into(),
                c19.iter().map(|c| c.len() as f64).sum(),
            );
            let t = Instant::now();
            for c in &c19 {
                decompress(c, None)?;
            }
            add(
                "unzstd_ms:base19".into(),
                t.elapsed().as_secs_f64() * 1000.0,
            );
            let t = Instant::now();
            for c in &base.frames {
                decompress(c, None)?;
            }
            add("unzstd_ms:base".into(), t.elapsed().as_secs_f64() * 1000.0);
            let t = Instant::now();
            let l4: Vec<Vec<u8>> = raws
                .iter()
                .map(|r| zstd::bulk::compress(r, 1).unwrap())
                .collect();
            add("build_ms:zstd1".into(), t.elapsed().as_secs_f64() * 1000.0);
            add("size:zstd1".into(), l4.iter().map(|c| c.len() as f64).sum());
        }

        // ---- layouts
        // mint layout keys: (mint, first trader, line)
        let line = |r: &Value| -> i64 {
            r.get("_liveLine")
                .or(r.get("_archiveLine"))
                .and_then(Value::as_i64)
                .unwrap_or(-1)
        };
        let mut layouts: Vec<(String, Frames, Vec<(usize, u32)>)> = Vec::new();
        for (r_max, sort_trader, dict) in [
            (128usize, false, true),
            (128, true, true),
            (64, false, true),
        ] {
            let mut order: Vec<usize> = (0..n).collect();
            order.sort_by(|&a, &b| {
                let (ra, rb) = (&h.rows[a].2, &h.rows[b].2);
                (
                    mint_key(ra),
                    if sort_trader {
                        traders_of[a].first().cloned()
                    } else {
                        None
                    },
                    line(ra),
                )
                    .cmp(&(
                        mint_key(rb),
                        if sort_trader {
                            traders_of[b].first().cloned()
                        } else {
                            None
                        },
                        line(rb),
                    ))
            });
            // cut: a mint is cut every r_max rows; small mints are packed together up to r_max
            let mut groups: Vec<Vec<&Value>> = Vec::new();
            let mut place = vec![(0usize, 0u32); n];
            let mut cur: Vec<usize> = Vec::new();
            let mut i = 0;
            while i < n {
                let m = mint_key(&h.rows[order[i]].2).to_owned();
                let mut j = i;
                while j < n && mint_key(&h.rows[order[j]].2) == m {
                    j += 1;
                }
                let len = j - i;
                if len >= r_max || cur.len() + len > r_max {
                    if !cur.is_empty() {
                        groups.push(cur.iter().map(|&k| &h.rows[k].2).collect());
                        for (p, &k) in cur.iter().enumerate() {
                            place[k] = (groups.len() - 1, p as u32);
                        }
                        cur.clear();
                    }
                }
                for k in i..j {
                    cur.push(order[k]);
                    if cur.len() == r_max {
                        groups.push(cur.iter().map(|&k| &h.rows[k].2).collect());
                        for (p, &k) in cur.iter().enumerate() {
                            place[k] = (groups.len() - 1, p as u32);
                        }
                        cur.clear();
                    }
                }
                i = j;
            }
            if !cur.is_empty() {
                groups.push(cur.iter().map(|&k| &h.rows[k].2).collect());
                for (p, &k) in cur.iter().enumerate() {
                    place[k] = (groups.len() - 1, p as u32);
                }
            }
            let f = encode_frames(&groups, 9, dict, &ext)?;
            let key = format!(
                "mint{r_max}{}{}",
                if sort_trader { "+trader" } else { "" },
                if dict { "+dict" } else { "" }
            );
            layouts.push((key, f, place));
        }
        // wallet-sorted copies: one row per (trader, row)
        let wid = |w: &str| -> u64 {
            bs58::decode(w)
                .into_vec()
                .ok()
                .and_then(|v| v.try_into().ok())
                .and_then(|k: [u8; 32]| ext.get(&k).copied())
                .map_or(u64::MAX, |x| x as u64)
        };
        let mut entries: Vec<(u64, i64, usize)> = Vec::new();
        for (k, ts) in traders_of.iter().enumerate() {
            for t in ts {
                entries.push((wid(t), line(&h.rows[k].2), k));
            }
        }
        entries.sort();
        // ---- trade share by wallet activity (rows per wallet in the hour)
        let mut per_wallet: HashMap<u64, u64> = HashMap::new();
        for e in &entries {
            *per_wallet.entry(e.0).or_default() += 1;
        }
        for th in [1u64, 5, 20, 100, 500] {
            let (w, r) = per_wallet
                .values()
                .filter(|c| **c >= th)
                .fold((0, 0), |a, c| (a.0 + 1, a.1 + c));
            add(format!("activity:wallets>={th}"), w as f64);
            add(format!("activity:rows_of_wallets>={th}"), r as f64);
        }
        // ---- compact postings (replaces wallet_trades + wallet_trades_wallets + wallet_days):
        // per wallet: id delta, count; per trade: blk delta, pos, op, side, ts offset (ms)
        {
            let mut tr = Vec::new();
            let mut all: Vec<(u64, u32, u32, u32, i64, i64, i64)> = Vec::new();
            for (b, p, r) in &h.rows {
                let full = expand_stored(r.clone(), &[])?;
                tr.clear();
                row_trades(&full, hour, *b, *p, &mut tr);
                for (w, t) in &tr {
                    all.push((
                        wid(w),
                        t.blk,
                        t.pos,
                        t.op,
                        t.side,
                        t.ts_offset.unwrap_or(-1),
                        t.line,
                    ));
                }
            }
            all.sort();
            add("postings:trades".into(), all.len() as f64);
            for (label, with_ts_side, with_line) in [
                ("min(blk,pos,op)", false, false),
                ("+side,ts", true, false),
                ("+side,ts,line", true, true),
            ] {
                let mut wal = Vec::new();
                let mut body = Vec::new();
                let (mut pw, mut i) = (0u64, 0);
                while i < all.len() {
                    let w = all[i].0;
                    let mut j = i;
                    while j < all.len() && all[j].0 == w {
                        j += 1;
                    }
                    packed2::uint(&mut wal, (w - pw) as u128);
                    packed2::uint(&mut wal, (j - i) as u128);
                    pw = w;
                    let mut pb = 0u32;
                    for t in &all[i..j] {
                        packed2::uint(&mut body, (t.1 - pb) as u128);
                        packed2::uint(&mut body, t.2 as u128);
                        packed2::uint(&mut body, t.3 as u128);
                        pb = t.1;
                        if with_ts_side {
                            packed2::uint(&mut body, t.4 as u128);
                            packed2::uint(&mut body, (t.5 + 1) as u128);
                        }
                        if with_line {
                            packed2::uint(&mut body, (t.6.max(0)) as u128);
                        }
                    }
                    i = j;
                }
                let z =
                    zstd::bulk::compress(&wal, 9)?.len() + zstd::bulk::compress(&body, 9)?.len();
                add(format!("size:postings {label}"), z as f64);
            }
        }
        let trimmed: Vec<Value> = h.rows.iter().map(|r| trim(&r.2)).collect();
        let mut wallet_layouts: Vec<(String, Frames, HashMap<u64, Vec<(usize, u32)>>)> = Vec::new();
        let mut by_mint = entries.clone();
        by_mint.sort_by(|a, b| {
            (a.0, mint_key(&h.rows[a.2].2), a.1).cmp(&(b.0, mint_key(&h.rows[b.2].2), b.1))
        });
        let mut active: Vec<(u64, i64, usize)> = by_mint
            .iter()
            .copied()
            .filter(|e| per_wallet[&e.0] >= 20)
            .collect();
        active.sort_by(|a, b| {
            (a.0, mint_key(&h.rows[a.2].2), a.1).cmp(&(b.0, mint_key(&h.rows[b.2].2), b.1))
        });
        for (fsz, full, variant) in [
            (1024usize, true, 0),
            (1024, false, 0),
            (1024, false, 1),
            (4096, false, 1),
            (1024, false, 2),
        ] {
            let src = match variant {
                0 => &entries,
                1 => &by_mint,
                _ => &active,
            };
            let mut groups: Vec<Vec<&Value>> = Vec::new();
            let mut place: HashMap<u64, Vec<(usize, u32)>> = HashMap::new();
            for chunk in src.chunks(fsz) {
                groups.push(
                    chunk
                        .iter()
                        .map(|e| if full { &h.rows[e.2].2 } else { &trimmed[e.2] })
                        .collect(),
                );
                for (p, e) in chunk.iter().enumerate() {
                    place
                        .entry(e.0)
                        .or_default()
                        .push((groups.len() - 1, p as u32));
                }
            }
            let mut f = encode_frames(&groups, 9, false, &ext)?;
            // directory: wallet id deltas + counts, then frame lengths, zstd
            let mut dir = Vec::new();
            let mut prev = 0u64;
            let mut counts: BTreeMap<u64, u64> = BTreeMap::new();
            for e in src.iter() {
                *counts.entry(e.0).or_default() += 1;
            }
            for (w, c) in &counts {
                packed2::uint(&mut dir, (*w - prev) as u128);
                packed2::uint(&mut dir, *c as u128);
                prev = *w;
            }
            for fr in &f.frames {
                packed2::uint(&mut dir, fr.len() as u128);
            }
            let dz = zstd::bulk::compress(&dir, 9)?;
            add(format!("dir_bytes:wallet{fsz}-{variant}"), dz.len() as f64);
            f.bytes += dz.len() as u64;
            let key = format!(
                "wallet{fsz}{}{}",
                if full { "-full" } else { "-trim" },
                ["", "-bymint", "-active20"][variant]
            );
            wallet_layouts.push((key, f, place));
        }
        add("wallet_entries".into(), entries.len() as f64);

        for (k, f, _) in &layouts {
            add(format!("size:{k}"), f.bytes as f64);
            add(format!("build_ms:{k}"), f.build_ms);
        }
        for (k, f, _) in &wallet_layouts {
            add(format!("size:{k}"), f.bytes as f64);
            add(format!("build_ms:{k}"), f.build_ms);
        }

        // ---- reads: wallets
        for w in &wallets {
            let rows_of: Vec<usize> = (0..n)
                .filter(|&k| traders_of[k].iter().any(|t| t == w))
                .collect();
            // base: blocks with positions
            let mut want: BTreeMap<usize, Option<Vec<u32>>> = BTreeMap::new();
            for &k in &rows_of {
                let (b, p, _) = &h.rows[k];
                want.entry(*b as usize)
                    .or_insert_with(|| Some(Vec::new()))
                    .as_mut()
                    .unwrap()
                    .push(*p);
            }
            let (ms, ops, rows) = read_ms(&base, &want, &store)?;
            let tag = &w[..6];
            add(format!("read_ms:{tag}:base"), ms);
            add(format!("rows_decoded:{tag}:base"), rows as f64);
            add(format!("ops:{tag}"), ops as f64);
            add(format!("frames:{tag}:base"), want.len() as f64);
            for (k, f, place) in &layouts {
                let mut want: BTreeMap<usize, Option<Vec<u32>>> = BTreeMap::new();
                for &r in &rows_of {
                    let (fr, p) = place[r];
                    want.entry(fr)
                        .or_insert_with(|| Some(Vec::new()))
                        .as_mut()
                        .unwrap()
                        .push(p);
                }
                let (ms, _, rows) = read_ms(f, &want, &store)?;
                add(format!("read_ms:{tag}:{k}"), ms);
                add(format!("rows_decoded:{tag}:{k}"), rows as f64);
                add(format!("frames:{tag}:{k}"), want.len() as f64);
            }
            let id = wid(w);
            for (k, f, place) in &wallet_layouts {
                let mut want: BTreeMap<usize, Option<Vec<u32>>> = BTreeMap::new();
                for &(fr, p) in place.get(&id).map(Vec::as_slice).unwrap_or(&[]) {
                    want.entry(fr)
                        .or_insert_with(|| Some(Vec::new()))
                        .as_mut()
                        .unwrap()
                        .push(p);
                }
                let (ms, _, rows) = read_ms(f, &want, &store)?;
                add(format!("read_ms:{tag}:{k}"), ms);
                add(format!("rows_decoded:{tag}:{k}"), rows as f64);
                add(format!("frames:{tag}:{k}"), want.len() as f64);
            }
        }
        // ---- reads: tokens (every row of every frame holding the mint, as the reader does)
        for m in &mints {
            let tag = &m[..6];
            let rows_of: Vec<usize> = (0..n).filter(|&k| mint_key(&h.rows[k].2) == m).collect();
            if rows_of.is_empty() {
                continue;
            }
            let frames: BTreeMap<usize, Option<Vec<u32>>> = rows_of
                .iter()
                .map(|&k| (h.rows[k].0 as usize, None))
                .collect();
            let (ms, ops, rows) = read_ms(&base, &frames, &store)?;
            add(format!("read_ms:{tag}:base"), ms);
            add(format!("rows_decoded:{tag}:base"), rows as f64);
            add(format!("ops:{tag}"), ops as f64);
            for (k, f, place) in &layouts {
                let frames: BTreeMap<usize, Option<Vec<u32>>> =
                    rows_of.iter().map(|&r| (place[r].0, None)).collect();
                let (ms, _, rows) = read_ms(f, &frames, &store)?;
                add(format!("read_ms:{tag}:{k}"), ms);
                add(format!("rows_decoded:{tag}:{k}"), rows as f64);
            }
        }
        let _ = parse_entries;
        eprintln!("hour {name} done");
    }
    let nh = hours.len() as f64;
    let out: BTreeMap<String, f64> = totals
        .into_iter()
        .map(|(k, v)| (k, (v / nh * 100.0).round() / 100.0))
        .collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({"per_hour_average": out, "hours": hours.len()}))?
    );
    Ok(())
}
