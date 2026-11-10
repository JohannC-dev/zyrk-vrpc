//! `packed2::decode_rows` and `Store::block_rows` against the full decode:
//! same `Value` for every requested row, signatures included.
mod common;
use anyhow::Result;
use common::*;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, Sha512};
use std::{collections::HashMap, fs};
use token_history::{history, packed2, thp2::Store};

const START_MS: i64 = 1_790_000_040_000;

fn address(kind: &str, i: u64) -> String {
    bs58::encode(Sha256::digest(format!("{kind}/{i}"))).into_string()
}
fn number(n: u64, scale: u32) -> Value {
    serde_json::from_str(&history::dec_text(n as i128, scale)).unwrap()
}
/// Same rows as `examples/thp2_service_storage.rs` (bot every `bot_every` ops).
fn synthetic(n: u64, seed: u64, bot_every: u64) -> Vec<Value> {
    let mints = (n / 300).max(1);
    let wallets = (n / 25).max(1);
    (0..n)
        .map(|i| {
            let entropy = Sha256::digest(format!("{seed}/{i}"));
            let random = u64::from_le_bytes(entropy[..8].try_into().unwrap());
            let mi = if i % 5 == 0 { 0 } else { random % mints };
            let buy = random % 3 != 0;
            let trader = if bot_every > 0 && i % bot_every == 0 {
                address("bot", 0)
            } else {
                address("wallet", random.rotate_left(23) % wallets)
            };
            json!({"mint":address("mint",mi),"pool":"pump-amm","poolId":address("pool",mi),
                "quoteMint":QUOTE,
                "signature":bs58::encode(Sha512::digest(format!("signature/{seed}/{i}"))).into_string(),
                "timestamp":START_MS+(i/89*400+i%89*4) as i64,"block":400_000_000+i/89,"_archiveLine":i,"decimals":6,
                "price":number(1+random%10_000_000,12),"action":if buy{"buy"}else{"sell"},
                "breakdown":[{"action":if buy{"buy"}else{"sell"},"trader":trader,
                    "tokenAmount":number(1000+random%9_000_000_000_000,6),
                    "quoteAmount":number(1_000_000+random.rotate_left(17)%5_000_000_000,9)}]})
        })
        .collect()
}

/// Mixed shapes: nested arrays, sparse and dense maps, literal numbers,
/// absent vs null, plus the real RPC fixtures split into rows.
fn varied() -> Result<Vec<Value>> {
    let mut rows: Vec<Value> = serde_json::from_str(
        r#"[{"n":18446744073709.551615,"s":"So11111111111111111111111111111111111111112","a":[{"x":true},null,{}]}, {"n":-0.000001,"a":[],"extra":null}, {"n":1.2300,"s":"same"},{"n":-0.0,"s":"same"},{"n":1e-9},{"n":1E-9},{"n":1.0},null,false,[], {"s":"1111111111111111111111111111111"},[[1,[2,"x"]],{"k":[true]}],{"m":{"a":1,"b":{"c":[null]}}}]"#,
    )?;
    for i in 0..300 {
        let mut m = serde_json::Map::new();
        m.insert(format!("k{i}"), json!({"amount": i}));
        m.insert(address("w", i % 7), json!({"amount": 1}));
        rows.push(json!({"signer": address("w", i % 5), "b":[{"trader": address("w", i)}], "r": m, "i": i}));
    }
    for text in [
        include_str!("fixtures/mainnet-456631810-tx889.json"),
        include_str!("fixtures/mainnet-465321835.json"),
        include_str!("fixtures/mainnet-465321836.json"),
        include_str!("fixtures/mainnet-465321846.json"),
    ] {
        let v: Value = serde_json::from_str(text)?;
        let txs = v["result"]["transactions"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        rows.push(v);
        rows.extend(txs);
    }
    Ok(rows)
}

fn selections(n: u32) -> Vec<Vec<u32>> {
    let last = n.saturating_sub(1);
    let mut out = vec![vec![], vec![0], vec![last], vec![last, 0, last, 0]];
    out.push((0..n).rev().collect());
    out.push((0..n).step_by(7).chain((0..n).step_by(13)).collect());
    out.push((0..n).filter(|i| i % 3 == 1).rev().collect());
    out.retain(|s| s.iter().all(|r| *r < n));
    out
}

fn check_frame(rows: &[Value], external: bool) -> Result<()> {
    // External dictionary: every base58 32-byte string gets an id.
    let mut table: Vec<[u8; 32]> = Vec::new();
    let mut ids: HashMap<[u8; 32], u32> = HashMap::new();
    let raw = if external {
        packed2::encode_with(rows, &mut |k| {
            Some(*ids.entry(*k).or_insert_with(|| {
                table.push(*k);
                table.len() as u32 - 1
            }))
        })?
    } else {
        packed2::encode(rows)?
    };
    let resolve = |id: u32| -> Result<String> {
        Ok(bs58::encode(
            table
                .get(id as usize)
                .ok_or_else(|| anyhow::anyhow!("id"))?,
        )
        .into_string())
    };
    let full = packed2::decode_with(&raw, &resolve)?;
    assert_eq!(full, rows);
    let n = rows.len() as u32;
    assert_eq!(packed2::row_count(&raw)?, rows.len());
    for sel in selections(n) {
        let part = packed2::decode_rows(&raw, &sel, &resolve)?;
        let expect: Vec<_> = sel.iter().map(|r| full[*r as usize].clone()).collect();
        assert_eq!(part, expect, "selection {sel:?}");
    }
    // Every row alone (each decode walks the frame: a sample of big ones).
    let step = if n > 300 { 37 } else { 1 };
    for r in (0..n).step_by(step).chain(n.checked_sub(1)) {
        assert_eq!(
            packed2::decode_rows(&raw, &[r], &resolve)?,
            [full[r as usize].clone()]
        );
    }
    assert!(packed2::decode_rows(&raw, &[n], &resolve).is_err());
    assert!(packed2::decode_rows(&raw, &[0, n + 5], &resolve).is_err());
    Ok(())
}

#[test]
fn decode_rows_equals_full_decode() -> Result<()> {
    let varied = varied()?;
    check_frame(&varied, false)?;
    check_frame(&varied, true)?;
    let synthetic: Vec<Value> = synthetic(2048, 1, 2)
        .into_iter()
        .map(|r| history::reduce(r).map(|v| v.0))
        .collect::<Result<_>>()?;
    check_frame(&synthetic, true)?;
    check_frame(&synthetic[..1], true)?;
    check_frame(&[], true)?;
    Ok(())
}

#[test]
fn decode_rows_rejects_corrupt_frames() -> Result<()> {
    let good = packed2::encode(&[json!({"a":[1,2,"x"],"m":{"k":1}}), json!(3)])?;
    for n in 0..good.len() {
        assert!(packed2::decode_rows(&good[..n], &[1], &|_| unreachable!()).is_err());
    }
    let mut extra = good.clone();
    extra.push(0);
    assert!(packed2::decode_rows(&extra, &[0], &|_| unreachable!()).is_err());
    Ok(())
}

/// Store of one hour with multi-row blocks, external dictionary and signatures
/// (`width` bytes per row, 0 = dropped).
fn store(rows: &[Value], block_rows: usize, width: usize) -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    let hdir = dir.path().join("hours/2027-01-15-08");
    fs::create_dir_all(&hdir)?;
    fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
    let db = Connection::open(dir.path().join("index.sqlite"))?;
    db.execute_batch(token_history::thp2::SCHEMA)?;
    let mut addrs: Vec<u8> = Vec::new();
    let mut ids: HashMap<[u8; 32], u32> = HashMap::new();
    let (mut blocks, mut sigs) = (Vec::new(), Vec::new());
    for (b, chunk) in rows.chunks(block_rows).enumerate() {
        let mut reduced = Vec::new();
        for row in chunk {
            let (r, sig) = history::reduce(row.clone())?;
            reduced.push(r);
            sigs.extend(&sig[..width]);
        }
        let raw = packed2::encode_with(&reduced, &mut |k| {
            Some(*ids.entry(*k).or_insert_with(|| {
                addrs.extend_from_slice(k);
                (addrs.len() / 32 - 1) as u32
            }))
        })?;
        let compressed = zstd::stream::encode_all(raw.as_slice(), 3)?;
        db.execute(
            "INSERT INTO blocks VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                HOUR,
                b as u32,
                blocks.len(),
                compressed.len(),
                chunk.len(),
                b * block_rows
            ],
        )?;
        blocks.extend(compressed);
    }
    db.execute(
        "INSERT INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,'2027-01-15-08',?2,?3,?4,?5,'t')",
        params![
            HOUR,
            rows.len(),
            rows.len().div_ceil(block_rows),
            blocks.len(),
            sigs.len()
        ],
    )?;
    fs::write(dir.path().join("addrs.bin"), addrs)?;
    fs::write(hdir.join("blocks.t2"), blocks)?;
    fs::write(hdir.join("sigs.bin"), sigs)?;
    Ok(dir)
}

#[test]
fn block_rows_equals_block_with_signatures() -> Result<()> {
    let rows = synthetic(5000, 3, 2);
    for (block_rows, width) in [(2048, 64), (512, 64), (2048, 0), (2048, 16)] {
        let dir = store(&rows, block_rows, width)?;
        let blocks = rows.len().div_ceil(block_rows) as u32;
        for b in 0..blocks {
            let full = Store::open(dir.path())?.block(HOUR, b)?.1.to_vec();
            let n = full.len() as u32;
            for sel in selections(n) {
                // Fresh store: no `block` cache.
                let mut s = Store::open(dir.path())?;
                let part = s.block_rows(HOUR, b, &sel)?;
                let expect: Vec<_> = sel.iter().map(|r| full[*r as usize].clone()).collect();
                assert_eq!(part, expect);
                assert_eq!(s.blocks_read, 1);
                if width == 64 {
                    for (r, &p) in part.iter().zip(&sel) {
                        assert_eq!(r, &rows[b as usize * block_rows + p as usize]);
                    }
                }
            }
            let mut s = Store::open(dir.path())?;
            assert!(s.block_rows(HOUR, b, &[n]).is_err());
            // Served from the cache of `block`, which stays in place.
            s.block(HOUR, b)?;
            assert_eq!(
                s.block_rows(HOUR, b, &[n - 1, 0])?,
                [full[n as usize - 1].clone(), full[0].clone()]
            );
            assert!(s.block_rows(HOUR, b, &[n]).is_err());
            assert_eq!(s.block(HOUR, b)?.1, full.as_slice());
            assert_eq!(s.blocks_read, 1);
        }
    }
    Ok(())
}

#[test]
fn block_rows_on_serve_fixtures() -> Result<()> {
    let mut live = row(5, false);
    live.as_object_mut().unwrap().remove("_archiveLine");
    live["_liveLine"] = 5.into();
    let mut bad = row(2, true);
    bad["breakdown"][0]["tokenAmount"] = "invalid".into();
    let rows = [row(1, true), bad, live, row(6, true)];
    // One row per block (serve fixture) and every row in one block.
    for dir in [fixture(&rows)?, store(&rows, 4, 64)?] {
        let mut s = Store::open(dir.path())?;
        let blocks: u32 =
            s.db.query_row("SELECT count(*) FROM blocks", [], |r| r.get(0))?;
        for b in 0..blocks {
            let full = Store::open(dir.path())?.block(HOUR, b)?.1.to_vec();
            for sel in selections(full.len() as u32) {
                let part = Store::open(dir.path())?.block_rows(HOUR, b, &sel)?;
                let expect: Vec<_> = sel.iter().map(|r| full[*r as usize].clone()).collect();
                assert_eq!(part, expect);
            }
            assert!(s.block_rows(HOUR, b, &[full.len() as u32]).is_err());
        }
        let first = s.block_rows(HOUR, 0, &[0])?;
        assert_eq!(first[0]["breakdown"][0]["trader"], WALLET);
        assert_eq!(first[0], rows[0]);
    }
    Ok(())
}

#[test]
fn skipped_literal_number_between_wanted_decimals() -> Result<()> {
    // 1e-9 and 1E-9 are stored as literals (mode 1): skipping them must keep
    // the delta chain of the decimal numbers around them.
    let rows: Vec<Value> = serde_json::from_str(
        r#"[{"n":1.5},{"n":1e-9},{"n":2.25},{"n":1E-9,"m":[3e7,4.75]},{"n":-7.125,"m":[8.5]}]"#,
    )?;
    let raw = packed2::encode(&rows)?;
    let none = |_| unreachable!();
    assert_eq!(packed2::decode_with(&raw, &none)?, rows);
    assert_eq!(
        packed2::decode_rows(&raw, &[0, 2], &none)?,
        [rows[0].clone(), rows[2].clone()]
    );
    assert_eq!(
        packed2::decode_rows(&raw, &[4, 2], &none)?,
        [rows[4].clone(), rows[2].clone()]
    );
    assert_eq!(
        packed2::decode_rows(&raw, &[3, 1], &none)?,
        [rows[3].clone(), rows[1].clone()]
    );
    Ok(())
}

#[test]
fn decode_rows_checks_local_words_up_front() -> Result<()> {
    // Invalid UTF-8 in an unused local word fails on both paths.
    let mut raw = packed2::encode(&[json!("ab"), json!(1)])?;
    let at = raw.windows(2).position(|w| w == b"ab").unwrap();
    raw[at] = 0xff;
    let none = |_| unreachable!();
    assert!(packed2::decode_with(&raw, &none).is_err());
    assert!(packed2::decode_rows(&raw, &[1], &none).is_err());
    Ok(())
}

#[test]
fn block_rows_out_of_bounds_is_typed() -> Result<()> {
    let dir = store(&synthetic(10, 1, 2), 4, 64)?;
    let mut s = Store::open(dir.path())?;
    assert!(
        s.block_rows(HOUR, 2, &[2])
            .unwrap_err()
            .is::<token_history::thp2::RowOutOfBlock>()
    );
    s.block(HOUR, 2)?;
    assert!(
        s.block_rows(HOUR, 2, &[2])
            .unwrap_err()
            .is::<token_history::thp2::RowOutOfBlock>()
    );
    Ok(())
}
