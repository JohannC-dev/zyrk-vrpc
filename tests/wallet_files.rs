//! Wallet pages through `wallets.t2` versus the scan of every block of the
//! hour (no wallet file), on the serve fixtures.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use token_history::{
    serve::{http::parse_query, query},
    thp2::Store,
    wallet_file,
};

/// Every page of a read, without `workCost`, and the most blocks one page read.
fn run(
    dir: &std::path::Path,
    wallet: &str,
    buys: bool,
    p: &query::Params,
) -> Result<(Vec<Value>, u64, u64)> {
    let mut p = p.clone();
    let mut pages = Vec::new();
    let (mut blocks, mut frames) = (0, 0);
    loop {
        let mut s = Store::snapshot(dir)?;
        let v = if buys {
            query::wallet_buys(&mut s, wallet, &p)
        } else {
            query::wallet_operations(&mut s, wallet, &p)
        };
        blocks = blocks.max(s.blocks_read);
        frames = frames.max(s.wallet_frames_read);
        let v = match v {
            Ok(v) => v,
            Err(e) => {
                let e = e.downcast::<query::ApiError>()?;
                pages.push(serde_json::json!({"error":e.code,"status":e.status,"detail":e.detail}));
                break;
            }
        };
        let next = v["nextCursor"].as_str().map(str::to_owned);
        // Work differs by design between the wallet file and the block scan.
        let mut v = v;
        v.as_object_mut().unwrap().remove("workCost");
        pages.push(v);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => break,
        };
    }
    Ok((pages, blocks, frames))
}

fn variants() -> Vec<query::Params> {
    let mut out = vec![params()];
    for window in [
        (START, START + query::HOUR),
        (START + 2000, START + 3000),
        (START - 24 * query::HOUR, START + 2 * query::HOUR),
    ] {
        for limit in [1, 2, 10] {
            for partial in ["", "&allow_partial=true"] {
                out.push(parse_query(&format!(
                    "since_ms={}&until_ms={}&limit={limit}{partial}",
                    window.0, window.1
                )));
            }
        }
    }
    out
}

/// Every page (items, cursor, coverage, partial, errors) is identical.
fn assert_equivalent(rows: &[Value], wallets: &[String]) -> Result<()> {
    let dir = fixture(rows)?;
    let mut before = Vec::new();
    for w in wallets {
        for buys in [false, true] {
            for p in variants() {
                before.push(run(dir.path(), w, buys, &p)?.0);
            }
        }
    }
    with_wallet_files(dir.path())?;
    let mut after = Vec::new();
    for w in wallets {
        for buys in [false, true] {
            for p in variants() {
                after.push(run(dir.path(), w, buys, &p)?.0);
            }
        }
    }
    assert_eq!(before, after);
    Ok(())
}

#[test]
fn wallet_file_and_block_scan_give_identical_pages_on_fixtures() -> Result<()> {
    let other = bs58::encode([8u8; 32]).into_string();
    let unknown = bs58::encode([5u8; 32]).into_string();
    let wallets = [WALLET.to_owned(), other.clone(), unknown];
    // Scopes fixture: mixed breakdown, other trader, other mint.
    let mut mixed = row(2, false);
    let mut other_buy = row(4, true);
    other_buy["breakdown"][0]["trader"] = other.clone().into();
    mixed["breakdown"]
        .as_array_mut()
        .unwrap()
        .push(other_buy["breakdown"][0].clone());
    let mut other_mint = row(3, true);
    other_mint["mint"] = bs58::encode([9u8; 32]).into_string().into();
    assert_equivalent(&[other_buy, other_mint, mixed, row(1, true)], &wallets)?;
    // Provider order differs from storage order.
    assert_equivalent(&[row(3, true), row(1, true), row(2, false)], &wallets)?;
    // The wallet's own operation fails normalization.
    let mut bad = row(2, true);
    bad["breakdown"][0]["tokenAmount"] = "invalid".into();
    assert_equivalent(&[row(1, true), bad], &wallets)?;
    // Live rows and an empty store.
    let mut live = row(5, false);
    live.as_object_mut().unwrap().remove("_archiveLine");
    live["_liveLine"] = 5.into();
    assert_equivalent(&[live, row(6, true)], &wallets)?;
    // Another trader's row without line nor timestamp, in the window; and the
    // wallet's own rejected row without line.
    let mut bare = row(7, true);
    bare["breakdown"][0]["trader"] = other.clone().into();
    let o = bare.as_object_mut().unwrap();
    o.remove("_archiveLine");
    o.remove("timestamp");
    let mut own_bare = row(9, true);
    own_bare.as_object_mut().unwrap().remove("_archiveLine");
    assert_equivalent(&[row(1, true), bare, row(8, false), own_bare], &wallets)?;
    // Enough rows for a copy (active wallet), with skipped operations.
    let mut many: Vec<Value> = (1..=45).map(|i| row(i, i % 4 != 0)).collect();
    many[7]["breakdown"][0]["quoteAmount"] = "x".into();
    assert_equivalent(&many, &wallets)?;
    assert_equivalent(&[], &wallets)?;
    Ok(())
}

#[test]
fn active_wallets_read_their_copy_small_ones_their_blocks() -> Result<()> {
    // One block per row: 3000 trades of WALLET over 300 mints, 300 of a
    // second active wallet, 5 of a small one.
    let small = bs58::encode([6u8; 32]).into_string();
    let mut rows = Vec::new();
    for i in 0..3305u64 {
        let mut r = row(i, i % 3 != 0);
        r["mint"] = bs58::encode(sha(i % 300)).into_string().into();
        if i % 11 == 0 {
            r["breakdown"][0]["trader"] = bs58::encode([8u8; 32]).into_string().into();
        }
        if i >= 3300 {
            r["breakdown"][0]["trader"] = small.clone().into();
        }
        rows.push(r);
    }
    let dir = fixture(&rows)?;
    let p = |limit: usize| {
        parse_query(&format!(
            "since_ms={START}&until_ms={}&limit={limit}",
            START + query::HOUR
        ))
    };
    let (scan, scan_blocks, _) = run(dir.path(), WALLET, false, &p(1000))?;
    assert_eq!(scan_blocks, 3305, "without wallet file: every block");
    with_wallet_files(dir.path())?;
    let (copy, blocks, frames) = run(dir.path(), WALLET, false, &p(1000))?;
    assert_eq!(scan, copy);
    assert_eq!(blocks, 0, "an active wallet reads no block");
    // 3000 rows: three frames of 1024; a page stops once full.
    assert!((1..=3).contains(&frames), "{frames} frames for one page");
    let items: usize = copy
        .iter()
        .map(|v| v["items"].as_array().unwrap().len())
        .sum();
    assert_eq!(items, 3000);
    // The small wallet: only its 5 blocks.
    let (pages, blocks, frames) = run(dir.path(), &small, false, &p(1000))?;
    assert_eq!((blocks, frames), (5, 0));
    assert_eq!(pages[0]["items"].as_array().unwrap().len(), 5);
    let wf = wallet_file::WalletFile::open(
        &dir.path()
            .join("hours/2027-01-15-08")
            .join(wallet_file::NAME),
    )?;
    assert_eq!((wf.wallets, wf.entries), (3, 3305));
    assert_eq!(wf.copied, 3305 - 5);
    Ok(())
}

fn sha(i: u64) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(i.to_le_bytes()).into()
}

fn store(dir: &std::path::Path) -> Result<Store> {
    Store::snapshot(dir)
}
fn code(e: anyhow::Error) -> &'static str {
    e.downcast::<query::ApiError>().unwrap().code
}
fn first_cursor(dir: &std::path::Path, p: &query::Params) -> Result<String> {
    Ok(
        query::wallet_operations(&mut store(dir)?, WALLET, p)?["nextCursor"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

#[test]
fn cursor_from_the_block_scan_continues_on_the_wallet_file() -> Result<()> {
    let rows: Vec<Value> = (1..=7).map(|i| row(i, i % 2 == 0)).collect();
    let dir = fixture(&rows)?;
    let mut p = params();
    let (scan, ..) = run(dir.path(), WALLET, false, &p)?;
    p.insert("cursor".into(), first_cursor(dir.path(), &params())?);
    with_wallet_files(dir.path())?;
    let (rest, blocks, _) = run(dir.path(), WALLET, false, &p)?;
    assert_eq!(rest[..], scan[1..]);
    assert!(blocks <= 7);
    Ok(())
}

#[test]
fn rewritten_hour_falls_back_expires_cursors_and_is_rebuilt() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, true), row(3, true)])?;
    with_wallet_files(dir.path())?;
    let mut p = params();
    let cursor = first_cursor(dir.path(), &p)?;
    // The hour is replaced (another receipt): the wallet file is stale.
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE hours SET receipt='repaired from archive'", [])?;
    let mut s = store(dir.path())?;
    let mut fallback = query::wallet_operations(&mut s, WALLET, &p)?;
    fallback.as_object_mut().unwrap().remove("workCost");
    assert_eq!(s.blocks_read, 3, "stale revision scans every block");
    assert_eq!(s.wallet_file_hours, 0);
    p.insert("cursor".into(), cursor);
    assert_eq!(
        code(query::wallet_operations(&mut s, WALLET, &p).unwrap_err()),
        "cursor_expired"
    );
    drop(s);
    with_wallet_files(dir.path())?;
    let mut s = store(dir.path())?;
    assert_eq!(
        code(query::wallet_operations(&mut s, WALLET, &p).unwrap_err()),
        "cursor_expired"
    );
    p.remove("cursor");
    let mut s = store(dir.path())?;
    let mut rebuilt = query::wallet_operations(&mut s, WALLET, &p)?;
    rebuilt.as_object_mut().unwrap().remove("workCost");
    assert_eq!(rebuilt, fallback);
    assert_eq!(s.wallet_file_hours, 1);
    Ok(())
}

#[test]
fn a_posting_to_another_wallets_row_is_an_error_not_another_trade() -> Result<()> {
    let other = bs58::encode([8u8; 32]).into_string();
    let mut theirs = row(2, true);
    theirs["breakdown"][0]["trader"] = other.into();
    let dir = fixture(&[row(1, true), theirs])?;
    with_wallet_files(dir.path())?;
    // Blocks swapped behind an unchanged revision: WALLET's posting now
    // designates the other trader's row.
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute_batch(
        "UPDATE blocks SET id=id+10; UPDATE blocks SET id=CASE id WHEN 10 THEN 1 ELSE 0 END;",
    )?;
    let e = query::wallet_operations(&mut store(dir.path())?, WALLET, &params()).unwrap_err();
    assert!(e.to_string().contains("out of sync"), "{e}");
    Ok(())
}

#[test]
fn skipped_operations_of_other_traders_never_mark_a_wallet_partial() -> Result<()> {
    let other = bs58::encode([8u8; 32]).into_string();
    let mut mixed = row(1, true);
    let mut bad = mixed["breakdown"][0].clone();
    bad["trader"] = other.clone().into();
    bad["tokenAmount"] = "invalid".into();
    mixed["breakdown"].as_array_mut().unwrap().push(bad);
    let dir = fixture(&[mixed, row(2, false)])?;
    let mut p = params();
    p.insert("allow_partial".into(), "true".into());
    let read = |w: &str, p: &query::Params| -> Result<Value> {
        let mut v = query::wallet_operations(&mut store(dir.path())?, w, p)?;
        v.as_object_mut().unwrap().remove("workCost");
        Ok(v)
    };
    // Same counting before (block scan) and after (wallet file) the build.
    let before = (read(WALLET, &params())?, read(&other, &p)?);
    assert_eq!(
        code(query::wallet_operations(&mut store(dir.path())?, &other, &params()).unwrap_err()),
        "partial_coverage"
    );
    with_wallet_files(dir.path())?;
    let (mine, theirs) = (read(WALLET, &params())?, read(&other, &p)?);
    assert_eq!((&mine, &theirs), (&before.0, &before.1));
    assert_eq!(
        (
            mine["partial"].as_bool(),
            mine["coverage"]["complete"].as_bool()
        ),
        (Some(false), Some(true))
    );
    assert_eq!(mine["coverage"]["normalizationSkipped"], 0);
    assert_eq!(mine["items"].as_array().unwrap().len(), 2);
    assert_eq!(
        code(query::wallet_operations(&mut store(dir.path())?, &other, &params()).unwrap_err()),
        "partial_coverage"
    );
    assert_eq!(theirs["coverage"]["normalizationSkipped"], 1);
    assert_eq!(theirs["items"], serde_json::json!([]));
    Ok(())
}

/// Every read of a damaged wallet file is an error or a value, never a
/// panic, and allocates within the file's bounds (an abort fails the test).
fn read_everything(path: &std::path::Path) -> Result<()> {
    let wf = wallet_file::WalletFile::open(path)?;
    let all = wf.all()?;
    for (w, p) in all.iter().take(50) {
        wf.lookup(*w)?;
        for i in 0..p.entries.len() {
            p.copied(i);
        }
    }
    wf.lookup(u32::MAX)?;
    for i in 0..wf.frame_count().min(8) as u32 {
        let raw = wf.frame(i)?;
        token_history::packed2::decode_with(&raw, &|_| Ok(String::new()))?;
    }
    Ok(())
}

#[test]
fn damaged_wallet_files_are_errors_never_panics() -> Result<()> {
    // Enough rows for several directory chunks and a copy frame.
    let mut rows = Vec::new();
    for i in 0..1200u64 {
        let mut r = row(i, i % 3 != 0);
        r["mint"] = bs58::encode(sha(i % 40)).into_string().into();
        if i % 2 == 0 {
            r["breakdown"][0]["trader"] = bs58::encode(sha(1000 + i % 300)).into_string().into();
        }
        rows.push(r);
    }
    let dir = fixture(&rows)?;
    with_wallet_files(dir.path())?;
    let path = dir
        .path()
        .join("hours/2027-01-15-08")
        .join(wallet_file::NAME);
    let good = std::fs::read(&path)?;
    read_everything(&path)?;
    let bad = dir.path().join("bad.t2");
    let mut tried = 0;
    let mut check = |bytes: &[u8]| -> Result<()> {
        std::fs::write(&bad, bytes)?;
        let outcome = std::panic::catch_unwind(|| read_everything(&bad));
        assert!(
            outcome.is_ok(),
            "panic on a damaged file ({} bytes)",
            bytes.len()
        );
        tried += 1;
        Ok(())
    };
    // Truncated anywhere, and cut at the tail (footer, tables).
    for len in (0..good.len())
        .step_by(97)
        .chain(good.len().saturating_sub(400)..good.len())
    {
        check(&good[..len])?;
    }
    // Random byte changes, with weight on the footer and tables.
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..3000 {
        let mut b = good.clone();
        for _ in 0..1 + next() % 4 {
            let at = if next() % 2 == 0 {
                b.len() - 1 - (next() as usize % 400.min(b.len()))
            } else {
                next() as usize % b.len()
            };
            b[at] = next() as u8;
        }
        check(&b)?;
    }
    assert!(tried > 3000);
    Ok(())
}
