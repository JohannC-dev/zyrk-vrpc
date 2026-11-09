//! `wallet_trades` path versus the block scan on the serve fixtures.
mod common;
use anyhow::Result;
use common::*;
use serde_json::Value;
use token_history::{
    serve::{http::parse_query, query},
    thp2::Store,
    wallet_trades,
};

fn run(
    dir: &std::path::Path,
    wallet: &str,
    buys: bool,
    p: &query::Params,
) -> Result<(Vec<Value>, u64)> {
    let mut p = p.clone();
    let mut pages = Vec::new();
    let mut blocks = 0;
    loop {
        let mut s = Store::snapshot(dir)?;
        let v = if buys {
            query::wallet_buys(&mut s, wallet, &p)
        } else {
            query::wallet_operations(&mut s, wallet, &p)
        };
        blocks = blocks.max(s.blocks_read);
        let v = match v {
            Ok(v) => v,
            Err(e) => {
                let e = e.downcast::<query::ApiError>()?;
                pages.push(serde_json::json!({"error":e.code,"status":e.status,"detail":e.detail}));
                break;
            }
        };
        let next = v["nextCursor"].as_str().map(str::to_owned);
        // Block counts differ by design between the table and the block scan.
        let mut v = v;
        v.as_object_mut().unwrap().remove("workCost");
        pages.push(v);
        match next {
            Some(c) => p.insert("cursor".into(), c),
            None => break,
        };
    }
    Ok((pages, blocks))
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
    assert!(!wallet_trades::ready(&Store::snapshot(dir.path())?.db)?);
    let r = wallet_trades::migrate(dir.path(), None)?;
    assert_eq!(r["ready"], true);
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

/// A migration cut between its batches leaves rows of an unmarked hour: readers
/// ignore them and the next run rewrites the hour without duplicate keys.
fn assert_interrupted_migration_recovers(rows: &[Value], wallet: &str) -> Result<()> {
    let dir = fixture(rows)?;
    let p = parse_query("limit=1000");
    let before = run(dir.path(), wallet, false, &p)?.0;
    wallet_trades::migrate(dir.path(), None)?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    let indexed: i64 = db.query_row("SELECT count(*) FROM wallet_trades", [], |r| r.get(0))?;
    assert!(indexed > 0);
    db.execute("DELETE FROM wallet_trades_hours", [])?;
    assert!(!wallet_trades::ready(&Store::snapshot(dir.path())?.db)?);
    assert_eq!(run(dir.path(), wallet, false, &p)?.0, before);
    assert_eq!(wallet_trades::migrate(dir.path(), None)?["ready"], true);
    let again: i64 = db.query_row("SELECT count(*) FROM wallet_trades", [], |r| r.get(0))?;
    assert_eq!(again, indexed);
    assert_eq!(run(dir.path(), wallet, false, &p)?.0, before);
    Ok(())
}

#[test]
fn table_and_block_scan_give_identical_pages_on_fixtures() -> Result<()> {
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
    // Another trader's row without line nor timestamp, in the window.
    let mut bare = row(7, true);
    bare["breakdown"][0]["trader"] = other.clone().into();
    let o = bare.as_object_mut().unwrap();
    o.remove("_archiveLine");
    o.remove("timestamp");
    assert_equivalent(&[row(1, true), bare, row(8, false)], &wallets)?;
    assert_equivalent(&[], &wallets)?;
    Ok(())
}

#[test]
fn very_active_wallet_pages_decode_only_their_blocks() -> Result<()> {
    // One block per row: 3000 trades over 300 mints plus other traders.
    let mut rows = Vec::new();
    for i in 0..3300u64 {
        let mut r = row(i, i % 3 != 0);
        r["mint"] = bs58::encode(sha(i % 300)).into_string().into();
        if i % 11 == 0 {
            r["breakdown"][0]["trader"] = bs58::encode([8u8; 32]).into_string().into();
        }
        rows.push(r);
    }
    let dir = fixture(&rows)?;
    for limit in [200, 1000] {
        let p = parse_query(&format!(
            "since_ms={START}&until_ms={}&limit={limit}",
            START + query::HOUR
        ));
        let (scan, scan_blocks) = run(dir.path(), WALLET, false, &p)?;
        assert_eq!(scan_blocks, 3000, "the scan decodes every posted block");
        // Run the migration once, then compare.
        if !wallet_trades::ready(&Store::snapshot(dir.path())?.db)? {
            wallet_trades::migrate(dir.path(), None)?;
        }
        let (table, table_blocks) = run(dir.path(), WALLET, false, &p)?;
        assert_eq!(scan, table);
        assert!(table_blocks <= limit as u64);
        let items: usize = table
            .iter()
            .map(|v| v["items"].as_array().unwrap().len())
            .sum();
        assert_eq!(items, 3000);
        assert_eq!(table.len(), 3000_usize.div_ceil(limit));
        // Next comparison starts from the scan again.
        let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
        assert!(indexed > 0);
        db.execute("DELETE FROM wallet_trades_hours", [])?;
    }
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
fn cursor_from_the_block_scan_continues_on_the_table() -> Result<()> {
    let rows: Vec<Value> = (1..=7).map(|i| row(i, i % 2 == 0)).collect();
    let dir = fixture(&rows)?;
    let mut p = params();
    let (scan, _) = run(dir.path(), WALLET, false, &p)?;
    p.insert("cursor".into(), first_cursor(dir.path(), &params())?);
    wallet_trades::migrate(dir.path(), None)?;
    let (rest, blocks) = run(dir.path(), WALLET, false, &p)?;
    assert_eq!(rest[..], scan[1..]);
    assert!(blocks <= 2);
    Ok(())
}

#[test]
fn rewritten_hour_falls_back_expires_cursors_and_is_reindexed() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, true), row(3, true)])?;
    wallet_trades::migrate(dir.path(), None)?;
    let mut p = params();
    let cursor = first_cursor(dir.path(), &p)?;
    // A writer that does not maintain the table rewrites the hour.
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE hours SET receipt='repaired from archive'", [])?;
    assert!(!wallet_trades::ready(&db)?);
    let mut s = store(dir.path())?;
    let mut fallback = query::wallet_operations(&mut s, WALLET, &p)?;
    fallback.as_object_mut().unwrap().remove("workCost");
    assert_eq!(s.blocks_read, 3, "stale revision uses the block scan");
    p.insert("cursor".into(), cursor);
    assert_eq!(
        code(query::wallet_operations(&mut s, WALLET, &p).unwrap_err()),
        "cursor_expired"
    );
    drop(s);
    let r = wallet_trades::migrate(dir.path(), None)?;
    assert_eq!(
        (r["hours_indexed"].as_u64(), r["ready"].as_bool()),
        (Some(1), Some(true))
    );
    let mut s = store(dir.path())?;
    assert_eq!(
        code(query::wallet_operations(&mut s, WALLET, &p).unwrap_err()),
        "cursor_expired"
    );
    p.remove("cursor");
    let mut table = query::wallet_operations(&mut s, WALLET, &p)?;
    table.as_object_mut().unwrap().remove("workCost");
    assert_eq!(table, fallback);
    assert!(s.blocks_read <= 2);
    Ok(())
}

#[test]
fn stale_pointer_to_another_line_is_an_error_not_another_trade() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, true)])?;
    wallet_trades::migrate(dir.path(), None)?;
    // Same wallet, same op index, other row: only the line differs.
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE wallet_trades SET blk=1-blk", [])?;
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
    // Same counting before (block scan) and after (table) the migration.
    let before = (read(WALLET, &params())?, read(&other, &p)?);
    assert_eq!(
        code(query::wallet_operations(&mut store(dir.path())?, &other, &params()).unwrap_err()),
        "partial_coverage"
    );
    wallet_trades::migrate(dir.path(), None)?;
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

#[test]
fn an_interrupted_migration_is_ignored_then_rewritten() -> Result<()> {
    let rows: Vec<Value> = (0..40).map(|i| row(i, i % 3 != 0)).collect();
    assert_interrupted_migration_recovers(&rows, WALLET)
}
