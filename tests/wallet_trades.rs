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
        db.execute("DELETE FROM wallet_trades_hours", [])?;
    }
    Ok(())
}

fn sha(i: u64) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(i.to_le_bytes()).into()
}
