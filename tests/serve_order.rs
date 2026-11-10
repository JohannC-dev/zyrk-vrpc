//! Chain order (`order.t2`) in the HTTP history pages: indices on every
//! operation, `order=chain` sorting within each hour, stable cursors.
mod common;
use anyhow::Result;
use common::*;
use serde_json::{Value, json};
use std::path::Path;
use token_history::{
    order::{self, RowOrder, flags},
    serve::{
        http::parse_query,
        query::{self, ApiError, Params},
    },
    thp2::Store,
};

const NAME: &str = "2027-01-15-08";
const T0: i64 = 1_800_000_000;

/// Rows in storage order (row number = index): (line, slot, buy).
const ROWS: [(u64, i64, bool); 6] = [
    (1, 100, true),
    (2, 100, true),
    (3, 100, false),
    (4, 101, true),
    (5, 101, true),
    (6, 102, true),
];
/// Chain order of the lines: in slot 100, tx 3 then tx 9 then the unknown
/// row; in slot 101, tx 2 then tx 7; slot 102 not finalized.
const CHAIN: [u64; 6] = [3, 1, 2, 5, 4, 6];

fn store() -> Result<tempfile::TempDir> {
    let rows: Vec<Value> = ROWS
        .iter()
        .map(|&(line, slot, buy)| {
            let mut r = row(line, buy);
            r["block"] = slot.into();
            r
        })
        .collect();
    fixture(&rows)
}

fn known(tx: u32, event: u16, extra: u8) -> RowOrder {
    RowOrder {
        flags: flags::KNOWN | extra,
        tx,
        events: vec![event],
    }
}

fn write_order(dir: &Path, rows: u64) -> Result<()> {
    let orders = [
        known(9, 0, 0),
        RowOrder::unknown(flags::UNKNOWN_NO_MATCH),
        known(3, 1, flags::BY_SIGNATURE),
        known(7, 0, 0),
        known(2, 0, flags::AMBIGUOUS),
        RowOrder::unknown(flags::NOT_FINALIZED),
    ];
    order::write_order_file(
        &dir.join("hours").join(NAME),
        order::order_revision(NAME, rows, "fixture"),
        &orders,
        &[(100, T0), (101, T0 + 1)],
        &[(100, 102)],
        &json!({}),
    )?;
    Ok(())
}

fn params(extra: &str) -> Params {
    parse_query(&format!(
        "since_ms={START}&until_ms={}{extra}",
        START + 3_600_000
    ))
}

type Page = fn(&mut Store, &str, &Params) -> Result<Value>;

/// Every page of a scope; the lines in page order and the items.
fn all(s: &mut Store, f: Page, key: &str, extra: &str) -> Result<(Vec<u64>, Vec<Value>)> {
    let mut p = params(extra);
    let mut items = Vec::new();
    loop {
        let page = f(s, key, &p)?;
        items.extend(page["items"].as_array().unwrap().iter().cloned());
        match page["nextCursor"].as_str() {
            Some(c) => {
                p.insert("cursor".into(), c.into());
            }
            None => break,
        }
    }
    let lines = items
        .iter()
        .map(|i| i["provenance"]["providerLine"].as_u64().unwrap())
        .collect();
    Ok((lines, items))
}

fn by_line(items: &[Value], line: u64) -> &Value {
    &items
        .iter()
        .find(|i| i["provenance"]["providerLine"] == line)
        .unwrap()["order"]
}

fn code(e: anyhow::Error) -> &'static str {
    e.downcast::<ApiError>().unwrap().code
}

#[test]
fn chain_order_sorts_each_hour_and_every_item_carries_its_indices() -> Result<()> {
    let dir = store()?;
    write_order(dir.path(), ROWS.len() as u64)?;
    let mut s = Store::snapshot(dir.path())?;
    for limit in [1, 2, 4, 100] {
        let (lines, _) = all(
            &mut s,
            query::token_operations,
            MINT,
            &format!("&order=chain&limit={limit}"),
        )?;
        assert_eq!(lines, CHAIN, "limit {limit}");
    }
    let (lines, items) = all(&mut s, query::token_operations, MINT, "&limit=2")?;
    assert_eq!(lines, [1, 2, 3, 4, 5, 6], "provider order by default");
    let o = by_line(&items, 3);
    assert_eq!(
        (o["txIndex"].clone(), o["eventIndex"].clone()),
        (json!(3), json!(1))
    );
    assert_eq!(o["blockTimeMs"], T0 * 1000);
    assert_eq!(o["flags"], json!(["known", "bySignature"]));
    assert_eq!(by_line(&items, 5)["flags"], json!(["known", "ambiguous"]));
    let unknown = by_line(&items, 2);
    assert!(unknown["txIndex"].is_null() && unknown["eventIndex"].is_null());
    assert_eq!(unknown["blockTimeMs"], T0 * 1000, "the slot is covered");
    assert_eq!(unknown["flags"], json!(["unknownNoMatch"]));
    let ghost = by_line(&items, 6);
    assert!(ghost["blockTimeMs"].is_null());
    assert_eq!(ghost["flags"], json!(["notFinalized"]));

    let first = query::token_operations(&mut s, MINT, &params("&order=chain&limit=2"))?;
    assert_eq!(first["sort"], "chain_within_hour");
    assert_eq!(
        query::token_operations(&mut s, MINT, &params("&limit=2"))?["sort"],
        "provider_hour_line_operation"
    );

    // Wallets: by blocks, then by `wallets.t2`, same pages.
    for files in [false, true] {
        if files {
            drop(s);
            with_wallet_files(dir.path())?;
            s = Store::snapshot(dir.path())?;
        }
        for limit in [1, 2, 100] {
            let extra = format!("&order=chain&limit={limit}");
            let (lines, _) = all(&mut s, query::wallet_operations, WALLET, &extra)?;
            assert_eq!(lines, CHAIN, "wallet files {files}, limit {limit}");
            let (buys, _) = all(&mut s, query::wallet_buys, WALLET, &extra)?;
            assert_eq!(buys, [1, 2, 5, 4, 6], "line 3 is a sell");
        }
        let (lines, _) = all(&mut s, query::wallet_operations, WALLET, "&limit=2")?;
        assert_eq!(lines, [1, 2, 3, 4, 5, 6]);
    }
    Ok(())
}

#[test]
fn without_a_current_order_file_chain_order_is_provider_order() -> Result<()> {
    let dir = store()?;
    let mut s = Store::snapshot(dir.path())?;
    let (lines, items) = all(
        &mut s,
        query::token_operations,
        MINT,
        "&order=chain&limit=2",
    )?;
    assert_eq!(lines, [1, 2, 3, 4, 5, 6]);
    for i in &items {
        let o = &i["order"];
        assert!(o["txIndex"].is_null() && o["eventIndex"].is_null() && o["blockTimeMs"].is_null());
        assert_eq!(o["flags"], json!(["unknownNotCovered"]));
    }
    drop(s);
    // A file of other rows (stale revision) is ignored.
    write_order(dir.path(), ROWS.len() as u64 + 1)?;
    let mut s = Store::snapshot(dir.path())?;
    let (lines, items) = all(&mut s, query::wallet_operations, WALLET, "&order=chain")?;
    assert_eq!(lines, [1, 2, 3, 4, 5, 6]);
    assert!(items.iter().all(|i| i["order"]["txIndex"].is_null()));
    Ok(())
}

#[test]
fn chain_cursors_stay_stable_when_the_order_arrives_or_goes() -> Result<()> {
    let dir = store()?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = params("&order=chain&limit=2");
    let first = query::token_operations(&mut s, MINT, &p)?;
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    drop(s);
    // The hour is ordered between two pages: the pagination keeps provider
    // order for this hour, nothing skipped or repeated; the indices appear.
    write_order(dir.path(), ROWS.len() as u64)?;
    let mut s = Store::snapshot(dir.path())?;
    let mut lines = vec![1, 2];
    loop {
        let page = query::token_operations(&mut s, MINT, &p)?;
        for i in page["items"].as_array().unwrap() {
            lines.push(i["provenance"]["providerLine"].as_u64().unwrap());
        }
        match page["nextCursor"].as_str() {
            Some(c) => p.insert("cursor".into(), c.into()),
            None => break,
        };
    }
    assert_eq!(lines, [1, 2, 3, 4, 5, 6]);
    assert_eq!(
        query::token_operations(&mut s, MINT, &p)?["items"][0]["order"]["txIndex"],
        json!(2),
        "line 5, now ordered"
    );

    // A cursor of an ordered hour expires when its order is no longer current.
    let mut p = params("&order=chain&limit=2");
    let first = query::token_operations(&mut s, MINT, &p)?;
    assert_eq!(first["items"][0]["provenance"]["providerLine"], 3);
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    drop(s);
    std::fs::remove_file(dir.path().join("hours").join(NAME).join("order.t2"))?;
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        code(query::token_operations(&mut s, MINT, &p).unwrap_err()),
        "cursor_expired"
    );

    // Cursors are bound to their order; unknown values are refused.
    let provider = query::token_operations(&mut s, MINT, &params("&limit=2"))?;
    let mut p = params("&order=chain&limit=2");
    p.insert(
        "cursor".into(),
        provider["nextCursor"].as_str().unwrap().into(),
    );
    assert_eq!(
        code(query::token_operations(&mut s, MINT, &p).unwrap_err()),
        "invalid_cursor"
    );
    assert_eq!(
        code(query::token_operations(&mut s, MINT, &params("&order=slot")).unwrap_err()),
        "invalid_parameter"
    );
    Ok(())
}
