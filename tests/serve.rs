mod common;
use anyhow::Result;
use common::*;
use serde_json::{Value, json};
use token_history::{
    serve::{http::parse_query, query},
    thp2::Store,
};

#[test]
fn preparing_history_is_retryable_and_available_periods_stay_readable() -> Result<()> {
    let dir = fixture(&[])?;
    let ready_hour = query::now_ms().div_euclid(query::HOUR) - 3;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE hours SET hour=?1", [ready_hour])?;
    std::fs::write(
        dir.path().join("live/handoff_ms"),
        (ready_hour * query::HOUR).to_string(),
    )?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = parse_query(&format!(
        "since_ms={}&until_ms={}",
        (ready_hour - 1) * query::HOUR,
        (ready_hour + 1) * query::HOUR
    ));
    let e = query::token_operations(&mut s, MINT, &p)
        .unwrap_err()
        .downcast::<query::ApiError>()?;
    assert_eq!((e.status, e.code), (503, "history_preparing"));
    assert_eq!(e.detail["retryAfterSeconds"], 30);
    assert!(
        e.detail["message"]
            .as_str()
            .unwrap()
            .contains("still being prepared")
    );
    assert_eq!(e.detail["coverage"]["beforeRetention"], false);
    p.insert("allow_partial".into(), "true".into());
    assert_eq!(query::token_operations(&mut s, MINT, &p)?["partial"], true);
    p.remove("allow_partial");
    p.insert("since_ms".into(), (ready_hour * query::HOUR).to_string());
    assert_eq!(query::token_operations(&mut s, MINT, &p)?["partial"], false);
    assert_eq!(
        query::token_totals(&mut s, MINT, &Default::default())
            .unwrap_err()
            .downcast::<query::ApiError>()?
            .code,
        "history_preparing"
    );
    p.insert("allow_partial".into(), "true".into());
    assert_eq!(query::token_totals(&mut s, MINT, &p)?["partial"], true);
    Ok(())
}

#[test]
fn empty_collection_explains_default_queries_and_expired_history_is_not_preparing() -> Result<()> {
    let dir = fixture(&[])?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("DELETE FROM hours", [])?;
    std::fs::write(
        dir.path().join("live/handoff_ms"),
        query::now_ms().to_string(),
    )?;
    let mut s = Store::snapshot(dir.path())?;
    for e in [
        query::token_operations(&mut s, MINT, &Default::default()).unwrap_err(),
        query::token_totals(&mut s, MINT, &Default::default()).unwrap_err(),
    ] {
        let e = e.downcast::<query::ApiError>()?;
        assert_eq!((e.status, e.code), (503, "history_preparing"));
    }
    let horizon = token_history::ingestion::retention_start(dir.path(), query::now_ms());
    let p = parse_query(&format!(
        "since_ms={}&until_ms={}",
        horizon - query::HOUR,
        horizon
    ));
    let e = query::token_operations(&mut s, MINT, &p)
        .unwrap_err()
        .downcast::<query::ApiError>()?;
    assert_eq!((e.status, e.code), (409, "partial_coverage"));
    assert_eq!(e.detail["coverage"]["beforeRetention"], true);
    Ok(())
}

#[test]
fn operation_scopes_filter_traders_sides_and_bind_pagination() -> Result<()> {
    let other_wallet = bs58::encode([8u8; 32]).into_string();
    let mut mixed = row(2, false);
    let mut other_buy = row(4, true);
    other_buy["breakdown"][0]["trader"] = other_wallet.clone().into();
    mixed["breakdown"]
        .as_array_mut()
        .unwrap()
        .push(other_buy["breakdown"][0].clone());
    let mut other_mint = row(3, true);
    other_mint["mint"] = bs58::encode([9u8; 32]).into_string().into();
    let dir = fixture(&[other_buy, other_mint, mixed, row(1, true)])?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = params();
    p.insert("limit".into(), "1".into());

    let first = query::wallet_buys(&mut s, WALLET, &p)?;
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    for error in [
        query::wallet_operations(&mut s, WALLET, &p).unwrap_err(),
        query::wallet_buys(&mut s, &other_wallet, &p).unwrap_err(),
        query::token_operations(&mut s, MINT, &p).unwrap_err(),
    ] {
        assert_eq!(
            error.downcast::<query::ApiError>().unwrap().code,
            "invalid_cursor"
        );
    }
    p.remove("cursor");

    let mut wallet_items = Vec::new();
    loop {
        let page = query::wallet_operations(&mut s, WALLET, &p)?;
        assert_eq!(
            page["window"],
            json!({"sinceMs":START,"untilMs":START+query::HOUR})
        );
        wallet_items.extend(page["items"].as_array().unwrap().iter().cloned());
        assert!(wallet_items.len() <= 3);
        let Some(cursor) = page["nextCursor"].as_str() else {
            break;
        };
        p.insert("cursor".into(), cursor.into());
    }
    assert_eq!(
        wallet_items
            .iter()
            .map(|x| (
                x["provenance"]["providerLine"].as_u64().unwrap(),
                x["side"].as_str().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![(1, "buy"), (2, "sell"), (3, "buy")]
    );
    assert!(wallet_items.iter().all(|x| x["trader"] == WALLET));

    p.remove("cursor");
    p.insert("limit".into(), "10".into());
    let buys = query::wallet_buys(&mut s, WALLET, &p)?;
    assert_eq!(buys["items"], json!([wallet_items[0], wallet_items[2]]));
    let token = query::token_operations(&mut s, MINT, &p)?;
    assert_eq!(token["items"].as_array().unwrap().len(), 4);
    assert!(
        token["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|x| x["mint"] == MINT)
    );
    assert_eq!(token["items"][1]["side"], "sell");
    assert_eq!(token["items"][2]["trader"], other_wallet);

    p.insert("since_ms".into(), (START + 2000).to_string());
    p.insert("until_ms".into(), (START + 3000).to_string());
    assert_eq!(
        query::wallet_operations(&mut s, WALLET, &p)?["items"],
        json!([wallet_items[1]])
    );
    assert_eq!(query::wallet_buys(&mut s, WALLET, &p)?["items"], json!([]));
    Ok(())
}

#[test]
fn provider_order_pagination_wallets_and_nullable_signatures() -> Result<()> {
    let dir = fixture(&[row(3, true), row(1, true), row(2, false)])?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = params();
    let first = query::token_operations(&mut s, MINT, &p)?;
    assert_eq!(first["items"][0]["provenance"]["providerLine"], 1);
    assert_eq!(first["items"][1]["provenance"]["providerLine"], 2);
    assert!(first["items"][0]["signature"].is_string());
    assert_eq!(first["items"][0]["prices"]["price"]["value"], "0.000123000");
    assert_eq!(
        first["items"][0]["finality"]["independentlyVerified"],
        false
    );
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    let last = query::token_operations(&mut s, MINT, &p)?;
    assert_eq!(last["items"].as_array().unwrap().len(), 1);
    assert_eq!(last["items"][0]["provenance"]["providerLine"], 3);
    assert!(last["nextCursor"].is_null());
    let buys = query::wallet_buys(&mut s, WALLET, &params())?;
    assert_eq!(buys["items"].as_array().unwrap().len(), 2);
    assert_eq!(buys["items"][1]["provenance"]["providerLine"], 3);
    drop(s);
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE hours SET sig_bytes=0", [])?;
    drop(db);
    std::fs::remove_file(dir.path().join("hours/2027-01-15-08/sigs.bin"))?;
    let mut s = Store::snapshot(dir.path())?;
    let without = query::token_operations(&mut s, MINT, &params())?;
    assert!(without["items"][0]["signature"].is_null());
    assert_eq!(first["items"][0]["id"], without["items"][0]["id"]);
    assert_eq!(
        query::token_operations(&mut s, MINT, &p)?["items"],
        Value::Array(
            last["items"]
                .as_array()
                .unwrap()
                .iter()
                .cloned()
                .map(|mut x| {
                    x["signature"] = Value::Null;
                    x
                })
                .collect::<Vec<_>>()
        )
    );
    Ok(())
}

#[test]
fn candles_exact_volume_totals_gaps_and_retention() -> Result<()> {
    let mut create = row(0, true);
    create["action"] = "create".into();
    create["breakdown"] = json!([]);
    let dir = fixture(&[create, row(1, true), row(2, false), row(3, true)])?;
    let mut s = Store::snapshot(dir.path())?;
    let p = parse_query(&format!(
        "since={}&until={}",
        START / 1000,
        (START + 3_600_000) / 1000
    ));
    let volume = query::volume_search(&s, &p)?;
    assert_eq!(volume["items"][0]["volume"], "3.75");
    assert_eq!(volume["items"][0]["buys"], 2);
    assert_eq!(volume["items"][0]["sells"], 1);
    let total = query::token_totals(&mut s, MINT, &Default::default())?;
    assert_eq!(total["cumulativeRaw"], "3750000000");
    assert_eq!(total["sinceCreation"]["complete"], true);
    assert_eq!(
        query::coverage(&s, START - 1, START + 60_000)?["complete"],
        false
    );
    assert_eq!(
        query::coverage(&s, START, START + 3_600_001)?["unsealed"],
        true
    );
    drop(s);
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute(
        "INSERT INTO gaps VALUES(?1,?2,'disconnect')",
        [START + 500, START + 1500],
    )?;
    drop(db);
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        query::token_operations(&mut s, MINT, &params())
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .status,
        409
    );
    assert_eq!(
        query::token_totals(&mut s, MINT, &Default::default())?["sinceCreation"]["complete"],
        false
    );
    let mut partial = params();
    partial.insert("allow_partial".into(), "true".into());
    assert_eq!(
        query::token_operations(&mut s, MINT, &partial)?["partial"],
        true
    );
    Ok(())
}

#[test]
fn repairs_expire_cursors_and_reader_observes_new_index() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, true), row(3, true)])?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = params();
    p.insert(
        "cursor".into(),
        query::token_operations(&mut s, MINT, &p)?["nextCursor"]
            .as_str()
            .unwrap()
            .into(),
    );
    drop(s);
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    db.execute("UPDATE hours SET receipt='repaired from archive'", [])?;
    drop(db);
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        query::token_operations(&mut s, MINT, &p)
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .code,
        "cursor_expired"
    );
    Ok(())
}

#[test]
fn read_only_queries_create_no_storage_and_future_formats_are_refused() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    fn files(path: &std::path::Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let mut v = Vec::new();
        for e in std::fs::read_dir(path).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                v.extend(files(&p));
            } else {
                v.push((p.clone(), std::fs::read(p).unwrap()));
            }
        }
        v.sort();
        v
    }
    let before = files(dir.path());
    for _ in 0..5 {
        let mut s = Store::snapshot(dir.path())?;
        query::token_operations(&mut s, MINT, &params())?;
        query::token_totals(&mut s, MINT, &Default::default())?;
        query::wallet_buys(&mut s, WALLET, &params())?;
    }
    assert_eq!(files(dir.path()), before);
    std::fs::write(dir.path().join("report.json"), r#"{"format":"THP3"}"#)?;
    assert!(Store::snapshot(dir.path()).is_err());
    std::fs::write(dir.path().join("report.json"), r#"{"format":"THP2"}"#)?;
    // A future index version, and version 0 (not upgraded by the collector yet).
    for version in [token_history::thp2::INDEX_VERSION + 1, 0] {
        rusqlite::Connection::open(dir.path().join("index.sqlite"))?.pragma_update(
            None,
            "user_version",
            version,
        )?;
        assert!(Store::snapshot(dir.path()).is_err());
    }
    Ok(())
}

#[test]
fn volume_search_skips_tokens_that_only_traded_in_other_hours_of_the_day() -> Result<()> {
    let dir = fixture(&[row(1, true), row(2, false)])?;
    let s = Store::snapshot(dir.path())?;
    let window = |from: i64| {
        parse_query(&format!(
            "since={}&until={}&allow_partial=true",
            from / 1000,
            (from + 3_600_000) / 1000
        ))
    };
    let later = query::volume_search(&s, &window(START + 2 * 3_600_000))?;
    assert_eq!(later["items"], json!([]));
    let same = query::volume_search(&s, &window(START))?;
    assert_eq!(same["items"][0]["mint"], MINT);
    assert_eq!(same["items"][0]["buys"], 1);
    assert_eq!(same["items"][0]["sells"], 1);
    Ok(())
}

#[test]
fn volume_search_never_decodes_curves_of_tokens_inactive_around_the_window() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    // A token whose only rows are in the fixture hour but whose curves blob is corrupt: any
    // decode fails, so the query only succeeds if the hour pre-filter skips it.
    let mut blocks = Vec::new();
    for x in [(HOUR % 24) as u128, 0, 0, 1] {
        token_history::packed2::uint(&mut blocks, x);
    }
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    token_history::thp2::put_token_row(
        &db,
        token_history::thp2::TokenLayout::of(&db)?,
        (999, HOUR / 24, HOUR % 24),
        &blocks,
        &[0xff; 16],
    )?;
    drop(db);
    let s = Store::snapshot(dir.path())?;
    let window = |from: i64| {
        parse_query(&format!(
            "since={}&until={}&allow_partial=true",
            from / 1000,
            (from + 3_600_000) / 1000
        ))
    };
    let later = query::volume_search(&s, &window(START + 2 * 3_600_000))?;
    assert_eq!(later["items"], json!([]));
    assert!(query::volume_search(&s, &window(START)).is_err());
    Ok(())
}

#[test]
fn volume_search_finds_a_handoff_trade_stored_in_the_next_hour() -> Result<()> {
    // Traded at 07:59:30 but stored in the 08:00 hour file, as the live handoff does.
    let mut early = row(1, true);
    early["timestamp"] = json!(START - 30_000);
    let dir = fixture(&[early])?;
    let s = Store::snapshot(dir.path())?;
    let r = query::volume_search(
        &s,
        &parse_query(&format!(
            "since={}&until={}&allow_partial=true",
            (START - 3_600_000) / 1000,
            START / 1000
        )),
    )?;
    assert_eq!(r["items"][0]["mint"], MINT);
    assert_eq!(r["items"][0]["buys"], 1);
    Ok(())
}

#[test]
fn volume_cursor_preserves_mint_ties_and_usd_is_explicitly_unavailable() -> Result<()> {
    let mut other = row(2, true);
    other["mint"] = bs58::encode([9u8; 32]).into_string().into();
    let dir = fixture(&[row(1, true), other])?;
    let s = Store::snapshot(dir.path())?;
    let mut p = parse_query(&format!(
        "since={}&until={}&limit=1",
        START / 1000,
        START / 1000 + 3600
    ));
    let first = query::volume_search(&s, &p)?;
    p.insert(
        "cursor".into(),
        first["nextCursor"].as_str().unwrap().into(),
    );
    let second = query::volume_search(&s, &p)?;
    assert!(first["items"][0]["mint"].as_str() < second["items"][0]["mint"].as_str());
    assert_eq!(first["items"][0]["volume"], second["items"][0]["volume"]);
    assert!(second["nextCursor"].is_null());
    // The quote counted is named, as in `/totals`.
    assert_eq!(first["quoteMint"], QUOTE);
    assert_eq!(first["quoteDecimals"], 9);
    // A ranking needs one quote: `auto` (per token) is refused.
    let mut auto = p.clone();
    auto.insert("quote".into(), "auto".into());
    assert_eq!(
        query::volume_search(&s, &auto)
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .code,
        "invalid_quote"
    );
    p.insert("currency".into(), "USD".into());
    assert_eq!(
        query::volume_search(&s, &p)
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .code,
        "usd_volume_unavailable"
    );
    Ok(())
}

#[test]
fn malformed_cursor_and_skipped_amounts_do_not_claim_complete_history() -> Result<()> {
    use base64::Engine;
    let mut bad = row(2, true);
    bad["breakdown"][0]["tokenAmount"] = "invalid".into();
    let dir = fixture(&[row(1, true), bad])?;
    let mut s = Store::snapshot(dir.path())?;
    let mut p = params();
    assert_eq!(
        query::token_operations(&mut s, MINT, &p)
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .code,
        "partial_coverage"
    );
    p.insert("allow_partial".into(), "true".into());
    let response = query::token_operations(&mut s, MINT, &p)?;
    assert_eq!(response["coverage"]["normalizationSkipped"], 1);
    assert_eq!(response["items"].as_array().unwrap().len(), 1);
    p.insert(
        "cursor".into(),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(r#"{"v":2}"#),
    );
    assert_eq!(
        query::token_operations(&mut s, MINT, &p)
            .unwrap_err()
            .downcast::<query::ApiError>()
            .unwrap()
            .status,
        400
    );
    assert!(s.db.execute("DELETE FROM hours", []).is_err());
    Ok(())
}

/// A token quoted in another token (not SOL, not USDC): with `quote=auto` or
/// that quote, its totals count in it, at the quote's decimals
/// (`quoteDecimals` of its rows), complete since its creation. Without
/// `quote` they stay in SOL (no trade), its quote listed in `quotes`.
/// Before: a volume at 18 decimals never declared complete, no `quotes`.
#[test]
fn totals_of_a_token_quoted_in_another_token_use_its_quote_and_decimals() -> Result<()> {
    const OTHER: &str = "3NZ9JMVBmGAqocybic2c7LQCJScmgsAZ6vQqTDzcqmJh";
    let quoted = |mut r: Value| {
        r["quoteMint"] = OTHER.into();
        r["quoteDecimals"] = 8.into();
        r
    };
    let mut create = quoted(row(0, true));
    create["action"] = "create".into();
    create["breakdown"] = json!([]);
    let dir = fixture(&[
        create,
        quoted(row(1, true)),
        quoted(row(2, false)),
        quoted(row(3, true)),
    ])?;
    let mut s = Store::snapshot(dir.path())?;
    let by_default = query::token_totals(&mut s, MINT, &Default::default())?;
    assert_eq!(
        (
            by_default["quoteMint"].as_str(),
            by_default["buys"].as_u64()
        ),
        (Some(QUOTE), Some(0))
    );
    assert_eq!(
        by_default["quotes"],
        json!([{"quoteMint": OTHER, "buys": 2, "sells": 1}])
    );
    let mut auto = query::Params::new();
    auto.insert("quote".into(), "auto".into());
    let auto = query::token_totals(&mut s, MINT, &auto)?;
    let mut p = query::Params::new();
    p.insert("quote".into(), OTHER.into());
    let asked = query::token_totals(&mut s, MINT, &p)?;
    for t in [&auto, &asked] {
        assert_eq!(t["quoteMint"], OTHER, "{t}");
        assert_eq!(t["quoteDecimals"], 8);
        assert_eq!(
            (t["buys"].as_u64(), t["sells"].as_u64()),
            (Some(2), Some(1))
        );
        // 3 × 1.25 at 8 decimals.
        assert_eq!(t["cumulativeRaw"], "375000000");
        assert_eq!(t["buyRaw"], "250000000");
        assert_eq!(t["sinceCreation"]["complete"], true);
        assert_eq!(
            t["quotes"],
            json!([{"quoteMint": OTHER, "buys": 2, "sells": 1}])
        );
        assert_eq!(t["metadata"]["quoteDecimals"], 8);
    }
    // SOL asked explicitly: no trade in it.
    p.insert("quote".into(), QUOTE.into());
    let sol = query::token_totals(&mut s, MINT, &p)?;
    assert_eq!(
        (sol["quoteMint"].as_str(), sol["buys"].as_u64()),
        (Some(QUOTE), Some(0))
    );
    assert_eq!(sol["quoteDecimals"], 9);
    Ok(())
}

/// A token with SOL trades keeps SOL by default, its other quotes listed.
#[test]
fn totals_default_to_sol_when_the_token_trades_in_sol() -> Result<()> {
    let mut usdc = row(2, true);
    usdc["quoteMint"] = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".into();
    usdc["quoteDecimals"] = 6.into();
    let mut usdc2 = usdc.clone();
    usdc2["_archiveLine"] = 3.into();
    let dir = fixture(&[row(1, true), usdc, usdc2])?;
    let mut s = Store::snapshot(dir.path())?;
    let t = query::token_totals(&mut s, MINT, &Default::default())?;
    // `auto` too: the token has SOL trades, even if fewer than in USDC.
    let mut auto = query::Params::new();
    auto.insert("quote".into(), "auto".into());
    let a = query::token_totals(&mut s, MINT, &auto)?;
    assert_eq!(a["quoteMint"], QUOTE, "{a}");
    assert_eq!(a["cumulativeRaw"], t["cumulativeRaw"]);
    assert_eq!(t["quoteMint"], QUOTE);
    assert_eq!(t["quoteDecimals"], 9);
    assert_eq!(t["cumulativeRaw"], "1250000000");
    assert_eq!(
        t["quotes"],
        json!([
            {"quoteMint": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "buys": 2, "sells": 0},
            {"quoteMint": QUOTE, "buys": 1, "sells": 0}
        ])
    );
    Ok(())
}

#[test]
fn unattributed_initial_buy_never_establishes_a_complete_lifetime() -> Result<()> {
    let mut c = row(0, true);
    c["action"] = "create".into();
    c["initialBuy"] = json!(1);
    c["breakdown"] = json!([]);
    let dir = fixture(&[c, row(1, true)])?;
    let mut s = Store::snapshot(dir.path())?;
    assert_eq!(
        query::token_totals(&mut s, MINT, &Default::default())?["sinceCreation"]["complete"],
        false
    );
    Ok(())
}

#[test]
fn token_rows_written_ahead_of_their_hour_stay_invisible_until_published() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let db = rusqlite::Connection::open(dir.path().join("index.sqlite"))?;
    let mint = Store::snapshot(dir.path())?.id(MINT)?.unwrap();
    // The next hour's row, written before its `hours` row; its curves are
    // corrupt, so any reader that uses it fails.
    let mut blocks = Vec::new();
    for x in [((HOUR + 1) % 24) as u128, 0, 0, 1] {
        token_history::packed2::uint(&mut blocks, x);
    }
    token_history::thp2::put_token_row(
        &db,
        token_history::thp2::TokenLayout::of(&db)?,
        (mint, HOUR / 24, (HOUR + 1) % 24),
        &blocks,
        &[0xff; 16],
    )?;
    let two_hours = parse_query(&format!(
        "since_ms={START}&until_ms={}&allow_partial=true",
        START + 2 * 3_600_000
    ));
    let volume = parse_query(&format!(
        "since={}&until={}&allow_partial=true",
        START / 1000,
        (START + 2 * 3_600_000) / 1000
    ));
    let mut s = Store::snapshot(dir.path())?;
    let page = query::token_operations(&mut s, MINT, &two_hours)?;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    query::volume_search(&s, &volume)?;
    query::token_totals(&mut s, MINT, &Default::default())?;
    drop(s);
    // Published: now read (and its corrupt curves surface).
    db.execute(
        token_history::thp2::HOURS_INSERT,
        rusqlite::params![
            HOUR + 1,
            "2027-01-15-09",
            0,
            0,
            0,
            0,
            "r",
            None::<i64>,
            None::<i64>,
            None::<i64>,
            None::<Vec<u8>>
        ],
    )?;
    let s = Store::snapshot(dir.path())?;
    assert!(query::volume_search(&s, &volume).is_err());
    Ok(())
}

/// Real provider rows (`history2` archive sample) as stored: the archive
/// projection drops `name`, `symbol`, `uri` (`pumpapi::OMIT_V2`).
fn archive_row(line: u64) -> Value {
    let text = include_str!("../src/bin/history2/testdata/archive-2026-11-06-22.jsonl");
    let mut row = text
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|l| l["line"] == line)
        .unwrap()["row"]
        .take();
    for k in token_history::pumpapi::OMIT_V2 {
        row.as_object_mut().unwrap().remove(*k);
    }
    row["_archiveLine"] = line.into();
    row["timestamp"] = (START + line as i64).into();
    row
}

#[test]
fn metadata_is_the_latest_row_of_the_last_block_and_info_reads_two_blocks() -> Result<()> {
    // `create` of a token, then a real buy of another token rewritten as a
    // later trade of it, with changed values; an unrelated token after.
    let create = archive_row(4383);
    let mint = create["mint"].as_str().unwrap().to_owned();
    let mut trade = archive_row(5);
    let mut other = trade.clone();
    trade["mint"] = mint.clone().into();
    trade["_archiveLine"] = 5000.into();
    trade["timestamp"] = (START + 5000).into();
    trade["supply"] = json!(1999999999.5);
    trade["mintAuthority"] = WALLET.into();
    trade["name"] = "Renamed".into();
    other["_archiveLine"] = 6000.into();
    let dir = fixture(&[create.clone(), trade.clone(), other])?;
    let mut s = Store::snapshot(dir.path())?;
    let t = query::token_totals(&mut s, &mint, &Default::default())?;
    let m = &t["metadata"];
    assert_ne!(create["supply"], trade["supply"]);
    assert_eq!(m["supply"], 1999999999.5);
    assert_eq!(m["mintAuthority"], WALLET);
    assert_eq!(m["name"], "Renamed");
    assert_eq!(m["symbol"], Value::Null);
    assert_eq!(m["uri"], Value::Null);
    assert_eq!(m["decimals"], 6);
    assert_eq!(m["tokenProgram"], trade["tokenProgram"]);
    assert_eq!(m["freezeAuthority"], Value::Null);
    assert_eq!(m["quoteMint"], trade["quoteMint"]);
    assert_eq!(m["quoteName"], Value::Null);
    assert_eq!(m["asOfMs"], START + 5000);
    assert_eq!(m["slot"], trade["block"]);
    assert_eq!(m["signature"], trade["signature"]);
    assert_eq!(m["source"], "sealed");
    assert_eq!(t["creation"]["timeMs"], START + 4383);

    let before = s.blocks_read;
    let info = query::token_info(&mut s, &mint)?;
    assert!(s.blocks_read - before <= 2);
    assert_eq!(info["metadata"], t["metadata"]);
    assert_eq!(info["createdMs"], START + 4383);
    assert_eq!(info["creation"], t["creation"]);
    assert_eq!(info["known"], true);

    // The creation row alone: its own values (quote metadata included).
    let dir = fixture(&[archive_row(1549)])?;
    let mut s = Store::snapshot(dir.path())?;
    let only = archive_row(1549);
    let info = query::token_info(&mut s, only["mint"].as_str().unwrap())?;
    assert_eq!(info["metadata"]["supply"], only["supply"]);
    assert_eq!(info["metadata"]["quoteName"], "Pump");
    assert_eq!(info["metadata"]["quoteName"], only["quoteName"]);
    assert_eq!(info["metadata"]["quoteSymbol"], only["quoteSymbol"]);
    assert_eq!(info["metadata"]["quoteUri"], only["quoteUri"]);
    // Unknown token: nothing read, nulls.
    let before = s.blocks_read;
    let none = query::token_info(&mut s, MINT)?;
    assert_eq!(s.blocks_read, before);
    assert_eq!(
        none,
        json!({"mint":MINT,"known":false,"createdMs":null,"creation":null,"metadata":null})
    );
    assert_eq!(
        query::token_totals(&mut s, MINT, &Default::default())?["metadata"],
        Value::Null
    );
    Ok(())
}

/// Adds token `mint` (a new address) to the store `dir` with a row of
/// `(day, hod)`: block entries in hours `hods` of the day, the curves of
/// `rows` (`None`: an undecodable blob), its hour published.
fn add_token(
    dir: &std::path::Path,
    mint: &str,
    (day, hod): (i64, i64),
    hods: &[i64],
    rows: Option<&[Value]>,
) -> Result<()> {
    use std::io::Write;
    let addrs = dir.join("addrs.bin");
    let id = (std::fs::metadata(&addrs)?.len() / 32) as u32;
    let key = token_history::history::address_key(mint);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&addrs)?
        .write_all(&key)?;
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    db.execute("INSERT INTO keys VALUES(?1,?2)", rusqlite::params![key, id])?;
    let mut blocks = Vec::new();
    for &h in hods {
        for x in [h as u128, 0, 0, 1] {
            token_history::packed2::uint(&mut blocks, x);
        }
    }
    let curves = match rows {
        Some(rows) => {
            let mut c = token_history::history::Curves::default();
            for r in rows {
                c.add_row(r);
            }
            c.encode()?
        }
        None => vec![0xff; 16],
    };
    token_history::thp2::put_token_row(
        &db,
        token_history::thp2::TokenLayout::of(&db)?,
        (id, day, hod),
        &blocks,
        &curves,
    )?;
    for h in if hod >= 0 { vec![hod] } else { hods.to_vec() } {
        let hour = day * 24 + h;
        db.execute(
            "INSERT OR IGNORE INTO hours(hour,name,rows,blocks,data_bytes,sig_bytes,receipt) VALUES(?1,?2,0,0,0,0,'fixture')",
            rusqlite::params![hour, token_history::thp2::hour_name(hour * 3_600_000)],
        )?;
    }
    Ok(())
}

/// A trade of `mint` at `ms`.
fn trade(mint: &str, ms: i64) -> Value {
    let mut r = row(1, true);
    r["mint"] = mint.into();
    r["poolId"] = mint.into();
    r["timestamp"] = ms.into();
    r
}

fn volume_mints(s: &Store, since_h: i64, until_h: i64) -> Result<Vec<String>> {
    let v = query::volume_search(
        s,
        &parse_query(&format!(
            "since={}&until={}&allow_partial=true&limit=1000",
            since_h * 3600,
            until_h * 3600
        )),
    )?;
    let mut m: Vec<String> = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["mint"].as_str().unwrap().to_owned())
        .collect();
    m.sort();
    Ok(m)
}

/// The rows read for a window shorter than a day are those of its hours and
/// of the hour on each side, within its days, plus whole-day rows (`hod =
/// -1`); a row of another hour is never decoded (an undecodable one would
/// fail the search), across a day boundary too.
#[test]
fn volume_search_reads_the_hours_around_the_window_and_whole_days_only() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let d = HOUR / 24 + 1;
    let h0 = d * 24; // 00:00 of day `d`
    let name = |n: u8| bs58::encode([n; 32]).into_string();
    let (a, b, c, e, f, g) = (name(11), name(12), name(13), name(14), name(15), name(16));
    let ms = |h: i64, min: i64| h * 3_600_000 + min * 60_000;
    // `a` at 00:10 of day `d`; `b` at 23:30 of the day before.
    add_token(dir.path(), &a, (d, 0), &[0], Some(&[trade(&a, ms(h0, 10))]))?;
    add_token(
        dir.path(),
        &b,
        (d - 1, 23),
        &[23],
        Some(&[trade(&b, ms(h0 - 1, 30))]),
    )?;
    // `c` at 02:00 of day `d`, undecodable: two hours after the window.
    add_token(dir.path(), &c, (d, 2), &[2], None)?;
    // `e` traded at 00:59 but stored in the 01:00 hour (the margin hour).
    add_token(dir.path(), &e, (d, 1), &[1], Some(&[trade(&e, ms(h0, 59))]))?;
    // Whole days: `f` active at 00:00 (00:20), `g` at 05:00 only, undecodable.
    add_token(
        dir.path(),
        &f,
        (d, -1),
        &[0],
        Some(&[trade(&f, ms(h0, 20))]),
    )?;
    add_token(dir.path(), &g, (d, -1), &[5], None)?;
    let s = Store::snapshot(dir.path())?;
    let mut want = vec![a.clone(), e.clone(), f.clone()];
    want.sort();
    assert_eq!(volume_mints(&s, h0, h0 + 1)?, want);
    // The last hour of the day before: `b` only (`a`..`g` are in day `d`).
    assert_eq!(volume_mints(&s, h0 - 1, h0)?, vec![b.clone()]);
    // Not aligned (00:00 to 00:59): the same hours. The hour that ends at
    // 02:00 reads 02:00 (`c`) as its margin: decoded.
    assert!(volume_search_err(&s, h0, h0 + 1, 60).is_ok());
    assert!(volume_search_err(&s, h0 + 1, h0 + 2, 0).is_err());
    // `g`'s hour: its whole-day row is decoded.
    assert!(volume_search_err(&s, h0 + 5, h0 + 6, 0).is_err());
    Ok(())
}

/// A whole-day row (`hod` -1) is never covered by an hour's summary: with a
/// summary of 23:00 of the day before (the margin hour of a window at 00:00),
/// the day's tokens are still found.
#[test]
fn volume_search_reads_whole_day_rows_next_to_a_summarized_hour() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let d = HOUR / 24 + 1;
    let h0 = d * 24;
    let name = |n: u8| bs58::encode([n; 32]).into_string();
    let (b, f) = (name(31), name(32));
    let ms = |h: i64, min: i64| h * 3_600_000 + min * 60_000;
    add_token(
        dir.path(),
        &b,
        (d - 1, 23),
        &[23],
        Some(&[trade(&b, ms(h0 - 1, 30))]),
    )?;
    add_token(
        dir.path(),
        &f,
        (d, -1),
        &[0],
        Some(&[trade(&f, ms(h0, 20))]),
    )?;
    let s = Store::snapshot(dir.path())?;
    let name23 = token_history::thp2::hour_row(&s.db, h0 - 1)?.unwrap().name;
    let sm = token_history::derived_summary::of_index(&s, h0 - 1, Default::default())?.unwrap();
    token_history::derived_summary::write(dir.path(), &name23, &sm)?;
    let s = Store::snapshot(dir.path())?;
    assert!(token_history::derived_summary::current(dir.path(), &s.db, h0 - 1).is_some());
    assert_eq!(volume_mints(&s, h0, h0 + 1)?, vec![f.clone()]);
    assert_eq!(volume_mints(&s, h0 - 1, h0)?, vec![b.clone()]);
    Ok(())
}

/// The margin hour of the day before (23:00) is not read for a window of
/// day `d`, from its summary either: its skipped operations do not mark the
/// window partial (a summary would otherwise turn a 200 into a 409).
#[test]
fn volume_search_ignores_the_summary_of_a_margin_hour_of_another_day() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let d = HOUR / 24 + 1;
    let h0 = d * 24;
    let m = bs58::encode([41u8; 32]).into_string();
    let mut bad = trade(&m, (h0 - 1) * 3_600_000 + 30 * 60_000);
    bad["breakdown"][0]["tokenAmount"] = "invalid".into();
    add_token(dir.path(), &m, (d - 1, 23), &[23], Some(&[bad]))?;
    // The window's own hour (00:00 of day `d`), with a trade.
    let n = bs58::encode([42u8; 32]).into_string();
    add_token(
        dir.path(),
        &n,
        (d, 0),
        &[0],
        Some(&[trade(&n, h0 * 3_600_000 + 60_000)]),
    )?;
    let s = Store::snapshot(dir.path())?;
    let query = parse_query(&format!("since={}&until={}", h0 * 3600, (h0 + 1) * 3600));
    // Without the summary: complete.
    let before = query::volume_search(&s, &query)?;
    assert_eq!(before["coverage"]["normalizationSkipped"], 0, "{before}");
    let name23 = token_history::thp2::hour_row(&s.db, h0 - 1)?.unwrap().name;
    let sm = token_history::derived_summary::of_index(&s, h0 - 1, Default::default())?.unwrap();
    token_history::derived_summary::write(dir.path(), &name23, &sm)?;
    let s = Store::snapshot(dir.path())?;
    assert!(token_history::derived_summary::current(dir.path(), &s.db, h0 - 1).is_some());
    let v = query::volume_search(&s, &query)?;
    assert_eq!(v["coverage"], before["coverage"], "{v}");
    assert_eq!(v["items"], before["items"], "{v}");
    Ok(())
}

/// `volume_search` of `[since_h, until_h)` hours, `until` moved back by
/// `early` seconds.
fn volume_search_err(s: &Store, since_h: i64, until_h: i64, early: i64) -> Result<Value> {
    query::volume_search(
        s,
        &parse_query(&format!(
            "since={}&until={}&allow_partial=true",
            since_h * 3600,
            until_h * 3600 - early
        )),
    )
}

/// A window of a day or more reads every row of its days: operations
/// skipped in an hour outside the window still mark it incomplete.
#[test]
fn a_day_window_counts_skipped_operations_of_every_row_of_its_days() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let d = HOUR / 24 + 1;
    let h0 = d * 24;
    let m = bs58::encode([21u8; 32]).into_string();
    let mut bad = trade(&m, h0 * 3_600_000 + 60_000);
    bad["breakdown"][0]["tokenAmount"] = "invalid".into();
    add_token(dir.path(), &m, (d, 0), &[0], Some(&[bad]))?;
    let s = Store::snapshot(dir.path())?;
    let v = volume_search_err(&s, h0 + 12, h0 + 36, 0)?;
    assert_eq!(v["coverage"]["normalizationSkipped"], 1);
    // Shorter than a day: rows of other hours are not read.
    let v = volume_search_err(&s, h0 + 12, h0 + 35, 0)?;
    assert_eq!(v["coverage"]["normalizationSkipped"], 0);
    Ok(())
}

/// Rows sent before 2026-10-29 18:15 UTC: the provider gave no
/// `quoteDecimals` for any quote (archives and live alike, checked on the
/// archive of 2026-10-18 15h: 0 of its 39 583 rows quoted outside SOL/USDC
/// have them). A token quoted in ZEC (`A7bdi…`, 8 decimals) reads its trades
/// at the decimals of the quote table (`ops::archived_quote_decimals`), like
/// rows carrying them; totals too. A quote not in the table stays rejected
/// (`normalizationSkipped`). Before: every trade rejected, the read refused
/// without `allow_partial`.
#[test]
fn rows_without_quote_decimals_read_at_the_quote_table_decimals() -> Result<()> {
    const ZEC: &str = "A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS";
    const UNKNOWN: &str = "Unknownquote11111111111111111111111111111111";
    let quoted = |mut r: Value, q: &str| {
        r["quoteMint"] = q.into();
        r
    };
    let mut create = quoted(row(0, true), ZEC);
    create["action"] = "create".into();
    create["initialBuy"] = 1000.5.into();
    create["txSigner"] = WALLET.into();
    let rows = [
        create,
        quoted(row(1, true), ZEC),
        quoted(row(2, false), ZEC),
    ];
    let dir = fixture(&rows)?;
    let mut s = Store::snapshot(dir.path())?;
    let p = params();
    let mut p = p.clone();
    p.insert("limit".into(), "10".into());
    let r = query::token_operations(&mut s, MINT, &p)?;
    let items = r["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "{r}");
    for it in items {
        assert_eq!(it["quote"]["mint"], ZEC);
        assert_eq!(it["quote"]["decimals"], 8);
        assert_eq!(it["quote"]["raw"], "125000000", "{it}");
    }
    assert_eq!(r["coverage"]["normalizationSkipped"], 0, "{r}");
    // The same rows carrying `quoteDecimals` read the same.
    let with: Vec<Value> = rows
        .iter()
        .cloned()
        .map(|mut r| {
            r["quoteDecimals"] = 8.into();
            r
        })
        .collect();
    let dir2 = fixture(&with)?;
    let mut s2 = Store::snapshot(dir2.path())?;
    assert_eq!(
        query::token_operations(&mut s2, MINT, &p)?["items"],
        r["items"]
    );
    let w = query::wallet_operations(&mut s, WALLET, &p)?;
    assert_eq!(w["items"].as_array().unwrap().len(), 3, "{w}");
    let mut t = query::Params::new();
    t.insert("quote".into(), "auto".into());
    let t = query::token_totals(&mut s, MINT, &t)?;
    assert_eq!(
        (&t["quoteMint"], &t["quoteDecimals"], &t["cumulativeRaw"]),
        (&json!(ZEC), &json!(8), &json!("375000000")),
        "{t}"
    );
    assert_eq!(t["sinceCreation"]["complete"], true, "{t}");
    assert_eq!(t["metadata"]["quoteDecimals"], 8, "{t}");
    // A quote missing from the table: rejected as before.
    let dir3 = fixture(&[quoted(row(1, true), UNKNOWN)])?;
    let mut s3 = Store::snapshot(dir3.path())?;
    let mut partial = p.clone();
    partial.insert("allow_partial".into(), "true".into());
    let u = query::token_operations(&mut s3, MINT, &partial)?;
    assert_eq!(u["items"].as_array().unwrap().len(), 0, "{u}");
    assert_eq!(u["coverage"]["normalizationSkipped"], 1);
    Ok(())
}

/// Open hours as a collector publishes them: `hours` indexed up to `until`.
struct FakeOpen {
    hours: std::collections::BTreeSet<i64>,
    until: Option<i64>,
}
impl token_history::serve::open::LiveCurves for FakeOpen {
    fn coverage(
        &self,
        _: &std::collections::HashMap<i64, String>,
    ) -> token_history::serve::open::LiveCoverage {
        token_history::serve::open::LiveCoverage {
            hours: self.hours.clone(),
            until: self.until,
        }
    }
    fn each_curves(
        &self,
        _: &std::collections::BTreeSet<i64>,
        _: &mut dyn FnMut(&str, &token_history::history::Curves) -> Result<()>,
    ) -> Result<()> {
        Ok(())
    }
    fn summary(
        &self,
        _: &std::collections::BTreeSet<i64>,
        _: &str,
    ) -> token_history::serve::open::Summary {
        token_history::serve::open::Summary {
            curves: Vec::new(),
            created: None,
        }
    }
}

/// Router trades: the operation names the wallet whose tokens moved
/// (`recipient` for a buy, `source` for a sell) next to the unchanged
/// `trader`; the transfers carry the hop with `derivedFrom: "routerHop"`
/// (a hop the provider also sent as a transfer, in an open hour's journal,
/// once). Rows without it have neither field.
#[test]
fn router_trades_name_the_owner_and_their_hops_are_transfers() -> Result<()> {
    use token_history::transfers::*;
    const SIGNER: &str = "44gphomgwHFbjcMLdP2T8RjaDp4RaAHvFnom9cUURs63";
    let mut buy = row(1, true);
    buy["breakdown"][0]["recipient"] = SIGNER.into();
    let mut sell = row(2, false);
    sell["breakdown"][0]["source"] = SIGNER.into();
    let plain = row(3, true);
    let dir = fixture(&[buy, sell, plain])?;
    let d = dir.path();
    let mut s = Store::snapshot(d)?;
    let window = format!("since_ms={}&until_ms={}", START, START + 2 * query::HOUR);
    let hour = format!("since_ms={}&until_ms={}", START, START + query::HOUR);
    let ops = query::token_operations(&mut s, MINT, &parse_query(&hour))?;
    let items = ops["items"].as_array().unwrap();
    assert_eq!(items.len(), 3, "{ops}");
    for i in items {
        assert_eq!(i["trader"], WALLET);
    }
    assert_eq!(items[0]["recipient"], SIGNER);
    assert!(items[0].get("source").is_none());
    assert_eq!(items[1]["source"], SIGNER);
    assert!(items[2].get("recipient").is_none() && items[2].get("source").is_none());

    let t = |slot: u64, kind: Option<&str>| TransferRow {
        slot,
        time_ms: START + query::HOUR + slot as i64,
        mint: MINT.into(),
        from: WALLET.into(),
        to: SIGNER.into(),
        amount: "1000.5".into(),
        signer: Some(SIGNER.into()),
        signature: Some(format!("s{slot}")),
        kind: kind.map(str::to_owned),
    };
    append_live_transfers(
        d,
        HOUR + 1,
        &[t(5, None), t(5, Some("routerHop")), t(6, Some("routerHop"))],
    )?;
    let open = token_history::serve::open::OpenHours::new();
    let slots = |v: &Value| -> Vec<(u64, Value)> {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| (i["slot"].as_u64().unwrap(), i["derivedFrom"].clone()))
            .collect()
    };
    // Default: no hop (the answer an existing caller had).
    let all = query::token_transfers(&mut s, &open, d, MINT, &parse_query(&window))?;
    assert_eq!(slots(&all), [(5, Value::Null)], "{all}");
    // A hop is not counted in `limit` when not asked.
    let one = query::token_transfers(
        &mut s,
        &open,
        d,
        MINT,
        &parse_query(&format!("{window}&limit=1")),
    )?;
    assert_eq!(
        (slots(&one).len(), &one["truncated"]),
        (1, &json!(false)),
        "{one}"
    );
    // Opt-in.
    let all = query::token_transfers(
        &mut s,
        &open,
        d,
        MINT,
        &parse_query(&format!("{window}&with_router_hops=true")),
    )?;
    assert_eq!(
        slots(&all),
        [(5, Value::Null), (6, json!("routerHop"))],
        "{all}"
    );
    let bad = query::token_transfers(
        &mut s,
        &open,
        d,
        MINT,
        &parse_query(&format!("{window}&with_router_hops=yes")),
    );
    assert!(bad.is_err());
    Ok(())
}

/// `GET /internal/v1/tokens/{mint}/transfers`: sealed hours from their
/// sidecars (a sealed hour without `transfers.t2` from its live journal),
/// open hours from theirs, in slot order; burns with their coverage;
/// `limit` stops the walk at an hour boundary; a damaged file skips its
/// hour (reported) instead of failing the window; parameters checked.
#[test]
fn token_transfers_merge_sealed_and_live_hours() -> Result<()> {
    use token_history::transfers::*;
    let dir = fixture(&[row(1, true)])?;
    let d = dir.path();
    let t = |slot: u64, ms: i64, amount: &str| TransferRow {
        slot,
        time_ms: ms,
        mint: MINT.into(),
        from: WALLET.into(),
        to: QUOTE.into(),
        amount: amount.into(),
        signer: None,
        signature: Some(format!("s{slot}")),
        kind: None,
    };
    write_transfers_file(
        &transfers_path(d, HOUR),
        vec![t(12, START + 2_000, "2"), t(10, START + 1_000, "1.5")],
        3,
    )?;
    // Ignored: the sealed hour has its file.
    append_live_transfers(d, HOUR, &[t(11, START + 1_500, "9")])?;
    let burn = BurnRow {
        slot: 11,
        block_time_ms: START + 1_500,
        tx_index: 3,
        mint: MINT.into(),
        owner: WALLET.into(),
        amount_raw: 250_000,
    };
    write_burns_file(&burns_path(d, HOUR), 10, 12, vec![burn], 3)?;
    // The next hour is open: its live journal.
    append_live_transfers(d, HOUR + 1, &[t(20, START + query::HOUR + 5, "3")])?;
    let open = FakeOpen {
        hours: [HOUR + 1].into(),
        until: Some(START + 2 * query::HOUR),
    };
    let mut s = Store::snapshot(d)?;
    let window = format!("since_ms={}&until_ms={}", START, START + 2 * query::HOUR);
    let all = query::token_transfers(&mut s, &open, d, MINT, &parse_query(&window))?;
    let kinds: Vec<(&str, u64)> = all["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| (i["kind"].as_str().unwrap(), i["slot"].as_u64().unwrap()))
        .collect();
    assert_eq!(
        kinds,
        [
            ("transfer", 10),
            ("burn", 11),
            ("transfer", 12),
            ("transfer", 20)
        ]
    );
    assert_eq!(all["decimals"], 6);
    assert_eq!(all["items"][0]["amountRaw"], "1500000");
    assert_eq!(all["items"][1]["amount"], "0.25");
    assert_eq!(all["truncated"], false);
    assert_eq!(all["complete"], true);
    // Burns: sealed hours only (an open hour has no finalized burns).
    assert_eq!(
        all["burnsCoverage"],
        json!({"coveredHours": 1, "totalHours": 1})
    );
    assert_eq!(
        all["transfersCoverage"],
        json!({"coveredHours": 2, "totalHours": 2})
    );

    // `limit`: the walk stops after the hour that passes it.
    let page = query::token_transfers(
        &mut s,
        &open,
        d,
        MINT,
        &parse_query(&format!("{window}&limit=2")),
    )?;
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert_eq!(page["truncated"], true);
    assert_eq!(page["burnsCoverage"]["totalHours"], 1);
    assert_eq!(
        page["transfersCoverage"],
        json!({"coveredHours": 1, "totalHours": 1})
    );

    // A sealed hour without `transfers.t2` yet: its live journal.
    std::fs::remove_file(transfers_path(d, HOUR))?;
    let live = query::token_transfers(&mut s, &open, d, MINT, &parse_query(&window))?;
    assert_eq!(live["items"][0]["amount"], "9");

    // A damaged burns file: the hour's burns are skipped, reported.
    let bp = burns_path(d, HOUR);
    let mut b = std::fs::read(&bp)?;
    let n = b.len();
    b[n - 22] ^= 0xFF;
    std::fs::write(&bp, b)?;
    let bad = query::token_transfers(&mut s, &open, d, MINT, &parse_query(&window))?;
    assert_eq!(bad["complete"], false);
    assert_eq!(
        bad["corruptHours"],
        json!([token_history::thp2::hour_name(START)])
    );
    assert_eq!(bad["items"].as_array().unwrap().len(), 2);

    // A mint the store does not know: no sealed sidecar read (the damaged
    // burns file is not seen), only open hours' journals.
    let unknown = bs58::encode([9u8; 32]).into_string();
    let u = query::token_transfers(&mut s, &open, d, &unknown, &parse_query(&window))?;
    assert_eq!(u["items"], json!([]));
    assert_eq!(u["corruptHours"], json!([]));
    assert_eq!(u["burnsCoverage"]["totalHours"], 1);
    assert_eq!(
        u["transfersCoverage"],
        json!({"coveredHours": 2, "totalHours": 2})
    );
    let mut ut = t(21, START + query::HOUR + 6, "4");
    ut.mint = unknown.clone();
    append_live_transfers(d, HOUR + 1, &[ut])?;
    let u = query::token_transfers(&mut s, &open, d, &unknown, &parse_query(&window))?;
    assert_eq!(u["items"].as_array().unwrap().len(), 1);
    assert_eq!(u["items"][0]["amount"], "4");

    // The sealed hour's transfers unknown (no file, no journal): not
    // covered, not complete.
    std::fs::remove_file(live_transfers_path(d, HOUR))?;
    std::fs::remove_file(&bp)?;
    let gap = query::token_transfers(&mut s, &open, d, MINT, &parse_query(&window))?;
    assert_eq!(
        gap["transfersCoverage"],
        json!({"coveredHours": 1, "totalHours": 2})
    );
    assert_eq!(gap["complete"], false);
    assert_eq!(gap["corruptHours"], json!([]));

    // `with_checks=true`: an unsealed hour that is not an indexed open hour
    // is not covered, nor an open hour indexed short of the window's end.
    // Without it, the response is as before (unsealed hours covered, no
    // `gaps`).
    let no_open = FakeOpen {
        hours: Default::default(),
        until: None,
    };
    let plain = &parse_query(&window);
    let w = &parse_query(&format!("{window}&with_checks=true"));
    write_transfers_file(
        &transfers_path(d, HOUR),
        vec![t(10, START + 1_000, "1.5")],
        3,
    )?;
    let r = query::token_transfers(&mut s, &no_open, d, MINT, plain)?;
    assert_eq!(r["transfersCoverage"]["coveredHours"], 2);
    assert_eq!(r["complete"], true);
    assert!(r.get("gaps").is_none());
    let r = query::token_transfers(&mut s, &no_open, d, MINT, w)?;
    assert_eq!(r["transfersCoverage"]["coveredHours"], 1);
    assert_eq!(r["complete"], false);
    let short = FakeOpen {
        hours: [HOUR + 1].into(),
        until: Some(START + query::HOUR + 10),
    };
    let r = query::token_transfers(&mut s, &short, d, &unknown, w)?;
    assert_eq!(r["transfersCoverage"]["coveredHours"], 2);
    assert_eq!(r["complete"], false);
    // A collection gap in the window: not complete.
    let r = query::token_transfers(&mut s, &open, d, &unknown, w)?;
    assert_eq!(r["complete"], true, "{r}");
    drop(s);
    let db = rusqlite::Connection::open(d.join("index.sqlite"))?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS gaps(from_ms INTEGER, to_ms INTEGER, reason TEXT)",
    )?;
    db.execute(
        "INSERT INTO gaps VALUES (?1, ?2, 'reconnect')",
        [START + query::HOUR + 1_000, START + query::HOUR + 2_000],
    )?;
    let mut s2 = Store::snapshot(d)?;
    let r = query::token_transfers(&mut s2, &open, d, &unknown, w)?;
    assert_eq!(r["complete"], false);
    assert_eq!(r["gaps"].as_array().map(Vec::len), Some(1));
    let r = query::token_transfers(&mut s2, &open, d, &unknown, plain)?;
    assert_eq!(r["complete"], true);
    assert!(r.get("gaps").is_none());

    // Parameters.
    let code = |mint: &str, q: &str| {
        query::token_transfers(
            &mut Store::snapshot(d).unwrap(),
            &open,
            d,
            mint,
            &parse_query(q),
        )
        .unwrap_err()
        .downcast::<query::ApiError>()
        .map(|e| (e.status, e.code))
        .unwrap()
    };
    assert_eq!(code("not-a-mint", ""), (400, "invalid_parameter"));
    assert_eq!(code(MINT, "limit=0"), (400, "invalid_parameter"));
    assert_eq!(code(MINT, "limit=1001"), (400, "invalid_parameter"));
    assert_eq!(code(MINT, "since_ms=x"), (400, "invalid_parameter"));
    assert_eq!(
        code(MINT, "since_ms=10&until_ms=10"),
        (400, "invalid_window")
    );
    assert_eq!(
        code(MINT, &format!("since_ms=0&until_ms={}", 32 * 86_400_000i64)),
        (400, "invalid_window")
    );
    Ok(())
}

/// A create without `creatorFeeAddress` (Meteora launchpad): the signer is
/// its creator.
#[test]
fn a_create_without_a_fee_address_has_its_signer_as_creator() -> Result<()> {
    let mut create = archive_row(4383);
    let mint = create["mint"].as_str().unwrap().to_owned();
    let signer = create["txSigner"].as_str().unwrap().to_owned();
    let with_fee = {
        let dir = fixture(std::slice::from_ref(&create))?;
        let mut s = Store::snapshot(dir.path())?;
        query::token_info(&mut s, &mint)?["creation"].clone()
    };
    assert_eq!(with_fee["signer"], signer.as_str());
    if let Some(fee) = create["creatorFeeAddress"].as_str() {
        assert_eq!(with_fee["creator"], fee);
    }
    create.as_object_mut().unwrap().remove("creatorFeeAddress");
    let dir = fixture(&[create])?;
    let mut s = Store::snapshot(dir.path())?;
    let c = &query::token_info(&mut s, &mint)?["creation"];
    assert_eq!(c["creator"], signer.as_str());
    assert_eq!(c["signer"], signer.as_str());
    Ok(())
}

/// `with_checks=true` adds `coverage.checks` (per token on token routes,
/// market-wide on wallet routes); without it, nothing is read nor added.
#[test]
fn with_checks_adds_coverage_checks() -> Result<()> {
    let dir = fixture(&[row(1, true)])?;
    let mut s = Store::snapshot(dir.path())?;
    let p = params();
    let plain = query::token_operations(&mut s, MINT, &p)?;
    assert!(plain["coverage"].get("checks").is_none());
    let mut p2 = p.clone();
    p2.insert("with_checks".into(), "true".into());
    let v = query::token_operations(&mut s, MINT, &p2)?;
    let c = &v["coverage"]["checks"];
    assert_eq!(c["scope"], "token");
    // No `checks.t2` for the hour: not verified, and said why.
    assert_eq!(c["hoursWithoutChecks"], 1);
    assert_eq!(c["verified"], false);
    assert_eq!(c["reasons"], json!(["hoursWithoutChecks"]));
    assert_eq!(v["items"], plain["items"]);
    let w = query::wallet_operations(&mut s, WALLET, &p2)?;
    assert_eq!(w["coverage"]["checks"]["scope"], "market");
    Ok(())
}
