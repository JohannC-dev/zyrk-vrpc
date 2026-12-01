//! `read_hour`, hour after hour, returns exactly the operations of
//! `query::page`, page after page: same order, fields, rejected-operation
//! counts and errors, on sealed hours (through `wallets.t2`, its copy of an
//! active wallet or its postings, and through the scan of every block when the
//! file is missing or stale) and on open live hours.
mod support;
use anyhow::Result;
use funrun_proto::columns::{BatchSource, HistoryReader, HourBatch, ReadError, Scope, SideFilter};
use history_columns::{ColumnsReader, Live, ReadOptions};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use support::*;
use token_history::{
    serve::{
        open::OpenHours,
        ops::USDC_MINT,
        query::{self, now_ms},
    },
    thp2::Store,
    wallet_day_index as wallet_days,
};

/// Far from now, so coverage does not depend on the clock (unmanaged store).
const H0: i64 = 500_000;
const MIN: i64 = 60_000;

fn bot() -> String {
    address("bot", 0)
}
fn alice() -> String {
    address("wallet", 1)
}
fn bob() -> String {
    address("wallet", 2)
}
fn mint(i: u64) -> String {
    address("mint", i)
}

/// Rows of one hour: mints A (busy), B and C (clean), a bot trading
/// everywhere, rejected operations of several kinds.
fn hour_rows(hour: i64, lines: u64) -> Vec<Value> {
    let (bot, alice, bob) = (bot(), alice(), bob());
    let mut rows = Vec::new();
    for i in 0..lines {
        let ts = hour * H + i as i64 * MIN + 500;
        let m = match i % 6 {
            0 => mint(1),
            5 => mint(2),
            _ => mint(0),
        };
        let ops: Vec<(&str, &str, &str, &str)> = if m == mint(2) {
            vec![
                ("buy", &bob, "5", "0.000000001"),
                ("sell", &bot, "7.5", "0.2"),
            ]
        } else {
            match i % 5 {
                0 => vec![
                    ("buy", &bot, "1000.5", "1.25"),
                    ("sell", &alice, "20", "0.5"),
                ],
                1 => vec![("sell", &bot, "300", "0.125")],
                // Not exact at 6 decimals: rejected.
                2 => vec![("buy", &alice, "1.0000001", "0.1")],
                // Not a trade (a pool event): rejected neither for the token
                // nor for the wallet.
                3 => vec![("add", &bot, "1", "1")],
                _ => vec![("buy", &bob, "5", "0.000000001")],
            }
        };
        let mut r = trade(&m, ts, i, &ops);
        if i % 2 == 1 {
            // A router signs: the trader is not elided.
            r["txSigner"] = address("router", 0).into();
        }
        if i % 7 == 3 {
            r["priceSol"] = serde_json::from_str("1e-7").unwrap();
            r.as_object_mut().unwrap().remove("quotePriceUsd");
        }
        rows.push(r);
    }
    rows
}

/// Unusual rows stored in hour `hour`.
fn odd_rows(hour: i64) -> Vec<Value> {
    let (bot, alice) = (bot(), alice());
    let a = mint(0);
    let mut rows = Vec::new();
    // Unknown pool: every operation rejected.
    let mut r = trade(&a, hour * H + 2 * MIN, 900, &[("buy", &bot, "1", "0.1")]);
    r["pool"] = "raydium".into();
    rows.push(r);
    // No provider line.
    let mut r = trade(&a, hour * H + 4 * MIN, 902, &[("sell", &bot, "1", "0.1")]);
    r.as_object_mut().unwrap().remove("_archiveLine");
    rows.push(r);
    // A create whose initial buy is not broken down.
    rows.push(
        json!({"mint":a,"pool":"pump","action":"create","initialBuy":5,"timestamp":hour*H+5*MIN,
        "_archiveLine":903,"block":1,"quoteMint":token_history::serve::ops::SOL_MINT,"decimals":6}),
    );
    // Stored here, timestamped in the previous hour (handoff).
    rows.push(trade(
        &a,
        hour * H - 30_000,
        904,
        &[("buy", &bot, "2", "0.2")],
    ));
    // USDC quote without quoteDecimals, bonding curve, no poolId.
    let mut r = trade(
        &mint(1),
        hour * H + 6 * MIN,
        905,
        &[("buy", &alice, "3", "1.5")],
    );
    r["quoteMint"] = USDC_MINT.into();
    r["pool"] = "pump".into();
    r.as_object_mut().unwrap().remove("poolId");
    rows.push(r);
    // Unknown quote with its decimals; a signature kept verbatim in the row.
    let mut r = trade(
        &mint(1),
        hour * H + 7 * MIN,
        906,
        &[("sell", &alice, "3", "1.5")],
    );
    r["quoteMint"] = address("quote", 0).into();
    r["quoteDecimals"] = 9.into();
    r["signature"] = "not-base58-0OIl".into();
    rows.push(r);
    // Unknown quote without decimals: rejected.
    let mut r = trade(
        &mint(1),
        hour * H + 8 * MIN,
        907,
        &[("buy", &alice, "3", "1.5")],
    );
    r["quoteMint"] = address("quote", 1).into();
    rows.push(r);
    rows
}

fn sealed_hours() -> BTreeMap<i64, Vec<Value>> {
    let mut hours = BTreeMap::new();
    for h in H0..H0 + 3 {
        let mut rows = hour_rows(h, 45);
        if h == H0 + 1 {
            rows.extend(odd_rows(h));
        }
        hours.insert(h, rows);
    }
    hours
}

const OPEN: i64 = H0 + 3;
const RX: i64 = OPEN * H + 30 * MIN;

/// Open hour OPEN from its journal, in two frames, with unusual rows.
fn with_open_hour(dir: &std::path::Path) -> Result<Arc<OpenHours>> {
    let rows: Vec<Value> = hour_rows(OPEN, 30)
        .into_iter()
        .chain(
            odd_rows(OPEN)
                .into_iter()
                .filter(|r| r["timestamp"].as_i64().is_none_or(|t| t < RX)),
        )
        .enumerate()
        .map(|(i, r)| live(r, i as u64))
        .collect();
    let (a, b) = rows.split_at(20);
    append(dir, OPEN, a)?;
    append(dir, OPEN, b)?;
    set_rx(dir, RX)?;
    let open = Arc::new(OpenHours::new());
    open.tick(dir, now_ms())?;
    Ok(open)
}

fn scopes() -> Vec<Scope> {
    vec![
        Scope::Wallet(bot()),
        Scope::Wallet(alice()),
        Scope::Wallet(bob()),
        Scope::Wallet(address("wallet", 99)),
        Scope::Token(mint(0)),
        Scope::Token(mint(1)),
        Scope::Token(mint(2)),
        Scope::Token(address("mint", 99)),
    ]
}

fn windows() -> Vec<(i64, i64)> {
    vec![
        (H0 * H, RX),
        (H0 * H + 10 * MIN, (H0 + 2) * H + 5 * MIN),
        ((H0 + 1) * H, (H0 + 2) * H),
        // Around the handoff row of H0 + 1, stored in H0 + 1 and timestamped in H0.
        (H0 * H + 59 * MIN, (H0 + 1) * H + MIN),
        // Past what the journal holds.
        ((H0 + 2) * H, RX + 10 * MIN),
        // Open hour only.
        (OPEN * H, RX),
    ]
}

/// Compares every scope, side, window and partial mode; returns how many
/// comparisons had operations.
fn compare_all(
    dir: &std::path::Path,
    open: Option<&Arc<OpenHours>>,
    signatures: bool,
) -> Result<usize> {
    let live = match open {
        Some(o) => Live::Shared(o.clone()),
        None => Live::Off,
    };
    let reader = ColumnsReader::open(dir, live)?;
    let mut with_trades = 0;
    for scope in scopes() {
        for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
            for (since, until) in windows() {
                for partial in [false, true] {
                    let limit = if matches!(scope, Scope::Wallet(_)) {
                        7
                    } else {
                        1000
                    };
                    let expected = paged(
                        dir,
                        open.map(|o| &**o),
                        &scope,
                        side,
                        since,
                        until,
                        partial,
                        limit,
                        signatures,
                    );
                    let got = columns(
                        &reader,
                        request(&scope, side, since, until, partial, signatures),
                    );
                    assert_eq!(
                        got, expected,
                        "{scope:?} {side:?} [{since}, {until}) partial={partial}"
                    );
                    if matches!(&got, Outcome::Trades { trades, .. } if !trades.is_empty()) {
                        with_trades += 1;
                    }
                }
            }
        }
    }
    Ok(with_trades)
}

/// Options that read each hour on its own, as before window plans.
fn per_hour() -> ReadOptions {
    ReadOptions {
        window_plan: false,
        index_prefetch: false,
        wallet_days: false,
        read_ahead: None,
        derived_reads: true,
        compute_blocks: true,
        derived_ahead: false,
    }
}

/// Batches serialized (byte for byte; `HourBatch == HourBatch` is false on
/// a NaN), or the error.
fn exact(r: Result<Vec<HourBatch>, ReadError>) -> Result<Vec<String>, ReadError> {
    r.map(|bs| {
        bs.iter()
            .map(|b| serde_json::to_string(b).unwrap())
            .collect()
    })
}

/// Every read (scope, side, window, partial mode, market fields) of a reader
/// with the default options equals, batch for batch and error for error,
/// the one of a reader planning each hour alone. Returns the reads compared
/// that had batches.
fn same_as_per_hour(
    dir: &std::path::Path,
    open: Option<&Arc<OpenHours>>,
    signatures: bool,
) -> Result<usize> {
    let live = || match open {
        Some(o) => Live::Shared(o.clone()),
        None => Live::Off,
    };
    let planned = ColumnsReader::open(dir, live())?.with_options(ReadOptions::default());
    let alone = ColumnsReader::open(dir, live())?.with_options(per_hour());
    let mut with_batches = 0;
    for scope in scopes() {
        for side in [SideFilter::Any, SideFilter::Sell] {
            for (since, until) in windows() {
                for (partial, market) in [(false, false), (true, false), (true, true)] {
                    let mut r = request(&scope, side, since, until, partial, signatures);
                    r.with_market = market;
                    let got = exact(batches(&planned, r.clone()));
                    assert_eq!(
                        got,
                        exact(batches(&alone, r)),
                        "{scope:?} {side:?} [{since}, {until}) partial={partial} market={market}"
                    );
                    with_batches += got.is_ok_and(|b| !b.is_empty()) as usize;
                }
            }
        }
    }
    Ok(with_batches)
}

#[test]
fn sealed_hours_through_the_wallet_file_and_the_block_scan() -> Result<()> {
    for (block_rows, width) in [(7, 64), (1, 64), (64, 0)] {
        let built = build(&sealed_hours(), block_rows, width)?;
        let dir = built.dir.path();
        // The bot has a copy (active), alice and bob postings only.
        let s = Store::open(dir)?;
        let files = s.hour_files(H0)?.unwrap();
        let wf = token_history::wallet_file::current(&files, dir)?.unwrap();
        let (bot, alice) = (s.id(&bot())?.unwrap(), s.id(&alice())?.unwrap());
        assert!(wf.lookup(bot)?.unwrap().copy.is_some());
        assert!(wf.lookup(alice)?.unwrap().copy.is_none());
        drop(s);
        assert!(compare_all(dir, None, width == 64)? > 50);
        assert!(same_as_per_hour(dir, None, width == 64)? > 50);
        // No wallet file for one hour: wallets scan its blocks.
        let name = token_history::thp2::hour_name((H0 + 1) * H);
        std::fs::remove_file(dir.join("hours").join(name).join("wallets.t2"))?;
        assert!(compare_all(dir, None, width == 64)? > 50);
        assert!(same_as_per_hour(dir, None, width == 64)? > 50);
    }
    Ok(())
}

#[test]
fn open_live_hour_after_sealed_hours() -> Result<()> {
    let built = build(&sealed_hours(), 7, 64)?;
    let dir = built.dir.path();
    let open = with_open_hour(dir)?;
    assert!(compare_all(dir, Some(&open), true)? > 50);
    assert!(same_as_per_hour(dir, Some(&open), true)? > 50);
    let reader = ColumnsReader::open(dir, Live::Shared(open))?;
    let bs = batches(
        &reader,
        request(
            &Scope::Wallet(bob()),
            SideFilter::Any,
            H0 * H,
            RX,
            false,
            false,
        ),
    )
    .unwrap();
    let sources: Vec<_> = bs.iter().map(|b| (b.hour, b.source)).collect();
    assert_eq!(
        sources,
        [
            (H0, BatchSource::Sealed),
            (H0 + 1, BatchSource::Sealed),
            (H0 + 2, BatchSource::Sealed),
            (OPEN, BatchSource::Live),
        ]
    );
    assert!(bs.iter().all(|b| b.complete && b.skipped == 0));
    Ok(())
}

#[test]
fn gaps_and_rejected_operations_mark_their_hour_incomplete() -> Result<()> {
    let built = build(&sealed_hours(), 7, 64)?;
    let dir = built.dir.path();
    let open = with_open_hour(dir)?;
    gap(dir, (H0 + 2) * H + 10 * MIN, (H0 + 2) * H + 20 * MIN)?;
    assert!(compare_all(dir, Some(&open), false)? > 30);
    let reader = ColumnsReader::open(dir, Live::Shared(open.clone()))?;
    for scope in scopes() {
        let r = request(&scope, SideFilter::Any, H0 * H, RX, true, false);
        let s = Store::snapshot(dir)?;
        let live = open.coverage(&s.hours);
        for b in batches(&reader, r).unwrap() {
            let (a, z) = ((b.hour * H).max(H0 * H), ((b.hour + 1) * H).min(RX));
            let covered = query::coverage_live(&s, &live, a, z)?["complete"] == true;
            assert_eq!(
                b.complete,
                covered && b.skipped == 0,
                "{scope:?} hour {}",
                b.hour
            );
        }
    }
    // The clean mint is complete except in the hour of the gap.
    let bs = batches(
        &reader,
        request(
            &Scope::Token(mint(2)),
            SideFilter::Any,
            H0 * H,
            RX,
            true,
            false,
        ),
    )
    .unwrap();
    let incomplete: Vec<i64> = bs.iter().filter(|b| !b.complete).map(|b| b.hour).collect();
    assert_eq!(incomplete, [H0 + 2]);
    // Without allowPartial the whole window is refused, as by the HTTP route.
    let e = batches(
        &reader,
        request(
            &Scope::Token(mint(2)),
            SideFilter::Any,
            H0 * H,
            RX,
            false,
            false,
        ),
    )
    .unwrap_err();
    assert_eq!(e.code, "partial_coverage");
    Ok(())
}

/// Liquidity operations (`add`, `remove`, the rows of PumpSwap deposits and
/// withdrawals, or an operation of a trade row) are pool events, not
/// rejected operations: a token with them keeps its hours complete, through
/// every reader path (`query::page`, the fast scan, `Row::ops` with events),
/// and the hour's `norm_skips` does not count them. A garbled buy still is.
#[test]
fn liquidity_operations_are_not_rejected() -> Result<()> {
    let (lp, alice) = (bot(), alice());
    let (clean, garbled) = (mint(7), mint(8));
    let mut hours = BTreeMap::new();
    for h in H0..H0 + 2 {
        let ts = |i: i64| h * H + i * MIN + 500;
        let line = |i: u64| (h - H0) as u64 * 100 + i;
        let mut rows = vec![
            trade(&clean, ts(1), line(1), &[("buy", &alice, "10", "0.5")]),
            trade(&clean, ts(2), line(2), &[("add", &lp, "1000", "2.5")]),
            trade(&clean, ts(3), line(3), &[("remove", &lp, "900", "2")]),
            // A buy and a deposit in one transaction, one row.
            trade(
                &clean,
                ts(4),
                line(4),
                &[("buy", &alice, "3", "0.25"), ("add", &lp, "5", "1")],
            ),
            trade(&clean, ts(5), line(5), &[("sell", &alice, "4", "0.125")]),
            trade(&garbled, ts(6), line(6), &[("buy", &alice, "2", "0.1")]),
            // Not exact at 6 decimals: rejected.
            trade(
                &garbled,
                ts(7),
                line(7),
                &[("buy", &alice, "1.0000001", "0.1")],
            ),
        ];
        // A pool row on an unknown pool: its trades rejected, its liquidity
        // operation not.
        let mut r = trade(&garbled, ts(8), line(8), &[("remove", &lp, "1", "1")]);
        r["pool"] = "raydium".into();
        rows.push(r);
        hours.insert(h, rows);
    }
    let built = build(&hours, 3, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let (since, until) = (H0 * H, (H0 + 2) * H);
    for (m, skipped) in [(&clean, 0u64), (&garbled, 2)] {
        let scope = Scope::Token(m.clone());
        let expected = paged(
            dir,
            None,
            &scope,
            SideFilter::Any,
            since,
            until,
            true,
            1000,
            false,
        );
        let got = columns(
            &reader,
            request(&scope, SideFilter::Any, since, until, true, false),
        );
        assert_eq!(got, expected, "{m}");
        let Outcome::Trades { trades, skipped: s } = got else {
            panic!("{m}: {got:?}");
        };
        assert_eq!(s, skipped, "{m}");
        assert_eq!(trades.len(), if *m == clean { 6 } else { 2 }, "{m}");
        for events in [false, true] {
            let mut r = request(&scope, SideFilter::Any, since, until, true, false);
            r.with_events = events;
            let bs = batches(&reader, r).unwrap();
            assert_eq!(bs.len(), 2);
            for b in &bs {
                assert_eq!(u64::from(b.skipped), skipped / 2, "{m} events={events}");
                assert_eq!(b.complete, skipped == 0, "{m} events={events}");
            }
        }
    }
    // The hours' `norm_skips` (`hour_bounds`, as the collector fills them):
    // only the garbled buy.
    use token_history::hour_bounds::{Fill, fill_hour};
    drop(reader);
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    token_history::thp2::migrate_index(&db)?;
    let mut store = Store::open(dir)?;
    for h in H0..H0 + 2 {
        match fill_hour(&mut store, &db, h)? {
            Fill::Written(s) => assert_eq!(s.norm_skips, Some(1), "hour {h}"),
            other => panic!("hour {h}: {other:?}"),
        }
    }
    Ok(())
}

#[test]
fn retention_horizon_and_preparing_history() -> Result<()> {
    // Managed store (handoff marker): coverage follows the clock and retention.
    let now = now_ms();
    let base = now.div_euclid(H) - 30;
    let mut hours = BTreeMap::new();
    for h in base..base + 30 {
        hours.insert(h, hour_rows(h, 6));
    }
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    std::fs::write(dir.join("live/handoff_ms"), (base * H).to_string())?;
    // Retention of one day: the first hours are before the horizon.
    std::fs::write(dir.join("live/retention_days"), "1")?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    for scope in [Scope::Wallet(bot()), Scope::Token(mint(0))] {
        for (since, until) in [
            (base * H, (base + 3) * H),
            ((base + 26) * H, (base + 29) * H),
            ((base + 28) * H, now + H),
        ] {
            for partial in [false, true] {
                let limit = if matches!(scope, Scope::Wallet(_)) {
                    5
                } else {
                    1000
                };
                let expected = paged(
                    dir,
                    None,
                    &scope,
                    SideFilter::Any,
                    since,
                    until,
                    partial,
                    limit,
                    false,
                );
                let got = columns(
                    &reader,
                    request(&scope, SideFilter::Any, since, until, partial, false),
                );
                assert_eq!(
                    got, expected,
                    "{scope:?} [{since}, {until}) partial={partial}"
                );
            }
        }
    }
    // The open hour is not there yet: history is still being prepared.
    let e = reader
        .read_hour(&request(
            &Scope::Token(mint(0)),
            SideFilter::Any,
            (base + 28) * H,
            now,
            false,
            false,
        ))
        .unwrap_err();
    assert_eq!(e.code, "history_preparing");
    assert!(e.retry_after_ms.is_some());
    Ok(())
}

#[test]
fn reading_resumes_after_any_hour_and_rejects_bad_windows() -> Result<()> {
    let built = build(&sealed_hours(), 7, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let scope = Scope::Wallet(bot());
    let mut r = request(&scope, SideFilter::Any, H0 * H, (H0 + 3) * H, true, false);
    let all = batches(&reader, r.clone()).unwrap();
    r.after_hour = Some(H0);
    let rest = batches(&reader, r.clone()).unwrap();
    assert_eq!(
        rest.iter().map(from_batch).collect::<Vec<_>>(),
        all[1..].iter().map(from_batch).collect::<Vec<_>>()
    );
    r.after_hour = Some(H0 + 5);
    assert_eq!(reader.read_hour(&r).unwrap(), None);
    for (since, until) in [(5, 5), (-1, 10), (0, query::MAX_WINDOW_MS + 1)] {
        let e = reader
            .read_hour(&request(&scope, SideFilter::Any, since, until, true, false))
            .unwrap_err();
        assert_eq!(e.code, "invalid_window");
    }
    Ok(())
}

#[test]
fn totals_and_volume_keep_their_json() -> Result<()> {
    let built = build(&sealed_hours(), 7, 64)?;
    let dir = built.dir.path();
    let open = with_open_hour(dir)?;
    let reader = ColumnsReader::open(dir, Live::Shared(open.clone()))?;
    let strip = |mut v: Value| {
        v["coverage"]["ingestion"] = Value::Null;
        v
    };
    let mut s = Store::snapshot(dir)?;
    let expected = query::token_totals_live(&mut s, &open, &mint(0), &Default::default())?;
    assert_eq!(
        strip(reader.token_totals(&mint(0), None).unwrap()),
        strip(expected)
    );
    let params = vec![
        ("since".to_owned(), (H0 * 3600).to_string()),
        ("until".to_owned(), ((H0 + 3) * 3600).to_string()),
        ("limit".to_owned(), "2".to_owned()),
    ];
    let expected = query::volume_search_live(&s, &open, &params.iter().cloned().collect())?;
    assert_eq!(reader.volume_search(&params).unwrap(), expected);
    let e = reader
        .volume_search(&[("since".into(), "7".into()), ("until".into(), "60".into())])
        .unwrap_err();
    assert_eq!(e.code, "invalid_window");
    Ok(())
}

/// A row without timestamp: `query::page` counts its rejected operations in
/// every hour it scans (the whole days around the window); `read_hour` reads
/// only the hours that can hold the window (one hour of margin each side), so
/// it counts them only near the window. The sealer stores such rows only when
/// the provider sends them without timestamp.
#[test]
fn rows_without_timestamp_count_only_near_the_window() -> Result<()> {
    let mut hours = sealed_hours();
    let mut r = trade(&mint(0), (H0 + 1) * H, 901, &[("buy", &bot(), "1", "0.1")]);
    r.as_object_mut().unwrap().remove("timestamp");
    hours.get_mut(&(H0 + 1)).unwrap().push(r);
    let built = build(&hours, 7, 64)?;
    let dir = built.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let skipped = |o: Outcome| match o {
        Outcome::Trades { skipped, .. } => skipped,
        Outcome::Error(e) => panic!("{e}"),
    };
    for scope in [Scope::Wallet(bot()), Scope::Token(mint(0))] {
        let limit = if matches!(scope, Scope::Wallet(_)) {
            7
        } else {
            1000
        };
        // Near the row: same count.
        let (since, until) = ((H0 + 2) * H, (H0 + 2) * H + 30 * MIN);
        let page = paged(
            dir,
            None,
            &scope,
            SideFilter::Any,
            since,
            until,
            true,
            limit,
            false,
        );
        let cols = columns(
            &reader,
            request(&scope, SideFilter::Any, since, until, true, false),
        );
        assert_eq!(cols, page, "{scope:?}");
        // Two hours away: only the page counts it.
        let (since, until) = ((H0 + 3) * H, (H0 + 3) * H + 30 * MIN);
        let page = skipped(paged(
            dir,
            None,
            &scope,
            SideFilter::Any,
            since,
            until,
            true,
            limit,
            false,
        ));
        let cols = skipped(columns(
            &reader,
            request(&scope, SideFilter::Any, since, until, true, false),
        ));
        assert_eq!(page, cols + 1, "{scope:?}");
    }
    Ok(())
}

/// Rows with many keys of their own make the encoder store them as sparse
/// objects, which the projection does not read: those blocks are decoded in
/// full, with the same result.
#[test]
fn sparse_row_layouts_fall_back_to_the_full_decode() -> Result<()> {
    let mut hours = sealed_hours();
    for rows in hours.values_mut() {
        for (i, r) in rows.iter_mut().enumerate() {
            for k in 0..6 {
                r[format!("extra{i}_{k}")] = k.into();
            }
        }
    }
    let built = build(&hours, 40, 64)?;
    let dir = built.dir.path();
    // The layout is indeed sparse at the root.
    let s = Store::snapshot(dir)?;
    let (offset, length): (u64, u64) = s.db.query_row(
        "SELECT offset,length FROM blocks WHERE hour=?1 AND id=0",
        [H0],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let file = std::fs::read(
        dir.join("hours")
            .join(token_history::thp2::hour_name(H0 * H))
            .join("blocks.t2"),
    )?;
    let raw = zstd::stream::decode_all(&file[offset as usize..(offset + length) as usize])?;
    static ONE: token_history::packed2::Spec = token_history::packed2::Spec::Fields(&[(
        "breakdown",
        token_history::packed2::Spec::Items(&token_history::packed2::Spec::Value),
    )]);
    assert!(token_history::packed2::project(&raw, None, &ONE).is_err());
    assert!(compare_all(dir, None, true)? > 50);
    Ok(())
}

/// `history2 recompress` of `hour` in place: a new blocks file (other
/// offsets, other lengths, blocks in another order), its rows and the hour's
/// `blocks_file` in one transaction, then the old file removed. With
/// `receipt`, a repair: the hour's revision changes too (its `wallets.t2`
/// is then stale).
fn rewrite_hour(dir: &std::path::Path, hour: i64, receipt: Option<&str>) -> Result<()> {
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    let (name, old): (String, String) = db.query_row(
        "SELECT name,blocks_file FROM hours WHERE hour=?1",
        [hour],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let hdir = dir.join("hours").join(&name);
    let data = std::fs::read(hdir.join(&old))?;
    let mut blocks: Vec<(u32, u64, u64)> = db
        .prepare("SELECT id,offset,length FROM blocks WHERE hour=?1 ORDER BY id DESC")?
        .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut out = b"recompressed".to_vec();
    let new = format!("blocks-z19-{}.t2", receipt.unwrap_or("r"));
    let tx = db.unchecked_transaction()?;
    for (id, offset, length) in blocks.drain(..) {
        let raw = zstd::stream::decode_all(&data[offset as usize..(offset + length) as usize])?;
        let c = zstd::bulk::compress(&raw, 19)?;
        tx.execute(
            "UPDATE blocks SET offset=?3,length=?4 WHERE hour=?1 AND id=?2",
            rusqlite::params![hour, id, out.len(), c.len()],
        )?;
        out.extend(c);
    }
    std::fs::write(hdir.join(&new), out)?;
    tx.execute(
        "UPDATE hours SET blocks_file=?2, receipt=coalesce(?3, receipt) WHERE hour=?1",
        rusqlite::params![hour, new, receipt],
    )?;
    tx.commit()?;
    std::fs::remove_file(hdir.join(old))?;
    Ok(())
}

/// A repair that drops block `block` of `hour` from the index (its rows,
/// the postings that name it, a new receipt), the files left as they are:
/// a plan made before still finds every file it names.
fn drop_block(dir: &std::path::Path, hour: i64, block: u32) -> Result<()> {
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    let tx = db.unchecked_transaction()?;
    tx.execute(
        "DELETE FROM blocks WHERE hour=?1 AND id=?2",
        rusqlite::params![hour, block],
    )?;
    tx.execute(
        "UPDATE hours SET blocks=blocks-1, receipt='dropped' WHERE hour=?1",
        [hour],
    )?;
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24));
    let rows: Vec<(i64, Vec<u8>)> = tx
        .prepare("SELECT mint,blocks FROM token_blocks WHERE day=?1 AND hod=?2")?
        .query_map([day, hod], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (mint, blob) in rows {
        let mut kept = Vec::new();
        for e in token_history::thp2::parse_entries(&blob, 4)? {
            if e[1] != block as u64 {
                for x in e {
                    token_history::packed2::uint(&mut kept, x as u128);
                }
            }
        }
        tx.execute(
            "UPDATE token_blocks SET blocks=?4 WHERE mint=?1 AND day=?2 AND hod=?3",
            rusqlite::params![mint, day, hod, kept],
        )?;
    }
    tx.commit()?;
    Ok(())
}

/// Retention of `hour`: its rows removed in one transaction, then its files.
fn remove_hour(dir: &std::path::Path, hour: i64) -> Result<()> {
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    let name: String =
        db.query_row("SELECT name FROM hours WHERE hour=?1", [hour], |r| r.get(0))?;
    let tx = db.unchecked_transaction()?;
    tx.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
    tx.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
    for table in ["token_blocks", "token_curves"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE day=?1 AND hod=?2"),
            [hour.div_euclid(24), hour.rem_euclid(24)],
        )?;
    }
    tx.commit()?;
    std::fs::remove_dir_all(dir.join("hours").join(name))?;
    Ok(())
}

#[test]
fn an_index_changed_between_two_calls_is_read_as_changed() -> Result<()> {
    type Change = fn(&std::path::Path) -> Result<()>;
    let changes: [(&str, Change); 6] = [
        ("block 0 dropped", |d| drop_block(d, H0 + 2, 0)),
        ("block 3 dropped", |d| drop_block(d, H0 + 2, 3)),
        ("recompressed", |d| rewrite_hour(d, H0 + 2, None)),
        ("repaired", |d| rewrite_hour(d, H0 + 2, Some("repaired"))),
        ("removed", |d| remove_hour(d, H0 + 2)),
        ("recompressed earlier hour", |d| rewrite_hour(d, H0, None)),
    ];
    let mut planned_reads = 0;
    for (what, change) in changes {
        for scope in scopes() {
            let built = build(&sealed_hours(), 7, 64)?;
            let dir = built.dir.path();
            let reader = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions::default());
            let mut r = request(&scope, SideFilter::Any, H0 * H, (H0 + 3) * H, true, true);
            // Two hours read: the plan of the second covers the third.
            let mut first = Vec::new();
            while first.len() < 2 {
                let Some(b) = reader.read_hour(&r).unwrap() else {
                    break;
                };
                r.after_hour = Some(b.hour);
                first.push(b);
            }
            planned_reads += (first.len() == 2) as usize;
            change(dir)?;
            let rest = exact(batches(&reader, r.clone()));
            let alone = ColumnsReader::open(dir, Live::Off)?.with_options(per_hour());
            assert_eq!(rest, exact(batches(&alone, r.clone())), "{what}, {scope:?}");
            // And a read of the whole window, by both, after the change.
            r.after_hour = None;
            assert_eq!(
                exact(batches(&reader, r.clone())),
                exact(batches(&alone, r)),
                "{what}, {scope:?}, again"
            );
        }
    }
    assert!(planned_reads >= 16, "{planned_reads}");
    Ok(())
}

#[test]
fn an_index_changed_between_the_plan_and_the_opened_files_is_read_as_changed() -> Result<()> {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    type Change = fn(&std::path::Path) -> Result<()>;
    let changes: [(&str, Change); 4] = [
        ("block 0 dropped", |d| drop_block(d, H0 + 2, 0)),
        ("block 3 dropped", |d| drop_block(d, H0 + 2, 3)),
        ("recompressed", |d| rewrite_hour(d, H0 + 2, None)),
        ("repaired", |d| rewrite_hour(d, H0 + 2, Some("repaired"))),
    ];
    // Stores whose hour H0 + 2 is changed once, when its read is about to
    // open its files (after its plan).
    type Armed = Vec<(std::path::PathBuf, Change, Arc<AtomicBool>)>;
    let armed: Arc<Mutex<Armed>> = Arc::default();
    let hooks = armed.clone();
    history_columns::test_hooks::set_before_open(Some(Arc::new(move |dir, hour| {
        if hour != H0 + 2 {
            return;
        }
        let armed = hooks.lock().unwrap();
        for (d, change, done) in armed.iter() {
            if d == dir && !done.swap(true, std::sync::atomic::Ordering::SeqCst) {
                change(dir).unwrap();
            }
        }
    })));
    let mut fired = 0;
    for (what, change) in changes {
        for scope in scopes() {
            // The same store and change, read with the window's plan and with
            // the per-hour plan: the same outcome.
            let mut outcomes = Vec::new();
            for options in [ReadOptions::default(), per_hour()] {
                let built = build(&sealed_hours(), 7, 64)?;
                let dir = built.dir.path().to_owned();
                let done = Arc::new(AtomicBool::new(false));
                armed
                    .lock()
                    .unwrap()
                    .push((dir.clone(), change, done.clone()));
                let reader = ColumnsReader::open(&dir, Live::Off)?.with_options(options);
                let r = request(&scope, SideFilter::Any, H0 * H, (H0 + 3) * H, true, true);
                outcomes.push(exact(batches(&reader, r)));
                fired += done.load(std::sync::atomic::Ordering::SeqCst) as usize;
                armed.lock().unwrap().retain(|(d, _, _)| *d != dir);
            }
            assert_eq!(outcomes[0], outcomes[1], "{what}, {scope:?}");
        }
    }
    history_columns::test_hooks::set_before_open(None);
    assert!(fired >= 16, "{fired}");
    Ok(())
}

/// A wallet hour read the per-hour way whose hour is removed (`remove-hours`
/// of a repair: rows gone, files left) between its `hours` row and its
/// block locations (two read transactions): read again, as gone; never an
/// error (it was `history_unavailable`: "Query returned no rows").
#[test]
fn an_hour_removed_between_its_row_and_its_blocks_is_read_again() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let built = build(&sealed_hours(), 7, 64)?;
    let dir = built.dir.path().to_owned();
    let r = request(
        &Scope::Wallet(alice()),
        SideFilter::Any,
        H0 * H,
        (H0 + 3) * H,
        true,
        true,
    );
    let before = batches(
        &ColumnsReader::open(&dir, Live::Off)?.with_options(per_hour()),
        r.clone(),
    )
    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    assert!(before.iter().any(|b| b.hour == H0 + 1 && b.len > 0));
    let fired = Arc::new(AtomicUsize::new(0));
    let (d, f) = (dir.clone(), fired.clone());
    history_columns::test_hooks::set_before_blocks(Some(Arc::new(move |at, hour| {
        if at == d && hour == H0 + 1 && f.fetch_add(1, SeqCst) == 0 {
            let db = rusqlite::Connection::open(at.join("index.sqlite")).unwrap();
            db.execute("DELETE FROM blocks WHERE hour=?1", [hour])
                .unwrap();
            db.execute("DELETE FROM hours WHERE hour=?1", [hour])
                .unwrap();
        }
    })));
    let raced = exact(batches(
        &ColumnsReader::open(&dir, Live::Off)?.with_options(per_hour()),
        r.clone(),
    ));
    history_columns::test_hooks::set_before_blocks(None);
    assert_eq!(fired.load(SeqCst), 1, "the hour was removed mid-read");
    assert!(raced.is_ok(), "{:?}", raced.err());
    // The read planned the hour while stored: it is read as no longer stored
    // (as `sealed::hour` reads an hour removed since the plan), the others
    // byte for byte as before.
    let want: Vec<HourBatch> = before.into_iter().filter(|b| b.hour != H0 + 1).collect();
    assert_eq!(raced, exact(Ok(want)));
    Ok(())
}

// ---------- per-day wallet indexes (`days/<day>/wallets.idx`) ----------

/// A complete day: hours `DAY * 24 ..` (24), with hours of the day before
/// and after (partial days).
const DAY: i64 = H0 / 24 + 1;
const FIRST: i64 = DAY * 24 - 4;
const LAST: i64 = (DAY + 1) * 24 + 3;

fn carol() -> String {
    address("wallet", 3)
}
fn dave() -> String {
    address("wallet", 4)
}

/// Rows of an hour around [`DAY`]: the bot trades every hour, alice every
/// fifth hour of a day (with rejected operations), bob in two hours, carol
/// only before [`DAY`], dave in every hour of [`DAY`] only.
fn day_rows(h: i64) -> Vec<Value> {
    day_rows_with(h, &[])
}

/// [`day_rows`], alice also trading (one more operation in an existing row:
/// same rows, same blocks, so the same revision) in `alice_also`.
fn day_rows_with(h: i64, alice_also: &[i64]) -> Vec<Value> {
    let hod = h.rem_euclid(24);
    let (bot, alice, bob, carol, dave) = (bot(), alice(), bob(), carol(), dave());
    let mut rows = Vec::new();
    for i in 0..10u64 {
        let ts = h * H + i as i64 * 5 * MIN + 700;
        let m = mint(i % 3);
        let mut ops: Vec<(&str, &str, &str, &str)> = vec![("sell", &bot, "300", "0.125")];
        if (hod % 5 == 0 || alice_also.contains(&h)) && i % 3 == 0 {
            ops.push(("buy", &alice, "20", "0.5"));
        }
        if hod % 5 == 0 && i == 4 {
            // Not exact at 6 decimals: rejected, counted for alice.
            ops.push(("buy", &alice, "1.0000001", "0.1"));
        }
        if (h == DAY * 24 + 10 || h == (DAY + 1) * 24 + 2) && i == 7 {
            ops.push(("buy", &bob, "5", "0.000000001"));
        }
        if h < DAY * 24 && i == 2 {
            ops.push(("sell", &carol, "7.5", "0.2"));
        }
        if h.div_euclid(24) == DAY && i == 5 {
            ops.push(("buy", &dave, "1000.5", "1.25"));
        }
        let mut r = trade(&m, ts, h as u64 * 100 + i, &ops);
        if i % 2 == 1 {
            r["txSigner"] = address("router", 0).into();
        }
        rows.push(r);
    }
    if h == DAY * 24 + 5 {
        rows.extend(odd_rows(h));
    }
    rows
}

struct DayStore {
    built: Built,
}

impl DayStore {
    fn new() -> Result<DayStore> {
        // Hints served on the reading thread: an index is used from a read's
        // first hour (its bytes are cached: just written, on disk, not tmpfs).
        history_columns::testing::inline_day_hints(true);
        let hours: BTreeMap<i64, Vec<Value>> = (FIRST..=LAST).map(|h| (h, day_rows(h))).collect();
        let built = build_on_disk(&hours, 4, 64)?;
        // An incomplete hour of DAY where alice is absent.
        gap(
            built.dir.path(),
            (DAY * 24 + 7) * H + 10 * MIN,
            (DAY * 24 + 7) * H + 20 * MIN,
        )?;
        let s = DayStore { built };
        s.index()?;
        Ok(s)
    }
    /// A copy of the store (files and index, nothing synced): a fresh
    /// store at the cost of a copy.
    fn copy(&self) -> Result<DayStore> {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR"))?;
        copy_tree(self.dir(), dir.path())?;
        Ok(DayStore {
            built: Built { dir },
        })
    }
    fn dir(&self) -> &std::path::Path {
        self.built.dir.path()
    }
    /// Builds the indexes: DAY complete, the days around it partial.
    fn index(&self) -> Result<()> {
        let db = rusqlite::Connection::open(self.dir().join("index.sqlite"))?;
        let full = wallet_days::build(self.dir(), &db, DAY, false)?.unwrap();
        assert_eq!((full.hours, full.partial), (24, false));
        for d in [DAY - 1, DAY + 1] {
            assert!(matches!(
                wallet_days::build(self.dir(), &db, d, false)?,
                Err(wallet_days::Skipped::Incomplete(4))
            ));
            let b = wallet_days::build(self.dir(), &db, d, true)?.unwrap();
            assert_eq!((b.hours, b.partial), (4, true));
        }
        Ok(())
    }
    fn index_path(&self, day: i64) -> std::path::PathBuf {
        wallet_days::path(self.dir(), day)
    }
}

/// The hours of a [`DayStore`] (same ids) where alice also trades in
/// `alice_also`, sealed apart: the source of same-revision reseals.
fn day_variant(alice_also: &[i64]) -> Result<Built> {
    let hours: BTreeMap<i64, Vec<Value>> = (FIRST..=LAST)
        .map(|h| (h, day_rows_with(h, alice_also)))
        .collect();
    build_on_disk(&hours, 4, 64)
}

/// An hour of DAY where alice does not trade in a [`DayStore`] (and does
/// in its [`day_variant`]).
const ALICE_LATER: i64 = DAY * 24 + 6;

fn day_scopes() -> Vec<Scope> {
    vec![
        Scope::Wallet(bot()),
        Scope::Wallet(alice()),
        Scope::Wallet(bob()),
        Scope::Wallet(carol()),
        Scope::Wallet(dave()),
        Scope::Wallet(address("wallet", 99)),
        Scope::Token(mint(0)),
    ]
}

fn day_windows() -> Vec<(i64, i64)> {
    vec![
        (FIRST * H, (LAST + 1) * H),
        ((DAY * 24 + 3) * H + 10 * MIN, (DAY * 24 + 16) * H),
        // Across the end of DAY.
        (
            (DAY * 24 + 23) * H + 30 * MIN,
            (DAY + 1) * 24 * H + 30 * MIN,
        ),
        // Across its start.
        ((DAY * 24 - 1) * H, (DAY * 24 + 1) * H),
        // The partial day after.
        ((DAY + 1) * 24 * H, (LAST + 1) * H),
        // The incomplete hour only.
        ((DAY * 24 + 7) * H, (DAY * 24 + 8) * H),
    ]
}

fn wallet_days_off() -> ReadOptions {
    ReadOptions {
        wallet_days: false,
        ..ReadOptions::default()
    }
}

/// Every read of [`day_scopes`] and [`day_windows`] equals, batch for batch
/// and error for error, the one of a reader without day indexes, both
/// with and without the window plan; read hour by hour (`after_hour`) and as
/// an export (`resume_after`, skipped times). Returns the reads with batches.
fn same_as_without_days(dir: &std::path::Path) -> Result<usize> {
    let with = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions::default());
    let with_alone = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions {
        wallet_days: true,
        ..per_hour()
    });
    let without = ColumnsReader::open(dir, Live::Off)?.with_options(per_hour());
    let without_planned = ColumnsReader::open(dir, Live::Off)?.with_options(wallet_days_off());
    let mut with_batches = 0;
    for scope in day_scopes() {
        for side in [SideFilter::Any, SideFilter::Sell] {
            for (since, until) in day_windows() {
                for (partial, market) in [(false, false), (true, false), (true, true)] {
                    let mut r = request(&scope, side, since, until, partial, true);
                    r.with_market = market;
                    let want = exact(batches(&without, r.clone()));
                    let what = format!("{scope:?} {side:?} [{since}, {until}) partial={partial}");
                    assert_eq!(exact(batches(&with, r.clone())), want, "{what}");
                    assert_eq!(exact(batches(&with_alone, r.clone())), want, "{what} alone");
                    assert_eq!(
                        exact(batches(&without_planned, r.clone())),
                        want,
                        "{what} planned"
                    );
                    with_batches += want.is_ok_and(|b| !b.is_empty()) as usize;
                    for max in [1, 2, 5] {
                        let mut r = r.clone();
                        loop {
                            let far =
                                std::time::Instant::now() + std::time::Duration::from_secs(600);
                            let a = with.read_export(&r, max, far);
                            let b = without.read_export(&r, max, far);
                            let key = |e: &Result<history_columns::ExportRead, ReadError>| {
                                e.as_ref()
                                    .map(|e| {
                                        (
                                            e.batch
                                                .as_ref()
                                                .map(|b| serde_json::to_string(b).unwrap()),
                                            e.skipped_times.clone(),
                                            e.resume_after,
                                            e.coverage.to_string(),
                                        )
                                    })
                                    .map_err(|e| e.code.clone())
                            };
                            assert_eq!(key(&a), key(&b), "{what} export max={max}");
                            let Ok(e) = a else { break };
                            match (e.batch, e.resume_after) {
                                (Some(b), _) => r.after_hour = Some(b.hour),
                                (None, Some(h)) => r.after_hour = Some(h),
                                (None, None) => break,
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(with_batches)
}

/// Whether a read of `who` over DAY gets past an hour of DAY whose
/// `wallets.t2` is replaced by garbage (the hour is then never opened):
/// the original file is put back.
fn skips_broken_hour(dir: &std::path::Path, who: &str, options: ReadOptions) -> Result<bool> {
    let name = token_history::thp2::hour_name((DAY * 24 + 8) * H);
    let p = dir
        .join("hours")
        .join(name)
        .join(token_history::wallet_file::NAME);
    let kept = std::fs::read(&p)?;
    std::fs::write(&p, vec![7u8; 100])?;
    let reader = ColumnsReader::open(dir, Live::Off)?.with_options(options);
    let r = request(
        &Scope::Wallet(who.to_owned()),
        SideFilter::Any,
        DAY * 24 * H,
        (DAY + 1) * 24 * H,
        true,
        true,
    );
    let ok = batches(&reader, r).is_ok();
    std::fs::write(&p, kept)?;
    Ok(ok)
}

/// Whether this test can see an index used: reads on the store's
/// filesystem tell what the page cache holds (`preadv2(RWF_NOWAIT)`; not on
/// tmpfs or overlayfs). Otherwise a SKIP line, and only the equivalence
/// checks run (an index never used reads exactly as the hours too).
fn index_use_checkable(dir: &std::path::Path, test: &str) -> bool {
    let p = dir.join("nowait-probe");
    std::fs::write(&p, vec![1u8; 64 << 10]).unwrap();
    let _ = std::fs::read(&p);
    let f = std::fs::File::open(&p).unwrap();
    let mut b = vec![0u8; 64 << 10];
    let n = token_history::pread::read_cached(&f, &mut b, 0);
    std::fs::remove_file(&p).unwrap();
    if n != b.len() {
        eprintln!(
            "SKIP {test}: index use not checked, preadv2(RWF_NOWAIT) read {n} of {} cached bytes",
            b.len()
        );
    }
    n == b.len()
}

/// Reads every day index of `dir` (bringing them into the page cache).
fn warm_indexes(dir: &std::path::Path) {
    for e in std::fs::read_dir(dir.join(wallet_days::DIR))
        .into_iter()
        .flatten()
        .flatten()
    {
        let _ = std::fs::read(e.path().join(wallet_days::NAME));
    }
}

/// [`skips_broken_hour`] once the indexes are cached: tried again (up to
/// a second) while it does not skip, as the page cache may drop what was
/// just read (memory pressure).
fn used(dir: &std::path::Path, who: &str, options: ReadOptions) -> Result<bool> {
    for _ in 0..50 {
        warm_indexes(dir);
        if skips_broken_hour(dir, who, options.clone())? {
            return Ok(true);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Ok(false)
}

/// [`skips_broken_hour`] with the indexes cached: never skips (one try).
fn unused(dir: &std::path::Path, who: &str, options: ReadOptions) -> Result<bool> {
    warm_indexes(dir);
    Ok(!skips_broken_hour(dir, who, options)?)
}

/// `f` of each item, on up to 4 threads (each serving its day index hints
/// inline, as [`DayStore::new`] sets).
fn each_parallel<T: Sync>(items: &[T], f: impl Fn(&T) -> Result<()> + Sync) -> Result<()> {
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        let hs: Vec<_> = (0..4)
            .map(|_| {
                s.spawn(|| -> Result<()> {
                    history_columns::testing::inline_day_hints(true);
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let Some(item) = items.get(i) else {
                            return Ok(());
                        };
                        f(item)?;
                    }
                })
            })
            .collect();
        hs.into_iter()
            .try_for_each(|h| h.join().expect("a test thread panicked"))
    })
}

#[test]
fn wallet_day_indexes_read_exactly_as_the_hours() -> Result<()> {
    let s = DayStore::new()?;
    let dir = s.dir();
    // What the index holds: the hours of each wallet, nothing else.
    let store = Store::open(dir)?;
    let idx = wallet_days::DayIndex::open(dir, DAY)?.unwrap();
    assert_eq!(idx.tables.covered, wallet_days::ALL_HOURS);
    let id = |w: &str| store.id(w).unwrap().unwrap();
    assert_eq!(idx.mask(id(&bot()))?, wallet_days::ALL_HOURS);
    assert_eq!(idx.mask(id(&dave()))?, wallet_days::ALL_HOURS);
    assert_eq!(idx.mask(id(&carol()))?, 0, "absent from the whole day");
    assert_eq!(idx.mask(id(&bob()))?, 1 << 10);
    assert_eq!(
        idx.mask(id(&alice()))?,
        (0..24).filter(|h| h % 5 == 0).map(|h| 1 << h).sum::<u32>()
    );
    let before = wallet_days::DayIndex::open(dir, DAY - 1)?.unwrap();
    assert_eq!(before.tables.covered, 0xf << 20);
    assert_eq!(before.mask(id(&carol()))?, 0xf << 20);
    drop(store);
    assert!(same_as_without_days(dir)? > 40);
    // The hours where the index says a wallet is absent are not opened;
    // without the index (or with it off) the broken hour fails the read.
    if index_use_checkable(dir, "wallet_day_indexes_read_exactly_as_the_hours") {
        assert!(used(dir, &alice(), ReadOptions::default())?);
        assert!(used(dir, &carol(), ReadOptions::default())?);
        assert!(used(
            dir,
            &alice(),
            ReadOptions {
                wallet_days: true,
                ..per_hour()
            }
        )?);
    }
    assert!(unused(dir, &alice(), wallet_days_off())?);
    assert!(unused(dir, &bot(), ReadOptions::default())?);
    assert!(unused(dir, &dave(), ReadOptions::default())?);
    Ok(())
}

/// Puts `bytes` at `at` (from the end when negative) of a file.
fn patch(path: &std::path::Path, at: i64, bytes: &[u8]) -> Result<()> {
    let mut d = std::fs::read(path)?;
    let at = if at < 0 { d.len() as i64 + at } else { at } as usize;
    d[at..at + bytes.len()].copy_from_slice(bytes);
    std::fs::write(path, d)?;
    Ok(())
}

#[test]
fn a_day_index_missing_stale_or_corrupt_is_not_used() -> Result<()> {
    type Change<'a> = &'a (dyn Fn(&DayStore) -> Result<()> + Sync);
    let other = day_variant(&[ALICE_LATER])?;
    let other = other.dir.path();
    // (what, change, whether the index of DAY still serves hour 8)
    // `index.sqlite`'s day index epoch row set to `value` (`None`: removed).
    fn set_epoch(s: &DayStore, value: Option<&str>) -> Result<()> {
        let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
        match value {
            Some(v) => db.execute(
                "UPDATE meta SET value=?2 WHERE key=?1",
                [wallet_days::EPOCH_KEY, v],
            )?,
            None => db.execute("DELETE FROM meta WHERE key=?1", [wallet_days::EPOCH_KEY])?,
        };
        Ok(())
    }
    let changes: [(&str, Change, bool); 21] = [
        (
            "missing",
            &|s| Ok(std::fs::remove_file(s.index_path(DAY))?),
            false,
        ),
        // A store rebuilt (another id, same revisions), `days/` left over.
        (
            "index of another store",
            &|s| {
                rusqlite::Connection::open(s.dir().join("index.sqlite"))?.execute(
                    "UPDATE meta SET value='00112233445566778899aabbccddeeff' WHERE key='store_id'",
                    [],
                )?;
                Ok(())
            },
            false,
        ),
        // Sealed again at the same revision (alice now trades in it) while
        // the day's directory is read-only (a `build-wallet-days` of
        // another user): the index stays, the seal bumped the epoch.
        (
            "hour 6 resealed, same revision, index not removable",
            &|s| {
                use std::os::unix::fs::PermissionsExt;
                let d = s.index_path(DAY).parent().unwrap().to_owned();
                std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o555))?;
                let sealed = reseal_from(s.dir(), other, ALICE_LATER, true, None);
                std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o755))?;
                sealed?;
                // Unless permissions are not enforced (root): then removed.
                let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
                let stamp = wallet_days::DayIndex::open(s.dir(), DAY)?.map(|i| i.tables.epoch);
                assert!(
                    stamp.is_none_or(|e| wallet_days::epoch(&db).is_some_and(|now| now != e)),
                    "removed, or untrusted"
                );
                Ok(())
            },
            false,
        ),
        // Sealed again with another revision (alice now trades in it) by a
        // writer that left the index: its revision no longer matches.
        (
            "hour 6 resealed, new revision, index left",
            &|s| reseal_from(s.dir(), other, ALICE_LATER, false, Some("repaired")),
            true,
        ),
        // A partial index built while hour 10 (alice trades in it) had no
        // wallets.t2: the hour is not covered once its file is back.
        (
            "partial index, hour 10 not covered",
            &|s| {
                let w = hour_dir(s.dir(), DAY * 24 + 10).join(token_history::wallet_file::NAME);
                let kept = std::fs::read(&w)?;
                std::fs::remove_file(&w)?;
                std::fs::remove_file(s.index_path(DAY))?;
                let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
                let b = wallet_days::build(s.dir(), &db, DAY, true)?.unwrap();
                assert_eq!((b.hours, b.uncovered, b.partial), (23, 1, true));
                std::fs::write(&w, kept)?;
                Ok(())
            },
            true,
        ),
        (
            "unknown version",
            &|s| patch(&s.index_path(DAY), -16, &9u32.to_le_bytes()),
            false,
        ),
        (
            "truncated",
            &|s| {
                let p = s.index_path(DAY);
                let len = std::fs::metadata(&p)?.len();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&p)?
                    .set_len(len / 2)?;
                Ok(())
            },
            false,
        ),
        (
            "empty",
            &|s| Ok(std::fs::write(s.index_path(DAY), b"")?),
            false,
        ),
        // A byte of the first chunk (zstd checksum).
        (
            "corrupt chunk",
            &|s| patch(&s.index_path(DAY), 20, &[0x5a, 0xa5]),
            false,
        ),
        // A byte of the hour table (tables checksum).
        (
            "corrupt tables",
            &|s| {
                patch(
                    &s.index_path(DAY),
                    -(wallet_days::FOOTER as i64) - 40,
                    &[0xff],
                )
            },
            false,
        ),
        (
            "index of another day",
            &|s| Ok(std::fs::copy(s.index_path(DAY + 1), s.index_path(DAY)).map(|_| ())?),
            false,
        ),
        // The repaired hour only goes the per-hour way.
        (
            "hour 8 repaired",
            &|s| rewrite_hour(s.dir(), DAY * 24 + 8, Some("repaired")),
            false,
        ),
        (
            "hour 3 repaired",
            &|s| rewrite_hour(s.dir(), DAY * 24 + 3, Some("repaired")),
            true,
        ),
        (
            "hour 9 removed",
            &|s| remove_hour(s.dir(), DAY * 24 + 9),
            true,
        ),
        // Recompression keeps the hours' revisions: the index stays valid.
        (
            "hour 8 recompressed",
            &|s| rewrite_hour(s.dir(), DAY * 24 + 8, None),
            true,
        ),
        // `index.sqlite` restored from a backup: another epoch than the
        // index's, lower or higher (equality only), or one a counter would
        // reach again by bumping (the index's minus one).
        (
            "store epoch below the index's (index.sqlite restored)",
            &|s| {
                let e = wallet_days::DayIndex::open(s.dir(), DAY)?
                    .unwrap()
                    .tables
                    .epoch;
                set_epoch(s, Some(&(e as i64).wrapping_sub(1).to_string()))
            },
            false,
        ),
        (
            "store epoch above the index's",
            &|s| {
                let e = wallet_days::DayIndex::open(s.dir(), DAY)?
                    .unwrap()
                    .tables
                    .epoch;
                set_epoch(s, Some(&(e as i64).wrapping_add(1).to_string()))
            },
            false,
        ),
        // Then a failed deletion bumps it: a counter would climb back to
        // the index's stamp; a fresh random value never does.
        (
            "store epoch below the index's, then bumped",
            &|s| {
                let e = wallet_days::DayIndex::open(s.dir(), DAY)?
                    .unwrap()
                    .tables
                    .epoch;
                set_epoch(s, Some(&(e as i64).wrapping_sub(1).to_string()))?;
                let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
                wallet_days::bump_epoch(&db)
            },
            false,
        ),
        ("epoch row removed", &|s| set_epoch(s, None), false),
        (
            "epoch row not a number",
            &|s| set_epoch(s, Some("not a number")),
            false,
        ),
        (
            "rebuilt after a repair",
            &|s| {
                rewrite_hour(s.dir(), DAY * 24 + 8, Some("repaired"))?;
                let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
                token_history::wallet_file::build_from_blocks(
                    &Store::open(s.dir())?,
                    DAY * 24 + 8,
                    1,
                )?
                .unwrap();
                assert!(
                    !s.index_path(DAY).exists(),
                    "a rebuilt wallets.t2 drops the index"
                );
                wallet_days::build(s.dir(), &db, DAY, false)?.unwrap();
                Ok(())
            },
            true,
        ),
    ];
    let template = DayStore::new()?;
    let checkable = index_use_checkable(
        template.dir(),
        "a_day_index_missing_stale_or_corrupt_is_not_used",
    );
    // Each change on its own copy: in parallel.
    each_parallel(&changes, |(what, change, serves)| {
        let s = template.copy()?;
        if checkable {
            assert!(used(s.dir(), &alice(), ReadOptions::default())?, "{what}");
        }
        change(&s)?;
        assert!(same_as_without_days(s.dir())? > 30, "{what}");
        if !serves {
            assert!(unused(s.dir(), &alice(), ReadOptions::default())?, "{what}");
        } else if checkable {
            assert!(used(s.dir(), &alice(), ReadOptions::default())?, "{what}");
        }
        Ok(())
    })
}

#[test]
fn a_day_index_changed_between_two_calls_is_checked_again() -> Result<()> {
    type Change<'a> = &'a (dyn Fn(&DayStore) -> Result<()> + Sync);
    let other = day_variant(&[ALICE_LATER])?;
    let other = other.dir.path();
    let changes: [(&str, Change); 6] = [
        // Same revision, another wallet set (alice now trades in hour 6,
        // where the index the reader has cached says she does not), the
        // index rebuilt: the read sees the hour.
        (SAME_REVISION, &|s| {
            reseal_from(s.dir(), other, ALICE_LATER, true, None)?;
            assert!(!s.index_path(DAY).exists());
            let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
            wallet_days::build(s.dir(), &db, DAY, false)?.unwrap();
            Ok(())
        }),
        ("index removed", &|s| {
            Ok(std::fs::remove_file(s.index_path(DAY))?)
        }),
        ("hour repaired", &|s| {
            rewrite_hour(s.dir(), DAY * 24 + 6, Some("repaired"))
        }),
        ("hour removed", &|s| remove_hour(s.dir(), DAY * 24 + 6)),
        ("index replaced", &|s| {
            std::fs::copy(s.index_path(DAY + 1), s.index_path(DAY))?;
            Ok(())
        }),
        ("index rebuilt", &|s| {
            let db = rusqlite::Connection::open(s.dir().join("index.sqlite"))?;
            rewrite_hour(s.dir(), DAY * 24 + 6, Some("repaired"))?;
            token_history::wallet_file::build_from_blocks(&Store::open(s.dir())?, DAY * 24 + 6, 1)?;
            wallet_days::build(s.dir(), &db, DAY, false)?.unwrap();
            Ok(())
        }),
    ];
    let template = DayStore::new()?;
    let cases: Vec<_> = changes
        .iter()
        .flat_map(|c| day_scopes().into_iter().map(move |scope| (c, scope)))
        .collect();
    // Each case on its own copy: in parallel.
    each_parallel(&cases, |((what, change), scope)| {
        let (what, scope) = (*what, scope.clone());
        {
            let s = template.copy()?;
            let dir = s.dir();
            let reader = ColumnsReader::open(dir, Live::Off)?.with_options(ReadOptions::default());
            let mut r = request(
                &scope,
                SideFilter::Any,
                DAY * 24 * H,
                (DAY + 1) * 24 * H,
                true,
                true,
            );
            // Two batches read, the day's index loaded.
            for _ in 0..2 {
                let Some(b) = reader.read_hour(&r).unwrap() else {
                    break;
                };
                r.after_hour = Some(b.hour);
            }
            change(&s)?;
            let alone = ColumnsReader::open(dir, Live::Off)?.with_options(per_hour());
            assert_eq!(
                exact(batches(&reader, r.clone())),
                exact(batches(&alone, r.clone())),
                "{what}, {scope:?}"
            );
            r.after_hour = None;
            let again = batches(&reader, r.clone());
            if what == SAME_REVISION && scope == Scope::Wallet(alice()) {
                // The hour the cached index said alice was absent from.
                let b = again.as_ref().unwrap();
                assert!(
                    b.iter()
                        .any(|b| b.hour == ALICE_LATER && !from_batch(b).is_empty()),
                    "alice's trades of hour 6"
                );
            }
            assert_eq!(
                exact(again),
                exact(batches(&alone, r)),
                "{what}, {scope:?}, again"
            );
        }
        Ok(())
    })
}

const SAME_REVISION: &str = "same revision, another wallet set, index rebuilt";

/// Without the test knob, hints go through the read queue's I/O threads: a
/// read uses the index once they served them (a fresh index is cached).
#[test]
fn a_day_index_is_used_once_the_read_queue_served_its_hints() -> Result<()> {
    let s = DayStore::new()?;
    if !index_use_checkable(
        s.dir(),
        "a_day_index_is_used_once_the_read_queue_served_its_hints",
    ) {
        return Ok(());
    }
    history_columns::testing::inline_day_hints(false);
    let used = (0..100).any(|_| {
        let used = skips_broken_hour(s.dir(), &alice(), ReadOptions::default()).unwrap();
        if !used {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        used
    });
    assert!(used, "the index was never used");
    assert!(same_as_without_days(s.dir())? > 40);
    history_columns::testing::inline_day_hints(true);
    Ok(())
}

#[test]
fn quote_price_sol_only_when_named() -> Result<()> {
    use funrun_proto::columns::{ReadRequest, column};
    let m = mint(7);
    let w = alice();
    let mut r0 = trade(&m, H0 * H + MIN, 1, &[("buy", &w, "100", "2")]);
    r0["quoteMint"] = USDC_MINT.into();
    r0["quoteDecimals"] = 6.into();
    r0["quotePriceSol"] = 0.00675.into();
    let r1 = trade(&m, H0 * H + 2 * MIN, 2, &[("sell", &w, "50", "1")]);
    let built = build(&BTreeMap::from([(H0, vec![r0, r1])]), 64, 64)?;

    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let base_req = ReadRequest {
        scope: Scope::Token(m),
        since_ms: H0 * H,
        until_ms: (H0 + 1) * H,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };

    // Default `columns: None` must NOT allocate or populate `quote_price_sol`.
    let b_default = reader.read_hour(&base_req).unwrap().unwrap();
    assert!(b_default.consistent());
    assert_eq!(b_default.len, 2);
    assert!(b_default.quote_price_sol.is_empty());

    // Explicitly naming `QUOTE_PRICE_SOL` populates the column with provider values / NaN.
    let mut named_req = base_req.clone();
    named_req.columns = Some(column::LINE | column::QUOTE_PRICE_SOL);
    let b_named = reader.read_hour(&named_req).unwrap().unwrap();
    assert!(b_named.consistent());
    assert_eq!(b_named.len, 2);
    assert_eq!(b_named.quote_price_sol.len(), 2);
    assert!((b_named.quote_price_sol[0] - 0.00675).abs() < 1e-12);
    assert!(b_named.quote_price_sol[1].is_nan());
    Ok(())
}

/// `tokenOwner`: the `recipient` (buy) / `source` (sell) the projection put
/// on a router trade's operation, as an address; `-1` without; only when
/// named, the same from a token read and a wallet read.
#[test]
fn token_owner_only_when_named() -> Result<()> {
    use funrun_proto::columns::{ReadRequest, column};
    let m = mint(8);
    let (router, owner) = (alice(), bob());
    let mut r0 = trade(&m, H0 * H + MIN, 1, &[("buy", &router, "100", "2")]);
    r0["breakdown"][0]["recipient"] = owner.clone().into();
    let mut r1 = trade(&m, H0 * H + 2 * MIN, 2, &[("sell", &router, "50", "1")]);
    r1["breakdown"][0]["source"] = owner.clone().into();
    let r2 = trade(&m, H0 * H + 3 * MIN, 3, &[("buy", &router, "5", "1")]);
    let built = build(&BTreeMap::from([(H0, vec![r0, r1, r2])]), 64, 64)?;
    let reader = ColumnsReader::open(built.dir.path(), Live::Off)?;
    let base = ReadRequest {
        scope: Scope::Token(m.clone()),
        since_ms: H0 * H,
        until_ms: (H0 + 1) * H,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: None,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    };
    let plain = reader.read_hour(&base).unwrap().unwrap();
    assert!(plain.consistent());
    assert!(plain.token_owner.is_empty());
    for scope in [Scope::Token(m), Scope::Wallet(router.clone())] {
        let mut named = base.clone();
        named.scope = scope;
        named.columns = Some(column::LINE | column::TRADER | column::TOKEN_OWNER);
        let b = reader.read_hour(&named).unwrap().unwrap();
        assert!(b.consistent());
        assert_eq!(b.len, 3);
        let name = |i: i32| (i >= 0).then(|| b.addresses[i as usize].as_str());
        let owners: Vec<_> = b.token_owner.iter().map(|&i| name(i)).collect();
        assert_eq!(owners, [Some(owner.as_str()), Some(owner.as_str()), None]);
        assert!(b.trader.iter().all(|&t| name(t) == Some(router.as_str())));
    }
    Ok(())
}
