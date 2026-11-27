//! Reads with `columns` (`ReadRequest::columns`): served from derived files
//! when every column is pre-decoded, from the blocks otherwise or when a
//! file is missing, stale or corrupt; the same batches either way, and the
//! same values as a read without `columns` (its batch kept to those
//! columns, `HourBatch::select`). The fixture is `compute.rs`'s: rejected
//! operations, tokens over several blocks, other quotes, creations,
//! migrations, trades filed in a neighbouring hour, an open hour.
mod support;
use anyhow::Result;
use funrun_proto::columns::{HourBatch, ReadError, Scope, SideFilter, column};
use history_columns::derived::{Builder, Built, Verified};
use history_columns::{ColumnsReader, Live, ReadOptions};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use support::*;
use token_history::serve::{
    open::OpenHours,
    ops::{SOL_MINT, USDC_MINT},
};

const H0: i64 = 500_000;
/// Sealed hours `H0..OPEN`, then one open hour.
const OPEN: i64 = H0 + 5;
const MIN: i64 = 60_000;

fn mint(i: u64) -> String {
    address("mint", i)
}
fn wallet(i: u64) -> String {
    address("wallet", i)
}

fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// A trade row (`trade`), quoted in `quote`.
fn row(m: &str, ts: i64, line: u64, quote: &str, ops: &[(&str, &str, &str, &str)]) -> Value {
    let mut r = trade(m, ts, line, ops);
    r["quoteMint"] = quote.into();
    if quote == USDC_MINT {
        r["quoteDecimals"] = 6.into();
    }
    r
}

/// The rows stored in `hour`. Mints: 0 busy (spans blocks), 1..=4 created
/// in the window (creator `wallet(10 + k)`, who buys at creation and sells
/// later), 5 quoted in USDC only, 6 in SOL and USDC, 7 quiet.
fn rows(hour: i64, journal: bool) -> Vec<Value> {
    let mut v = Vec::new();
    let mut line = 0u64;
    let mut push = |v: &mut Vec<Value>, mut r: Value| {
        if journal {
            r = live(r, line);
        } else {
            r["_archiveLine"] = line.into();
        }
        line += 1;
        v.push(r);
    };
    let k = (hour - H0) as u64;
    // A creation per sealed hour (mints 1..=4), in the hour's first minutes.
    if (1..=4).contains(&(k + 1)) && !journal {
        let m = mint(k + 1);
        let creator = wallet(10 + k + 1);
        let mut r = row(
            &m,
            hour * H + 30_000,
            0,
            SOL_MINT,
            &[("buy", &creator, "1000000", "0.5")],
        );
        r["action"] = "create".into();
        r["txSigner"] = creator.clone().into();
        r["pool"] = "pump".into();
        r["initialBuy"] = n("1000000");
        push(&mut v, r);
        // Snipers, seconds after the creation.
        for (j, w) in [wallet(20), wallet(21 + k % 2)].iter().enumerate() {
            let r = row(
                &m,
                hour * H + 38_000 + j as i64 * 4_000,
                0,
                SOL_MINT,
                &[("buy", w, "50000", "0.05")],
            );
            push(&mut v, r);
        }
    }
    for i in 0..120u64 {
        let ts = hour * H + 45_000 + i as i64 * 29_000 + (i as i64 % 7) * 13;
        let (m, quote) = match i % 12 {
            0..=4 => (mint(0), SOL_MINT),
            5 => (mint(1 + i % 4), SOL_MINT),
            6 => (mint(1 + (i / 12) % 4), SOL_MINT),
            7 => (mint(5), USDC_MINT),
            8 => (mint(6), if i % 24 == 8 { USDC_MINT } else { SOL_MINT }),
            9 => (mint(7), SOL_MINT),
            _ => (mint(i % 8), SOL_MINT),
        };
        let (a, b) = (wallet(i % 9), wallet((i * 7 + 3) % 9));
        let tok = format!("{}.{:06}", 1000 + i * 37, i * 101 % 1_000_000);
        let q = format!("0.{:09}", 1 + i * 7_919 % 999_999_999);
        let q2 = format!("{}.{:09}", i % 3, 17 * i + 1);
        let ops: Vec<(&str, &str, &str, &str)> = match i % 10 {
            0 => vec![("buy", &a, &tok, &q), ("sell", &b, "20", &q2)],
            1 => vec![("sell", &a, &tok, &q)],
            // Not exact at 6 decimals: rejected.
            2 if i % 20 == 2 => vec![("buy", &a, "1.0000001", "0.1")],
            // Not a trade: rejected for the token.
            3 if i % 30 == 3 => vec![("add", &a, "1", "1")],
            _ => vec![("buy", &b, &tok, &q)],
        };
        let mut r = row(&m, ts, 0, quote, &ops);
        if m == mint(7) {
            r["mayhemMode"] = true.into();
        }
        if i % 13 == 4 {
            r["pool"] = "pump".into();
            r.as_object_mut().unwrap().remove("poolId");
        }
        push(&mut v, r);
    }
    // The creators sell back part (mints 1 and 3) or most (2 and 4) of
    // their initial buy, minutes after creation.
    for c in 1..=4u64 {
        let created_hour = H0 + c as i64 - 1;
        if hour == created_hour && !journal {
            let amount = if c % 2 == 0 { "900000" } else { "100000" };
            let r = row(
                &mint(c),
                hour * H + 4 * MIN,
                0,
                SOL_MINT,
                &[("sell", &wallet(10 + c), amount, "0.4")],
            );
            push(&mut v, r);
        }
    }
    // A migration whose row carries a buy: a trade for a plain read (an
    // event, not a trade, for a read with events).
    let mut r = row(
        &mint(6),
        hour * H + 33 * MIN,
        0,
        SOL_MINT,
        &[("buy", &wallet(4), "11457801.717386", "4.982561036")],
    );
    r["action"] = "migrate".into();
    push(&mut v, r);
    // Filed here, timestamped in the neighbouring hours.
    push(
        &mut v,
        row(
            &mint(0),
            hour * H - 20_000,
            0,
            SOL_MINT,
            &[("buy", &wallet(1), "5", "0.25")],
        ),
    );
    push(
        &mut v,
        row(
            &mint(7),
            (hour + 1) * H + 5_000,
            0,
            SOL_MINT,
            &[("sell", &wallet(2), "7", "0.5")],
        ),
    );
    // A row with a big raw amount (exact sums beyond 2^53).
    push(
        &mut v,
        row(
            &mint(0),
            hour * H + 50 * MIN,
            0,
            SOL_MINT,
            &[("buy", &wallet(3), "9999999999.999999", "123.456789012")],
        ),
    );
    v
}

struct Fixture {
    _built: support::Built,
    dir: std::path::PathBuf,
    open: Arc<OpenHours>,
}

fn fixture() -> Result<Fixture> {
    let hours: BTreeMap<i64, Vec<Value>> = (H0..OPEN).map(|h| (h, rows(h, false))).collect();
    // Small blocks: mint 0 spans several in every hour.
    let built = build(&hours, 16, 64)?;
    let dir = built.dir.path().to_owned();
    append(&dir, OPEN, &rows(OPEN, true))?;
    set_rx(&dir, OPEN * H + 50 * MIN)?;
    order_file(&dir, H0 + 1)?;
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;
    Ok(Fixture {
        _built: built,
        dir,
        open,
    })
}

/// An on-chain order for `hour`: transactions in an order unlike the
/// provider's, some rows of abandoned blocks (`notFinalized`).
fn order_file(dir: &std::path::Path, hour: i64) -> Result<()> {
    use token_history::order::{RowOrder, flags, order_hour_dir, order_revision, write_order_file};
    let name = token_history::thp2::hour_name(hour * H);
    let rows = token_history::thp2::Store::open(dir)?
        .hour_files(hour)?
        .unwrap()
        .row
        .rows as u32;
    let orders: Vec<RowOrder> = (0..rows)
        .map(|r| RowOrder {
            flags: if r % 11 == 3 {
                flags::NOT_FINALIZED
            } else {
                flags::KNOWN | flags::BY_SIGNATURE
            },
            // Reversed within each group of 7 rows.
            tx: (r / 7) * 7 + (6 - r % 7),
            events: vec![1, 0],
        })
        .collect();
    let hdir = order_hour_dir(dir, &name);
    std::fs::create_dir_all(&hdir)?;
    write_order_file(
        &hdir,
        order_revision(&name, rows as u64, "fixture"),
        &orders,
        &[],
        &[],
        &json!({}),
    )?;
    Ok(())
}

const HOURS: std::ops::Range<i64> = H0..OPEN;

fn exact(r: Result<Vec<HourBatch>, ReadError>) -> Result<Vec<String>, ReadError> {
    r.map(|bs| {
        bs.iter()
            .map(|b| {
                assert!(b.consistent(), "{b:?}");
                serde_json::to_string(b).unwrap()
            })
            .collect()
    })
}

/// Column sets: pre-decoded ones (all, without `market.flags`, a backtest's
/// few, addresses only, none) and others (read from the blocks).
fn masks() -> Vec<u64> {
    use column::*;
    vec![
        FAST,
        FAST & !M_FLAGS,
        LINE | OP | TIME_MS | SIDE | QUOTE_RAW | TOKEN_RAW,
        TRADER | QUOTE_MINT | M_FLAGS,
        0,
        PRICE | LINE | OP | QUOTE_AMOUNT,
        POOL | M_SIGNER | M_FLAGS | MINT,
    ]
}

fn windows() -> Vec<(i64, i64)> {
    vec![
        ((H0 - 1) * H, (OPEN + 1) * H),
        (H0 * H, (H0 + 1) * H),
        (H0 * H + 20 * MIN, (H0 + 2) * H + 40 * MIN),
        ((H0 + 1) * H + 7 * MIN, (H0 + 1) * H + 8 * MIN),
        ((H0 + 3) * H, (OPEN + 1) * H),
    ]
}

fn scopes() -> Vec<Scope> {
    let mut v: Vec<Scope> = every_mint().into_iter().map(Scope::Token).collect();
    v.push(Scope::Token(address("mint", 99)));
    v.push(Scope::Wallet(wallet(1)));
    v.push(Scope::Wallet(wallet(4)));
    v
}

/// Every read with `columns` (scopes, sides, windows, partial or not,
/// column sets) gives the same batches (or error) from `with` as from
/// `without`, and as a read without `columns` kept to those columns.
/// Returns the reads that had batches.
fn same_reads(with: &ColumnsReader, without: &ColumnsReader) -> usize {
    let mut n = 0;
    for scope in scopes() {
        for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
            for (since, until) in windows() {
                for partial in [false, true] {
                    for mask in masks() {
                        let mut r = request(&scope, side, since, until, partial, false);
                        r.columns = Some(mask);
                        let a = exact(batches(with, r.clone()));
                        let b = exact(batches(without, r.clone()));
                        assert_eq!(a, b, "{r:?}");
                        let mut full = r.clone();
                        full.columns = None;
                        full.with_market = mask & column::MARKET != 0;
                        let c = exact(
                            batches(without, full)
                                .map(|bs| bs.into_iter().map(|b| b.select(mask)).collect()),
                        );
                        assert_eq!(a, c, "{r:?}");
                        if a.as_ref().is_ok_and(|v| !v.is_empty()) {
                            n += 1;
                        }
                    }
                }
            }
        }
    }
    n
}

fn readers(f: &Fixture) -> Result<(ColumnsReader, ColumnsReader)> {
    let with = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let without =
        ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?.with_options(ReadOptions {
            derived_reads: false,
            ..ReadOptions::default()
        });
    Ok((with, without))
}

/// Reads with pre-decoded columns come from the derived files, with the
/// same batches as from the blocks; files corrupt (a chunk, a page of
/// addresses), stale or missing are read from the blocks, same batches.
#[test]
fn columns_reads_from_derived_files_equal_reads_from_blocks() -> Result<()> {
    let f = fixture()?;
    let (with, without) = readers(&f)?;
    // No derived file yet: from the blocks.
    let n = same_reads(&with, &without);
    assert!(n > 300, "{n}");
    assert_eq!(with.derived_hours(), 0);
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
        assert_eq!(b.verify(h)?, Verified::Same, "hour {h}");
    }
    assert_eq!(same_reads(&with, &without), n);
    let used = with.derived_hours();
    assert!(used > 1000, "{used}");
    assert_eq!(without.derived_hours(), 0);
    // A whole-window read of the busiest token: every sealed hour from its file.
    let mut r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r.columns = Some(column::FAST);
    let before = with.derived_hours();
    let got = batches(&with, r.clone()).unwrap();
    assert!(
        got.iter()
            .all(|b| b.columns == Some(column::FAST) && b.market.is_some())
    );
    // `market.flags`: v4 recomputes chain bits even when hour H0 is cut by
    // the window, so every sealed hour comes from its derived file.
    assert_eq!(with.derived_hours() - before, HOURS.count() as u64);
    r.columns = Some(column::FAST & !column::M_FLAGS);
    let before = with.derived_hours();
    batches(&with, r).unwrap();
    assert_eq!(with.derived_hours() - before, HOURS.count() as u64);

    // Corrupt: chunk bytes (hour H0), a key byte (H0 + 3); stale (H0 + 1,
    // a new content hash); missing (H0 + 2).
    let name = |h: i64| token_history::thp2::hour_name(h * H);
    let file = |h: i64| f.dir.join("derived").join(name(h)).join("cols.t2");
    let flip = |h: i64, at: u64| -> Result<()> {
        let mut bytes = std::fs::read(file(h))?;
        bytes[at as usize] ^= 0x55;
        std::fs::write(file(h), bytes)?;
        Ok(())
    };
    // Every chunk of H0.
    let chunks_end = history_columns::derived::sections(&f.dir, &name(H0)).unwrap()[0].1;
    for at in (3..chunks_end).step_by(97) {
        flip(H0, at)?;
    }
    let keys = history_columns::derived::sections(&f.dir, &name(H0 + 3)).unwrap()[0];
    assert_eq!(keys.0, "keys");
    flip(H0 + 3, keys.1 + 5)?;
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    db.execute(
        "UPDATE hours SET content_hash=randomblob(32) WHERE hour=?1",
        [H0 + 1],
    )?;
    std::fs::remove_file(file(H0 + 2))?;
    let seen = history_columns::derived::CORRUPT_SEEN.load(std::sync::atomic::Ordering::Relaxed);
    // A new reader: nothing opened before the damage.
    let (with, without) = readers(&f)?;
    assert_eq!(same_reads(&with, &without), n);
    assert!(
        history_columns::derived::CORRUPT_SEEN.load(std::sync::atomic::Ordering::Relaxed)
            >= seen + 2
    );
    // Only H0 + 4 is still read from its file.
    let mut r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r.columns = Some(column::FAST & !column::M_FLAGS);
    let before = with.derived_hours();
    batches(&with, r).unwrap();
    assert_eq!(with.derived_hours() - before, 1);
    Ok(())
}

/// Reads with pre-decoded columns and the on-chain order (`withOrder`), the
/// transactions (`withTx`) or both come from the derived files, joined to
/// `order.t2` and `tx.t2` by row: the same batches as from the blocks, in an
/// hour with both files (`H0 + 1`, an order unlike the provider's) and in
/// hours without; `market.flags` with the order are read from the blocks.
#[test]
fn order_and_tx_reads_from_derived_files_equal_reads_from_blocks() -> Result<()> {
    let f = fixture()?;
    token_history::tx::derive_hour(&f.dir, H0 + 1)?.expect("tx.t2 from the order file");
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
    }
    let (with, without) = readers(&f)?;
    let (mut n, mut known_order, mut known_tx) = (0, 0, 0);
    for scope in every_mint().into_iter().map(Scope::Token) {
        for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
            for (since, until) in windows() {
                for mask in masks() {
                    for (order, tx) in [(true, false), (false, true), (true, true)] {
                        let mut r = request(&scope, side, since, until, true, false);
                        r.columns = Some(mask);
                        r.with_order = order;
                        r.with_tx = tx;
                        let a = exact(batches(&with, r.clone()));
                        let b = exact(batches(&without, r.clone()));
                        assert_eq!(a, b, "{r:?}");
                        for bt in batches(&with, r.clone()).unwrap_or_default() {
                            if let Some(o) = &bt.order {
                                known_order +=
                                    o.tx_index.iter().filter(|&&t| t != u32::MAX).count();
                            }
                            if let Some(t) = &bt.tx {
                                known_tx += t.id.iter().filter(|&&t| t != u32::MAX).count();
                            }
                        }
                        n += 1;
                    }
                }
            }
        }
    }
    assert!(n > 1000, "{n}");
    assert!(
        known_order > 50 && known_tx > 50,
        "{known_order} {known_tx}"
    );
    // Served from the files (a whole-window read of the busiest token).
    let mut r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r.columns = Some(column::FAST & !column::M_FLAGS);
    r.with_order = true;
    r.with_tx = true;
    let before = with.derived_hours();
    batches(&with, r.clone()).unwrap();
    assert_eq!(with.derived_hours() - before, HOURS.count() as u64);
    // `market.flags` with the order: from the blocks.
    r.columns = Some(column::FAST);
    let before = with.derived_hours();
    batches(&with, r).unwrap();
    assert_eq!(with.derived_hours(), before);
    Ok(())
}

/// A reader keeps the tails of many derived files with few of them open
/// (here one): a file closed since is opened again without reading its tail
/// only when it is the same file; rebuilt or changed in place, it is read
/// again (and a damaged one read from the blocks). Same batches throughout.
#[test]
fn derived_tails_kept_closed_are_reused_only_for_the_same_file() -> Result<()> {
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
    }
    let (with, without) = readers(&f)?;
    let with = with.with_derived_cache(1, 64 << 20);
    let mut r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r.columns = Some(column::FAST & !column::M_FLAGS);
    let expect = exact(batches(&without, r.clone()));
    let all = HOURS.count() as u64;
    for _ in 0..3 {
        let before = with.derived_hours();
        assert_eq!(exact(batches(&with, r.clone())), expect);
        assert_eq!(with.derived_hours() - before, all);
    }
    // Rebuilt (another file, same content): still read from it.
    assert!(matches!(b.build(H0 + 2, true)?, Built::Written(_)));
    let before = with.derived_hours();
    assert_eq!(exact(batches(&with, r.clone())), expect);
    assert_eq!(with.derived_hours() - before, all);
    // Changed in place (same inode): its tail read again, the damage seen.
    let file = f
        .dir
        .join("derived")
        .join(token_history::thp2::hour_name((H0 + 1) * H))
        .join("cols.t2");
    let mut bytes = std::fs::read(&file)?;
    let chunks_end =
        history_columns::derived::sections(&f.dir, &token_history::thp2::hour_name((H0 + 1) * H))
            .unwrap()[0]
            .1;
    for at in (3..chunks_end).step_by(97) {
        bytes[at as usize] ^= 0x55;
    }
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file)?
        .write_all_at(&bytes, 0)?;
    let before = with.derived_hours();
    assert_eq!(exact(batches(&with, r.clone())), expect);
    assert_eq!(with.derived_hours() - before, all - 1);
    // Tails kept within their bound: none (each read again), same batches.
    let tiny = readers(&f)?.0.with_derived_cache(1, 1);
    for _ in 0..2 {
        assert_eq!(exact(batches(&tiny, r.clone())), expect);
    }
    Ok(())
}

/// A read with `columns` holds those columns only, and its dictionary only
/// the addresses they name; without `columns` nothing changes.
#[test]
fn columns_reads_hold_the_columns_asked_for() -> Result<()> {
    let f = fixture()?;
    let (with, _) = readers(&f)?;
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        b.build(h, false)?;
    }
    let mut r = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H + H,
        true,
        false,
    );
    let full = batches(&with, r.clone()).unwrap();
    assert!(
        full.iter()
            .all(|b| b.columns.is_none() && b.price.len() == b.len)
    );
    r.columns = Some(column::TIME_MS | column::QUOTE_RAW | column::TRADER);
    let some = batches(&with, r).unwrap();
    assert_eq!(full.len(), some.len());
    for (a, b) in full.iter().zip(&some) {
        assert_eq!(b.len, a.len);
        assert_eq!(b.time_ms, a.time_ms);
        assert_eq!(b.quote_raw, a.quote_raw);
        assert!(b.line.is_empty() && b.price.is_empty() && b.mint.is_empty());
        assert!(b.market.is_none());
        let names = |x: &HourBatch| -> Vec<Option<String>> {
            x.trader
                .iter()
                .map(|&i| (i >= 0).then(|| x.addresses[i as usize].clone()))
                .collect()
        };
        assert_eq!(names(a), names(b));
        // Traders only: no mint, pool or quote in the dictionary.
        let used: std::collections::BTreeSet<i32> =
            b.trader.iter().copied().filter(|&i| i >= 0).collect();
        assert_eq!(used.len(), b.addresses.len());
    }
    Ok(())
}

fn every_mint() -> Vec<String> {
    (0..8).map(mint).collect()
}

// ---- volumeSearch and tokenTotals from the hours' summaries -----------------------

/// Every page of every search of `searches`, cursors followed, as JSON (or
/// the error), and every `/totals` of the fixture's tokens (with and
/// without `quote`).
fn search_and_totals(f: &Fixture) -> Vec<String> {
    use token_history::serve::query;
    let mut out = Vec::new();
    let s = token_history::thp2::Store::open(&f.dir).unwrap();
    let sec = |ms: i64| (ms / 1000).to_string();
    let mut searches: Vec<Vec<(&str, String)>> = Vec::new();
    for (since, until) in [
        (H0 * H, (H0 + 1) * H),
        (H0 * H + 20 * MIN, (H0 + 2) * H + 40 * MIN),
        ((H0 + 1) * H + 7 * MIN, (H0 + 1) * H + 8 * MIN),
        ((H0 - 2) * H, (H0 + 23) * H),
        (H0 * H, OPEN * H + H),
        ((H0 + 4) * H, OPEN * H + H),
    ] {
        for quote in [None, Some(USDC_MINT), Some("auto"), Some("unknown-quote")] {
            for (min, limit) in [(None, None), (Some("0.3"), Some("2")), (None, Some("1"))] {
                let mut p = vec![("since", sec(since)), ("until", sec(until))];
                if let Some(q) = quote {
                    p.push(("quote", q.into()));
                }
                if let Some(m) = min {
                    p.push(("min", m.into()));
                }
                if let Some(l) = limit {
                    p.push(("limit", l.into()));
                }
                searches.push(p);
            }
        }
    }
    for p in searches {
        let mut params: query::Params = p.iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
        params.insert("allowPartial".into(), "true".into());
        for _ in 0..50 {
            match query::volume_search_live(&s, f.open.as_ref(), &params) {
                Ok(v) => {
                    out.push(v.to_string());
                    match v["nextCursor"].as_str() {
                        Some(c) => {
                            params.insert("cursor".into(), c.into());
                        }
                        None => break,
                    }
                }
                Err(e) => {
                    out.push(format!("error {e:#}"));
                    break;
                }
            }
        }
    }
    let mut s = token_history::thp2::Store::open(&f.dir).unwrap();
    for m in every_mint().iter().chain([&address("mint", 99)]) {
        for quote in [None, Some("auto"), Some(USDC_MINT)] {
            let mut p = query::Params::new();
            if let Some(q) = quote {
                p.insert("quote".into(), q.into());
            }
            out.push(
                match query::token_totals_live(&mut s, f.open.as_ref(), m, &p) {
                    Ok(mut v) => {
                        // Times of the open hour's edge move with the clock.
                        v["asOfMs"] = Value::Null;
                        v["coverage"] = Value::Null;
                        v.to_string()
                    }
                    Err(e) => format!("error {e:#}"),
                },
            );
        }
    }
    out
}

/// `volumeSearch` (every page) and `/totals` answer the same from the
/// hours' summaries as from the index's rows and blocks; summaries corrupt,
/// stale or missing are read the old way, same answers.
#[test]
fn searches_and_totals_from_summaries_equal_reads_of_the_index() -> Result<()> {
    use std::sync::atomic::Ordering::Relaxed;
    use token_history::serve::query::SUMMARY_HOURS;
    let f = fixture()?;
    let before = search_and_totals(&f);
    assert!(before.iter().filter(|v| v.contains("\"items\":[{")).count() > 20);
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        b.build(h, false)?;
        assert!(matches!(b.build(h, false)?, Built::Current));
    }
    let used = SUMMARY_HOURS.load(Relaxed);
    let after = search_and_totals(&f);
    assert!(SUMMARY_HOURS.load(Relaxed) > used + 100);
    assert_eq!(before.len(), after.len());
    for (a, b) in before.iter().zip(&after) {
        assert_eq!(a, b);
    }
    // A summary rebuilt from a changed row would differ: the file is the row.
    let name = |h: i64| token_history::thp2::hour_name(h * H);
    let summary = |h: i64| f.dir.join("derived").join(name(h)).join("summary.t2");
    let mut bytes = std::fs::read(summary(H0))?;
    let n = bytes.len();
    bytes[n - 10] ^= 0x55;
    std::fs::write(summary(H0), bytes)?;
    std::fs::remove_file(summary(H0 + 2))?;
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    let has_hash: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('hours') WHERE name='content_hash')",
        [],
        |r| r.get(0),
    )?;
    if !has_hash {
        db.execute_batch("ALTER TABLE hours ADD COLUMN content_hash BLOB")?;
    }
    db.execute(
        "UPDATE hours SET content_hash=randomblob(32) WHERE hour=?1",
        [H0 + 1],
    )?;
    let seen = token_history::derived_summary::CORRUPT_SEEN.load(Relaxed);
    let damaged = search_and_totals(&f);
    assert!(token_history::derived_summary::CORRUPT_SEEN.load(Relaxed) > seen);
    for (a, b) in before.iter().zip(&damaged) {
        assert_eq!(a, b);
    }
    // Rebuilt: from the summaries again, same answers.
    for h in HOURS {
        b.build(h, false)?;
    }
    for (a, b) in before.iter().zip(&search_and_totals(&f)) {
        assert_eq!(a, b);
    }
    Ok(())
}

/// A derived file that cannot be opened now (here: no permission) is
/// `Unreadable`, not corrupt, and reads fall back to the blocks.
#[test]
fn an_unopenable_derived_file_is_unreadable_and_reads_use_the_blocks() -> Result<()> {
    use history_columns::derived::{DerivedHour, Unusable};
    use std::os::unix::fs::PermissionsExt;
    let f = fixture()?;
    let (with, without) = readers(&f)?;
    let n = same_reads(&with, &without);
    let mut b = Builder::open(&f.dir)?;
    b.build(H0, false)?;
    let name = token_history::thp2::hour_name(H0 * H);
    let p = history_columns::derived::path(&f.dir, &name);
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o000))?;
    if std::fs::File::open(&p).is_ok() {
        return Ok(()); // root ignores permissions
    }
    assert!(matches!(
        DerivedHour::open(&f.dir, &name),
        Err(Unusable::Unreadable(_))
    ));
    assert_eq!(same_reads(&with, &without), n);
    assert_eq!(with.derived_hours(), 0);
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644))?;
    Ok(())
}

/// A summary missing beside a current `cols.t2` makes the hour due (status
/// not current) and `build` rewrites the summary alone.
#[test]
fn a_missing_summary_is_due_and_rebuilt_alone() -> Result<()> {
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    assert!(matches!(b.build(H0, false)?, Built::Written(_)));
    assert!(matches!(b.status(H0)?, Some(Ok(()))));
    let name = token_history::thp2::hour_name(H0 * H);
    let summary = token_history::derived_summary::path(&f.dir, &name);
    let cols = history_columns::derived::path(&f.dir, &name);
    let cols_before = std::fs::metadata(&cols)?.modified()?;
    std::fs::remove_file(&summary)?;
    assert!(matches!(b.status(H0)?, Some(Err(_))));
    assert!(matches!(b.check_full(H0)?, Some(Err(_))));
    assert!(matches!(b.build(H0, false)?, Built::Current));
    assert!(summary.exists());
    assert_eq!(std::fs::metadata(&cols)?.modified()?, cols_before);
    assert!(matches!(b.status(H0)?, Some(Ok(()))));
    assert!(matches!(b.check_full(H0)?, Some(Ok(()))));
    Ok(())
}

/// Rich fixture with Pump.fun, PumpSwap (normal + inverted), negative virtual
/// reserves, pool/route fees, and every pool event kind (`create`, `migrate`
/// with and without buy, `createPool`, `add`, `remove`, `distributeFees`).
fn rich_rows(hour: i64, journal: bool) -> Vec<Value> {
    let mut v = Vec::new();
    let mut line = 0u64;
    let mut push = |v: &mut Vec<Value>, mut r: Value| {
        if journal {
            r = live(r, line);
        } else {
            r["_archiveLine"] = line.into();
        }
        line += 1;
        v.push(r);
    };
    let m0 = mint(0); // Pump.fun -> migrate -> PumpSwap
    let m1 = mint(1); // Inverted PumpSwap + negative virtual reserves + fees
    let m2 = mint(2); // Event-only in some blocks (create + add + remove + distributeFees)
    let p_curve0 = address("pool", 10);
    let p_amm0 = address("pool", 11);
    let p_inv1 = address("pool", 12);
    let p_amm2 = address("pool", 13);

    // m0: create with initial buy on Pump.fun
    {
        let mut r = row(
            &m0,
            hour * H + 10_000,
            0,
            SOL_MINT,
            &[("buy", &wallet(10), "1000000", "0.5")],
        );
        r["action"] = "create".into();
        r["pool"] = "pump".into();
        r["poolId"] = p_curve0.clone().into();
        r["txSigner"] = wallet(10).into();
        r["initialBuy"] = n("1000000");
        r["tokensInPool"] = n("792100000");
        r["quoteInPool"] = n("0.5");
        r["vTokensInBondingCurve"] = n("1072000000");
        r["vQuoteInBondingCurve"] = n("30.5");
        r["poolFeeRate"] = n("0.01");
        push(&mut v, r);
    }
    // m0: Pump.fun trades (multi-op and single-op) with exact flowing reserves
    let mut tok_res = 792_100_000.0f64;
    let mut quo_res = 0.5f64;
    let mut vt_res = 1_072_000_000.0f64;
    let mut vq_res = 30.5f64;
    for i in 0..18u64 {
        let ts = hour * H + 30_000 + i as i64 * 40_000;
        let is_buy = i % 3 != 1;
        let tok_d = 1000.0 + (i as f64) * 50.0;
        let quo_d = 0.05 + (i as f64) * 0.002;
        if is_buy {
            tok_res -= tok_d;
            quo_res += quo_d;
            vt_res -= tok_d;
            vq_res += quo_d;
        } else {
            tok_res += tok_d;
            quo_res -= quo_d;
            vt_res += tok_d;
            vq_res -= quo_d;
        }
        let mut r = row(
            &m0,
            ts,
            0,
            SOL_MINT,
            &[(
                if is_buy { "buy" } else { "sell" },
                &wallet(i % 6),
                &format!("{tok_d:.6}"),
                &format!("{quo_d:.9}"),
            )],
        );
        r["pool"] = "pump".into();
        r["poolId"] = p_curve0.clone().into();
        r["tokensInPool"] = n(&format!("{tok_res:.6}"));
        r["quoteInPool"] = n(&format!("{quo_res:.9}"));
        r["vTokensInBondingCurve"] = n(&format!("{vt_res:.6}"));
        r["vQuoteInBondingCurve"] = n(&format!("{vq_res:.9}"));
        r["poolFeeRate"] = n("0.01");
        r["solRouteFeeRate"] = n("0.0025");
        push(&mut v, r);
    }
    // m0: migrate carrying a buy op (trade when !withEvents, event when withEvents)
    {
        let mut r = row(
            &m0,
            hour * H + 20 * MIN,
            0,
            SOL_MINT,
            &[("buy", &wallet(3), "500000", "2.0")],
        );
        r["action"] = "migrate".into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_amm0.clone().into();
        r["tokensInPool"] = n("200000000");
        r["quoteInPool"] = n("85.0");
        r["virtualQuoteInPool"] = n("-0.012345");
        r["poolFeeRate"] = n("0.0025");
        push(&mut v, r);
    }
    // m0: PumpSwap trades with negative virtual quote reserve and fee changes
    for i in 0..16u64 {
        let ts = hour * H + 21 * MIN + i as i64 * 45_000;
        let (w1, w2, wi) = (wallet(1), wallet(2), wallet(i % 5));
        let ops: Vec<(&str, &str, &str, &str)> = if i % 4 == 0 {
            vec![
                ("buy", w1.as_str(), "10000", "0.1"),
                ("sell", w2.as_str(), "5000", "0.049"),
            ]
        } else {
            vec![(
                if i % 2 == 0 { "buy" } else { "sell" },
                wi.as_str(),
                "2500",
                "0.025",
            )]
        };
        let mut r = row(&m0, ts, 0, SOL_MINT, &ops);
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_amm0.clone().into();
        r["tokensInPool"] = n(&format!("{:.6}", 200_000_000.0 - i as f64 * 1000.0));
        r["quoteInPool"] = n(&format!("{:.9}", 85.0 + i as f64 * 0.02));
        r["virtualQuoteInPool"] = n(if i % 3 == 0 { "-0.005" } else { "0.002" });
        r["poolFeeRate"] = n(if i < 8 { "0.0025" } else { "0.003" });
        if i % 2 == 0 {
            r["solRouteFeeRate"] = n("0.001");
        }
        push(&mut v, r);
    }
    // m1: inverted PumpSwap pool (`virtualTokensInPool` present, no `virtualQuoteInPool`)
    // + createPool, add, remove events
    {
        let mut r = row(&m1, hour * H + 5 * MIN, 0, SOL_MINT, &[]);
        r["action"] = "createPool".into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_inv1.clone().into();
        r["tokensInPool"] = n("50000000");
        r["quoteInPool"] = n("10.0");
        r["virtualTokensInPool"] = n("0");
        r["poolFeeRate"] = n("0.003");
        push(&mut v, r);
    }
    for i in 0..14u64 {
        let ts = hour * H + 6 * MIN + i as i64 * 60_000;
        let mut r = row(
            &m1,
            ts,
            0,
            SOL_MINT,
            &[(
                if i % 2 == 0 { "buy" } else { "sell" },
                &wallet(i % 4),
                "10000",
                "0.05",
            )],
        );
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_inv1.clone().into();
        r["tokensInPool"] = n(&format!("{:.6}", 50_000_000.0 - i as f64 * 5000.0));
        r["quoteInPool"] = n(&format!("{:.9}", 10.0 + i as f64 * 0.05));
        r["virtualTokensInPool"] = n(if i % 3 == 0 { "-50" } else { "0" });
        r["poolFeeRate"] = n("0.003");
        push(&mut v, r);
    }
    // m1: add & remove liquidity events
    {
        let mut r = row(
            &m1,
            hour * H + 30 * MIN,
            0,
            SOL_MINT,
            &[("add", &wallet(7), "100000", "0.5")],
        );
        r["action"] = "add".into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_inv1.clone().into();
        r["tokensInPool"] = n("50100000");
        r["quoteInPool"] = n("11.2");
        r["virtualTokensInPool"] = n("0");
        push(&mut v, r);
    }
    {
        let mut r = row(
            &m1,
            hour * H + 35 * MIN,
            0,
            SOL_MINT,
            &[("remove", &wallet(7), "50000", "0.25")],
        );
        r["action"] = "remove".into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_inv1.clone().into();
        r["tokensInPool"] = n("50050000");
        r["quoteInPool"] = n("10.95");
        r["virtualTokensInPool"] = n("0");
        push(&mut v, r);
    }
    // m2: event-only rows (create without buy + distributeFees holders + creator)
    {
        let mut r = row(&m2, hour * H + 12 * MIN, 0, SOL_MINT, &[]);
        r["action"] = "create".into();
        r["pool"] = "pump".into();
        r["poolId"] = p_amm2.clone().into();
        r["txSigner"] = wallet(12).into();
        push(&mut v, r);
    }
    {
        let mut r = row(&m2, hour * H + 40 * MIN, 0, SOL_MINT, &[]);
        r["action"] = "distributeFees".into();
        r["type"] = "holders".into();
        r["feeMint"] = SOL_MINT.into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_amm2.clone().into();
        r["recipients"] = json!({ wallet(1): { "amount": n("0.123456789") } });
        push(&mut v, r);
    }
    // A distribution paid in the token itself: its quote is the token
    // (address 0 of the batch, not a second entry).
    {
        let mut r = row(&m2, hour * H + 45 * MIN, 0, SOL_MINT, &[]);
        r["action"] = "distributeFees".into();
        r["type"] = "holders".into();
        r["feeMint"] = m2.clone().into();
        r["pool"] = "pump-amm".into();
        r["poolId"] = p_amm2.clone().into();
        r["recipients"] = json!({ wallet(2): { "amount": n("12.5") } });
        push(&mut v, r);
    }
    v
}

/// Equivalence for v4 fast path (`marketColumns: "listed"`, `withEvents`,
/// `withOrder`, `FAST_V4` columns) across tokens, sides, windows, and corrupt
/// file fallback.
#[test]
fn v4_market_events_order_reads_equal_reads_from_blocks() -> Result<()> {
    let hours: BTreeMap<i64, Vec<Value>> = (H0..H0 + 3).map(|h| (h, rich_rows(h, false))).collect();
    let built = build(&hours, 8, 64)?;
    let dir = built.dir.path().to_owned();
    append(&dir, H0 + 3, &rich_rows(H0 + 3, true))?;
    set_rx(&dir, (H0 + 3) * H + 50 * MIN)?;
    // Reorder transactions in H0 and H0 + 1 via order.t2.
    order_file(&dir, H0)?;
    order_file(&dir, H0 + 1)?;
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;

    let mut builder = Builder::open(&dir)?;
    for h in H0..H0 + 3 {
        assert!(matches!(builder.build(h, false)?, Built::Written(_)));
        assert_eq!(builder.verify(h)?, Verified::Same, "hour {h}");
    }

    let with = ColumnsReader::open(&dir, Live::Shared(open.clone()))?;
    let without =
        ColumnsReader::open(&dir, Live::Shared(open.clone()))?.with_options(ReadOptions {
            derived_reads: false,
            ..ReadOptions::default()
        });

    // Exact zyrkv2 column list + subsets + non-fast fallback.
    let zyrkv2_cols = column::LINE
        | column::OP
        | column::SLOT
        | column::TIME_MS
        | column::SIDE
        | column::PROTOCOL
        | column::MINT
        | column::TRADER
        | column::QUOTE_MINT
        | column::TOKEN_RAW
        | column::QUOTE_RAW
        | column::POOL
        | column::M_FLAGS
        | column::M_EVENT
        | column::M_TOKEN_RESERVE
        | column::M_QUOTE_RESERVE
        | column::M_VIRTUAL_TOKEN_RESERVE
        | column::M_VIRTUAL_QUOTE_RESERVE
        | column::M_VIRTUAL_TOKEN_RESERVE_SIGNED
        | column::M_VIRTUAL_QUOTE_RESERVE_SIGNED
        | column::M_POOL_FEE_BPS
        | column::M_ROUTE_FEE_BPS;
    let col_sets = [
        zyrkv2_cols,
        column::FAST | column::FAST_V4,
        column::TIME_MS | column::SIDE | column::POOL | column::M_EVENT | column::M_FLAGS,
        column::LINE | column::M_VIRTUAL_QUOTE_RESERVE_SIGNED | column::M_POOL_FEE_BPS,
        column::TIME_MS | column::SIDE,
        0,
        // Non-fast column: must fall back to blocks and still match byte-for-byte.
        zyrkv2_cols | column::M_SIGNER,
    ];
    let wins = [
        (H0 * H, (H0 + 4) * H),
        (H0 * H + 7 * MIN, (H0 + 2) * H + 25 * MIN),
        (H0 * H + 15 * MIN, H0 * H + 38 * MIN),
        ((H0 + 1) * H - 60_000, (H0 + 3) * H + 30 * MIN),
    ];
    let mut fast_hits = 0u64;
    for m in [mint(0), mint(1), mint(2), address("mint", 99)] {
        for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
            for &(since, until) in &wins {
                for &with_events in &[false, true] {
                    for &with_order in &[false, true] {
                        for &listed in &[false, true] {
                            for &cols in &col_sets {
                                let mut r = request(
                                    &Scope::Token(m.clone()),
                                    side,
                                    since,
                                    until,
                                    true,
                                    false,
                                );
                                r.with_events = with_events;
                                r.with_market = with_events;
                                r.with_order = with_order;
                                r.columns = Some(cols);
                                r.market_columns_listed = listed;

                                let before = with.derived_hours();
                                let a = exact(batches(&with, r.clone()));
                                let used = with.derived_hours() - before;
                                let b = exact(batches(&without, r.clone()));
                                assert_eq!(a, b, "mismatch for {r:?}");
                                assert_eq!(without.derived_hours(), 0);
                                if r.fast() {
                                    fast_hits += used;
                                } else {
                                    assert_eq!(used, 0, "non-fast read used derived: {r:?}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    assert!(
        fast_hits > 500,
        "expected many fast v4 hits, got {fast_hits}"
    );

    // Verify default behaviour (`market_columns_listed: false`) with `with_events`
    // still returns ALL `column::MARKET` columns and never uses derived files.
    let mut r_legacy = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        (H0 + 3) * H,
        true,
        false,
    );
    r_legacy.with_events = true;
    r_legacy.with_market = true;
    r_legacy.with_order = true;
    r_legacy.columns = Some(zyrkv2_cols);
    r_legacy.market_columns_listed = false;
    let before = with.derived_hours();
    let legacy_batches = batches(&with, r_legacy.clone()).unwrap();
    assert_eq!(with.derived_hours(), before);
    assert!(
        legacy_batches
            .iter()
            .all(|b| b.columns == Some(zyrkv2_cols | column::MARKET))
    );

    // Same query with `market_columns_listed: true`: served from v4 cols.t2,
    // returns ONLY the listed market columns (no signer/priorityFee/etc.).
    r_legacy.market_columns_listed = true;
    let before = with.derived_hours();
    let fast_batches = batches(&with, r_legacy.clone()).unwrap();
    assert_eq!(with.derived_hours() - before, 3);
    assert!(fast_batches.iter().all(|b| {
        b.columns == Some(zyrkv2_cols)
            && b.market.as_ref().is_some_and(|m| m.signer.is_empty())
            && b.order.is_some()
    }));

    // Corrupt every chunk of H0's v4 file: fallback to blocks still matches byte-for-byte.
    let name = token_history::thp2::hour_name(H0 * H);
    let fpath = history_columns::derived::path(&dir, &name);
    let chunks_end = history_columns::derived::sections(&dir, &name).unwrap()[0].1;
    let mut bytes = std::fs::read(&fpath)?;
    for at in (3..chunks_end).step_by(97) {
        bytes[at as usize] ^= 0x55;
    }
    std::fs::write(&fpath, bytes)?;
    let fresh = ColumnsReader::open(&dir, Live::Shared(open.clone()))?;
    assert_eq!(
        exact(batches(&fresh, r_legacy.clone())),
        exact(batches(&without, r_legacy))
    );
    // H0 fell back, H0+1 and H0+2 came from v4 cols.t2.
    assert_eq!(fresh.derived_hours(), 2);
    Ok(())
}

/// Old v3 `cols.t2` files keep working for v3 fast reads, fall back to blocks
/// for v4 features (`withEvents`, `withOrder`, `FAST_V4`), and are reported
/// stale and upgraded to v4 by `Builder`.
#[test]
fn old_v3_files_keep_working_and_upgrade_to_v4() -> Result<()> {
    use history_columns::derived::Unusable;
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        assert!(matches!(b.build_v3(h)?, Built::Written(_)));
        // Builder reports v3 as stale ("version"), ready to be rebuilt.
        assert!(matches!(
            b.status(h)?,
            Some(Err(Unusable::Stale("version")))
        ));
        assert!(matches!(
            b.check_full(h)?,
            Some(Err(Unusable::Stale("version")))
        ));
    }

    let (with, without) = readers(&f)?;
    // 1. Existing v3 fast read (no `with_*`, `column::FAST & !M_FLAGS`): still uses v3 files.
    let mut r_v3 = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r_v3.columns = Some(column::FAST & !column::M_FLAGS);
    let before = with.derived_hours();
    assert_eq!(
        exact(batches(&with, r_v3.clone())),
        exact(batches(&without, r_v3))
    );
    assert_eq!(with.derived_hours() - before, HOURS.count() as u64);

    // 2. v4 read (`withEvents` + `withOrder` + `FAST_V4` + `market_columns_listed`):
    // falls back to blocks on v3 files, byte-identical result.
    let mut r_v4 = request(
        &Scope::Token(mint(0)),
        SideFilter::Any,
        H0 * H,
        OPEN * H,
        true,
        false,
    );
    r_v4.with_events = true;
    r_v4.with_market = true;
    r_v4.with_order = true;
    r_v4.columns = Some(column::FAST | column::FAST_V4);
    r_v4.market_columns_listed = true;
    let before = with.derived_hours();
    assert_eq!(
        exact(batches(&with, r_v4.clone())),
        exact(batches(&without, r_v4.clone()))
    );
    assert_eq!(with.derived_hours(), before);

    // 3. Normal `Builder::build(h, false)` upgrades v3 -> v4.
    for h in HOURS {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
        assert!(matches!(b.status(h)?, Some(Ok(()))));
        assert!(matches!(b.check_full(h)?, Some(Ok(()))));
        assert_eq!(b.verify(h)?, Verified::Same, "hour {h}");
    }

    // 4. Fresh reader now serves the v4 read from v4 `cols.t2`!
    let (with2, _) = readers(&f)?;
    let before = with2.derived_hours();
    assert_eq!(
        exact(batches(&with2, r_v4.clone())),
        exact(batches(&without, r_v4))
    );
    assert_eq!(with2.derived_hours() - before, HOURS.count() as u64);
    Ok(())
}

/// `tokenTotals` and `tokenInfo` through a reader (its pooled connections)
/// answer as a store opened for the call: repeated (work counters start at
/// zero each call), interleaved with reads, and after the index changed.
#[test]
fn totals_and_info_on_pooled_connections_equal_a_fresh_store() -> Result<()> {
    use funrun_proto::columns::HistoryReader;
    use token_history::serve::query;
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let fresh = |m: &str, quote: Option<&str>| -> Vec<String> {
        let mut s = token_history::thp2::Store::open(&f.dir).unwrap();
        let mut p = query::Params::new();
        if let Some(q) = quote {
            p.insert("quote".into(), q.into());
        }
        let t = query::token_totals_live(&mut s, f.open.as_ref(), m, &p);
        let mut s = token_history::thp2::Store::open(&f.dir).unwrap();
        let i = query::token_info_live(&mut s, f.open.as_ref(), m);
        [t, i]
            .into_iter()
            .map(|v| match v {
                Ok(v) => v.to_string(),
                Err(e) => format!("error {e:#}"),
            })
            .collect()
    };
    let pooled = |m: &str, quote: Option<&str>| -> Vec<String> {
        [reader.token_totals(m, quote), reader.token_info(m)]
            .into_iter()
            .map(|v| match v {
                Ok(v) => v.to_string(),
                Err(e) => format!("error {}", e.message),
            })
            .collect()
    };
    let check = || {
        for m in every_mint().iter().chain([&address("mint", 99)]) {
            for quote in [None, Some(SOL_MINT), Some(USDC_MINT)] {
                assert_eq!(pooled(m, quote), fresh(m, quote), "{m} {quote:?}");
            }
        }
    };
    for _ in 0..3 {
        check();
        // A read in between, on the same connections.
        let mut r = request(
            &Scope::Token(mint(0)),
            SideFilter::Any,
            H0 * H,
            OPEN * H,
            true,
            false,
        );
        r.columns = Some(column::FAST);
        batches(&reader, r).unwrap();
    }
    // The index changes (a new `data_version` for the pooled connections).
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    db.execute("DELETE FROM hours WHERE hour=?1", [H0 + 2])?;
    check();
    Ok(())
}

// ---- tokenTradesMany: every token's batches, hour by hour -------------------------

use funrun_proto::many::{ManyBatch, ManyCursor, ManyRequest, ManyToken};

thread_local! {
    /// `ManyCursor::ahead_limit` of the reads of `many`.
    static AHEAD: std::cell::Cell<u64> = const { std::cell::Cell::new(funrun_proto::many::AHEAD_BYTES) };
}

/// Every batch of a `tokenTradesMany` read.
fn many(reader: &ColumnsReader, req: ManyRequest) -> Result<Vec<ManyBatch>, ReadError> {
    let mut c = ManyCursor::new(req)?;
    c.ahead_limit = AHEAD.with(|a| a.get());
    let mut out = Vec::new();
    while let Some(b) = c.next_batch(reader)? {
        out.push(b);
    }
    // Done: nothing more.
    assert!(c.next_batch(reader)?.is_none());
    Ok(out)
}

/// The read of `req` gives, for every token, the batches of its own
/// `tokenTrades` read (or an error when one of them fails, with one of
/// their codes), in increasing hour then token order. Returns the batches.
fn same_many(reader: &ColumnsReader, req: &ManyRequest) -> usize {
    let own: Vec<Result<Vec<String>, ReadError>> = (0..req.tokens.len())
        .map(|i| exact(batches(reader, req.request(i, None))))
        .collect();
    let got = many(reader, req.clone());
    let codes: Vec<&str> = own
        .iter()
        .filter_map(|r| r.as_ref().err().map(|e| e.code.as_str()))
        .collect();
    if !codes.is_empty() {
        let e = got.expect_err("an error when a token's read fails");
        assert!(
            codes.contains(&e.code.as_str()),
            "{e:?} vs {codes:?} {req:?}"
        );
        return 0;
    }
    let got = got.unwrap_or_else(|e| panic!("{e:?} {req:?}"));
    for w in got.windows(2) {
        assert!(
            (w[0].batch.hour, w[0].token) < (w[1].batch.hour, w[1].token),
            "order {req:?}"
        );
    }
    for (i, own) in own.iter().enumerate() {
        let mine: Vec<HourBatch> = got
            .iter()
            .filter(|b| b.token == i)
            .map(|b| b.batch.clone())
            .collect();
        assert_eq!(
            &exact(Ok(mine)).unwrap(),
            own.as_ref().unwrap(),
            "token {i} {req:?}"
        );
    }
    got.len()
}

fn many_request(tokens: Vec<ManyToken>, side: SideFilter, partial: bool, mask: u64) -> ManyRequest {
    ManyRequest {
        tokens,
        side,
        allow_partial: partial,
        with_signatures: false,
        with_market: false,
        with_events: false,
        with_order: false,
        with_tx: false,
        columns: Some(mask),
    }
}

/// Token lists: every mint (and an unknown one) over one window, a few in
/// another order, a mint twice with different windows, every mint each
/// over its own window.
fn token_lists() -> Vec<Vec<ManyToken>> {
    let tok = |m: String, (since_ms, until_ms): (i64, i64)| ManyToken {
        mint: m,
        since_ms,
        until_ms,
    };
    let ws = windows();
    let mut out = Vec::new();
    for &w in &ws {
        let mut all: Vec<ManyToken> = every_mint().into_iter().map(|m| tok(m, w)).collect();
        all.push(tok(address("mint", 99), w));
        out.push(all);
    }
    out.push(vec![
        tok(mint(6), ws[0]),
        tok(mint(0), ws[2]),
        tok(mint(3), ws[1]),
        tok(mint(0), ws[4]),
        tok(mint(0), ws[2]),
    ]);
    out.push(
        every_mint()
            .into_iter()
            .enumerate()
            .map(|(i, m)| tok(m, ws[i % ws.len()]))
            .collect(),
    );
    // Enough tokens for the plan's index prewarm (16 or more).
    out.push(
        (0..24)
            .map(|i| tok(mint(i % 8), ws[(i as usize / 8 + i as usize) % ws.len()]))
            .collect(),
    );
    out
}

/// Every token list, side, partial or not, column set (pre-decoded or
/// not, with `signalFlags`): the batches of each token's own read.
fn same_many_reads(reader: &ColumnsReader) -> usize {
    let mut n = 0;
    let mut sets = masks();
    sets.push(column::LINE | column::OP | column::SIGNAL_FLAGS | column::TIME_MS);
    for tokens in token_lists() {
        for side in [SideFilter::Any, SideFilter::Buy, SideFilter::Sell] {
            for partial in [false, true] {
                for &mask in &sets {
                    n += same_many(reader, &many_request(tokens.clone(), side, partial, mask));
                }
            }
        }
    }
    n
}

/// `tokenTradesMany` gives each token the batches of its own read: before
/// the derived files are built, from them (in groups of every size), and
/// once some are corrupt, stale or missing.
#[test]
fn token_trades_many_equals_each_tokens_own_read() -> Result<()> {
    let f = fixture()?;
    let (with, without) = readers(&f)?;
    let n = same_many_reads(&with);
    assert!(n > 1000, "{n}");
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        b.build(h, false)?;
    }
    let before = with.derived_hours();
    assert_eq!(same_many_reads(&with), n);
    assert!(with.derived_hours() - before > 1000);
    assert_eq!(same_many_reads(&without), n);
    // Groups of one token each.
    let one = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?.with_many_group_trades(1);
    assert_eq!(same_many_reads(&one), n);
    // A coverage gap in a sealed hour: its hour is incomplete (an empty
    // batch for a token without trades there, with `allowPartial`).
    {
        let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
        db.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS gaps(from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, reason TEXT NOT NULL);
             INSERT INTO gaps VALUES ({}, {}, 'test');",
            (H0 + 2) * H + 10 * MIN,
            (H0 + 2) * H + 11 * MIN
        ))?;
        let (with, _) = readers(&f)?;
        let gapped = same_many_reads(&with);
        assert!(gapped > 500, "{gapped}");
        db.execute_batch("DELETE FROM gaps WHERE reason='test'")?;
    }
    // Damaged files: as in `columns_reads_from_derived_files_equal_reads_from_blocks`.
    let name = |h: i64| token_history::thp2::hour_name(h * H);
    let file = |h: i64| f.dir.join("derived").join(name(h)).join("cols.t2");
    let flip = |h: i64, at: u64| -> Result<()> {
        let mut bytes = std::fs::read(file(h))?;
        bytes[at as usize] ^= 0x55;
        std::fs::write(file(h), bytes)?;
        Ok(())
    };
    let chunks_end = history_columns::derived::sections(&f.dir, &name(H0)).unwrap()[0].1;
    for at in (3..chunks_end).step_by(97) {
        flip(H0, at)?;
    }
    let keys = history_columns::derived::sections(&f.dir, &name(H0 + 3)).unwrap()[0];
    flip(H0 + 3, keys.1 + 5)?;
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    db.execute(
        "UPDATE hours SET content_hash=randomblob(32) WHERE hour=?1",
        [H0 + 1],
    )?;
    std::fs::remove_file(file(H0 + 2))?;
    let (with, _) = readers(&f)?;
    assert_eq!(same_many_reads(&with), n);
    Ok(())
}

/// Reads merged per token (columns not pre-decoded) keeping no batch read
/// ahead, or a few: the batches of each token's own read all the same.
#[test]
fn token_trades_many_merged_reads_within_their_ahead_bytes() -> Result<()> {
    let f = fixture()?;
    let (with, _) = readers(&f)?;
    let mask = column::PRICE | column::LINE | column::OP | column::QUOTE_AMOUNT;
    for limit in [0, 2 << 10] {
        AHEAD.with(|a| a.set(limit));
        let mut n = 0;
        for tokens in token_lists() {
            for partial in [false, true] {
                n += same_many(
                    &with,
                    &many_request(tokens.clone(), SideFilter::Any, partial, mask),
                );
            }
        }
        assert!(n > 100, "{n}");
    }
    Ok(())
}

/// An hour sealed again between the plan and its read (the same trades in
/// other blocks, its derived file rebuilt): its blocks as planned name
/// other chunks now, so each token's own read reads it; every token's
/// batches stay those of its own read.
#[test]
fn token_trades_many_reads_an_hour_sealed_again_since_its_plan() -> Result<()> {
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        b.build(h, false)?;
    }
    // The same trades, in blocks of another size.
    let hours: BTreeMap<i64, Vec<Value>> = (H0..OPEN).map(|h| (h, rows(h, false))).collect();
    let other = build(&hours, 5, 64)?;
    let blocks = |d: &std::path::Path| -> Result<u64> {
        Ok(token_history::thp2::Store::open(d)?
            .hour_files(H0 + 2)?
            .unwrap()
            .row
            .blocks)
    };
    assert_ne!(blocks(&f.dir)?, blocks(other.dir.path())?);
    let (with, _) = readers(&f)?;
    let ws = windows();
    let tokens: Vec<ManyToken> = every_mint()
        .into_iter()
        .map(|m| ManyToken {
            mint: m,
            since_ms: ws[0].0,
            until_ms: ws[0].1,
        })
        .collect();
    for mask in [column::FAST, column::FAST & !column::M_FLAGS] {
        let req = many_request(tokens.clone(), SideFilter::Any, true, mask);
        let mut c = ManyCursor::new(req.clone()).unwrap();
        let mut got = Vec::new();
        // Planned; the hours before H0 + 2 read.
        while let Some(b) = c.next_batch(&with).unwrap() {
            let h = b.batch.hour;
            got.push(b);
            if h > H0 {
                break;
            }
        }
        reseal_from(
            &f.dir,
            other.dir.path(),
            H0 + 2,
            true,
            Some(&format!("again {mask}")),
        )?;
        assert!(matches!(
            Builder::open(&f.dir)?.build(H0 + 2, false)?,
            Built::Written(_)
        ));
        while let Some(b) = c.next_batch(&with).unwrap() {
            got.push(b);
        }
        assert!(got.iter().any(|b| b.batch.hour == H0 + 2));
        for i in 0..req.tokens.len() {
            let own = exact(batches(&with, req.request(i, None))).unwrap();
            let mine: Vec<HourBatch> = got
                .iter()
                .filter(|b| b.token == i)
                .map(|b| b.batch.clone())
                .collect();
            assert_eq!(exact(Ok(mine)).unwrap(), own, "token {i} mask {mask}");
        }
    }
    Ok(())
}

/// Bad requests: no token, too many, an invalid window.
#[test]
fn token_trades_many_checks_its_request() -> Result<()> {
    let f = fixture()?;
    let (with, _) = readers(&f)?;
    let tok = |since_ms, until_ms| ManyToken {
        mint: mint(0),
        since_ms,
        until_ms,
    };
    let code = |tokens| {
        many(
            &with,
            many_request(tokens, SideFilter::Any, true, column::FAST),
        )
        .unwrap_err()
        .code
    };
    assert_eq!(code(vec![]), "invalid_argument");
    assert_eq!(
        code(vec![
            tok(H0 * H, OPEN * H);
            funrun_proto::many::MAX_TOKENS + 1
        ]),
        "invalid_argument"
    );
    assert_eq!(
        code(vec![tok(H0 * H, OPEN * H), tok(5, 5)]),
        "invalid_window"
    );
    Ok(())
}

// ---- `line` / `op` asked or not: same trades, same order ---------------------

/// Column sets that ask `line` only, `op` only, neither or both, each over a
/// backtest's few columns and over zyrkv2's (market columns listed). A
/// reader that skips the provider-order sort or keys trades on columns not
/// asked would lose or reorder trades in some of them.
fn line_op_masks() -> Vec<u64> {
    use column::*;
    let few = TIME_MS | SIDE | TOKEN_RAW | QUOTE_RAW;
    let wide = SLOT
        | TIME_MS
        | SIDE
        | PROTOCOL
        | MINT
        | TRADER
        | QUOTE_MINT
        | TOKEN_RAW
        | QUOTE_RAW
        | POOL
        | M_FLAGS
        | M_EVENT
        | M_TOKEN_RESERVE
        | M_QUOTE_RESERVE
        | M_VIRTUAL_TOKEN_RESERVE
        | M_VIRTUAL_QUOTE_RESERVE
        | M_VIRTUAL_TOKEN_RESERVE_SIGNED
        | M_VIRTUAL_QUOTE_RESERVE_SIGNED
        | M_POOL_FEE_BPS
        | M_ROUTE_FEE_BPS;
    let mut v = Vec::new();
    for base in [few, wide, 0] {
        for lo in [0, LINE, OP, LINE | OP] {
            v.push(base | lo);
        }
    }
    v
}

/// `tokenTrades` and `tokenTradesMany` of every mint of `mints`, with and
/// without `withEvents`, each column set of [`line_op_masks`]: from the
/// derived files (`with`) the same batches as from the blocks (`without`),
/// rows, order and fields. Returns the hours `with` read from derived files.
fn line_op_reads(
    with: &ColumnsReader,
    without: &ColumnsReader,
    mints: &[String],
    wins: &[(i64, i64)],
) -> u64 {
    let before = with.derived_hours();
    let mut rows = 0usize;
    for &with_events in &[false, true] {
        for &mask in &line_op_masks() {
            for m in mints {
                for side in [SideFilter::Any, SideFilter::Sell] {
                    for &(since, until) in wins {
                        let mut r =
                            request(&Scope::Token(m.clone()), side, since, until, true, false);
                        r.with_events = with_events;
                        r.with_market = with_events;
                        r.columns = Some(mask);
                        r.market_columns_listed = true;
                        let a = exact(batches(with, r.clone()));
                        let b = exact(batches(without, r.clone()));
                        assert_eq!(a, b, "tokenTrades {r:?}");
                        rows += batches(without, r).map_or(0, |bs| bs.iter().map(|b| b.len).sum());
                    }
                }
            }
            for side in [SideFilter::Any, SideFilter::Buy] {
                for w in 0..wins.len() {
                    let tokens: Vec<ManyToken> = mints
                        .iter()
                        .enumerate()
                        .map(|(i, m)| ManyToken {
                            mint: m.clone(),
                            since_ms: wins[(w + i) % wins.len()].0,
                            until_ms: wins[(w + i) % wins.len()].1,
                        })
                        .collect();
                    let mut req = many_request(tokens, side, true, mask);
                    req.with_events = with_events;
                    req.with_market = with_events;
                    let got = many(with, req.clone());
                    // Each token's own read, from the blocks.
                    let own: Vec<_> = (0..req.tokens.len())
                        .map(|i| exact(batches(without, req.request(i, None))))
                        .collect();
                    if let Some(e) = own.iter().find_map(|o| o.as_ref().err()) {
                        assert_eq!(got.err().map(|g| g.code), Some(e.code.clone()), "{req:?}");
                        continue;
                    }
                    let got = got.unwrap_or_else(|e| panic!("{e:?} {req:?}"));
                    for (i, own) in own.iter().enumerate() {
                        let mine: Vec<HourBatch> = got
                            .iter()
                            .filter(|b| b.token == i)
                            .map(|b| b.batch.clone())
                            .collect();
                        assert_eq!(
                            &exact(Ok(mine)).unwrap(),
                            own.as_ref().unwrap(),
                            "tokenTradesMany token {i} {req:?}"
                        );
                    }
                }
            }
        }
    }
    assert!(rows > 1000, "{rows}");
    with.derived_hours() - before
}

/// Asking `line` alone, `op` alone, neither or both changes no trade, nor
/// their order, of `tokenTrades` and `tokenTradesMany`, with or without
/// `withEvents`: on tokens over several blocks an hour (with an on-chain
/// order file), and on pool events, migrations and inverted pools.
#[test]
fn line_and_op_asked_or_not_keep_every_trade_in_order() -> Result<()> {
    // Mint 0 spans several blocks an hour; H0 + 1 has an order file.
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    for h in HOURS {
        b.build(h, false)?;
    }
    let (with, without) = readers(&f)?;
    let used = line_op_reads(&with, &without, &every_mint(), &windows());
    assert!(used > 500, "{used}");
    assert_eq!(without.derived_hours(), 0);

    // Market events, a migration, an inverted pool, order files.
    let hours: BTreeMap<i64, Vec<Value>> = (H0..H0 + 3).map(|h| (h, rich_rows(h, false))).collect();
    let built = build(&hours, 8, 64)?;
    let dir = built.dir.path().to_owned();
    append(&dir, H0 + 3, &rich_rows(H0 + 3, true))?;
    set_rx(&dir, (H0 + 3) * H + 50 * MIN)?;
    order_file(&dir, H0)?;
    order_file(&dir, H0 + 1)?;
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;
    let mut b = Builder::open(&dir)?;
    for h in H0..H0 + 3 {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
    }
    let with = ColumnsReader::open(&dir, Live::Shared(open.clone()))?;
    let without = ColumnsReader::open(&dir, Live::Shared(open))?.with_options(ReadOptions {
        derived_reads: false,
        ..ReadOptions::default()
    });
    let wins = [
        (H0 * H, (H0 + 4) * H),
        (H0 * H + 7 * MIN, (H0 + 2) * H + 25 * MIN),
        ((H0 + 1) * H - MIN, (H0 + 3) * H + 30 * MIN),
    ];
    let used = line_op_reads(&with, &without, &[mint(0), mint(1), mint(2)], &wins);
    assert!(used > 100, "{used}");

    // Provider lines not in the order the blocks file the rows: a token's
    // runs, each in provider order, do not follow one another in it (as
    // archives re-cut by token give), so only the sort puts them in order.
    let hours: BTreeMap<i64, Vec<Value>> = (H0..H0 + 3)
        .map(|h| {
            let mut v = rows(h, false);
            let n = v.len() as u64;
            for (i, r) in v.iter_mut().enumerate() {
                // A permutation of 0..n (n is not a multiple of 7).
                assert!(!n.is_multiple_of(7));
                r["_archiveLine"] = ((i as u64 * 7 + 3) % n).into();
            }
            (h, v)
        })
        .collect();
    let built = build(&hours, 8, 64)?;
    let dir = built.dir.path().to_owned();
    order_file(&dir, H0 + 1)?;
    let mut b = Builder::open(&dir)?;
    for h in H0..H0 + 3 {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
        assert_eq!(b.verify(h)?, Verified::Same, "hour {h}");
    }
    let open = Arc::new(OpenHours::new());
    let with = ColumnsReader::open(&dir, Live::Shared(open.clone()))?;
    let without = ColumnsReader::open(&dir, Live::Shared(open))?.with_options(ReadOptions {
        derived_reads: false,
        ..ReadOptions::default()
    });
    let wins = [
        (H0 * H, (H0 + 3) * H),
        (H0 * H + 20 * MIN, (H0 + 2) * H + 40 * MIN),
    ];
    let used = line_op_reads(&with, &without, &every_mint(), &wins);
    assert!(used > 100, "{used}");
    Ok(())
}
