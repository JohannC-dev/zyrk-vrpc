//! Token snapshots (`token_snap`, `thp2-snapshots`) against the same
//! computation done over `ctx.data` reads: each token read as a function
//! would (`read_hour`, `withEvents` for its creation, `withOrder` for its
//! sequence), its rows recomputed from scratch for every prefix, written
//! apart from the builder. The store: tokens created over several hours,
//! a token dormant for hours (and its state dropped and rebuilt), one
//! created before the store, one without initial buy, one quoted in USDC,
//! trades in two quotes, curve and AMM trades, rows filed in a neighbouring
//! hour (time going back), several rows per slot with an `order.t2` that
//! reverses them, rejected operations, a missing hour and a gap. Then the
//! same with every token's state dropped each hour, after restarts, after
//! an hour is resealed, and through `HistoryReader::token_snapshots`.
mod snapref;
mod support;
use anyhow::Result;
use funrun_proto::columns::HistoryReader;
use funrun_proto::compute::Column;
use history_columns::token_snap::{self, Dumped, F, NF, build::Builder};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use snapref::*;
use std::collections::{BTreeMap, BTreeSet};
use support::*;
use token_history::serve::ops::{SOL_MINT, USDC_MINT};

const H0: i64 = 600_000;
const MIN: i64 = 60_000;
/// Stored hours (H0 + 5 is missing).
const HOURS: [i64; 8] = [H0, H0 + 1, H0 + 2, H0 + 3, H0 + 4, H0 + 6, H0 + 7, H0 + 8];

fn mint(i: u64) -> String {
    address("snapmint", i)
}
fn wallet(i: u64) -> String {
    address("snapwallet", i)
}
fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}

/// A trade row: curve (`pumpfun`) or AMM, quoted in `quote`, its slot from
/// its time (rows within a minute share one).
fn row(m: &str, ts: i64, quote: &str, curve: bool, ops: &[(&str, &str, &str, &str)]) -> Value {
    let mut r = trade(m, ts, 0, ops);
    r["quoteMint"] = quote.into();
    if quote == USDC_MINT {
        r["quoteDecimals"] = 6.into();
    }
    if curve {
        r["pool"] = "pump".into();
        r.as_object_mut().unwrap().remove("poolId");
    }
    r["block"] = (400_000_000 + ts / 60_000).into();
    r
}

fn create(m: &str, ts: i64, creator: &str, buy: Option<&str>) -> Value {
    let ops: Vec<(&str, &str, &str, &str)> = match buy {
        Some(t) => vec![("buy", creator, t, "0.5")],
        None => vec![],
    };
    let mut r = row(m, ts, SOL_MINT, true, &ops);
    r["action"] = "create".into();
    r["txSigner"] = creator.into();
    if let Some(b) = buy {
        r["initialBuy"] = n(b);
    }
    r
}

/// Rows of `hour`. Mints: 0 created at H0 (curve then AMM after 40 min,
/// some USDC trades), 1 created at H0 + 1 then dormant until H0 + 6, 2
/// created before the store (no create row), 3 created at H0 + 2 without
/// initial buy (first trade at 3 min), 4 created at H0 + 3 in USDC only, 5
/// created at H0 and dead 3 minutes later.
fn rows(hour: i64) -> Vec<Value> {
    let k = hour - H0;
    let base = hour * H;
    let mut v = Vec::new();
    let mut rng = (hour as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    if k == 0 {
        v.push(create(
            &mint(0),
            base + 30_000,
            &wallet(100),
            Some("30000000"),
        ));
        // Mint 5 lives 3 minutes.
        v.push(create(
            &mint(5),
            base + 10 * MIN,
            &wallet(105),
            Some("1000"),
        ));
        for j in 1..=3 {
            v.push(row(
                &mint(5),
                base + (10 + j) * MIN,
                SOL_MINT,
                true,
                &[("buy", &wallet(30 + j as u64), "77", "0.001")],
            ));
        }
    }
    if k == 1 {
        v.push(create(
            &mint(1),
            base + 10 * MIN,
            &wallet(101),
            Some("1000000"),
        ));
    }
    if k == 2 {
        v.push(create(&mint(3), base + 5 * MIN, &wallet(103), None));
    }
    if k == 3 {
        let mut r = create(&mint(4), base + 2 * MIN, &wallet(104), Some("2000000"));
        r["quoteMint"] = USDC_MINT.into();
        r["quoteDecimals"] = 6.into();
        v.push(r);
    }
    let amount = |x: u64| format!("{}.{:06}", 1 + x % 900_000, x % 1_000_000);
    let quote = |x: u64| format!("0.{:09}", 1 + x % 999_999_999);
    for i in 0..140u64 {
        let ts = base + 40_000 + i as i64 * 25_000 + (next() % 9_000) as i64;
        let (m, q, curve) = match i % 10 {
            0..=3 => (
                mint(0),
                if i % 17 == 3 { USDC_MINT } else { SOL_MINT },
                ts < H0 * H + 40 * MIN,
            ),
            4 if k == 1 && ts < base + 25 * MIN => continue,
            4 if k == 1 || k == 6 || k == 8 => (mint(1), SOL_MINT, true),
            5 => (mint(2), SOL_MINT, false),
            6 if k >= 2 && ts > H0 * H + 2 * H + 8 * MIN => (mint(3), SOL_MINT, true),
            7 if k >= 3 => (mint(4), USDC_MINT, true),
            _ => (mint(0), SOL_MINT, false),
        };
        let w = wallet(next() % 12);
        let side = if next() % 3 == 0 { "sell" } else { "buy" };
        let a = amount(next());
        let qa = if q == USDC_MINT {
            format!("{}.{:06}", next() % 50, next() % 1_000_000)
        } else {
            quote(next())
        };
        let mut ops = vec![(side, w.as_str(), a.as_str(), qa.as_str())];
        let w2 = wallet(next() % 12);
        if i % 13 == 5 {
            ops.push((
                "sell",
                w2.as_str(),
                "17",
                if q == USDC_MINT {
                    "0.000123"
                } else {
                    "0.000000123"
                },
            ));
        }
        // Not exact at 6 decimals: rejected for the token.
        if i % 29 == 7 {
            ops = vec![("buy", w.as_str(), "1.0000001", "0.1")];
        }
        v.push(row(&m, ts, q, curve, &ops));
    }
    // Creators sell, minutes after their creation.
    if k == 0 {
        v.push(row(
            &mint(0),
            base + 4 * MIN,
            SOL_MINT,
            true,
            &[("sell", &wallet(100), "10000000", "0.2")],
        ));
        v.push(row(
            &mint(0),
            base + 50 * MIN,
            SOL_MINT,
            false,
            &[("sell", &wallet(100), "5000000", "0.1")],
        ));
    }
    if k == 1 {
        // Mint 1 lives 15 minutes, then sleeps until H0 + 6.
        for j in 0..6 {
            let w = wallet(20 + j);
            v.push(row(
                &mint(1),
                base + 10 * MIN + 20_000 + j as i64 * 150_000,
                SOL_MINT,
                true,
                &[(
                    if j % 3 == 2 { "sell" } else { "buy" },
                    &w,
                    "123.456789",
                    "0.01",
                )],
            ));
        }
        v.push(row(
            &mint(1),
            base + 12 * MIN,
            SOL_MINT,
            true,
            &[("sell", &wallet(101), "400000", "0.3")],
        ));
    }
    if k == 2 {
        v.push(row(
            &mint(3),
            base + 8 * MIN,
            SOL_MINT,
            true,
            &[("buy", &wallet(7), "5000", "0.005")],
        ));
    }
    // Filed here, timestamped in the previous hour (sequence time stays).
    if k > 0 {
        v.push(row(
            &mint(0),
            base - 20_000,
            SOL_MINT,
            false,
            &[("buy", &wallet(3), "5", "0.25")],
        ));
    }
    // A big amount (exact beyond 2^53).
    v.push(row(
        &mint(0),
        base + 51 * MIN,
        SOL_MINT,
        false,
        &[("buy", &wallet(4), "9999999999.999999", "123.456789012")],
    ));
    for (line, r) in v.iter_mut().enumerate() {
        r["_archiveLine"] = (line as u64).into();
    }
    v
}

/// An on-chain order for `hour`: transactions reversed within groups of 5
/// rows (rows of one slot change order).
fn order_file(dir: &std::path::Path, hour: i64) -> Result<()> {
    order_file_with(dir, hour, 5)
}

/// Transactions reversed within groups of `group` rows.
fn order_file_with(dir: &std::path::Path, hour: i64, group: u32) -> Result<()> {
    use token_history::order::{RowOrder, flags, order_hour_dir, order_revision, write_order_file};
    let name = token_history::thp2::hour_name(hour * H);
    let rows = token_history::thp2::Store::open(dir)?
        .hour_files(hour)?
        .unwrap()
        .row
        .rows as u32;
    let orders: Vec<RowOrder> = (0..rows)
        .map(|r| RowOrder {
            flags: flags::KNOWN | flags::BY_SIGNATURE,
            tx: (r / group) * group + (group - 1 - r % group),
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

fn store() -> Result<Built> {
    *WINDOW.lock().unwrap() = ((H0 - 2) * H, (H0 + 12) * H);
    let hours: BTreeMap<i64, Vec<Value>> = HOURS.iter().map(|&h| (h, rows(h))).collect();
    let built = build_on_disk(&hours, 16, 64)?;
    let dir = built.dir.path();
    // Every hour but the first (and H0 + 2, given one later) has its order.
    for h in HOURS.into_iter().filter(|&h| h != H0 && h != H0 + 2) {
        order_file(dir, h)?;
    }
    gap(dir, (H0 + 7) * H + 10 * MIN, (H0 + 7) * H + 12 * MIN)?;
    Ok(built)
}

fn bad_hours(dir: &std::path::Path) -> BTreeSet<i64> {
    let mut bad: BTreeSet<i64> = (H0..=H0 + 8).filter(|h| !HOURS.contains(h)).collect();
    let _ = dir;
    bad.insert(H0 + 7);
    bad
}

fn every_mint() -> Vec<String> {
    (0..6).map(mint).collect()
}

fn built(dir: &std::path::Path) -> BTreeMap<(i64, String), Dumped> {
    token_snap::dump(dir)
        .unwrap()
        .0
        .into_iter()
        .map(|d| ((d.hour, d.mint.clone()), d))
        .collect()
}

fn fill(dir: &std::path::Path, idle: i64, max: u64) -> Result<(Builder, u64)> {
    let mut b = Builder::open(dir)?;
    b.idle_hours = idle;
    let st = b.pass(i64::MAX / 4, max, &mut |_| {})?;
    Ok((b, st.built))
}

fn compare(
    want: &BTreeMap<(i64, String), Dumped>,
    got: &BTreeMap<(i64, String), Dumped>,
    what: &str,
) {
    for (k, w) in want {
        let g = got
            .get(k)
            .unwrap_or_else(|| panic!("{what}: no rows for {k:?}"));
        assert_eq!(g.created, w.created, "{what} {k:?}: created");
        assert_eq!(g.quote, w.quote, "{what} {k:?}: quote");
        assert_eq!(
            (g.quote_decimals, g.token_decimals),
            (w.quote_decimals, w.token_decimals),
            "{what} {k:?}"
        );
        assert_eq!(
            g.rows.len(),
            w.rows.len(),
            "{what} {k:?}: rows {:?} vs {:?}",
            g.rows,
            w.rows
        );
        for (i, (a, b)) in g.rows.iter().zip(&w.rows).enumerate() {
            for f in 0..NF {
                assert_eq!(a[f], b[f], "{what} {k:?} row {i} field {f}: {a:?} vs {b:?}");
            }
        }
    }
    let extra: Vec<_> = got.keys().filter(|k| !want.contains_key(*k)).collect();
    assert!(extra.is_empty(), "{what}: unexpected rows {extra:?}");
}

#[test]
fn snapshots_equal_the_same_computation_over_token_reads() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let want = expected(&reader, &every_mint(), &bad_hours(dir));
    // Something of each case is there.
    assert!(
        want.keys().any(|(h, m)| *m == mint(1) && *h == H0 + 6),
        "mint 1 wakes up"
    );
    assert!(
        !want.keys().any(|(_, m)| *m == mint(2)),
        "mint 2 was created before the store"
    );
    assert!(
        want.values().any(|d| d.rows.iter().any(|r| r[F::SPAN] > 3)),
        "ages crossed at once"
    );
    assert!(
        want.values()
            .any(|d| d.rows.iter().any(|r| r[F::OTHER_QUOTE] > 0))
    );
    assert!(
        want.values()
            .any(|d| d.rows.iter().any(|r| r[F::SKIPPED] > 0))
    );
    assert!(want.values().any(|d| {
        d.rows
            .iter()
            .any(|r| r[F::MIGRATED] > 0 && r[F::CURVE_END] > 0)
    }));
    assert!(
        want.values()
            .any(|d| d.rows.iter().any(|r| r[F::CREATOR_FIRST_SELL] > 0))
    );
    assert!(
        want.values()
            .any(|d| d.rows.iter().any(|r| r[F::FLAGS] == 1))
    );
    assert!(want.values().any(|d| d.quote.as_deref() == Some(USDC_MINT)));
    // Built without and with derived columns, state kept or dropped every
    // hour (rebuilt from token reads), with restarts.
    let (_, n) = fill(dir, 1000, u64::MAX)?;
    assert_eq!(n, HOURS.len() as u64);
    compare(&want, &built(dir), "kept");
    std::fs::remove_file(dir.join("derived/snap-manifest.t2"))?;
    let (_, n) = fill(dir, 0, u64::MAX)?;
    assert_eq!(n, HOURS.len() as u64);
    compare(&want, &built(dir), "dropped every hour");
    {
        let mut d = history_columns::derived::Builder::open(dir)?;
        for h in HOURS {
            d.build(h, false)?;
        }
    }
    std::fs::remove_file(dir.join("derived/snap-manifest.t2"))?;
    for _ in 0..HOURS.len() {
        // A new process each hour: nothing kept in memory.
        fill(dir, 6, 1)?;
    }
    compare(&want, &built(dir), "derived columns, restarted every hour");
    // Current: nothing to do.
    assert_eq!(fill(dir, 6, u64::MAX)?.1, 0);
    Ok(())
}

#[test]
fn a_changed_hour_rebuilds_it_and_every_later_one() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    let (mut b, _) = fill(dir, 6, u64::MAX)?;
    let before = token_snap::dump(dir)?.0.len();
    // A new order for H0 + 2: that hour and the later ones are built again,
    // the state of the builder before it dropped.
    order_file(dir, H0 + 2)?;
    // Until then, readers stop before it (its files and the later ones
    // were built with the order before).
    let r = snapshots(
        &ColumnsReader::open(dir, Live::Off)?,
        json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}, "latest": true}),
        0,
    )
    .unwrap();
    assert_eq!(r.coverage["snapshotsUntilMs"], json!((H0 + 2) * H));
    assert!(!r.complete);
    let st = b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    assert_eq!(st.built, 6);
    assert_eq!(
        st.rebuilt_from.as_deref(),
        Some(token_history::thp2::hour_name((H0 + 2) * H).as_str())
    );
    let reader = ColumnsReader::open(dir, Live::Off)?;
    compare(
        &expected(&reader, &every_mint(), &bad_hours(dir)),
        &built(dir),
        "new order",
    );
    assert_eq!(token_snap::dump(dir)?.0.len(), before);
    // A resealed hour (new revision): readers stop before it until rebuilt.
    let src = store()?;
    reseal_from(dir, src.dir.path(), H0 + 3, true, Some("again"))?;
    let (got, _) = token_snap::dump(dir)?;
    assert!(got.iter().all(|d| d.hour < H0 + 3));
    let r = snapshots(
        &reader,
        json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}}),
        0,
    )
    .unwrap();
    assert_eq!(r.coverage["snapshotsUntilMs"], json!((H0 + 3) * H));
    assert!(!r.complete);
    b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    compare(
        &expected(&reader, &every_mint(), &bad_hours(dir)),
        &built(dir),
        "resealed",
    );
    // A removed hour in the middle: files after it are not used.
    rusqlite::Connection::open(dir.join("index.sqlite"))?
        .execute("DELETE FROM hours WHERE hour=?1", [H0 + 4])?;
    assert!(token_snap::dump(dir)?.0.iter().all(|d| d.hour < H0 + 4));
    Ok(())
}

/// `HistoryReader::token_snapshots` of a query, never stopped.
fn snapshots(
    reader: &ColumnsReader,
    q: Value,
    now: i64,
) -> Result<funrun_proto::compute::ComputeResult, funrun_proto::columns::ReadError> {
    let q = funrun_proto::snapshots::parse(&q, now).unwrap();
    funrun_proto::snapshots::Control::free(|c| reader.token_snapshots(&q, c))
}

fn col<'a>(r: &'a funrun_proto::compute::ComputeResult, n: &str) -> &'a Column {
    &r.columns.iter().find(|c| c.0 == n).unwrap().1
}
fn f64s(r: &funrun_proto::compute::ComputeResult, n: &str) -> Vec<f64> {
    match col(r, n) {
        Column::F64(v) => v.clone(),
        _ => panic!("{n}"),
    }
}
fn texts(r: &funrun_proto::compute::ComputeResult, n: &str) -> Vec<Option<String>> {
    match col(r, n) {
        Column::Text(v) => v.clone(),
        _ => panic!("{n}"),
    }
}

#[test]
fn reads_give_the_rows_at_the_ages_asked() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    fill(dir, 6, u64::MAX)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let want = expected(&reader, &every_mint(), &bad_hours(dir));
    let q = |v: Value| snapshots(&reader, v, (H0 + 9) * H).unwrap();
    // Every age of every token created in the window, as the rows say.
    let r = q(json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}}));
    assert!(r.complete);
    let mut ages: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for d in want.values() {
        for row in &d.rows {
            if row[F::KIND] > 0 {
                let first = row[F::KIND] as u32 - 1;
                for k in first..=first + row[F::SPAN] as u32 {
                    ages.entry(d.mint.clone())
                        .or_default()
                        .push(snapref::ages()[k as usize] as f64);
                }
            }
        }
    }
    let tok = texts(&r, "token");
    let age = f64s(&r, "ageMs");
    let mut got: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for i in 0..r.length {
        got.entry(tok[i].clone().unwrap()).or_default().push(age[i]);
    }
    assert_eq!(got, ages);
    // One age, and the latest state: the last end-of-hour row.
    let r = q(
        json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}, "ages": [300000], "latest": true}),
    );
    let (tok, kind, buys) = (texts(&r, "token"), texts(&r, "kind"), f64s(&r, "buys"));
    for m in every_mint() {
        let Some(last) = want
            .iter()
            .filter(|(k, _)| k.1 == m)
            .map(|x| x.1)
            .next_back()
        else {
            continue;
        };
        let i = (0..r.length)
            .find(|&i| tok[i].as_deref() == Some(&m) && kind[i].as_deref() == Some("latest"))
            .unwrap();
        assert_eq!(buys[i], last.rows.last().unwrap()[F::BUYS] as f64);
        let at5: Vec<usize> = (0..r.length)
            .filter(|&i| tok[i].as_deref() == Some(&m) && kind[i].as_deref() == Some("age"))
            .collect();
        assert!(at5.len() <= 1);
    }
    let creators = texts(&r, "creator");
    let i = tok
        .iter()
        .position(|t| t.as_deref() == Some(mint(0).as_str()))
        .unwrap();
    assert_eq!(creators[i].as_deref(), Some(wallet(100).as_str()));
    // Ages a token did not live to: its last state, carried.
    let r = q(
        json!({"mints": [mint(5)], "ages": [60000, 300000, 3600000], "carry": true, "latest": true}),
    );
    let kinds: Vec<_> = texts(&r, "kind").into_iter().map(Option::unwrap).collect();
    assert_eq!(kinds, ["age", "final", "final", "latest"]);
    let buys = f64s(&r, "buys");
    // At 1 min: the initial buy only (the trade at exactly 1 min is after).
    assert_eq!((buys[0], buys[1], buys[2], buys[3]), (1.0, 4.0, 4.0, 4.0));
    let r = q(json!({"mints": [mint(5)], "ages": [60000, 300000]}));
    assert_eq!(r.length, 1);
    // Given mints, and a creator's tokens.
    let r = q(json!({"mints": [mint(1), mint(2)], "ages": [60000, 9000000]}));
    assert!(
        texts(&r, "token")
            .iter()
            .all(|t| t.as_deref() == Some(mint(1).as_str()))
    );
    assert_eq!(f64s(&r, "ageMs"), vec![60000.0, 9000000.0]);
    let r = q(json!({"creator": wallet(101)}));
    assert_eq!(texts(&r, "token"), vec![Some(mint(1))]);
    assert_eq!(texts(&r, "kind"), vec![Some("latest".into())]);
    let first_sell = f64s(&r, "creatorFirstSellMs")[0];
    // The sequence time of its sell (at 12 min, after a later trade of
    // its slot in the on-chain order).
    let last = want
        .iter()
        .filter(|(k, _)| k.1 == mint(1))
        .next_back()
        .unwrap()
        .1;
    let u = last.rows.last().unwrap()[F::CREATOR_FIRST_SELL];
    let age = ((u - 1) >> 1) as i64 ^ -(((u - 1) & 1) as i64);
    assert_eq!(first_sell, (last.created + age) as f64);
    assert!(first_sell >= ((H0 + 1) * H + 12 * MIN) as f64);
    let r = q(json!({"creator": wallet(103), "ages": [60000]}));
    // Mint 3: its 1 min state is empty (first trade at 3 min).
    assert_eq!(r.length, 2);
    assert_eq!(f64s(&r, "buys")[0], 0.0);
    assert!(f64s(&r, "buys")[1] > 0.0);
    Ok(())
}

fn window_query(latest: bool) -> Value {
    json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}, "latest": latest})
}

/// An `order.t2` written again with the same content (a late copy, a
/// rewrite) rebuilds nothing; one with another content stops the readers
/// at its hour and rebuilds from it.
#[test]
fn the_same_order_written_again_rebuilds_nothing() -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let s = store()?;
    let dir = s.dir.path();
    let (mut b, _) = fill(dir, 6, u64::MAX)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let before = snapshots(&reader, window_query(true), 0).unwrap();
    let path = token_history::order::order_path(dir, &token_history::thp2::hour_name((H0 + 3) * H));
    let ino = std::fs::metadata(&path)?.ino();
    order_file(dir, H0 + 3)?;
    assert_ne!(std::fs::metadata(&path)?.ino(), ino, "a new file");
    let r = snapshots(&reader, window_query(true), 0).unwrap();
    assert!(r.complete);
    assert_eq!(r.to_json()["columns"], before.to_json()["columns"]);
    let st = b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    assert_eq!((st.built, st.rebuilt_from), (0, None));
    // A new process too (the manifest now holds the new file's metadata).
    assert_eq!(fill(dir, 6, u64::MAX)?.1, 0);
    // Another order: readers stop at its hour until it is rebuilt.
    order_file_with(dir, H0 + 3, 3)?;
    let r = snapshots(&reader, window_query(true), 0).unwrap();
    assert_eq!(r.coverage["snapshotsUntilMs"], json!((H0 + 3) * H));
    assert!(!r.complete);
    let st = b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    assert_eq!(st.built, 5);
    compare(
        &expected(&reader, &every_mint(), &bad_hours(dir)),
        &built(dir),
        "another order",
    );
    Ok(())
}

/// A file missing (a rebuild racing, derived files removed before the
/// index) ends the hours served there: no row of it or later, and the
/// answer says so.
#[test]
fn a_missing_file_ends_the_hours_served() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    fill(dir, 6, u64::MAX)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let all = snapshots(&reader, window_query(true), 0).unwrap();
    assert!(all.complete);
    let name = token_history::thp2::hour_name((H0 + 4) * H);
    std::fs::remove_file(dir.join("derived").join(&name).join(token_snap::FILE))?;
    let r = snapshots(&reader, window_query(true), 0).unwrap();
    assert_eq!(r.coverage["snapshotsUntilMs"], json!((H0 + 4) * H));
    assert!(!r.complete);
    // Mint 1's rows of H0 + 6 are not given: its latest state is the one
    // of H0 + 1.
    let at = |r: &funrun_proto::compute::ComputeResult| {
        let (tok, kind, asof) = (texts(r, "token"), texts(r, "kind"), f64s(r, "asOfMs"));
        (0..r.length)
            .find(|&i| {
                tok[i].as_deref() == Some(mint(1).as_str()) && kind[i].as_deref() == Some("latest")
            })
            .map(|i| asof[i])
            .unwrap()
    };
    assert!(at(&all) >= ((H0 + 6) * H) as f64);
    assert!(at(&r) < ((H0 + 2) * H) as f64);
    assert!(
        f64s(&r, "asOfMs")
            .iter()
            .all(|&t| t < ((H0 + 4) * H) as f64)
    );
    Ok(())
}

/// Rows are counted as they are produced (with `latest`, each token
/// followed counts): a read over the limit stops before reading the rest.
/// Decompression has its own limit, and the caller can stop a read.
#[test]
fn reads_stop_at_their_limits_as_they_go() -> Result<()> {
    use funrun_proto::snapshots::Control;
    let s = store()?;
    let dir = s.dir.path();
    fill(dir, 6, u64::MAX)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let q = json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}, "ages": [], "latest": true});
    let full = snapshots(&reader, q.clone(), 0).unwrap();
    assert_eq!(full.length, 5);
    let all_work = token_snap::read::test_last_work();
    let limited = |rows: usize, work: u64, q: &Value| {
        token_snap::read::test_limits(Some((rows, work)));
        let r = snapshots(&reader, q.clone(), 0);
        token_snap::read::test_limits(None);
        r
    };
    let e = limited(2, u64::MAX, &q).unwrap_err();
    assert_eq!(e.code, "snapshot_result_limit");
    assert!(token_snap::read::test_last_work() < all_work / 2);
    // Every age of every token: the age rows count.
    let ages = window_query(false);
    let n = snapshots(&reader, ages.clone(), 0).unwrap().length;
    let all_work = token_snap::read::test_last_work();
    assert_eq!(limited(n, u64::MAX, &ages).unwrap().length, n);
    assert_eq!(
        limited(n / 4, u64::MAX, &ages).unwrap_err().code,
        "snapshot_result_limit"
    );
    assert!(token_snap::read::test_last_work() < all_work);
    // Decompressed bytes.
    let e = limited(usize::MAX, all_work / 3, &ages).unwrap_err();
    assert_eq!(e.code, "query_work_limit");
    assert!(token_snap::read::test_last_work() < all_work);
    // Cancelled.
    let parsed = funrun_proto::snapshots::parse(&ages, 0).unwrap();
    let calls = std::sync::atomic::AtomicU64::new(0);
    let control = Control {
        cancelled: &|| calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 2,
        read: &|_| true,
    };
    let e = reader.token_snapshots(&parsed, &control).unwrap_err();
    assert_eq!(e.code, "cancelled");
    assert!(token_snap::read::test_last_work() < all_work);
    Ok(())
}

/// A creator query reads the creator's wallet through `Control::read`
/// (the caller's read budget) and stops when told; its window is at most
/// 31 days.
#[test]
fn a_creator_query_counts_and_stops_its_wallet_read() -> Result<()> {
    use funrun_proto::snapshots::Control;
    let s = store()?;
    let dir = s.dir.path();
    fill(dir, 6, u64::MAX)?;
    let reader = ColumnsReader::open(dir, Live::Off)?;
    let now = (H0 + 9) * H;
    let q = funrun_proto::snapshots::parse(&json!({"creator": wallet(101)}), now).unwrap();
    let batches = std::sync::atomic::AtomicU64::new(0);
    let count = Control {
        cancelled: &|| false,
        read: &|b| {
            assert!(b.len > 0 || b.hour > 0);
            batches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        },
    };
    let r = reader.token_snapshots(&q, &count).unwrap();
    assert_eq!(texts(&r, "token"), vec![Some(mint(1))]);
    assert!(batches.into_inner() > 0);
    let over = Control {
        cancelled: &|| false,
        read: &|_| false,
    };
    assert_eq!(
        reader.token_snapshots(&q, &over).unwrap_err().code,
        "read_limit"
    );
    // Stopped after its first batch: wallet 3 trades every hour.
    let q3 = funrun_proto::snapshots::parse(&json!({"creator": wallet(3)}), now).unwrap();
    let all = std::sync::atomic::AtomicU64::new(0);
    let read_all = Control {
        cancelled: &|| false,
        read: &|_| {
            all.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        },
    };
    assert_eq!(reader.token_snapshots(&q3, &read_all).unwrap().length, 0);
    assert!(all.into_inner() > 3);
    let seen = std::sync::atomic::AtomicU64::new(0);
    let stopped = Control {
        cancelled: &|| seen.load(std::sync::atomic::Ordering::Relaxed) > 0,
        read: &|_| {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            true
        },
    };
    assert_eq!(
        reader.token_snapshots(&q3, &stopped).unwrap_err().code,
        "cancelled"
    );
    assert_eq!(seen.into_inner(), 1);
    assert!(
        funrun_proto::snapshots::parse(
            &json!({"creator": wallet(101), "sinceMs": 0, "untilMs": 40 * 24 * H}),
            now
        )
        .is_err()
    );
    Ok(())
}

/// Given mints are found in the files whatever creation time another read
/// gives (a hint only).
#[test]
fn given_mints_are_found_whatever_their_hint() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    fill(dir, 6, u64::MAX)?;
    let created = (H0 + 1) * H + 10 * MIN;
    let read = |hint: Option<i64>| {
        token_snap::read::test_read_points(dir, &[(mint(1).as_str(), hint)], None, true).unwrap()
    };
    let right = read(Some(created));
    assert!(right.length > 2);
    for wrong in [created + 5 * H, created - 3 * H, 0] {
        assert_eq!(
            read(Some(wrong)).to_json()["columns"],
            right.to_json()["columns"],
            "hint {wrong}"
        );
    }
    // No hint (`token_info` finds no creation when the mint's first row
    // is not its `create`): looked for in every hour.
    assert_eq!(read(None).to_json()["columns"], right.to_json()["columns"]);
    let unknown =
        token_snap::read::test_read_points(dir, &[(wallet(7).as_str(), None)], None, true)?;
    assert_eq!(unknown.length, 0);
    Ok(())
}

/// When retention removes a token's creation hour, the builder stops
/// following it: hours built after are the same whether its state was in
/// memory or not (a restart).
#[test]
fn a_token_whose_creation_left_the_store_is_dropped() -> Result<()> {
    let drop_first = |dir: &std::path::Path| -> Result<()> {
        rusqlite::Connection::open(dir.join("index.sqlite"))?
            .execute("DELETE FROM hours WHERE hour=?1", [H0])?;
        Ok(())
    };
    // Kept in memory: H0 .. H0 + 3 built, then H0 leaves, then the rest.
    let s = store()?;
    let dir = s.dir.path();
    let (mut b, n) = fill(dir, 1000, 4)?;
    assert_eq!(n, 4);
    drop_first(dir)?;
    b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    // Built from scratch without H0.
    let f = store()?;
    drop_first(f.dir.path())?;
    fill(f.dir.path(), 1000, u64::MAX)?;
    let later = |m: BTreeMap<(i64, String), Dumped>| -> BTreeMap<(i64, String), Dumped> {
        m.into_iter().filter(|(k, _)| k.0 >= H0 + 4).collect()
    };
    let (kept, fresh) = (later(built(dir)), later(built(f.dir.path())));
    assert!(!fresh.is_empty());
    assert!(
        !fresh.keys().any(|k| k.1 == mint(0)),
        "mint 0 was created at H0"
    );
    compare(&fresh, &kept, "after retention");
    Ok(())
}

/// A part of a token's past as a wake gives it (`build::test_past`).
type Part = (u64, Option<i64>, Vec<(i64, u8, u64)>);

/// A wake reads a token's past hour by hour and gives each hour as soon
/// as it is whole, never the whole past at once; windows cutting hours
/// give the same hours.
#[test]
fn a_wake_gives_the_past_hour_by_hour() -> Result<()> {
    let s = store()?;
    let dir = s.dir.path();
    let (parts, reads) = token_snap::build::test_past(dir, &mint(0), H0 + 9, 30 * 24 * H)?;
    assert_eq!(parts[0].1, None, "the creation first");
    let hours: Vec<i64> = parts.iter().filter_map(|p| p.1).collect();
    assert!(hours.len() >= 6, "{hours:?}");
    assert!(hours.windows(2).all(|w| w[0] < w[1]));
    // The first hour is given long before the last read.
    assert!(parts[1].0 + 3 < reads, "{:?} of {reads}", parts[1].0);
    for window in [H, 2 * H, 3 * H + 17] {
        let (cut, _) = token_snap::build::test_past(dir, &mint(0), H0 + 9, window)?;
        let strip = |p: &[Part]| p.iter().map(|x| (x.1, x.2.clone())).collect::<Vec<_>>();
        assert_eq!(strip(&cut), strip(&parts), "window {window}");
    }
    Ok(())
}
