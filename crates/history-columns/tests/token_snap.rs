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
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use funrun_proto::compute::Column;
use history_columns::token_snap::{self, Dumped, F, NF, age_ms, ages_crossed, build::Builder};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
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
    if buy.is_some() {
        r["initialBuy"] = n(buy.unwrap());
    }
    r
}

/// Rows of `hour`. Mints: 0 created at H0 (curve then AMM after 40 min,
/// some USDC trades), 1 created at H0 + 1 then dormant until H0 + 6, 2
/// created before the store (no create row), 3 created at H0 + 2 without
/// initial buy (first trade at 3 min), 4 created at H0 + 3 in USDC only.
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
        v.push(create(&mint(0), base + 30_000, &wallet(100), Some("30000000")));
    }
    if k == 1 {
        v.push(create(&mint(1), base + 10 * MIN, &wallet(101), Some("1000000")));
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
            0..=3 => (mint(0), if i % 17 == 3 { USDC_MINT } else { SOL_MINT }, ts < H0 * H + 40 * MIN),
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
            ops.push(("sell", w2.as_str(), "17", if q == USDC_MINT { "0.000123" } else { "0.000000123" }));
        }
        // Not exact at 6 decimals: rejected for the token.
        if i % 29 == 7 {
            ops = vec![("buy", w.as_str(), "1.0000001", "0.1")];
        }
        v.push(row(&m, ts, q, curve, &ops));
    }
    // Creators sell, minutes after their creation.
    if k == 0 {
        v.push(row(&mint(0), base + 4 * MIN, SOL_MINT, true, &[("sell", &wallet(100), "10000000", "0.2")]));
        v.push(row(&mint(0), base + 50 * MIN, SOL_MINT, false, &[("sell", &wallet(100), "5000000", "0.1")]));
    }
    if k == 1 {
        // Mint 1 lives 15 minutes, then sleeps until H0 + 6.
        for j in 0..6 {
            let w = wallet(20 + j);
            v.push(row(&mint(1), base + 10 * MIN + 20_000 + j as i64 * 150_000, SOL_MINT, true,
                &[(if j % 3 == 2 { "sell" } else { "buy" }, &w, "123.456789", "0.01")]));
        }
        v.push(row(&mint(1), base + 12 * MIN, SOL_MINT, true, &[("sell", &wallet(101), "400000", "0.3")]));
    }
    if k == 2 {
        v.push(row(&mint(3), base + 8 * MIN, SOL_MINT, true, &[("buy", &wallet(7), "5000", "0.005")]));
    }
    // Filed here, timestamped in the previous hour (sequence time stays).
    if k > 0 {
        v.push(row(&mint(0), base - 20_000, SOL_MINT, false, &[("buy", &wallet(3), "5", "0.25")]));
    }
    // A big amount (exact beyond 2^53).
    v.push(row(&mint(0), base + 51 * MIN, SOL_MINT, false,
        &[("buy", &wallet(4), "9999999999.999999", "123.456789012")]));
    for (line, r) in v.iter_mut().enumerate() {
        r["_archiveLine"] = (line as u64).into();
    }
    v
}

/// An on-chain order for `hour`: transactions reversed within groups of 5
/// rows (rows of one slot change order).
fn order_file(dir: &std::path::Path, hour: i64) -> Result<()> {
    use token_history::order::{RowOrder, flags, order_hour_dir, order_revision, write_order_file};
    let name = token_history::thp2::hour_name(hour * H);
    let rows = token_history::thp2::Store::open(dir)?.hour_files(hour)?.unwrap().row.rows as u32;
    let orders: Vec<RowOrder> = (0..rows)
        .map(|r| RowOrder {
            flags: flags::KNOWN | flags::BY_SIGNATURE,
            tx: (r / 5) * 5 + (4 - r % 5),
            events: vec![1, 0],
        })
        .collect();
    let hdir = order_hour_dir(dir, &name);
    std::fs::create_dir_all(&hdir)?;
    write_order_file(&hdir, order_revision(&name, rows as u64, "fixture"), &orders, &[], &[], &json!({}))?;
    Ok(())
}

fn store() -> Result<Built> {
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

// ---- the reference ---------------------------------------------------------------

#[derive(Clone, Debug)]
struct T {
    hour: i64,
    key: (i64, u64, u32, u16, u32, u16),
    time: i64,
    side: u8,
    protocol: u8,
    quote: String,
    quote_raw: u64,
    token_raw: u64,
    quote_amount: f64,
    token_amount: f64,
    quote_decimals: u8,
    token_decimals: u8,
    trader: Option<String>,
}

fn req(m: &str, after: Option<i64>, events: bool) -> ReadRequest {
    ReadRequest {
        scope: Scope::Token(m.into()),
        since_ms: (H0 - 2) * H,
        until_ms: (H0 + 12) * H,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: after,
        with_market: events,
        with_events: events,
        with_order: !events,
        with_tx: false,
        columns: None,
    }
}

/// A token as its reads give it: first creation `(hour, time, creator)`,
/// trades in sequence order, rejected operations per file hour.
#[allow(clippy::type_complexity)]
fn read(r: &dyn HistoryReader, m: &str) -> (Option<(i64, i64, Option<String>)>, Vec<T>, BTreeMap<i64, u64>) {
    let mut create: Option<(i64, u32, i64, Option<String>)> = None;
    let mut after = None;
    while let Some(b) = r.read_hour(&req(m, after, true)).unwrap() {
        after = Some(b.hour);
        let Some(mk) = b.market.as_ref() else { continue };
        for i in 0..b.len {
            if b.side[i] == 2 && mk.event[i] == mf::EVENT_CREATE {
                let c = (b.hour, b.line[i], b.time_ms[i] as i64,
                    (mk.signer[i] >= 0).then(|| b.addresses[mk.signer[i] as usize].clone()));
                if create.as_ref().is_none_or(|x| (c.0, c.1) < (x.0, x.1)) {
                    create = Some(c);
                }
            }
        }
    }
    let mut trades = Vec::new();
    let mut skipped = BTreeMap::new();
    let mut after = None;
    while let Some(b) = r.read_hour(&req(m, after, false)).unwrap() {
        after = Some(b.hour);
        *skipped.entry(b.hour).or_insert(0) += b.skipped as u64;
        let o = b.order.as_ref();
        assert!(o.is_some() || b.len == 0);
        for i in 0..b.len {
            let o = o.unwrap();
            if b.side[i] > 1 {
                continue;
            }
            trades.push(T {
                hour: b.hour,
                key: (b.hour, b.slot[i] as u64, o.tx_index[i], o.event_index[i], b.line[i], b.op[i]),
                time: b.time_ms[i] as i64,
                side: b.side[i],
                protocol: b.protocol[i],
                quote: b.addresses[b.quote_mint[i] as usize].clone(),
                quote_raw: b.quote_raw[i],
                token_raw: b.token_raw[i],
                quote_amount: b.quote_amount[i],
                token_amount: b.token_amount[i],
                quote_decimals: b.quote_decimals[i],
                token_decimals: b.token_decimals[i],
                trader: (b.trader[i] >= 0).then(|| b.addresses[b.trader[i] as usize].clone()),
            });
        }
    }
    trades.sort_by_key(|t| t.key);
    (create.map(|c| (c.0, c.2, c.3)), trades, skipped)
}

fn opt_age(t: Option<i64>, c: i64) -> u64 {
    t.map_or(0, |t| {
        let d = t - c;
        (((d << 1) ^ (d >> 63)) as u64) + 1
    })
}

/// The row of the state after `p` (trades with their sequence times).
#[allow(clippy::too_many_arguments)]
fn state(p: &[(T, i64)], quote: &str, created: i64, creator: Option<&str>, kind: (u64, u64), skipped: u64, missing: bool) -> [u64; NF] {
    let mut r = [0u64; NF];
    r[F::KIND] = kind.0;
    r[F::SPAN] = kind.1;
    let in_q: Vec<&(T, i64)> = p.iter().filter(|(t, _)| t.quote == quote).collect();
    let (mut buyers, mut sellers) = (BTreeSet::new(), BTreeSet::new());
    let mut net: HashMap<String, i128> = HashMap::new();
    for (t, _) in p {
        if let Some(w) = &t.trader {
            let a = t.token_raw as i128;
            *net.entry(w.clone()).or_default() += if t.side == 0 { a } else { -a };
        }
    }
    for (t, _) in &in_q {
        if let Some(w) = &t.trader {
            if t.side == 0 { buyers.insert(w.clone()); } else { sellers.insert(w.clone()); }
        }
    }
    r[F::LAST_AGE] = opt_age(p.last().map(|x| x.1), created);
    r[F::BUYS] = in_q.iter().filter(|x| x.0.side == 0).count() as u64;
    r[F::SELLS] = in_q.iter().filter(|x| x.0.side == 1).count() as u64;
    r[F::BUYERS] = buyers.len() as u64;
    r[F::SELLERS] = sellers.len() as u64;
    let mut pos: Vec<i128> = net.values().copied().filter(|&v| v > 0).collect();
    pos.sort_unstable_by(|a, b| b.cmp(a));
    r[F::HOLDERS] = pos.len() as u64;
    r[F::TOP1] = pos.first().copied().unwrap_or(0) as u64;
    r[F::TOP10] = pos.iter().take(10).sum::<i128>() as u64;
    r[F::BUY_QUOTE] = in_q.iter().filter(|x| x.0.side == 0).map(|x| x.0.quote_raw).sum();
    r[F::SELL_QUOTE] = in_q.iter().filter(|x| x.0.side == 1).map(|x| x.0.quote_raw).sum();
    let priced: Vec<&&(T, i64)> = in_q.iter().filter(|x| x.0.token_raw > 0).collect();
    if let Some(l) = priced.last() {
        r[F::LAST_QUOTE] = l.0.quote_raw;
        r[F::LAST_TOKEN] = l.0.token_raw;
    }
    let mut ath: Option<(f64, &(T, i64))> = None;
    for x in &priced {
        let price = x.0.quote_amount / x.0.token_amount;
        if ath.is_none_or(|(a, _)| price > a) {
            ath = Some((price, x));
        }
    }
    if let Some((_, x)) = ath {
        r[F::ATH_QUOTE] = x.0.quote_raw;
        r[F::ATH_TOKEN] = x.0.token_raw;
        r[F::ATH_AGE] = opt_age(Some(x.1), created);
    }
    let by_creator: Vec<&(T, i64)> = p.iter().filter(|x| creator.is_some() && x.0.trader.as_deref() == creator).collect();
    r[F::CREATOR_BOUGHT] = by_creator.iter().filter(|x| x.0.side == 0).map(|x| x.0.token_raw).sum();
    r[F::CREATOR_SOLD] = by_creator.iter().filter(|x| x.0.side == 1).map(|x| x.0.token_raw).sum();
    r[F::CREATOR_FIRST_SELL] = opt_age(by_creator.iter().find(|x| x.0.side == 1).map(|x| x.1), created);
    let first_amm = p.iter().position(|x| x.0.protocol == 1);
    r[F::MIGRATED] = opt_age(first_amm.map(|i| p[i].1), created);
    r[F::CURVE_END] = opt_age(
        first_amm.and_then(|i| p[..i].iter().rev().find(|x| x.0.protocol == 0)).map(|x| x.1),
        created,
    );
    r[F::OTHER_QUOTE] = (p.len() - in_q.len()) as u64;
    r[F::SKIPPED] = skipped;
    r[F::FLAGS] = missing as u64;
    r
}

/// The rows each token should have, by `(hour, mint)`, in order.
fn expected(reader: &dyn HistoryReader, mints: &[String], bad: &BTreeSet<i64>) -> BTreeMap<(i64, String), Dumped> {
    let mut out = BTreeMap::new();
    for m in mints {
        let (Some((hc, created, creator)), trades, skipped) = read(reader, m) else {
            continue;
        };
        let mut seqd: Vec<(T, i64)> = Vec::new();
        let mut eff = i64::MIN;
        for t in trades.into_iter().filter(|t| t.hour >= hc) {
            eff = eff.max(t.time);
            seqd.push((t, eff));
        }
        let Some(first) = seqd.first() else { continue };
        let quote = first.0.quote.clone();
        let (qd, td) = (first.0.quote_decimals, first.0.token_decimals);
        let skip_to = |h: i64| skipped.range(hc..=h).map(|x| x.1).sum::<u64>();
        let miss = |h: i64| bad.range(hc..=h).next().is_some();
        let mut push = |h: i64, row: [u64; NF]| {
            out.entry((h, m.clone()))
                .or_insert_with(|| Dumped {
                    hour: h,
                    mint: m.clone(),
                    created,
                    quote: Some(quote.clone()),
                    quote_decimals: qd,
                    token_decimals: td,
                    rows: Vec::new(),
                })
                .rows
                .push(row);
        };
        let mut next_age = 0u32;
        for j in 0..seqd.len() {
            let (t, e) = (&seqd[j].0, seqd[j].1);
            if let Some(last) = ages_crossed(e - created)
                && last >= next_age
            {
                let row = state(&seqd[..j], &quote, created, creator.as_deref(),
                    (next_age as u64 + 1, (last - next_age) as u64), skip_to(t.hour), miss(t.hour));
                push(t.hour, row);
                next_age = last + 1;
            }
            if seqd.get(j + 1).is_none_or(|x| x.0.hour != t.hour) {
                let row = state(&seqd[..=j], &quote, created, creator.as_deref(), (0, 0), skip_to(t.hour), miss(t.hour));
                push(t.hour, row);
            }
        }
        assert!(age_ms(next_age) > 0);
    }
    out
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
    token_snap::dump(dir).unwrap().0.into_iter().map(|d| ((d.hour, d.mint.clone()), d)).collect()
}

fn fill(dir: &std::path::Path, idle: i64, max: u64) -> Result<(Builder, u64)> {
    let mut b = Builder::open(dir)?;
    b.idle_hours = idle;
    let st = b.pass(i64::MAX / 4, max, &mut |_| {})?;
    Ok((b, st.built))
}

fn compare(want: &BTreeMap<(i64, String), Dumped>, got: &BTreeMap<(i64, String), Dumped>, what: &str) {
    for (k, w) in want {
        let g = got.get(k).unwrap_or_else(|| panic!("{what}: no rows for {k:?}"));
        assert_eq!(g.created, w.created, "{what} {k:?}: created");
        assert_eq!(g.quote, w.quote, "{what} {k:?}: quote");
        assert_eq!((g.quote_decimals, g.token_decimals), (w.quote_decimals, w.token_decimals), "{what} {k:?}");
        assert_eq!(g.rows.len(), w.rows.len(), "{what} {k:?}: rows {:?} vs {:?}", g.rows, w.rows);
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
    assert!(want.keys().any(|(h, m)| *m == mint(1) && *h == H0 + 6), "mint 1 wakes up");
    assert!(!want.keys().any(|(_, m)| *m == mint(2)), "mint 2 was created before the store");
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::SPAN] > 3)), "ages crossed at once");
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::OTHER_QUOTE] > 0)));
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::SKIPPED] > 0)));
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::MIGRATED] > 0 && r[F::CURVE_END] > 0)));
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::CREATOR_FIRST_SELL] > 0)));
    assert!(want.values().any(|d| d.rows.iter().any(|r| r[F::FLAGS] == 1)));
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
    let st = b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    assert_eq!(st.built, 6);
    assert_eq!(st.rebuilt_from.as_deref(), Some(token_history::thp2::hour_name((H0 + 2) * H).as_str()));
    let reader = ColumnsReader::open(dir, Live::Off)?;
    compare(&expected(&reader, &every_mint(), &bad_hours(dir)), &built(dir), "new order");
    assert_eq!(token_snap::dump(dir)?.0.len(), before);
    // A resealed hour (new revision): readers stop before it until rebuilt.
    let src = store()?;
    reseal_from(dir, src.dir.path(), H0 + 3, true, Some("again"))?;
    let (got, _) = token_snap::dump(dir)?;
    assert!(got.iter().all(|d| d.hour < H0 + 3));
    let r = reader.token_snapshots(&funrun_proto::snapshots::parse(
        &json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}}), 0).unwrap()).unwrap();
    assert_eq!(r.coverage["snapshotsUntilMs"], json!((H0 + 3) * H));
    assert!(!r.complete);
    b.pass(i64::MAX / 4, u64::MAX, &mut |_| {})?;
    compare(&expected(&reader, &every_mint(), &bad_hours(dir)), &built(dir), "resealed");
    // A removed hour in the middle: files after it are not used.
    rusqlite::Connection::open(dir.join("index.sqlite"))?.execute("DELETE FROM hours WHERE hour=?1", [H0 + 4])?;
    assert!(token_snap::dump(dir)?.0.iter().all(|d| d.hour < H0 + 4));
    Ok(())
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
    let q = |v: Value| reader.token_snapshots(&funrun_proto::snapshots::parse(&v, (H0 + 9) * H).unwrap()).unwrap();
    // Every age of every token created in the window, as the rows say.
    let r = q(json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}}));
    assert!(r.complete);
    let mut ages: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for d in want.values() {
        for row in &d.rows {
            if row[F::KIND] > 0 {
                let first = row[F::KIND] as u32 - 1;
                for k in first..=first + row[F::SPAN] as u32 {
                    ages.entry(d.mint.clone()).or_default().push(age_ms(k) as f64);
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
    let r = q(json!({"created": {"sinceMs": H0 * H, "untilMs": (H0 + 9) * H}, "ages": [300000], "latest": true}));
    let (tok, kind, buys) = (texts(&r, "token"), texts(&r, "kind"), f64s(&r, "buys"));
    for m in every_mint() {
        let Some(last) = want.iter().filter(|(k, _)| k.1 == m).map(|x| x.1).last() else { continue };
        let i = (0..r.length).find(|&i| tok[i].as_deref() == Some(&m) && kind[i].as_deref() == Some("latest")).unwrap();
        assert_eq!(buys[i], last.rows.last().unwrap()[F::BUYS] as f64);
        let at5: Vec<usize> = (0..r.length).filter(|&i| tok[i].as_deref() == Some(&m) && kind[i].as_deref() == Some("age")).collect();
        assert!(at5.len() <= 1);
    }
    let creators = texts(&r, "creator");
    let i = tok.iter().position(|t| t.as_deref() == Some(mint(0).as_str())).unwrap();
    assert_eq!(creators[i].as_deref(), Some(wallet(100).as_str()));
    // Given mints, and a creator's tokens.
    let r = q(json!({"mints": [mint(1), mint(2)], "ages": [60000, 9000000]}));
    assert!(texts(&r, "token").iter().all(|t| t.as_deref() == Some(mint(1).as_str())));
    assert_eq!(f64s(&r, "ageMs"), vec![60000.0, 9000000.0]);
    let r = q(json!({"creator": wallet(101)}));
    assert_eq!(texts(&r, "token"), vec![Some(mint(1))]);
    assert_eq!(texts(&r, "kind"), vec![Some("latest".into())]);
    let first_sell = f64s(&r, "creatorFirstSellMs")[0];
    // The sequence time of its sell (at 12 min, after a later trade of
    // its slot in the on-chain order).
    let last = want.iter().filter(|(k, _)| k.1 == mint(1)).last().unwrap().1;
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
