//! Manipulation signals (`history_columns::signals`) against a reference
//! written apart: the three rules recomputed trade by trade from `ctx.data`
//! reads (every column, signed reserves included) over a synthetic store
//! built to cross hour boundaries (a bundle whose creation slot spans two
//! hours, round trips on both sides of a boundary), then:
//! - `ctx.data` (`signalFlags` in `columns`) and `ctx.compute` (`signalFlags`
//!   in `where`) give the reference's marks, sealed hours with a file;
//!   `unchecked` for the open hour and the last sealed one (its next is not
//!   sealed), in both;
//! - a neighbour sealed again makes a file stale (`unchecked` until `fill`
//!   writes it again, same marks); a neighbour removed keeps it;
//! - the marks of the store are pinned to `signals::RULES`.
mod support;
use anyhow::Result;
use funrun_proto::columns::{
    HistoryReader, ReadRequest, Scope, SideFilter, column, market_flags as mf, signal_flags as sf,
};
use funrun_proto::compute::{Budget, Column, Control};
use history_columns::signals::{self, Builder, Status};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use support::*;
use token_history::serve::open::OpenHours;

const H0: i64 = 520_000;
/// Sealed hours `H0..OPEN`, then one open hour.
const OPEN: i64 = H0 + 4;
const MIN: i64 = 60_000;
/// First slot of the store; slots follow time (`slot_at`).
const SLOT0: u64 = 300_000_000;

fn mint(i: u64) -> String {
    address("sig-mint", i)
}
fn wallet(i: u64) -> String {
    address("sig-wallet", i)
}
fn n(s: &str) -> Value {
    serde_json::from_str(s).unwrap()
}
/// The slot of a time (2.5 slots a second).
fn slot_at(ts: i64) -> u64 {
    SLOT0 + ((ts - H0 * H) * 5 / 2000) as u64
}

/// The rows of every hour, built in time order and filed by hour (a row
/// filed in the next hour when `late`).
struct Rows {
    hours: BTreeMap<i64, Vec<Value>>,
}

impl Rows {
    /// A PumpSwap (normal pool) row; `slot` overrides the time's slot.
    fn add(
        &mut self,
        file: i64,
        m: &str,
        ts: i64,
        slot: Option<u64>,
        ops: &[(&str, &str, &str, &str)],
    ) -> &mut Value {
        let v = self.hours.entry(file).or_default();
        let line = v.len() as u64;
        let mut r = trade(m, ts, line, ops);
        r["block"] = slot.unwrap_or_else(|| slot_at(ts)).into();
        // Reserves after the row: a deep pool, nothing jumps.
        r["tokensInPool"] = n("500000000.0");
        r["quoteInPool"] = n("400.0");
        r["virtualQuoteInPool"] = n("2.0");
        r["poolCreatedBy"] = "pump".into();
        r["poolFeeRate"] = n("0.0125");
        v.push(r);
        v.last_mut().unwrap()
    }
    /// A creation on the curve with the creator's initial buy.
    fn create(&mut self, file: i64, m: &str, ts: i64, slot: u64, creator: &str) {
        let r = self.add(
            file,
            m,
            ts,
            Some(slot),
            &[("buy", creator, "20000000", "0.6")],
        );
        r["action"] = "create".into();
        r["txSigner"] = creator.into();
        curve(r, "30.6");
        r["initialBuy"] = n("20000000");
    }
    fn curve_buy(&mut self, file: i64, m: &str, ts: i64, slot: u64, who: &str, tokens: &str) {
        let r = self.add(file, m, ts, Some(slot), &[("buy", who, tokens, "0.9")]);
        r["action"] = "buy".into();
        curve(r, "35.0");
    }
}

/// On the pump.fun curve, virtual quote reserve `vq` after the row.
fn curve(r: &mut Value, vq: &str) {
    r["pool"] = "pump".into();
    let o = r.as_object_mut().unwrap();
    for k in [
        "poolId",
        "tokensInPool",
        "quoteInPool",
        "virtualQuoteInPool",
        "poolCreatedBy",
        "poolFeeRate",
    ] {
        o.remove(k);
    }
    r["vTokensInBondingCurve"] = n("1000000000.0");
    r["vQuoteInBondingCurve"] = n(vq);
    r["tokensInPool"] = n("793100000.0");
    r["quoteInPool"] = n("1.0");
}

fn rows() -> BTreeMap<i64, Vec<Value>> {
    let mut r = Rows {
        hours: BTreeMap::new(),
    };
    let b1 = (H0 + 1) * H;
    // 1. A bundle across the H0 / H0+1 boundary: creation 2 s before it, the
    // creator and wallets 2, 3, 4 buy 3 % each in the creation slot (two of
    // them filed in H0+1), wallet 5 one slot later (a sniper, not marked).
    let (m1, s1) = (mint(1), slot_at(b1 - 2000));
    r.create(H0, &m1, b1 - 2000, s1, &wallet(1));
    r.curve_buy(H0, &m1, b1 - 1500, s1, &wallet(2), "30000000");
    r.curve_buy(H0 + 1, &m1, b1 + 300, s1, &wallet(3), "30000000");
    r.curve_buy(H0 + 1, &m1, b1 + 400, s1, &wallet(4), "30000000");
    r.curve_buy(H0 + 1, &m1, b1 + 500, s1 + 1, &wallet(5), "30000000");
    // 2. Two wallets only in the creation slot: not bundled.
    let t2 = b1 + 20 * MIN;
    let (m2, s2) = (mint(2), slot_at(t2));
    r.create(H0 + 1, &m2, t2, s2, &wallet(1));
    r.curve_buy(H0 + 1, &m2, t2 + 10, s2, &wallet(2), "30000000");
    r.curve_buy(H0 + 1, &m2, t2 + 20, s2, &wallet(3), "30000000");
    // 3. Three wallets, 0.3 % of the supply together: not bundled.
    let t3 = b1 + 25 * MIN;
    let (m3, s3) = (mint(3), slot_at(t3));
    r.create(H0 + 1, &m3, t3, s3, &wallet(1));
    for (k, w) in [2u64, 3, 4].iter().enumerate() {
        r.curve_buy(H0 + 1, &m3, t3 + 10 * k as i64, s3, &wallet(*w), "1000000");
    }
    // 4. Wallet 6: three round trips on mint 4 within 30 minutes, around
    // the H0+1 / H0+2 boundary (each sell one slot after its buy): marked.
    let b2 = (H0 + 2) * H;
    let m4 = mint(4);
    for (k, at) in [b2 - 10 * MIN, b2 - 5 * MIN, b2 + 5 * MIN]
        .into_iter()
        .enumerate()
    {
        let file = if at < b2 { H0 + 1 } else { H0 + 2 };
        let tok = format!("{}.0", 1_000_000 + k * 1000);
        r.add(file, &m4, at, None, &[("buy", &wallet(6), &tok, "1.0")]);
        r.add(
            file,
            &m4,
            at + 400,
            None,
            &[("sell", &wallet(6), &tok, "0.99")],
        );
    }
    // Wallet 7: one round trip only (a fast flip): not marked.
    r.add(
        H0 + 1,
        &m4,
        b1 + 30 * MIN,
        None,
        &[("buy", &wallet(7), "500000.0", "0.5")],
    );
    r.add(
        H0 + 1,
        &m4,
        b1 + 30 * MIN + 400,
        None,
        &[("sell", &wallet(7), "500000.0", "0.5")],
    );
    // Wallet 8: a buy and a sell in one row (one transaction): marked.
    r.add(
        H0 + 1,
        &m4,
        b1 + 31 * MIN,
        None,
        &[
            ("buy", &wallet(8), "700000.0", "0.7"),
            ("sell", &wallet(8), "700000.0", "0.69"),
        ],
    );
    // Wallet 9: three round trips 4 % apart (marked); wallet 10: 6 % apart
    // (not).
    for (w, other) in [(9u64, "1040000.0"), (10, "1060000.0")] {
        for k in 0..3 {
            let at = b1 + 40 * MIN + w as i64 * 1000 + k * 60_000;
            r.add(
                H0 + 1,
                &m4,
                at,
                None,
                &[("buy", &wallet(w), "1000000.0", "1.0")],
            );
            r.add(
                H0 + 1,
                &m4,
                at + 400,
                None,
                &[("sell", &wallet(w), other, "1.0")],
            );
        }
    }
    // Wallet 6 again, three trips 2 slots apart then 3 slots apart, in
    // H0+2: the first are marked, the others not (3 slots).
    for (k, gap) in [
        (0i64, 800i64),
        (1, 800),
        (2, 800),
        (3, 1200),
        (4, 1200),
        (5, 1200),
    ] {
        let at = b2 + 40 * MIN + k * 60_000;
        let m = if k < 3 { mint(5) } else { mint(6) };
        r.add(
            H0 + 2,
            &m,
            at,
            None,
            &[("buy", &wallet(6), "1000000.0", "1.0")],
        );
        r.add(
            H0 + 2,
            &m,
            at + gap,
            None,
            &[("sell", &wallet(6), "1000000.0", "1.0")],
        );
    }
    // 5. Reserves (mint 7): a buy of 10 SOL into 1 SOL (×11, marked), of 1
    // into 10 (not), on an inverted pool 4 into 1 (×5, marked), and on the
    // curve (×1.03, not).
    let t5 = (H0 + 2) * H + 20 * MIN;
    let m7 = mint(7);
    let x = r.add(
        H0 + 2,
        &m7,
        t5,
        None,
        &[("buy", &wallet(11), "100.0", "10.0")],
    );
    x["quoteInPool"] = n("10.5");
    x["virtualQuoteInPool"] = n("0.5");
    let x = r.add(
        H0 + 2,
        &m7,
        t5 + 1000,
        None,
        &[("buy", &wallet(11), "100.0", "1.0")],
    );
    x["quoteInPool"] = n("11.0");
    x["virtualQuoteInPool"] = n("-0.5");
    let x = r.add(
        H0 + 2,
        &m7,
        t5 + 2000,
        None,
        &[("buy", &wallet(12), "100.0", "4.0")],
    );
    x.as_object_mut().unwrap().remove("virtualQuoteInPool");
    x["virtualTokensInPool"] = n("-1.5");
    x["quoteInPool"] = n("5.0");
    x["poolCreatedBy"] = "custom".into();
    let x = r.add(
        H0 + 2,
        &m7,
        t5 + 3000,
        None,
        &[("buy", &wallet(13), "100.0", "1.0")],
    );
    curve(x, "31.0");
    // 6. H0+3 (its next hour is open: no signals) and the open hour: a
    // same-row round trip in each.
    for h in [H0 + 3, OPEN] {
        r.add(
            h,
            &m4,
            h * H + 10 * MIN,
            None,
            &[
                ("buy", &wallet(8), "700000.0", "0.7"),
                ("sell", &wallet(8), "700000.0", "0.69"),
            ],
        );
    }
    // Busy background, every hour: mint 0, alternating wallets (not marked).
    for h in H0..=OPEN {
        for i in 0..40i64 {
            let at = h * H + 3 * MIN + i * 70_000;
            let side = if i % 2 == 0 { "buy" } else { "sell" };
            r.add(
                h,
                &mint(0),
                at,
                None,
                &[(
                    side,
                    &wallet(20 + (i as u64 % 7)),
                    &format!("{}.0", 1000 + i * 37),
                    "0.1",
                )],
            );
        }
    }
    // Lines in time order within each file.
    for v in r.hours.values_mut() {
        v.sort_by_key(|x| x["timestamp"].as_i64().unwrap());
        for (l, x) in v.iter_mut().enumerate() {
            x["_archiveLine"] = (l as u64).into();
        }
    }
    r.hours
}

struct Fixture {
    _built: support::Built,
    dir: std::path::PathBuf,
    open: Arc<OpenHours>,
}

fn fixture() -> Result<Fixture> {
    let mut hours = rows();
    let open_rows: Vec<Value> = hours
        .remove(&OPEN)
        .unwrap()
        .into_iter()
        .enumerate()
        .map(|(l, r)| live(r, l as u64))
        .collect();
    let built = build(&hours, 8, 64)?;
    let dir = built.dir.path().to_owned();
    append(&dir, OPEN, &open_rows)?;
    set_rx(&dir, OPEN * H + 50 * MIN)?;
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;
    Ok(Fixture {
        _built: built,
        dir,
        open,
    })
}

fn fill(dir: &std::path::Path) -> Result<signals::FillStats> {
    let mut b = Builder::open(dir)?;
    b.fill(u64::MAX, &mut |_, r| {
        if let Err(e) = r {
            panic!("{e:#}");
        }
    })
}

// ---- the reference ---------------------------------------------------------------

#[derive(Clone, Debug)]
struct T {
    hour: i64,
    line: u32,
    time: i64,
    slot: u64,
    side: u8,
    protocol: u8,
    trader: Option<String>,
    token_raw: u64,
    token_decimals: u8,
    quote_raw: u64,
    flags: u16,
    quote_reserve: u64,
    virtual_quote: u64,
    virtual_quote_signed: i64,
    signal: u8,
}

/// Every trade of `m` (plain read, every column named) and its creation
/// `(slot, creator)` (read with events).
fn read(reader: &dyn HistoryReader, m: &str) -> (Vec<T>, Option<(u64, Option<String>)>) {
    let (mut trades, mut create) = (Vec::new(), None);
    for events in [false, true] {
        let mut after = None;
        loop {
            let r = ReadRequest {
                scope: Scope::Token(m.into()),
                since_ms: (H0 - 1) * H,
                until_ms: (OPEN + 1) * H,
                side: SideFilter::Any,
                with_signatures: false,
                allow_partial: true,
                after_hour: after,
                with_market: true,
                with_events: events,
                with_order: false,
                with_tx: false,
                columns: Some(column::NAMED),
                market_columns_listed: false,
            };
            let Some(b) = reader.read_hour(&r).unwrap() else {
                break;
            };
            after = Some(b.hour);
            let mk = b.market.as_ref().unwrap();
            for i in 0..b.len {
                if events {
                    if b.side[i] == 2 && mk.event[i] == mf::EVENT_CREATE && create.is_none() {
                        let s = mk.signer[i];
                        create = Some((
                            b.slot[i] as u64,
                            (s >= 0).then(|| b.addresses[s as usize].clone()),
                        ));
                    }
                    continue;
                }
                trades.push(T {
                    hour: b.hour,
                    line: b.line[i],
                    time: b.time_ms[i] as i64,
                    slot: b.slot[i] as u64,
                    side: b.side[i],
                    protocol: b.protocol[i],
                    trader: (b.trader[i] >= 0).then(|| b.addresses[b.trader[i] as usize].clone()),
                    token_raw: b.token_raw[i],
                    token_decimals: b.token_decimals[i],
                    quote_raw: b.quote_raw[i],
                    flags: mk.flags[i],
                    quote_reserve: mk.quote_reserve[i],
                    virtual_quote: mk.virtual_quote_reserve[i],
                    virtual_quote_signed: mk.virtual_quote_reserve_signed[i],
                    signal: b.signal_flags[i],
                });
            }
        }
    }
    (trades, create)
}

/// The marks of one token's trades by the rules as `docs/FUNCTIONS.md`
/// states them, `hours` the hours with signals (others `unchecked`).
fn reference(trades: &[T], create: &Option<(u64, Option<String>)>, hours: &[i64]) -> Vec<u8> {
    let mut out = vec![0u8; trades.len()];
    // 1. Reserve ×5: per line, before = after − flow (curve: virtual quote;
    // inverted: real quote) or real − flow + signed virtual (normal pools).
    let mut flow: HashMap<(i64, u32), i128> = HashMap::new();
    for t in trades {
        let q = t.quote_raw as i128;
        *flow.entry((t.hour, t.line)).or_default() += if t.side == 0 { q } else { -q };
    }
    for (i, t) in trades.iter().enumerate() {
        let f = flow[&(t.hour, t.line)];
        let (before, after) = if t.protocol == 0 {
            (t.virtual_quote as i128 - f, t.virtual_quote as i128)
        } else if t.flags & mf::INVERTED_POOL != 0 {
            (t.quote_reserve as i128 - f, t.quote_reserve as i128)
        } else {
            let b = t.quote_reserve as i128 - f + t.virtual_quote_signed as i128;
            (b, b + f)
        };
        if before > 0 && after >= 5 * before {
            out[i] |= sf::RESERVE_JUMP;
        }
    }
    // 2. Bundle: ≥ 3 wallets other than the creator in the creation slot,
    // together ≥ 5 % of 10^9 tokens.
    if let Some((slot, creator)) = create {
        let mut wallets: Vec<&String> = Vec::new();
        let mut tokens = 0u128;
        for t in trades.iter().filter(|t| t.side == 0 && t.slot == *slot) {
            if let Some(w) = &t.trader
                && Some(w) != creator.as_ref()
            {
                wallets.push(w);
                tokens += t.token_raw as u128;
            }
        }
        wallets.sort();
        wallets.dedup();
        let supply = 1_000_000_000u128 * 10u128.pow(trades[0].token_decimals as u32);
        if wallets.len() >= 3 && tokens * 100 >= 5 * supply {
            for (i, t) in trades.iter().enumerate() {
                if t.side == 0 && t.slot == *slot {
                    out[i] |= sf::BUNDLE;
                }
            }
        }
    }
    // 3. Wash: a leg has an opposite trade of its wallet within 2 slots and
    // 5 %; marked when in the same row, or with ≥ 6 legs of the wallet on
    // the token within 30 minutes.
    let near = |a: &T, b: &T| {
        a.trader.is_some()
            && a.trader == b.trader
            && a.side != b.side
            && a.slot.abs_diff(b.slot) <= 2
            && a.token_raw > 0
            && b.token_raw > 0
            && (a.token_raw.abs_diff(b.token_raw) as u128) * 100
                <= 5 * a.token_raw.max(b.token_raw) as u128
    };
    let leg: Vec<bool> = trades
        .iter()
        .map(|a| trades.iter().any(|b| near(a, b)))
        .collect();
    for (i, a) in trades.iter().enumerate() {
        if !leg[i] {
            continue;
        }
        let same = trades
            .iter()
            .any(|b| near(a, b) && b.hour == a.hour && b.line == a.line);
        let legs = trades
            .iter()
            .enumerate()
            .filter(|(j, b)| {
                leg[*j] && b.trader == a.trader && b.time.abs_diff(a.time) <= 30 * MIN as u64
            })
            .count();
        if same || legs >= 6 {
            out[i] |= sf::WASH;
        }
    }
    for (i, t) in trades.iter().enumerate() {
        if !hours.contains(&t.hour) {
            out[i] = sf::UNCHECKED;
        }
    }
    out
}

fn compute(reader: &ColumnsReader, plan: Value) -> Vec<(String, Column)> {
    let plan = funrun_proto::compute::parse(&plan, OPEN * H + 50 * MIN)
        .unwrap()
        .remove(0);
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let control = Control {
        budget: Budget {
            threads: 2,
            ..Budget::default()
        },
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: OPEN * H + 50 * MIN,
    };
    reader
        .compute_plans(&[plan], &control)
        .unwrap()
        .remove(0)
        .columns
}

/// Per token, trades with each bit, from `ctx.compute`.
fn compute_counts(reader: &ColumnsReader, tokens: Option<&[String]>) -> BTreeMap<String, [u64; 4]> {
    let bit = |b: u8| json!({"count": true, "where": {"signalFlags": {"hasAny": b}}});
    let mut plan = json!({"range": {"since": (H0 - 1) * H, "until": (OPEN + 1) * H}, "quote": "any",
        "groupBy": ["token"], "allowPartial": true,
        "measures": {"a": bit(sf::RESERVE_JUMP), "b": bit(sf::BUNDLE), "c": bit(sf::WASH), "d": bit(sf::UNCHECKED)}});
    if let Some(t) = tokens {
        plan["tokens"] = json!(t);
    }
    let cols = compute(reader, plan);
    let mut out = BTreeMap::new();
    let Column::Text(keys) = &cols[0].1 else {
        panic!()
    };
    for (i, k) in keys.iter().enumerate() {
        let mut c = [0u64; 4];
        for j in 0..4 {
            c[j] = match &cols[1 + j].1 {
                Column::F64(v) => v[i] as u64,
                other => panic!("{other:?}"),
            };
        }
        out.insert(k.clone().unwrap(), c);
    }
    out
}

fn counts(marks: &[u8]) -> [u64; 4] {
    let mut c = [0u64; 4];
    for &m in marks {
        for (j, b) in [sf::RESERVE_JUMP, sf::BUNDLE, sf::WASH, sf::UNCHECKED]
            .iter()
            .enumerate()
        {
            c[j] += (m & b != 0) as u64;
        }
    }
    c
}

/// Every check against the reference; `hours`: those with a current file.
fn check(f: &Fixture, hours: &[i64]) -> Result<BTreeMap<String, Vec<u8>>> {
    check_but(f, hours, &[])
}

/// [`check`], the marks of the mints `kept` read as they are (a file
/// computed with a neighbour since removed): the reference cannot see it.
fn check_but(f: &Fixture, hours: &[i64], kept: &[u64]) -> Result<BTreeMap<String, Vec<u8>>> {
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let mut want = BTreeMap::new();
    let mut want_counts = BTreeMap::new();
    for i in 0..8 {
        let m = mint(i);
        let (trades, create) = read(&reader, &m);
        let got: Vec<u8> = trades.iter().map(|t| t.signal).collect();
        let r = if kept.contains(&i) {
            got.clone()
        } else {
            reference(&trades, &create, hours)
        };
        assert_eq!(got, r, "ctx.data signalFlags of mint {i}: {trades:#?}");
        let c = counts(&r);
        if !trades.is_empty() {
            want_counts.insert(m.clone(), c);
        }
        want.insert(m, r);
    }
    // ctx.compute: whole hours, then token reads.
    assert_eq!(
        compute_counts(&reader, None),
        want_counts,
        "ctx.compute over hours"
    );
    let tokens: Vec<String> = (0..8).map(mint).collect();
    assert_eq!(
        compute_counts(&reader, Some(&tokens)),
        want_counts,
        "ctx.compute over token reads"
    );
    Ok(want)
}

#[test]
fn signals_match_the_reference_in_reads_and_compute() -> Result<()> {
    let f = fixture()?;
    // Before any file: every trade unchecked, in both.
    check(&f, &[])?;
    let st = fill(&f.dir)?;
    assert_eq!(
        (st.written, st.waiting),
        (3, 1),
        "H0+3 waits for its next hour"
    );
    let want = check(&f, &[H0, H0 + 1, H0 + 2])?;
    // What the fixture was built to show.
    let c = |i: u64| counts(&want[&mint(i)]);
    assert_eq!(
        c(1)[1],
        4,
        "bundle across the boundary: creator + 3 wallets"
    );
    assert_eq!(c(2)[1] + c(3)[1], 0);
    // Wallet 6 (6 legs) + wallet 8 (2) + wallet 9 (6), H0..H0+2; wallet 8
    // again in H0+3 and the open hour: unchecked.
    assert_eq!(c(4)[2], 14);
    assert_eq!(c(4)[3], 4);
    assert_eq!((c(5)[2], c(6)[2]), (6, 0));
    assert_eq!(c(7)[0], 2);
    assert_eq!(c(0)[..3], [0, 0, 0]);
    // A second fill writes nothing.
    assert_eq!(fill(&f.dir)?.written, 0);
    Ok(())
}

#[test]
fn a_neighbour_sealed_again_makes_the_file_stale_and_a_removed_one_does_not() -> Result<()> {
    let f = fixture()?;
    fill(&f.dir)?;
    // A copy of the store to reseal from (same rows, same ids).
    let src = tempfile::tempdir()?;
    copy_tree(&f.dir, src.path())?;
    // H0+2 sealed again (another receipt: another revision): the files of
    // H0+1 and H0+2 are stale (H0+3 waits), H0 stays current.
    reseal_from(&f.dir, src.path(), H0 + 2, true, Some("again"))?;
    let b = Builder::open(&f.dir)?;
    assert_eq!(b.status(H0)?, Status::Current);
    assert!(matches!(b.status(H0 + 1)?, Status::Due(_)));
    assert!(matches!(b.status(H0 + 2)?, Status::Due(_)));
    check(&f, &[H0])?;
    let st = fill(&f.dir)?;
    assert_eq!(st.written, 2);
    check(&f, &[H0, H0 + 1, H0 + 2])?;
    // H0 removed (retention): H0+1 keeps its file; the bundle's H0 trades are
    // gone, its H0+1 ones keep their marks.
    remove_hour(&f.dir, H0)?;
    let b = Builder::open(&f.dir)?;
    assert_eq!(b.status(H0 + 1)?, Status::Current);
    let want = check_but(&f, &[H0 + 1, H0 + 2], &[1])?;
    assert_eq!(want[&mint(1)], vec![sf::BUNDLE, sf::BUNDLE, 0]);
    Ok(())
}

/// The service keeps one builder for its whole life: each pass must read
/// the index as it is now, also once it was replaced by a rename (as
/// `history2 drop-wallet-tables` does).
#[test]
fn a_long_lived_builder_sees_a_replaced_index() -> Result<()> {
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    let pass = |b: &mut Builder| {
        b.fill(u64::MAX, &mut |_, r| {
            if let Err(e) = r {
                panic!("{e:#}");
            }
        })
    };
    assert!(pass(&mut b)?.written > 0);
    let src = tempfile::tempdir()?;
    copy_tree(&f.dir, src.path())?;
    // index.sqlite replaced by a renamed copy, then H0+2 sealed again in it.
    let index = f.dir.join("index.sqlite");
    let copy = f.dir.join("index.sqlite.new");
    rusqlite::Connection::open(&index)?
        .execute_batch(&format!("VACUUM INTO '{}'", copy.display()))?;
    std::fs::rename(&copy, &index)?;
    reseal_from(&f.dir, src.path(), H0 + 2, true, Some("again"))?;
    assert_eq!(pass(&mut b)?.written, 2);
    check(&f, &[H0, H0 + 1, H0 + 2])?;
    Ok(())
}

/// `remove-hours` of one hour: rows, files, derived files.
fn remove_hour(dir: &std::path::Path, hour: i64) -> Result<()> {
    let db = rusqlite::Connection::open(dir.join("index.sqlite"))?;
    let name = token_history::thp2::hour_name(hour * H);
    let (day, hod) = (hour.div_euclid(24), hour.rem_euclid(24));
    db.execute("DELETE FROM blocks WHERE hour=?1", [hour])?;
    db.execute("DELETE FROM hours WHERE hour=?1", [hour])?;
    token_history::thp2::delete_token_rows(&db, "day=?1 AND hod=?2", [day, hod], usize::MAX)?;
    let _ = token_history::wallet_day_index::invalidate(dir, hour);
    std::fs::remove_dir_all(hour_dir(dir, hour))?;
    token_history::thp2::remove_derived(dir, &name);
    Ok(())
}

#[test]
fn corrupt_or_older_rules_files_are_not_used() -> Result<()> {
    let f = fixture()?;
    fill(&f.dir)?;
    let name = token_history::thp2::hour_name((H0 + 1) * H);
    let p = signals::path(&f.dir, &name);
    let good = std::fs::read(&p)?;
    // A flipped byte: the CRC.
    let mut bad = good.clone();
    let k = bad.len() / 2;
    bad[k] ^= 0x40;
    std::fs::write(&p, &bad)?;
    check(&f, &[H0, H0 + 2])?;
    // Rules of another version: stale, rebuilt by fill.
    let mut old = good.clone();
    old[8] ^= 1;
    std::fs::write(&p, &old)?;
    check(&f, &[H0, H0 + 2])?;
    assert!(matches!(
        Builder::open(&f.dir)?.status(H0 + 1)?,
        Status::Due(_)
    ));
    assert_eq!(fill(&f.dir)?.written, 1);
    assert_eq!(std::fs::read(&p)?, good, "same bytes once rebuilt");
    check(&f, &[H0, H0 + 1, H0 + 2])?;
    Ok(())
}

/// The marks of the fixture, pinned to `signals::RULES`: a change of what
/// the rules mark must bump it (every file written before is then stale).
#[test]
fn rules_version_pins_the_marks() -> Result<()> {
    let f = fixture()?;
    let mut b = Builder::open(&f.dir)?;
    let mut text = String::new();
    for h in H0..OPEN {
        if let Some((_, m, _, _)) = b.compute(h)? {
            for (k, fl) in &m.marks {
                text.push_str(&format!("{h}:{}:{}={fl};", k >> 16, k & 0xffff));
            }
        }
    }
    use sha2::{Digest, Sha256};
    let digest: String = Sha256::digest(text.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let pinned: &[(u32, &str)] = &[(
        1,
        "38d49aeeb509b872611b778daed949885df7751ab09cffcc672fedd5e0712d98",
    )];
    let want = pinned.iter().find(|p| p.0 == signals::RULES).map(|p| p.1);
    assert_eq!(Some(digest.as_str()), want, "marks {text}");
    Ok(())
}
