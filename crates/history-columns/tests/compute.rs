//! `ctx.compute` against the same computation done over `ctx.data` reads:
//! a reference that reads each token as a function would
//! (`HistoryReader::read_hour`, hour after hour, `withEvents`), then
//! filters, groups and measures trade by trade, written apart from the
//! engine. Random plans over a synthetic store (several hours, a token
//! spanning blocks, rejected operations, other quotes, creations, trades
//! filed in a neighbouring hour, an open hour), then the same with derived
//! files, then derived files stale, corrupt or missing (same results).
mod support;
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use funrun_proto::compute::{
    self as pc, Agg, Budget, Cmp, Column, ComputeResult, Control, Field, Filter, GroupKey, Kind,
    Lit, OrderBy, Plan, Quote, Subject, Window,
};
use history_columns::derived::{Builder, Built, Verified};
use history_columns::{ColumnsReader, Live};
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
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
    let open = Arc::new(OpenHours::new());
    open.tick(&dir, token_history::serve::query::now_ms())?;
    Ok(Fixture {
        _built: built,
        dir,
        open,
    })
}

fn every_mint() -> Vec<String> {
    (0..8).map(mint).collect()
}

// ---- the reference ---------------------------------------------------------------

#[derive(Clone, Debug)]
struct T {
    hour: i64,
    line: u32,
    op: u16,
    time: i64,
    side: u8,
    protocol: u8,
    token: String,
    trader: Option<String>,
    quote: String,
    quote_raw: u64,
    token_raw: u64,
    quote_amount: f64,
    token_amount: f64,
}

/// Every trade and creation of `mint` in `[since, until)`, and its rejected
/// operations there, read as `ctx.data.tokenTrades(mint, {withEvents})`.
fn read_token(
    reader: &dyn HistoryReader,
    m: &str,
    w: Window,
) -> (Vec<T>, Vec<(i64, u32, i64, Option<String>)>, u64) {
    let (mut trades, mut creates, mut skipped) = (Vec::new(), Vec::new(), 0u64);
    let mut after = None;
    loop {
        let r = ReadRequest {
            scope: Scope::Token(m.into()),
            since_ms: w.since,
            until_ms: w.until,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: true,
            after_hour: after,
            with_market: true,
            with_events: true,
            with_order: false,
            with_tx: false,
        };
        let Some(b) = reader.read_hour(&r).unwrap() else {
            break;
        };
        after = Some(b.hour);
        skipped += b.skipped as u64;
        // An empty batch (an hour with a gap) has no market columns.
        let Some(mk) = b.market.as_ref() else {
            assert_eq!(b.len, 0);
            continue;
        };
        for i in 0..b.len {
            if b.side[i] == 2 {
                if mk.event[i] == mf::EVENT_CREATE {
                    let s = mk.signer[i];
                    creates.push((
                        b.hour,
                        b.line[i],
                        b.time_ms[i] as i64,
                        (s >= 0).then(|| b.addresses[s as usize].clone()),
                    ));
                }
                continue;
            }
            trades.push(T {
                hour: b.hour,
                line: b.line[i],
                op: b.op[i],
                time: b.time_ms[i] as i64,
                side: b.side[i],
                protocol: b.protocol[i],
                token: b.addresses[b.mint[i] as usize].clone(),
                trader: (b.trader[i] >= 0).then(|| b.addresses[b.trader[i] as usize].clone()),
                quote: b.addresses[b.quote_mint[i] as usize].clone(),
                quote_raw: b.quote_raw[i],
                token_raw: b.token_raw[i],
                quote_amount: b.quote_amount[i],
                token_amount: b.token_amount[i],
            });
        }
    }
    (trades, creates, skipped)
}

/// What a trade knows of its token.
#[derive(Clone, Default)]
struct Tok {
    created: Option<i64>,
    creator: Option<String>,
    stages: Vec<Option<Vec<V>>>,
}

/// A measure's value.
#[derive(Clone, Copy, Debug, PartialEq)]
enum V {
    Count(u64),
    Int(Option<u128>),
    F(f64),
}
impl V {
    fn f(self) -> f64 {
        match self {
            V::Count(n) => n as f64,
            V::Int(Some(n)) => n as f64,
            V::Int(None) => f64::NAN,
            V::F(f) => f,
        }
    }
    fn known(self) -> bool {
        match self {
            V::Int(None) => false,
            V::F(f) => !f.is_nan(),
            _ => true,
        }
    }
}

/// A value of a trade field.
#[derive(Clone, Debug, PartialEq)]
enum FV {
    Code(u8),
    Text(String),
    Int(u64),
    F(f64),
    Bool(bool),
    Stage(V),
}

fn field(t: &T, tok: &Tok, f: Field) -> Option<FV> {
    Some(match f {
        Field::Side => FV::Code(t.side),
        Field::Protocol => FV::Code(t.protocol),
        Field::Token => FV::Text(t.token.clone()),
        Field::Trader => FV::Text(t.trader.clone()?),
        Field::QuoteMint => FV::Text(t.quote.clone()),
        Field::TimeMs => FV::F(t.time as f64),
        Field::AgeMs => FV::F((t.time - tok.created?) as f64),
        Field::QuoteRaw => FV::Int(t.quote_raw),
        Field::TokenRaw => FV::Int(t.token_raw),
        Field::QuoteAmount => FV::F(t.quote_amount),
        Field::TokenAmount => FV::F(t.token_amount),
        Field::ExecPrice => FV::F(t.quote_amount / t.token_amount),
        Field::IsCreator => FV::Bool(t.trader.is_some() && t.trader == tok.creator),
        Field::Stage(s, m) => FV::Stage(tok.stages.get(s)?.as_ref()?[m]),
    })
}

/// `a` against literal `l` (exact for integers).
fn compare(a: &FV, l: &Lit) -> Option<Ordering> {
    let int_f = |v: u128, f: f64| -> Option<Ordering> {
        if f.is_nan() {
            return None;
        }
        // Exact: compare v with f through a wide decimal.
        if f < 0.0 {
            return Some(Ordering::Greater);
        }
        let fl = f.floor();
        if fl >= 3.0e38 {
            return Some(Ordering::Less);
        }
        Some(match v.cmp(&(fl as u128)) {
            Ordering::Equal if f > fl => Ordering::Less,
            o => o,
        })
    };
    match (a, l) {
        (FV::Code(x), Lit::Code(y)) => Some(x.cmp(y)).map(|o| {
            if o == Ordering::Equal {
                o
            } else {
                Ordering::Less
            }
        }),
        (FV::Text(x), Lit::Text(y)) => Some(if x == y {
            Ordering::Equal
        } else {
            Ordering::Less
        }),
        (FV::Bool(x), Lit::Bool(y)) => Some(if x == y {
            Ordering::Equal
        } else {
            Ordering::Less
        }),
        (FV::Int(x), Lit::Int(y)) => Some((*x as u128).cmp(y)),
        (FV::Int(x), Lit::Num(f)) => int_f(*x as u128, *f),
        (FV::F(x), Lit::Num(f)) => x.partial_cmp(f),
        (FV::Stage(v), l) => vcompare(*v, l),
        _ => None,
    }
}
fn vcompare(v: V, l: &Lit) -> Option<Ordering> {
    match (v, l) {
        (V::Count(n), Lit::Int(i)) => Some((n as u128).cmp(i)),
        (V::Count(n), Lit::Num(f)) => (n as f64).partial_cmp(f).filter(|_| (n as f64) as u64 == n),
        (V::Int(Some(n)), Lit::Int(i)) => Some(n.cmp(i)),
        (V::Int(Some(n)), Lit::Num(f)) => {
            let fl = f.floor();
            if *f < 0.0 {
                Some(Ordering::Greater)
            } else {
                Some(match n.cmp(&(fl as u128)) {
                    Ordering::Equal if *f > fl => Ordering::Less,
                    o => o,
                })
            }
        }
        (V::F(x), Lit::Num(f)) => x.partial_cmp(f),
        (V::F(x), Lit::Int(i)) => x.partial_cmp(&(*i as f64)),
        _ => None,
    }
}

fn holds(o: Option<Ordering>, c: Cmp) -> bool {
    match o {
        None => false,
        Some(o) => match c {
            Cmp::Eq => o == Ordering::Equal,
            Cmp::Ne => o != Ordering::Equal,
            Cmp::Gt => o == Ordering::Greater,
            Cmp::Gte => o != Ordering::Less,
            Cmp::Lt => o == Ordering::Less,
            Cmp::Lte => o != Ordering::Greater,
        },
    }
}

fn trade_filter(f: &Filter, t: &T, tok: &Tok) -> bool {
    match f {
        Filter::And(v) => v.iter().all(|f| trade_filter(f, t, tok)),
        Filter::Or(v) => v.iter().any(|f| trade_filter(f, t, tok)),
        Filter::Not(f) => !trade_filter(f, t, tok),
        Filter::Cmp(Subject::Trade(fl), c, l) => match field(t, tok, *fl) {
            None => false,
            Some(FV::F(x)) if x.is_nan() => false,
            Some(v) => holds(compare(&v, l), *c),
        },
        Filter::In(Subject::Trade(fl), ls, neg) => match field(t, tok, *fl) {
            None => false,
            Some(FV::F(x)) if x.is_nan() => false,
            Some(v) => ls.iter().any(|l| compare(&v, l) == Some(Ordering::Equal)) != *neg,
        },
        _ => true,
    }
}

/// A group key's value.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum KV {
    Text(Option<String>),
    Code(u8),
    Num(i64),
}

fn key(t: &T, tok: &Tok, k: GroupKey) -> Option<KV> {
    Some(match k {
        GroupKey::Token => KV::Text(Some(t.token.clone())),
        GroupKey::Trader => KV::Text(t.trader.clone()),
        GroupKey::QuoteMint => KV::Text(Some(t.quote.clone())),
        GroupKey::Side => KV::Code(t.side),
        GroupKey::Protocol => KV::Code(t.protocol),
        GroupKey::Time(w) => KV::Num(t.time.div_euclid(w) * w),
        GroupKey::Age(w) => KV::Num((t.time - tok.created?).div_euclid(w) * w),
    })
}

/// One plan's measures (or a stage's), over one group's trades in trade order.
fn measure(ms: &[pc::Measure], trades: &[(&T, &Tok)]) -> Vec<V> {
    let mut out: Vec<V> = ms
        .iter()
        .map(|m| {
            let sel: Vec<&(&T, &Tok)> = trades
                .iter()
                .filter(|(t, k)| m.filter.as_ref().is_none_or(|f| trade_filter(f, t, k)))
                .collect();
            let nums = |f: Field| -> Vec<FV> {
                sel.iter()
                    .filter_map(|(t, k)| field(t, k, f))
                    .filter(|v| !matches!(v, FV::F(x) if x.is_nan()))
                    .collect()
            };
            let ints = |f| -> Vec<u128> {
                nums(f)
                    .into_iter()
                    .map(|v| match v {
                        FV::Int(i) => i as u128,
                        _ => unreachable!(),
                    })
                    .collect()
            };
            let floats = |f| -> Vec<f64> {
                nums(f)
                    .into_iter()
                    .map(|v| match v {
                        FV::F(x) => x,
                        FV::Int(i) => i as f64,
                        _ => unreachable!(),
                    })
                    .collect()
            };
            match m.agg {
                Agg::Count => V::Count(sel.len() as u64),
                Agg::CountDistinct(f) => V::Count(
                    sel.iter()
                        .filter_map(|(t, k)| match field(t, k, f) {
                            Some(FV::Text(s)) => Some(s),
                            _ => None,
                        })
                        .collect::<HashSet<_>>()
                        .len() as u64,
                ),
                Agg::Ratio(..) => V::F(f64::NAN),
                agg => {
                    let f = agg.field().unwrap();
                    if f.integer() {
                        let v = ints(f);
                        match agg {
                            Agg::Sum(_) => V::Int(Some(v.iter().sum())),
                            Agg::Min(_) => V::Int(v.iter().min().copied()),
                            Agg::Max(_) => V::Int(v.iter().max().copied()),
                            Agg::First(_) => V::Int(v.first().copied()),
                            Agg::Last(_) => V::Int(v.last().copied()),
                            Agg::Avg(_) => V::F(if v.is_empty() {
                                f64::NAN
                            } else {
                                v.iter().sum::<u128>() as f64 / v.len() as f64
                            }),
                            _ => unreachable!(),
                        }
                    } else {
                        let v = floats(f);
                        V::F(match agg {
                            Agg::Sum(_) => v.iter().sum(),
                            Agg::Min(_) => v
                                .iter()
                                .copied()
                                .fold(f64::NAN, |a, b| if a.is_nan() || b < a { b } else { a }),
                            Agg::Max(_) => v
                                .iter()
                                .copied()
                                .fold(f64::NAN, |a, b| if a.is_nan() || b > a { b } else { a }),
                            Agg::First(_) => v.first().copied().unwrap_or(f64::NAN),
                            Agg::Last(_) => v.last().copied().unwrap_or(f64::NAN),
                            Agg::Avg(_) => {
                                if v.is_empty() {
                                    f64::NAN
                                } else {
                                    v.iter().sum::<f64>() / v.len() as f64
                                }
                            }
                            _ => unreachable!(),
                        })
                    }
                }
            }
        })
        .collect();
    for (i, m) in ms.iter().enumerate() {
        if let Agg::Ratio(a, b) = m.agg {
            out[i] = V::F(out[a].f() / out[b].f());
        }
    }
    out
}

fn having(f: &Filter, keys: &[KV], vals: &[V], gb: &[GroupKey]) -> bool {
    let kcmp = |k: usize, l: &Lit| -> Option<Ordering> {
        match (&keys[k], l) {
            (KV::Text(Some(s)), Lit::Text(t)) => Some(if s == t {
                Ordering::Equal
            } else {
                Ordering::Less
            }),
            (KV::Text(None), _) => None,
            (KV::Code(c), Lit::Code(d)) => Some(if c == d {
                Ordering::Equal
            } else {
                Ordering::Less
            }),
            (KV::Num(x), Lit::Num(f)) => (*x as f64).partial_cmp(f),
            _ => None,
        }
    };
    let _ = gb;
    match f {
        Filter::And(v) => v.iter().all(|f| having(f, keys, vals, gb)),
        Filter::Or(v) => v.iter().any(|f| having(f, keys, vals, gb)),
        Filter::Not(f) => !having(f, keys, vals, gb),
        Filter::Cmp(Subject::Measure(m), c, l) => holds(vcompare(vals[*m], l), *c),
        Filter::In(Subject::Measure(m), ls, neg) => {
            vals[*m].known()
                && ls
                    .iter()
                    .any(|l| vcompare(vals[*m], l) == Some(Ordering::Equal))
                    != *neg
        }
        Filter::Cmp(Subject::Key(k), c, l) => holds(kcmp(*k, l), *c),
        Filter::In(Subject::Key(k), ls, neg) => {
            !matches!(keys[*k], KV::Text(None))
                && ls.iter().any(|l| kcmp(*k, l) == Some(Ordering::Equal)) != *neg
        }
        _ => true,
    }
}

/// The value order of the engine: larger first when `desc`, unknown last.
fn vorder(a: V, b: V, desc: bool) -> Ordering {
    match (a.known(), b.known()) {
        (false, false) => return Ordering::Equal,
        (false, true) => return Ordering::Greater,
        (true, false) => return Ordering::Less,
        _ => {}
    }
    let o = match (a, b) {
        (V::Count(x), V::Count(y)) => x.cmp(&y),
        (V::Int(Some(x)), V::Int(Some(y))) => x.cmp(&y),
        _ => a.f().total_cmp(&b.f()),
    };
    if desc { o.reverse() } else { o }
}
fn korder(a: &KV, b: &KV) -> Ordering {
    match (a, b) {
        (KV::Text(Some(x)), KV::Text(Some(y))) => x.cmp(y),
        (KV::Text(None), KV::Text(Some(_))) => Ordering::Greater,
        (KV::Text(Some(_)), KV::Text(None)) => Ordering::Less,
        _ => a.cmp(b),
    }
}

/// Groups of a plan (or a stage, `gb = [token]`), finished: (keys, values).
#[allow(clippy::too_many_arguments)]
fn groups(
    plan: &Plan,
    gb: &[GroupKey],
    ms: &[pc::Measure],
    filter: Option<&Filter>,
    data: &HashMap<String, (Vec<T>, Tok, u64)>,
) -> Vec<(Vec<KV>, Vec<V>)> {
    let mut by: BTreeMap<Vec<KV>, Vec<(&T, &Tok)>> = BTreeMap::new();
    for (m, (trades, tok, _)) in data {
        // `quote: "auto"` per token: SOL when it has a SOL trade in the range.
        let auto = matches!(plan.quote, Quote::Auto).then(|| {
            let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
            for t in trades.iter().filter(|t| plan.range.contains(t.time)) {
                *counts.entry(&t.quote).or_default() += 1;
            }
            if counts.contains_key(SOL_MINT) {
                SOL_MINT.to_string()
            } else {
                let mut v: Vec<_> = counts.into_iter().collect();
                v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
                v.first().map(|x| x.0.to_string()).unwrap_or_default()
            }
        });
        let _ = m;
        for t in trades {
            if !plan.range.contains(t.time) {
                continue;
            }
            let ok = match &plan.quote {
                Quote::Mint(q) => &t.quote == q,
                Quote::Any => true,
                Quote::Auto => Some(&t.quote) == auto.as_ref(),
            };
            if !ok || filter.is_some_and(|f| !trade_filter(f, t, tok)) {
                continue;
            }
            let Some(k) = gb
                .iter()
                .map(|g| key(t, tok, *g))
                .collect::<Option<Vec<KV>>>()
            else {
                continue;
            };
            by.entry(k).or_default().push((t, tok));
        }
    }
    by.into_iter()
        .map(|(k, mut ts)| {
            ts.sort_by_key(|(t, _)| (t.hour, t.line, t.op));
            let v = measure(ms, &ts);
            (k, v)
        })
        .collect()
}

/// The plan, computed over token reads.
fn reference(
    reader: &dyn HistoryReader,
    plan: &Plan,
    all: &[String],
) -> Result<(Vec<(Vec<KV>, Vec<V>)>, u64)> {
    let tokens: Vec<String> = plan.tokens.clone().unwrap_or_else(|| all.to_vec());
    let cw = plan.creation_window();
    let mut data: HashMap<String, (Vec<T>, Tok, u64)> = HashMap::new();
    for m in &tokens {
        let (trades, _, skipped) = read_token(reader, m, plan.range);
        let (_, creates, _) = read_token(reader, m, cw);
        let first = creates
            .iter()
            .filter(|c| cw.contains(c.2))
            .min_by_key(|c| (c.0, c.1));
        if plan.created.is_some() && first.is_none() {
            continue;
        }
        let tok = Tok {
            created: first.map(|c| c.2),
            creator: first.and_then(|c| c.3.clone()),
            stages: Vec::new(),
        };
        data.insert(m.clone(), (trades, tok, skipped));
    }
    // Stages, then their values on each token.
    let mut stage_vals: Vec<HashMap<String, Vec<V>>> = Vec::new();
    for st in &plan.stages {
        let gs = groups(
            plan,
            &[GroupKey::Token],
            &st.measures,
            st.filter.as_ref(),
            &data,
        );
        let mut m = HashMap::new();
        for (k, v) in gs {
            if st
                .having
                .as_ref()
                .is_some_and(|h| !having(h, &k, &v, &[GroupKey::Token]))
            {
                continue;
            }
            let KV::Text(Some(t)) = &k[0] else {
                unreachable!()
            };
            m.insert(t.clone(), v);
        }
        stage_vals.push(m);
    }
    for (m, (_, tok, _)) in data.iter_mut() {
        tok.stages = stage_vals.iter().map(|s| s.get(m).cloned()).collect();
    }
    let skipped: u64 = data.values().map(|d| d.2).sum();
    let mut rows = groups(
        plan,
        &plan.group_by,
        &plan.measures,
        plan.filter.as_ref(),
        &data,
    );
    if let Some(h) = &plan.having {
        rows.retain(|(k, v)| having(h, k, v, &plan.group_by));
    }
    let by_keys = |a: &(Vec<KV>, Vec<V>), b: &(Vec<KV>, Vec<V>)| {
        a.0.iter()
            .zip(&b.0)
            .map(|(x, y)| korder(x, y))
            .find(|o| *o != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    };
    if let Some(t) = &plan.top {
        let part =
            |r: &(Vec<KV>, Vec<V>)| t.per.iter().map(|&j| r.0[j].clone()).collect::<Vec<_>>();
        let mut parts: BTreeMap<Vec<KV>, Vec<(Vec<KV>, Vec<V>)>> = BTreeMap::new();
        for r in rows {
            parts.entry(part(&r)).or_default().push(r);
        }
        rows = Vec::new();
        for (_, mut v) in parts {
            v.sort_by(|a, b| vorder(a.1[t.by], b.1[t.by], true).then_with(|| by_keys(a, b)));
            v.truncate(t.n);
            rows.extend(v);
        }
    }
    rows.sort_by(|a, b| {
        for o in &plan.order_by {
            let c = match *o {
                OrderBy::Key(k, d) => {
                    let c = korder(&a.0[k], &b.0[k]);
                    if d { c.reverse() } else { c }
                }
                OrderBy::Measure(m, d) => vorder(a.1[m], b.1[m], d),
            };
            if c != Ordering::Equal {
                return c;
            }
        }
        match &plan.top {
            Some(t) if plan.order_by.is_empty() => {
                vorder(a.1[t.by], b.1[t.by], true).then_with(|| by_keys(a, b))
            }
            _ => by_keys(a, b),
        }
    });
    if let Some(l) = plan.limit {
        rows.truncate(l);
    }
    Ok((rows, skipped))
}

// ---- running and comparing -------------------------------------------------------

fn run(
    reader: &ColumnsReader,
    plans: &[Plan],
    threads: usize,
) -> Result<Vec<ComputeResult>, funrun_proto::columns::ReadError> {
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let control = Control {
        budget: Budget {
            threads,
            ..Budget::default()
        },
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: OPEN * H + 50 * MIN,
    };
    reader.compute_plans(plans, &control)
}

/// Columns equal, floats bit for bit (NaN equals NaN).
fn bits(a: &[(String, Column)], b: &[(String, Column)]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|((n, x), (m, y))| {
            n == m
                && match (x, y) {
                    (Column::F64(x), Column::F64(y)) => {
                        x.len() == y.len()
                            && x.iter().zip(y).all(|(p, q)| p.to_bits() == q.to_bits())
                    }
                    _ => x == y,
                }
        })
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || ((a - b).abs() <= 1e-9 * a.abs().max(b.abs()))
}

/// The engine's result equals the reference's.
fn same(
    plan: &Plan,
    r: &ComputeResult,
    (want, skipped): &(Vec<(Vec<KV>, Vec<V>)>, u64),
    what: &str,
) {
    assert_eq!(r.length, want.len(), "{what}: rows; plan {plan:?}");
    assert_eq!(r.skipped, *skipped, "{what}: skipped; plan {plan:?}");
    for (j, k) in plan.group_by.iter().enumerate() {
        let col = &r.columns[j].1;
        for (i, (kv, _)) in want.iter().enumerate() {
            let ok = match (col, &kv[j]) {
                (Column::Text(v), KV::Text(t)) => &v[i] == t,
                (Column::Text(v), KV::Code(c)) => {
                    let names: &[&str] = if *k == GroupKey::Side {
                        &["buy", "sell"]
                    } else {
                        &["pumpfun", "pumpswap"]
                    };
                    v[i].as_deref() == Some(names[*c as usize])
                }
                (Column::F64(v), KV::Num(n)) => v[i] == *n as f64,
                _ => false,
            };
            assert!(
                ok,
                "{what}: key {} row {i}: {:?} vs {:?}; plan {plan:?}",
                k.name(),
                col,
                kv[j]
            );
        }
    }
    let nk = plan.group_by.len();
    for (mi, m) in plan.measures.iter().enumerate() {
        let col = &r.columns[nk + mi].1;
        for (i, (_, vals)) in want.iter().enumerate() {
            let w = vals[mi];
            let ok = match (col, m.agg.kind(), w) {
                (Column::F64(v), Kind::Count, V::Count(n)) => v[i] == n as f64,
                (Column::Int(v), Kind::Int, V::Int(x)) => v[i].map(u128::from) == x,
                (Column::F64(v), Kind::Float, V::F(x)) => close(v[i], x),
                _ => false,
            };
            assert!(
                ok,
                "{what}: measure {} row {i}: {:?} vs {:?}; plan {plan:?}",
                m.name, col, w
            );
        }
    }
}

// ---- random plans ----------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
}

fn random_filter(g: &mut Rng, depth: u32, with_stage: bool) -> Value {
    if depth > 0 && g.below(4) == 0 {
        let a = random_filter(g, depth - 1, with_stage);
        let b = random_filter(g, depth - 1, with_stage);
        return match g.below(3) {
            0 => json!({"and": [a, b]}),
            1 => json!({"or": [a, b]}),
            _ => json!({"not": a}),
        };
    }
    match g.below(if with_stage { 11 } else { 10 }) {
        0 => json!({"side": g.pick(&["buy", "sell"])}),
        1 => json!({"protocol": {"in": [g.pick(&["pumpfun", "pumpswap"])]}}),
        2 => match g.below(4) {
            0 => json!({"trader": wallet(g.below(9))}),
            1 => json!({"trader": {"ne": wallet(g.below(9))}}),
            2 => json!({"trader": {"in": [wallet(g.below(9)), wallet(g.below(12))]}}),
            _ => json!({"trader": {"notIn": [wallet(g.below(9))]}}),
        },
        3 => json!({"token": {"in": [mint(g.below(8)), mint(g.below(8))]}}),
        4 => {
            let v = [0.001, 0.05, 0.3, 1.0][g.below(4) as usize];
            json!({"quoteAmount": {g.pick(&["gt", "lt", "gte"]).to_string(): v}})
        }
        5 => {
            let v = ["1500000000", "3000000000", "20000000"][g.below(3) as usize];
            json!({"tokenRaw": {g.pick(&["gt", "lte"]).to_string(): v}})
        }
        6 => {
            let v = [60_000, 300_000, 3_600_000, 7_200_000][g.below(4) as usize];
            json!({"ageMs": {"lt": v}})
        }
        7 => json!({"isCreator": g.below(2) == 0}),
        8 => json!({"timeMs": {"gte": (H0 + g.below(5) as i64) * H + 20 * MIN}}),
        9 => json!({"execPrice": {"gt": 1e-6}}),
        _ => {
            let v = [0.0, 0.5, 2.0][g.below(3) as usize];
            json!({"s.vol": {"gt": v}})
        }
    }
}

fn random_plan(g: &mut Rng) -> Value {
    let start = H0 * H + g.below(4) as i64 * H + g.below(60) as i64 * MIN - H / 2;
    let len = [MIN * 15, H, 3 * H, 6 * H][g.below(4) as usize];
    let range =
        json!({"since": start.max(H0 * H - H), "until": (start + len).min(OPEN * H + 50 * MIN)});
    let mut plan = json!({"range": range, "allowPartial": true});
    let keys = ["token", "trader", "quoteMint", "side", "protocol"];
    let mut gb: Vec<Value> = Vec::new();
    for _ in 0..g.below(3) {
        let k = match g.below(7) {
            5 => json!({"time": g.pick(&["1m", "5m", "1h"])}),
            6 => json!({"age": g.pick(&["1m", "10m"])}),
            i => json!(keys[i as usize]),
        };
        let name = k
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| k.as_object().unwrap().keys().next().unwrap().clone());
        if !gb.iter().any(|x| {
            x.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| x.as_object().unwrap().keys().next().unwrap().clone())
                == name
        }) {
            gb.push(k);
        }
    }
    let by_token = gb.iter().any(|k| k == "token");
    let by_quote = gb.iter().any(|k| k == "quoteMint");
    let quote = match g.below(5) {
        0 if by_token => json!("auto"),
        1 => json!(USDC_MINT),
        2 => json!("any"),
        _ => json!("SOL"),
    };
    let fields_any = ["tokenRaw", "tokenAmount", "timeMs", "ageMs"];
    let fields_q = [
        "quoteRaw",
        "quoteAmount",
        "execPrice",
        "tokenRaw",
        "tokenAmount",
        "timeMs",
        "ageMs",
    ];
    let any = quote == "any" && !by_quote;
    let mut measures = serde_json::Map::new();
    let nm = 1 + g.below(4);
    for i in 0..nm {
        let f = if any {
            *g.pick(&fields_any)
        } else {
            *g.pick(&fields_q)
        };
        let mut m = match g.below(9) {
            0 => json!({"count": true}),
            1 => json!({"countDistinct": g.pick(&["trader", "token", "quoteMint"])}),
            2 => json!({"sum": f}),
            3 => json!({"min": f}),
            4 => json!({"max": f}),
            5 => json!({"avg": f}),
            6 => json!({"first": f}),
            7 => json!({"last": f}),
            _ => json!({"sum": if any { "tokenRaw" } else { "quoteRaw" }}),
        };
        if g.below(3) == 0 {
            m["where"] = random_filter(g, 1, false);
        }
        measures.insert(format!("m{i}"), m);
    }
    if nm >= 2 && g.below(3) == 0 {
        measures.insert("r".into(), json!({"ratio": ["m0", "m1"]}));
    }
    plan["measures"] = Value::Object(measures);
    if !gb.is_empty() {
        plan["groupBy"] = json!(gb);
    }
    plan["quote"] = quote;
    if g.below(2) == 0 {
        plan["where"] = random_filter(g, 2, false);
    }
    if g.below(4) == 0 {
        plan["tokens"] = json!([mint(g.below(8)), mint(g.below(8)), mint(0)]);
    }
    if g.below(5) == 0 {
        plan["created"] = json!({"since": H0 * H, "until": OPEN * H});
    }
    // Order and top on exact measures only (ties then by keys).
    match g.below(4) {
        0 => plan["having"] = json!({"m0": {"gte": 2}}),
        1 => {
            plan["measures"]["n"] = json!({"count": true});
            plan["top"] = json!({"by": "n", "n": 1 + g.below(5)});
        }
        2 => {
            plan["measures"]["n"] = json!({"count": true});
            plan["orderBy"] = json!([{"by": "n", "desc": true}]);
            plan["limit"] = json!(1 + g.below(10));
        }
        _ => {}
    }
    if g.below(6) == 0 {
        plan["with"] = json!({"s": {"measures": {"vol": {"sum": "quoteAmount"}}}});
        plan["quote"] = json!("SOL");
        let f = random_filter(g, 0, true);
        plan["where"] = json!({"or": [f, {"s.vol": {"gt": 1.0}}]});
    }
    plan
}

#[test]
fn random_plans_equal_the_same_computation_over_token_reads() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let mut g = Rng(0x9e37_79b9_7f4a_7c15);
    let mut checked = 0;
    for i in 0..300 {
        let v = random_plan(&mut g);
        let plans = match pc::parse(&v, OPEN * H + 50 * MIN) {
            Ok(p) => p,
            Err(e) => panic!("plan {i} does not parse: {e}: {v}"),
        };
        let want = reference(&reader, &plans[0], &all)?;
        for threads in [1, 3] {
            let got =
                run(&reader, &plans, threads).unwrap_or_else(|e| panic!("plan {i}: {e:?}: {v}"));
            same(
                &plans[0],
                &got[0],
                &want,
                &format!("plan {i} ({threads} threads): {v}"),
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 300);
    Ok(())
}

/// Derived files read the same pieces as the blocks, and compute gives
/// the same results (bit for bit) from them, from stale, corrupt or missing
/// ones (read from the blocks), and from an old index without seal ids.
#[test]
fn derived_files_give_the_same_results_and_fall_back() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let mut g = Rng(0x2545_f491_4f6c_dd1d);
    let plans: Vec<Vec<Plan>> = (0..60)
        .map(|_| pc::parse(&random_plan(&mut g), OPEN * H + 50 * MIN).unwrap())
        .collect();
    let before: Vec<_> = plans.iter().map(|p| run(&reader, p, 2).unwrap()).collect();
    assert!(before.iter().all(|r| r[0].stats.derived_hours == 0));
    let mut b = Builder::open(&f.dir)?;
    for h in H0..OPEN {
        assert!(matches!(b.build(h, false)?, Built::Written(_)));
        assert!(matches!(b.build(h, false)?, Built::Current));
        assert_eq!(b.verify(h)?, Verified::Same, "hour {h}");
    }
    for (p, want) in plans.iter().zip(&before) {
        let got = run(&reader, p, 2).unwrap();
        assert!(
            bits(&got[0].columns, &want[0].columns),
            "{p:?}: {:?} vs {:?}",
            got[0].columns,
            want[0].columns
        );
        assert_eq!(got[0].skipped, want[0].skipped);
        if p[0].tokens.is_none() {
            assert!(got[0].stats.derived_hours > 0, "{:?}", got[0].stats);
        }
    }
    // Corrupt one, make one stale (a new seal id), remove one.
    let name = |h: i64| token_history::thp2::hour_name(h * H);
    let corrupt = f.dir.join("hours").join(name(H0)).join("cols.t2");
    let mut bytes = std::fs::read(&corrupt)?;
    bytes[100] ^= 0x55;
    std::fs::write(&corrupt, bytes)?;
    let db = rusqlite::Connection::open(f.dir.join("index.sqlite"))?;
    db.execute(
        "UPDATE hours SET seal_id=randomblob(16) WHERE hour=?1",
        [H0 + 1],
    )?;
    std::fs::remove_file(f.dir.join("hours").join(name(H0 + 2)).join("cols.t2"))?;
    assert!(matches!(b.verify(H0)?, Verified::Unusable(_)));
    assert!(matches!(b.verify(H0 + 1)?, Verified::Unusable(_)));
    for (p, want) in plans.iter().zip(&before) {
        let got = run(&reader, p, 3).unwrap();
        assert!(bits(&got[0].columns, &want[0].columns), "{p:?}");
    }
    // Rebuilt: current again.
    for h in H0..OPEN {
        b.build(h, false)?;
        assert_eq!(b.verify(h)?, Verified::Same);
    }
    Ok(())
}

/// The six use cases, as plans, against the reference.
#[test]
fn use_cases() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let all = every_mint();
    let now = OPEN * H + 50 * MIN;
    let cases = [
        // 1. Strong start: volume in the first 5 minutes after creation vs the next hour.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H},
            "groupBy": ["token"], "allowPartial": true,
            "measures": {"early": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 300_000}}},
                         "next": {"sum": "quoteAmount", "where": {"ageMs": {"gte": 300_000, "lt": 3_900_000}}},
                         "earlyBuyers": {"countDistinct": "trader", "where": {"side": "buy", "ageMs": {"lt": 300_000}}}},
            "orderBy": [{"by": "earlyBuyers", "desc": true}]}),
        // 2. Hot tokens: top 20 by 15-minute volume with at least 3 distinct buyers.
        json!({"range": {"last": "15m"}, "groupBy": ["token"], "allowPartial": true,
            "measures": {"volume": {"sum": "quoteRaw"}, "buyers": {"countDistinct": "trader", "where": {"side": "buy"}}, "trades": {"count": true}},
            "having": {"buyers": {"gte": 3}}, "top": {"by": "volume", "n": 20}}),
        // 3. Snipers: buys within 30 s of creation, and how many of those tokens did > 0.5 SOL in their first hour.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H}, "allowPartial": true,
            "with": {"outcome": {"measures": {"vol1h": {"sum": "quoteAmount", "where": {"ageMs": {"lt": 3_600_000}}}}}},
            "where": {"side": "buy", "ageMs": {"lt": 30_000}}, "groupBy": ["trader"],
            "measures": {"sniped": {"countDistinct": "token"}, "winners": {"countDistinct": "token", "where": {"outcome.vol1h": {"gt": 0.5}}}},
            "orderBy": [{"by": "winners", "desc": true}, {"by": "sniped", "desc": true}]}),
        // 4. One-minute candles of a token since its creation.
        json!({"range": {"since": H0 * H + 30_000, "until": now}, "tokens": [mint(1)], "groupBy": [{"time": "1m"}], "allowPartial": true,
            "measures": {"open": {"first": "execPrice"}, "high": {"max": "execPrice"}, "low": {"min": "execPrice"},
                         "close": {"last": "execPrice"}, "volume": {"sum": "quoteAmount"}, "trades": {"count": true}},
            "orderBy": ["time"]}),
        // 5. Rugs: the creator sold 80 % or more of what it bought within 10 minutes.
        json!({"range": {"since": H0 * H, "until": now}, "created": {"since": H0 * H, "until": OPEN * H}, "allowPartial": true,
            "where": {"isCreator": true, "ageMs": {"lt": 600_000}}, "groupBy": ["token"],
            "measures": {"bought": {"sum": "tokenRaw", "where": {"side": "buy"}}, "sold": {"sum": "tokenRaw", "where": {"side": "sell"}},
                         "soldShare": {"ratio": ["sold", "bought"]}},
            "having": {"soldShare": {"gte": 0.8}}}),
    ];
    let mut results = Vec::new();
    for (i, c) in cases.iter().enumerate() {
        let plans = pc::parse(c, now).unwrap();
        let want = reference(&reader, &plans[0], &all)?;
        let mut got = run(&reader, &plans, 2).unwrap();
        same(&plans[0], &got[0], &want, &format!("case {}", i + 1));
        assert!(got[0].length > 0, "case {} is empty: {:?}", i + 1, got[0]);
        results.push(got.remove(0));
    }
    // Rugs: mints 2 and 4 (their creators sold 90 %), not 1 and 3.
    let Column::Text(rugs) = &results[4].columns[0].1 else {
        panic!()
    };
    let mut rugs: Vec<_> = rugs.iter().flatten().cloned().collect();
    rugs.sort();
    let mut want = vec![mint(2), mint(4)];
    want.sort();
    assert_eq!(rugs, want);
    // 6. A parameter grid: one read, several thresholds.
    let grid: Vec<Value> = [0.1, 0.5, 1.0, 5.0]
        .iter()
        .map(|t| json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "groupBy": ["token"],
            "measures": {"volume": {"sum": "quoteAmount"}, "big": {"count": true, "where": {"quoteAmount": {"gte": t}}}},
            "having": {"big": {"gte": 1}}}))
        .collect();
    let plans = pc::parse(&Value::Array(grid), now).unwrap();
    let got = run(&reader, &plans, 2).unwrap();
    assert_eq!(got.len(), 4);
    for (p, r) in plans.iter().zip(&got) {
        same(p, r, &reference(&reader, p, &all)?, "grid");
    }
    // One read for the four plans: as many hours as one plan alone.
    let one = run(&reader, &plans[..1], 2).unwrap();
    assert_eq!(got[0].stats.hours, one[0].stats.hours);
    assert_eq!(got[0].stats.trades, one[0].stats.trades);
    Ok(())
}

/// Rejected operations fail a plan without `allowPartial`, as a read does;
/// limits answer their codes.
#[test]
fn errors_and_limits() -> Result<()> {
    let f = fixture()?;
    let reader = ColumnsReader::open(&f.dir, Live::Shared(f.open.clone()))?;
    let now = OPEN * H + 50 * MIN;
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "measures": {"n": {"count": true}}}),
        now,
    )
    .unwrap();
    let e = run(&reader, &p, 2).unwrap_err();
    assert_eq!(e.code, "partial_coverage", "{e:?}");
    // Too many rows.
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "groupBy": [{"time": "1s"}], "measures": {"n": {"count": true}}}),
        now,
    )
    .unwrap();
    let (cpu, trades) = (AtomicU64::new(0), AtomicU64::new(0));
    let never = || false;
    let small = |b: Budget| Control {
        budget: b,
        cancelled: &never,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now,
    };
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                result_rows: 10,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::RESULT_LIMIT);
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                memory_bytes: 1000,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::MEMORY_LIMIT);
    let e = reader
        .compute_plans(
            &p,
            &small(Budget {
                trades: 10,
                ..Budget::default()
            }),
        )
        .unwrap_err();
    assert_eq!(e.code, pc::codes::LIMIT);
    let yes = || true;
    let c = Control {
        budget: Budget::default(),
        cancelled: &yes,
        cpu_ns: &cpu,
        trades: &trades,
        now_ms: now,
    };
    assert_eq!(reader.compute_plans(&p, &c).unwrap_err().code, "cancelled");
    // Exact sums beyond 64 bits are an error, not a wrong number.
    let p = pc::parse(
        &json!({"range": {"since": H0 * H, "until": now}, "allowPartial": true, "quote": "any", "measures": {"t": {"sum": "tokenRaw"}}}),
        now,
    )
    .unwrap();
    let r = run(&reader, &p, 1).unwrap();
    let Column::Int(v) = &r[0].columns[0].1 else {
        panic!()
    };
    assert!(v[0].unwrap() > 1 << 53, "{v:?}");
    Ok(())
}
