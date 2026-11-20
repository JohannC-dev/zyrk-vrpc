//! The reference of `ctx.compute`: the same computation over `ctx.data`
//! reads, written apart from the engine. Each token is read as a function
//! would (`HistoryReader::read_hour`, hour after hour, `withEvents`), then
//! its trades are filtered, grouped and measured one by one. Used by
//! `tests/compute.rs` and `examples/compute_bench.rs` (real hours).
#![allow(dead_code)]
use anyhow::Result;
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use funrun_proto::compute::{
    self as pc, Agg, Cmp, Field, Filter, GroupKey, Lit, OrderBy, Plan, Quote, Subject, Window,
};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

pub const SOL_MINT: &str = "So11111111111111111111111111111111111111112";

// ---- the reference ---------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct T {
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
    slot: u64,
    /// `order.txIndex`, `order.eventIndex`, `order.flags` (`withOrder`).
    tx: u32,
    event: u16,
    order_flags: u8,
    /// `market.flags` without the batch-dependent bits.
    market_flags: u16,
    /// `signalFlags` (a read naming it in `columns`).
    signal_flags: u8,
}
impl T {
    /// Its place in its token's sequence (`withOrder`), then a
    /// deterministic order across tokens.
    pub fn seq(&self) -> (i64, u64, u32, u16, u32, u16) {
        (
            self.hour, self.slot, self.tx, self.event, self.line, self.op,
        )
    }
}

/// Creations of a token: `(hour, line, time, creator)`.
pub type Creates = Vec<(i64, u32, i64, Option<String>)>;
/// A result row: its keys, then its measures.
pub type Row = (Vec<KV>, Vec<V>);
type TokData = (Vec<T>, Tok, u64);

/// The trades of `mint` in `[since, until)` and its rejected operations
/// there, read as `ctx.data.tokenTrades(mint, {sinceMs, untilMs})`; and its
/// creations, from `tokenTrades(mint, {sinceMs, untilMs, withEvents: true})`
/// (with events, the operations of some event rows are events, not trades).
pub fn read_token(reader: &dyn HistoryReader, m: &str, w: Window) -> (Vec<T>, Creates, u64) {
    let (trades, _, skipped) = read_once(reader, m, w, false);
    let (_, creates, _) = read_once(reader, m, w, true);
    (trades, creates, skipped)
}

fn read_once(
    reader: &dyn HistoryReader,
    m: &str,
    w: Window,
    events: bool,
) -> (Vec<T>, Creates, u64) {
    if events {
        return read_raw(reader, m, w, true, false);
    }
    // The sequence and `order.flags` from a read `withOrder`; `market.flags`
    // from a plain read (its chain bits follow the provider order).
    let (mut trades, creates, skipped) = read_raw(reader, m, w, false, true);
    let (plain, _, _) = read_raw(reader, m, w, false, false);
    let flags: HashMap<(i64, u32, u16), u16> = plain
        .iter()
        .map(|t| ((t.hour, t.line, t.op), t.market_flags))
        .collect();
    for t in &mut trades {
        t.market_flags = flags[&(t.hour, t.line, t.op)];
    }
    // `signalFlags` from a read naming it.
    let signals = read_signals(reader, m, w);
    for t in &mut trades {
        t.signal_flags = signals[&(t.hour, t.line, t.op)];
    }
    (trades, creates, skipped)
}

/// `signalFlags` of every trade of `mint` in the window, by `(hour, line,
/// op)`, from a read with `columns: ["line", "op", "signalFlags"]`.
pub fn read_signals(
    reader: &dyn HistoryReader,
    m: &str,
    w: Window,
) -> HashMap<(i64, u32, u16), u8> {
    use funrun_proto::columns::column;
    let mut out = HashMap::new();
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
            with_market: false,
            with_events: false,
            with_order: false,
            with_tx: false,
            columns: Some(column::LINE | column::OP | column::SIGNAL_FLAGS),
            market_columns_listed: false,
        };
        let Some(b) = reader.read_hour(&r).unwrap() else {
            break;
        };
        after = Some(b.hour);
        assert_eq!(b.signal_flags.len(), b.len);
        for i in 0..b.len {
            out.insert((b.hour, b.line[i], b.op[i]), b.signal_flags[i]);
        }
    }
    out
}

fn read_raw(
    reader: &dyn HistoryReader,
    m: &str,
    w: Window,
    events: bool,
    order: bool,
) -> (Vec<T>, Creates, u64) {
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
            // Trades: a plain read with its market and order columns (the
            // order of `withOrder` is each token's sequence).
            with_market: true,
            with_events: events,
            with_order: order,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        let Some(b) = reader.read_hour(&r).unwrap() else {
            break;
        };
        after = Some(b.hour);
        skipped += b.skipped as u64;
        // An empty batch (an hour with a gap) has no market columns.
        let mk = b.market.as_ref();
        assert!(mk.is_some() || !events || b.len == 0);
        for i in 0..b.len {
            if b.side[i] == 2 {
                let mk = mk.unwrap();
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
            if events {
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
                slot: b.slot[i] as u64,
                tx: b.order.as_ref().map_or(u32::MAX, |o| o.tx_index[i]),
                event: b.order.as_ref().map_or(u16::MAX, |o| o.event_index[i]),
                order_flags: b.order.as_ref().map_or(32, |o| o.flags[i]),
                market_flags: b.market.as_ref().unwrap().flags[i] & pc::MARKET_FLAG_BITS as u16,
                signal_flags: 0,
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
pub enum V {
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
        Field::MarketFlags => FV::Int(t.market_flags as u64),
        Field::OrderFlags => FV::Int(t.order_flags as u64),
        Field::SignalFlags => FV::Int(t.signal_flags as u64),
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
        Filter::Bits(fl, op, mask) => {
            let Some(FV::Int(v)) = field(t, tok, *fl) else {
                return false;
            };
            let v = v & mask;
            match op {
                pc::Bits::All => v == *mask,
                pc::Bits::Any => v != 0,
                pc::Bits::None => v == 0,
            }
        }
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
pub enum KV {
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
            ts.sort_by_key(|(t, _)| t.seq());
            let v = measure(ms, &ts);
            (k, v)
        })
        .collect()
}

/// The plan, computed over token reads.
pub fn reference(
    reader: &(dyn HistoryReader + Sync),
    plan: &Plan,
    all: &[String],
    threads: usize,
) -> Result<(Vec<Row>, u64)> {
    let tokens: Vec<String> = plan.tokens.clone().unwrap_or_else(|| all.to_vec());
    let cw = plan.creation_window();
    let mut data: HashMap<String, TokData> = HashMap::new();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let parts: Vec<Vec<(String, TokData)>> = std::thread::scope(|s| {
        let hs: Vec<_> = (0..threads.max(1))
            .map(|_| {
                s.spawn(|| {
                    let mut out = Vec::new();
                    loop {
                        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(m) = tokens.get(i) else { break };
                        // Trades read over whole hour files (an hour around
                        // the range): `market.flags`' chain bits are those
                        // of the token's whole hour; the range is applied
                        // when measuring. Rejected operations: the range's.
                        let wide = Window {
                            since: (plan.range.since - 3_600_000).max(0),
                            until: plan.range.until + 3_600_000,
                        };
                        let (trades, _, _) = read_once(reader, m, wide, false);
                        let (_, _, skipped) = read_once(reader, m, plan.range, false);
                        let creates = if plan.needs_creations() {
                            read_once(reader, m, cw, true).1
                        } else {
                            Vec::new()
                        };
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
                        out.push((m.clone(), (trades, tok, skipped)));
                    }
                    out
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for p in parts {
        data.extend(p);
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
    let mut rows = match &plan.anchors {
        Some(a) => anchored(plan, a, &data),
        None => groups(
            plan,
            &plan.group_by,
            &plan.measures,
            plan.filter.as_ref(),
            &data,
        ),
    };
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
        let mut parts: BTreeMap<Vec<KV>, Vec<Row>> = BTreeMap::new();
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

/// A plan with anchors, written from its definition (`docs/FUNCTIONS.md`):
/// per token, its kept trades in sequence (`withOrder`), sequence time the
/// running largest `timeMs`; an anchor at the first candidate of each key.
fn anchored(
    plan: &Plan,
    a: &pc::Anchors,
    data: &HashMap<String, (Vec<T>, Tok, u64)>,
) -> Vec<(Vec<KV>, Vec<V>)> {
    let mut out = Vec::new();
    let pass =
        |f: &Option<Filter>, t: &T, tok: &Tok| f.as_ref().is_none_or(|f| trade_filter(f, t, tok));
    for (trades, tok, _) in data.values() {
        let mut s: Vec<&T> = trades
            .iter()
            .filter(|t| plan.range.contains(t.time))
            .filter(|t| match &plan.quote {
                Quote::Mint(q) => &t.quote == q,
                _ => true,
            })
            .filter(|t| pass(&plan.filter, t, tok))
            .collect();
        s.sort_by_key(|t| t.seq());
        let mut eff = Vec::with_capacity(s.len());
        let mut m = i64::MIN;
        for t in &s {
            m = m.max(t.time);
            eff.push(m);
        }
        let mut seen = HashSet::new();
        for (ai, at) in s.iter().enumerate() {
            if !pass(&a.filter, at, tok) {
                continue;
            }
            let Some(k) = a
                .keys
                .iter()
                .map(|g| key(at, tok, *g))
                .collect::<Option<Vec<KV>>>()
            else {
                continue;
            };
            if !seen.insert(k.clone()) {
                continue;
            }
            let t0 = eff[ai];
            let value = |t: &T, f: Field| -> V {
                match field(t, tok, f) {
                    Some(FV::Int(i)) => V::Int(Some(i as u128)),
                    Some(FV::F(x)) => V::F(x),
                    _ => {
                        if f.integer() {
                            V::Int(None)
                        } else {
                            V::F(f64::NAN)
                        }
                    }
                }
            };
            let mut vals: Vec<V> = plan
                .measures
                .iter()
                .map(|ms| {
                    let ok = |j: usize| {
                        ms.filter
                            .as_ref()
                            .is_none_or(|f| trade_filter(f, s[j], tok))
                    };
                    match (ms.agg, ms.window) {
                        (Agg::Anchor(f), _) => value(at, f),
                        (
                            Agg::AsOf {
                                field: f,
                                offset_ms,
                                after,
                                within_ms,
                            },
                            _,
                        ) => {
                            let p = t0 + offset_ms;
                            let none = if f.integer() {
                                V::Int(None)
                            } else {
                                V::F(f64::NAN)
                            };
                            let found = if after {
                                // The first in sequence at or after p (before the
                                // anchor only for a negative offset).
                                (0..s.len())
                                    .filter(|&j| j >= ai || offset_ms < 0)
                                    .find(|&j| eff[j] >= p && eff[j] < p + within_ms && ok(j))
                            } else {
                                (0..s.len())
                                    .filter(|&j| if offset_ms >= 0 { j >= ai } else { j < ai })
                                    .filter(|&j| eff[j] <= p && eff[j] >= p - within_ms && ok(j))
                                    .next_back()
                            };
                            found.map_or(none, |j| value(s[j], f))
                        }
                        (_, Some((from, to))) => {
                            let ts: Vec<(&T, &Tok)> = (0..s.len())
                                .filter(|&j| {
                                    (j >= ai || from < 0)
                                        && eff[j] >= t0 + from
                                        && eff[j] < t0 + to
                                        && ok(j)
                                })
                                .map(|j| (s[j], tok))
                                .collect();
                            let one = pc::Measure {
                                name: ms.name.clone(),
                                agg: ms.agg,
                                filter: None,
                                window: None,
                            };
                            measure(std::slice::from_ref(&one), &ts)[0]
                        }
                        _ => V::F(f64::NAN),
                    }
                })
                .collect();
            for (i, ms) in plan.measures.iter().enumerate() {
                if let Agg::Ratio(x, y) = ms.agg {
                    vals[i] = V::F(vals[x].f() / vals[y].f());
                }
            }
            out.push((k, vals));
        }
    }
    out
}
