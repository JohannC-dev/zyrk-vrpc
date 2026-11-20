//! The reference of token snapshots: each token read as a function would
//! (`read_hour`, `withEvents` for its creation, `withOrder` for its
//! sequence), its rows recomputed from scratch for every prefix, written
//! apart from the builder. Used by `tests/token_snap.rs` and
//! `examples/token_snap_bench.rs` (real hours).
#![allow(dead_code)]
use funrun_proto::columns::{HistoryReader, ReadRequest, Scope, SideFilter, market_flags as mf};
use history_columns::token_snap::{Dumped, F, NF};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Debug)]
pub struct T {
    pub hour: i64,
    pub key: (i64, u64, u32, u16, u32, u16),
    pub time: i64,
    pub side: u8,
    pub protocol: u8,
    pub quote: String,
    pub quote_raw: u64,
    pub token_raw: u64,
    pub quote_amount: f64,
    pub token_amount: f64,
    pub quote_decimals: u8,
    pub token_decimals: u8,
    pub trader: Option<String>,
}

/// The window every token is read over (at most 31 days).
pub static WINDOW: std::sync::Mutex<(i64, i64)> = std::sync::Mutex::new((0, 0));

fn req(m: &str, after: Option<i64>, events: bool) -> ReadRequest {
    let (since, until) = *WINDOW.lock().unwrap();
    ReadRequest {
        scope: Scope::Token(m.into()),
        since_ms: since,
        until_ms: until,
        side: SideFilter::Any,
        with_signatures: false,
        allow_partial: true,
        after_hour: after,
        with_market: events,
        with_events: events,
        with_order: !events,
        with_tx: false,
        columns: None,
        market_columns_listed: false,
    }
}

/// A token as its reads give it: first creation `(hour, time, creator)`,
/// trades in sequence order, rejected operations per file hour.
#[allow(clippy::type_complexity)]
pub fn read(
    r: &dyn HistoryReader,
    m: &str,
) -> (
    Option<(i64, i64, Option<String>)>,
    Vec<T>,
    BTreeMap<i64, u64>,
) {
    let mut create: Option<(i64, u32, i64, Option<String>)> = None;
    let mut after = None;
    while let Some(b) = r.read_hour(&req(m, after, true)).unwrap() {
        after = Some(b.hour);
        let Some(mk) = b.market.as_ref() else {
            continue;
        };
        for i in 0..b.len {
            if b.side[i] == 2 && mk.event[i] == mf::EVENT_CREATE {
                let c = (
                    b.hour,
                    b.line[i],
                    b.time_ms[i] as i64,
                    (mk.signer[i] >= 0).then(|| b.addresses[mk.signer[i] as usize].clone()),
                );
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
                key: (
                    b.hour,
                    b.slot[i] as u64,
                    o.tx_index[i],
                    o.event_index[i],
                    b.line[i],
                    b.op[i],
                ),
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

pub fn opt_age(t: Option<i64>, c: i64) -> u64 {
    t.map_or(0, |t| {
        let d = t - c;
        (((d << 1) ^ (d >> 63)) as u64) + 1
    })
}

/// The row of the state after `p` (trades with their sequence times).
#[allow(clippy::too_many_arguments)]
pub fn state(
    p: &[(T, i64)],
    quote: &str,
    created: i64,
    creator: Option<&str>,
    kind: (u64, u64),
    skipped: u64,
    missing: bool,
) -> [u64; NF] {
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
            if t.side == 0 {
                buyers.insert(w.clone());
            } else {
                sellers.insert(w.clone());
            }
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
    r[F::BUY_QUOTE] = in_q
        .iter()
        .filter(|x| x.0.side == 0)
        .map(|x| x.0.quote_raw)
        .sum();
    r[F::SELL_QUOTE] = in_q
        .iter()
        .filter(|x| x.0.side == 1)
        .map(|x| x.0.quote_raw)
        .sum();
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
    let by_creator: Vec<&(T, i64)> = p
        .iter()
        .filter(|x| creator.is_some() && x.0.trader.as_deref() == creator)
        .collect();
    r[F::CREATOR_BOUGHT] = by_creator
        .iter()
        .filter(|x| x.0.side == 0)
        .map(|x| x.0.token_raw)
        .sum();
    r[F::CREATOR_SOLD] = by_creator
        .iter()
        .filter(|x| x.0.side == 1)
        .map(|x| x.0.token_raw)
        .sum();
    r[F::CREATOR_FIRST_SELL] = opt_age(
        by_creator.iter().find(|x| x.0.side == 1).map(|x| x.1),
        created,
    );
    let first_amm = p.iter().position(|x| x.0.protocol == 1);
    r[F::MIGRATED] = opt_age(first_amm.map(|i| p[i].1), created);
    r[F::CURVE_END] = opt_age(
        first_amm
            .and_then(|i| p[..i].iter().rev().find(|x| x.0.protocol == 0))
            .map(|x| x.1),
        created,
    );
    r[F::OTHER_QUOTE] = (p.len() - in_q.len()) as u64;
    r[F::SKIPPED] = skipped;
    r[F::FLAGS] = missing as u64;
    r
}

/// The snapshot ages in ms, written from their definition (1, 2, 5, 10,
/// 30 min, 1 h, 1 h 30, 2 h, then every 30 min), not from the
/// implementation's: as many as 70 days hold.
pub fn ages() -> Vec<i64> {
    const MIN: i64 = 60_000;
    let mut v: Vec<i64> = [1, 2, 5, 10, 30, 60, 90].iter().map(|m| m * MIN).collect();
    let mut a = 120 * MIN;
    while a <= 70 * 24 * 60 * MIN {
        v.push(a);
        a += 30 * MIN;
    }
    v
}

/// Index of the last age at most `ms` old.
fn last_age(ages: &[i64], ms: i64) -> Option<u32> {
    let n = ages.partition_point(|&a| a <= ms);
    (n > 0).then(|| n as u32 - 1)
}

/// The rows each token should have, by `(hour, mint)`, in order.
pub fn expected(
    reader: &dyn HistoryReader,
    mints: &[String],
    bad: &BTreeSet<i64>,
) -> BTreeMap<(i64, String), Dumped> {
    let mut out = BTreeMap::new();
    let ages = ages();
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
            if let Some(last) = last_age(&ages, e - created)
                && last >= next_age
            {
                let row = state(
                    &seqd[..j],
                    &quote,
                    created,
                    creator.as_deref(),
                    (next_age as u64 + 1, (last - next_age) as u64),
                    skip_to(t.hour),
                    miss(t.hour),
                );
                push(t.hour, row);
                next_age = last + 1;
            }
            if seqd.get(j + 1).is_none_or(|x| x.0.hour != t.hour) {
                let row = state(
                    &seqd[..=j],
                    &quote,
                    created,
                    creator.as_deref(),
                    (0, 0),
                    skip_to(t.hour),
                    miss(t.hour),
                );
                push(t.hour, row);
            }
        }
        assert!((next_age as usize) < ages.len());
    }
    out
}
