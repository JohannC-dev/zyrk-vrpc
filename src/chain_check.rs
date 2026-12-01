//! Reserve-chain check of provider rows (`market.flags` `chainBreak`,
//! `quoteChainBreak`): each row's pool reserves against the previous row of
//! the same pool plus this row's trades. Shared by the column reads
//! (`history-columns`, `batch` and `slim`) and the automatic repair of
//! missing trades (`history2 chain-repair`), which reads the breaks.
use funrun_proto::columns::market_flags as mf;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, BuildHasherDefault};

/// The state of a pool after its last provider row, for the next row's
/// checks ([`chain`]).
struct Prev {
    line: u64,
    /// Provider token reserve after the row.
    token: u64,
    /// The token fee the provider's reserve leaves out: that of the row's
    /// last trade (inverted pools, `[0]` otherwise; [`token_fees`]). `None`
    /// when unknown.
    token_fee: Option<Vec<i128>>,
    /// The quote side, `None` when it cannot be checked against.
    quote: Option<QuotePrev>,
}

/// [`Prev`]'s quote side ([`quote_side`]).
struct QuotePrev {
    protocol: u8,
    /// Quote reserve after the row: PumpSwap's `quoteInPool` plus its
    /// signed `virtualQuoteInPool` (the value before the row's trade, so
    /// that this is the effective reserve before the next row), pump.fun's
    /// `quoteInPool`.
    after: i128,
    /// The row gave a virtual quote reserve (PumpSwap).
    virtual_given: bool,
    /// What the row may have moved the pool's quote reserve by
    /// ([`quote_flows`]): one per reading of its trades' amounts.
    flows: Vec<Flow>,
    /// What the row's fees may move the quote reserve by, the most of its
    /// readings (PumpSwap; `None` when a trade of the row has no fee rate).
    fees: Option<i128>,
    /// Trades of the row (each may be off by a rounding of its fees).
    trades: i128,
    reserve: u64,
}

/// One reading of a row's quote flow into the pool, with what its trades'
/// fees may move the reserve by, and those of its trades but the last: a
/// multi-operation row's virtual reserve may be the one before its last
/// trade.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Flow {
    flow: i128,
    fees: Option<i128>,
    fees_but_last: Option<i128>,
}

/// Row interface of [`compute_chain`] (the column reads' entries, the
/// repair's rows).
pub trait ChainEntry {
    fn line(&self) -> u64;
    /// Provider timestamp (ms).
    fn time_ms(&self) -> i64;
    fn pool(&self) -> u32;
    fn side(&self) -> u8;
    fn protocol(&self) -> u8;
    fn token_raw(&self) -> u64;
    fn quote_raw(&self) -> u64;
    fn event(&self) -> u8;
    fn reserves(&self) -> Option<(u64, u64)>;
    fn virtual_quote_signed(&self) -> Option<i64>;
    fn pool_fee_bps(&self) -> f64;
    fn route_fee_bps(&self) -> f64;
    fn inverted(&self) -> bool;
    fn has_market(&self) -> bool;
    fn add_flags(&mut self, bits: u16);
    /// The token check of the entry's row, when there was one (every
    /// entry of the row gets it). Nothing by default.
    fn chain_link(&mut self, _link: ChainLink) {}
}

/// What the token check of a row found ([`ChainEntry::chain_link`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainLink {
    /// `line()` of the previous row of the pool.
    pub prev_line: u64,
    /// Raw tokens the row's reserve is off by: its reserve less the previous
    /// row's, less the row's own moves, less the nearest fee reading (0 or
    /// within rounding when the chain holds, `CHAIN_BREAK` otherwise).
    pub residual: i128,
    /// The row's own token move into the pool (sells and deposits less buys
    /// and withdrawals).
    pub delta: i128,
}

/// Sets [`mf::CHAIN_BREAK`] / [`mf::CHAIN_UNCHECKED`] and
/// [`mf::QUOTE_CHAIN_BREAK`] / [`mf::QUOTE_CHAIN_UNCHECKED`]. Only a token
/// read with every side sees every row of its pools.
///
/// Token side: with reserves after each provider row, the token reserve of a
/// row is the previous row's of the same pool, minus the tokens it bought,
/// plus those it sold (and liquidity added or removed). On inverted PumpSwap
/// pools the provider's reserve leaves out the token fee of the row's last
/// trade only (`research/pumpswap-chain`, hour 2026-11-07 12h against the
/// chain): the previous row's last fee and the fees of every trade of this
/// row but its last are added.
///
/// Amounts are real ones (`crate::serve::amounts`, older rows
/// converted): the tokens of an inverted pool's buy are read back to the
/// amount before the token fee ([`chain_token`]).
///
/// Quote side ([`quote_side`]): PumpSwap's `quoteInPool` ignores the fees
/// and its `virtualQuoteInPool` is the value before the trade, so the
/// reserve that follows is the effective one before each row; pump.fun's
/// `quoteInPool` follows exactly.
pub fn compute_chain<E: ChainEntry>(entries: &mut [E], checkable: bool) {
    // Empty without `observe`: the hasher is never used.
    let _: HashMap<u32, PoolEnd, BuildHasherDefault<DefaultHasher>> =
        compute_chain_observed(entries, checkable, None);
}

/// What the token-side check of one provider row found (coverage checks,
/// `history-columns`' `checks`): entries `start..end`, of pool `pool`.
#[derive(Clone, Debug)]
pub struct RowLink {
    pub start: usize,
    pub end: usize,
    pub pool: u32,
    pub link: Link,
}

/// [`RowLink`]'s outcome.
#[derive(Clone, Debug, PartialEq)]
pub enum Link {
    /// The reserve follows from the previous row of the pool.
    Ok,
    /// It does not: `residual` is what is missing (raw tokens, after the
    /// closest fee reading), within `tol` of it is a fit; `flip` when the
    /// reserve moved by −delta instead of +delta (a direction slip of the
    /// provider, nothing missing).
    Break {
        residual: i128,
        tol: i128,
        flip: bool,
    },
    /// No earlier row of the pool in the batch: `Some` when the row could
    /// be checked against the pool's state before the batch ([`judge`]).
    First(Option<Open>),
    /// A previous row exists but the link cannot be judged (no reserves,
    /// unknown fee rate, a multi-operation row of an inverted pool).
    Unchecked,
    /// Out of the check: a protocol without reserve-chain equation
    /// (`other_protocol`), or fee distributions only.
    Skipped { other_protocol: bool },
}

/// A pool's first row of a batch, as needed to check it against the
/// pool's state before the batch: token reserve after it, the reserve it
/// implies before it (`after − delta`), its token delta, and the token fee
/// sums of its trades but the last ([`fee_sums`]: value, nonzero terms).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Open {
    pub after: u64,
    pub base: i128,
    pub delta: i128,
    pub sums: Vec<(i128, i128)>,
}

/// The state of a pool after its last row of a batch (`None` fee: unknown).
pub type PoolEnd = (u64, Option<Vec<i128>>);

/// Judges the link from a reserve `prev` (with the token fees `prev_fee`
/// its row may leave out) to `row`: [`Link::Ok`], [`Link::Break`], or
/// [`Link::Unchecked`] when a fee is unknown or too many sums.
pub fn judge(prev: u64, prev_fee: Option<&Vec<i128>>, row: &Open) -> Link {
    let Some(prev_fee) = prev_fee else {
        return Link::Unchecked;
    };
    let mut sums = Vec::with_capacity(row.sums.len() * prev_fee.len());
    for &(s, n) in &row.sums {
        for &v in prev_fee {
            sums.push((s + v, n + i128::from(v != 0)));
        }
    }
    let need = row.base - prev as i128;
    let slack = float_slack(prev) + float_slack(row.after);
    classify(need, row.delta, &sums, slack)
}

/// [`Link::Ok`] when one fee sum explains `need`, else the break with its
/// residual and whether a sign flip explains it.
fn classify(need: i128, delta: i128, sums: &[(i128, i128)], slack: i128) -> Link {
    if sums.is_empty() {
        return Link::Unchecked;
    }
    if sums
        .iter()
        .any(|&(sum, n)| (need - sum).abs() <= 2 * n + slack)
    {
        return Link::Ok;
    }
    let &(sum, n) = sums
        .iter()
        .min_by_key(|&&(sum, _)| (need - sum).abs())
        .expect("sums");
    let flip = delta != 0
        && sums
            .iter()
            .any(|&(sum, n)| (need + 2 * delta - sum).abs() <= 2 * n + slack);
    Link::Break {
        residual: need - sum,
        tol: 2 * n + slack,
        flip,
    }
}

/// [`compute_chain`], each provider row's token-side outcome given to
/// `observe` when set (same flags and [`ChainEntry::chain_link`] calls
/// either way), and the state of each pool after its last row (empty
/// without `observe`: plain reads pay for neither it nor the pools' first
/// rows). `S`: the hasher of the returned map and of the pools seen.
pub fn compute_chain_observed<E: ChainEntry, S: BuildHasher + Default>(
    entries: &mut [E],
    checkable: bool,
    mut observe: Option<&mut dyn FnMut(RowLink)>,
) -> HashMap<u32, PoolEnd, S> {
    let mut last: HashMap<u32, Prev> = HashMap::new();
    // The pools seen in the batch, for [`Link::First`]: observed only (a
    // first row's flags are those of an unjudged one).
    let mut seen: Option<HashSet<u32, S>> = observe.is_some().then(Default::default);
    let mut i = 0;
    while i < entries.len() {
        // One provider row: consecutive entries of one line.
        let mut j = i + 1;
        while j < entries.len() && entries[j].line() == entries[i].line() {
            j += 1;
        }
        let pool = entries[i].pool();
        // A fee distribution leaves the pool's reserves as they were: the
        // next trade is checked against the trade before it. Protocols outside
        // pump.fun / PumpSwap (e.g. Meteora) have no verified reserve-chain
        // equation yet, so they stay unchecked.
        if entries[i].protocol() > 1
            || entries[i..j]
                .iter()
                .all(|e| e.has_market() && e.event() >= mf::EVENT_FEE_HOLDERS)
        {
            for e in &mut entries[i..j] {
                e.add_flags(mf::CHAIN_UNCHECKED | mf::QUOTE_CHAIN_UNCHECKED);
            }
            if let Some(o) = observe.as_mut() {
                o(RowLink {
                    start: i,
                    end: j,
                    pool,
                    link: Link::Skipped {
                        other_protocol: entries[i].protocol() > 1,
                    },
                });
            }
            i = j;
            continue;
        }
        let row = &entries[i..j];
        let unknown_multi = new_inverted_multi(row);
        let after = row[0].reserves();
        // `None`: an inverted pool's buy without fee rate, whose tokens out
        // of the pool are unknown.
        let delta: Option<i128> = row
            .iter()
            .map(|e| {
                let event = e.event();
                Some(match (e.side(), event) {
                    (0, _) | (_, mf::EVENT_REMOVE) => -(chain_token(e)? as i128),
                    (1, _) | (_, mf::EVENT_ADD) => chain_token(e)? as i128,
                    _ => 0,
                })
            })
            .sum();
        let fees: Vec<Option<Vec<i128>>> = row.iter().map(token_fees).collect();
        let prev = last.get(&pool);
        let mut link = None;
        // The pool's first row of the batch (a row without reserves before
        // this one leaves no `prev` either).
        let first = seen.as_mut().is_some_and(|s| s.insert(pool));
        let outcome = match (checkable, prev, after, delta) {
            (true, Some(_), Some(_), _) if unknown_multi => Link::Unchecked,
            (true, Some(p), Some((t, _)), Some(delta)) => {
                // The previous row's last fee, then this row's but its last.
                let terms = std::iter::once(p.token_fee.as_ref())
                    .chain(fees[..fees.len() - 1].iter().map(Option::as_ref));
                match fee_sums(terms) {
                    Some(sums) => {
                        let need = t as i128 - p.token as i128 - delta;
                        link = sums
                            .iter()
                            .map(|&(sum, _)| need - sum)
                            .min_by_key(|r| r.abs())
                            .map(|residual| ChainLink {
                                prev_line: p.line,
                                residual,
                                delta,
                            });
                        // Fee amounts are rounded per fee account: ±2 raw
                        // units per fee.
                        classify(need, delta, &sums, float_slack(p.token) + float_slack(t))
                    }
                    None => Link::Unchecked,
                }
            }
            (true, None, Some((t, _)), Some(delta)) if first && !unknown_multi => Link::First(
                fee_sums(fees[..fees.len() - 1].iter().map(Option::as_ref)).map(|sums| Open {
                    after: t,
                    base: t as i128 - delta,
                    delta,
                    sums,
                }),
            ),
            (true, None, ..) if first => Link::First(None),
            _ => Link::Unchecked,
        };
        let flag = match outcome {
            Link::Ok => 0,
            Link::Break { .. } => mf::CHAIN_BREAK,
            _ => mf::CHAIN_UNCHECKED,
        };
        if let Some(o) = observe.as_mut() {
            o(RowLink {
                start: i,
                end: j,
                pool,
                link: outcome,
            });
        }
        let quote = quote_side(row);
        let quote_flag = if flag == mf::CHAIN_UNCHECKED && !(checkable && unknown_multi) {
            mf::QUOTE_CHAIN_UNCHECKED
        } else {
            match (prev.and_then(|p| p.quote.as_ref()), &quote) {
                (Some(p), Some(q)) => quote_check(p, q),
                _ => mf::QUOTE_CHAIN_UNCHECKED,
            }
        };
        let line = entries[i].line();
        for e in &mut entries[i..j] {
            e.add_flags(flag | quote_flag);
            if let Some(l) = link {
                e.chain_link(l);
            }
        }
        match after {
            Some((t, _)) => {
                last.insert(
                    pool,
                    Prev {
                        line,
                        token: t,
                        // After a row whose reserve is not understood, the
                        // next one cannot be judged either.
                        token_fee: if unknown_multi {
                            None
                        } else {
                            fees.last().cloned().flatten()
                        },
                        quote,
                    },
                );
            }
            None => {
                last.remove(&pool);
            }
        }
        i = j;
    }
    // A pool whose last row had no reserves has no end state (`last`
    // lost it): absent here.
    if observe.is_none() {
        return HashMap::default();
    }
    last.into_iter()
        .map(|(pool, p)| (pool, (p.token, p.token_fee)))
        .collect()
}

/// A multi-operation row of an inverted PumpSwap pool sent under the
/// real-amount rule: its token reserve follows no fee reading of
/// [`inverted_fee_adjustment`] (measured on 2026-11-21 14:45–15:00, buy
/// then sell rows: about 5 bps of the buy below the old reading, not exactly
/// any fee), so it is not judged (`CHAIN_UNCHECKED`), nor the pool's next
/// row; its quote side still is. Older rows of this kind chain as before.
fn new_inverted_multi<E: ChainEntry>(row: &[E]) -> bool {
    row.len() > 1
        && row.iter().any(|e| e.inverted())
        && !crate::serve::amounts::legacy(row[0].time_ms())
}

/// The quote side of a provider row with reserves, `None` without them or
/// on a protocol without quote check.
///
/// Amounts are real ones (`amounts`: what the trader paid or received, fees
/// included), but the pool's reserve moves by the amount before fees: each
/// trade is read both ways ([`quote_flows`]).
fn quote_side<E: ChainEntry>(row: &[E]) -> Option<QuotePrev> {
    if !row[0].has_market() {
        return None;
    }
    let (_, q) = row[0].reserves()?;
    let protocol = row[0].protocol();
    if protocol > 1 {
        return None;
    }
    let inverted = row.iter().any(|e| e.inverted());
    let flows = quote_flows(row, protocol, inverted);
    let fees = match flows.iter().map(|f| f.fees).collect::<Option<Vec<_>>>() {
        Some(v) => v.into_iter().max(),
        None => None,
    };
    let vqs = (protocol == 1)
        .then(|| row[0].virtual_quote_signed())
        .flatten();
    Some(QuotePrev {
        protocol,
        after: i128::from(q) + i128::from(vqs.unwrap_or(0)),
        virtual_given: vqs.is_some(),
        flows,
        fees,
        trades: row.iter().filter(|e| e.side() <= 1).count() as i128,
        reserve: q,
    })
}

/// Most readings of a row's flow tried: more and the row is not checked.
const MAX_FLOWS: usize = 256;

/// The readings of a row's quote flow ([`Flow`]), each trade read as:
/// - pump.fun: the amount before the fee of the pool's rate, before the
///   protocol fee alone (some trades pay no creator fee), or the amount
///   itself (fee-free trades: the mayhem agent);
/// - PumpSwap: the amount itself or the one before the pool's fee (a sell
///   moves the pool by the amount before fees; a buy by the amount before
///   fees (`buy`) or the real spend (`buy_exact_quote_in`), as the provider
///   reported both since the start), fees bounded at the highest of the
///   pool and route rates;
/// - an inverted PumpSwap pool: the amount itself, no fee (fees are taken
///   in tokens there, so that a small missing SOL flow still shows).
///
/// Empty when there are more than [`MAX_FLOWS`] readings.
fn quote_flows<E: ChainEntry>(row: &[E], protocol: u8, inverted: bool) -> Vec<Flow> {
    use crate::serve::amounts::{CURVE_CREATOR_BPS, before_fees, curve_fee, pool_fee};
    let last_trade = row.iter().rposition(|e| e.side() <= 1);
    let mut out = vec![Flow {
        flow: 0,
        fees: Some(0),
        fees_but_last: Some(0),
    }];
    for (k, e) in row.iter().enumerate() {
        let real = e.quote_raw();
        let sign = match (e.side(), e.event()) {
            (0, _) | (_, mf::EVENT_ADD) => 1i128,
            (1, _) | (_, mf::EVENT_REMOVE) => -1,
            _ => continue,
        };
        // (amount moving the pool, its fee bound)
        let mut reads: Vec<(u64, Option<i128>)> = Vec::new();
        if e.side() > 1 {
            reads.push((real, Some(0)));
        } else if protocol == 0 {
            let buy = e.side() == 0;
            reads.push((real, Some(0)));
            if let Some(bps) = whole_bps(e.pool_fee_bps()) {
                let mut add = |bps: u32| {
                    for a in before_fees(real, bps, buy, curve_fee) {
                        reads.push((a, Some(0)));
                    }
                };
                add(bps);
                if bps > CURVE_CREATOR_BPS {
                    add(bps - CURVE_CREATOR_BPS);
                }
            }
        } else {
            let (pf, rf) = (e.pool_fee_bps(), e.route_fee_bps());
            let most = match (whole_bps(pf), whole_bps(rf)) {
                (Some(p), Some(r)) => Some(p.max(r)),
                (p, r) => p.or(r),
            };
            let bound = |a: u64| -> Option<i128> {
                if inverted {
                    return Some(0);
                }
                // A rate beyond any real one (a garbled row) gives no fee
                // bound rather than an overflow.
                let bps = most?;
                Some(i128::from(pool_fee(a, bps)))
            };
            reads.push((real, bound(real)));
            if !inverted && let Some(bps) = whole_bps(pf).or(most) {
                for a in before_fees(real, bps, e.side() == 0, pool_fee) {
                    reads.push((a, bound(a)));
                }
            }
        }
        reads.sort_unstable();
        reads.dedup();
        let trade = e.side() <= 1;
        let but_last = Some(k) != last_trade;
        let mut next = Vec::with_capacity(out.len() * reads.len());
        for f in &out {
            for &(a, fee) in &reads {
                let fee = if trade { fee } else { Some(0) };
                next.push(Flow {
                    flow: f.flow + sign * i128::from(a),
                    fees: f.fees.zip(fee).map(|(x, y)| x + y),
                    fees_but_last: if but_last {
                        f.fees_but_last.zip(fee).map(|(x, y)| x + y)
                    } else {
                        f.fees_but_last
                    },
                });
            }
        }
        next.sort_unstable();
        next.dedup();
        if next.len() > MAX_FLOWS {
            return Vec::new();
        }
        out = next;
    }
    out
}

/// A fee rate in bps as a whole number (`None` when unknown or not a rate).
fn whole_bps(bps: f64) -> Option<u32> {
    (bps.is_finite() && (0.0..10_000.0).contains(&bps)).then(|| bps.round() as u32)
}

/// [`mf::QUOTE_CHAIN_BREAK`], [`mf::QUOTE_CHAIN_UNCHECKED`] or 0 for a row
/// (`q`) after the previous row of its pool (`p`).
fn quote_check(p: &QuotePrev, q: &QuotePrev) -> u16 {
    if q.flows.is_empty() {
        return mf::QUOTE_CHAIN_UNCHECKED;
    }
    let slack = float_slack(p.reserve) + float_slack(q.reserve);
    let ok = match (p.protocol, q.protocol) {
        // The curve's real quote reserve moves by the row's quote flow
        // (each trade's fees rounded once or twice: 2 raw units each).
        (0, 0) => q
            .flows
            .iter()
            .any(|f| (q.after - p.after - f.flow).abs() <= slack + 2 * q.trades),
        // The effective reserve before this row (its reserve after, less its
        // flow) is the one after the previous row, less what that row's fees
        // took out of the pool (or parked against the virtual reserve).
        (1, 1) => {
            let Some(fees) = p.fees else {
                return mf::QUOTE_CHAIN_UNCHECKED;
            };
            if p.virtual_given != q.virtual_given {
                return mf::QUOTE_CHAIN_UNCHECKED;
            }
            let mut known = false;
            let ok = q.flows.iter().any(|f| {
                let Some(own) = f.fees_but_last else {
                    return false;
                };
                known = true;
                (q.after - f.flow - p.after).abs() <= fees + own + 2 + slack
            });
            if !known {
                return mf::QUOTE_CHAIN_UNCHECKED;
            }
            ok
        }
        _ => return mf::QUOTE_CHAIN_UNCHECKED,
    };
    if ok { 0 } else { mf::QUOTE_CHAIN_BREAK }
}

/// Raw units a reserve the provider wrote as a 64-bit float may be off by
/// (half its spacing): 0 below 2^53.
fn float_slack(v: u64) -> i128 {
    let bits = 64 - v.leading_zeros();
    if bits <= 53 { 0 } else { 1i128 << (bits - 54) }
}

/// The token fees one entry may leave out of the provider's token reserve:
/// `[0]` but for a trade of an inverted pool ([`inverted_fee_adjustment`]),
/// `None` when its fee is unknown.
fn token_fees<E: ChainEntry>(e: &E) -> Option<Vec<i128>> {
    if e.has_market() && e.inverted() && e.event() == mf::EVENT_NONE {
        inverted_fee_adjustment(e.side(), chain_token(e)?, e.pool_fee_bps())
    } else {
        Some(vec![0])
    }
}

/// The tokens a trade moved out of or into the pool's reserve: its amount,
/// but for a buy of an inverted PumpSwap pool, whose real amount (what the
/// trader got, `amounts`) is net of the token fee: the amount before it
/// (`None` without fee rate).
fn chain_token<E: ChainEntry>(e: &E) -> Option<u64> {
    use crate::serve::amounts::{before_fees, inverted_token_fee};
    if e.side() == 0 && e.has_market() && e.inverted() && e.event() == mf::EVENT_NONE {
        let bps = whole_bps(e.pool_fee_bps())?;
        return Some(before_fees(e.token_raw(), bps, false, inverted_token_fee)[0]);
    }
    Some(e.token_raw())
}

/// Every sum of one value of each term, with its count of nonzero values;
/// `None` when a term is unknown or there are too many sums to try.
fn fee_sums<'a>(terms: impl Iterator<Item = Option<&'a Vec<i128>>>) -> Option<Vec<(i128, i128)>> {
    let mut sums = vec![(0i128, 0i128)];
    for t in terms {
        let t = t?;
        if t.len() == 1 && t[0] == 0 {
            continue;
        }
        let mut next = Vec::with_capacity(sums.len() * t.len());
        for &(s, n) in &sums {
            for &v in t {
                next.push((s + v, n + i128::from(v != 0)));
            }
        }
        next.sort_unstable();
        next.dedup();
        if next.len() > 256 {
            return None;
        }
        sums = next;
    }
    Some(sums)
}

/// Tokens the provider's reserve of an inverted PumpSwap pool misses after
/// one trade (audits/custom-pools, research/pumpswap-chain), each value the
/// trade may give, as the provider tells neither the instruction nor where
/// the protocol fee went:
/// - a buy of `x` leaves the LP fee (25 bps of `x`) in the pool;
/// - a sell of `x` either sends the protocol fee (pool fee − 25 bps, on the
///   amount before fees) out of it (`x` is the total paid: on-chain
///   `buy_exact_quote_in`), or leaves the LP fee of `x` in it (`x` is the
///   amount before fees: on-chain `buy`);
/// - when the pool has no protocol fee recipient, half the protocol fee
///   (the buyback) stays in the pool in each case.
///
/// `None` when the fee is unknown: the next row of the pool cannot be
/// checked (`CHAIN_UNCHECKED`).
pub fn inverted_fee_adjustment(side: u8, x: u64, pool_fee_bps: f64) -> Option<Vec<i128>> {
    const LP_BPS: i128 = 25;
    if !pool_fee_bps.is_finite() || pool_fee_bps.round() < LP_BPS as f64 {
        return None;
    }
    let total = pool_fee_bps.round() as i128;
    let x = i128::from(x);
    let ceil = |n: i128, bps: i128| (n * bps + 9_999) / 10_000;
    let lp = ceil(x, LP_BPS);
    // Protocol fee and buyback on an amount before fees.
    let protocol = |n: i128| ceil(n, total - LP_BPS);
    Some(match side {
        0 => vec![lp, lp + protocol(x) / 2],
        1 => {
            let y = x * 10_000 / (10_000 + total);
            let (p_in, p_out) = (protocol(y), protocol(x));
            vec![-p_in, -(p_in - p_in / 2), lp, lp + p_out / 2]
        }
        _ => vec![0],
    })
}

#[cfg(test)]
mod tests {
    use super::inverted_fee_adjustment;

    #[test]
    fn inverted_pool_fees_match_the_measured_transactions() {
        // audits/custom-pools/tx_samples.json, buy 54VRaF: the vault lost
        // 1 351 002 552 tokens less than the provider's `tokenAmount`.
        assert_eq!(
            inverted_fee_adjustment(0, 540_401_020_456, 30.0).unwrap()[0],
            1_351_002_552
        );
        // A sell of X: the protocol fee (5 bps of the amount before fees)
        // leaves the pool, or (X before fees) its LP fee stays; half the
        // protocol fee stays when the pool has no protocol fee recipient.
        let x = 1_003_000_000u64;
        assert_eq!(
            inverted_fee_adjustment(1, x, 30.0),
            Some(vec![-500_000, -250_000, 2_507_500, 2_507_500 + 250_750])
        );
        // On-chain events of 2026-11-07 12h (research/pumpswap-chain): what
        // the pool's token vault moved by beyond the provider's amount.
        // `buy_v2` (x before fees), no protocol fee recipient: LP + buyback.
        assert!(
            inverted_fee_adjustment(1, 3_758_546_534_428, 30.0)
                .unwrap()
                .contains(&10_336_002_971)
        );
        // `buy_exact_quote_in_v2` (x the total), no recipient: the buyback
        // stays, the other half leaves (the chain rounds it 1 lower).
        assert!(
            inverted_fee_adjustment(1, 21_007_811_625, 30.0)
                .unwrap()
                .iter()
                .any(|v| (v - -5_236_244).abs() <= 2)
        );
        // A provider buy (on-chain sell) of a pool without recipient.
        assert_eq!(
            inverted_fee_adjustment(0, 14_497_809, 30.0),
            Some(vec![36_245, 36_245 + 3_624])
        );
        // Unknown or too small a fee: unknown correction.
        assert_eq!(inverted_fee_adjustment(0, x, f64::NAN), None);
        assert_eq!(inverted_fee_adjustment(0, x, 20.0), None);
    }
}
