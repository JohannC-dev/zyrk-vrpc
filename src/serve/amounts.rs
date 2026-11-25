//! One rule for the amounts of a trade: what the trader really paid (a buy)
//! or received (a sell), fees included.
//!
//! The provider switched to this rule at once on 2026-11-21 between
//! 14:44:57.28 and 14:44:57.36 UTC ([`REAL_SINCE_MS`]); its older rows (and
//! archives) follow other rules, per case:
//! - pump.fun curve: a buy gave the amount that entered the curve (fees
//!   extra), a sell the amount that left it (fees not taken yet);
//! - PumpSwap, token on the base side (pools created by pump.fun and most
//!   custom ones): a sell gave the amount out of the pool before fees; a buy
//!   gave the amount before fees for the `buy` instruction and the real
//!   spend for `buy_exact_quote_in` (about 30 % of buys), the row not saying
//!   which;
//! - PumpSwap, inverted pools (token on the on-chain quote side, its fees
//!   taken in tokens): the quote (SOL) side was already real; a buy's
//!   `tokenAmount` was the amount out of the pool before the token fee.
//!
//! [`convert`] brings an older row's operations to the rule; stored rows are
//! never rewritten (the conversion is a pure function of the row, keyed on
//! its timestamp, so the same blocks always read the same). Measured
//! exactness on real rows (study of 2026-11-25, on-chain checks of archive
//! samples; fixture `crates/history-columns/tests/data/trader_amounts.jsonl`): curve exact
//! for 99 % of trades (both fees rounded up apart), ±1 raw unit otherwise;
//! PumpSwap sells within 2 raw units (one rounding for the three fees);
//! PumpSwap buys need the instruction guessed from the row's reserves (see
//! [`convert`]): a wrong guess is off by the pool fee.
//!
//! The chain checks (`history-columns` `batch::compute_chain`) read real
//! amounts too and recover what moved the pool with [`before_fees`].

/// First provider timestamp (ms) of the real-amount rule: rows at or after
/// it are real already. The last old row is at 14:44:57.284, the first new
/// one at 14:44:57.351 (the two rows between are buys of `buy_exact_quote_in`
/// shape, the same under both rules).
pub const REAL_SINCE_MS: i64 = 1_795_272_297_300;

/// The pump.fun "mayhem mode" agent: it trades on mayhem curves without fees
/// (its amounts moved the curve by exactly what the provider reported, under
/// both rules).
pub const MAYHEM_AGENT: &str = "BwWK17cbHxwWBKZkUYvzxLcNQ1YVyaFezduWbtm2de6s";

const HOUR_MS: i64 = 3_600_000;

/// A row sent under the old rule.
#[inline]
pub fn legacy(ts_ms: i64) -> bool {
    ts_ms < REAL_SINCE_MS
}

/// A stored hour that may hold old-rule rows: rows are filed up to one hour
/// after the hour of their time.
#[inline]
pub fn legacy_hour(hour: i64) -> bool {
    hour.saturating_mul(HOUR_MS) <= REAL_SINCE_MS + HOUR_MS
}

/// `ceil(n × bps / 10 000)`.
#[inline]
fn ceil_bps(n: u64, bps: u32) -> u64 {
    (u128::from(n) * u128::from(bps)).div_ceil(10_000) as u64
}

/// pump.fun's protocol fee of a total of 125 bps (the creator gets 30).
const CURVE_PROTOCOL_BPS: u32 = 95;
/// pump.fun's creator fee: some trades pay the protocol fee alone.
pub const CURVE_CREATOR_BPS: u32 = 30;

/// Fee of a pump.fun curve trade of `n` (amount in or out of the curve) at
/// `bps` in total: protocol and creator fees, each rounded up (exact on
/// every trade of 2026-11-21 14:45–15:00 at 125 bps); other totals, whose
/// split the row does not give, rounded up once (±1 raw unit).
pub fn curve_fee(n: u64, bps: u32) -> u64 {
    if bps == CURVE_PROTOCOL_BPS + CURVE_CREATOR_BPS {
        ceil_bps(n, CURVE_PROTOCOL_BPS) + ceil_bps(n, CURVE_CREATOR_BPS)
    } else {
        ceil_bps(n, bps)
    }
}

/// Quote fee of a PumpSwap trade of `n` (amount before fees) at `bps` in
/// total: LP, protocol and creator fees, rounded up once (the row gives the
/// total only: ±2 raw units).
pub fn pool_fee(n: u64, bps: u32) -> u64 {
    ceil_bps(n, bps)
}

/// The LP fee of a PumpSwap pool (audits/custom-pools).
pub const POOL_LP_BPS: u32 = 25;

/// Token fee of an inverted PumpSwap pool on a buy of `x` tokens out of the
/// pool: LP fee (25 bps) and the rest of `bps` (protocol), each rounded up.
pub fn inverted_token_fee(x: u64, bps: u32) -> u64 {
    if bps < POOL_LP_BPS {
        return ceil_bps(x, bps);
    }
    ceil_bps(x, POOL_LP_BPS) + ceil_bps(x, bps - POOL_LP_BPS)
}

/// The amounts before fees whose real amount is `real`: `a + fee(a) ==
/// real` (`add`: a buy pays the fee on top) or `a - fee(a) == real` (a sell
/// gets it taken off), smallest first. Never empty: the nearest estimate
/// when no amount gives `real` exactly.
pub fn before_fees(real: u64, bps: u32, add: bool, fee: fn(u64, u32) -> u64) -> Vec<u64> {
    let est = if add {
        u128::from(real) * 10_000 / (10_000 + u128::from(bps))
    } else if bps < 10_000 {
        u128::from(real) * 10_000 / (10_000 - u128::from(bps))
    } else {
        u128::from(real)
    };
    let est = u64::try_from(est).unwrap_or(u64::MAX);
    let mut out = Vec::new();
    for a in est.saturating_sub(3)..=est.saturating_add(3) {
        let r = if add {
            a.checked_add(fee(a, bps))
        } else {
            a.checked_sub(fee(a, bps))
        };
        if r == Some(real) {
            out.push(a);
        }
    }
    if out.is_empty() {
        out.push(est);
    }
    out
}

/// A fee rate written as the decimal `digits / 10^scale` (`poolFeeRate`), in
/// whole bps rounded half up; `None` for a negative rate or one of 100 % and
/// more.
pub fn fee_bps(digits: i128, scale: u32) -> Option<u32> {
    let bps = if scale <= 4 {
        digits.checked_mul(10i128.checked_pow(4 - scale)?)?
    } else {
        let d = 10i128.checked_pow(scale - 4)?;
        digits.checked_add(d / 2)? / d
    };
    (0..10_000).contains(&bps).then_some(bps as u32)
}

/// What [`convert`] reads of an old-rule row.
#[derive(Clone, Copy, Debug)]
pub struct Legacy {
    /// 0 pump.fun curve, 1 PumpSwap; any other protocol is left as is.
    pub protocol: u8,
    /// `poolFeeRate` in bps.
    pub pool_fee_bps: Option<u32>,
    /// PumpSwap pool inverted on-chain (`virtualTokensInPool` without
    /// `virtualQuoteInPool`).
    pub inverted: bool,
    /// PumpSwap: token reserve and quote reserve plus virtual quote reserve
    /// after the row, raw units.
    pub reserves: Option<(f64, f64)>,
}

/// One buy (`side` 0) or sell (1) of the row, in the row's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Amounts {
    pub side: u8,
    /// The trader is [`MAYHEM_AGENT`].
    pub agent: bool,
    pub token_raw: u64,
    pub quote_raw: u64,
}

/// Brings the operations of an old-rule row (`legacy(ts)`) to the real
/// rule. Without a fee rate nothing changes. PumpSwap buys: the row's
/// reserves tell the instruction — the amount before fees moves the pool by
/// itself (`buy`: the fee is added), the real spend by itself plus the fee
/// (`buy_exact_quote_in`: kept) —, walking back from the reserves after the
/// row through its operations (constant product). Without reserves the buy
/// is kept (the more common case).
pub fn convert(row: &Legacy, ops: &mut [Amounts]) {
    let Some(bps) = row.pool_fee_bps else {
        return;
    };
    match row.protocol {
        0 => {
            for o in ops.iter_mut().filter(|o| !o.agent) {
                let fee = curve_fee(o.quote_raw, bps);
                o.quote_raw = match o.side {
                    0 => o.quote_raw.saturating_add(fee),
                    _ => o.quote_raw.saturating_sub(fee),
                };
            }
        }
        1 if row.inverted => {
            for o in ops.iter_mut().filter(|o| o.side == 0) {
                o.token_raw = o
                    .token_raw
                    .saturating_sub(inverted_token_fee(o.token_raw, bps));
            }
        }
        1 => {
            let net = buys_before_fees(row.reserves, ops, bps);
            for (o, net) in ops.iter_mut().zip(net) {
                let fee = pool_fee(o.quote_raw, bps);
                match o.side {
                    0 if net => o.quote_raw = o.quote_raw.saturating_add(fee),
                    0 => {}
                    _ => o.quote_raw = o.quote_raw.saturating_sub(fee),
                }
            }
        }
        _ => {}
    }
}

/// For each operation: a buy whose amount is the one before fees (see
/// [`convert`]).
fn buys_before_fees(reserves: Option<(f64, f64)>, ops: &[Amounts], bps: u32) -> Vec<bool> {
    let mut net = vec![false; ops.len()];
    let Some((mut t, mut q)) = reserves.filter(|(t, q)| *t > 0.0 && *q > 0.0) else {
        return net;
    };
    let f = f64::from(bps) / 10_000.0;
    for (k, o) in ops.iter().enumerate().rev() {
        let x = o.token_raw as f64;
        if o.side == 0 {
            // The pool gave `x` tokens: before, it held `t + x`.
            let d = q * x / (t + x);
            if d > 0.0 && o.quote_raw > 0 {
                let r = o.quote_raw as f64 / d;
                net[k] = (r - 1.0).abs() < (r - 1.0 - f).abs();
            }
            q -= d;
            t += x;
        } else {
            if t <= x {
                break;
            }
            q += q * x / (t - x);
            t -= x;
        }
        if t <= 0.0 || q <= 0.0 {
            break;
        }
    }
    net
}

/// `amount × price` at 6 decimals rounded half up (`ops::mul_micro`), for
/// a raw amount at `decimals` and a price `(digits, scale)`.
pub fn mul_micro_raw(raw: u64, decimals: u8, (y, sy): (i128, u32)) -> Option<i64> {
    let p = i128::from(raw).checked_mul(y)?;
    let s = u32::from(decimals) + sy;
    let r = if s <= 6 {
        p.checked_mul(10i128.checked_pow(6 - s)?)?
    } else {
        let d = 10i128.checked_pow(s - 6)?;
        (p + d / 2) / d
    };
    i64::try_from(r).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(side: u8, token_raw: u64, quote_raw: u64) -> Amounts {
        Amounts {
            side,
            agent: false,
            token_raw,
            quote_raw,
        }
    }

    #[test]
    fn the_switch_instant() {
        // Last old row 14:44:57.284, first new one 14:44:57.351.
        assert!(legacy(1_795_272_297_284));
        assert!(!legacy(1_795_272_297_351));
        let h = REAL_SINCE_MS / HOUR_MS;
        assert!(legacy_hour(h) && legacy_hour(h + 1) && !legacy_hour(h + 2));
    }

    #[test]
    fn curve_trades_of_the_new_rule_are_exact() {
        // 2026-11-21 14:44:57 UTC, curve buy 4SR4RzRR… and sell 5G4Uf1ca…
        // (new rule): the curve's real quote reserve moved by the amount
        // before fees.
        let real_from = |n: u64| n + curve_fee(n, 125);
        assert_eq!(curve_fee(1_000_000_000, 125), 12_500_000);
        // Both fees rounded up apart.
        assert_eq!(curve_fee(1_000_000_001, 125), 9_500_001 + 3_000_001);
        for n in [999u64, 123_456_789, 5_000_000_000] {
            assert!(before_fees(real_from(n), 125, true, curve_fee).contains(&n));
            let sold = n - curve_fee(n, 125);
            assert!(before_fees(sold, 125, false, curve_fee).contains(&n));
        }
        let mut v = [op(0, 1, 1_000_000_000), op(1, 1, 1_000_000_000)];
        convert(
            &Legacy {
                protocol: 0,
                pool_fee_bps: Some(125),
                inverted: false,
                reserves: None,
            },
            &mut v,
        );
        assert_eq!(v[0].quote_raw, 1_012_500_000);
        assert_eq!(v[1].quote_raw, 987_500_000);
        // The mayhem agent pays no fee; no rate, no change.
        let mut a = [Amounts {
            agent: true,
            ..op(0, 1, 7)
        }];
        convert(
            &Legacy {
                protocol: 0,
                pool_fee_bps: Some(125),
                inverted: false,
                reserves: None,
            },
            &mut a,
        );
        assert_eq!(a[0].quote_raw, 7);
    }

    #[test]
    fn pumpswap_buys_are_told_apart_by_the_reserves() {
        // A pool of 1e15 tokens and 100 SOL after a buy of 1e12 tokens: the
        // pool took about 0.1 SOL before fees.
        let (t, q) = (1e15, 100e9);
        let d = (q * 1e12 / (t + 1e12)) as u64;
        let row = Legacy {
            protocol: 1,
            pool_fee_bps: Some(120),
            inverted: false,
            reserves: Some((t, q)),
        };
        // `buy`: the amount before fees, the fee added.
        let mut v = [op(0, 1_000_000_000_000, d)];
        convert(&row, &mut v);
        assert_eq!(v[0].quote_raw, d + pool_fee(d, 120));
        // `buy_exact_quote_in`: already the real spend.
        let spent = d + pool_fee(d, 120);
        let mut v = [op(0, 1_000_000_000_000, spent)];
        convert(&row, &mut v);
        assert_eq!(v[0].quote_raw, spent);
        // A sell: the fee taken off; no reserves: buys kept.
        let mut v = [op(1, 5, 1_000_000), op(0, 5, 1_000_000)];
        convert(
            &Legacy {
                reserves: None,
                ..row
            },
            &mut v,
        );
        assert_eq!((v[0].quote_raw, v[1].quote_raw), (988_000, 1_000_000));
    }

    #[test]
    fn inverted_pool_buys_get_their_token_fee_taken_off() {
        // audits/custom-pools buy 54VRaF: 540 401 020 456 tokens out of the
        // pool before fees at 30 bps.
        let x = 540_401_020_456u64;
        let mut v = [op(0, x, 1), op(1, x, 1)];
        convert(
            &Legacy {
                protocol: 1,
                pool_fee_bps: Some(30),
                inverted: true,
                reserves: None,
            },
            &mut v,
        );
        let fee = 1_351_002_552 + 270_200_511;
        assert_eq!(v[0].token_raw, x - fee);
        assert_eq!(v[1], op(1, x, 1));
        assert!(before_fees(x - fee, 30, false, inverted_token_fee).contains(&x));
    }

    #[test]
    fn fee_rates_in_bps() {
        assert_eq!(fee_bps(125, 4), Some(125));
        assert_eq!(fee_bps(3, 3), Some(30));
        assert_eq!(fee_bps(1_496_875, 8), Some(150));
        assert_eq!(fee_bps(-1, 3), None);
        assert_eq!(fee_bps(1, 0), None);
    }

    #[test]
    fn usd_of_a_raw_amount_is_the_text_product() {
        // 0.9037633 SOL × 250.5 USD.
        assert_eq!(mul_micro_raw(903_763_300, 9, (2505, 1)), Some(226_392_707));
    }
}
