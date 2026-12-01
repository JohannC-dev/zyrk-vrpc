//! A provider row reduced to the fields a trade needs, and the same
//! normalization as `serve::ops::row_ops`, without `serde_json::Value`.
//!
//! Rows come from two places: sealed blocks (projected THP2 frames, see
//! `packed2::project`) and open-hour journals (JSON lines). Both give the same
//! [`Row`], so the rules below are written once. Each helper mirrors the
//! `Value` accessor it replaces (`as_str`, `as_i64`, `history::dec`, …); the
//! equivalence tests compare the results with `query::page`.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::borrow::Cow;
use token_history::packed2::{Item, MapKey, Spec};
use token_history::serve::ops::pool_event_op;

/// A scalar of a row. Numbers keep their spelling: `Dec` for a plain decimal
/// of a sealed block, `Num` for any other spelling (and every journal number).
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum V<'a> {
    Null,
    Bool(bool),
    Dec(i128, u8),
    Num(Cow<'a, str>),
    Str(Cow<'a, str>),
    /// Array or object.
    Other,
}

pub(crate) const MINT: usize = 0;
pub(crate) const POOL: usize = 1;
pub(crate) const POOL_ID: usize = 2;
pub(crate) const QUOTE_MINT: usize = 3;
pub(crate) const TIMESTAMP: usize = 4;
pub(crate) const BLOCK: usize = 5;
pub(crate) const ARCHIVE_LINE: usize = 6;
pub(crate) const LIVE_LINE: usize = 7;
pub(crate) const RECEIVED: usize = 8;
pub(crate) const DECIMALS: usize = 9;
pub(crate) const QUOTE_DECIMALS: usize = 10;
pub(crate) const ACTION: usize = 11;
pub(crate) const INITIAL_BUY: usize = 12;
pub(crate) const TX_SIGNER: usize = 13;
pub(crate) const QUOTE_AMOUNT: usize = 14;
pub(crate) const TOKEN_AMOUNT: usize = 15;
pub(crate) const PRICE_SOL: usize = 16;
pub(crate) const PRICE_USD: usize = 17;
pub(crate) const QUOTE_PRICE_USD: usize = 18;
pub(crate) const SIGNATURE: usize = 19;
/// Raw provider price (quote per token).
pub(crate) const PRICE: usize = 20;
/// Provider price of the quote mint in SOL (`quotePriceSol`): the SOL leg
/// of a non-SOL-quoted trade (multihop `SOL -> quote -> token`).
pub(crate) const QUOTE_PRICE_SOL: usize = 21;
/// `serviceMessage`: only its presence is read, on an old `add` / `remove`
/// row sent beside its `changeLiquidity` row (`ops::liquidity_twin`).
pub(crate) const SERVICE_MESSAGE: usize = 22;
pub(crate) const FIELDS: usize = 23;

const OP_ACTION: usize = 0;
const OP_TRADER: usize = 1;
const OP_TOKEN: usize = 2;
const OP_QUOTE: usize = 3;
/// Signed changes of a `changeLiquidity` operation (`market_flags::CHANGE_LIQUIDITY`).
const OP_TOKEN_CHANGE: usize = 4;
const OP_QUOTE_CHANGE: usize = 5;
/// The wallet that received the tokens of a buy / gave those of a sell
/// when it is not the trader (`token_history::router_hops`).
const OP_RECIPIENT: usize = 6;
const OP_SOURCE: usize = 7;
/// Fields of an operation in [`OpFields`].
pub(crate) const OP_FIELDS: usize = 8;
const OP_ELIDED: usize = 8;

/// The [`OpFields`] in their order, then the elision mask.
static OP_SPEC: Spec = Spec::Fields(&[
    ("action", Spec::Value),
    ("trader", Spec::Value),
    ("tokenAmount", Spec::Value),
    ("quoteAmount", Spec::Value),
    ("tokenChange", Spec::Value),
    ("quoteChange", Spec::Value),
    (token_history::router_hops::RECIPIENT, Spec::Value),
    (token_history::router_hops::SOURCE, Spec::Value),
    (token_history::history::ELIDED, Spec::Value),
]);
/// [`OpFields`] names (`row::from_value`).
const OP_NAMES: [&str; OP_FIELDS] = [
    "action",
    "trader",
    "tokenAmount",
    "quoteAmount",
    "tokenChange",
    "quoteChange",
    token_history::router_hops::RECIPIENT,
    token_history::router_hops::SOURCE,
];
/// Projection of a stored row: the [`Row`] fields, then `breakdown`.
pub(crate) static ROW_SPEC: Spec = Spec::Fields(&[
    ("mint", Spec::Value),
    ("pool", Spec::Value),
    ("poolId", Spec::Value),
    ("quoteMint", Spec::Value),
    ("timestamp", Spec::Value),
    ("block", Spec::Value),
    ("_archiveLine", Spec::Value),
    ("_liveLine", Spec::Value),
    ("_receivedMs", Spec::Value),
    ("decimals", Spec::Value),
    ("quoteDecimals", Spec::Value),
    ("action", Spec::Value),
    ("initialBuy", Spec::Value),
    ("txSigner", Spec::Value),
    ("quoteAmount", Spec::Value),
    ("tokenAmount", Spec::Value),
    ("priceSol", Spec::Value),
    ("priceUsd", Spec::Value),
    ("quotePriceUsd", Spec::Value),
    ("signature", Spec::Value),
    ("price", Spec::Value),
    ("quotePriceSol", Spec::Value),
    ("serviceMessage", Spec::Value),
    ("breakdown", Spec::Items(&OP_SPEC)),
]);
/// Fields of a stored row read only for `with_market` (after `breakdown` in
/// [`ROW_SPEC_MARKET`]), in [`Row::x`] at the `X_*` index.
pub(crate) const MARKET_FIELDS: [&str; MARKET] = [
    "tokensInPool",
    "quoteInPool",
    "vTokensInBondingCurve",
    "vQuoteInBondingCurve",
    "virtualTokensInPool",
    "virtualQuoteInPool",
    "poolFeeRate",
    "solRouteFeeRate",
    "holderRewardsRate",
    "creatorFeeAddress",
    "cashbackEnabled",
    "mayhemMode",
    "priorityFee",
    "type",
    "feeMint",
];
pub(crate) const MARKET: usize = 15;
pub(crate) const X_TOKENS: usize = 0;
pub(crate) const X_QUOTE: usize = 1;
pub(crate) const X_V_TOKENS_CURVE: usize = 2;
pub(crate) const X_V_QUOTE_CURVE: usize = 3;
pub(crate) const X_V_TOKENS_POOL: usize = 4;
pub(crate) const X_V_QUOTE_POOL: usize = 5;
pub(crate) const X_POOL_FEE: usize = 6;
pub(crate) const X_ROUTE_FEE: usize = 7;
pub(crate) const X_HOLDER_REWARDS: usize = 8;
pub(crate) const X_CREATOR_FEE: usize = 9;
pub(crate) const X_CASHBACK: usize = 10;
pub(crate) const X_MAYHEM: usize = 11;
pub(crate) const X_PRIORITY_FEE: usize = 12;
/// `type` of a fee distribution (`distributeFees`): holders, shareholders,
/// creator, social.
pub(crate) const X_FEE_TYPE: usize = 13;
/// `feeMint` of a fee distribution: the mint paid (`sol`, a token).
pub(crate) const X_FEE_MINT: usize = 14;
#[cfg(test)]
/// Fields of fee distribution rows only: [`KEEP`](token_history::wallet_file::KEEP)
/// does not need them, `wallets.t2` never copies a fee distribution (it
/// indexes traders and creators, not fee recipients).
pub(crate) const FEE_ONLY_FIELDS: [&str; 3] = ["type", "feeMint", "recipients"];
static AMOUNT_SPEC: Spec = Spec::Fields(&[("amount", Spec::Value)]);
/// [`ROW_SPEC`], then [`MARKET_FIELDS`], then `recipients` (fee distributions).
pub(crate) static ROW_SPEC_MARKET: Spec = Spec::Fields(&[
    ("mint", Spec::Value),
    ("pool", Spec::Value),
    ("poolId", Spec::Value),
    ("quoteMint", Spec::Value),
    ("timestamp", Spec::Value),
    ("block", Spec::Value),
    ("_archiveLine", Spec::Value),
    ("_liveLine", Spec::Value),
    ("_receivedMs", Spec::Value),
    ("decimals", Spec::Value),
    ("quoteDecimals", Spec::Value),
    ("action", Spec::Value),
    ("initialBuy", Spec::Value),
    ("txSigner", Spec::Value),
    ("quoteAmount", Spec::Value),
    ("tokenAmount", Spec::Value),
    ("priceSol", Spec::Value),
    ("priceUsd", Spec::Value),
    ("quotePriceUsd", Spec::Value),
    ("signature", Spec::Value),
    ("price", Spec::Value),
    ("quotePriceSol", Spec::Value),
    ("serviceMessage", Spec::Value),
    ("breakdown", Spec::Items(&OP_SPEC)),
    ("tokensInPool", Spec::Value),
    ("quoteInPool", Spec::Value),
    ("vTokensInBondingCurve", Spec::Value),
    ("vQuoteInBondingCurve", Spec::Value),
    ("virtualTokensInPool", Spec::Value),
    ("virtualQuoteInPool", Spec::Value),
    ("poolFeeRate", Spec::Value),
    ("solRouteFeeRate", Spec::Value),
    ("holderRewardsRate", Spec::Value),
    ("creatorFeeAddress", Spec::Value),
    ("cashbackEnabled", Spec::Value),
    ("mayhemMode", Spec::Value),
    ("priorityFee", Spec::Value),
    ("type", Spec::Value),
    ("feeMint", Spec::Value),
    ("recipients", Spec::Map(&AMOUNT_SPEC)),
]);

pub(crate) fn row_spec(market: bool) -> &'static Spec {
    if market { &ROW_SPEC_MARKET } else { &ROW_SPEC }
}

/// One operation of `breakdown`: action, trader, tokenAmount, quoteAmount,
/// tokenChange, quoteChange. `None` when the element is not an object.
pub(crate) type OpFields<'a> = Option<[Option<V<'a>>; OP_FIELDS]>;

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Row<'a> {
    pub f: [Option<V<'a>>; FIELDS],
    /// `None` when `breakdown` is absent or not an array.
    pub ops: Option<Vec<OpFields<'a>>>,
    /// [`MARKET_FIELDS`]: only read with [`ROW_SPEC_MARKET`].
    pub x: [Option<V<'a>>; MARKET],
    /// `recipients` of a fee distribution (address, `amount`), only read
    /// with [`ROW_SPEC_MARKET`]; `None` when absent or not an object.
    pub recipients: Option<Vec<(Cow<'a, str>, Option<V<'a>>)>>,
}

/// The PUMP token (6 decimals), often paid to holders.
const PUMP_TOKEN: &str = "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn";

/// The mint `feeMint` names: `sol` and the system program stand for SOL.
fn fee_mint(m: &str) -> &str {
    match m {
        "sol" | "11111111111111111111111111111111" => token_history::serve::ops::SOL_MINT,
        m => m,
    }
}

// ---- Value accessors -------------------------------------------------------

pub(crate) fn as_str<'v>(v: Option<&'v V<'_>>) -> Option<&'v str> {
    match v? {
        V::Str(s) => Some(s),
        _ => None,
    }
}
/// `Value::as_i64` with `arbitrary_precision`: the spelling parses as i64.
pub(crate) fn as_i64(v: Option<&V<'_>>) -> Option<i64> {
    match v? {
        V::Dec(n, 0) => i64::try_from(*n).ok(),
        V::Num(t) => t.parse().ok(),
        _ => None,
    }
}
pub(crate) fn as_u64(v: Option<&V<'_>>) -> Option<u64> {
    match v? {
        V::Dec(n, 0) => u64::try_from(*n).ok(),
        V::Num(t) => t.parse().ok(),
        _ => None,
    }
}

/// `history::dec` on a spelling: digits of `int` then `frac`, parsed like
/// `"{int}{frac}".parse::<i128>()`.
fn digits(int: &str, frac: &str) -> Option<i128> {
    let mut bytes = int.bytes().chain(frac.bytes()).peekable();
    let negative = match bytes.peek()? {
        b'-' => {
            bytes.next();
            true
        }
        b'+' => {
            bytes.next();
            false
        }
        _ => false,
    };
    let mut n: i128 = 0;
    let mut any = false;
    for b in bytes {
        ensure_digit(b)?;
        any = true;
        let d = i128::from(b - b'0');
        n = n.checked_mul(10).and_then(|n| {
            if negative {
                n.checked_sub(d)
            } else {
                n.checked_add(d)
            }
        })?;
    }
    any.then_some(n)
}
fn ensure_digit(b: u8) -> Option<()> {
    b.is_ascii_digit().then_some(())
}
/// `history::dec` of a number spelling or numeric string.
pub(crate) fn dec_str(s: &str) -> Option<(i128, u32)> {
    let (body, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let mut n = digits(int, frac)?;
    let mut scale = (frac.len() as i32).checked_sub(exp)?;
    while scale < 0 {
        n = n.checked_mul(10)?;
        scale += 1;
    }
    (scale <= 30).then_some((n, scale as u32))
}
pub(crate) fn dec(v: Option<&V<'_>>) -> Option<(i128, u32)> {
    match v? {
        V::Dec(n, s) => (*s <= 30).then_some((*n, u32::from(*s))),
        V::Num(t) | V::Str(t) => dec_str(t),
        _ => None,
    }
}

/// `ops::raw_units`.
pub(crate) fn raw_units(v: Option<&V<'_>>, decimals: u8) -> Option<i64> {
    signed_raw_units(v, decimals).filter(|r| *r >= 0)
}

/// [`raw_units`], negative values kept (PumpSwap virtual reserves).
pub(crate) fn signed_raw_units(v: Option<&V<'_>>, decimals: u8) -> Option<i64> {
    let (n, scale) = dec(v)?;
    let d = decimals as u32;
    let r = if scale <= d {
        n.checked_mul(10i128.checked_pow(d - scale)?)?
    } else {
        let p = 10i128.checked_pow(scale - d)?;
        if n % p != 0 {
            return None;
        }
        n / p
    };
    i64::try_from(r).ok()
}

/// `ops::mul_micro`.
pub(crate) fn mul_micro(a: Option<&V<'_>>, b: Option<&V<'_>>) -> Option<i64> {
    let (x, sx) = dec(a)?;
    let (y, sy) = dec(b)?;
    let p = x.checked_mul(y)?;
    let s = sx + sy;
    let r = if s <= 6 {
        p.checked_mul(10i128.checked_pow(6 - s)?)?
    } else {
        let d = 10i128.checked_pow(s - 6)?;
        (p + d / 2) / d
    };
    i64::try_from(r).ok()
}

/// Exact powers of ten representable as f64.
pub(crate) const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];
pub(crate) const EXACT: i128 = 1 << 53;
/// `n / 10^scale` rounded once, as parsing its decimal text would.
pub(crate) fn decimal_f64(n: i128, scale: u32) -> f64 {
    // `unsigned_abs`: `abs` overflows on `i128::MIN` (a fuzzed value).
    if n.unsigned_abs() < EXACT.unsigned_abs() && (scale as usize) < POW10.len() {
        // Both operands are exact: IEEE division rounds correctly.
        return n as f64 / POW10[scale as usize];
    }
    token_history::history::dec_text(n, scale)
        .parse()
        .unwrap_or(f64::NAN)
}

/// `ops::num_text` read as a number; `NaN` when absent.
pub(crate) fn price(v: Option<&V<'_>>) -> f64 {
    match v {
        Some(V::Dec(n, s)) => decimal_f64(*n, u32::from(*s)),
        Some(V::Num(t)) => t.parse().unwrap_or(f64::NAN),
        Some(V::Str(t)) if dec_str(t).is_some() => t.parse().unwrap_or(f64::NAN),
        _ => f64::NAN,
    }
}

fn known_quote_decimals(quote: &str) -> Option<u8> {
    token_history::serve::ops::known_quote_decimals(quote)
}

// ---- Normalization ---------------------------------------------------------

/// Row-level fields shared by the operations of a normalized row.
#[derive(Debug)]
pub(crate) struct RowCtx<'r> {
    pub mint: &'r str,
    pub pool_id: &'r str,
    /// 0 pumpfun ("pump"), 1 pumpswap ("pump-amm").
    pub protocol: u8,
    pub quote: &'r str,
    pub decimals: u8,
    pub quote_decimals: u8,
    pub ts: i64,
    pub slot: i64,
    pub received: Option<i64>,
    pub price_sol: f64,
    pub price_usd: f64,
    pub quote_price_usd: f64,
    /// `quotePriceSol`: provider price of one quote unit in SOL.
    pub quote_price_sol: f64,
    pub price: f64,
    pub signature: Option<&'r str>,
    /// `txSigner`.
    pub signer: Option<&'r str>,
    /// The row's operations (normalized or not): more than one means the
    /// row's reserves are not those right after each operation.
    pub ops_in_row: usize,
    /// `action: "create"`.
    pub create: bool,
    /// [`Row::x`].
    pub x: &'r [Option<V<'r>>; MARKET],
}

#[derive(Debug)]
pub(crate) struct NormOp<'r> {
    pub op_index: u32,
    /// 0 buy, 1 sell.
    pub side: u8,
    pub trader: Option<&'r str>,
    /// `recipient` (buy) / `source` (sell): the wallet whose tokens moved,
    /// when not the trader.
    pub owner: Option<&'r str>,
    pub token_raw: i64,
    pub quote_raw: i64,
    pub usd_micro: Option<i64>,
}

impl<'a> Row<'a> {
    pub fn get(&self, field: usize) -> Option<&V<'a>> {
        self.f[field].as_ref()
    }

    /// `query::provider_line`: `_archiveLine` when present (even null),
    /// otherwise `_liveLine`.
    pub fn provider_line(&self) -> Option<u64> {
        as_u64(self.get(ARCHIVE_LINE).or_else(|| self.get(LIVE_LINE)))
    }

    /// `ops::row_ops`: the context when operations were normalized, and the
    /// count of rejected operations.
    pub fn ops<'r>(&'r self, out: &mut Vec<NormOp<'r>>) -> (Option<RowCtx<'r>>, u64) {
        let mut skipped = 0u64;
        let start = out.len();
        let ops = self.ops.as_ref();
        let n = ops.map_or(0, |v| {
            v.iter()
                .filter(|op| {
                    !pool_event_op(op.as_ref().and_then(|o| as_str(o[OP_ACTION].as_ref())))
                })
                .count()
        }) as u64;
        if as_str(self.get(ACTION)) == Some("create")
            && n == 0
            && self
                .get(INITIAL_BUY)
                .is_some_and(|v| dec(Some(v)).is_none_or(|(n, _)| n != 0))
        {
            skipped = 1;
        }
        let Some(ops) = ops else {
            return (None, skipped + n);
        };
        let Some(ctx) = self.ctx(ops.len()) else {
            return (None, skipped + n);
        };
        let qpu = self
            .get(QUOTE_PRICE_USD)
            .filter(|v| dec(Some(v)).is_some_and(|x| x.0 > 0));
        let (decimals, quote_decimals) = (ctx.decimals, ctx.quote_decimals);
        for (i, op) in ops.iter().enumerate() {
            let op = op.as_ref();
            let field = |k: usize| op.and_then(|o| o[k].as_ref());
            let side = match as_str(field(OP_ACTION)) {
                Some("buy") => 0,
                Some("sell") => 1,
                a => {
                    skipped += u64::from(!pool_event_op(a));
                    continue;
                }
            };
            let (Some(token_raw), Some(quote_raw)) = (
                raw_units(field(OP_TOKEN), decimals),
                raw_units(field(OP_QUOTE), quote_decimals),
            ) else {
                skipped += 1;
                continue;
            };
            out.push(NormOp {
                op_index: i as u32,
                side,
                trader: as_str(field(OP_TRADER)),
                owner: as_str(field(if side == 0 { OP_RECIPIENT } else { OP_SOURCE })),
                token_raw,
                quote_raw,
                usd_micro: qpu.and_then(|p| mul_micro(Some(field(OP_QUOTE)?), Some(p))),
            });
        }
        if token_history::serve::amounts::legacy(ctx.ts) && out.len() > start {
            real_amounts(&ctx, qpu, &mut out[start..]);
        }
        (Some(ctx), skipped)
    }

    /// The row-level fields of a normalizable row (`ops::row_ops`'s checks),
    /// `ops_in_row` being its count of operations.
    pub fn ctx(&self, ops_in_row: usize) -> Option<RowCtx<'_>> {
        if as_str(self.get(ACTION)) == Some("distributeFees") {
            return self.fee_ctx();
        }
        let protocol = as_str(self.get(POOL)).and_then(token_history::pumpapi::protocol_code)?;
        let (Some(mint), Some(ts), Some(slot), Some(quote)) = (
            as_str(self.get(MINT)),
            as_i64(self.get(TIMESTAMP)),
            as_i64(self.get(BLOCK)),
            as_str(self.get(QUOTE_MINT)),
        ) else {
            return None;
        };
        let quote_decimals = match as_u64(self.get(QUOTE_DECIMALS)) {
            Some(d) => u8::try_from(d).ok(),
            None => known_quote_decimals(quote)
                .or_else(|| token_history::serve::ops::archived_quote_decimals(quote)),
        };
        let (Some(decimals), Some(quote_decimals)) = (
            as_u64(self.get(DECIMALS)).and_then(|d| u8::try_from(d).ok()),
            quote_decimals,
        ) else {
            return None;
        };
        let pool_id = as_str(self.get(POOL_ID))
            .unwrap_or_else(|| token_history::pumpapi::protocol_provider_name(protocol));
        Some(RowCtx {
            mint,
            pool_id,
            protocol,
            quote,
            decimals,
            quote_decimals,
            ts,
            slot,
            received: as_i64(self.get(RECEIVED)),
            price_sol: price(self.get(PRICE_SOL)),
            price_usd: price(self.get(PRICE_USD)),
            quote_price_usd: price(self.get(QUOTE_PRICE_USD)),
            quote_price_sol: price(self.get(QUOTE_PRICE_SOL)),
            price: price(self.get(PRICE)),
            signature: as_str(self.get(SIGNATURE)),
            signer: as_str(self.get(TX_SIGNER)),
            ops_in_row,
            create: as_str(self.get(ACTION)) == Some("create"),
            x: &self.x,
        })
    }

    /// The context of a fee distribution (read with [`ROW_SPEC_MARKET`]):
    /// no `quoteMint` nor `decimals` in these rows. `quote` is the mint paid
    /// (`feeMint`), at its known decimals (SOL, USDC, 6 for a pump.fun
    /// token), otherwise at the most decimals the amounts are written with
    /// (exact, the mint's own decimals being unknown). `mint` is empty when
    /// the row names no token (creator fees collected from a creator vault).
    fn fee_ctx(&self) -> Option<RowCtx<'_>> {
        let protocol = as_str(self.get(POOL)).and_then(token_history::pumpapi::protocol_code)?;
        let (Some(ts), Some(slot), Some(quote)) = (
            as_i64(self.get(TIMESTAMP)),
            as_i64(self.get(BLOCK)),
            as_str(self.x[X_FEE_MINT].as_ref()).map(fee_mint),
        ) else {
            return None;
        };
        let quote_decimals = known_quote_decimals(quote)
            .or_else(|| (quote.ends_with("pump") || quote == PUMP_TOKEN).then_some(6))
            .unwrap_or_else(|| {
                self.recipients
                    .iter()
                    .flatten()
                    .filter_map(|(_, a)| dec(a.as_ref()))
                    .map(|(_, scale)| scale.min(18) as u8)
                    .max()
                    .unwrap_or(0)
            });
        Some(RowCtx {
            mint: as_str(self.get(MINT)).unwrap_or(""),
            pool_id: as_str(self.get(POOL_ID))
                .unwrap_or_else(|| token_history::pumpapi::protocol_provider_name(protocol)),
            protocol,
            quote,
            decimals: as_u64(self.get(DECIMALS))
                .and_then(|d| u8::try_from(d).ok())
                .unwrap_or(6),
            quote_decimals,
            ts,
            slot,
            received: as_i64(self.get(RECEIVED)),
            price_sol: f64::NAN,
            price_usd: f64::NAN,
            quote_price_usd: f64::NAN,
            quote_price_sol: f64::NAN,
            price: f64::NAN,
            signature: as_str(self.get(SIGNATURE)),
            signer: as_str(self.get(TX_SIGNER)),
            ops_in_row: 0,
            create: false,
            x: &self.x,
        })
    }

    /// Recipients of a fee distribution and their raw amounts (at the
    /// quote decimals of [`Row::ctx`]); an unreadable amount counts 0.
    pub fn fee_amounts(&self, quote_decimals: u8) -> Vec<(&str, i64)> {
        self.recipients
            .iter()
            .flatten()
            .map(|(w, a)| {
                (
                    w.as_ref(),
                    raw_units(a.as_ref(), quote_decimals).unwrap_or(0),
                )
            })
            .collect()
    }

    /// A pool event of the row (`with_events`): its kind (see
    /// `market_flags::EVENT_*`) and the trader and amounts of
    /// `ops::event_total`: for a liquidity event the total of its liquidity
    /// operations (`ops::event_ops`; trader only when they all share it),
    /// otherwise its first operation. A fee distribution (read with
    /// [`ROW_SPEC_MARKET`]): its recipient when it has only one, token
    /// amount 0, quote amount the total paid (in `feeMint`).
    pub fn event(&self) -> Option<(u8, Option<&str>, i64, i64)> {
        use funrun_proto::columns::market_flags as k;
        let action = as_str(self.get(ACTION))?;
        let liquidity = matches!(action, "add" | "remove" | k::CHANGE_LIQUIDITY);
        // `ops::event_ops`.
        let ops = || {
            let n = if liquidity { usize::MAX } else { 1 };
            self.ops
                .iter()
                .flatten()
                .flatten()
                .take(n)
                .filter(move |o| !liquidity || as_str(o[OP_ACTION].as_ref()) == Some(action))
        };
        let kind = match action {
            "distributeFees" => {
                let kind = match as_str(self.x[X_FEE_TYPE].as_ref()) {
                    Some("holders") => k::EVENT_FEE_HOLDERS,
                    Some("shareholders") => k::EVENT_FEE_SHAREHOLDERS,
                    Some("creator") => k::EVENT_FEE_CREATOR,
                    Some("social") => k::EVENT_FEE_SOCIAL,
                    _ => k::EVENT_FEE_OTHER,
                };
                let ctx = self.ctx(0)?;
                let fees = self.fee_amounts(ctx.quote_decimals);
                let total = fees.iter().map(|f| f.1).fold(0i64, i64::saturating_add);
                let trader = match fees.as_slice() {
                    [(w, _)] => Some(*w),
                    _ => None,
                };
                return Some((kind, trader, 0, total));
            }
            _ if self.liquidity_twin() => return None,
            k::CHANGE_LIQUIDITY => {
                let side = |i: usize| {
                    token_history::serve::ops::dec_sum_sign(
                        ops().filter_map(|o| dec(o[i].as_ref())),
                    )
                };
                k::liquidity_kind(side(OP_TOKEN_CHANGE), side(OP_QUOTE_CHANGE))
            }
            action => k::event_kind(action)?,
        };
        let ctx = self.ctx(0)?;
        let amount = |change: usize, amount: usize, decimals: u8| {
            ops()
                .map(|o| {
                    match &o[change] {
                        Some(v) => signed_raw_units(Some(v), decimals),
                        None => raw_units(o[amount].as_ref(), decimals),
                    }
                    .unwrap_or(0)
                })
                .fold(0i64, i64::saturating_add)
                .saturating_abs()
        };
        Some((
            kind,
            token_history::serve::ops::shared_trader(ops().map(|o| as_str(o[OP_TRADER].as_ref()))),
            amount(OP_TOKEN_CHANGE, OP_TOKEN, ctx.decimals),
            amount(OP_QUOTE_CHANGE, OP_QUOTE, ctx.quote_decimals),
        ))
    }

    /// `ops::liquidity_twin`: an old `add` / `remove` row sent beside its
    /// `changeLiquidity` row, no pool event.
    pub fn liquidity_twin(&self) -> bool {
        token_history::serve::ops::liquidity_twin(
            as_str(self.get(ACTION)),
            self.get(SERVICE_MESSAGE).is_some(),
        )
    }

    /// A `create` signed by `wallet`.
    pub fn created_by(&self, wallet: &str) -> bool {
        as_str(self.get(ACTION)) == Some("create") && as_str(self.get(TX_SIGNER)) == Some(wallet)
    }

    /// True when `wallet` is the trader of a buy or sell operation of the row
    /// (`wallet_file::traders`): the row has an entry for it in `wallets.t2`.
    pub fn trades_of(&self, wallet: &str) -> bool {
        self.created_by(wallet)
            || self.ops.iter().flatten().flatten().any(|op| {
                as_str(op[OP_TRADER].as_ref()) == Some(wallet)
                    && matches!(as_str(op[OP_ACTION].as_ref()), Some("buy" | "sell"))
            })
    }

    /// `wallet_trades::row_trades` for one wallet: `(line, op, ts offset)` of
    /// each of its buy/sell operations that normalization rejects.
    pub fn rejected_of(
        &self,
        wallet: &str,
        hour: i64,
        (blk, pos): (u32, u32),
    ) -> Vec<(i64, u64, Option<i64>)> {
        let Some(ops) = self.ops.as_ref() else {
            return Vec::new();
        };
        let ts = as_i64(self.get(TIMESTAMP));
        let line = self.provider_line();
        let mut parsed = Vec::new();
        if ts.is_some() && line.is_some() {
            self.ops(&mut parsed);
        }
        let mut out = Vec::new();
        for (i, op) in ops.iter().enumerate() {
            let Some(op) = op else { continue };
            if as_str(op[OP_TRADER].as_ref()) != Some(wallet)
                || !matches!(as_str(op[OP_ACTION].as_ref()), Some("buy" | "sell"))
            {
                continue;
            }
            if parsed.iter().any(|o| o.op_index as usize == i) {
                continue;
            }
            out.push((
                line.map_or(-1 - ((blk as i64) << 24 | pos as i64), |l| l as i64),
                i as u64,
                ts.map(|t| t - hour * crate::HOUR),
            ));
        }
        out
    }
}

/// `ops::legacy_facts` of a row's context (its market fields read).
pub(crate) fn legacy_facts(ctx: &RowCtx) -> token_history::serve::amounts::Legacy {
    let x = |k: usize| ctx.x[k].as_ref();
    token_history::serve::amounts::Legacy {
        protocol: ctx.protocol,
        pool_fee_bps: dec(x(X_POOL_FEE))
            .and_then(|(n, s)| token_history::serve::amounts::fee_bps(n, s)),
        inverted: ctx.protocol == 1 && x(X_V_TOKENS_POOL).is_some() && x(X_V_QUOTE_POOL).is_none(),
        reserves: token_history::serve::ops::legacy_reserves(
            raw_units(x(X_TOKENS), ctx.decimals),
            raw_units(x(X_QUOTE), ctx.quote_decimals),
            signed_raw_units(x(X_V_QUOTE_POOL), ctx.quote_decimals),
        ),
    }
}

/// `ops::real_amounts`: the operations of an old-rule row brought to the
/// real-amount rule, their USD value from the converted quote amount.
fn real_amounts(ctx: &RowCtx, qpu: Option<&V<'_>>, ops: &mut [NormOp]) {
    use token_history::serve::amounts::{Amounts, MAYHEM_AGENT, convert, mul_micro_raw};
    let mut v: Vec<Amounts> = ops
        .iter()
        .map(|o| Amounts {
            side: o.side,
            agent: o.trader == Some(MAYHEM_AGENT),
            token_raw: o.token_raw as u64,
            quote_raw: o.quote_raw as u64,
        })
        .collect();
    convert(&legacy_facts(ctx), &mut v);
    let p = dec(qpu);
    for (o, a) in ops.iter_mut().zip(v) {
        o.token_raw = a.token_raw as i64;
        if a.quote_raw as i64 != o.quote_raw {
            o.quote_raw = a.quote_raw as i64;
            o.usd_micro = p.and_then(|p| mul_micro_raw(a.quote_raw, ctx.quote_decimals, p));
        }
    }
}

// ---- Rows of sealed blocks -------------------------------------------------

/// A projected stored row, its strings resolved by `word`, its elided
/// breakdown fields restored (`history::expand`). The signature sidecar is
/// applied by the caller, only when signatures are asked for.
pub(crate) fn from_item<'a>(
    item: &Item<'_>,
    word: &impl Fn(u32) -> Result<&'a str>,
) -> Result<Row<'a>> {
    let Item::Fields(fields) = item else {
        bail!("row is not an object");
    };
    let mut row = Row::default();
    for (k, slot) in row.f.iter_mut().enumerate() {
        *slot = fields[k].as_ref().map(|i| scalar(i, word)).transpose()?;
    }
    if let Some(Item::Items(items)) = &fields[FIELDS] {
        let mut ops = Vec::with_capacity(items.len());
        for op in items {
            let Item::Fields(of) = op else {
                ops.push(None);
                continue;
            };
            let mut o: [Option<V<'a>>; OP_FIELDS] = Default::default();
            for (k, slot) in o.iter_mut().enumerate() {
                *slot = of[k].as_ref().map(|i| scalar(i, word)).transpose()?;
            }
            if let Some(mask) = &of[OP_ELIDED] {
                let mask = as_u64(Some(&scalar(mask, word)?)).context("elision mask")?;
                ensure!(mask != 0 && mask < 16, "elision mask");
                // (operation field, row field, mask bit) as in `history::ELISIONS`.
                for (k, parent, bit) in [
                    (OP_TRADER, TX_SIGNER, 1),
                    (OP_ACTION, ACTION, 2),
                    (OP_QUOTE, QUOTE_AMOUNT, 4),
                    (OP_TOKEN, TOKEN_AMOUNT, 8),
                ] {
                    if mask & bit != 0 {
                        ensure!(o[k].is_none(), "elided field present");
                        o[k] = Some(
                            row.f[parent]
                                .clone()
                                .context("elided field without row value")?,
                        );
                    }
                }
            }
            ops.push(Some(o));
        }
        row.ops = Some(ops);
    }
    if fields.len() > FIELDS + 1 {
        for (k, slot) in row.x.iter_mut().enumerate() {
            *slot = fields[FIELDS + 1 + k]
                .as_ref()
                .map(|i| scalar(i, word))
                .transpose()?;
        }
        if let Some(Item::Map(entries)) = fields.get(FIELDS + 1 + MARKET).and_then(Option::as_ref) {
            let mut out = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                let key = match key {
                    MapKey::Word(id) => Cow::Borrowed(word(*id)?),
                    MapKey::Text(t) => Cow::Owned((*t).to_owned()),
                };
                let amount = match value {
                    Item::Fields(f) => f[0].as_ref().map(|i| scalar(i, word)).transpose()?,
                    _ => None,
                };
                out.push((key, amount));
            }
            row.recipients = Some(out);
        }
    }
    Ok(row)
}

fn scalar<'a>(item: &Item<'_>, word: &impl Fn(u32) -> Result<&'a str>) -> Result<V<'a>> {
    Ok(match item {
        Item::Null => V::Null,
        Item::Bool(b) => V::Bool(*b),
        Item::Decimal(n, s) => V::Dec(*n, *s),
        Item::Literal(t) => V::Num(Cow::Owned((*t).to_owned())),
        Item::Word(id) => V::Str(Cow::Borrowed(word(*id)?)),
        Item::Items(_) | Item::Fields(_) | Item::Map(_) | Item::Nested => V::Other,
    })
}

/// Dictionary words a projected row refers to.
pub(crate) fn words(item: &Item<'_>, out: &mut Vec<u32>) {
    match item {
        Item::Word(id) => out.push(*id),
        Item::Items(v) => v.iter().for_each(|i| words(i, out)),
        Item::Fields(v) => v.iter().flatten().for_each(|i| words(i, out)),
        Item::Map(v) => {
            for (k, i) in v {
                if let MapKey::Word(id) = k {
                    out.push(*id);
                }
                words(i, out);
            }
        }
        _ => {}
    }
}

/// A fully decoded and expanded row (`Store::block`), for the blocks the
/// projection cannot read.
pub(crate) fn from_value(v: &serde_json::Value) -> Result<Row<'_>> {
    use serde_json::Value;
    let o = v.as_object().context("row is not an object")?;
    fn scalar(v: &Value) -> V<'_> {
        match v {
            Value::Null => V::Null,
            Value::Bool(b) => V::Bool(*b),
            Value::Number(n) => V::Num(Cow::Borrowed(n.as_str())),
            Value::String(s) => V::Str(Cow::Borrowed(s)),
            _ => V::Other,
        }
    }
    let Spec::Fields(fields) = &ROW_SPEC else {
        unreachable!()
    };
    let mut row = Row::default();
    for (k, (name, _)) in fields.iter().take(FIELDS).enumerate() {
        row.f[k] = o.get(*name).map(scalar);
    }
    for (k, name) in MARKET_FIELDS.iter().enumerate() {
        row.x[k] = o.get(*name).map(scalar);
    }
    if let Some(r) = o.get("recipients").and_then(Value::as_object) {
        row.recipients = Some(
            r.iter()
                .map(|(k, v)| (Cow::Borrowed(k.as_str()), v.get("amount").map(scalar)))
                .collect(),
        );
    }
    if let Some(ops) = o.get("breakdown").and_then(Value::as_array) {
        row.ops = Some(
            ops.iter()
                .map(|op| {
                    op.as_object()
                        .map(|op| OP_NAMES.map(|k| op.get(k).map(scalar)))
                })
                .collect(),
        );
    }
    Ok(row)
}

// ---- Rows of journals ------------------------------------------------------

fn raw<'de, D: Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(d).map(Some)
}

#[derive(Deserialize)]
struct JsonRow<'a> {
    #[serde(default, borrow, deserialize_with = "raw")]
    mint: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    pool: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "poolId")]
    pool_id: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quoteMint")]
    quote_mint: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    timestamp: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    block: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "_archiveLine")]
    archive_line: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "_liveLine")]
    live_line: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "_receivedMs")]
    received: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    decimals: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quoteDecimals")]
    quote_decimals: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    action: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "initialBuy")]
    initial_buy: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "priceSol")]
    price_sol: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "priceUsd")]
    price_usd: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quotePriceUsd")]
    quote_price_usd: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quotePriceSol")]
    quote_price_sol: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    signature: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    price: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    breakdown: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "txSigner")]
    tx_signer: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "serviceMessage")]
    service_message: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "tokensInPool")]
    tokens_in_pool: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quoteInPool")]
    quote_in_pool: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "vTokensInBondingCurve"
    )]
    v_tokens_in_bonding_curve: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "vQuoteInBondingCurve"
    )]
    v_quote_in_bonding_curve: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "virtualTokensInPool"
    )]
    virtual_tokens_in_pool: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "virtualQuoteInPool"
    )]
    virtual_quote_in_pool: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "poolFeeRate")]
    pool_fee_rate: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "solRouteFeeRate")]
    sol_route_fee_rate: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "holderRewardsRate"
    )]
    holder_rewards_rate: Option<&'a RawValue>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        rename = "creatorFeeAddress"
    )]
    creator_fee_address: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "cashbackEnabled")]
    cashback_enabled: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "mayhemMode")]
    mayhem_mode: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "priorityFee")]
    priority_fee: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "type")]
    fee_type: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "feeMint")]
    fee_mint: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    recipients: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct JsonFee<'a> {
    #[serde(default, borrow, deserialize_with = "raw")]
    amount: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct JsonOp<'a> {
    #[serde(default, borrow, deserialize_with = "raw")]
    action: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    trader: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "tokenAmount")]
    token_amount: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quoteAmount")]
    quote_amount: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "tokenChange")]
    token_change: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw", rename = "quoteChange")]
    quote_change: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    recipient: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw")]
    source: Option<&'a RawValue>,
}

fn json_scalar(raw: &RawValue) -> Result<V<'_>> {
    let t = raw.get();
    Ok(match t.as_bytes().first() {
        Some(b'n') => V::Null,
        Some(b't') => V::Bool(true),
        Some(b'f') => V::Bool(false),
        Some(b'"') if !t.contains('\\') => V::Str(Cow::Borrowed(&t[1..t.len() - 1])),
        Some(b'"') => V::Str(Cow::Owned(serde_json::from_str(t)?)),
        Some(b'[' | b'{') => V::Other,
        Some(_) => V::Num(Cow::Borrowed(t)),
        None => bail!("empty JSON value"),
    })
}

/// A journal line (provider JSON as received; journals hold no elision).
pub(crate) fn from_json(line: &[u8]) -> Result<Row<'_>> {
    let text = std::str::from_utf8(line)?;
    let j: JsonRow = serde_json::from_str(text)?;
    fn s(v: Option<&RawValue>) -> Result<Option<V<'_>>> {
        v.map(json_scalar).transpose()
    }
    let mut row = Row::default();
    row.f[MINT] = s(j.mint)?;
    row.f[POOL] = s(j.pool)?;
    row.f[POOL_ID] = s(j.pool_id)?;
    row.f[QUOTE_MINT] = s(j.quote_mint)?;
    row.f[TIMESTAMP] = s(j.timestamp)?;
    row.f[BLOCK] = s(j.block)?;
    row.f[ARCHIVE_LINE] = s(j.archive_line)?;
    row.f[LIVE_LINE] = s(j.live_line)?;
    row.f[RECEIVED] = s(j.received)?;
    row.f[DECIMALS] = s(j.decimals)?;
    row.f[QUOTE_DECIMALS] = s(j.quote_decimals)?;
    row.f[ACTION] = s(j.action)?;
    row.f[INITIAL_BUY] = s(j.initial_buy)?;
    row.f[PRICE_SOL] = s(j.price_sol)?;
    row.f[PRICE_USD] = s(j.price_usd)?;
    row.f[QUOTE_PRICE_USD] = s(j.quote_price_usd)?;
    row.f[QUOTE_PRICE_SOL] = s(j.quote_price_sol)?;
    row.f[SIGNATURE] = s(j.signature)?;
    row.f[PRICE] = s(j.price)?;
    row.f[TX_SIGNER] = s(j.tx_signer)?;
    row.f[SERVICE_MESSAGE] = s(j.service_message)?;
    row.x[0] = s(j.tokens_in_pool)?;
    row.x[1] = s(j.quote_in_pool)?;
    row.x[2] = s(j.v_tokens_in_bonding_curve)?;
    row.x[3] = s(j.v_quote_in_bonding_curve)?;
    row.x[4] = s(j.virtual_tokens_in_pool)?;
    row.x[5] = s(j.virtual_quote_in_pool)?;
    row.x[6] = s(j.pool_fee_rate)?;
    row.x[7] = s(j.sol_route_fee_rate)?;
    row.x[8] = s(j.holder_rewards_rate)?;
    row.x[9] = s(j.creator_fee_address)?;
    row.x[10] = s(j.cashback_enabled)?;
    row.x[11] = s(j.mayhem_mode)?;
    row.x[12] = s(j.priority_fee)?;
    row.x[X_FEE_TYPE] = s(j.fee_type)?;
    row.x[X_FEE_MINT] = s(j.fee_mint)?;
    if let Some(r) = j.recipients.filter(|r| r.get().starts_with('{')) {
        let map: Vec<(Cow<str>, &RawValue)> =
            serde_json::from_str::<std::collections::BTreeMap<Cow<str>, &RawValue>>(r.get())?
                .into_iter()
                .collect();
        let mut out = Vec::with_capacity(map.len());
        for (k, v) in map {
            let amount = if v.get().starts_with('{') {
                s(serde_json::from_str::<JsonFee>(v.get())?.amount)?
            } else {
                None
            };
            out.push((k, amount));
        }
        row.recipients = Some(out);
    }
    if let Some(b) = j.breakdown.filter(|b| b.get().starts_with('[')) {
        let items: Vec<&RawValue> = serde_json::from_str(b.get())?;
        let mut ops = Vec::with_capacity(items.len());
        for item in items {
            if !item.get().starts_with('{') {
                ops.push(None);
                continue;
            }
            let o: JsonOp = serde_json::from_str(item.get())?;
            ops.push(Some([
                s(o.action)?,
                s(o.trader)?,
                s(o.token_amount)?,
                s(o.quote_amount)?,
                s(o.token_change)?,
                s(o.quote_change)?,
                s(o.recipient)?,
                s(o.source)?,
            ]));
        }
        row.ops = Some(ops);
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use token_history::{history, serve::ops};

    const SPELLINGS: &[&str] = &[
        "0",
        "-0",
        "1",
        "-1",
        "1.0",
        "1.50",
        "0.000123000",
        "-0.5",
        "12345678901234567890",
        "1e3",
        "1E-9",
        "2.5e-3",
        "1e40",
        "1e-40",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "18446744073709551615",
        "18446744073709551616",
        "0.1",
        ".5",
        "5.",
        "+5",
        "-",
        "",
        "abc",
        "1e",
        "1.2.3",
        "170141183460469231731687303715884105727",
        "1e2147483647",
    ];

    #[test]
    fn decimal_rules_match_history_dec() {
        for s in SPELLINGS {
            let v = Value::String((*s).into());
            assert_eq!(dec_str(s), history::dec(&v), "{s}");
            for d in [0u8, 6, 9, 18] {
                assert_eq!(
                    raw_units(Some(&V::Str(Cow::Borrowed(s))), d),
                    ops::raw_units(&v, d),
                    "{s} {d}"
                );
            }
            for b in ["150.5", "0.000001", "3"] {
                assert_eq!(
                    mul_micro(
                        Some(&V::Str(Cow::Borrowed(s))),
                        Some(&V::Str(Cow::Borrowed(b)))
                    ),
                    ops::mul_micro(&v, &Value::String(b.into())),
                    "{s} * {b}"
                );
            }
        }
    }

    #[test]
    fn number_accessors_match_arbitrary_precision_values() {
        for s in SPELLINGS {
            let Ok(Value::Number(n)) = serde_json::from_str::<Value>(s) else {
                continue;
            };
            let v = V::Num(Cow::Borrowed(s));
            assert_eq!(as_i64(Some(&v)), n.as_i64(), "{s}");
            assert_eq!(as_u64(Some(&v)), n.as_u64(), "{s}");
        }
        for (n, s) in [(5i128, 0u8), (-5, 0), (150, 2), (-5, 1), (1 << 70, 0)] {
            let text = history::dec_text(n, s.into());
            let spelled = token_history::packed2::decode(
                &token_history::packed2::encode(&[serde_json::from_str::<Value>(&if s > 0
                    && !text.contains('.')
                {
                    format!("{text}.{}", "0".repeat(s.into()))
                } else {
                    text.clone()
                })
                .unwrap()])
                .unwrap(),
            )
            .unwrap()
            .remove(0);
            let Value::Number(num) = spelled else {
                panic!()
            };
            let lit = num.to_string();
            let v = dec_str(&lit).map(|(m, sc)| V::Dec(m, sc as u8)).unwrap();
            assert_eq!(as_i64(Some(&v)), num.as_i64(), "{lit}");
            assert_eq!(as_u64(Some(&v)), num.as_u64(), "{lit}");
        }
    }

    #[test]
    fn decimal_f64_rounds_like_parsing_the_text() {
        for (n, s) in [
            (1i128, 9u32),
            (123, 6),
            (-7, 3),
            (1 << 60, 9),
            (3, 25),
            (999_999_999_999, 12),
            (i128::MIN, 9),
            (i128::MAX, 0),
        ] {
            let text = history::dec_text(n, s);
            assert_eq!(decimal_f64(n, s), text.parse::<f64>().unwrap(), "{text}");
        }
    }
}

#[cfg(test)]
mod spec_tests {
    use super::*;

    /// A wallet copy keeps every field a read projects.
    #[test]
    fn wallet_copies_keep_every_projected_field() {
        let Spec::Fields(fields) = &ROW_SPEC_MARKET else {
            unreachable!()
        };
        for (name, _) in *fields {
            if FEE_ONLY_FIELDS.contains(name) {
                continue;
            }
            assert!(
                token_history::wallet_file::KEEP.contains(name),
                "{name} missing from wallet_file::KEEP"
            );
        }
        assert_eq!(fields.len(), FIELDS + 1 + MARKET + 1);
        assert_eq!(fields[FIELDS + 1 + MARKET].0, "recipients");
        for (k, name) in MARKET_FIELDS.iter().enumerate() {
            assert_eq!(fields[FIELDS + 1 + k].0, *name);
        }
    }

    /// Kind, trader, token and quote raw, mint, quote, quote decimals.
    type FeeEvent = (u8, Option<String>, i64, i64, String, String, u8);

    /// The event of a fee distribution read from a journal line, a decoded
    /// block row and a projected block row.
    fn fee_events(v: &serde_json::Value) -> Vec<FeeEvent> {
        let text = v.to_string();
        let packed = token_history::packed2::encode(std::slice::from_ref(v)).unwrap();
        let p = token_history::packed2::project(&packed, None, &ROW_SPEC_MARKET).unwrap();
        let word = |id: u32| -> Result<&str> {
            Ok(match p.word(id)? {
                token_history::packed2::WordRef::Text(t) => t,
                token_history::packed2::WordRef::Base58(b) => {
                    Box::leak(bs58::encode(b).into_string().into_boxed_str())
                }
                token_history::packed2::WordRef::External(_) => unreachable!(),
            })
        };
        let rows = [
            from_json(text.as_bytes()).unwrap(),
            from_value(v).unwrap(),
            from_item(p.rows[0].as_ref().unwrap(), &word).unwrap(),
        ];
        rows.iter()
            .map(|r| {
                let (kind, trader, t, q) = r.event().unwrap();
                let c = r.ctx(0).unwrap();
                (
                    kind,
                    trader.map(str::to_owned),
                    t,
                    q,
                    c.mint.to_owned(),
                    c.quote.to_owned(),
                    c.quote_decimals,
                )
            })
            .collect()
    }

    #[test]
    fn fee_distributions_are_events() {
        use funrun_proto::columns::market_flags as k;
        let w = |i: u8| bs58::encode([i; 32]).into_string();
        let holders = serde_json::json!({"_liveLine": 1, "block": 10, "timestamp": 5,
            "action": "distributeFees", "type": "holders", "pool": "pump", "mint": w(9),
            "feeMint": PUMP_TOKEN, "txSigner": w(3),
            "recipients": {w(1): {"amount": 1.5}, w(2): {"amount": 0.25}}});
        for e in fee_events(&holders) {
            assert_eq!(
                e,
                (
                    k::EVENT_FEE_HOLDERS,
                    None,
                    0,
                    1_750_000,
                    w(9),
                    PUMP_TOKEN.into(),
                    6
                )
            );
        }
        let creator = serde_json::json!({"_liveLine": 2, "block": 10, "timestamp": 5,
            "action": "distributeFees", "type": "creator", "pool": "pump-amm", "mint": null,
            "feeMint": "sol", "txSigner": w(1), "recipients": {w(1): {"amount": 2e-9}}});
        let sol = token_history::serve::ops::SOL_MINT.to_owned();
        for e in fee_events(&creator) {
            assert_eq!(
                e,
                (
                    k::EVENT_FEE_CREATOR,
                    Some(w(1)),
                    0,
                    2,
                    String::new(),
                    sol.clone(),
                    9
                )
            );
        }
        // An unknown fee mint: the amounts' own decimals.
        let other = serde_json::json!({"_liveLine": 3, "block": 10, "timestamp": 5,
            "action": "distributeFees", "type": "shareholders", "pool": "pump", "mint": w(9),
            "feeMint": w(5), "recipients": {w(1): {"amount": 0.00059863, "share": "100%"}}});
        for e in fee_events(&other) {
            assert_eq!(
                e,
                (
                    k::EVENT_FEE_SHAREHOLDERS,
                    Some(w(1)),
                    0,
                    59863,
                    w(9),
                    w(5),
                    8
                )
            );
        }
    }
}
