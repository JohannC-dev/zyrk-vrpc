//! Normalisation d'une ligne fournisseur PumpAPI en opérations individuelles.
//!
//! Une ligne (transaction vue par le fournisseur) porte un `breakdown` d'opérations ;
//! seul ce breakdown sert aux volumes. Le montant net top-level d'une ligne
//! multi-opération n'est jamais utilisé.
use crate::history::dec;
use serde::Serialize;
use serde_json::Value;

pub const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[repr(i64)]
pub enum Side {
    Buy = 0,
    Sell = 1,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Op {
    pub mint: String,
    pub pool_id: String,
    /// "pump" (courbe Pump.fun) ou "pump-amm" (PumpSwap).
    pub protocol: String,
    pub quote_mint: String,
    pub trader: Option<String>,
    /// Wallet qui a réellement reçu (achat : `recipient`) ou donné (vente :
    /// `source`) les tokens quand ce n'est pas `trader` (routeur), déduit
    /// des soldes du fournisseur ([`crate::router_hops`]).
    pub token_owner: Option<String>,
    pub side: Side,
    pub token_raw: i64,
    pub quote_raw: i64,
    pub decimals: u8,
    pub quote_decimals: u8,
    pub ts_ms: i64,
    pub slot: i64,
    pub op_index: u32,
    pub ops_in_row: u32,
    pub signature: Option<String>,
    pub received_ms: Option<i64>,
    /// Champs prix fournisseur conservés tels quels (texte décimal exact).
    pub price: Option<String>,
    pub price_sol: Option<String>,
    pub price_usd: Option<String>,
    pub quote_price_usd: Option<String>,
    /// `quotePriceSol` : prix fournisseur d'une unité de quote en SOL (jambe
    /// SOL d'un multihop `SOL -> quote -> token`), texte exact.
    pub quote_price_sol: Option<String>,
    /// Valorisation USD de l'opération = quoteAmount * quotePriceUsd (micro-USD),
    /// uniquement si quotePriceUsd est fourni. Jamais déduite d'un ratio.
    pub usd_micro: Option<i64>,
    /// État du pool après la ligne, frais, signataire (`market` d'un item,
    /// même contenu que `MarketColumns` de funrun). Partagé par les
    /// opérations d'une ligne.
    pub market: Option<std::sync::Arc<Value>>,
}

/// `market` d'une ligne : réserves brutes (texte entier), taux en points de
/// base, signataire, frais de priorité en lamports, drapeaux.
pub fn row_market(row: &Value, protocol: &str, dec_t: u8, dec_q: u8) -> Value {
    let raw = |k: &str, d: u8| {
        row.get(k)
            .and_then(|v| raw_units(v, d))
            .map(|n| n.to_string())
    };
    let signed = |k: &str, d: u8| {
        row.get(k)
            .and_then(|v| signed_raw_units(v, d))
            .map(|n| n.to_string())
    };
    let bps = |k: &str| {
        row.get(k)
            .and_then(dec)
            .and_then(|(n, s)| Some(crate::history::dec_text(n.checked_mul(10_000)?, s)))
    };
    let (vt, vq) = if protocol == "pump" {
        ("vTokensInBondingCurve", "vQuoteInBondingCurve")
    } else {
        ("virtualTokensInPool", "virtualQuoteInPool")
    };
    let n = row
        .get("breakdown")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    serde_json::json!({
        "tokenReserveRaw": raw("tokensInPool", dec_t),
        "quoteReserveRaw": raw("quoteInPool", dec_q),
        "virtualTokenReserveRaw": raw(vt, dec_t),
        "virtualQuoteReserveRaw": raw(vq, dec_q),
        // With their sign: PumpSwap sends negative ones, absent above.
        "virtualTokenReserveSignedRaw": signed(vt, dec_t),
        "virtualQuoteReserveSignedRaw": signed(vq, dec_q),
        "reserveConvention": "after_row",
        "poolFeeBps": bps("poolFeeRate"),
        "routeFeeBps": bps("solRouteFeeRate"),
        "holderRewardsBps": bps("holderRewardsRate"),
        "creatorFeeRecipient": row.get("creatorFeeAddress").and_then(Value::as_str),
        "signer": row.get("txSigner").and_then(Value::as_str),
        "priorityFeeLamports": raw("priorityFee", 9),
        "multiOpRow": n > 1,
        "creatorInitialBuy": row.get("action").and_then(Value::as_str) == Some("create"),
        "cashback": row.get("cashbackEnabled").and_then(Value::as_bool),
        "mayhem": row.get("mayhemMode").and_then(Value::as_bool),
    })
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RowOutcome {
    pub skipped_ops: u64,
}

fn num_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if dec(&Value::String(s.clone())).is_some() => Some(s.clone()),
        _ => None,
    }
}

/// Montant décimal exact -> unités brutes entières à `decimals`, refusé si
/// la conversion n'est pas exacte, est négative ou ne tient pas sur i64.
pub fn raw_units(v: &Value, decimals: u8) -> Option<i64> {
    signed_raw_units(v, decimals).filter(|r| *r >= 0)
}

/// [`raw_units`], valeurs négatives comprises (réserves virtuelles PumpSwap).
pub fn signed_raw_units(v: &Value, decimals: u8) -> Option<i64> {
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

/// Produit décimal a*b arrondi au micro (scale 6), demi-supérieur.
pub fn mul_micro(a: &Value, b: &Value) -> Option<i64> {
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

/// Decimals of the quote of a provider row: its `quoteDecimals`, else SOL's
/// and USDC's, else [`archived_quote_decimals`].
pub fn quote_decimals(row: &Value, quote_mint: &str) -> Option<u8> {
    if let Some(d) = row.get("quoteDecimals").and_then(Value::as_u64) {
        return u8::try_from(d).ok();
    }
    known_quote_decimals(quote_mint).or_else(|| archived_quote_decimals(quote_mint))
}

/// Start of the provider rows with `quoteDecimals` (2026-10-29 18:15:31.896
/// UTC, archives and live alike): before it, the provider sent no
/// `quoteDecimals` for any quote, so rows quoted outside SOL/USDC need
/// [`archived_quote_decimals`].
pub const QUOTE_DECIMALS_SINCE_MS: i64 = 1_793_297_731_896;

/// Decimals of a quote mint other than SOL/USDC, for the rows sent before
/// [`QUOTE_DECIMALS_SINCE_MS`] (they lack `quoteDecimals`); `None` for a
/// mint not in the table (its trades stay rejected). The table
/// (`quote_decimals.txt`, 2 156 mints) comes from provider data only, every
/// source agreeing: `quoteDecimals` of the rows of 2026-11-06 16h to 11-07
/// 15h, and `decimals` of the quote's own rows (that hour range and the
/// archives of 2026-10-15 12h, 10-18 15h, 10-21 09h, 10-24 12h, 10-26 20h,
/// 10-28 06h); `examples/quote_table_audit.rs` measures and extends it. A mint's decimals never
/// change, so a row carrying `quoteDecimals` always agrees with it. Used only
/// when a row has no `quoteDecimals`, for trades and pool events; fee rows
/// keep [`known_quote_decimals`] (`fee_ctx`).
pub fn archived_quote_decimals(quote_mint: &str) -> Option<u8> {
    static TABLE: std::sync::OnceLock<std::collections::HashMap<&'static str, u8>> =
        std::sync::OnceLock::new();
    TABLE
        .get_or_init(|| {
            include_str!("quote_decimals.txt")
                .lines()
                .filter_map(|l| {
                    let (mint, d) = l.split_once(' ')?;
                    Some((mint, d.parse().ok()?))
                })
                .collect()
        })
        .get(quote_mint)
        .copied()
}

pub fn known_quote_decimals(quote_mint: &str) -> Option<u8> {
    match quote_mint {
        SOL_MINT => Some(9),
        USDC_MINT => Some(6),
        _ => None,
    }
}

/// Ce qu'il faut d'une ligne pour lire ses opérations une à une.
struct RowHead<'a> {
    ops: &'a [Value],
    protocol: &'a str,
    mint: &'a str,
    ts: i64,
    slot: i64,
    quote: &'a str,
    dec_t: u8,
    dec_q: u8,
    /// Rejets de la ligne elle-même (`create` sans breakdown avec achat initial).
    skipped: u64,
}

/// La tête d'une ligne, ou ses opérations rejetées quand aucune ne peut être
/// lue (pool inconnu, champ manquant).
fn row_head(row: &Value) -> Result<RowHead<'_>, u64> {
    let ops = row.get("breakdown").and_then(Value::as_array);
    let n = ops.map_or(0, |v| {
        v.iter()
            .filter(|op| !pool_event_op(op.get("action").and_then(Value::as_str)))
            .count()
    }) as u64;
    let mut skipped = 0;
    if row["action"] == "create"
        && n == 0
        && row
            .get("initialBuy")
            .is_some_and(|v| dec(v).is_none_or(|(n, _)| n != 0))
    {
        skipped = 1;
    }
    let protocol = match row.get("pool").and_then(Value::as_str) {
        Some(p) if crate::pumpapi::is_supported_pool(Some(p)) => p,
        _ => return Err(skipped + n),
    };
    let (Some(ops), Some(mint), Some(ts), Some(slot), Some(quote)) = (
        ops,
        row.get("mint").and_then(Value::as_str),
        row.get("timestamp").and_then(Value::as_i64),
        row.get("block").and_then(Value::as_i64),
        row.get("quoteMint").and_then(Value::as_str),
    ) else {
        return Err(skipped + n);
    };
    let (Some(dec_t), Some(dec_q)) = (
        row.get("decimals")
            .and_then(Value::as_u64)
            .and_then(|d| u8::try_from(d).ok()),
        quote_decimals(row, quote),
    ) else {
        return Err(skipped + n);
    };
    Ok(RowHead {
        ops,
        protocol,
        mint,
        ts,
        slot,
        quote,
        dec_t,
        dec_q,
        skipped,
    })
}

/// An operation of a pool event, not a trade: a liquidity deposit or
/// withdrawal (`add`, `remove`; kept as pool events, `order::Kind::Deposit`
/// and `Withdraw`, read `withEvents`) or a migration or pool creation. Never
/// counted as rejected: a token's hours stay complete through them. Every
/// other operation that is not a readable buy/sell is rejected (an unknown
/// action may be a trade). The one rule of every rejection count: `row_ops`,
/// `rejected_ops` (`hours.norm_skips`), `Row::ops` and its fast path in the
/// columns crate, `Curves::add_row`.
pub fn pool_event_op(action: Option<&str>) -> bool {
    matches!(
        action,
        Some("add" | "remove" | "changeLiquidity" | "migrate" | "createPool")
    )
}

/// The field the provider adds to the old `add` / `remove` rows it still
/// sends, from November 2026 until 2026-12-01, next to the `changeLiquidity`
/// row of the same transaction (same signature, pool, reserves; it comes
/// first): "'add' and 'remove' events will be turned off on December 1".
pub const SERVICE_MESSAGE: &str = "serviceMessage";

/// An old `add` / `remove` row sent beside its `changeLiquidity` row
/// ([`SERVICE_MESSAGE`]): not a pool event (the `changeLiquidity` row is
/// that event), its operations not rejected either ([`pool_event_op`]).
/// One rule for every reader (`query::pool_event`, `Row::event`,
/// `order::RowKeys`); the live ingester also drops these copies
/// (`pumpapi::LiquidityTwins`), this rule reads the hours stored with them.
pub fn liquidity_twin(action: Option<&str>, service_message: bool) -> bool {
    service_message && matches!(action, Some("add" | "remove"))
}

/// The operations a pool event reports: for a `changeLiquidity` row its
/// `changeLiquidity` operations, for an old `add` / `remove` row its
/// operations of that action (a liquidity event reports their total; trades
/// listed in the same breakdown are not part of it); for other events the
/// first operation. Same rule as `Row::event`.
pub fn event_ops(row: &Value) -> impl Iterator<Item = &Value> {
    let ops = row
        .get("breakdown")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let liquidity = row
        .get("action")
        .and_then(Value::as_str)
        .filter(|a| matches!(*a, "add" | "remove" | "changeLiquidity"));
    let n = if liquidity.is_some() { ops.len() } else { 1 };
    ops.iter().take(n).filter(move |o| {
        liquidity.is_none() || o.get("action").and_then(Value::as_str) == liquidity
    })
}

/// The sign of the exact sum of provider decimals (mantissa, scale): the
/// kind of a liquidity total. Saturating when a term cannot be aligned.
pub fn dec_sum_sign(terms: impl Iterator<Item = (i128, u32)>) -> std::cmp::Ordering {
    let (mut sum, mut scale) = (0i128, 0u32);
    for (n, s) in terms {
        let up = |v: i128, by: u32| {
            10i128
                .checked_pow(by)
                .and_then(|p| v.checked_mul(p))
                .unwrap_or(if v < 0 { i128::MIN } else { i128::MAX })
        };
        let (a, b) = if s > scale {
            let a = up(sum, s - scale);
            scale = s;
            (a, n)
        } else {
            (sum, up(n, scale - s))
        };
        sum = a.saturating_add(b);
    }
    sum.cmp(&0)
}

/// The trader of a liquidity total: the one of its first operation when
/// every operation has it, otherwise none (as a fee distribution to several
/// wallets).
pub fn shared_trader<'a>(mut traders: impl Iterator<Item = Option<&'a str>>) -> Option<&'a str> {
    let first = traders.next()??;
    traders.all(|t| t == Some(first)).then_some(first)
}

/// The trader and unsigned raw amounts of a pool event: the totals of its [`event_ops`] (signed `tokenChange` / `quoteChange`
/// summed then made absolute, or `tokenAmount` / `quoteAmount` summed),
/// saturating; unreadable amounts count 0.
pub fn event_total(row: &Value, dec_t: u8, dec_q: u8) -> (Option<&str>, i64, i64) {
    let side = |o: &Value, token: bool, d: u8| {
        let (c, a) = if token {
            ("tokenChange", "tokenAmount")
        } else {
            ("quoteChange", "quoteAmount")
        };
        match o.get(c) {
            Some(v) => signed_raw_units(v, d),
            None => o.get(a).and_then(|v| raw_units(v, d)),
        }
        .unwrap_or(0)
    };
    let (mut t, mut q) = (0i64, 0i64);
    for o in event_ops(row) {
        t = t.saturating_add(side(o, true, dec_t));
        q = q.saturating_add(side(o, false, dec_q));
    }
    let trader = shared_trader(event_ops(row).map(|o| o.get("trader").and_then(Value::as_str)));
    (trader, t.saturating_abs(), q.saturating_abs())
}

/// The pool event value of a row (`market_flags`): its `action`, or for a
/// `changeLiquidity` row the kind the summed changes of its
/// [`event_ops`] give (`market_flags::liquidity_kind`; `add` without
/// operation, as its amounts are then 0).
/// `None` for a trade, an unknown action or a [`liquidity_twin`].
pub fn pool_event_code(row: &Value) -> Option<u8> {
    use funrun_proto::columns::market_flags as mf;
    let action = row.get("action")?.as_str()?;
    if liquidity_twin(Some(action), row.get(SERVICE_MESSAGE).is_some()) {
        return None;
    }
    if action != mf::CHANGE_LIQUIDITY {
        return mf::event_kind(action);
    }
    let side = |k: &str| dec_sum_sign(event_ops(row).filter_map(|o| o.get(k).and_then(dec)));
    Some(mf::liquidity_kind(side("tokenChange"), side("quoteChange")))
}

/// Sens et montants bruts d'une opération, `None` si elle est rejetée.
fn op_parts(op: &Value, dec_t: u8, dec_q: u8) -> Option<(Side, i64, i64)> {
    let side = match op.get("action").and_then(Value::as_str) {
        Some("buy") => Side::Buy,
        Some("sell") => Side::Sell,
        _ => return None,
    };
    let t = op.get("tokenAmount").and_then(|v| raw_units(v, dec_t))?;
    let q = op.get("quoteAmount").and_then(|v| raw_units(v, dec_q))?;
    Some((side, t, q))
}

/// Les opérations rejetées d'une ligne, `row_ops(row, _).skipped_ops`, sans
/// construire les opérations (les bornes des heures, au scellement).
pub fn rejected_ops(row: &Value) -> u64 {
    match row_head(row) {
        Err(n) => n,
        Ok(h) => {
            h.skipped
                + h.ops
                    .iter()
                    .filter(|op| {
                        !pool_event_op(op.get("action").and_then(Value::as_str))
                            && op_parts(op, h.dec_t, h.dec_q).is_none()
                    })
                    .count() as u64
        }
    }
}

/// Normalizes provider operations, including hours whose signature sidecar
/// expired, their amounts under the one real-amount rule
/// ([`super::amounts`]: rows sent before the provider's switch converted).
pub fn row_ops(row: &Value, out: &mut Vec<Op>) -> RowOutcome {
    let start = out.len();
    let o = row_ops_provider(row, out);
    if let Some(first) = out.get(start)
        && super::amounts::legacy(first.ts_ms)
    {
        real_amounts(row, &mut out[start..]);
    }
    o
}

/// The [`super::amounts::Legacy`] facts of a row (`protocol` its code).
pub fn legacy_facts(row: &Value, protocol: u8, dec_t: u8, dec_q: u8) -> super::amounts::Legacy {
    let bps = row
        .get("poolFeeRate")
        .and_then(dec)
        .and_then(|(n, s)| super::amounts::fee_bps(n, s));
    let inverted = protocol == 1
        && row.get("virtualTokensInPool").is_some()
        && row.get("virtualQuoteInPool").is_none();
    let raw = |k: &str, d: u8| row.get(k).and_then(|v| raw_units(v, d));
    let vq = row
        .get("virtualQuoteInPool")
        .and_then(|v| signed_raw_units(v, dec_q));
    super::amounts::Legacy {
        protocol,
        pool_fee_bps: bps,
        inverted,
        reserves: legacy_reserves(raw("tokensInPool", dec_t), raw("quoteInPool", dec_q), vq),
    }
}

/// PumpSwap reserves for [`super::amounts::convert`]: token reserve, quote
/// reserve plus virtual quote reserve.
pub fn legacy_reserves(
    token: Option<i64>,
    quote: Option<i64>,
    virtual_quote: Option<i64>,
) -> Option<(f64, f64)> {
    Some((
        token? as f64,
        (i128::from(quote?) + i128::from(virtual_quote.unwrap_or(0))) as f64,
    ))
}

/// [`super::amounts::convert`] of the operations of one old-rule row, its
/// USD value recomputed from the converted quote amount.
fn real_amounts(row: &Value, ops: &mut [Op]) {
    use super::amounts::{Amounts, MAYHEM_AGENT, convert};
    let first = &ops[0];
    let Some(protocol) = crate::pumpapi::protocol_code(&first.protocol) else {
        return;
    };
    let facts = legacy_facts(row, protocol, first.decimals, first.quote_decimals);
    let mut v: Vec<Amounts> = ops
        .iter()
        .map(|o| Amounts {
            side: o.side as u8,
            agent: o.trader.as_deref() == Some(MAYHEM_AGENT),
            token_raw: o.token_raw as u64,
            quote_raw: o.quote_raw as u64,
        })
        .collect();
    convert(&facts, &mut v);
    let qpu = row.get("quotePriceUsd").and_then(dec).filter(|x| x.0 > 0);
    for (o, a) in ops.iter_mut().zip(v) {
        o.token_raw = a.token_raw as i64;
        if a.quote_raw as i64 != o.quote_raw {
            o.quote_raw = a.quote_raw as i64;
            o.usd_micro =
                qpu.and_then(|p| super::amounts::mul_micro_raw(a.quote_raw, o.quote_decimals, p));
        }
    }
}

/// The raw amounts of a row's normalized operations under the one rule
/// (`row_ops`' `(op_index, token_raw, quote_raw, decimals, quote_decimals)`),
/// without building the operations (index curves).
pub fn row_amounts(row: &Value) -> Vec<(u32, i64, i64, u8, u8)> {
    use super::amounts::{Amounts, MAYHEM_AGENT, convert};
    let Ok(h) = row_head(row) else {
        return Vec::new();
    };
    let mut idx = Vec::new();
    let mut v = Vec::new();
    for (i, op) in h.ops.iter().enumerate() {
        if let Some((side, t, q)) = op_parts(op, h.dec_t, h.dec_q) {
            idx.push(i as u32);
            v.push(Amounts {
                side: side as u8,
                agent: op.get("trader").and_then(Value::as_str) == Some(MAYHEM_AGENT),
                token_raw: t as u64,
                quote_raw: q as u64,
            });
        }
    }
    if super::amounts::legacy(h.ts)
        && let Some(protocol) = crate::pumpapi::protocol_code(h.protocol)
    {
        convert(&legacy_facts(row, protocol, h.dec_t, h.dec_q), &mut v);
    }
    idx.into_iter()
        .zip(v)
        .map(|(i, a)| (i, a.token_raw as i64, a.quote_raw as i64, h.dec_t, h.dec_q))
        .collect()
}

/// [`row_ops`] with the provider's amounts as sent (`order`: they are what
/// the chain events are matched on).
pub fn row_ops_provider(row: &Value, out: &mut Vec<Op>) -> RowOutcome {
    let mut o = RowOutcome::default();
    let h = match row_head(row) {
        Ok(h) => h,
        Err(n) => {
            o.skipped_ops = n;
            return o;
        }
    };
    o.skipped_ops = h.skipped;
    let (ops, protocol, dec_t, dec_q) = (h.ops, h.protocol, h.dec_t, h.dec_q);
    let pool_id = row
        .get("poolId")
        .and_then(Value::as_str)
        .unwrap_or(protocol)
        .to_owned();
    let qpu = row
        .get("quotePriceUsd")
        .filter(|v| dec(v).is_some_and(|x| x.0 > 0));
    let market = std::sync::Arc::new(row_market(row, protocol, dec_t, dec_q));
    for (i, op) in ops.iter().enumerate() {
        let Some((side, t, q)) = op_parts(op, dec_t, dec_q) else {
            if !pool_event_op(op.get("action").and_then(Value::as_str)) {
                o.skipped_ops += 1;
            }
            continue;
        };
        let trader = op.get("trader").and_then(Value::as_str).map(str::to_owned);
        let owner_key = match side {
            Side::Buy => crate::router_hops::RECIPIENT,
            Side::Sell => crate::router_hops::SOURCE,
        };
        let token_owner = op.get(owner_key).and_then(Value::as_str).map(str::to_owned);
        out.push(Op {
            mint: h.mint.to_owned(),
            pool_id: pool_id.clone(),
            protocol: protocol.to_owned(),
            quote_mint: h.quote.to_owned(),
            trader,
            token_owner,
            side,
            token_raw: t,
            quote_raw: q,
            decimals: dec_t,
            quote_decimals: dec_q,
            ts_ms: h.ts,
            slot: h.slot,
            op_index: i as u32,
            ops_in_row: ops.len() as u32,
            signature: row
                .get("signature")
                .and_then(Value::as_str)
                .map(str::to_owned),
            received_ms: row.get("_receivedMs").and_then(Value::as_i64),
            price: num_text(row.get("price")),
            price_sol: num_text(row.get("priceSol")),
            price_usd: num_text(row.get("priceUsd")),
            quote_price_usd: num_text(row.get("quotePriceUsd")),
            quote_price_sol: num_text(row.get("quotePriceSol")),
            usd_micro: qpu.and_then(|p| mul_micro(op.get("quoteAmount")?, p)),
            market: Some(market.clone()),
        });
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The quote table: the quotes of the customer reads of October (ZEC
    /// `A7bdi…` 8, SPCX and TTWO 6, PUMP 6), the two `…pump` mints with 9
    /// decimals (a mint's suffix does not give them), no SOL/USDC, every
    /// entry at most 18; a row's own `quoteDecimals` comes first.
    #[test]
    fn archived_quote_decimals_fill_rows_without_quote_decimals() {
        use serde_json::json;
        for (mint, d) in [
            ("A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS", 8),
            ("SPCXxcqXj6e5dJDVNovHN8744zkbhM2bYudU45BimGb", 6),
            ("TTWofwAge91oFhZs7kpQdyrVRkmevgM88xijGvQFbKo", 6),
            ("pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn", 6),
            ("2tAnnadRwufRnXY56LgJmNQbojoa37TNLY8EPjNwpump", 9),
        ] {
            assert_eq!(archived_quote_decimals(mint), Some(d), "{mint}");
        }
        let lines: Vec<&str> = include_str!("quote_decimals.txt").lines().collect();
        assert_eq!(lines.len(), 2156);
        for l in &lines {
            let (m, d) = l.split_once(' ').unwrap();
            assert!(
                d.parse::<u8>().unwrap() <= 18 && m != SOL_MINT && m != USDC_MINT,
                "{l}"
            );
            assert_eq!(archived_quote_decimals(m), d.parse().ok());
        }
        assert_eq!(
            archived_quote_decimals("Unknownquote11111111111111111111111111111111"),
            None
        );
        // `known_quote_decimals` (volume search, fee rows) is unchanged.
        assert_eq!(
            known_quote_decimals("A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS"),
            None
        );
        let zec = "A7bdiYdS5GjqGFtxf17ppRHtDKPkkRqbKtR27dxvQXaS";
        let mut row = json!({"pool":"pump","mint":"M","timestamp":5,"block":1,
            "quoteMint":zec,"decimals":6,"action":"buy",
            "breakdown":[{"action":"buy","tokenAmount":"1.5","quoteAmount":"0.9037633"}]});
        let mut out = Vec::new();
        assert_eq!(row_ops(&row, &mut out).skipped_ops, 0);
        assert_eq!((out[0].quote_decimals, out[0].quote_raw), (8, 90_376_330));
        assert_eq!(rejected_ops(&row), 0);
        row["quoteDecimals"] = 7.into();
        out.clear();
        row_ops(&row, &mut out);
        assert_eq!((out[0].quote_decimals, out[0].quote_raw), (7, 9_037_633));
    }

    /// `rejected_ops` counts what `row_ops` rejects, on every way a row or an
    /// operation is rejected.
    #[test]
    fn old_rows_get_real_amounts_and_their_usd_value() {
        // 2026-11-21 14:00 UTC, before the provider's switch: a curve buy
        // and sell of 1 SOL before fees, at 1.25 %.
        let row = serde_json::json!({"mint":"M","pool":"pump","quoteMint":SOL_MINT,"decimals":6,
            "timestamp":1_795_269_600_000i64,"block":1,"poolFeeRate":0.0125,"quotePriceUsd":200,
            "breakdown":[{"action":"buy","trader":"T","tokenAmount":"5","quoteAmount":"1"},
                         {"action":"sell","trader":"T","tokenAmount":"5","quoteAmount":"1"}]});
        let mut out = Vec::new();
        row_ops(&row, &mut out);
        assert_eq!(
            out.iter()
                .map(|o| (o.quote_raw, o.usd_micro))
                .collect::<Vec<_>>(),
            [
                (1_012_500_000, Some(202_500_000)),
                (987_500_000, Some(197_500_000))
            ]
        );
        assert_eq!(
            row_amounts(&row),
            [
                (0, 5_000_000, 1_012_500_000, 6, 9),
                (1, 5_000_000, 987_500_000, 6, 9)
            ]
        );
        // The provider's amounts for the chain matching.
        let mut raw = Vec::new();
        row_ops_provider(&row, &mut raw);
        assert_eq!(raw[0].quote_raw, 1_000_000_000);
        // The same row under the new rule: as sent.
        let mut new = row.clone();
        new["timestamp"] = serde_json::json!(1_795_276_800_000i64);
        let mut out = Vec::new();
        row_ops(&new, &mut out);
        assert_eq!(out[0].quote_raw, 1_000_000_000);
        assert_eq!(row_amounts(&new)[0].2, 1_000_000_000);
    }

    #[test]
    fn rejected_ops_counts_what_row_ops_rejects() {
        use serde_json::json;
        let base = json!({"pool":"pump","mint":"M","timestamp":5,"block":1,
            "quoteMint":SOL_MINT,"decimals":6,"action":"buy",
            "breakdown":[{"action":"buy","tokenAmount":"1.5","quoteAmount":"0.1"},
                         {"action":"sell","tokenAmount":"1","quoteAmount":"x"},
                         {"action":"swap","tokenAmount":"1","quoteAmount":"1"},
                         {"action":"buy","tokenAmount":"0.0000001","quoteAmount":"1"},
                         {"action":"sell","tokenAmount":"-1","quoteAmount":"1"}]});
        let mut rows = vec![base.clone()];
        for (k, v) in [
            ("pool", json!("raydium")),
            ("pool", Value::Null),
            ("mint", json!(1)),
            ("timestamp", json!(5.5)),
            ("block", Value::Null),
            ("quoteMint", json!("Q")),
            ("decimals", json!(300)),
            ("breakdown", json!([])),
            ("breakdown", Value::Null),
        ] {
            let mut r = base.clone();
            r[k] = v;
            rows.push(r);
        }
        rows.push(json!({"pool":"pump","action":"create","initialBuy":"1"}));
        rows.push(json!({"pool":"pump","action":"create","initialBuy":"0"}));
        rows.push(json!({"pool":"other","action":"create","initialBuy":"x","breakdown":[{}]}));
        let mut r = base.clone();
        r["quoteMint"] = json!("Q");
        r["quoteDecimals"] = json!(9);
        rows.push(r);
        for r in &rows {
            let mut out = Vec::new();
            assert_eq!(rejected_ops(r), row_ops(r, &mut out).skipped_ops, "{r}");
        }
        let mut out = Vec::new();
        assert_eq!(row_ops(&base, &mut out).skipped_ops, 4);
        assert_eq!(out.len(), 1);
    }

    /// Liquidity operations (PumpSwap deposits and withdrawals) are pool
    /// events, never rejected: alone in their row, beside a trade, or in a
    /// row that cannot be read at all. A garbled buy still is.
    #[test]
    fn liquidity_operations_are_not_rejected() {
        use serde_json::json;
        let row = |action: &str, ops: Value| {
            json!({"pool":"pump-amm","mint":"M","timestamp":5,"block":1,
                "quoteMint":SOL_MINT,"decimals":6,"action":action,"breakdown":ops})
        };
        let add = json!({"action":"add","tokenAmount":"1000","quoteAmount":"2.5"});
        let remove = json!({"action":"remove","tokenAmount":"900","quoteAmount":"2"});
        let buy = json!({"action":"buy","tokenAmount":"3","quoteAmount":"0.25"});
        let garbled = json!({"action":"buy","tokenAmount":"1.0000001","quoteAmount":"0.1"});
        let mut unknown_pool = row("remove", json!([remove, garbled]));
        unknown_pool["pool"] = "raydium".into();
        for (r, rejected, kept) in [
            (row("add", json!([add])), 0, 0),
            (row("remove", json!([remove])), 0, 0),
            (row("buy", json!([buy, add])), 0, 1),
            (row("buy", json!([garbled, remove])), 1, 0),
            (unknown_pool, 1, 0),
        ] {
            let mut out = Vec::new();
            assert_eq!(row_ops(&r, &mut out).skipped_ops, rejected, "{r}");
            assert_eq!(rejected_ops(&r), rejected, "{r}");
            assert_eq!(out.len(), kept, "{r}");
        }
    }

    #[test]
    fn a_huge_fee_rate_gives_no_bps_instead_of_overflowing() {
        let row = serde_json::json!({"poolFeeRate": "1e36", "solRouteFeeRate": 0.0125});
        let m = super::row_market(&row, "pump-amm", 6, 9);
        assert!(m["poolFeeBps"].is_null());
        assert_eq!(m["routeFeeBps"], "125");
    }

    fn example() -> Value {
        let d: Value = serde_json::from_str(
            &std::fs::read_to_string("audits/pumpapi/examples-2026-10-14-00.json").unwrap(),
        )
        .unwrap();
        d["multiple_breakdown"].clone()
    }

    #[test]
    fn multi_op_row_counts_each_operation_not_net() {
        // The provider's amounts (a row of 2026-10-14, before the real-amount
        // rule; `row_ops` converts each operation on its own).
        let mut v = Vec::new();
        let o = row_ops_provider(&example(), &mut v);
        assert_eq!(o.skipped_ops, 0);
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].side, Side::Buy);
        assert_eq!(v[0].quote_raw, 5_677_595_567);
        assert_eq!(v[1].side, Side::Sell);
        assert_eq!(v[1].quote_raw, 5_650_000_000);
        // brut 11.327595567 SOL, jamais le net top-level 0.027595567
        assert_eq!(v[0].quote_raw + v[1].quote_raw, 11_327_595_567);
        assert_eq!(v[0].token_raw, 5_657_486_472_431);
        assert_eq!(v[0].protocol, "pump-amm");
        assert!(v[0].price_sol.is_none() && v[0].usd_micro.is_none());
        assert!(v[0].price.is_some());
        assert_ne!(v[0].op_index, v[1].op_index);
        let mut real = Vec::new();
        row_ops(&example(), &mut real);
        assert_eq!(real.len(), 2);
        // An inverted pool: the buyer gets the tokens net of the token fee
        // (0.30 %), the SOL side is real already.
        assert_eq!(real[0].token_raw, 5_657_486_472_431 - 16_972_459_419);
        assert_eq!(
            (real[0].quote_raw, real[1].quote_raw, real[1].token_raw),
            (v[0].quote_raw, v[1].quote_raw, v[1].token_raw)
        );
    }

    #[test]
    fn usd_only_from_quote_price_usd() {
        let mut r = example();
        r["priceSol"] = serde_json::from_str("0.000001").unwrap();
        r["priceUsd"] = serde_json::from_str("0.0002").unwrap();
        let mut v = Vec::new();
        row_ops(&r, &mut v);
        assert_eq!(
            v[0].usd_micro, None,
            "no USD from a priceUsd/priceSol ratio"
        );
        assert_eq!(v[0].price_usd.as_deref(), Some("0.0002"));
        r["quotePriceUsd"] = serde_json::from_str("150.5").unwrap();
        r["quotePriceSol"] = serde_json::from_str("0.00675").unwrap();
        v.clear();
        row_ops(&r, &mut v);
        // 5.677595567 * 150.5 = 854.478132833...
        assert_eq!(v[0].usd_micro, Some(854_478_133));
        assert_eq!(v[0].quote_price_sol.as_deref(), Some("0.00675"));
    }

    #[test]
    fn a_withdrawal_after_a_trade_in_its_breakdown_stays_a_remove() {
        use funrun_proto::columns::market_flags as mf;
        let row = serde_json::json!({
            "action": "changeLiquidity",
            "pool": "pump-amm",
            "breakdown": [
                {"action": "buy", "trader": "B", "tokenAmount": 10.0, "quoteAmount": 1.0},
                {"action": "changeLiquidity", "trader": "L", "tokenChange": -5.0, "quoteChange": -0.5}
            ]
        });
        assert_eq!(pool_event_code(&row), Some(mf::EVENT_REMOVE));
        assert_eq!(event_total(&row, 0, 1), (Some("L"), 5, 5));
        let other = serde_json::json!({"action": "remove", "breakdown": [{"action": "remove", "trader": "R", "tokenAmount": 3, "quoteAmount": 0.2}]});
        assert_eq!(event_total(&other, 0, 1), (Some("R"), 3, 2));
    }

    #[test]
    fn a_liquidity_event_reports_the_total_of_its_operations() {
        use funrun_proto::columns::market_flags as mf;
        // A Meteora DAMM v2 zap: two deposits by one provider, beside a swap.
        let zap = serde_json::json!({
            "action": "changeLiquidity",
            "breakdown": [
                {"action": "changeLiquidity", "trader": "L", "tokenChange": 10, "quoteChange": 0},
                {"action": "sell", "trader": "L", "tokenAmount": 7, "quoteAmount": 0.5},
                {"action": "changeLiquidity", "trader": "L", "tokenChange": 4, "quoteChange": 0.3}
            ]
        });
        assert_eq!(pool_event_code(&zap), Some(mf::EVENT_ADD));
        assert_eq!(event_total(&zap, 0, 1), (Some("L"), 14, 3));
        // Two providers: no trader. The summed signs decide the kind.
        let mixed = serde_json::json!({
            "action": "changeLiquidity",
            "breakdown": [
                {"action": "changeLiquidity", "trader": "A", "tokenChange": 2, "quoteChange": 0.1},
                {"action": "changeLiquidity", "trader": "B", "tokenChange": -5, "quoteChange": -0.4}
            ]
        });
        assert_eq!(pool_event_code(&mixed), Some(mf::EVENT_REMOVE));
        assert_eq!(event_total(&mixed, 0, 1), (None, 3, 3));
        // Old rows: all operations of the row's action.
        let old = serde_json::json!({"action": "add", "breakdown": [
            {"action": "add", "trader": "A", "tokenAmount": 1, "quoteAmount": 0.1},
            {"action": "add", "trader": "A", "tokenAmount": 2, "quoteAmount": 0.2}]});
        assert_eq!(event_total(&old, 0, 1), (Some("A"), 3, 3));
        // Saturating, never wrapping.
        let huge = serde_json::json!({"action": "add", "breakdown": [
            {"action": "add", "tokenAmount": 9e18, "quoteAmount": 0},
            {"action": "add", "tokenAmount": 9e18, "quoteAmount": 0}]});
        assert_eq!(event_total(&huge, 0, 0), (None, i64::MAX, 0));
        // Other events: the first operation.
        let migrate = serde_json::json!({"action": "migrate", "breakdown": [
            {"action": "migrate", "trader": "M", "tokenAmount": 1, "quoteAmount": 0},
            {"action": "buy", "trader": "X", "tokenAmount": 5, "quoteAmount": 0}]});
        assert_eq!(event_total(&migrate, 0, 0), (Some("M"), 1, 0));
    }

    #[test]
    fn raw_units_rejects_inexact() {
        assert_eq!(raw_units(&serde_json::from_str("1.5").unwrap(), 0), None);
        assert_eq!(
            raw_units(&serde_json::from_str("1.5").unwrap(), 1),
            Some(15)
        );
        assert_eq!(
            raw_units(&serde_json::from_str("2e3").unwrap(), 2),
            Some(200_000)
        );
    }

    #[test]
    fn meteora_dbc_and_damm_v2_rows_normalize() {
        let dbc = serde_json::json!({
            "action": "buy",
            "pool": "meteora-launchpad",
            "poolId": "Hu5EfJ8xs8CDP7mSw8YDT3gk29HxNVYqTBxc2bLFAoYn",
            "mint": "GtxT5esWhime2CYTw2WsLhAJ2ryuWgARbwew52hKn7Pi",
            "quoteMint": SOL_MINT,
            "txSigner": "7uEzQ6hP81BAM1xHP4kGQrkDMXwgdLxNcsNF2xJnctPy",
            "tokensInPool": 930_948_481.459_125_f64,
            "quoteInPool": 58.616_288_209_f64,
            "poolFeeRate": 0.0025,
            "solRouteFeeRate": 0.0025,
            "decimals": 6,
            "block": 472_733_902,
            "timestamp": 1_795_392_010_552_i64,
            "breakdown": [{
                "action": "buy",
                "trader": "7uEzQ6hP81BAM1xHP4kGQrkDMXwgdLxNcsNF2xJnctPy",
                "tokenAmount": 673_799.801_589_f64,
                "quoteAmount": 1.414_285_144_f64
            }]
        });
        let damm = serde_json::json!({
            "action": "sell",
            "pool": "meteora-damm-v2",
            "poolId": "GBL1kRWhBHR9TF6TnRdQ7hV4TQbgUA7Np8BbmZ91HamK",
            "mint": "GtxT5esWhime2CYTw2WsLhAJ2ryuWgARbwew52hKn7Pi",
            "quoteMint": SOL_MINT,
            "txSigner": "5AfCgunPhhDFNktZxAEF9kbFyzqBThKJsWjYmQC9yWp4",
            "tokensInPool": 26_481_546.274_453_f64,
            "quoteInPool": 68.852_019_999_f64,
            "poolFeeRate": 0.001,
            "solRouteFeeRate": 0.001,
            "decimals": 6,
            "block": 472_734_456,
            "timestamp": 1_795_392_131_168_i64,
            "breakdown": [{
                "action": "sell",
                "trader": "5AfCgunPhhDFNktZxAEF9kbFyzqBThKJsWjYmQC9yWp4",
                "tokenAmount": 1_000.0,
                "quoteAmount": 0.5
            }]
        });
        let mut out = Vec::new();
        assert_eq!(row_ops(&dbc, &mut out).skipped_ops, 0);
        assert_eq!(row_ops(&damm, &mut out).skipped_ops, 0);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].protocol, "meteora-launchpad");
        assert_eq!(out[0].side, Side::Buy);
        assert_eq!(out[0].token_raw, 673_799_801_589);
        assert_eq!(out[0].quote_raw, 1_414_285_144);
        assert_eq!(out[1].protocol, "meteora-damm-v2");
        assert_eq!(out[1].side, Side::Sell);
        assert_eq!(out[1].token_raw, 1_000_000_000);
        assert_eq!(out[1].quote_raw, 500_000_000);
        let item0 = crate::serve::query::operation(&out[0], 1, 1, "live");
        let item1 = crate::serve::query::operation(&out[1], 1, 2, "live");
        assert_eq!(item0["protocol"], "meteora-dbc");
        assert_eq!(item1["protocol"], "meteora-damm-v2");
    }
}
