//! Router hops: the token transfer between a trade's `trader` and the wallet
//! that really received (a buy) or gave (a sell) the tokens, derived from
//! the provider's per-transaction balances.
//!
//! A buy through a router program (e.g. `proVF4pMXVaYqmy4NjniPh4pqKNfMmsihgd4wdkCX3u`)
//! has the router's account as `trader` (the provider's `breakdown[].trader`,
//! kept as is: `crate::history` attribution rules), but the tokens end on
//! another wallet (usually the signer). Without the move between the two, a
//! balance computed from trades and transfers is wrong for both (the
//! signer's goes negative when it sells later).
//!
//! Provider rows carry the balances of the transaction's accounts by owner,
//! `preBalances` / `postBalances` = `{owner: {"sol": x, <mint>: amount}}`;
//! the projection drops them ([`crate::pumpapi::OMIT_PROJECTED`]), so the
//! hops are derived at projection time ([`apply`]), from one row alone (the
//! same in the live journal, the archive import and any later re-import: a
//! row always gives the same hops).
//!
//! Rules (one row, its `mint`, raw units at the row's `decimals`):
//! * the row needs `mint` (not SOL, wSOL, USDC, USDT), `decimals` and both
//!   balance objects; otherwise nothing;
//! * per trader of the row's `buy` / `sell` operations: expected change
//!   `exp` = Σ buys − Σ sells (`tokenAmount`); a trader with buys and sells,
//!   or another operation (liquidity, migration…) in the row, is skipped;
//! * the trader's observed change `obs` (post − pre; an owner listed on one
//!   side only counts 0 on the other; a mint missing under a listed owner is
//!   0). A trader listed on neither side is skipped (no balance known);
//! * `d = exp − obs`: what the trader passed on. `|d| ≤ tol(|exp|)`: the
//!   trader kept its tokens, nothing to do. `d` must have the sign of `exp`
//!   and `|d| ≤ |exp| + tol` (otherwise the trader moved other tokens too:
//!   skipped);
//! * candidates: the other owners of the balances with a non-zero change,
//!   neither a trader of the row, the pool (`poolId`) nor a protocol
//!   authority ([`crate::transfers::EXCLUDED_HOLDER_AUTHORITIES`]), whose
//!   change is within `tol(|d|)` of `d` (a buy: tokens received, a sell:
//!   tokens given). Exactly one, and it is the row's `txSigner`: the hop;
//!   none, several or another owner (a vault of another pool or DEX of the
//!   same transaction): skipped. An owner claimed by two traders of the
//!   row: both skipped;
//! * the hop moves the owner's observed change (exact on chain): trader →
//!   owner for a buy, owner → trader for a sell; the operations of that
//!   trader get `recipient` (buy) or `source` (sell) = the owner.
//!
//! `tol(x) = 2 + ⌈x × fee⌉` raw units, `fee` = the row's `poolFeeRate`
//! (0 without): rows before the real-amount rule
//! ([`crate::serve::amounts::REAL_SINCE_MS`]) give a PumpSwap inverted
//! pool's buy before its token fee; 2 units absorb the float rounding of
//! the provider's balances.
//!
//! A transaction whose trades sit in several rows (arbitrage, multi-pool
//! routes) is judged row by row: the other rows' moves are not known, so the
//! uniqueness and sign rules leave it out unless one row explains the
//! balances alone.
use crate::history::dec;
use crate::transfers::{TransferRow, is_excluded_holder, is_excluded_transfer_mint};
use serde_json::{Map, Value};

/// `TransferRow::kind` of a hop.
pub const KIND: &str = "routerHop";
/// Operation field: the owner that received the tokens of a buy.
pub const RECIPIENT: &str = "recipient";
/// Operation field: the owner that gave the tokens of a sell.
pub const SOURCE: &str = "source";

/// One hop found in a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hop {
    pub trader: String,
    pub owner: String,
    pub buy: bool,
    /// Raw units moved (the owner's observed change).
    pub raw: u128,
    /// Indexes of the trader's operations in `breakdown`.
    pub ops: Vec<usize>,
}

/// Exact decimal `v` in raw units at `decimals`, rounded half away from
/// zero (balances are floats: a 9-decimal amount above 2^53 raw units has
/// lost its last digits).
fn raw_round(v: &Value, decimals: u32) -> Option<i128> {
    let (n, scale) = dec(v)?;
    if scale <= decimals {
        n.checked_mul(10i128.checked_pow(decimals - scale)?)
    } else {
        let p = 10i128.checked_pow(scale - decimals)?;
        let q = n / p;
        let r = n % p;
        Some(if r.abs() * 2 >= p { q + r.signum() } else { q })
    }
}

/// `true` when `addr` holds a balance entry on either side.
fn listed(pre: &Map<String, Value>, post: &Map<String, Value>, addr: &str) -> bool {
    pre.contains_key(addr) || post.contains_key(addr)
}

fn balance(side: &Map<String, Value>, owner: &str, mint: &str, decimals: u32) -> Option<i128> {
    match side.get(owner) {
        None => Some(0),
        Some(o) => match o.get(mint) {
            None | Some(Value::Null) => Some(0),
            Some(v) => raw_round(v, decimals),
        },
    }
}

/// Owner's change in `mint` (`None`: an amount that is not a number).
fn change(
    pre: &Map<String, Value>,
    post: &Map<String, Value>,
    owner: &str,
    mint: &str,
    decimals: u32,
) -> Option<i128> {
    Some(balance(post, owner, mint, decimals)? - balance(pre, owner, mint, decimals)?)
}

/// `2 + ⌈x × bps / 10 000⌉`.
fn tol(x: i128, bps: u32) -> i128 {
    2 + (x.unsigned_abs() * u128::from(bps)).div_ceil(10_000) as i128
}

/// The hops of a raw provider row (read only).
pub fn find(row: &Value) -> Vec<Hop> {
    row.as_object().map(find_map).unwrap_or_default()
}

/// [`find`] on the row's object.
pub fn find_map(row: &Map<String, Value>) -> Vec<Hop> {
    let mut out = Vec::new();
    let Some(mint) = row
        .get("mint")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty() && !is_excluded_transfer_mint(m))
    else {
        return out;
    };
    let Some(decimals) = row
        .get("decimals")
        .and_then(Value::as_u64)
        .filter(|d| *d <= 18)
        .map(|d| d as u32)
    else {
        return out;
    };
    let (Some(pre), Some(post)) = (
        row.get("preBalances").and_then(Value::as_object),
        row.get("postBalances").and_then(Value::as_object),
    ) else {
        return out;
    };
    let Some(ops) = row.get("breakdown").and_then(Value::as_array) else {
        return out;
    };
    // trader -> (Σ buys, Σ sells, op indexes, usable)
    let mut traders: Vec<(&str, i128, i128, Vec<usize>, bool)> = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        let Some(t) = op.get("trader").and_then(Value::as_str) else {
            continue;
        };
        let k = match traders.iter().position(|x| x.0 == t) {
            Some(k) => k,
            None => {
                traders.push((t, 0, 0, Vec::new(), true));
                traders.len() - 1
            }
        };
        let e = &mut traders[k];
        let amount = op
            .get("tokenAmount")
            .and_then(|v| raw_round(v, decimals))
            .filter(|n| *n >= 0);
        match (op.get("action").and_then(Value::as_str), amount) {
            (Some("buy"), Some(n)) => e.1 += n,
            (Some("sell"), Some(n)) => e.2 += n,
            _ => e.4 = false,
        }
        e.3.push(i);
    }
    let bps = row
        .get("poolFeeRate")
        .and_then(dec)
        .and_then(|(n, s)| crate::serve::amounts::fee_bps(n, s))
        .unwrap_or(0);
    let pool = row.get("poolId").and_then(Value::as_str);
    let Some(signer) = row
        .get("txSigner")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return out;
    };
    let signer = Some(signer);
    let is_trader = |a: &str| traders.iter().any(|t| t.0 == a);
    for (t, buys, sells, idx, usable) in &traders {
        if !usable || (*buys > 0 && *sells > 0) || !listed(pre, post, t) {
            continue;
        }
        let exp = buys - sells;
        let Some(obs) = change(pre, post, t, mint, decimals) else {
            continue;
        };
        let d = exp - obs;
        if d.abs() <= tol(exp, bps)
            || d.signum() != exp.signum()
            || d.abs() > exp.abs() + tol(exp, bps)
        {
            continue;
        }
        let window = tol(d, bps);
        let mut found: Option<(&str, i128)> = None;
        let mut several = false;
        for owner in pre
            .keys()
            .chain(post.keys().filter(|k| !pre.contains_key(*k)))
        {
            if is_trader(owner) || Some(owner.as_str()) == pool || is_excluded_holder(owner) {
                continue;
            }
            let Some(c) = change(pre, post, owner, mint, decimals) else {
                continue;
            };
            if c == 0 || c.signum() != d.signum() || (c - d).abs() > window {
                continue;
            }
            if found.is_some() {
                several = true;
            }
            found = Some((owner, c));
        }
        // The real wallet is the signer (measured: always); another owner
        // with the amount is a vault of another pool or DEX of the same
        // transaction (a multi-row route), never named.
        if let (Some((owner, c)), false) = (found, several)
            && Some(owner) == signer
        {
            out.push(Hop {
                trader: (*t).to_owned(),
                owner: owner.to_owned(),
                buy: exp > 0,
                raw: c.unsigned_abs(),
                ops: idx.clone(),
            });
        }
    }
    // An owner claimed twice: none of its claims.
    let claimed = |o: &str| out.iter().filter(|h| h.owner == o).count();
    let keep: Vec<bool> = out.iter().map(|h| claimed(&h.owner) == 1).collect();
    let mut k = keep.into_iter();
    out.retain(|_| k.next().unwrap());
    out
}

/// [`find`], then marks the operations (`recipient` / `source`) of each hop
/// and returns its transfer (`kind` [`KIND`]). Call it on the raw provider
/// row before the projection drops the balances.
pub fn apply(row: &mut Value) -> Vec<TransferRow> {
    row.as_object_mut().map(apply_map).unwrap_or_default()
}

/// [`apply`] on the row's object. A field the provider would send itself
/// under the same name is kept as sent.
pub fn apply_map(row: &mut Map<String, Value>) -> Vec<TransferRow> {
    let hops = find_map(row);
    if hops.is_empty() {
        return Vec::new();
    }
    let decimals = row.get("decimals").and_then(Value::as_u64).unwrap_or(0) as u32;
    let mint = row
        .get("mint")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let slot = row.get("block").and_then(Value::as_u64);
    let time_ms = row.get("timestamp").and_then(Value::as_i64);
    let s = |k: &str| {
        row.get(k)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let (signer, signature) = (s("txSigner"), s("signature"));
    let mut out = Vec::with_capacity(hops.len());
    if let Some(ops) = row.get_mut("breakdown").and_then(Value::as_array_mut) {
        for h in &hops {
            let field = if h.buy { RECIPIENT } else { SOURCE };
            for &i in &h.ops {
                if let Some(op) = ops.get_mut(i).and_then(Value::as_object_mut) {
                    op.entry(field).or_insert_with(|| h.owner.clone().into());
                }
            }
        }
    }
    let (Some(slot), Some(time_ms)) = (slot, time_ms) else {
        return out;
    };
    for h in hops {
        let (from, to) = if h.buy {
            (h.trader, h.owner)
        } else {
            (h.owner, h.trader)
        };
        out.push(TransferRow {
            slot,
            time_ms,
            mint: mint.clone(),
            from,
            to,
            amount: crate::history::dec_text(h.raw as i128, decimals),
            signer: signer.clone(),
            signature: signature.clone(),
            kind: Some(KIND.to_owned()),
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ROUTER: &str = "ARu4n5mFdZogZAravu7CcizaojWnS6oqka37gdLT5SZn";
    const SIGNER: &str = "44gphomgwHFbjcMLdP2T8RjaDp4RaAHvFnom9cUURs63";
    const POOL: &str = "Pool111111111111111111111111111111111111111";
    const MINT: &str = "9qpMaJoJL9C8a4JbDLcykHDjQdd58e6VTys2RWUXpump";

    fn row(action: &str, ops: Value, pre: Value, post: Value) -> Value {
        json!({"signature": "sig1", "action": action, "poolId": POOL, "mint": MINT,
            "txSigner": SIGNER, "decimals": 6, "block": 470342537, "timestamp": 1_795_000_000_000i64,
            "pool": "pump", "poolFeeRate": 0.0125, "tokenAmount": 100.0, "breakdown": ops,
            "preBalances": pre, "postBalances": post})
    }

    /// The customer's case: the router buys, the signer gets the tokens.
    #[test]
    fn a_router_buy_moves_the_tokens_to_the_signer() {
        let mut r = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 1234.567891, "quoteAmount": 0.1}]),
            json!({ROUTER: {"sol": 1.0, MINT: 0.0}, SIGNER: {"sol": 2.0}, POOL: {MINT: 5000.0}}),
            json!({ROUTER: {"sol": 1.0, MINT: 0.0}, SIGNER: {"sol": 1.9, MINT: 1234.567891},
                POOL: {MINT: 3765.432109}}),
        );
        let t = apply(&mut r);
        assert_eq!(t.len(), 1);
        assert_eq!(
            (t[0].from.as_str(), t[0].to.as_str(), t[0].amount.as_str()),
            (ROUTER, SIGNER, "1234.567891")
        );
        assert_eq!(t[0].kind.as_deref(), Some(KIND));
        assert_eq!(t[0].signature.as_deref(), Some("sig1"));
        assert_eq!(t[0].signer.as_deref(), Some(SIGNER));
        assert_eq!(t[0].slot, 470342537);
        assert_eq!(r["breakdown"][0][RECIPIENT], SIGNER);
        assert_eq!(r["breakdown"][0]["trader"], ROUTER);
        assert!(r["breakdown"][0].get(SOURCE).is_none());
    }

    #[test]
    fn a_router_sell_takes_the_tokens_from_the_owner() {
        let mut r = row(
            "sell",
            json!([{"action": "sell", "trader": ROUTER, "tokenAmount": 50, "quoteAmount": 0.1}]),
            json!({ROUTER: {MINT: 1.0}, SIGNER: {MINT: 80.0}}),
            json!({ROUTER: {MINT: 1.0}, SIGNER: {MINT: 30.0}}),
        );
        let t = apply(&mut r);
        assert_eq!(
            (t[0].from.as_str(), t[0].to.as_str(), t[0].amount.as_str()),
            (SIGNER, ROUTER, "50")
        );
        assert_eq!(r["breakdown"][0][SOURCE], SIGNER);
    }

    #[test]
    fn a_trader_that_keeps_its_tokens_has_no_hop() {
        let mut r = row(
            "buy",
            json!([{"action": "buy", "trader": SIGNER, "tokenAmount": 10, "quoteAmount": 0.1}]),
            json!({SIGNER: {MINT: 0.0}}),
            json!({SIGNER: {MINT: 10.000001}}),
        );
        assert!(apply(&mut r).is_empty());
        assert!(r["breakdown"][0].get(RECIPIENT).is_none());
    }

    #[test]
    fn missing_or_ambiguous_balances_give_nothing() {
        let ops =
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 10, "quoteAmount": 0.1}]);
        // No balances.
        let mut r = row("buy", ops.clone(), json!({}), json!({}));
        r.as_object_mut().unwrap().remove("preBalances");
        assert!(find(&r).is_empty());
        // The trader is listed on neither side.
        let r = row("buy", ops.clone(), json!({}), json!({SIGNER: {MINT: 10.0}}));
        assert!(find(&r).is_empty());
        // Two owners got the amount.
        let r = row(
            "buy",
            ops.clone(),
            json!({ROUTER: {}}),
            json!({ROUTER: {}, SIGNER: {MINT: 10.0}, "Other": {MINT: 10.0}}),
        );
        assert!(find(&r).is_empty());
        // Nobody got it (an arbitrage leg: the other leg is another row).
        let r = row("buy", ops.clone(), json!({ROUTER: {}}), json!({ROUTER: {}}));
        assert!(find(&r).is_empty());
        // The pool and a protocol authority are never recipients.
        let auth = crate::transfers::EXCLUDED_HOLDER_AUTHORITIES[0];
        let r = row(
            "buy",
            ops.clone(),
            json!({ROUTER: {}}),
            json!({ROUTER: {}, POOL: {MINT: 10.0}, auth: {MINT: 10.0}}),
        );
        assert!(find(&r).is_empty());
        // A buy and a sell of the same trader in the row.
        let r = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 10, "quoteAmount": 0.1},
                   {"action": "sell", "trader": ROUTER, "tokenAmount": 4, "quoteAmount": 0.1}]),
            json!({ROUTER: {}}),
            json!({ROUTER: {}, SIGNER: {MINT: 6.0}}),
        );
        assert!(find(&r).is_empty());
        // Not the trade's amount (other tokens moved).
        let r = row(
            "buy",
            ops,
            json!({ROUTER: {}}),
            json!({ROUTER: {}, SIGNER: {MINT: 9.0}}),
        );
        assert!(find(&r).is_empty());
    }

    /// Several operations of the router in one row: one hop of their total,
    /// every operation marked; the tolerance covers a fee kept in tokens.
    #[test]
    fn several_operations_of_one_router_make_one_hop() {
        let mut r = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 10, "quoteAmount": 0.1},
                   {"action": "buy", "trader": "Other1111", "tokenAmount": 3, "quoteAmount": 0.1},
                   {"action": "buy", "trader": ROUTER, "tokenAmount": 20, "quoteAmount": 0.2}]),
            json!({ROUTER: {}, "Other1111": {}}),
            // 0.0125 fee: 30 → 0.375 raw-unit tolerance... at 6 decimals
            // 30 tokens = 3e7 raw, tol = 2 + 375 000.
            json!({ROUTER: {MINT: 0.2}, "Other1111": {MINT: 3.0}, SIGNER: {MINT: 29.8}}),
        );
        let t = apply(&mut r);
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].amount, "29.8");
        assert_eq!(r["breakdown"][0][RECIPIENT], SIGNER);
        assert_eq!(r["breakdown"][2][RECIPIENT], SIGNER);
        assert!(r["breakdown"][1].get(RECIPIENT).is_none());
    }

    /// An arbitrage: the router buys in pool A, the tokens go straight to
    /// pool B's vault, and sells them there (two rows of one transaction).
    /// Neither row names the other pool's vault.
    #[test]
    fn a_route_through_two_pools_names_no_vault() {
        const POOL_B: &str = "PoolB11111111111111111111111111111111111111";
        let pre = json!({ROUTER: {MINT: 0.0}, POOL: {MINT: 5000.0}, POOL_B: {MINT: 7000.0},
            SIGNER: {"sol": 1.0}});
        let post = json!({ROUTER: {MINT: 0.0}, POOL: {MINT: 4900.0}, POOL_B: {MINT: 7100.0},
            SIGNER: {"sol": 1.1}});
        let mut a = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 100, "quoteAmount": 0.1}]),
            pre.clone(),
            post.clone(),
        );
        let mut b = row(
            "sell",
            json!([{"action": "sell", "trader": ROUTER, "tokenAmount": 100, "quoteAmount": 0.2}]),
            pre,
            post,
        );
        b["poolId"] = POOL_B.into();
        assert!(apply(&mut a).is_empty());
        assert!(apply(&mut b).is_empty());
        assert!(a["breakdown"][0].get(RECIPIENT).is_none());
        assert!(b["breakdown"][0].get(SOURCE).is_none());
    }

    /// A single router buy whose tokens are forwarded to another DEX's vault
    /// (not the signer): no field, no hop.
    #[test]
    fn a_buy_forwarded_to_another_dex_vault_names_nothing() {
        const VAULT: &str = "DexVau1t111111111111111111111111111111111111";
        let mut r = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 100, "quoteAmount": 0.1}]),
            json!({ROUTER: {MINT: 0.0}, POOL: {MINT: 5000.0}, VAULT: {MINT: 1.0}, SIGNER: {"sol": 1.0}}),
            json!({ROUTER: {MINT: 0.0}, POOL: {MINT: 4900.0}, VAULT: {MINT: 101.0}, SIGNER: {"sol": 0.9}}),
        );
        assert!(apply(&mut r).is_empty());
        assert!(r["breakdown"][0].get(RECIPIENT).is_none());
        // Without a signer: nothing either.
        let mut r = row(
            "buy",
            json!([{"action": "buy", "trader": ROUTER, "tokenAmount": 100, "quoteAmount": 0.1}]),
            json!({ROUTER: {MINT: 0.0}}),
            json!({ROUTER: {MINT: 0.0}, SIGNER: {MINT: 100.0}}),
        );
        r.as_object_mut().unwrap().remove("txSigner");
        assert!(apply(&mut r).is_empty());
    }

    #[test]
    fn floats_round_to_raw_units() {
        assert_eq!(raw_round(&json!(1.0000005), 6), Some(1_000_001));
        assert_eq!(raw_round(&json!(-1.0000005), 6), Some(-1_000_001));
        assert_eq!(raw_round(&json!(4.670293), 6), Some(4_670_293));
        assert_eq!(raw_round(&json!(1.2e-5), 6), Some(12));
    }
}
