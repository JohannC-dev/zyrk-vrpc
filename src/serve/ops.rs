//! Normalisation d'une ligne fournisseur PumpAPI en opérations individuelles.
//!
//! Une ligne (transaction vue par le fournisseur) porte un `breakdown` d'opérations ;
//! seul ce breakdown sert aux volumes. Le montant net top-level d'une ligne
//! multi-opération n'est jamais utilisé.
use crate::history::dec;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

pub const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[repr(i64)]
pub enum Side {
    Buy = 0,
    Sell = 1,
}

/// Origine de collecte : `Live` (flux WS reçu en direct) ou `Catchup`
/// (archive, rattrapage). Les signaux globaux ignorent `Catchup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum Origin {
    Catchup = 0,
    Live = 1,
}

macro_rules! sql_enum {
    ($ty:ty, $($variant:path = $value:literal),+ $(,)?) => {
        impl rusqlite::types::ToSql for $ty {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok((*self as i64).into())
            }
        }
        impl rusqlite::types::FromSql for $ty {
            fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
                match value.as_i64()? {
                    $($value => Ok($variant),)+
                    _ => Err(rusqlite::types::FromSqlError::OutOfRange(value.as_i64()?)),
                }
            }
        }
    };
}
pub(crate) use sql_enum;
sql_enum!(Side, Side::Buy = 0, Side::Sell = 1);
sql_enum!(Origin, Origin::Catchup = 0, Origin::Live = 1);

#[derive(Debug, Clone, PartialEq)]
pub struct Op {
    /// Identité stable : 16 premiers octets de SHA-256 sur l'identité de contenu.
    pub id: [u8; 16],
    pub mint: String,
    pub pool_id: String,
    /// "pump" (courbe Pump.fun) ou "pump-amm" (PumpSwap).
    pub protocol: String,
    pub quote_mint: String,
    pub trader: Option<String>,
    pub side: Side,
    pub token_raw: i64,
    pub quote_raw: i64,
    pub decimals: u8,
    pub quote_decimals: u8,
    pub ts_ms: i64,
    pub slot: i64,
    pub op_index: u32,
    pub ops_in_row: u32,
    pub signature: String,
    pub provider_line: Option<i64>,
    pub received_ms: Option<i64>,
    /// Champs prix fournisseur conservés tels quels (texte décimal exact).
    pub price: Option<String>,
    pub price_sol: Option<String>,
    pub price_usd: Option<String>,
    pub quote_price_usd: Option<String>,
    /// Valorisation USD de l'opération = quoteAmount * quotePriceUsd (micro-USD),
    /// uniquement si quotePriceUsd est fourni. Jamais déduite d'un ratio.
    pub usd_micro: Option<i64>,
    pub origin: Origin,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RowOutcome {
    pub skipped_ops: u64,
    pub is_create: bool,
}

fn num_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if dec(&Value::String(s.clone())).is_some() => Some(s.clone()),
        _ => None,
    }
}

/// Montant décimal exact -> unités brutes entières à `decimals`, refusé si
/// la conversion n'est pas exacte ou ne tient pas sur i64.
pub fn raw_units(v: &Value, decimals: u8) -> Option<i64> {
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
    if r < 0 {
        return None;
    }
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

pub fn quote_decimals(row: &Value, quote_mint: &str) -> Option<u8> {
    if let Some(d) = row.get("quoteDecimals").and_then(Value::as_u64) {
        return u8::try_from(d).ok();
    }
    known_quote_decimals(quote_mint)
}

pub fn known_quote_decimals(quote_mint: &str) -> Option<u8> {
    match quote_mint {
        SOL_MINT => Some(9),
        USDC_MINT => Some(6),
        _ => None,
    }
}

pub fn op_identity(
    sig: &str,
    mint: &str,
    op_index: u32,
    side: Side,
    t: i64,
    q: i64,
    trader: &str,
) -> [u8; 16] {
    let mut h = Sha256::new();
    h.update(b"thop1\0");
    for part in [sig, mint, trader] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    h.update(op_index.to_le_bytes());
    h.update([side as u8]);
    h.update(t.to_le_bytes());
    h.update(q.to_le_bytes());
    let d = h.finalize();
    let mut id = [0u8; 16];
    id.copy_from_slice(&d[..16]);
    id
}

pub fn id_text(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn parse_id(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let mut id = [0u8; 16];
    for (i, b) in id.iter_mut().enumerate() {
        *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(id)
}

/// Opérations achat/vente d'une ligne. Une signature complète est requise :
/// sans elle l'identité stable et la vérification de finalité sont impossibles.
pub fn row_ops(row: &Value, origin: Origin, out: &mut Vec<Op>) -> RowOutcome {
    let mut o = RowOutcome {
        is_create: row.get("action").and_then(Value::as_str) == Some("create"),
        ..Default::default()
    };
    let ops = row.get("breakdown").and_then(Value::as_array);
    let n = ops.map_or(0, |v| v.len()) as u64;
    let protocol = match row.get("pool").and_then(Value::as_str) {
        Some(p @ ("pump" | "pump-amm")) => p.to_owned(),
        _ => {
            o.skipped_ops = n;
            return o;
        }
    };
    let (Some(ops), Some(mint), Some(sig), Some(ts), Some(slot), Some(quote)) = (
        ops,
        row.get("mint").and_then(Value::as_str),
        row.get("signature").and_then(Value::as_str),
        row.get("timestamp").and_then(Value::as_i64),
        row.get("block").and_then(Value::as_i64),
        row.get("quoteMint").and_then(Value::as_str),
    ) else {
        o.skipped_ops = n;
        return o;
    };
    let (Some(dec_t), Some(dec_q)) = (
        row.get("decimals")
            .and_then(Value::as_u64)
            .and_then(|d| u8::try_from(d).ok()),
        quote_decimals(row, quote),
    ) else {
        o.skipped_ops = n;
        return o;
    };
    let pool_id = row
        .get("poolId")
        .and_then(Value::as_str)
        .unwrap_or(&protocol)
        .to_owned();
    let qpu = row
        .get("quotePriceUsd")
        .filter(|v| dec(v).is_some_and(|x| x.0 > 0));
    for (i, op) in ops.iter().enumerate() {
        let side = match op.get("action").and_then(Value::as_str) {
            Some("buy") => Side::Buy,
            Some("sell") => Side::Sell,
            _ => {
                o.skipped_ops += 1;
                continue;
            }
        };
        let (Some(t), Some(q)) = (
            op.get("tokenAmount").and_then(|v| raw_units(v, dec_t)),
            op.get("quoteAmount").and_then(|v| raw_units(v, dec_q)),
        ) else {
            o.skipped_ops += 1;
            continue;
        };
        let trader = op.get("trader").and_then(Value::as_str).map(str::to_owned);
        out.push(Op {
            id: op_identity(
                sig,
                mint,
                i as u32,
                side,
                t,
                q,
                trader.as_deref().unwrap_or(""),
            ),
            mint: mint.to_owned(),
            pool_id: pool_id.clone(),
            protocol: protocol.clone(),
            quote_mint: quote.to_owned(),
            trader,
            side,
            token_raw: t,
            quote_raw: q,
            decimals: dec_t,
            quote_decimals: dec_q,
            ts_ms: ts,
            slot,
            op_index: i as u32,
            ops_in_row: ops.len() as u32,
            signature: sig.to_owned(),
            provider_line: row
                .get("_liveLine")
                .or_else(|| row.get("_archiveLine"))
                .and_then(Value::as_i64),
            received_ms: row.get("_receivedMs").and_then(Value::as_i64),
            price: num_text(row.get("price")),
            price_sol: num_text(row.get("priceSol")),
            price_usd: num_text(row.get("priceUsd")),
            quote_price_usd: num_text(row.get("quotePriceUsd")),
            usd_micro: qpu.and_then(|p| mul_micro(op.get("quoteAmount")?, p)),
            origin,
        });
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example() -> Value {
        let d: Value = serde_json::from_str(
            &std::fs::read_to_string("audits/pumpapi/examples-2026-10-14-00.json").unwrap(),
        )
        .unwrap();
        d["multiple_breakdown"].clone()
    }

    #[test]
    fn multi_op_row_counts_each_operation_not_net() {
        let mut v = Vec::new();
        let o = row_ops(&example(), Origin::Catchup, &mut v);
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
        assert_ne!(v[0].id, v[1].id);
    }

    #[test]
    fn identity_is_stable_across_reimport() {
        let (mut a, mut b) = (Vec::new(), Vec::new());
        row_ops(&example(), Origin::Live, &mut a);
        let mut r = example();
        r["_archiveLine"] = 99.into();
        row_ops(&r, Origin::Catchup, &mut b);
        assert_eq!(a[0].id, b[0].id);
    }

    #[test]
    fn usd_only_from_quote_price_usd() {
        let mut r = example();
        r["priceSol"] = serde_json::from_str("0.000001").unwrap();
        r["priceUsd"] = serde_json::from_str("0.0002").unwrap();
        let mut v = Vec::new();
        row_ops(&r, Origin::Live, &mut v);
        assert_eq!(
            v[0].usd_micro, None,
            "no USD from a priceUsd/priceSol ratio"
        );
        assert_eq!(v[0].price_usd.as_deref(), Some("0.0002"));
        r["quotePriceUsd"] = serde_json::from_str("150.5").unwrap();
        v.clear();
        row_ops(&r, Origin::Live, &mut v);
        // 5.677595567 * 150.5 = 854.478132833...
        assert_eq!(v[0].usd_micro, Some(854_478_133));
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
}
