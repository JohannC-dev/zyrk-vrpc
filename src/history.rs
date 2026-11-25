//! Provider-independent domain rules for the THP2 history: reversible row
//! reduction, wallet attribution and exact per-minute aggregates.
//!
//! Wallet attribution rules (no guessing):
//! * an operation of `breakdown` is attributed to its `trader`, never to `txSigner`;
//! * `txSigner` gets the separate role `SIGNER` (router/payer, not necessarily the actor);
//! * an operation without a string `trader` is counted as non-attributable;
//! * a `create` without breakdown but with a non-zero `initialBuy` is non-attributable
//!   (the buyer is not stated by the provider row);
//! * the quote currency is the row `quoteMint` (never converted to another
//!   currency); amounts follow the one real-amount rule (`serve::amounts`).
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub const SIG: usize = 64;
/// Key added to a breakdown operation when some of its fields equal the row's.
pub const ELIDED: &str = "~";
// (operation field, row field, mask bit)
const ELISIONS: [(&str, &str, u64); 4] = [
    ("trader", "txSigner", 1),
    ("action", "action", 2),
    ("quoteAmount", "quoteAmount", 4),
    ("tokenAmount", "tokenAmount", 8),
];

pub const ROLE_BUY: u8 = 1;
pub const ROLE_SELL: u8 = 2;
pub const ROLE_OTHER_OP: u8 = 4; // add/remove/other operation by this trader
pub const ROLE_SIGNER: u8 = 8;

/// Removes the signature (returned as raw bytes) and fields of breakdown
/// operations that repeat the row. `expand` restores the exact same value.
pub fn reduce(mut row: Value) -> Result<(Value, [u8; SIG])> {
    let mut sig = [0u8; SIG];
    let object = row.as_object_mut().context("row is not an object")?;
    if let Some(Value::String(s)) = object.get("signature")
        && let Ok(raw) = bs58::decode(s).into_vec()
        && raw.len() == SIG
        && raw.iter().any(|b| *b != 0)
        && bs58::encode(&raw).into_string() == *s
    {
        sig.copy_from_slice(&raw);
        object.remove("signature");
    }
    let parent: Map<String, Value> = ELISIONS
        .iter()
        .filter_map(|(_, p, _)| object.get(*p).map(|v| (p.to_string(), v.clone())))
        .collect();
    if let Some(Value::Array(ops)) = object.get_mut("breakdown") {
        for op in ops {
            let Value::Object(op) = op else { continue };
            ensure!(
                !op.contains_key(ELIDED),
                "breakdown already uses reserved key"
            );
            let mut mask = 0u64;
            for (field, p, bit) in ELISIONS {
                if op.get(field).is_some() && op.get(field) == parent.get(p) {
                    op.remove(field);
                    mask |= bit;
                }
            }
            if mask != 0 {
                op.insert(ELIDED.into(), mask.into());
            }
        }
    }
    Ok((row, sig))
}

pub fn expand(mut row: Value, sig: &[u8]) -> Result<Value> {
    ensure!(sig.len() == SIG, "signature width");
    let object = row.as_object_mut().context("row is not an object")?;
    if sig.iter().any(|b| *b != 0) {
        ensure!(!object.contains_key("signature"), "duplicate signature");
        object.insert("signature".into(), bs58::encode(sig).into_string().into());
    }
    let parent: Map<String, Value> = ELISIONS
        .iter()
        .filter_map(|(_, p, _)| object.get(*p).map(|v| (p.to_string(), v.clone())))
        .collect();
    if let Some(Value::Array(ops)) = object.get_mut("breakdown") {
        for op in ops {
            let Value::Object(op) = op else { continue };
            let Some(mask) = op.remove(ELIDED) else {
                continue;
            };
            let mask = mask.as_u64().context("elision mask")?;
            ensure!(mask != 0 && mask < 16, "elision mask");
            for (field, p, bit) in ELISIONS {
                if mask & bit != 0 {
                    let v = parent.get(p).context("elided field without row value")?;
                    ensure!(
                        op.insert(field.into(), v.clone()).is_none(),
                        "elided field present"
                    );
                }
            }
        }
    }
    Ok(row)
}

/// Grouping key of a row: the mint string, empty for `mint` null/absent
/// (fee distributions are not tied to one token).
pub fn mint_key(row: &Value) -> &str {
    row.get("mint").and_then(Value::as_str).unwrap_or("")
}

/// Binary key for an address-like string: 32 raw bytes when it is exact base58,
/// otherwise its UTF-8 bytes (kept distinct by length).
pub fn address_key(s: &str) -> Vec<u8> {
    match bs58::decode(s).into_vec() {
        Ok(v) if v.len() == 32 && bs58::encode(&v).into_string() == s => v,
        _ => s.as_bytes().to_vec(),
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unattributed {
    pub ops_without_trader: u64,
    pub create_initial_buy_without_breakdown: u64,
}

/// Wallet roles of one (original or expanded) row.
pub fn wallet_roles(row: &Value, out: &mut Vec<(String, u8)>, missing: &mut Unattributed) {
    out.clear();
    if let Some(s) = row.get("txSigner").and_then(Value::as_str) {
        out.push((s.to_owned(), ROLE_SIGNER));
    }
    match row.get("breakdown").and_then(Value::as_array) {
        Some(ops) => {
            for op in ops {
                let Some(trader) = op.get("trader").and_then(Value::as_str) else {
                    missing.ops_without_trader += 1;
                    continue;
                };
                let role = match op.get("action").and_then(Value::as_str) {
                    Some("buy") => ROLE_BUY,
                    Some("sell") => ROLE_SELL,
                    _ => ROLE_OTHER_OP,
                };
                out.push((trader.to_owned(), role));
            }
        }
        None => {
            let ib = row.get("initialBuy").and_then(dec);
            if row.get("action").and_then(Value::as_str) == Some("create")
                && ib.is_some_and(|(n, _)| n != 0)
            {
                missing.create_initial_buy_without_breakdown += 1;
            }
        }
    }
}

/// Exact decimal of a JSON number or numeric string: (mantissa, scale).
/// Accepts exponents; rejects values that do not fit i128 at scale <= 30.
pub fn dec(v: &Value) -> Option<(i128, u32)> {
    let s = match v {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => return None,
    };
    let (body, exp) = match s.find(['e', 'E']) {
        Some(i) => (&s[..i], s[i + 1..].parse::<i32>().ok()?),
        None => (&s[..], 0),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let digits = format!("{int}{frac}");
    let mut n: i128 = digits.parse().ok()?;
    let mut scale = frac.len() as i32 - exp;
    while scale < 0 {
        n = n.checked_mul(10)?;
        scale += 1;
    }
    (scale <= 30).then_some((n, scale as u32))
}

fn rescale(n: i128, from: u32, to: u32) -> Option<i128> {
    n.checked_mul(10i128.checked_pow(to.checked_sub(from)?)?)
}
fn to_f64(n: i128, scale: u32) -> f64 {
    n as f64 / 10f64.powi(scale as i32)
}

/// Exact volumes are stored at scale `AGG_SCALE`; the series records the
/// largest input scale so serialization stays exact and compact.
pub const AGG_SCALE: u32 = 18;

#[derive(Debug, Clone, PartialEq)]
pub struct Candle {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub buys: u64,
    pub sells: u64,
    pub buy_quote: i128,
    pub sell_quote: i128,
    pub buy_token: i128,
    pub sell_token: i128,
}

/// Minute series of one (pool, quote mint) of one mint.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Series {
    pub quote_scale: u32,
    pub token_scale: u32,
    pub minutes: BTreeMap<u32, Candle>,
}

#[derive(Default, Debug, Clone, PartialEq)]
pub struct Curves {
    /// (poolId or pool, quoteMint) -> series
    pub series: BTreeMap<(String, String), Series>,
    /// operations whose amounts could not be read exactly
    pub skipped_ops: u64,
}

impl Curves {
    /// Adds the buy/sell operations of one row (provider order, not chain order).
    pub fn add_row(&mut self, row: &Value) {
        let Some(ops) = row.get("breakdown").and_then(Value::as_array) else {
            return;
        };
        let Some(ts) = row.get("timestamp").and_then(Value::as_u64) else {
            self.skipped_ops += ops
                .iter()
                .filter(|op| {
                    !crate::serve::ops::pool_event_op(op.get("action").and_then(Value::as_str))
                })
                .count() as u64;
            return;
        };
        let pool = row
            .get("poolId")
            .or_else(|| row.get("pool"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let quote = row
            .get("quoteMint")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let minute = (ts / 60_000) as u32;
        // Rows sent before the real-amount rule: the amounts of their
        // normalized operations, converted (`serve::amounts`).
        let real = if crate::serve::amounts::legacy(ts as i64) {
            crate::serve::ops::row_amounts(row)
        } else {
            Vec::new()
        };
        for (i, op) in ops.iter().enumerate() {
            let buy = match op.get("action").and_then(Value::as_str) {
                Some("buy") => true,
                Some("sell") => false,
                _ => continue,
            };
            let (Some((mut q, mut qs)), Some((mut t, mut tsc))) = (
                op.get("quoteAmount").and_then(dec),
                op.get("tokenAmount").and_then(dec),
            ) else {
                self.skipped_ops += 1;
                continue;
            };
            if let Some(&(_, token, quote, dt, dq)) = real.iter().find(|o| o.0 as usize == i) {
                if rescale(q, qs, dq.into()) != Some(quote.into()) {
                    (q, qs) = (quote.into(), dq.into());
                }
                if rescale(t, tsc, dt.into()) != Some(token.into()) {
                    (t, tsc) = (token.into(), dt.into());
                }
            }
            let (Some(q18), Some(t18)) = (rescale(q, qs, AGG_SCALE), rescale(t, tsc, AGG_SCALE))
            else {
                self.skipped_ops += 1;
                continue;
            };
            let s = self
                .series
                .entry((pool.clone(), quote.clone()))
                .or_default();
            s.quote_scale = s.quote_scale.max(qs);
            s.token_scale = s.token_scale.max(tsc);
            let price = (t != 0).then(|| to_f64(q, qs) / to_f64(t, tsc));
            let c = s.minutes.entry(minute).or_insert(Candle {
                open: f64::NAN,
                high: f64::NAN,
                low: f64::NAN,
                close: f64::NAN,
                buys: 0,
                sells: 0,
                buy_quote: 0,
                sell_quote: 0,
                buy_token: 0,
                sell_token: 0,
            });
            if let Some(p) = price {
                if c.open.is_nan() {
                    c.open = p;
                }
                c.high = if c.high.is_nan() { p } else { c.high.max(p) };
                c.low = if c.low.is_nan() { p } else { c.low.min(p) };
                c.close = p;
            }
            if buy {
                c.buys += 1;
                c.buy_quote += q18;
                c.buy_token += t18;
            } else {
                c.sells += 1;
                c.sell_quote += q18;
                c.sell_token += t18;
            }
        }
    }

    /// Merges a later chunk (later hour) into this one, keeping provider order.
    pub fn merge(&mut self, later: Curves) {
        self.skipped_ops += later.skipped_ops;
        for (k, s) in later.series {
            let mine = self.series.entry(k).or_default();
            mine.quote_scale = mine.quote_scale.max(s.quote_scale);
            mine.token_scale = mine.token_scale.max(s.token_scale);
            for (m, c) in s.minutes {
                match mine.minutes.get_mut(&m) {
                    None => {
                        mine.minutes.insert(m, c);
                    }
                    Some(a) => merge_candle(a, c),
                }
            }
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        use crate::packed2::uint;
        let mut out = Vec::new();
        uint(&mut out, self.skipped_ops as u128);
        uint(&mut out, self.series.len() as u128);
        for ((pool, quote), s) in &self.series {
            for x in [pool, quote] {
                let k = address_key(x);
                uint(&mut out, k.len() as u128);
                out.extend(k);
            }
            uint(&mut out, s.quote_scale as u128);
            uint(&mut out, s.token_scale as u128);
            uint(&mut out, s.minutes.len() as u128);
            let div_q = 10i128.pow(AGG_SCALE - s.quote_scale);
            let div_t = 10i128.pow(AGG_SCALE - s.token_scale);
            let mut prev = 0u32;
            for (m, c) in &s.minutes {
                uint(&mut out, (m - prev) as u128);
                prev = *m;
                uint(&mut out, c.buys as u128);
                uint(&mut out, c.sells as u128);
                for (v, d) in [
                    (c.buy_quote, div_q),
                    (c.sell_quote, div_q),
                    (c.buy_token, div_t),
                    (c.sell_token, div_t),
                ] {
                    ensure!(v >= 0 && v % d == 0, "inexact or negative volume");
                    uint(&mut out, (v / d) as u128);
                }
                for p in [c.open, c.high, c.low, c.close] {
                    out.extend((p as f32).to_le_bytes());
                }
            }
        }
        Ok(zstd::stream::encode_all(out.as_slice(), 9)?)
    }

    pub fn decode(data: &[u8]) -> Result<Curves> {
        let raw = zstd::stream::decode_all(data)?;
        let mut r = Cursor { data: &raw };
        let mut c = Curves {
            skipped_ops: r.uint()? as u64,
            ..Default::default()
        };
        for _ in 0..r.uint()? {
            let mut names = [String::new(), String::new()];
            for n in &mut names {
                let len = r.uint()? as usize;
                let k = r.take(len)?;
                *n = if len == 32 {
                    bs58::encode(k).into_string()
                } else {
                    String::from_utf8(k.to_vec())?
                };
            }
            let mut s = Series {
                quote_scale: r.uint()? as u32,
                token_scale: r.uint()? as u32,
                minutes: BTreeMap::new(),
            };
            ensure!(
                s.quote_scale <= AGG_SCALE && s.token_scale <= AGG_SCALE,
                "scale"
            );
            let mul_q = 10i128.pow(AGG_SCALE - s.quote_scale);
            let mul_t = 10i128.pow(AGG_SCALE - s.token_scale);
            let mut m = 0u32;
            for _ in 0..r.uint()? {
                m += u32::try_from(r.uint()?)?;
                let buys = r.uint()? as u64;
                let sells = r.uint()? as u64;
                let mut v = [0i128; 4];
                for (i, x) in v.iter_mut().enumerate() {
                    *x = i128::try_from(r.uint()?)?
                        .checked_mul(if i < 2 { mul_q } else { mul_t })
                        .context("volume overflow")?;
                }
                let mut p = [0f64; 4];
                for x in &mut p {
                    *x = f32::from_le_bytes(r.take(4)?.try_into()?) as f64;
                }
                s.minutes.insert(
                    m,
                    Candle {
                        open: p[0],
                        high: p[1],
                        low: p[2],
                        close: p[3],
                        buys,
                        sells,
                        buy_quote: v[0],
                        sell_quote: v[1],
                        buy_token: v[2],
                        sell_token: v[3],
                    },
                );
            }
            c.series.insert((names[0].clone(), names[1].clone()), s);
        }
        ensure!(r.data.is_empty(), "trailing candle bytes");
        Ok(c)
    }
}

/// Combines a later candle of the same bucket into `a` (provider order).
pub fn merge_candle(a: &mut Candle, c: Candle) {
    if a.open.is_nan() {
        a.open = c.open;
    }
    if !c.close.is_nan() {
        a.close = c.close;
    }
    a.high = if a.high.is_nan() {
        c.high
    } else {
        a.high.max(c.high)
    };
    a.low = if a.low.is_nan() {
        c.low
    } else {
        a.low.min(c.low)
    };
    a.buys += c.buys;
    a.sells += c.sells;
    a.buy_quote += c.buy_quote;
    a.sell_quote += c.sell_quote;
    a.buy_token += c.buy_token;
    a.sell_token += c.sell_token;
}

pub struct Cursor<'a> {
    pub data: &'a [u8],
}
impl<'a> Cursor<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.data.len(), "truncated");
        let (a, b) = self.data.split_at(n);
        self.data = b;
        Ok(a)
    }
    pub fn uint(&mut self) -> Result<u128> {
        let mut n = 0u128;
        for shift in (0..=126).step_by(7) {
            let b = self.take(1)?[0];
            n |= ((b & 127) as u128) << shift;
            if b < 128 {
                return Ok(n);
            }
        }
        bail!("varint overflow")
    }
}

/// Exact decimal text of an integer at `scale` (for JSON output).
pub fn dec_text(n: i128, scale: u32) -> String {
    let neg = n < 0;
    let mut d = n.unsigned_abs().to_string();
    let s = scale as usize;
    if s > 0 {
        if d.len() <= s {
            d = format!("{}{}", "0".repeat(s + 1 - d.len()), d);
        }
        d.insert(d.len() - s, '.');
        let t = d.trim_end_matches('0').trim_end_matches('.').len();
        d.truncate(t);
    }
    if neg {
        d.insert(0, '-');
    }
    d
}

/// Restores a row from a signature sidecar of `prefix.len()` bytes per row.
/// With fewer than 64 bytes the full signature is not stored: the row gets
/// `signaturePrefix` (base58 of the stored bytes) instead of `signature`.
pub fn expand_stored(row: Value, prefix: &[u8]) -> Result<Value> {
    if prefix.len() == SIG {
        return expand(row, prefix);
    }
    let mut v = expand(row, &[0u8; SIG])?;
    if prefix.iter().any(|b| *b != 0) {
        let o = v.as_object_mut().context("row")?;
        ensure!(!o.contains_key(SIG_PREFIX), "reserved signaturePrefix key");
        o.insert(SIG_PREFIX.into(), bs58::encode(prefix).into_string().into());
    }
    Ok(v)
}
pub const SIG_PREFIX: &str = "signaturePrefix";

/// The value a store with `width`-byte signatures must restore for `row`.
pub fn as_stored(row: &Value, width: usize) -> Result<Value> {
    let (r, s) = reduce(row.clone())?;
    expand_stored(r, &s[..width])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reduce_expand_is_exact() -> Result<()> {
        let sig = bs58::encode([7u8; 64]).into_string();
        let rows = vec![
            json!({"signature": sig, "txSigner":"A","action":"buy","quoteAmount":0.10,"tokenAmount":5,
                   "breakdown":[{"trader":"A","action":"buy","quoteAmount":0.10,"tokenAmount":5},
                                {"trader":"B","action":"sell","quoteAmount":0.1,"tokenAmount":5}]}),
            json!({"signature":"not-base58-0OIl","breakdown":[{"x":1}, 3]}),
            json!({"action":"create","initialBuy":0.0}),
        ];
        for r in rows {
            let (reduced, s) = reduce(r.clone())?;
            assert_eq!(expand(reduced, &s)?, r);
        }
        let mut bad = json!({"breakdown":[{"~":1}]});
        assert!(reduce(bad.take()).is_err());
        Ok(())
    }

    #[test]
    fn roles_distinguish_trader_and_signer() {
        let row = json!({"txSigner":"R","action":"sell","breakdown":[
            {"trader":"A","action":"buy"},{"trader":"B","action":"sell"},{"action":"buy"}]});
        let mut out = Vec::new();
        let mut miss = Unattributed::default();
        wallet_roles(&row, &mut out, &mut miss);
        assert_eq!(
            out,
            vec![
                ("R".into(), ROLE_SIGNER),
                ("A".into(), ROLE_BUY),
                ("B".into(), ROLE_SELL)
            ]
        );
        assert_eq!(miss.ops_without_trader, 1);
        wallet_roles(
            &json!({"action":"create","initialBuy":1.5,"txSigner":"C"}),
            &mut out,
            &mut miss,
        );
        assert_eq!(miss.create_initial_buy_without_breakdown, 1);
    }

    #[test]
    fn curves_are_exact_and_roundtrip() -> Result<()> {
        let mut c = Curves::default();
        for (ts, a, q, t) in [
            (60_000u64, "buy", "0.1", "1000"),
            (60_500, "sell", "0.05", "400.5"),
            (120_000, "buy", "1E-9", "1"),
        ] {
            let row: Value = serde_json::from_str(&format!(
                r#"{{"timestamp":{ts},"poolId":"P","quoteMint":"Q","breakdown":[{{"action":"{a}","quoteAmount":{q},"tokenAmount":{t}}}]}}"#
            ))?;
            c.add_row(&row);
        }
        let s = &c.series[&("P".into(), "Q".into())];
        let m = &s.minutes[&1];
        assert_eq!(
            (m.buys, m.sells, m.buy_quote, m.sell_token),
            (1, 1, 100_000_000_000_000_000, 400_500_000_000_000_000_000)
        );
        assert_eq!(s.minutes[&2].buy_quote, 1_000_000_000);
        assert_eq!(Curves::decode(&c.encode()?)?.encode()?, c.encode()?);
        assert_eq!(dec_text(400_500_000_000_000_000_000, 18), "400.5");
        Ok(())
    }
}
