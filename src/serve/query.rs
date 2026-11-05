//! Requêtes publiables (opérations vérifiées uniquement) avec curseurs stables.
//!
//! Ordre stable = ordre canonique `ord` (slot, index d'événement du décodeur),
//! attribué à la vérification et jamais modifié. Un curseur est opaque et
//! versionné ; il ne dépend ni de l'heure physique ni du bloc THP2, donc une
//! réparation qui réimporte une heure ne le change pas (identité de contenu).
use super::db::{Finality, now_ms};
use super::ops::{Origin, SOL_MINT, Side, id_text, known_quote_decimals};
use crate::history::dec;
use anyhow::{Result, bail};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use rusqlite::{Connection, OptionalExtension, Row, named_params, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashMap;

pub const MAX_LIMIT: i64 = 1000;
pub const DEFAULT_LIMIT: i64 = 100;
pub const MAX_WINDOW_MS: i64 = 31 * 86_400_000;

/// Erreur métier transmise telle quelle à Phoenix (code HTTP + code stable).
#[derive(Debug)]
pub struct ApiError {
    pub status: u16,
    pub code: &'static str,
    pub detail: Value,
}
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.status, self.code)
    }
}
impl std::error::Error for ApiError {}

pub fn api_err(status: u16, code: &'static str, detail: Value) -> anyhow::Error {
    ApiError {
        status,
        code,
        detail,
    }
    .into()
}

pub type Params = HashMap<String, String>;

fn p_i64(p: &Params, k: &str) -> Result<Option<i64>> {
    match p.get(k) {
        None => Ok(None),
        Some(v) => v
            .parse()
            .map(Some)
            .map_err(|_| api_err(400, "invalid_parameter", json!({"parameter": k}))),
    }
}
fn p_bool(p: &Params, k: &str) -> bool {
    matches!(p.get(k).map(String::as_str), Some("1" | "true"))
}
fn limit(p: &Params) -> Result<i64> {
    let l = p_i64(p, "limit")?.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&l) {
        bail!(api_err(400, "invalid_limit", json!({"max": MAX_LIMIT})));
    }
    Ok(l)
}

fn enc_cursor(parts: &[String]) -> String {
    B64.encode(format!("v1|{}", parts.join("|")))
}
fn dec_cursor(p: &Params, n: usize) -> Result<Option<Vec<String>>> {
    let Some(c) = p.get("cursor") else {
        return Ok(None);
    };
    let bad = || api_err(400, "invalid_cursor", json!({}));
    let s = String::from_utf8(B64.decode(c).map_err(|_| bad())?).map_err(|_| bad())?;
    let v: Vec<String> = s.split('|').map(str::to_owned).collect();
    if v.len() != n + 1 || v[0] != "v1" {
        bail!(bad());
    }
    Ok(Some(v[1..].to_vec()))
}

pub fn amount_text(raw: i64, decimals: u32) -> String {
    crate::history::dec_text(raw as i128, decimals)
}

const OP_COLS: &str = "op_id,mint,pool_id,protocol,quote_mint,trader,side,token_raw,quote_raw,decimals,quote_decimals,
  ts_ms,slot,tx_index,event_index,op_index,ops_in_row,origin,price,price_sol,price_usd,quote_price_usd,usd_micro,
  ord,pub_seq,published_ms,received_ms,cum_quote_after,provider_line,signature";

/// Représentation publique d'une opération (contrat interne v1).
pub fn op_json(r: &Row) -> rusqlite::Result<Value> {
    let id: Vec<u8> = r.get("op_id")?;
    let mut idb = [0u8; 16];
    idb.copy_from_slice(&id);
    let dec_t: i64 = r.get("decimals")?;
    let dec_q: i64 = r.get("quote_decimals")?;
    let t: i64 = r.get("token_raw")?;
    let q: i64 = r.get("quote_raw")?;
    let usd: Option<i64> = r.get("usd_micro")?;
    let qpu: Option<String> = r.get("quote_price_usd")?;
    let provider_price = |v: Option<String>| -> Value {
        match v {
            Some(s) => {
                json!({"value": s, "source": "pumpapi", "kind": "provider_reported_unvalidated"})
            }
            None => Value::Null,
        }
    };
    Ok(json!({
        "id": id_text(&idb),
        "mint": r.get::<_, String>("mint")?,
        "pool": r.get::<_, String>("pool_id")?,
        "protocol": match r.get::<_, String>("protocol")?.as_str() { "pump" => "pumpfun", _ => "pumpswap" },
        "trader": r.get::<_, Option<String>>("trader")?,
        "signature": r.get::<_, String>("signature")?,
        "side": if r.get::<_, Side>("side")? == Side::Buy { "buy" } else { "sell" },
        "token": {"raw": t.to_string(), "amount": amount_text(t, dec_t as u32), "decimals": dec_t},
        "quote": {"mint": r.get::<_, String>("quote_mint")?, "raw": q.to_string(),
                  "amount": amount_text(q, dec_q as u32), "decimals": dec_q},
        "time": {"ms": r.get::<_, i64>("ts_ms")?, "precision": "provider_timestamp_ms",
                 "receivedMs": r.get::<_, Option<i64>>("received_ms")?},
        "order": {"slot": r.get::<_, i64>("slot")?, "txIndex": r.get::<_, Option<i64>>("tx_index")?,
                  "eventIndex": r.get::<_, Option<i64>>("event_index")?, "ord": r.get::<_, Option<i64>>("ord")?.map(|o| o.to_string()),
                  "basis": "canonical_decoder_finalized_block"},
        "provenance": {"source": "pumpapi", "collection": if r.get::<_, Origin>("origin")? == Origin::Live { "live" } else { "catchup" },
                       "providerOpIndex": r.get::<_, i64>("op_index")?, "providerOpsInRow": r.get::<_, i64>("ops_in_row")?,
                       "providerLine": r.get::<_, Option<i64>>("provider_line")?},
        "finality": {"status": "finalized", "method": "matched_canonical_operation"},
        "prices": {
            "note": "provider fields kept verbatim; spot/reference semantics not validated, not an execution price",
            "price": provider_price(r.get("price")?),
            "priceSol": provider_price(r.get("price_sol")?),
            "priceUsd": provider_price(r.get("price_usd")?),
            "quotePriceUsd": provider_price(qpu),
        },
        "usdValue": match usd {
            Some(u) => json!({"amount": amount_text(u, 6), "method": "quoteAmount*quotePriceUsd", "validated": false}),
            None => Value::Null,
        },
        "publishSeq": r.get::<_, Option<i64>>("pub_seq")?,
        "cumulativeQuoteRawAfter": r.get::<_, Option<i64>>("cum_quote_after")?.map(|c| c.to_string()),
    }))
}

#[derive(Clone, Copy)]
pub enum Scope<'a> {
    All,
    Mint(&'a str),
    Trader(&'a str),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Gap {
    from_ms: i64,
    to_ms: i64,
    reason: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    complete: bool,
    gaps: Vec<Gap>,
    pending_finality: i64,
    rejected_by_finality: i64,
    missing_canonical_operations: i64,
    retention_horizon_ms: i64,
    before_retention: bool,
    note: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    usd_unvalued_operations: Option<i64>,
}

pub fn coverage(db: &Connection, since: i64, until: i64, scope: Scope<'_>) -> Result<Coverage> {
    let gaps = db.prepare("SELECT from_ms,to_ms,reason FROM gaps WHERE from_ms < ?2 AND to_ms > ?1 ORDER BY from_ms")?
        .query_map(params![since, until], |r| Ok(Gap { from_ms: r.get(0)?, to_ms: r.get(1)?, reason: r.get(2)? }))?
        .collect::<Result<Vec<_>, _>>()?;
    let (mint, trader) = match scope {
        Scope::All => (None, None),
        Scope::Mint(m) => (Some(m), None),
        Scope::Trader(t) => (None, Some(t)),
    };
    let mut counts = HashMap::new();
    let mut st = db.prepare("SELECT finality,COUNT(*) FROM operations WHERE ts_ms>=?1 AND ts_ms<?2 AND finality IN (0,2,3) AND (?3 IS NULL OR mint=?3) AND (?4 IS NULL OR trader=?4) GROUP BY finality")?;
    let mut rows = st.query(params![since, until, mint, trader])?;
    while let Some(r) = rows.next()? {
        counts.insert(r.get::<_, Finality>(0)?, r.get::<_, i64>(1)?);
    }
    let pending = *counts.get(&Finality::Pending).unwrap_or(&0);
    let rejected = counts.get(&Finality::Mismatch).unwrap_or(&0)
        + counts.get(&Finality::Unverifiable).unwrap_or(&0);
    // Canonical trades do not identify traders, so trader coverage must conservatively count all missing trades.
    let missing: i64 = db.query_row("SELECT COUNT(*) FROM canonical_trades WHERE op_id IS NULL AND (?1 IS NULL OR mint=?1) AND (ts_ms IS NULL OR ts_ms=0 OR (ts_ms>=?2 AND ts_ms<?3))", params![mint, since, until], |r| r.get(0))?;
    let horizon = meta_i64(db, "retention_horizon_ms")?.unwrap_or(0);
    Ok(Coverage {
        complete: gaps.is_empty()
            && pending == 0
            && rejected == 0
            && missing == 0
            && since >= horizon,
        gaps,
        pending_finality: pending,
        rejected_by_finality: rejected,
        missing_canonical_operations: missing,
        retention_horizon_ms: horizon,
        before_retention: since < horizon,
        note: "finality and completeness are distinct; complete=false means some operations of the window may be absent",
        usd_unvalued_operations: None,
    })
}

pub fn meta_i64(db: &Connection, k: &str) -> Result<Option<i64>> {
    Ok(db
        .query_row("SELECT value FROM meta WHERE key=?1", [k], |r| {
            r.get::<_, String>(0)
        })
        .optional()?
        .and_then(|v| v.parse().ok()))
}

/// Fin par défaut d'une fenêtre : avant la plus ancienne opération en attente.
pub fn watermark(db: &Connection) -> Result<i64> {
    let p: Option<i64> = db.query_row(
        "SELECT MIN(ts_ms) FROM operations WHERE finality=0",
        [],
        |r| r.get(0),
    )?;
    Ok(p.unwrap_or_else(now_ms))
}

fn window(db: &Connection, p: &Params) -> Result<(i64, i64)> {
    let until = match p_i64(p, "until_ms")? {
        Some(u) => u,
        None => watermark(db)?,
    };
    let since = p_i64(p, "since_ms")?.unwrap_or(until - 7 * 86_400_000);
    if since >= until || until - since > MAX_WINDOW_MS {
        bail!(api_err(
            400,
            "invalid_window",
            json!({"maxMs": MAX_WINDOW_MS})
        ));
    }
    Ok((since, until))
}

fn require_coverage(cov: &Coverage, p: &Params) -> Result<bool> {
    let complete = cov.complete;
    if !complete && !p_bool(p, "allow_partial") {
        bail!(api_err(
            409,
            "partial_coverage",
            json!({"coverage": cov, "hint": "retry with allow_partial=true"})
        ));
    }
    Ok(!complete)
}

fn op_page(
    db: &Connection,
    where_: &str,
    args: &[&dyn rusqlite::ToSql],
    p: &Params,
    cov: Coverage,
) -> Result<Value> {
    let lim = limit(p)?;
    let after: i64 = match dec_cursor(p, 1)? {
        Some(v) => v[0]
            .parse()
            .map_err(|_| api_err(400, "invalid_cursor", json!({})))?,
        None => i64::MIN,
    };
    let horizon = meta_i64(db, "retention_horizon_ms")?.unwrap_or(0);
    let sql = format!(
        "SELECT {OP_COLS} FROM operations WHERE pub_seq IS NOT NULL AND {where_} AND ord > ? ORDER BY ord LIMIT ?"
    );
    let mut all: Vec<&dyn rusqlite::ToSql> = args.to_vec();
    let lim1 = lim + 1;
    all.push(&after);
    all.push(&lim1);
    let mut st = db.prepare(&sql)?;
    let mut items: Vec<Value> = st
        .query_map(all.as_slice(), op_json)?
        .collect::<Result<_, _>>()?;
    let next = if items.len() as i64 > lim {
        items.truncate(lim as usize);
        items
            .last()
            .and_then(|v| v["order"]["ord"].as_str())
            .map(|o| enc_cursor(&[o.to_owned()]))
    } else {
        None
    };
    Ok(json!({"items": items, "nextCursor": next, "coverage": cov, "retentionHorizonMs": horizon}))
}

enum OperationScope<'a> {
    Mint(&'a str),
    WalletBuys(&'a str),
    WalletOperations(&'a str),
}

fn scoped_operations(
    db: &Connection,
    scope: OperationScope<'_>,
    p: &Params,
) -> Result<Value> {
    let (since, until) = window(db, p)?;
    let (coverage_scope, filter, value) = match scope {
        OperationScope::Mint(mint) => (Scope::Mint(mint), "mint=? AND ts_ms>=? AND ts_ms<?", mint),
        OperationScope::WalletBuys(wallet) => (
            Scope::Trader(wallet),
            "trader=? AND side=0 AND ts_ms>=? AND ts_ms<?",
            wallet,
        ),
        OperationScope::WalletOperations(wallet) => (
            Scope::Trader(wallet),
            "trader=? AND ts_ms>=? AND ts_ms<?",
            wallet,
        ),
    };
    let cov = coverage(db, since, until, coverage_scope)?;
    let partial = require_coverage(&cov, p)?;
    let mut v = op_page(db, filter, &[&value, &since, &until], p, cov)?;
    v["partial"] = partial.into();
    v["window"] = json!({"sinceMs": since, "untilMs": until});
    Ok(v)
}
pub fn token_operations(db: &Connection, mint: &str, p: &Params) -> Result<Value> {
    scoped_operations(db, OperationScope::Mint(mint), p)
}
pub fn wallet_buys(db: &Connection, wallet: &str, p: &Params) -> Result<Value> {
    scoped_operations(db, OperationScope::WalletBuys(wallet), p)
}
pub fn wallet_operations(db: &Connection, wallet: &str, p: &Params) -> Result<Value> {
    scoped_operations(db, OperationScope::WalletOperations(wallet), p)
}

fn parse_amount(s: &str, scale: u32) -> Result<i64> {
    let bad = || api_err(400, "invalid_amount", json!({"value": s}));
    let (n, sc) = dec(&Value::String(s.to_owned())).ok_or_else(bad)?;
    if sc > scale || n < 0 {
        bail!(bad());
    }
    i64::try_from(n * 10i128.pow(scale - sc)).map_err(|_| bad())
}

/// Recherche de tokens par volume (achats + ventes) sur [since, until) aligné minute.
/// Pools agrégés par mint ; devise : quote native (SOL par défaut, ou `quote=<mint>`)
/// ou `currency=USD` (valorisation au moment des trades, si disponible).
pub fn volume_search(db: &Connection, p: &Params) -> Result<Value> {
    let since = p_i64(p, "since")?.ok_or_else(|| api_err(400, "missing_since", json!({})))?;
    let until = p_i64(p, "until")?.ok_or_else(|| api_err(400, "missing_until", json!({})))?;
    if since % 60 != 0
        || until % 60 != 0
        || since >= until
        || (until - since) * 1000 > MAX_WINDOW_MS
    {
        bail!(api_err(
            400,
            "invalid_window",
            json!({"rule": "unix seconds aligned to the minute, since < until, at most 31 days"})
        ));
    }
    let usd = p
        .get("currency")
        .is_some_and(|c| c.eq_ignore_ascii_case("usd"));
    let quote = p
        .get("quote")
        .cloned()
        .unwrap_or_else(|| SOL_MINT.to_owned());
    let (scale, unit): (u32, String) = if usd {
        (6, "USD".into())
    } else {
        let d: Option<i64> = db
            .query_row(
                "SELECT quote_decimals FROM operations WHERE quote_mint=?1 LIMIT 1",
                [&quote],
                |r| r.get(0),
            )
            .optional()?;
        (
            d.unwrap_or(known_quote_decimals(&quote).unwrap_or(6) as i64) as u32,
            quote.clone(),
        )
    };
    let min = p
        .get("min")
        .map(|s| parse_amount(s, scale))
        .transpose()?
        .unwrap_or(0);
    let max = p
        .get("max")
        .map(|s| parse_amount(s, scale))
        .transpose()?
        .unwrap_or(i64::MAX);
    let lim = limit(p)?;
    let (cv, cm) = match dec_cursor(p, 2)? {
        Some(v) => (
            v[0].parse::<i64>()
                .map_err(|_| api_err(400, "invalid_cursor", json!({})))?,
            v[1].clone(),
        ),
        None => (i64::MAX, String::new()),
    };
    let since_ms = since * 1000;
    let until_ms = until * 1000;
    let cov = coverage(db, since_ms, until_ms, Scope::All)?;
    let (b, s, qfilter) = if usd {
        ("buy_usd_micro", "sell_usd_micro", "")
    } else {
        ("buy_raw", "sell_raw", "quote_mint=:quote AND")
    };
    let sql = format!(
        "SELECT mint, SUM({b}) AS b, SUM({s}) AS s, SUM(buys), SUM(sells), SUM(usd_missing), SUM({b})+SUM({s}) AS v
         FROM minute_volume WHERE {qfilter} minute>=:since AND minute<:until GROUP BY mint
         HAVING v>=:min AND v<=:max AND (v<:cursor_volume OR (v=:cursor_volume AND mint>:cursor_mint))
         ORDER BY v DESC, mint ASC LIMIT :limit"
    );
    let mut st = db.prepare(&sql)?;
    let map = |r: &Row| -> rusqlite::Result<(String, i64, i64, i64, i64, i64, i64)> {
        Ok((
            r.get(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
        ))
    };
    let (m0, m1) = (since / 60, until / 60);
    let rows: Vec<_> = if usd {
        st.query_map(named_params! {":since": m0, ":until": m1, ":min": min, ":max": max, ":cursor_volume": cv, ":cursor_mint": cm, ":limit": lim + 1}, map)?.collect::<Result<_, _>>()?
    } else {
        st.query_map(named_params! {":since": m0, ":until": m1, ":min": min, ":max": max, ":cursor_volume": cv, ":cursor_mint": cm, ":limit": lim + 1, ":quote": quote}, map)?.collect::<Result<_, _>>()?
    };
    let usd_missing: i64 = db.query_row(
        "SELECT COALESCE(SUM(usd_missing),0) FROM minute_volume WHERE minute>=?1 AND minute<?2",
        params![m0, m1],
        |r| r.get(0),
    )?;
    let mut cov = cov;
    if usd {
        cov.usd_unvalued_operations = Some(usd_missing);
        cov.complete &= usd_missing == 0;
    }
    let partial = require_coverage(&cov, p)?;
    let mut items: Vec<Value> = rows
        .iter()
        .map(|(m, b, s, nb, ns, miss, v)| {
            let mut it = json!({"mint": m, "volume": amount_text(*v, scale), "buyVolume": amount_text(*b, scale),
                "sellVolume": amount_text(*s, scale), "buys": nb, "sells": ns, "volumeRaw": v.to_string()});
            if usd {
                it["usdUnvaluedOperations"] = (*miss).into();
            }
            it
        })
        .collect();
    let next = if items.len() as i64 > lim {
        items.truncate(lim as usize);
        let (m, .., v) = &rows[lim as usize - 1];
        Some(enc_cursor(&[v.to_string(), m.clone()]))
    } else {
        None
    };
    Ok(
        json!({"items": items, "nextCursor": next, "unit": unit, "scale": scale, "partial": partial,
        "coverage": cov, "window": {"since": since, "until": until},
        "definition": "volume = sum of buy and sell operation quote amounts, each operation once, all pools of the mint; not net amounts",
        "cursorStability": "stable while the window contains no newly published operations (closed windows behind the watermark are immutable)"}),
    )
}

struct LifetimeCoverage {
    known: bool,
    complete: bool,
    created_ms: Option<i64>,
    reason: Option<String>,
}

impl Coverage {
    fn lifetime(db: &Connection, mint: &str) -> Result<LifetimeCoverage> {
        let stored: Option<(Option<i64>, bool, Option<String>)> = db
            .query_row(
                "SELECT created_ms,complete,reason FROM token_coverage WHERE mint=?1",
                [mint],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let unresolved: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM canonical_trades WHERE mint=?1 AND op_id IS NULL)
             OR EXISTS(SELECT 1 FROM operations WHERE mint=?1 AND finality IN (0,2,3))",
            [mint],
            |r| r.get(0),
        )?;
        let known = stored.is_some();
        let (created_ms, recorded_complete, reason) = stored.unwrap_or((None, false, None));
        Ok(LifetimeCoverage {
            known,
            complete: recorded_complete && !unresolved,
            created_ms,
            reason: if recorded_complete && unresolved {
                Some("unmatched or unverified operations".to_owned())
            } else {
                reason
            },
        })
    }
}

/// Cumul depuis création (pour les signaux), distinct du volume par période.
pub fn token_totals(db: &Connection, mint: &str, p: &Params) -> Result<Value> {
    let quote = p
        .get("quote")
        .cloned()
        .unwrap_or_else(|| SOL_MINT.to_owned());
    let t: Option<(i64, i64, i64, i64)> = db
        .query_row(
            "SELECT buy_raw,sell_raw,buys,sells FROM token_totals WHERE mint=?1 AND quote_mint=?2",
            params![mint, quote],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let c = Coverage::lifetime(db, mint)?;
    let (b, s, nb, ns) = t.unwrap_or((0, 0, 0, 0));
    Ok(json!({"mint": mint, "quoteMint": quote,
        "cumulativeRaw": (b + s).to_string(), "buyRaw": b.to_string(), "sellRaw": s.to_string(), "buys": nb, "sells": ns,
        "known": c.known,
        "sinceCreation": {"complete": c.complete, "createdMs": c.created_ms, "reason": c.reason}}))
}

/// Flux interne versionné : opérations publiées par numéro de publication.
/// `live` est vrai si collecte live et publication dans `max_lag_ms` de la
/// réception : seules ces opérations peuvent déclencher un signal global.
pub fn events(db: &Connection, after: i64, lim: i64, max_lag_ms: i64) -> Result<Value> {
    let sql =
        format!("SELECT {OP_COLS} FROM operations WHERE pub_seq > ?1 ORDER BY pub_seq LIMIT ?2");
    let mut st = db.prepare(&sql)?;
    let items: Vec<Value> = st
        .query_map(params![after, lim.clamp(1, 5000)], |r| {
            let mut v = op_json(r)?;
            let origin_live = v["provenance"]["collection"] == "live";
            let rx: Option<i64> = r.get("received_ms")?;
            let pubm: Option<i64> = r.get("published_ms")?;
            let live =
                origin_live && matches!((rx, pubm), (Some(a), Some(b)) if b - a <= max_lag_ms);
            v["signalEligible"] = live.into();
            v["sinceCreationComplete"] = Coverage::lifetime(db, &r.get::<_, String>("mint")?)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(e.into()))?
                .complete
                .into();
            Ok(v)
        })?
        .collect::<Result<_, _>>()?;
    let last: i64 = db.query_row(
        "SELECT CAST(value AS INTEGER) FROM meta WHERE key='publication_high_water'",
        [],
        |r| r.get(0),
    )?;
    let oldest: i64 = db.query_row(
        "SELECT COALESCE(MIN(pub_seq), ?1 + 1) FROM operations WHERE pub_seq IS NOT NULL",
        [last],
        |r| r.get(0),
    )?;
    Ok(json!({"contract": 1, "items": items, "headSeq": last, "oldestSeq": oldest}))
}
