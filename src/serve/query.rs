//! Queries over sealed THP2 hours and the indexed open (unsealed) live hours.
//! No operation or aggregate is copied to disk.
use super::{
    open::{LiveCoverage, LiveCurves, OpenHours},
    ops::{self, Op, SOL_MINT, Side},
};
use crate::{
    history::{AGG_SCALE, Curves, dec, dec_text},
    order::{self, OrderFile, RowOrder},
    thp2::{Store, parse_entries},
    token_meta, wallet_trades,
};
use anyhow::{Context, Result, bail};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub type Params = HashMap<String, String>;
pub const HOUR: i64 = 3_600_000;
pub const MAX_WINDOW_MS: i64 = 31 * 24 * HOUR;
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
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn integer(p: &Params, k: &str, default: i64) -> Result<i64> {
    p.get(k)
        .map(|v| {
            v.parse()
                .map_err(|_| api_err(400, "invalid_parameter", json!({"parameter":k})))
        })
        .unwrap_or(Ok(default))
}
fn limit(p: &Params) -> Result<usize> {
    let n = integer(p, "limit", 100)?;
    if !(1..=1000).contains(&n) {
        bail!(api_err(400, "invalid_limit", json!({"max":1000})));
    }
    Ok(n as usize)
}
pub(super) fn check_work(start: Instant, blocks: u64) -> Result<()> {
    if start.elapsed() > Duration::from_secs(5) || blocks > 4096 {
        bail!(api_err(
            429,
            "query_work_limit",
            json!({"hint":"narrow the window"})
        ));
    }
    Ok(())
}
pub fn bounds(s: &Store) -> (i64, i64) {
    (
        s.hours.keys().min().map_or(0, |h| h * HOUR),
        s.hours.keys().max().map_or(0, |h| (h + 1) * HOUR),
    )
}
/// Default end: what is readable now (open hours included). A cursor carries
/// its window, so later pages need not repeat a moving default.
fn window(s: &Store, live: &LiveCoverage, p: &Params, c: Option<&Value>) -> Result<(i64, i64)> {
    let default_end = if let Some(u) = c.and_then(|c| c["until"].as_i64()) {
        u
    } else if let Some(u) = live.until.filter(|_| !live.hours.is_empty()) {
        u.max(bounds(s).1)
    } else if s.directory().join("live/handoff_ms").exists() {
        now_ms().div_euclid(HOUR) * HOUR
    } else {
        bounds(s).1
    };
    let end = integer(p, "until_ms", default_end)?;
    let default_start = c
        .and_then(|c| c["since"].as_i64())
        .unwrap_or(end.saturating_sub(7 * 24 * HOUR));
    let start = integer(p, "since_ms", default_start)?;
    if start < 0 || end <= start || end.saturating_sub(start) > MAX_WINDOW_MS {
        bail!(api_err(
            400,
            "invalid_window",
            json!({"maxMs":MAX_WINDOW_MS})
        ));
    }
    Ok((start, end))
}
pub fn coverage(s: &Store, since: i64, until: i64) -> Result<Value> {
    coverage_live(s, &LiveCoverage::default(), since, until)
}
/// Sealed hours plus the indexed open hours. `sealedUntilMs` keeps its meaning;
/// `liveUntilMs` is the reception time up to which open hours are indexed.
pub fn coverage_live(s: &Store, live: &LiveCoverage, since: i64, until: i64) -> Result<Value> {
    let (mut available_from, end) = bounds(s);
    if s.hours.is_empty()
        && let Some(h) = live.hours.first()
    {
        available_from = h * HOUR;
    }
    let live_until = live.until.filter(|_| !live.hours.is_empty());
    let served = live_until.map_or(end, |u| u.max(end));
    let managed = s.directory().join("live/handoff_ms").exists();
    let horizon = if managed {
        crate::ingestion::retention_start(s.directory(), now_ms())
    } else {
        available_from
    };
    let mut gaps = Vec::new();
    let has: bool = s.db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='gaps')",
        [],
        |r| r.get(0),
    )?;
    if has {
        gaps=s.db.prepare("SELECT from_ms,to_ms,reason FROM gaps WHERE from_ms<?2 AND to_ms>?1 ORDER BY from_ms")?
            .query_map([since,until],|r|Ok(json!({"fromMs":r.get::<_,i64>(0)?,"toMs":r.get::<_,i64>(1)?,"reason":r.get::<_,String>(2)?})))?.collect::<Result<Vec<_>,_>>()?;
    }
    // Absence of an hour is not evidence of zero trades.
    let mut h = since.max(horizon).div_euclid(HOUR);
    let expected_end = if managed { now_ms() } else { end };
    while h * HOUR < until.min(expected_end) {
        if !s.hours.contains_key(&h) && !live.hours.contains(&h) {
            gaps.push(json!({"fromMs":h*HOUR,"toMs":(h+1)*HOUR,"reason":"hour not available"}));
        }
        h += 1;
    }
    let empty = s.hours.is_empty() && live.hours.is_empty();
    let preparing = managed
        && since >= horizon
        && since < expected_end
        && (!gaps.is_empty() || until > served || empty);
    let complete = !empty && since >= horizon && until <= served && gaps.is_empty();
    Ok(json!({"complete":complete,
        "gaps":gaps,"retentionHorizonMs":horizon,"beforeRetention":since<horizon,
        "availableFromMs":available_from,"sealedUntilMs":end,"unsealed":until>end,
        "liveUntilMs":live_until,"untilMs":until,"provisional":complete && until>end,"normalizationSkipped":0,
        "preparing":preparing,"ingestion":crate::ingestion::status(s.directory()),
        "basis":"provider_archive_and_collection_gaps","independentlyVerified":false}))
}
pub(super) fn require_coverage(cov: &Value, p: &Params) -> Result<bool> {
    let partial = cov["complete"] != true;
    if partial
        && !matches!(
            p.get("allow_partial").map(String::as_str),
            Some("1" | "true")
        )
    {
        if cov["preparing"] == true {
            bail!(api_err(
                503,
                "history_preparing",
                json!({"message":"History for the requested period is still being prepared. Please retry later, or use allow_partial=true to read the available data.",
                    "retryAfterSeconds":retry_after(cov),"coverage":cov})
            ));
        }
        bail!(api_err(
            409,
            "partial_coverage",
            json!({"coverage":cov,"hint":"retry with allow_partial=true"})
        ));
    }
    Ok(partial)
}
/// Only the live edge (≤ 2 s) is missing: the next indexed second will likely cover it.
/// A far-future `until` is not an edge: it waits on wall-clock time, not indexing.
fn retry_after(cov: &Value) -> u64 {
    let edge = cov["gaps"].as_array().is_some_and(Vec::is_empty)
        && cov["beforeRetention"] == false
        && cov["liveUntilMs"]
            .as_i64()
            .zip(cov["untilMs"].as_i64())
            .is_some_and(|(served, until)| until - served <= 2000);
    if edge { 1 } else { 30 }
}
pub(super) fn cursor(v: &Value) -> String {
    B64.encode(v.to_string())
}
fn parse_cursor(p: &Params) -> Result<Option<Value>> {
    p.get("cursor")
        .map(|c| {
            let bad = || api_err(400, "invalid_cursor", json!({}));
            let v: Value =
                serde_json::from_slice(&B64.decode(c).map_err(|_| bad())?).map_err(|_| bad())?;
            if v["v"] != 2 {
                return Err(bad());
            }
            Ok(v)
        })
        .transpose()
}
pub(super) fn generation(s: &Store, hour: i64) -> Result<String> {
    let raw = s.hour_revision(hour)?;
    Ok(format!("{:x}", Sha256::digest(raw))[..16].into())
}
/// What else than its rows a prepared replay hour depends on: its current
/// `order.t2` (chain or provider order) and `tx.t2`, each as its size and
/// modification time, `-` when absent or stale. Computing the order of an
/// hour after a replay prepared it changes this, so the next identical
/// replay prepares it again instead of serving the provider order.
pub(super) fn sidecars(s: &Store, hour: i64) -> Result<String> {
    let Some(row) = crate::thp2::hour_row(&s.db, hour)? else {
        return Ok("-".into());
    };
    let hdir = s.directory().join("hours").join(&row.name);
    let stamp = |path: std::path::PathBuf, current: bool| -> String {
        if !current {
            return "-".into();
        }
        std::fs::metadata(path).map_or("-".into(), |m| {
            use std::os::unix::fs::MetadataExt;
            format!("{}.{}.{}", m.len(), m.mtime(), m.mtime_nsec())
        })
    };
    let order = stamp(
        order::order_path(s.directory(), &row.name),
        order::hour::has_current_order(s.directory(), &row, false),
    );
    let tx = stamp(
        hdir.join(crate::tx::TX_FILE),
        crate::tx::TxFile::current(s.directory(), &row)?.is_some(),
    );
    Ok(format!("o{order}t{tx}"))
}
pub fn provider_line(row: &Value) -> Option<u64> {
    row.get("_archiveLine")
        .or_else(|| row.get("_liveLine"))
        .and_then(Value::as_u64)
}

/// Chain order of one operation, from the hour's `order.t2`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpOrder {
    pub tx: Option<u32>,
    pub event: Option<u16>,
    pub block_time_ms: Option<i64>,
    pub flags: u8,
}
impl OpOrder {
    /// No current `order.t2` for the hour (open hour, not computed yet, stale).
    pub const NOT_COVERED: OpOrder = OpOrder {
        tx: None,
        event: None,
        block_time_ms: None,
        flags: order::flags::UNKNOWN_NOT_COVERED,
    };
    /// Position in chain order: unknown transactions and events last in their slot.
    fn chain_pos(&self, slot: i64) -> ChainPos {
        (
            u64::try_from(slot).unwrap_or(0),
            self.tx.unwrap_or(order::NO_TX),
            self.event.unwrap_or(order::NO_EVENT),
        )
    }
}
/// Names of `order.t2` flags, as `OrderFlag` of the functions SDK.
const FLAG_NAMES: [(u8, &str); 8] = [
    (order::flags::KNOWN, "known"),
    (order::flags::BY_SIGNATURE, "bySignature"),
    (order::flags::AMBIGUOUS, "ambiguous"),
    (order::flags::AMOUNT_DIFFERS, "amountDiffers"),
    (order::flags::UNKNOWN_NO_MATCH, "unknownNoMatch"),
    (order::flags::UNKNOWN_NOT_COVERED, "unknownNotCovered"),
    (order::flags::UNKNOWN_NO_KEY, "unknownNoKey"),
    (order::flags::NOT_FINALIZED, "notFinalized"),
];
pub fn flag_names(flags: u8) -> Vec<&'static str> {
    FLAG_NAMES
        .iter()
        .filter(|(f, _)| flags & f != 0)
        .map(|(_, n)| *n)
        .collect()
}

pub fn operation(op: &Op, hour: i64, line: u64, source: &str) -> Value {
    operation_in_order(op, hour, line, source, &OpOrder::NOT_COVERED)
}
pub fn operation_in_order(op: &Op, hour: i64, line: u64, source: &str, o: &OpOrder) -> Value {
    let ord = format!("{hour}:{line}:{}", op.op_index);
    let id = format!("{:x}", Sha256::digest(format!("thp2:{source}:{ord}")))[..32].to_owned();
    let price = |v: &Option<String>| {
        v.as_ref()
            .map(|v| json!({"value":v,"source":"pumpapi","kind":"provider_reported_unvalidated"}))
    };
    json!({"id":id,"mint":op.mint,"pool":op.pool_id,"protocol":if op.protocol=="pump" {"pumpfun"}else{"pumpswap"},
        "trader":op.trader,"signature":op.signature,"side":if op.side==Side::Buy{"buy"}else{"sell"},
        "token":{"raw":op.token_raw.to_string(),"amount":dec_text(op.token_raw as i128,op.decimals as u32),"decimals":op.decimals},
        "quote":{"mint":op.quote_mint,"raw":op.quote_raw.to_string(),"amount":dec_text(op.quote_raw as i128,op.quote_decimals as u32),"decimals":op.quote_decimals},
        "time":{"ms":op.ts_ms,"precision":"provider_timestamp_ms","receivedMs":op.received_ms},
        "order":{"slot":op.slot,"ord":ord,"basis":"provider_hour_line_operation",
            "txIndex":o.tx,"eventIndex":o.event,"blockTimeMs":o.block_time_ms,"flags":flag_names(o.flags)},
        "provenance":{"source":"pumpapi","collection":source,"providerOpIndex":op.op_index,"providerOpsInRow":op.ops_in_row,"providerLine":line},
        "finality":{"status":"provider_reported","method":"provider_archive_policy","independentlyVerified":false},
        "prices":{"note":"provider fields kept verbatim; spot/reference semantics not validated, not an execution price",
            "price":price(&op.price),"priceSol":price(&op.price_sol),"priceUsd":price(&op.price_usd),"quotePriceUsd":price(&op.quote_price_usd)},
        "usdValue":op.usd_micro.map(|u|json!({"amount":dec_text(u as i128,6),"method":"quoteAmount*quotePriceUsd","validated":false})),
        "publishSeq":null,"cumulativeQuoteRawAfter":null,
        "market":op.market.as_deref()})
}

/// `HourBatch::op` of a pool event (`funrun_proto::columns::EVENT_OP`).
pub const EVENT_OP: u16 = funrun_proto::columns::EVENT_OP;

/// The pool event of a provider row (`market_flags::EVENTS`), in the JSON
/// shape of an operation: the same values as the `withEvents` row of
/// history columns (`Row::event`): the trader and amounts of the first
/// operation (none for a creation), the pool after the row (`market`).
/// `None` for a trade, or a row history columns would not read either.
pub fn pool_event(row: &Value, hour: i64, line: u64, source: &str) -> Option<Value> {
    pool_event_in_order(row, hour, line, source, &OpOrder::NOT_COVERED)
}
/// The fields a pool event needs; `None` exactly when [`pool_event_in_order`]
/// gives none (a replay counts the events of rows it does not build).
struct PoolEventHead<'a> {
    action: &'a str,
    code: u8,
    protocol: &'a str,
    mint: &'a str,
    ts: i64,
    slot: i64,
    quote: &'a str,
    dec_t: u8,
    dec_q: u8,
}
fn pool_event_head(row: &Value) -> Option<PoolEventHead<'_>> {
    let action = row.get("action")?.as_str()?;
    let code = funrun_proto::columns::market_flags::event_kind(action)?;
    let protocol = match row.get("pool")?.as_str()? {
        p @ ("pump" | "pump-amm") => p,
        _ => return None,
    };
    let mint = row.get("mint")?.as_str()?;
    let ts = row.get("timestamp")?.as_i64()?;
    let slot = row.get("block")?.as_i64()?;
    let quote = row.get("quoteMint")?.as_str()?;
    let dec_t = u8::try_from(row.get("decimals")?.as_u64()?).ok()?;
    let dec_q = ops::quote_decimals(row, quote)?;
    Some(PoolEventHead {
        action,
        code,
        protocol,
        mint,
        ts,
        slot,
        quote,
        dec_t,
        dec_q,
    })
}
/// [`pool_event`] with the chain order of the row's first operation (its
/// transaction; `eventIndex` is that operation's event).
pub fn pool_event_in_order(
    row: &Value,
    hour: i64,
    line: u64,
    source: &str,
    o: &OpOrder,
) -> Option<Value> {
    let PoolEventHead {
        action,
        code,
        protocol,
        mint,
        ts,
        slot,
        quote,
        dec_t,
        dec_q,
    } = pool_event_head(row)?;
    let create = code == funrun_proto::columns::market_flags::EVENT_CREATE;
    let op = row
        .get("breakdown")
        .and_then(Value::as_array)
        .and_then(|b| b.first())
        .filter(|_| !create);
    let raw = |k: &str, d: u8| {
        op.and_then(|o| o.get(k))
            .and_then(|v| ops::raw_units(v, d))
            .unwrap_or(0)
    };
    let (token_raw, quote_raw) = (raw("tokenAmount", dec_t), raw("quoteAmount", dec_q));
    let ord = format!("{hour}:{line}:{EVENT_OP}");
    let id = format!("{:x}", Sha256::digest(format!("thp2:{source}:{ord}")))[..32].to_owned();
    Some(
        json!({"type":"poolEvent","kind":action,"code":code,"id":id,"mint":mint,
        "pool":row.get("poolId").and_then(Value::as_str).unwrap_or(protocol),
        "protocol":if protocol=="pump" {"pumpfun"} else {"pumpswap"},
        "trader":op.and_then(|o| o.get("trader")).and_then(Value::as_str),
        "signature":row.get("signature").and_then(Value::as_str),
        "token":{"raw":token_raw.to_string(),"amount":dec_text(token_raw as i128,dec_t as u32),"decimals":dec_t},
        "quote":{"mint":quote,"raw":quote_raw.to_string(),"amount":dec_text(quote_raw as i128,dec_q as u32),"decimals":dec_q},
        "time":{"ms":ts,"precision":"provider_timestamp_ms","receivedMs":row.get("_receivedMs").and_then(Value::as_i64)},
        "order":{"slot":slot,"ord":ord,"basis":"provider_hour_line_operation",
            "txIndex":o.tx,"eventIndex":o.event,"blockTimeMs":o.block_time_ms,"flags":flag_names(o.flags)},
        "provenance":{"source":"pumpapi","collection":source,"providerLine":line},
        "publishSeq":null,
        "market":ops::row_market(row, protocol, dec_t, dec_q)}),
    )
}

/// Where a page reads one hour from.
enum Source {
    /// A sealed hour of a token: the blocks of its postings.
    Blocks(BTreeSet<u32>),
    /// A sealed hour of a wallet: `wallets.t2`, or every block without it.
    Wallet,
    /// An open hour: its journal.
    Live,
}

/// Sealed hours a page reads, around the window (rows can sit in a provider
/// hour file next to their timestamp's hour): a token's from `token_days`,
/// a wallet's are every stored hour of those days, probed in `wallets.t2`.
fn sealed_sources(
    s: &Store,
    key: &str,
    wallet: bool,
    since: i64,
    until: i64,
) -> Result<BTreeMap<i64, Source>> {
    let (first_day, last_day) = (since / HOUR / 24 - 1, until / HOUR / 24 + 1);
    let mut out: BTreeMap<i64, Source> = BTreeMap::new();
    if wallet {
        for &h in s.hours.keys() {
            if (first_day * 24..(last_day + 1) * 24).contains(&h) {
                out.insert(h, Source::Wallet);
            }
        }
        return Ok(out);
    }
    if let Some(id) = s.id(key)? {
        for (day, data) in s.token_days(id, "blocks", first_day, last_day)? {
            for e in parse_entries(&data, 4)? {
                // Only stored hours (a whole-day row lists every hour of it).
                if !s.hours.contains_key(&(day * 24 + e[0] as i64)) {
                    continue;
                }
                let blocks = out
                    .entry(day * 24 + e[0] as i64)
                    .or_insert_with(|| Source::Blocks(BTreeSet::new()));
                if let Source::Blocks(b) = blocks {
                    b.insert(u32::try_from(e[1])?);
                }
            }
        }
    }
    Ok(out)
}
enum OperationScope<'a> {
    Mint(&'a str),
    WalletBuys(&'a str),
    WalletOperations(&'a str),
}

/// A sealed hour built from its live journal keeps the journal's lines. The
/// handoff hour also gains the window rows the open index withheld, unless
/// the seal kept none (`handoff_window_kept: 0`).
fn sealed_from_live(s: &Store, hour: i64) -> Result<bool> {
    let receipt: String =
        s.db.query_row("SELECT receipt FROM hours WHERE hour=?1", [hour], |r| {
            r.get(0)
        })?;
    let r: Value = serde_json::from_str(&receipt).unwrap_or_default();
    if r["identity"] != "(hour, _liveLine)" {
        return Ok(false);
    }
    let handoff_hour = r["handoff_ms"].as_i64().map(|t| t.div_euclid(HOUR));
    Ok(handoff_hour != Some(hour) || r["handoff_window_kept"] == 0)
}

/// `(slot, txIndex, eventIndex)` of an operation; [`PROVIDER`] in an hour a
/// page does not sort by chain order.
pub(super) type ChainPos = (u64, u32, u16);
pub(super) const PROVIDER: ChainPos = (0, 0, 0);
/// Position of an operation in a page: hour, chain position, provider line, op.
pub(super) type PageKey = (i64, ChainPos, u64, u64);

/// The current `order.t2` of a sealed hour (bound to its rows by
/// `order_revision`), chunks decoded on demand and kept for the page.
struct HourOrder {
    file: OrderFile,
    /// First row number of each block.
    starts: HashMap<u32, u32>,
    chunks: HashMap<u32, order::IndexedChunk>,
}
impl HourOrder {
    /// `None` without a current file: an hour not ordered yet, or whose rows
    /// changed since (repair, new seal).
    fn open(s: &Store, hour: i64) -> Result<Option<HourOrder>> {
        let Some(row) = crate::thp2::hour_row(&s.db, hour)? else {
            return Ok(None);
        };
        let rev = order::order_revision(&row.name, row.rows, &row.receipt);
        let Some(file) = OrderFile::open_hour(s.directory(), &row.name)?
            .filter(|f| f.revision == rev && u64::from(f.rows) == row.rows)
        else {
            return Ok(None);
        };
        let starts =
            s.db.prepare_cached("SELECT id,row_start FROM blocks WHERE hour=?1")?
                .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
        Ok(Some(HourOrder {
            file,
            starts,
            chunks: HashMap::new(),
        }))
    }
    /// Order of the row at `(blk, pos)`.
    fn row(&mut self, (blk, pos): (u32, u32)) -> Result<RowOrder> {
        let Some(n) = self
            .starts
            .get(&blk)
            .and_then(|s| s.checked_add(pos))
            .filter(|n| *n < self.file.rows)
        else {
            return Ok(RowOrder::unknown(order::flags::UNKNOWN_NOT_COVERED));
        };
        let k = n / self.file.chunk_rows();
        if !self.chunks.contains_key(&k) {
            self.chunks.insert(k, self.file.indexed_chunk(k)?);
        }
        self.chunks[&k].get((n - k * self.file.chunk_rows()) as usize)
    }
    /// Order of operation `op` (its breakdown index) of a row of slot `slot`.
    fn op(&self, r: &RowOrder, op: usize, slot: i64) -> OpOrder {
        let e = r.event_of(op);
        OpOrder {
            tx: r.known().then_some(r.tx),
            event: (r.known() && e != order::NO_EVENT).then_some(e),
            block_time_ms: u64::try_from(slot)
                .ok()
                .and_then(|s| self.file.block_time(s))
                .map(|t| t * 1000),
            flags: r.flags,
        }
    }
}

/// The current `tx.t2` of a sealed hour, frames decoded on demand.
struct HourTx {
    reader: crate::tx::TxReader,
    /// First row number of each block.
    starts: HashMap<u32, u32>,
}
impl HourTx {
    /// `None` without a current file (hour sealed before transaction ids,
    /// not derived yet, or whose rows changed since).
    fn open(s: &Store, hour: i64) -> Result<Option<HourTx>> {
        let Some(row) = crate::thp2::hour_row(&s.db, hour)? else {
            return Ok(None);
        };
        let Some(file) = crate::tx::TxFile::current(s.directory(), &row)? else {
            return Ok(None);
        };
        let starts =
            s.db.prepare_cached("SELECT id,row_start FROM blocks WHERE hour=?1")?
                .query_map([hour], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
        Ok(Some(HourTx {
            reader: crate::tx::TxReader::new(file),
            starts,
        }))
    }
    fn row(&mut self, (blk, pos): (u32, u32)) -> Result<crate::tx::RowTx> {
        match self.starts.get(&blk).and_then(|s| s.checked_add(pos)) {
            Some(n) => self.reader.get(n),
            None => Ok(crate::tx::RowTx::UNKNOWN),
        }
    }
}

struct Scan<'a> {
    key: &'a str,
    wallet: bool,
    buys: bool,
    since: i64,
    until: i64,
    after: Option<PageKey>,
    /// `order.t2` of the hour being read, if current.
    order: Option<HourOrder>,
    /// `tx.t2` of the sealed hour being read, if current.
    tx: Option<HourTx>,
    /// The transaction of the next journal row (open hours: the live index).
    live_tx: Option<crate::tx::RowTx>,
    /// This hour is sorted in chain order (`order=chain` and `order`).
    chain_sort: bool,
    /// Token scope: every rejected operation of the rows read.
    skipped: u64,
    /// Wallet scope: rejected operations of this wallet after the cursor.
    wallet_skipped: Vec<SkipKey>,
    trades: Vec<(String, wallet_trades::Trade)>,
    /// Replays ([`replay_hour`]): pool events too, after the trades of their
    /// line as in the live publication, and `replayCreate` on the trades of a
    /// `create` row (funrun starts its since-creation total there).
    replay: bool,
    /// Replays: the tokens kept (`None`: every token), instead of `key`.
    mints: Option<&'a HashSet<String>>,
    /// Replays: items of rows timed outside this window are not built, only
    /// their keys kept in `dropped` (counted as the hour's operations).
    keep: Option<(i64, i64)>,
    /// Keys of the items not built, as `out` would hold them: an item built
    /// later under the same key replaces the dropped one, and the reverse.
    dropped: BTreeSet<PageKey>,
    /// Rows whose items were built.
    rows_built: u64,
}
/// `(hour, chain position, line, op)` of a rejected operation; `line` is
/// negative for a row without provider line, as in `wallet_trades`.
pub(super) type SkipKey = (i64, ChainPos, i64, u64);
/// Rejected operations of a wallet counted by a page: in the window, after the
/// cursor. Same rule as `wallet_trades` (trader and buy/sell action from the raw
/// breakdown), so the block scan, the open hours and the table agree.
fn wallet_skip(
    since: i64,
    until: i64,
    after: Option<PageKey>,
    k: SkipKey,
    ts_offset: Option<i64>,
) -> Option<SkipKey> {
    let hour = k.0;
    let in_window = ts_offset.is_none_or(|o| (since..until).contains(&(hour * HOUR + o)));
    let after_cursor = after.is_none_or(|a| k > (a.0, a.1, a.2 as i64, a.3));
    (in_window && after_cursor).then_some(k)
}
impl Scan<'_> {
    /// Token scope: the row is of `key`, or (replays) of a kept token.
    fn keeps(&self, row: &Value) -> bool {
        if !self.replay {
            return row["mint"] == self.key;
        }
        self.mints
            .is_none_or(|m| row["mint"].as_str().is_some_and(|r| m.contains(r)))
    }
    /// Operations of one row selected by the scope, keyed by provider order.
    /// `(blk, pos)` locate the row, as in `wallet_trades`.
    fn row(
        &mut self,
        row: &Value,
        hour: i64,
        (blk, pos): (u32, u32),
        out: &mut BTreeMap<PageKey, Value>,
    ) -> Result<()> {
        // Journal rows (open hours) have no order: `order` is `None` there.
        let row_order = match self.order.as_mut() {
            Some(o) => Some(o.row((blk, pos))?),
            None => None,
        };
        // A replay row timed outside `keep` builds no item: no transaction.
        let dropping = self.keep.is_some_and(|(a, b)| {
            row["timestamp"]
                .as_i64()
                .is_some_and(|ts| ts < a || ts >= b)
        });
        let row_tx = match (self.live_tx.take(), self.tx.as_mut()) {
            (Some(t), _) => t,
            (None, Some(t)) if !dropping => t.row((blk, pos))?,
            _ => crate::tx::RowTx::UNKNOWN,
        };
        let slot = row["block"].as_i64().unwrap_or(0);
        let order = self.order.as_ref();
        let op_order = |op: usize| match (order, &row_order) {
            (Some(f), Some(r)) => f.op(r, op, slot),
            _ => OpOrder::NOT_COVERED,
        };
        let chain_sort = self.chain_sort;
        let chain_pos = |o: &OpOrder| {
            if chain_sort {
                o.chain_pos(slot)
            } else {
                PROVIDER
            }
        };
        if self.wallet {
            self.trades.clear();
            wallet_trades::row_trades(row, hour, blk, pos, &mut self.trades);
            for (w, t) in &self.trades {
                if w == self.key && t.side == wallet_trades::SKIPPED {
                    let k = (
                        hour,
                        chain_pos(&op_order(t.op as usize)),
                        t.line,
                        u64::from(t.op),
                    );
                    self.wallet_skipped.extend(wallet_skip(
                        self.since,
                        self.until,
                        self.after,
                        k,
                        t.ts_offset,
                    ));
                }
            }
        }
        let token = !self.wallet;
        let Some(ts) = row["timestamp"].as_i64() else {
            self.skipped += u64::from(token);
            return Ok(());
        };
        if ts < self.since || ts >= self.until || (!self.wallet && !self.keeps(row)) {
            return Ok(());
        }
        let Some(line) = provider_line(row) else {
            self.skipped += u64::from(token);
            return Ok(());
        };
        let live = row.get("_liveLine").is_some();
        let mut ops = Vec::new();
        let rejected = ops::row_ops(row, &mut ops).skipped_ops;
        if token {
            self.skipped += rejected;
        }
        // Replay rows timed outside the window: their items would be filtered
        // out when merging. Only their keys are kept (the hour's operation
        // count, and an item of the same key replacing them or replaced).
        if dropping {
            for op in &ops {
                let o = op_order(op.op_index as usize);
                let k = (hour, chain_pos(&o), line, op.op_index as u64);
                out.remove(&k);
                self.dropped.insert(k);
            }
            if token && pool_event_head(row).is_some() {
                let k = (hour, chain_pos(&op_order(0)), line, u64::from(EVENT_OP));
                out.remove(&k);
                self.dropped.insert(k);
            }
            return Ok(());
        }
        self.rows_built += 1;
        for op in ops {
            if self.wallet
                && (op.trader.as_deref() != Some(self.key) || (self.buys && op.side != Side::Buy))
            {
                continue;
            }
            let o = op_order(op.op_index as usize);
            let k = (hour, chain_pos(&o), line, op.op_index as u64);
            if self.after.is_some_and(|a| k <= a) {
                continue;
            }
            let source = if live { "live" } else { "catchup" };
            let mut item = operation_in_order(&op, hour, line, source, &o);
            item["tx"] = crate::tx::op_json(
                &row_tx,
                line,
                Some(op.op_index as usize),
                row_order.as_ref(),
            );
            if self.replay && row["action"] == "create" {
                item["replayCreate"] = true.into();
            }
            self.dropped.remove(&k);
            out.insert(k, item);
        }
        if self.replay && token {
            let o = op_order(0);
            let k = (hour, chain_pos(&o), line, u64::from(EVENT_OP));
            let source = if live { "live" } else { "catchup" };
            if self.after.is_none_or(|a| k > a)
                && let Some(mut item) = pool_event_in_order(row, hour, line, source, &o)
            {
                item["tx"] = crate::tx::op_json(&row_tx, line, None, row_order.as_ref());
                self.dropped.remove(&k);
                out.insert(k, item);
            }
        }
        Ok(())
    }
}

fn page(
    s: &mut Store,
    open: Option<&OpenHours>,
    scope: OperationScope<'_>,
    p: &Params,
) -> Result<Value> {
    let (key, wallet, buys) = match scope {
        OperationScope::Mint(mint) => (mint, false, false),
        OperationScope::WalletBuys(wallet) => (wallet, true, true),
        OperationScope::WalletOperations(wallet) => (wallet, true, false),
    };
    let start = Instant::now();
    let live = open.map(|o| o.coverage(&s.hours)).unwrap_or_default();
    let after = parse_cursor(p)?;
    let (since, until) = window(s, &live, p, after.as_ref())?;
    let mut cov = coverage_live(s, &live, since, until)?;
    require_coverage(&cov, p)?;
    let lim = limit(p)?;
    let chain = match p.get("order").map(String::as_str) {
        None | Some("provider") => false,
        Some("chain") => true,
        Some(_) => bail!(api_err(
            400,
            "invalid_parameter",
            json!({"parameter":"order","allowed":["provider","chain"]})
        )),
    };
    // Provider-order cursors keep their scope; chain-order ones are distinct.
    let scope = format!(
        "{wallet}:{buys}:{key}:{since}:{until}{}",
        if chain { ":chain" } else { "" }
    );
    let after_key = if let Some(c) = &after {
        if c["scope"] != scope {
            bail!(api_err(400, "invalid_cursor", json!({})));
        }
        let h = c["h"]
            .as_i64()
            .ok_or_else(|| api_err(400, "invalid_cursor", json!({})))?;
        // A live cursor survives the seal of its hour from the same journal,
        // not a repair from the provider archive (different line numbering).
        let valid = if s.hours.contains_key(&h) {
            c["generation"] == generation(s, h)?
                || (c["generation"] == "live" && sealed_from_live(s, h)?)
        } else {
            live.hours.contains(&h) && c["generation"] == "live"
        };
        if !valid {
            bail!(api_err(
                409,
                "cursor_expired",
                json!({"hint":"restart pagination after repair or retention"})
            ));
        }
        let bad = || api_err(400, "invalid_cursor", json!({}));
        let pos = if chain {
            let c = c["chain"]
                .as_array()
                .filter(|c| c.len() == 3)
                .ok_or_else(bad)?;
            let n = |i: usize| c[i].as_u64().ok_or_else(bad);
            (
                n(0)?,
                u32::try_from(n(1)?).map_err(|_| bad())?,
                u16::try_from(n(2)?).map_err(|_| bad())?,
            )
        } else {
            PROVIDER
        };
        Some((
            h,
            pos,
            c["line"].as_u64().ok_or_else(bad)?,
            c["op"].as_u64().ok_or_else(bad)?,
        ))
    } else {
        None
    };
    // Chain order: was the cursor's hour sorted by its `order.t2`? An hour
    // ordered after the cursor keeps provider order for the rest of the
    // pagination, so no operation is skipped or repeated.
    let cursor_ordered = chain && after.as_ref().is_some_and(|c| c["ordered"] == true);
    let mut scan = Scan {
        key,
        wallet,
        buys,
        since,
        until,
        after: after_key,
        order: None,
        tx: None,
        live_tx: None,
        chain_sort: false,
        skipped: 0,
        wallet_skipped: Vec::new(),
        trades: Vec::new(),
        replay: false,
        mints: None,
        keep: None,
        dropped: BTreeSet::new(),
        rows_built: 0,
    };
    // Sealed hours win over a journal still lingering after its seal.
    let mut sources = sealed_sources(s, key, wallet, since, until)?;
    for h in &live.hours {
        sources.entry(*h).or_insert(Source::Live);
    }
    let wallet_id = if wallet { s.id(key)? } else { None };
    let mut items = Vec::new();
    let mut last = None;
    let mut last_ordered = false;
    let mut more = false;
    let mut frames_read = 0u64;
    for (hour, source) in sources {
        if after_key.is_some_and(|k| hour < k.0) {
            continue;
        }
        let cursor_hour = after_key.is_some_and(|a| a.0 == hour);
        scan.order = match source {
            Source::Live => None,
            _ => HourOrder::open(s, hour)?,
        };
        scan.tx = match source {
            Source::Live => None,
            _ => HourTx::open(s, hour)?,
        };
        if cursor_hour && cursor_ordered && scan.order.is_none() {
            bail!(api_err(
                409,
                "cursor_expired",
                json!({"hint":"restart pagination: the chain order of the cursor hour changed"})
            ));
        }
        scan.chain_sort = chain && scan.order.is_some() && (!cursor_hour || cursor_ordered);
        let mut selected = BTreeMap::new();
        let work = |s: &Store, frames_read: u64| {
            check_work(start, s.blocks_read + s.wallet_frames_read + frames_read)
        };
        match source {
            // Provider order differs from the physical mint-clustered block order.
            // Keep only the next page from each hour while scanning its postings.
            Source::Blocks(blocks) => {
                for block in blocks {
                    work(s, frames_read)?;
                    for (pos, row) in s.block(hour, block)?.1.iter().enumerate() {
                        scan.row(row, hour, (block, pos as u32), &mut selected)?;
                        while selected.len() > lim + 1 {
                            selected.pop_last();
                        }
                    }
                }
            }
            Source::Wallet => {
                let Some(id) = wallet_id else { continue };
                work(s, frames_read)?;
                // A page starts at its cursor and stops once full: rows come in
                // line order, so later ones only hold later operations. In
                // chain order, every row of the hour is a candidate.
                let need = lim + 1 - items.len();
                let line_order = !scan.chain_sort;
                let from_line = after_key.filter(|a| a.0 == hour && line_order).map(|a| a.2);
                let mut failed = None;
                let served =
                    s.wallet_rows(hour, id, key, (since, until), from_line, &mut |at, row| {
                        if let Err(e) = scan.row(row, hour, at, &mut selected) {
                            failed = Some(e);
                            return true;
                        }
                        while selected.len() > lim + 1 {
                            selected.pop_last();
                        }
                        line_order && selected.len() >= need
                    })?;
                if let Some(e) = failed {
                    return Err(e);
                }
                // No wallet file at the hour's revision (rebuild pending):
                // every block of the hour.
                if !served {
                    let n =
                        s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                            r.get::<_, u32>(0)
                        })?;
                    for block in 0..n {
                        work(s, frames_read)?;
                        for (pos, row) in s.block(hour, block)?.1.iter().enumerate() {
                            scan.row(row, hour, (block, pos as u32), &mut selected)?;
                            while selected.len() > lim + 1 {
                                selected.pop_last();
                            }
                        }
                    }
                }
                work(s, frames_read)?;
            }
            // Journal rows are already in line order: stop at the page end.
            Source::Live => {
                let Some(postings) = open.and_then(|o| o.postings(hour, key, wallet)) else {
                    continue;
                };
                let open = open.unwrap();
                let need = lim + 1 - items.len();
                for r in &postings.refs {
                    if after_key.is_some_and(|a| hour == a.0 && r.line < a.2) {
                        continue;
                    }
                    if selected.len() >= need {
                        break;
                    }
                    let (raw, decoded) = open.frame(&postings, r.frame)?;
                    if decoded {
                        frames_read += 1;
                    }
                    check_work(start, s.blocks_read + frames_read)?;
                    let row: Value =
                        serde_json::from_slice(&raw[r.start as usize..(r.start + r.len) as usize])?;
                    // Journal rows always carry a line: (blk, pos) is never used.
                    scan.live_tx = Some(r.tx);
                    scan.row(&row, hour, (r.frame, 0), &mut selected)?;
                }
            }
        }
        for (k, item) in selected {
            if items.len() == lim {
                more = true;
                break;
            }
            last = Some(k);
            last_ordered = scan.chain_sort;
            items.push(item);
        }
        if more {
            break;
        }
    }
    // Wallet scope: up to the last returned operation, whatever the path.
    let skipped = if wallet {
        let end = last
            .filter(|_| more)
            .map(|(h, pos, line, op): PageKey| (h, pos, line as i64, op));
        scan.wallet_skipped
            .iter()
            .filter(|k| end.is_none_or(|e| **k <= e))
            .count() as u64
    } else {
        scan.skipped
    };
    if skipped > 0 {
        cov["complete"] = false.into();
        cov["provisional"] = false.into();
        cov["normalizationSkipped"] = skipped.into();
    }
    let partial = require_coverage(&cov, p)?;
    let next = if more {
        let (h, pos, line, op) = last.unwrap();
        let generation = if s.hours.contains_key(&h) {
            generation(s, h)?
        } else {
            "live".to_owned()
        };
        let mut c = json!({"v":2,"scope":scope,"since":since,"until":until,"h":h,"line":line,"op":op,"generation":generation});
        if chain {
            c["chain"] = json!([pos.0, pos.1, pos.2]);
            c["ordered"] = last_ordered.into();
        }
        Some(cursor(&c))
    } else {
        None
    };
    Ok(
        json!({"items":items,"nextCursor":next,"sort":if chain {"chain_within_hour"} else {"provider_hour_line_operation"},"coverage":cov,"partial":partial,"retentionHorizonMs":bounds(s).0,"window":{"sinceMs":since,"untilMs":until},
        "workCost":{"blocksRead":s.blocks_read,"journalFramesDecoded":frames_read,"walletFileHours":s.wallet_file_hours,"walletFramesRead":s.wallet_frames_read}}),
    )
}
/// Blocks of one sealed hour a replay reads: the postings of the listed
/// tokens (`None`: every block).
fn replay_blocks(s: &Store, hour: i64, mints: Option<&HashSet<String>>) -> Result<BTreeSet<u32>> {
    Ok(match mints {
        Some(set) => {
            // The postings of this hour (its own day range).
            let mut b = BTreeSet::new();
            for m in set {
                if let Some(Source::Blocks(found)) =
                    sealed_sources(s, m, false, hour * HOUR, (hour + 1) * HOUR)?.remove(&hour)
                {
                    b.extend(found);
                }
            }
            b
        }
        None => {
            let n: u32 =
                s.db.query_row("SELECT blocks FROM hours WHERE hour=?1", [hour], |r| {
                    r.get(0)
                })?;
            (0..n).collect()
        }
    })
}

fn replay_scan<'a>(
    s: &Store,
    hour: i64,
    mints: Option<&'a HashSet<String>>,
    keep: Option<(i64, i64)>,
) -> Result<Scan<'a>> {
    let order = HourOrder::open(s, hour)?;
    let ordered = order.is_some();
    Ok(Scan {
        key: "",
        wallet: false,
        buys: false,
        since: i64::MIN,
        until: i64::MAX,
        after: None,
        order,
        tx: HourTx::open(s, hour)?,
        live_tx: None,
        chain_sort: ordered,
        skipped: 0,
        wallet_skipped: Vec::new(),
        trades: Vec::new(),
        replay: true,
        mints,
        keep,
        dropped: BTreeSet::new(),
        rows_built: 0,
    })
}

/// What [`replay_hour`] read of an hour file.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReplayRead {
    /// The hour has a current `order.t2` (keys in chain order).
    pub ordered: bool,
    /// Operations rejected by normalization (every row of the scope).
    pub skipped: u64,
    /// Items handed to the sink.
    pub items: u64,
    /// Items of rows timed outside `keep`, counted but not built.
    pub dropped: u64,
    /// Rows decoded, and rows whose items were built.
    pub rows_read: u64,
    pub rows_built: u64,
}

/// Every operation and pool event of one sealed hour file for a replay, of
/// the listed tokens (`None`: every token), handed to `sink` with its page
/// key, block by block (unsorted). With `keep`, the items of rows timed
/// outside it are not built: counted only ([`ReplayRead::dropped`]), the
/// items sunk are exactly those of the full read whose time is in `keep`
/// (an item's `time.ms` is its row's `timestamp`). Without, every item,
/// whatever its timestamp (the replay filters its window when merging).
///
/// The hour is planned first (postings, `order.t2`, `tx.t2`, block
/// locations in one query, files opened), then `s`'s read snapshot ends:
/// what is read after is the planned files, whatever the index becomes.
/// Blocks are read in bounded groups ([`Store::read_blocks`]).
pub(super) fn replay_hour(
    s: &mut Store,
    hour: i64,
    mints: Option<&HashSet<String>>,
    keep: Option<(i64, i64)>,
    sink: &mut dyn FnMut(PageKey, Value) -> Result<()>,
) -> Result<ReplayRead> {
    let blocks: Vec<u32> = replay_blocks(s, hour, mints)?.into_iter().collect();
    let files = match blocks.is_empty() {
        true => None,
        false => Some(s.hour_blocks(hour)?),
    };
    let mut scan = replay_scan(s, hour, mints, keep)?;
    s.end_snapshot()?;
    let mut read = ReplayRead {
        ordered: scan.order.is_some(),
        ..ReplayRead::default()
    };
    let mut selected = BTreeMap::new();
    if let Some(files) = &files {
        s.read_blocks(files, &blocks, &mut |block, rows| {
            for (pos, row) in rows.iter().enumerate() {
                scan.row(row, hour, (block, pos as u32), &mut selected)?;
            }
            read.rows_read += rows.len() as u64;
            read.dropped += scan.dropped.len() as u64;
            scan.dropped.clear();
            for (k, v) in std::mem::take(&mut selected) {
                read.items += 1;
                sink(k, v)?;
            }
            Ok(())
        })?;
    }
    read.skipped = scan.skipped;
    read.rows_built = scan.rows_built;
    Ok(read)
}

/// [`replay_hour`] as it was before window filtering and grouped reads:
/// every item, one query and one read per block, the snapshot held. Kept
/// to check the new path against (tests, `replay_prep` example).
pub(super) fn replay_hour_legacy(
    s: &mut Store,
    hour: i64,
    mints: Option<&HashSet<String>>,
    sink: &mut dyn FnMut(PageKey, Value) -> Result<()>,
) -> Result<ReplayRead> {
    let blocks = replay_blocks(s, hour, mints)?;
    let mut scan = replay_scan(s, hour, mints, None)?;
    let mut read = ReplayRead {
        ordered: scan.order.is_some(),
        ..ReplayRead::default()
    };
    let mut selected = BTreeMap::new();
    for block in blocks {
        let rows = s.block(hour, block)?.1;
        read.rows_read += rows.len() as u64;
        for (pos, row) in rows.iter().enumerate() {
            scan.row(row, hour, (block, pos as u32), &mut selected)?;
        }
        for (k, v) in std::mem::take(&mut selected) {
            read.items += 1;
            sink(k, v)?;
        }
    }
    read.skipped = scan.skipped;
    read.rows_built = scan.rows_built;
    Ok(read)
}

pub fn token_operations(s: &mut Store, mint: &str, p: &Params) -> Result<Value> {
    page(s, None, OperationScope::Mint(mint), p)
}
pub fn wallet_buys(s: &mut Store, wallet: &str, p: &Params) -> Result<Value> {
    page(s, None, OperationScope::WalletBuys(wallet), p)
}
pub fn wallet_operations(s: &mut Store, wallet: &str, p: &Params) -> Result<Value> {
    page(s, None, OperationScope::WalletOperations(wallet), p)
}
pub fn token_operations_live(
    s: &mut Store,
    o: &OpenHours,
    mint: &str,
    p: &Params,
) -> Result<Value> {
    page(s, Some(o), OperationScope::Mint(mint), p)
}
pub fn wallet_buys_live(s: &mut Store, o: &OpenHours, wallet: &str, p: &Params) -> Result<Value> {
    page(s, Some(o), OperationScope::WalletBuys(wallet), p)
}
pub fn wallet_operations_live(
    s: &mut Store,
    o: &OpenHours,
    wallet: &str,
    p: &Params,
) -> Result<Value> {
    page(s, Some(o), OperationScope::WalletOperations(wallet), p)
}

#[derive(Default)]
struct Volume {
    buy: i128,
    sell: i128,
    buys: u64,
    sells: u64,
    skipped: u64,
}
impl Volume {
    fn add(&mut self, curves: &Curves, quote: &str, since: i64, until: i64) -> Result<()> {
        self.skipped += curves.skipped_ops;
        for ((_, q), series) in &curves.series {
            if q != quote {
                continue;
            }
            for (&m, c) in &series.minutes {
                if (m as i64) * 60_000 < since || (m as i64) * 60_000 >= until {
                    continue;
                }
                if c.buy_quote < 0 || c.sell_quote < 0 {
                    self.skipped += c.buys + c.sells;
                    continue;
                }
                self.buy = self
                    .buy
                    .checked_add(c.buy_quote)
                    .context("volume overflow")?;
                self.sell = self
                    .sell
                    .checked_add(c.sell_quote)
                    .context("volume overflow")?;
                self.buys += c.buys;
                self.sells += c.sells;
            }
        }
        Ok(())
    }
    fn total(&self) -> Result<i128> {
        self.buy.checked_add(self.sell).context("volume overflow")
    }
}
fn scaled(s: &str) -> Result<i128> {
    let bad = || api_err(400, "invalid_amount", json!({"value":s}));
    let (v, scale) = dec(&Value::String(s.into())).ok_or_else(bad)?;
    if v < 0 || scale > AGG_SCALE {
        return Err(bad());
    }
    v.checked_mul(10i128.pow(AGG_SCALE - scale)).ok_or_else(bad)
}
pub fn volume_search(s: &Store, p: &Params) -> Result<Value> {
    search(s, None, p)
}
pub fn volume_search_live(s: &Store, o: &dyn LiveCurves, p: &Params) -> Result<Value> {
    search(s, Some(o), p)
}
fn search(s: &Store, open: Option<&dyn LiveCurves>, p: &Params) -> Result<Value> {
    let start = Instant::now();
    let live = open.map(|o| o.coverage(&s.hours)).unwrap_or_default();
    let since = integer(p, "since", -1)?;
    let until = integer(p, "until", -1)?;
    if since < 0
        || since % 60 != 0
        || until % 60 != 0
        || until <= since
        || until.saturating_sub(since) > MAX_WINDOW_MS / 1000
        || until > i64::MAX / 1000
    {
        bail!(api_err(400, "invalid_window", json!({})));
    }
    if p.get("currency")
        .is_some_and(|x| x.eq_ignore_ascii_case("usd"))
    {
        bail!(api_err(
            400,
            "usd_volume_unavailable",
            json!({"reason":"THP2 candles do not contain USD valuations"})
        ));
    }
    let quote = p.get("quote").map(String::as_str).unwrap_or(SOL_MINT);
    let scale = ops::known_quote_decimals(quote).unwrap_or(18) as u32;
    let min = p.get("min").map(|v| scaled(v)).transpose()?.unwrap_or(0);
    let max = p
        .get("max")
        .map(|v| scaled(v))
        .transpose()?
        .unwrap_or(i128::MAX);
    let lim = limit(p)?;
    require_coverage(&coverage_live(s, &live, since * 1000, until * 1000)?, p)?;
    let mut by_mint: HashMap<u32, Volume> = HashMap::new();
    let days = [since / 86400, (until - 1) / 86400];
    let mut add = |mint: u32, data: &[u8]| -> Result<()> {
        by_mint.entry(mint).or_default().add(
            &Curves::decode(data)?,
            quote,
            since * 1000,
            until * 1000,
        )
    };
    if until - since >= 86400 {
        // Nearly every token of the day is active: one scan beats a second lookup per token.
        let mut st =
            s.db.prepare("SELECT mint,day,hod,curves FROM token_days WHERE day>=?1 AND day<=?2")?;
        let mut rows = st.query(days)?;
        while let Some(row) = rows.next()? {
            check_work(start, 0)?;
            if s.published(row.get(1)?, row.get(2)?) {
                add(row.get(0)?, &row.get::<_, Vec<u8>>(3)?)?;
            }
        }
    } else {
        // Curves hold a whole day; decode only those of tokens with rows in an hour around the
        // window. One hour of margin each side: the live handoff and hour merges can store an
        // event in a neighbouring hour's file.
        let first_hour = since / 3600 - 1;
        let end_hour = (until / 3600).saturating_add(i64::from(until % 3600 != 0)) + 1;
        let mut st =
            s.db.prepare("SELECT mint,day,hod,blocks FROM token_days WHERE day>=?1 AND day<=?2")?;
        let mut curves =
            s.db.prepare("SELECT curves FROM token_days WHERE mint=?1 AND day=?2 AND hod=?3")?;
        let mut rows = st.query(days)?;
        while let Some(row) = rows.next()? {
            check_work(start, 0)?;
            let (mint, day, hod): (u32, i64, i64) = (row.get(0)?, row.get(1)?, row.get(2)?);
            if !s.published(day, hod) {
                continue;
            }
            let active = parse_entries(&row.get::<_, Vec<u8>>(3)?, 4)?
                .iter()
                .any(|e| (first_hour..end_hour).contains(&(day * 24 + e[0] as i64)));
            if active {
                let data: Vec<u8> = curves.query_row(params![mint, day, hod], |r| r.get(0))?;
                add(mint, &data)?;
            }
        }
    }
    // Open hours add in-memory curves (no SQLite work). Mints active there are
    // merged by address; sealed ids are resolved only when an open hour applies.
    let mut by_address: HashMap<String, Volume> = HashMap::new();
    if let Some(o) = open.filter(|_| !live.hours.is_empty()) {
        o.each_curves(&live.hours, &mut |mint, c| {
            check_work(start, 0)?;
            by_address
                .entry(mint.to_owned())
                .or_default()
                .add(c, quote, since * 1000, until * 1000)
        })?;
        by_address.retain(|_, v| v.buys + v.sells + v.skipped > 0);
    }
    let merged: Vec<(Result<String, u32>, Volume)> = if by_address.is_empty() {
        by_mint.into_iter().map(|(id, v)| (Err(id), v)).collect()
    } else {
        for (id, v) in by_mint {
            check_work(start, 0)?;
            let e = by_address.entry(s.address(id)?).or_default();
            e.buy = e.buy.checked_add(v.buy).context("volume overflow")?;
            e.sell = e.sell.checked_add(v.sell).context("volume overflow")?;
            e.buys += v.buys;
            e.sells += v.sells;
            e.skipped += v.skipped;
        }
        by_address.into_iter().map(|(m, v)| (Ok(m), v)).collect()
    };
    let mut cov = coverage_live(s, &live, since * 1000, until * 1000)?;
    let skipped: u64 = merged.iter().map(|v| v.1.skipped).sum();
    if skipped > 0 {
        cov["provisional"] = false.into();
        cov["complete"] = false.into();
        cov["normalizationSkipped"] = skipped.into();
    }
    let partial = require_coverage(&cov, p)?;
    let scope = format!("volume:{quote}:{since}:{until}:{min}:{max}");
    let after = parse_cursor(p)?;
    let after = after
        .map(|c| -> Result<(i128, String)> {
            if c["scope"] != scope {
                bail!(api_err(400, "invalid_cursor", json!({})));
            }
            Ok((
                c["amount"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .ok_or_else(|| api_err(400, "invalid_cursor", json!({})))?,
                c["mint"]
                    .as_str()
                    .ok_or_else(|| api_err(400, "invalid_cursor", json!({})))?
                    .into(),
            ))
        })
        .transpose()?;
    let mut sorted = Vec::new();
    for (key, v) in merged {
        let amount = v.total()?;
        if v.buys + v.sells == 0 || amount < min || amount > max {
            continue;
        }
        let mint = match key {
            Ok(mint) => mint,
            Err(id) => s.address(id)?,
        };
        if after
            .as_ref()
            .is_some_and(|(a, m)| amount > *a || (amount == *a && mint <= *m))
        {
            continue;
        }
        sorted.push((amount, mint, v));
    }
    sorted.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let more = sorted.len() > lim;
    sorted.truncate(lim);
    let next = if more {
        sorted
            .last()
            .map(|(a, m, _)| cursor(&json!({"v":2,"scope":scope,"amount":a.to_string(),"mint":m})))
    } else {
        None
    };
    let items:Vec<_>=sorted.into_iter().map(|(a,m,v)|json!({"mint":m,"volume":dec_text(a,18),"buyVolume":dec_text(v.buy,18),"sellVolume":dec_text(v.sell,18),"buys":v.buys,"sells":v.sells,"volumeRaw":(a/10i128.pow(18-scale)).to_string()})).collect();
    Ok(
        json!({"items":items,"nextCursor":next,"unit":quote,"scale":scale,"partial":partial,"coverage":cov,"window":{"since":since,"until":until},"definition":"sum of buy and sell quote amounts across pools"}),
    )
}

/// THP2 retains a rolling window, so a creation outside it cannot establish a lifetime total.
pub fn token_totals(s: &mut Store, mint: &str, p: &Params) -> Result<Value> {
    totals(s, None, mint, p)
}
pub fn token_totals_live(
    s: &mut Store,
    o: &dyn LiveCurves,
    mint: &str,
    p: &Params,
) -> Result<Value> {
    totals(s, Some(o), mint, p)
}
/// `creation` of `/totals`: the `create` row of a sealed hour (`null` while
/// the token was created in an open hour: see `with_events` reads).
fn creation_of(row: &Value) -> Value {
    let decimals = row["decimals"].as_u64().and_then(|d| u8::try_from(d).ok());
    json!({"timeMs": row["timestamp"].as_i64(), "slot": row["block"].as_i64(),
        "signature": row["signature"].as_str(),
        "signer": row["txSigner"].as_str(), "creator": row["creatorFeeAddress"].as_str(),
        "pool": row["poolId"].as_str(),
        "initialBuyRaw": decimals.and_then(|d| ops::raw_units(row.get("initialBuy")?, d)).map(|n| n.to_string())})
}

/// Token metadata of a provider row, copied verbatim (`null` when absent).
const METADATA_FIELDS: [&str; 12] = [
    "name",
    "symbol",
    "uri",
    "supply",
    "decimals",
    "tokenProgram",
    "mintAuthority",
    "freezeAuthority",
    "quoteMint",
    "quoteName",
    "quoteSymbol",
    "quoteUri",
];

/// `metadata` of `/totals` and `/info` from one row of the mint; `None` for a
/// row carrying none of name, symbol, uri, supply, decimals.
fn metadata_of(row: &Value, source: &str) -> Option<Value> {
    if !METADATA_FIELDS[..5]
        .iter()
        .any(|k| row.get(*k).is_some_and(|v| !v.is_null()))
    {
        return None;
    }
    let mut m: serde_json::Map<String, Value> = METADATA_FIELDS
        .iter()
        .map(|k| (k.to_string(), row.get(*k).cloned().unwrap_or(Value::Null)))
        .collect();
    m.insert("asOfMs".into(), row["timestamp"].as_i64().into());
    m.insert("slot".into(), row["block"].as_i64().into());
    m.insert("signature".into(), row["signature"].as_str().into());
    m.insert("source".into(), source.into());
    Some(Value::Object(m))
}

/// `(hour, block, first row, rows)` of each posting of a token in the stored
/// hours around `[since, until)`, in row order: by hour, then by the hour row
/// of the posting (its block's `row_start` plus its first row). Not by block
/// id: a re-cut hour (`upgrade-hours`) numbers its new blocks after the old
/// ones, so the highest id is not the last rows.
fn token_postings(
    s: &Store,
    mint: &str,
    since: i64,
    until: i64,
) -> Result<Vec<(i64, u32, u32, u32)>> {
    let Some(id) = s.id(mint)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut row_start =
        s.db.prepare_cached("SELECT row_start FROM blocks WHERE hour=?1 AND id=?2")?;
    for (day, data) in s.token_days(id, "blocks", since / HOUR / 24 - 1, until / HOUR / 24 + 1)? {
        for e in parse_entries(&data, 4)? {
            let hour = day * 24 + e[0] as i64;
            if s.hours.contains_key(&hour) {
                let (block, start) = (u32::try_from(e[1])?, u32::try_from(e[2])?);
                let first: u64 = row_start
                    .query_row(params![hour, block], |r| r.get(0))
                    .optional()?
                    .unwrap_or(0);
                out.push((
                    (hour, first + u64::from(start)),
                    (hour, block, start, u32::try_from(e[3])?),
                ));
            }
        }
    }
    out.sort_unstable();
    Ok(out.into_iter().map(|(_, p)| p).collect())
}

/// Latest known metadata of a mint, without a scan: its last row (highest
/// provider line) in the newest open hour holding postings of it, else the
/// last row of its last posting in the stored hours (blocks are sorted by
/// mint then line), decoded alone (`block_rows`). The names (`name`,
/// `symbol`, `uri`) of sealed hours are not in the blocks: they come from
/// `tokens.t2` ([`sealed_names`]).
fn latest_metadata(
    s: &mut Store,
    open: Option<&dyn LiveCurves>,
    live: &LiveCoverage,
    mint: &str,
    postings: &[(i64, u32, u32, u32)],
) -> Result<Option<Value>> {
    let mut found = None;
    if let Some(o) = open.filter(|_| !live.hours.is_empty())
        && let Some(r) = o.latest_row(&live.hours, mint)?
        && let Some(mut m) = metadata_of(&r, "open")
    {
        // The journal keeps the names (capped at projection).
        if token_meta::FIELDS.iter().any(|k| !m[*k].is_null()) {
            m["namesAsOfMs"] = m["asOfMs"].clone();
            m["namesTruncated"] = (r["_namesTruncated"] == true).into();
        }
        found = Some(m);
    }
    if found.is_none()
        && let Some(&(hour, block, start, len)) = postings.last()
    {
        // A row without metadata (a fee event): the rows just before it.
        let positions: Vec<u32> =
            (start + len.saturating_sub(METADATA_LOOKBACK)..start + len).collect();
        let rows = s.block_rows(hour, block, &positions)?;
        found = rows
            .iter()
            .rev()
            .filter(|r| r["mint"] == mint)
            .find_map(|r| metadata_of(r, "sealed"));
    }
    let named = found
        .as_ref()
        .is_some_and(|m| token_meta::FIELDS.iter().any(|k| !m[*k].is_null()));
    if named {
        return Ok(found);
    }
    let Some((_, e)) = sealed_names(s, mint, postings)? else {
        return Ok(found);
    };
    let mut m = found.unwrap_or_else(|| {
        let mut m: serde_json::Map<String, Value> = METADATA_FIELDS
            .iter()
            .map(|k| (k.to_string(), Value::Null))
            .collect();
        m.insert("asOfMs".into(), e.latest.time_ms.into());
        m.insert("slot".into(), e.latest.slot.into());
        m.insert("signature".into(), Value::Null);
        m.insert("source".into(), "sealed".into());
        Value::Object(m)
    });
    put_names(&mut m, &e.latest);
    Ok(Some(m))
}
/// Rows of the last posting decoded for `metadata` (partial decode: about
/// one millisecond per row on real blocks).
const METADATA_LOOKBACK: u32 = 8;

/// Writes the names of `seen` into a `metadata` object, with the time of
/// the row they come from and whether one was cut.
fn put_names(m: &mut Value, seen: &token_meta::Seen) {
    m["name"] = seen.names.name.clone().into();
    m["symbol"] = seen.names.symbol.clone().into();
    m["uri"] = seen.names.uri.clone().into();
    m["namesAsOfMs"] = seen.time_ms.into();
    m["namesTruncated"] = seen.names.truncated.into();
}

/// The names of `mint` in the newest sealed hour that has them
/// (`tokens.t2`), among the hours of its postings. Hours sealed before
/// names were kept have no file and are skipped.
pub fn sealed_names(
    s: &Store,
    mint: &str,
    postings: &[(i64, u32, u32, u32)],
) -> Result<Option<(i64, token_meta::Entry)>> {
    let mut hours: Vec<i64> = postings.iter().map(|p| p.0).collect();
    hours.dedup();
    for hour in hours.into_iter().rev() {
        if let Some(e) = hour_names(s, hour, mint)? {
            return Ok(Some((hour, e)));
        }
    }
    Ok(None)
}

/// The `tokens.t2` entry of `mint` in `hour`, if any.
fn hour_names(s: &Store, hour: i64, mint: &str) -> Result<Option<token_meta::Entry>> {
    let Some(name) = s.hours.get(&hour) else {
        return Ok(None);
    };
    match token_meta::TokenFile::open(&s.directory().join("hours").join(name))? {
        Some(f) => f.get(mint),
        None => Ok(None),
    }
}

/// `/v1/tokens/{mint}/info`: latest known metadata and the creation, without
/// volumes or curves. Decodes at most two rows (or one journal frame): the
/// creation is the first row of the token's first posting in the retained
/// hours, when that row is its `create`. The creation's names come from its
/// hour's `tokens.t2`, as in [`token_totals`].
pub fn token_info(s: &mut Store, mint: &str) -> Result<Value> {
    info(s, None, mint)
}
pub fn token_info_live(s: &mut Store, o: &dyn LiveCurves, mint: &str) -> Result<Value> {
    info(s, Some(o), mint)
}
fn info(s: &mut Store, open: Option<&dyn LiveCurves>, mint: &str) -> Result<Value> {
    let live = open.map(|o| o.coverage(&s.hours)).unwrap_or_default();
    let (since, until) = bounds(s);
    let postings = token_postings(s, mint, since, until)?;
    let mut creation = Value::Null;
    let mut created = None;
    let mut create_hour = None;
    if let Some(&(hour, block, start, _)) = postings.first().filter(|p| p.3 > 0)
        && let Some(row) = s
            .block_rows(hour, block, &[start])?
            .first()
            .filter(|r| r["mint"] == mint && r["action"] == "create")
    {
        created = row["timestamp"].as_i64();
        creation = creation_of(row);
        create_hour = Some(hour);
    }
    if let Some(hour) = create_hour
        && let Some(e) = hour_names(s, hour, mint)?
        && let Some(c) = creation.as_object_mut()
    {
        let seen = e.creation.as_ref().unwrap_or(&e.latest);
        c.insert("name".into(), seen.names.name.clone().into());
        c.insert("symbol".into(), seen.names.symbol.clone().into());
        c.insert("uri".into(), seen.names.uri.clone().into());
    }
    if postings.is_empty()
        && let Some(o) = open.filter(|_| !live.hours.is_empty())
    {
        created = o.summary(&live.hours, mint).created.map(|c| c.0);
    }
    let metadata = latest_metadata(s, open, &live, mint, &postings)?;
    Ok(
        json!({"mint":mint,"known":!postings.is_empty() || metadata.is_some() || created.is_some(),
        "createdMs":created,"creation":creation,"metadata":metadata}),
    )
}

fn totals(s: &mut Store, open: Option<&dyn LiveCurves>, mint: &str, p: &Params) -> Result<Value> {
    let start = Instant::now();
    let live = open.map(|o| o.coverage(&s.hours)).unwrap_or_default();
    let live_until = live.until.filter(|_| !live.hours.is_empty());
    let quote = p.get("quote").map(String::as_str).unwrap_or(SOL_MINT);
    let scale = ops::known_quote_decimals(quote).unwrap_or(18) as u32;
    let (since, until) = bounds(s);
    let requested_since = if s.directory().join("live/handoff_ms").exists() {
        crate::ingestion::retention_start(s.directory(), now_ms())
    } else {
        since
    };
    let requested_until = if let Some(u) = live_until {
        u.max(until)
    } else if s.directory().join("live/handoff_ms").exists() {
        now_ms().div_euclid(HOUR) * HOUR
    } else {
        until
    };
    let mut v = Volume::default();
    let mut created = None;
    let mut creation = Value::Null;
    let mut creation_complete = false;
    let mut create_hour = None;
    let id = s.id(mint)?;
    if let Some(id) = id {
        for (_, data) in s.token_days(id, "curves", since / HOUR / 24, until / HOUR / 24)? {
            check_work(start, s.blocks_read)?;
            v.add(&Curves::decode(&data)?, quote, since, until)?;
        }
        'find: for (hour, source) in sealed_sources(s, mint, false, since, until)? {
            let Source::Blocks(blocks) = source else {
                continue;
            };
            for block in blocks {
                check_work(start, s.blocks_read)?;
                for row in s.block(hour, block)?.1 {
                    if row["mint"] == mint && row["action"] == "create" {
                        created = row["timestamp"].as_i64();
                        creation = creation_of(row);
                        creation_complete = ops::row_ops(row, &mut Vec::new()).skipped_ops == 0;
                        create_hour = Some(hour);
                        break 'find;
                    }
                }
            }
        }
    }
    // Names of the creation: its hour's `tokens.t2`.
    if let Some(hour) = create_hour
        && let Some(e) = hour_names(s, hour, mint)?
        && let Some(c) = creation.as_object_mut()
    {
        let seen = e.creation.as_ref().unwrap_or(&e.latest);
        c.insert("name".into(), seen.names.name.clone().into());
        c.insert("symbol".into(), seen.names.symbol.clone().into());
        c.insert("uri".into(), seen.names.uri.clone().into());
    }
    let postings = token_postings(s, mint, since, until)?;
    let metadata = latest_metadata(s, open, &live, mint, &postings)?;
    // Open hours follow the sealed ones; their rows are counted once, by journal hour.
    if let Some(o) = open.filter(|_| !live.hours.is_empty()) {
        let summary = o.summary(&live.hours, mint);
        for c in &summary.curves {
            v.add(c, quote, i64::MIN, i64::MAX)?;
        }
        if created.is_none()
            && let Some((ts, complete)) = summary.created
        {
            created = Some(ts);
            creation_complete = complete;
        }
    }
    // Open-hour rows may have arrived after `live` was read: take the edge again
    // so `asOfMs` is never older than a counted row.
    let live_until = match open.filter(|_| live_until.is_some()) {
        Some(o) => o.coverage(&s.hours).until.max(live_until),
        None => live_until,
    };
    let as_of = live_until.map_or(until, |u| u.max(until));
    let cov = coverage_live(
        s,
        &live,
        created.unwrap_or(requested_since),
        requested_until,
    )?;
    if cov["preparing"] == true {
        require_coverage(&cov, p)?;
    }
    let complete = if let Some(c) = created {
        coverage_live(s, &live, c, as_of)?["complete"] == true
            && v.skipped == 0
            && ops::known_quote_decimals(quote).is_some()
            && creation_complete
            && v.buy % 10i128.pow(18 - scale) == 0
            && v.sell % 10i128.pow(18 - scale) == 0
    } else {
        false
    };
    let raw = |x: i128| (x / 10i128.pow(18 - scale)).to_string();
    Ok(
        json!({"mint":mint,"quoteMint":quote,"cumulativeRaw":raw(v.total()?),"buyRaw":raw(v.buy),"sellRaw":raw(v.sell),"buys":v.buys,"sells":v.sells,
        "known":id.is_some() || created.is_some() || v.buys + v.sells > 0,"asOfMs":as_of,
        "scope":if live_until.is_some() {"retained_sealed_and_open_hours"} else {"retained_sealed_hours"},"coverage":cov,"partial":cov["complete"]!=true,
        "sinceCreation":{"complete":complete,"createdMs":created,"reason":if complete {None}else{Some("creation, retained hours or collection coverage incomplete")}},
        "creation":creation,"metadata":metadata}),
    )
}
