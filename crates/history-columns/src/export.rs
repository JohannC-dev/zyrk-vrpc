//! Exported hours: one [`HourBatch`] as a self-describing columnar file, for
//! running programs on a user's machine (`zyrk export`, `zyrk dev`).
//!
//! An exported hour is the zstd frame of a `ZHB1` buffer:
//!
//! ```text
//! "ZHB1" | u32 LE header length | header JSON (UTF-8) | zero padding to 8 |
//! column bytes, little-endian, each at an 8-aligned absolute offset
//! ```
//!
//! The header holds the scalars of the batch (`hour`, `source`, `complete`,
//! `skipped`, `length`), its `addresses` dictionary, `signatures` when the
//! read asked for them, and `columns`: `[name, type, offset]` for every typed
//! column, with the JavaScript names of the SDK (`market.tokenReserve`,
//! `order.txIndex`). `type` is `u8`, `u16`, `u32`, `i32`, `u64` or `f64`; the
//! byte length is `length × size`. A reader maps each column onto a typed
//! array of that type without parsing anything: the arrays are the bytes the
//! sandbox would hand to V8 (`NaN` payloads included).
//!
//! [`hour_response`] is the body of `GET /v1/history/{token|wallet}/{key}` on
//! funrun (`/v1/functions/history/...` through the gateway): one hour per
//! request, read by the same [`ColumnsReader`] as the sandbox.
use crate::ColumnsReader;
use base64::Engine as _;
use funrun_proto::columns::{
    BatchSource, HistoryReader, HourBatch, MarketColumns, OrderColumns, ReadError, ReadRequest,
    Scope, SideFilter,
};
use serde_json::{Value, json};

pub const MAGIC: &[u8; 4] = b"ZHB1";
/// `format` of [`hour_response`].
pub const RESPONSE_FORMAT: &str = "zyrk-hour/1";
/// zstd level of an exported hour: close to the best ratio, still fast to write.
pub const ZSTD_LEVEL: i32 = 9;

/// Little-endian bytes of a column.
trait Le: Copy {
    const TYPE: &'static str;
    fn put(self, out: &mut Vec<u8>);
}
macro_rules! le {
    ($($t:ty => $name:literal),*) => {$(
        impl Le for $t {
            const TYPE: &'static str = $name;
            fn put(self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }
    )*};
}
le!(u8 => "u8", u16 => "u16", u32 => "u32", i32 => "i32", u64 => "u64", f64 => "f64");

struct Writer {
    data: Vec<u8>,
    columns: Vec<Value>,
}
impl Writer {
    fn column<T: Le>(&mut self, name: &str, values: &[T]) {
        while !self.data.len().is_multiple_of(8) {
            self.data.push(0);
        }
        self.columns
            .push(json!([name, T::TYPE, self.data.len() as u64]));
        for v in values {
            v.put(&mut self.data);
        }
    }
}

/// The `ZHB1` buffer of a batch (not compressed).
pub fn encode_hour(b: &HourBatch) -> Vec<u8> {
    let mut w = Writer {
        data: Vec::new(),
        columns: Vec::new(),
    };
    w.column("line", &b.line);
    w.column("op", &b.op);
    w.column("slot", &b.slot);
    w.column("timeMs", &b.time_ms);
    w.column("receivedMs", &b.received_ms);
    w.column("side", &b.side);
    w.column("protocol", &b.protocol);
    w.column("mint", &b.mint);
    w.column("pool", &b.pool);
    w.column("trader", &b.trader);
    w.column("quoteMint", &b.quote_mint);
    w.column("tokenRaw", &b.token_raw);
    w.column("tokenDecimals", &b.token_decimals);
    w.column("quoteRaw", &b.quote_raw);
    w.column("quoteDecimals", &b.quote_decimals);
    w.column("tokenAmount", &b.token_amount);
    w.column("quoteAmount", &b.quote_amount);
    w.column("price", &b.price);
    w.column("priceSol", &b.price_sol);
    w.column("priceUsd", &b.price_usd);
    w.column("quotePriceUsd", &b.quote_price_usd);
    w.column("usdValue", &b.usd_value);
    if let Some(m) = &b.market {
        market(&mut w, m);
    }
    if let Some(o) = &b.order {
        order(&mut w, o);
    }
    let mut header = json!({
        "hour": b.hour,
        "source": match b.source { BatchSource::Sealed => "sealed", BatchSource::Live => "live" },
        "complete": b.complete,
        "skipped": b.skipped,
        "length": b.len,
        "addresses": b.addresses,
        "market": b.market.is_some(),
        "order": b.order.is_some(),
        "columns": Value::Null,
    });
    if let Some(s) = &b.signatures {
        header["signatures"] = json!(s);
    }
    // Offsets are absolute: the header length must be known first. The
    // padding absorbs any length, so two passes are enough.
    let mut base = 0usize;
    loop {
        let columns: Vec<Value> = w
            .columns
            .iter()
            .map(|c| json!([c[0], c[1], c[2].as_u64().unwrap() as usize + base]))
            .collect();
        header["columns"] = Value::Array(columns);
        let text = serde_json::to_vec(&header).expect("header is JSON");
        let start = (8 + text.len()).next_multiple_of(8);
        if start == base {
            let mut out = Vec::with_capacity(start + w.data.len());
            out.extend_from_slice(MAGIC);
            out.extend_from_slice(&(text.len() as u32).to_le_bytes());
            out.extend_from_slice(&text);
            out.resize(start, 0);
            out.extend_from_slice(&w.data);
            return out;
        }
        base = start;
    }
}

fn market(w: &mut Writer, m: &MarketColumns) {
    w.column("market.tokenReserve", &m.token_reserve);
    w.column("market.quoteReserve", &m.quote_reserve);
    w.column("market.virtualTokenReserve", &m.virtual_token_reserve);
    w.column("market.virtualQuoteReserve", &m.virtual_quote_reserve);
    w.column("market.poolFeeBps", &m.pool_fee_bps);
    w.column("market.routeFeeBps", &m.route_fee_bps);
    w.column("market.holderRewardsBps", &m.holder_rewards_bps);
    w.column("market.creatorFeeRecipient", &m.creator_fee_recipient);
    w.column("market.signer", &m.signer);
    w.column("market.priorityFeeRaw", &m.priority_fee_raw);
    w.column("market.flags", &m.flags);
    w.column("market.event", &m.event);
}

fn order(w: &mut Writer, o: &OrderColumns) {
    w.column("order.txIndex", &o.tx_index);
    w.column("order.eventIndex", &o.event_index);
    w.column("order.blockTimeMs", &o.block_time_ms);
    w.column("order.flags", &o.flags);
}

/// The file content of an exported hour: zstd of [`encode_hour`].
pub fn compress_hour(b: &HourBatch) -> Vec<u8> {
    zstd::bulk::compress(&encode_hour(b), ZSTD_LEVEL).expect("zstd in memory")
}

/// A read request from the query of the export route. `allow_partial`
/// defaults to `true`: an export keeps incomplete hours and their flags, and
/// the local runner applies `partial_coverage` itself, as the sandbox would.
pub fn request_from_query(
    scope: &str,
    key: &str,
    query: &[(String, String)],
) -> Result<ReadRequest, ReadError> {
    let bad = |message: String| ReadError {
        code: "invalid_argument".into(),
        message,
        retry_after_ms: None,
    };
    let valid_key = (32..=44).contains(&key.len())
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() && !matches!(c, b'0' | b'O' | b'I' | b'l'));
    if !valid_key {
        return Err(bad("expected a base58 address".into()));
    }
    let scope = match scope {
        "token" => Scope::Token(key.into()),
        "wallet" => Scope::Wallet(key.into()),
        other => return Err(bad(format!("unknown scope {other}: token or wallet"))),
    };
    let get = |name: &str| query.iter().rev().find(|(k, _)| k == name).map(|(_, v)| v);
    let ms = |name: &str| -> Result<Option<i64>, ReadError> {
        get(name)
            .map(|v| {
                v.parse::<i64>()
                    .map_err(|_| bad(format!("{name} must be an integer")))
            })
            .transpose()
    };
    let flag = |name: &str, default: bool| -> Result<bool, ReadError> {
        match get(name).map(String::as_str) {
            None => Ok(default),
            Some("true" | "1") => Ok(true),
            Some("false" | "0") => Ok(false),
            Some(_) => Err(bad(format!("{name} must be true or false"))),
        }
    };
    let (Some(since_ms), Some(until_ms)) = (ms("since_ms")?, ms("until_ms")?) else {
        return Err(ReadError {
            code: "invalid_window".into(),
            message: "since_ms and until_ms are required".into(),
            retry_after_ms: None,
        });
    };
    let side = match get("side").map(String::as_str) {
        None | Some("any") => SideFilter::Any,
        Some("buy") => SideFilter::Buy,
        Some("sell") => SideFilter::Sell,
        Some(_) => return Err(bad("side must be buy, sell or any".into())),
    };
    let with_events = flag("with_events", false)?;
    Ok(ReadRequest {
        scope,
        since_ms,
        until_ms,
        side,
        with_signatures: flag("with_signatures", false)?,
        allow_partial: flag("allow_partial", true)?,
        after_hour: ms("after_hour")?,
        with_market: flag("with_market", false)? || with_events,
        with_events,
        with_order: flag("with_order", false)?,
    })
}

/// HTTP status of a read error.
pub fn status_of(e: &ReadError) -> u16 {
    match e.code.as_str() {
        "storage_busy" | "history_preparing" | "history_unavailable" => 503,
        _ => 400,
    }
}

/// `(status, body)` of the export route: the next hour of the read after
/// `after_hour`, with the coverage of the whole window (the local runner
/// derives `partial_coverage` and `complete` of narrower windows from it).
pub fn hour_response(reader: &ColumnsReader, r: &ReadRequest) -> (u16, Value) {
    let failure = |e: ReadError| {
        let kind = if status_of(&e) == 503 {
            "infrastructure"
        } else {
            "program"
        };
        (
            status_of(&e),
            json!({"error": {"kind": kind, "code": e.code, "message": e.message},
                   "retryAfterMs": e.retry_after_ms}),
        )
    };
    let coverage = match reader.coverage(r.since_ms, r.until_ms) {
        Ok(c) => c,
        Err(e) => return failure(e),
    };
    match reader.read_hour(r) {
        Err(e) => failure(e),
        Ok(None) => (
            200,
            json!({"format": RESPONSE_FORMAT, "coverage": coverage, "batch": null}),
        ),
        Ok(Some(b)) => {
            let raw = encode_hour(&b);
            let packed = zstd::bulk::compress(&raw, ZSTD_LEVEL).expect("zstd in memory");
            (
                200,
                json!({
                    "format": RESPONSE_FORMAT,
                    "coverage": coverage,
                    "batch": {
                        "hour": b.hour,
                        "length": b.len,
                        "bytes": raw.len(),
                        "zstd": base64::engine::general_purpose::STANDARD.encode(packed),
                    },
                }),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn columns_are_aligned_and_complete() {
        let mut b = HourBatch {
            hour: 498_349,
            len: 2,
            addresses: vec!["a".into(), "b".into()],
            line: vec![1, 2],
            op: vec![0, 1],
            slot: vec![1.0, 2.0],
            time_ms: vec![3.0, 4.0],
            received_ms: vec![f64::NAN, 5.0],
            side: vec![0, 1],
            protocol: vec![0, 1],
            mint: vec![0, 0],
            pool: vec![1, -1],
            trader: vec![-1, 1],
            quote_mint: vec![1, 1],
            token_raw: vec![u64::MAX, 7],
            token_decimals: vec![6, 6],
            quote_raw: vec![9, 10],
            quote_decimals: vec![9, 9],
            token_amount: vec![1.5, 2.5],
            quote_amount: vec![0.1, 0.2],
            price: vec![f64::NAN; 2],
            price_sol: vec![f64::NAN; 2],
            price_usd: vec![f64::NAN; 2],
            quote_price_usd: vec![f64::NAN; 2],
            usd_value: vec![f64::NAN; 2],
            signatures: Some(vec![None, Some("sig".into())]),
            ..Default::default()
        };
        b.order = Some(OrderColumns {
            tx_index: vec![1, u32::MAX],
            event_index: vec![0, u16::MAX],
            block_time_ms: vec![1.0, f64::NAN],
            flags: vec![1, 32],
        });
        let raw = encode_hour(&b);
        assert_eq!(&raw[..4], MAGIC);
        let n = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
        let header: Value = serde_json::from_slice(&raw[8..8 + n]).unwrap();
        let columns = header["columns"].as_array().unwrap();
        assert_eq!(columns.len(), 22 + 4);
        for c in columns {
            assert_eq!(c[2].as_u64().unwrap() % 8, 0, "{c}");
        }
        let token_raw = columns.iter().find(|c| c[0] == "tokenRaw").unwrap();
        let at = token_raw[2].as_u64().unwrap() as usize;
        assert_eq!(&raw[at..at + 8], &u64::MAX.to_le_bytes());
        assert_eq!(header["signatures"], json!([null, "sig"]));
        assert_eq!(header["order"], true);
        let last = columns.last().unwrap();
        assert_eq!(last[0], "order.flags");
        assert_eq!(raw.len(), last[2].as_u64().unwrap() as usize + 2);
    }
}
