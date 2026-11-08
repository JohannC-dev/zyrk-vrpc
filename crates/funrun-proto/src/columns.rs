//! History reads in columns, one hour per batch, in provider order
//! `(hour, line, op)`. Guest code receives each column as a typed array
//! backed by this memory (no JSON, no per-trade object).
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Scope {
    /// Every operation whose trader is this wallet.
    Wallet(String),
    /// Every operation on this mint.
    Token(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SideFilter {
    Any,
    Buy,
    Sell,
}

/// One read: the guest iterates the window hour by hour, asking for the
/// hour after the last one it received (`after_hour`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadRequest {
    pub scope: Scope,
    pub since_ms: i64,
    pub until_ms: i64,
    pub side: SideFilter,
    /// Signatures are large (88 chars each): only sent when asked.
    pub with_signatures: bool,
    /// Accept hours with gaps or rejected operations instead of failing.
    pub allow_partial: bool,
    /// Exclusive: the next batch starts after this hour. `None` = first hour.
    pub after_hour: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BatchSource {
    Sealed,
    Live,
}

/// Operations of one hour of the window, already filtered to the window and
/// the scope. Every `Vec` has `len` entries. Address columns index `addresses`;
/// `-1` means absent. Floats use `NaN` for absent values.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HourBatch {
    pub hour: i64,
    pub source: Option<BatchSource>,
    /// No gap and no rejected operation in this hour for this scope.
    pub complete: bool,
    /// Rejected (unnormalizable) operations of the scope in this hour.
    pub skipped: u32,
    pub len: usize,
    /// Dictionary of this batch: mints, pools, traders, quote mints.
    pub addresses: Vec<String>,
    // Identity and order. A trade id is `"{hour}:{line}:{op}"`.
    pub line: Vec<u32>,
    pub op: Vec<u16>,
    pub slot: Vec<f64>,
    pub time_ms: Vec<f64>,
    pub received_ms: Vec<f64>,
    // What and who.
    /// 0 = buy, 1 = sell.
    pub side: Vec<u8>,
    /// 0 = pumpfun (bonding curve), 1 = pumpswap (AMM).
    pub protocol: Vec<u8>,
    pub mint: Vec<u32>,
    pub pool: Vec<i32>,
    pub trader: Vec<i32>,
    pub quote_mint: Vec<u32>,
    // Amounts: raw (exact) and decimal-applied (convenient).
    pub token_raw: Vec<u64>,
    pub token_decimals: Vec<u8>,
    pub quote_raw: Vec<u64>,
    pub quote_decimals: Vec<u8>,
    pub token_amount: Vec<f64>,
    pub quote_amount: Vec<f64>,
    // Provider-reported, unvalidated prices.
    pub price_sol: Vec<f64>,
    pub price_usd: Vec<f64>,
    pub quote_price_usd: Vec<f64>,
    pub usd_value: Vec<f64>,
    /// Only with `with_signatures`.
    pub signatures: Option<Vec<String>>,
}

/// `None`: no hour of the window after `after_hour` holds data for the scope.
pub type ReadResult = Result<Option<HourBatch>, ReadError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadError {
    /// Stable code shown to guest code: `invalid_window`, `partial_coverage`,
    /// `history_preparing`, `storage_busy`, `history_unavailable`.
    pub code: String,
    pub message: String,
    pub retry_after_ms: Option<u64>,
}

/// Implemented by `history-columns`; the sandbox calls it in-process.
pub trait HistoryReader: Send + Sync {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult;
    /// Small results keep their current JSON shape (`/v1/tokens/{mint}/totals`).
    fn token_totals(&self, mint: &str, quote: Option<&str>)
    -> Result<serde_json::Value, ReadError>;
    /// Same params and page shape as `/v1/volume/search`.
    fn volume_search(&self, params: &[(String, String)]) -> Result<serde_json::Value, ReadError>;
}
