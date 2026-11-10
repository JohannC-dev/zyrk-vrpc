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
    /// Also send [`OrderColumns`] (on-chain order), and deliver each batch in
    /// on-chain order instead of provider order.
    #[serde(default)]
    pub with_order: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum BatchSource {
    /// A sealed THP2 hour file.
    #[default]
    Sealed,
    /// An open hour, read from the live journal.
    Live,
}

/// Operations of one hour of the window, already filtered to the window and
/// the scope. Address columns index `addresses`; `-1` means absent. Floats
/// use `NaN` for absent values.
///
/// Every `Vec` has exactly `len` entries **and a capacity of exactly `len`**
/// (`addresses`: its length): the sandbox moves each one into a V8 backing
/// store, and a `Vec` with spare capacity would be copied into a boxed slice
/// first. Readers build them with `Vec::with_capacity(len)` or call
/// [`HourBatch::shrink`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HourBatch {
    /// Hour of the **file** the operations are stored in (`hour * 3_600_000`
    /// is its first millisecond), sealed or live. The provider files an
    /// operation by its reception, so a few operations of a batch may carry a
    /// `time_ms` just outside this hour (they are still inside the window).
    /// Batches come in increasing `hour`, and `"{hour}:{line}:{op}"` is the
    /// unique id of a trade.
    pub hour: i64,
    pub source: BatchSource,
    /// No gap and no rejected operation in this hour for this scope. An
    /// hour of the window with a coverage gap but no operation is still
    /// returned (with `allow_partial`), as an empty batch with
    /// `complete: false`, so the guest sees what the window misses.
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
    /// Raw provider price of the trade (`price` of the provider row: quote
    /// per token). Often the only price present.
    pub price: Vec<f64>,
    pub price_sol: Vec<f64>,
    pub price_usd: Vec<f64>,
    pub quote_price_usd: Vec<f64>,
    pub usd_value: Vec<f64>,
    /// Only with `with_signatures`; `None` entries (`null` in JS) are trades
    /// whose signature is not stored.
    pub signatures: Option<Vec<Option<String>>>,
    /// Only with `with_order`.
    #[serde(default)]
    pub order: Option<OrderColumns>,
}

/// Bits of [`OrderColumns::flags`] (same values as `order.t2`). A trade has
/// `KNOWN` or one `UNKNOWN_*` reason.
pub mod order_flags {
    /// `tx_index` and `event_index` are set.
    pub const KNOWN: u8 = 1;
    /// Joined by the trade's signature.
    pub const BY_SIGNATURE: u8 = 2;
    /// An identical trade (same slot, pool, trader and amounts) exists in
    /// another transaction of the slot: which of the two is which is not
    /// certain (their content is the same).
    pub const AMBIGUOUS: u8 = 4;
    /// An amount of the trade equals none of its chain event's.
    pub const AMOUNT_DIFFERS: u8 = 8;
    /// The slot's block was searched; no transaction fits the trade.
    pub const UNKNOWN_NO_MATCH: u8 = 16;
    /// The order of this hour or slot is not known yet (open hour, hour not
    /// ordered yet, slot outside the source).
    pub const UNKNOWN_NOT_COVERED: u8 = 32;
    /// Nothing to join (no slot, or no operation with a chain event).
    pub const UNKNOWN_NO_KEY: u8 = 64;
    /// The finalized chain has no block at the trade's slot (skipped slot,
    /// abandoned fork): the provider published a trade that did not happen.
    pub const NOT_FINALIZED: u8 = 128;
}

/// On-chain order of each trade. Sort key: `(slot, tx_index, event_index)`;
/// unknown values sort last within their slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OrderColumns {
    /// Index of the transaction in its block (votes included, as `getBlock`
    /// numbers them); `u32::MAX` when unknown. `(slot, tx_index)` names the
    /// transaction uniquely.
    pub tx_index: Vec<u32>,
    /// Rank of the trade's event among the Pump.fun/PumpSwap events of the
    /// transaction, in execution order; `u16::MAX` when unknown.
    pub event_index: Vec<u16>,
    /// Block time from the chain, in ms (the chain has 1 s resolution);
    /// `NaN` when unknown.
    pub block_time_ms: Vec<f64>,
    /// [`order_flags`].
    pub flags: Vec<u8>,
}

impl OrderColumns {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            tx_index: Vec::with_capacity(n),
            event_index: Vec::with_capacity(n),
            block_time_ms: Vec::with_capacity(n),
            flags: Vec::with_capacity(n),
        }
    }
    fn lens(&self) -> [usize; 4] {
        [
            self.tx_index.len(),
            self.event_index.len(),
            self.block_time_ms.len(),
            self.flags.len(),
        ]
    }
    pub fn shrink(&mut self) {
        self.tx_index.shrink_to_fit();
        self.event_index.shrink_to_fit();
        self.block_time_ms.shrink_to_fit();
        self.flags.shrink_to_fit();
    }
    /// Bytes per trade sent to the guest.
    pub const ROW_BYTES: usize = 4 + 2 + 8 + 1;
}

impl HourBatch {
    /// An hour with nothing to deliver but its (incomplete) coverage.
    pub fn empty(hour: i64, source: BatchSource, with_signatures: bool) -> Self {
        Self {
            hour,
            source,
            complete: false,
            signatures: with_signatures.then(Vec::new),
            ..Self::default()
        }
    }

    /// Every column has `len` entries.
    pub fn consistent(&self) -> bool {
        let n = self.len;
        [
            self.line.len(),
            self.op.len(),
            self.slot.len(),
            self.time_ms.len(),
            self.received_ms.len(),
            self.side.len(),
            self.protocol.len(),
            self.mint.len(),
            self.pool.len(),
            self.trader.len(),
            self.quote_mint.len(),
            self.token_raw.len(),
            self.token_decimals.len(),
            self.quote_raw.len(),
            self.quote_decimals.len(),
            self.token_amount.len(),
            self.quote_amount.len(),
            self.price.len(),
            self.price_sol.len(),
            self.price_usd.len(),
            self.quote_price_usd.len(),
            self.usd_value.len(),
        ]
        .iter()
        .all(|&l| l == n)
            && self.signatures.as_ref().is_none_or(|s| s.len() == n)
            && self
                .order
                .as_ref()
                .is_none_or(|o| o.lens().iter().all(|&l| l == n))
    }

    /// Drops spare capacity so that no column is copied on its way to V8.
    pub fn shrink(&mut self) {
        macro_rules! shrink {
            ($($f:ident),*) => { $( self.$f.shrink_to_fit(); )* };
        }
        shrink!(
            addresses,
            line,
            op,
            slot,
            time_ms,
            received_ms,
            side,
            protocol,
            mint,
            pool,
            trader,
            quote_mint,
            token_raw,
            token_decimals,
            quote_raw,
            quote_decimals,
            token_amount,
            quote_amount,
            price,
            price_sol,
            price_usd,
            quote_price_usd,
            usd_value
        );
        if let Some(s) = &mut self.signatures {
            s.shrink_to_fit();
        }
        if let Some(o) = &mut self.order {
            o.shrink();
        }
    }
}

/// `None`: no hour of the window after `after_hour` holds data for the scope.
pub type ReadResult = Result<Option<HourBatch>, ReadError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadError {
    /// Stable code shown to guest code (`e.code`).
    ///
    /// - every read: `history_preparing`, `storage_busy`,
    ///   `history_unavailable` (outages, retried); `partial_coverage`,
    ///   `invalid_window` (program);
    /// - `read_hour`: also nothing else;
    /// - `volume_search`: also `invalid_parameter`, `invalid_limit`,
    ///   `invalid_amount`, `invalid_cursor`, `usd_volume_unavailable`
    ///   (program) and `query_work_limit` (limit);
    /// - `token_totals`: also `query_work_limit` (limit).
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
