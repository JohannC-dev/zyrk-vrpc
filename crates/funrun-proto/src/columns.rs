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
    /// Also send [`MarketColumns`] (pool state, fees, signer). Off by
    /// default: those fields are then neither decoded nor sent.
    #[serde(default)]
    pub with_market: bool,
    /// Also send pool events as rows with `side` 2 and their kind in
    /// `MarketColumns::event`: token reads, every event of the mint (creation,
    /// migration, pool creation, liquidity added or removed, fee
    /// distributions); wallet reads, the creations the wallet signed (not the
    /// fees it received: `wallets.t2` does not index fee recipients).
    /// Implies `with_market`.
    #[serde(default)]
    pub with_events: bool,
    /// Also send [`OrderColumns`] (on-chain order), and deliver each batch in
    /// on-chain order instead of provider order.
    #[serde(default)]
    pub with_order: bool,
    /// Also send [`TxColumns`]: the transaction of each trade and its place
    /// in it. Does not change the batch order.
    #[serde(default)]
    pub with_tx: bool,
}

/// `HourBatch::side` of a pool event (`with_events`).
pub const SIDE_EVENT: u8 = 2;
/// `HourBatch::op` of a pool event: after the operations of its line, so
/// `"{hour}:{line}:65535"` never collides with a trade id.
pub const EVENT_OP: u16 = u16::MAX;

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
    /// Only with `with_market`.
    #[serde(default)]
    pub market: Option<MarketColumns>,
    /// Only with `with_order`.
    #[serde(default)]
    pub order: Option<OrderColumns>,
    /// Only with `with_tx`.
    #[serde(default)]
    pub tx: Option<TxColumns>,
}

/// Bits of [`MarketColumns::flags`].
pub mod market_flags {
    /// `token_reserve` and `quote_reserve` are set.
    pub const RESERVES: u16 = 1;
    /// `virtual_token_reserve` and `virtual_quote_reserve` are both set.
    /// Since [`VIRTUAL_TOKEN_RESERVE`] and [`VIRTUAL_QUOTE_RESERVE`], always
    /// with both of them; data exported before has only this bit.
    pub const VIRTUAL_RESERVES: u16 = 2;
    /// The provider row holds several operations on this pool: the reserves
    /// are the state after the whole row, not after this operation.
    pub const MULTI_OP_ROW: u16 = 4;
    /// The previous trade of this pool in the batch, with this trade's
    /// amounts, does not give this trade's reserves (token reads only).
    pub const CHAIN_BREAK: u16 = 8;
    /// No earlier trade of this pool in the batch to check against (first of
    /// the pool in the hour, or a wallet read).
    pub const CHAIN_UNCHECKED: u16 = 16;
    /// The creator's initial buy, made by the `create` of the token.
    pub const CREATOR_INITIAL_BUY: u16 = 32;
    /// `cashbackEnabled` of the provider row.
    pub const CASHBACK: u16 = 64;
    /// `mayhemMode` of the provider row.
    pub const MAYHEM: u16 = 128;
    /// A fee distribution that names no token (`mint` is the empty address):
    /// creator fees collected from the creator's vault, which pools the fees
    /// of all the creator's tokens. The chain event (`collect_creator_fee`)
    /// names no mint either.
    pub const FEE_WITHOUT_TOKEN: u16 = 256;
    /// PumpSwap pool inverted on-chain (wSOL base, token quote; provider
    /// rows with `virtualTokensInPool` and no `virtualQuoteInPool`): its fees
    /// are taken in tokens. The token reserve is the provider's, which leaves
    /// out the token fee of the row: a buy of X really leaves
    /// `ceil(X × 25 / 10 000)` more tokens in the pool (LP fee) and the trader
    /// gets 0.30 % less than `token_raw`. The chain check accounts for it.
    pub const INVERTED_POOL: u16 = 512;
    /// `virtual_token_reserve` is set, whether or not the quote side is.
    /// PumpSwap rows often carry one side only (pools created by pump.fun:
    /// the quote side alone).
    pub const VIRTUAL_TOKEN_RESERVE: u16 = 1024;
    /// `virtual_quote_reserve` is set, whether or not the token side is.
    pub const VIRTUAL_QUOTE_RESERVE: u16 = 2048;

    /// [`super::MarketColumns::event`] values: a trade, or a pool event.
    pub const EVENT_NONE: u8 = 0;
    /// The token left its bonding curve: `pool` is its new pumpswap pool,
    /// the reserves are those of that pool.
    pub const EVENT_MIGRATE: u8 = 1;
    pub const EVENT_CREATE_POOL: u8 = 2;
    /// Liquidity added: `trader` the provider, amounts added, reserves after.
    pub const EVENT_ADD: u8 = 3;
    /// Liquidity removed: `trader` the provider, amounts removed, reserves after.
    pub const EVENT_REMOVE: u8 = 4;
    /// The token was created: `signer` signed the creation, `creator_fee_recipient`
    /// is the creator named by the bonding curve; amounts 0 (the creator's
    /// initial buy, if any, is the trade of the same line, flagged
    /// `CREATOR_INITIAL_BUY`). Wallet reads with `with_events` get the
    /// creations the wallet signed.
    pub const EVENT_CREATE: u8 = 5;
    /// Fee distributions (`distributeFees` rows). `quote_mint` is the mint
    /// paid (`feeMint`), `quote_raw` the total paid by the row, `token_raw`
    /// 0, `trader` the recipient when the row has only one (`-1` otherwise).
    /// Holders of the token paid (`holderRewardsRate` fees), up to 8 per row.
    pub const EVENT_FEE_HOLDERS: u8 = 6;
    /// Shareholders of the token's creator fees (fee sharing).
    pub const EVENT_FEE_SHAREHOLDERS: u8 = 7;
    /// Creator fees collected by the creator; usually without token
    /// ([`FEE_WITHOUT_TOKEN`]).
    pub const EVENT_FEE_CREATOR: u8 = 8;
    /// Fees claimed by a social account (`platform`, `userId`).
    pub const EVENT_FEE_SOCIAL: u8 = 9;
    /// A fee distribution of another `type`.
    pub const EVENT_FEE_OTHER: u8 = 10;

    /// Fee distribution kinds (`distributeFees` rows, by their `type`), with
    /// the names of the SDK's `MarketEvent`. History reads only.
    pub const FEE_EVENTS: &[(u8, &str)] = &[
        (EVENT_FEE_HOLDERS, "feeHolders"),
        (EVENT_FEE_SHAREHOLDERS, "feeShareholders"),
        (EVENT_FEE_CREATOR, "feeCreator"),
        (EVENT_FEE_SOCIAL, "feeSocial"),
        (EVENT_FEE_OTHER, "feeOther"),
    ];

    /// Every pool event: its value and its name, which is the provider row's
    /// `action`. History reads (`Row::event`), the live publication of
    /// token-api and the `poolEvent` subscription trigger all derive from it,
    /// so a kind added here flows through all three. Fee distributions
    /// ([`FEE_EVENTS`]) are history only: 12 500 to 26 000 rows an hour would
    /// flood the live ring of pool events (20 000).
    pub const EVENTS: &[(u8, &str)] = &[
        (EVENT_MIGRATE, "migrate"),
        (EVENT_CREATE_POOL, "createPool"),
        (EVENT_ADD, "add"),
        (EVENT_REMOVE, "remove"),
        (EVENT_CREATE, "create"),
    ];

    /// The event value of a provider `action`, `None` for a trade or an
    /// unknown action.
    pub fn event_kind(action: &str) -> Option<u8> {
        EVENTS.iter().find(|e| e.1 == action).map(|e| e.0)
    }

    /// The name of an event value.
    pub fn event_name(kind: u8) -> Option<&'static str> {
        EVENTS.iter().find(|e| e.0 == kind).map(|e| e.1)
    }
}

/// Pool state and fees of each trade, as the provider row reports them.
/// Reserves are raw integers (token at `token_decimals`, quote at
/// `quote_decimals`), the state of the pool **after** the provider row (see
/// `docs/FUNCTIONS.md`); `0` with the matching flag bit unset when absent.
/// Fee rates are in basis points, `NaN` when absent.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MarketColumns {
    /// Real reserves (`tokensInPool`, `quoteInPool`).
    pub token_reserve: Vec<u64>,
    pub quote_reserve: Vec<u64>,
    /// Pumpfun: the virtual reserves of the bonding curve
    /// (`vTokensInBondingCurve`, `vQuoteInBondingCurve`), the ones its
    /// constant product uses. Pumpswap: `virtualTokensInPool`,
    /// `virtualQuoteInPool`, each when the provider gives it (usually one
    /// side only); it adds to the real reserve: the price is
    /// `(quote_reserve + virtual_quote_reserve) / token_reserve`. A side is
    /// set when its flag bit is ([`market_flags::VIRTUAL_TOKEN_RESERVE`],
    /// [`market_flags::VIRTUAL_QUOTE_RESERVE`]), `0` otherwise.
    pub virtual_token_reserve: Vec<u64>,
    pub virtual_quote_reserve: Vec<u64>,
    /// `poolFeeRate`, `solRouteFeeRate`, `holderRewardsRate`, × 10 000.
    pub pool_fee_bps: Vec<f64>,
    pub route_fee_bps: Vec<f64>,
    pub holder_rewards_bps: Vec<f64>,
    /// `creatorFeeAddress`: index in `addresses`, `-1` when absent.
    pub creator_fee_recipient: Vec<i32>,
    /// `txSigner`: index in `addresses`, `-1` when absent.
    pub signer: Vec<i32>,
    /// `priorityFee` in lamports (raw SOL, 9 decimals); `u64::MAX` when absent.
    pub priority_fee_raw: Vec<u64>,
    /// [`market_flags`].
    pub flags: Vec<u16>,
    /// `market_flags::EVENT_*`: 0 for a trade.
    pub event: Vec<u8>,
}

impl MarketColumns {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            token_reserve: Vec::with_capacity(n),
            quote_reserve: Vec::with_capacity(n),
            virtual_token_reserve: Vec::with_capacity(n),
            virtual_quote_reserve: Vec::with_capacity(n),
            pool_fee_bps: Vec::with_capacity(n),
            route_fee_bps: Vec::with_capacity(n),
            holder_rewards_bps: Vec::with_capacity(n),
            creator_fee_recipient: Vec::with_capacity(n),
            signer: Vec::with_capacity(n),
            priority_fee_raw: Vec::with_capacity(n),
            flags: Vec::with_capacity(n),
            event: Vec::with_capacity(n),
        }
    }
    fn lens(&self) -> [usize; 12] {
        [
            self.token_reserve.len(),
            self.quote_reserve.len(),
            self.virtual_token_reserve.len(),
            self.virtual_quote_reserve.len(),
            self.pool_fee_bps.len(),
            self.route_fee_bps.len(),
            self.holder_rewards_bps.len(),
            self.creator_fee_recipient.len(),
            self.signer.len(),
            self.priority_fee_raw.len(),
            self.flags.len(),
            self.event.len(),
        ]
    }
    pub fn shrink(&mut self) {
        self.token_reserve.shrink_to_fit();
        self.quote_reserve.shrink_to_fit();
        self.virtual_token_reserve.shrink_to_fit();
        self.virtual_quote_reserve.shrink_to_fit();
        self.pool_fee_bps.shrink_to_fit();
        self.route_fee_bps.shrink_to_fit();
        self.holder_rewards_bps.shrink_to_fit();
        self.creator_fee_recipient.shrink_to_fit();
        self.signer.shrink_to_fit();
        self.priority_fee_raw.shrink_to_fit();
        self.flags.shrink_to_fit();
        self.event.shrink_to_fit();
    }
    /// Bytes per trade sent to the guest.
    pub const ROW_BYTES: usize = 4 * 8 + 3 * 8 + 2 * 4 + 8 + 2 + 1;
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

/// [`TxColumns::id`] of a trade whose transaction is unknown.
pub const NO_TX_ID: u32 = u32::MAX;

/// Bits of [`TxColumns::flags`]. A trade has one grouping bit
/// (`BY_SIGNATURE`, `BY_CHAIN` or `UNKNOWN`) and, when grouped, one index
/// bit (`CHAIN_INDEX` or `PROVIDER_INDEX`).
pub mod tx_flags {
    /// Grouped by its signature (sealing, live journal or provider archive).
    pub const BY_SIGNATURE: u8 = 1;
    /// Grouped by its on-chain `(slot, txIndex)` (`order.t2`), for an hour
    /// stored without signatures.
    pub const BY_CHAIN: u8 = 2;
    /// `index` is the on-chain `eventIndex`: exact execution order.
    pub const CHAIN_INDEX: u8 = 4;
    /// `index` is the provider's order, which groups the events of a
    /// transaction by type: not exact (matches the chain for 99.9 % of the
    /// pairs of trades measured).
    pub const PROVIDER_INDEX: u8 = 8;
    /// No transaction known (`id` is [`super::NO_TX_ID`]).
    pub const UNKNOWN: u8 = 16;
}

/// The transaction of each trade. Trades of the same batch with the same
/// `id` are in the same transaction (`id` is the provider line of the
/// transaction's first row in the hour: unique within the hour).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TxColumns {
    /// Transaction id within the hour; [`NO_TX_ID`] when unknown.
    pub id: Vec<u32>,
    /// Place of the trade in its transaction (see [`tx_flags`] for which
    /// order); `u16::MAX` when unknown.
    pub index: Vec<u16>,
    /// [`tx_flags`].
    pub flags: Vec<u8>,
}
impl TxColumns {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            id: Vec::with_capacity(n),
            index: Vec::with_capacity(n),
            flags: Vec::with_capacity(n),
        }
    }
    fn lens(&self) -> [usize; 3] {
        [self.id.len(), self.index.len(), self.flags.len()]
    }
    pub fn shrink(&mut self) {
        self.id.shrink_to_fit();
        self.index.shrink_to_fit();
        self.flags.shrink_to_fit();
    }
    /// Bytes per trade sent to the guest.
    pub const ROW_BYTES: usize = 4 + 2 + 1;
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
                .market
                .as_ref()
                .is_none_or(|m| m.lens().iter().all(|&l| l == n))
            && self
                .order
                .as_ref()
                .is_none_or(|o| o.lens().iter().all(|&l| l == n))
            && self
                .tx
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
        if let Some(m) = &mut self.market {
            m.shrink();
        }
        if let Some(o) = &mut self.order {
            o.shrink();
        }
        if let Some(t) = &mut self.tx {
            t.shrink();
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
    ///   `invalid_amount`, `invalid_cursor`, `usd_volume_unavailable`,
    ///   `invalid_quote` (program) and `query_work_limit` (limit);
    /// - `token_totals`: also `query_work_limit` (limit);
    /// - `token_info`: nothing else;
    /// - `compute`: also `invalid_plan` (program), `compute_result_limit`,
    ///   `compute_memory_limit`, `compute_limit`, `compute_overflow` (limit),
    ///   `cancelled`.
    pub code: String,
    pub message: String,
    pub retry_after_ms: Option<u64>,
}

/// Implemented by `history-columns`; the sandbox calls it in-process.
pub trait HistoryReader: Send + Sync {
    fn read_hour(&self, request: &ReadRequest) -> ReadResult;
    /// A hint only: the calling thread will read `requests` next, one by
    /// one with [`Self::read_hour`], in this order. A reader may start the
    /// disk work of all of them now (nothing decoded, nothing kept for the
    /// reads, no result changed); the default does nothing.
    fn hint_reads(&self, _requests: &[ReadRequest]) {}
    /// Small results keep their current JSON shape (`/v1/tokens/{mint}/totals`).
    fn token_totals(&self, mint: &str, quote: Option<&str>)
    -> Result<serde_json::Value, ReadError>;
    /// Same JSON as `/v1/tokens/{mint}/info`: latest known metadata and the
    /// creation, no volumes. Readers that can should answer it without a scan;
    /// the default takes the same fields from `token_totals`.
    fn token_info(&self, mint: &str) -> Result<serde_json::Value, ReadError> {
        let t = self.token_totals(mint, None)?;
        Ok(serde_json::json!({
            "mint": mint,
            "known": t["known"].as_bool().unwrap_or(false),
            "createdMs": t["sinceCreation"]["createdMs"],
            "creation": t["creation"],
            "metadata": t["metadata"],
        }))
    }
    /// Same params and page shape as `/v1/volume/search`.
    fn volume_search(&self, params: &[(String, String)]) -> Result<serde_json::Value, ReadError>;
    /// `ctx.compute`: runs validated plans over one read of their hours.
    /// One result per plan, in order.
    fn compute(
        &self,
        _plans: &[crate::compute::Plan],
        _control: &crate::compute::Control<'_>,
    ) -> Result<Vec<crate::compute::ComputeResult>, ReadError> {
        Err(ReadError {
            code: crate::compute::codes::UNSUPPORTED.into(),
            message: "This history reader does not run compute plans".into(),
            retry_after_ms: None,
        })
    }
}
