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
    /// Only these columns ([`column`] bits); `None`: every column. The
    /// groups the `with_*` flags ask for come whole unless
    /// [`Self::market_columns_listed`] is set. With only [`column::FAST`]
    /// (and, on v4 derived files, [`column::FAST_V4`]) columns, a reader may
    /// serve the read from pre-decoded columns ([`Self::fast`] says which
    /// `with_*` flags allow it): same values (see [`HourBatch::select`]).
    #[serde(default)]
    pub columns: Option<u64>,
    /// Opt-in (`marketColumns: "listed"` in the SDK): when set alongside
    /// `columns`, `with_market` and `with_events` do not add every
    /// [`column::MARKET`] column to the batch — only the market columns
    /// explicitly listed in `columns` are kept. Without it (default `false`),
    /// `with_market` / `with_events` keep all [`column::MARKET`] columns.
    #[serde(default)]
    pub market_columns_listed: bool,
}

impl ReadRequest {
    /// The market columns are read: asked whole (`with_market`,
    /// `with_events`) or some of them in `columns`.
    pub fn reads_market(&self) -> bool {
        self.with_market
            || self.with_events
            || self
                .columns
                .is_some_and(|m| m & (column::MARKET | column::MARKET_SIGNED) != 0)
    }
    /// The columns of the batch answered ([`HourBatch::select`]): those of
    /// `columns`, and every market one with `with_market`/`with_events`
    /// unless [`Self::market_columns_listed`] is set.
    pub fn batch_columns(&self) -> Option<u64> {
        self.columns.map(|m| {
            if (self.with_market || self.with_events) && !self.market_columns_listed {
                m | column::MARKET
            } else {
                m
            }
        })
    }
    /// Served from pre-decoded columns (`cols.t2`), when either rule holds:
    /// [`Self::fast_v3`] (v3 and v4 files), or every column of
    /// [`Self::batch_columns`] held by v4 files ([`column::FAST`],
    /// [`column::FAST_V4`], plus `signalFlags`, joined afterwards) with
    /// neither `with_signatures` nor `with_tx` (v4 files only: `with_market`
    /// and `with_events` with listed market columns, `with_order` with
    /// `market.flags`, whose chain bits a v4 file recomputes in that order).
    pub fn fast(&self) -> bool {
        self.fast_v3()
            || (self
                .batch_columns()
                .is_some_and(|m| m & !(column::FAST | column::FAST_V4 | column::SIGNAL_FLAGS) == 0)
                && !(self.with_signatures || self.with_tx))
    }
    /// Served from v3 pre-decoded columns too: only [`column::FAST`] (plus
    /// `signalFlags`: joined to any batch once read) and no `with_*` group
    /// but the order and transaction ones (joined by row), except the order
    /// with `market.flags` (chained in the on-chain order).
    pub fn fast_v3(&self) -> bool {
        self.columns.is_some_and(|m| {
            m & !(column::FAST | column::SIGNAL_FLAGS) == 0
                && !(self.with_order && m & column::M_FLAGS != 0)
        }) && !(self.with_signatures || self.with_market || self.with_events)
    }
}

/// The columns of a batch a read can ask for (`ReadRequest::columns`): one
/// bit each, the top-level columns of [`HourBatch`] then those of
/// [`MarketColumns`], named as the guest sees them.
pub mod column {
    /// `(name, bit, bytes per trade)`, in [`HourBatch`] field order.
    pub const ALL: &[(&str, u64, usize)] = &[
        ("line", LINE, 4),
        ("op", OP, 2),
        ("slot", SLOT, 8),
        ("timeMs", TIME_MS, 8),
        ("receivedMs", RECEIVED_MS, 8),
        ("side", SIDE, 1),
        ("protocol", PROTOCOL, 1),
        ("mint", MINT, 4),
        ("pool", POOL, 4),
        ("trader", TRADER, 4),
        ("quoteMint", QUOTE_MINT, 4),
        ("tokenRaw", TOKEN_RAW, 8),
        ("tokenDecimals", TOKEN_DECIMALS, 1),
        ("quoteRaw", QUOTE_RAW, 8),
        ("quoteDecimals", QUOTE_DECIMALS, 1),
        ("tokenAmount", TOKEN_AMOUNT, 8),
        ("quoteAmount", QUOTE_AMOUNT, 8),
        ("price", PRICE, 8),
        ("priceSol", PRICE_SOL, 8),
        ("priceUsd", PRICE_USD, 8),
        ("quotePriceUsd", QUOTE_PRICE_USD, 8),
        ("usdValue", USD_VALUE, 8),
        ("market.tokenReserve", M_TOKEN_RESERVE, 8),
        ("market.quoteReserve", M_QUOTE_RESERVE, 8),
        ("market.virtualTokenReserve", M_VIRTUAL_TOKEN_RESERVE, 8),
        ("market.virtualQuoteReserve", M_VIRTUAL_QUOTE_RESERVE, 8),
        ("market.poolFeeBps", M_POOL_FEE_BPS, 8),
        ("market.routeFeeBps", M_ROUTE_FEE_BPS, 8),
        ("market.holderRewardsBps", M_HOLDER_REWARDS_BPS, 8),
        ("market.creatorFeeRecipient", M_CREATOR_FEE_RECIPIENT, 4),
        ("market.signer", M_SIGNER, 4),
        ("market.priorityFeeRaw", M_PRIORITY_FEE_RAW, 8),
        ("market.flags", M_FLAGS, 2),
        ("market.event", M_EVENT, 1),
        (
            "market.virtualTokenReserveSigned",
            M_VIRTUAL_TOKEN_RESERVE_SIGNED,
            8,
        ),
        (
            "market.virtualQuoteReserveSigned",
            M_VIRTUAL_QUOTE_RESERVE_SIGNED,
            8,
        ),
        ("signalFlags", SIGNAL_FLAGS, 1),
        ("quotePriceSol", QUOTE_PRICE_SOL, 8),
        ("tokenOwner", TOKEN_OWNER, 4),
    ];
    pub const LINE: u64 = 1 << 0;
    pub const OP: u64 = 1 << 1;
    pub const SLOT: u64 = 1 << 2;
    pub const TIME_MS: u64 = 1 << 3;
    pub const RECEIVED_MS: u64 = 1 << 4;
    pub const SIDE: u64 = 1 << 5;
    pub const PROTOCOL: u64 = 1 << 6;
    pub const MINT: u64 = 1 << 7;
    pub const POOL: u64 = 1 << 8;
    pub const TRADER: u64 = 1 << 9;
    pub const QUOTE_MINT: u64 = 1 << 10;
    pub const TOKEN_RAW: u64 = 1 << 11;
    pub const TOKEN_DECIMALS: u64 = 1 << 12;
    pub const QUOTE_RAW: u64 = 1 << 13;
    pub const QUOTE_DECIMALS: u64 = 1 << 14;
    pub const TOKEN_AMOUNT: u64 = 1 << 15;
    pub const QUOTE_AMOUNT: u64 = 1 << 16;
    pub const PRICE: u64 = 1 << 17;
    pub const PRICE_SOL: u64 = 1 << 18;
    pub const PRICE_USD: u64 = 1 << 19;
    pub const QUOTE_PRICE_USD: u64 = 1 << 20;
    pub const USD_VALUE: u64 = 1 << 21;
    pub const M_TOKEN_RESERVE: u64 = 1 << 22;
    pub const M_QUOTE_RESERVE: u64 = 1 << 23;
    pub const M_VIRTUAL_TOKEN_RESERVE: u64 = 1 << 24;
    pub const M_VIRTUAL_QUOTE_RESERVE: u64 = 1 << 25;
    pub const M_POOL_FEE_BPS: u64 = 1 << 26;
    pub const M_ROUTE_FEE_BPS: u64 = 1 << 27;
    pub const M_HOLDER_REWARDS_BPS: u64 = 1 << 28;
    pub const M_CREATOR_FEE_RECIPIENT: u64 = 1 << 29;
    pub const M_SIGNER: u64 = 1 << 30;
    pub const M_PRIORITY_FEE_RAW: u64 = 1 << 31;
    pub const M_FLAGS: u64 = 1 << 32;
    pub const M_EVENT: u64 = 1 << 33;
    /// The virtual reserves with their sign: only sent when named in
    /// `columns` (in no `with_*` group, not in [`EVERY`]).
    pub const M_VIRTUAL_TOKEN_RESERVE_SIGNED: u64 = 1 << 34;
    pub const M_VIRTUAL_QUOTE_RESERVE_SIGNED: u64 = 1 << 35;
    /// Manipulation signals of each trade ([`super::signal_flags`],
    /// `HourBatch::signal_flags`): only sent when named in `columns`.
    pub const SIGNAL_FLAGS: u64 = 1 << 36;
    /// Provider price of one quote unit in SOL (`quotePriceSol`,
    /// `HourBatch::quote_price_sol`): the SOL leg of a trade quoted in
    /// another token (multihop `SOL -> quote -> token`). `NaN` for SOL-quoted
    /// trades and hours sealed without it. Only sent when named in `columns`.
    pub const QUOTE_PRICE_SOL: u64 = 1 << 37;
    /// The wallet whose tokens a router trade moved (`HourBatch::token_owner`):
    /// that received them (a buy, `recipient` of the HTTP operation) or gave
    /// them (a sell, `source`), when it is not `trader`; `-1` otherwise.
    /// Only sent when named in `columns`.
    pub const TOKEN_OWNER: u64 = 1 << 38;
    /// Every top-level column.
    pub const BASE: u64 = (1 << 22) - 1;
    /// Every column of `market` a read without `columns` gets (`with_market`).
    pub const MARKET: u64 = ((1 << 34) - 1) & !BASE;
    /// The `market` columns sent only when named in `columns`.
    pub const MARKET_SIGNED: u64 = M_VIRTUAL_TOKEN_RESERVE_SIGNED | M_VIRTUAL_QUOTE_RESERVE_SIGNED;
    /// Every column a read without `columns` gets.
    pub const EVERY: u64 = BASE | MARKET;
    /// Every column a read can name.
    pub const NAMED: u64 = EVERY | MARKET_SIGNED | SIGNAL_FLAGS | QUOTE_PRICE_SOL | TOKEN_OWNER;
    /// The columns pre-decoded files (v3 and v4) hold (the price is not one
    /// of them: `quoteAmount / tokenAmount` is the execution price).
    pub const FAST: u64 = LINE
        | OP
        | SLOT
        | TIME_MS
        | SIDE
        | PROTOCOL
        | MINT
        | TRADER
        | QUOTE_MINT
        | TOKEN_RAW
        | TOKEN_DECIMALS
        | QUOTE_RAW
        | QUOTE_DECIMALS
        | TOKEN_AMOUNT
        | QUOTE_AMOUNT
        | M_FLAGS;
    /// Additional columns pre-decoded v4 files hold (`pool`, `market.event`,
    /// reserves, signed virtual reserves, pool/route fee rates).
    pub const FAST_V4: u64 = POOL
        | M_EVENT
        | M_TOKEN_RESERVE
        | M_QUOTE_RESERVE
        | M_VIRTUAL_TOKEN_RESERVE
        | M_VIRTUAL_QUOTE_RESERVE
        | M_VIRTUAL_TOKEN_RESERVE_SIGNED
        | M_VIRTUAL_QUOTE_RESERVE_SIGNED
        | M_POOL_FEE_BPS
        | M_ROUTE_FEE_BPS;

    /// The bit of a column name.
    pub fn of(name: &str) -> Option<u64> {
        ALL.iter().find(|c| c.0 == name).map(|c| c.1)
    }
    /// The names of the columns of `mask`, in [`ALL`] order.
    pub fn names(mask: u64) -> Vec<&'static str> {
        ALL.iter()
            .filter(|c| mask & c.1 != 0)
            .map(|c| c.0)
            .collect()
    }
    /// Bytes per trade of the columns of `mask`.
    pub fn row_bytes(mask: u64) -> usize {
        ALL.iter().filter(|c| mask & c.1 != 0).map(|c| c.2).sum()
    }
}

/// Bits of [`HourBatch::signal_flags`] (`SignalFlag` in the SDK): why a
/// trade's gains were not reachable by an outside trader. Computed per
/// sealed hour once the next hour is sealed (`history_columns::signals`).
pub mod signal_flags {
    /// The trade's provider line multiplies the effective quote reserve of
    /// its pool by 5 or more.
    pub const RESERVE_JUMP: u8 = 1;
    /// A buy in the creation slot of a bundled launch (3 wallets or more
    /// other than the creator buy there, together 5 % of the supply or
    /// more).
    pub const BUNDLE: u8 = 2;
    /// A leg of a wallet's buy/sell round trip on the token (2 slots, 5 %),
    /// in one transaction or repeated (3 round trips within 30 minutes).
    pub const WASH: u8 = 4;
    /// The trade's hour has no signals (open hour, next hour not sealed
    /// yet, or not written yet): the other bits are 0 and say nothing.
    pub const UNCHECKED: u8 = 128;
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
    // Amounts: raw (exact) and decimal-applied (convenient). What the trader
    // really paid (buy) or received (sell), fees included (`amounts`: since
    // 2026-11-21 14:44:57 UTC from the provider, older rows converted).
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
    /// [`signal_flags`] of each trade: only when the read names
    /// `signalFlags` in `columns` ([`column::SIGNAL_FLAGS`]), empty
    /// otherwise.
    #[serde(default)]
    pub signal_flags: Vec<u8>,
    /// `quotePriceSol` of each trade (provider-reported, unvalidated; `NaN`
    /// when absent): only when the read names it in `columns`
    /// ([`column::QUOTE_PRICE_SOL`]); readers may fill it for every read,
    /// [`HourBatch::select`] drops it when not named.
    #[serde(default)]
    pub quote_price_sol: Vec<f64>,
    /// [`column::TOKEN_OWNER`] of each trade (index in `addresses`, `-1`
    /// none): only when the read names it in `columns`, empty otherwise.
    #[serde(default)]
    pub token_owner: Vec<i32>,
    /// The columns this batch holds ([`column`] bits): `None`, every one; a
    /// column not in the set is empty (and not sent to the guest). Set by
    /// [`HourBatch::select`].
    #[serde(default)]
    pub columns: Option<u64>,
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
    /// amounts, does not give this trade's **token** reserve (token reads
    /// only; the quote reserve is [`QUOTE_CHAIN_BREAK`]'s).
    pub const CHAIN_BREAK: u16 = 8;
    /// No token reserve check: no earlier trade of this pool in the batch to
    /// check against (first of the pool in the hour, or a wallet read), an
    /// inverted-pool row without fee rate or after one, an inverted-pool row
    /// of so many operations that its possible fees make more than 256 sums,
    /// or an inverted-pool row of several operations sent since 2026-11-21
    /// 14:44:57 UTC (whose token reserve no fee reading explains yet) and
    /// the row after it.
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
    /// are taken in tokens. `token_raw` of a buy is what the trader got, net
    /// of the token fee (the one amount rule; rows sent before 2026-11-21
    /// 14:44:57 UTC converted): X out of the pool before fees, the trader
    /// gets X − `ceil(X × 25 / 10 000)` (LP fee, stays in the pool) −
    /// `ceil(X × (pool fee − 25) / 10 000)` (protocol fee). The token reserve
    /// is the provider's, which leaves out the token fee of the row's last
    /// trade. The chain check accounts for both.
    pub const INVERTED_POOL: u16 = 512;
    /// `virtual_token_reserve` is set, whether or not the quote side is.
    /// PumpSwap rows often carry one side only (pools created by pump.fun:
    /// the quote side alone).
    pub const VIRTUAL_TOKEN_RESERVE: u16 = 1024;
    /// `virtual_quote_reserve` is set, whether or not the token side is.
    pub const VIRTUAL_QUOTE_RESERVE: u16 = 2048;
    /// The quote (SOL) reserve does not follow from the previous row of the
    /// pool in the batch (token reads with every side, as [`CHAIN_BREAK`]).
    /// `quote_raw` is what the trader really paid or got, fees included (the
    /// one amount rule), while a pool moves by the amount before fees: each
    /// trade's flow is read both as `quote_raw` and as the amount before the
    /// pool's fee (pump.fun: also before its protocol fee alone), and the row
    /// breaks when no reading fits. PumpSwap: the effective quote reserve
    /// before the row (`quote_reserve` ∓ the row's quote flow + its signed
    /// `virtualQuoteInPool`, which is the value before the trade) differs
    /// from the previous row's (`quote_reserve` + its signed virtual
    /// reserve) by more than that row's possible fees (its flow ×
    /// max(pool fee, route fee), rounded up, + 2), plus this row's own fees
    /// but its last trade's on a multi-operation row, plus the float rounding
    /// of reserves above 2^53. Inverted pools take no fee on the SOL side: no
    /// fee tolerance, `quote_raw` read as is. Pump.fun curve: `quote_reserve`
    /// differs from the previous row's plus this row's quote flow by more
    /// than 2 raw units a trade (fee roundings).
    pub const QUOTE_CHAIN_BREAK: u16 = 4096;
    /// No quote reserve check: every row with [`CHAIN_UNCHECKED`], and rows
    /// whose virtual quote reserve is given on one side of the pair only, or
    /// after a PumpSwap row without fee rate.
    pub const QUOTE_CHAIN_UNCHECKED: u16 = 8192;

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
    /// unknown action. [`CHANGE_LIQUIDITY`] has no fixed value: see
    /// [`liquidity_kind`].
    pub fn event_kind(action: &str) -> Option<u8> {
        EVENTS.iter().find(|e| e.1 == action).map(|e| e.0)
    }

    /// The provider action of a liquidity change since November 2026
    /// (pumpapi; `add` / `remove` stop on 2026-12-01): one action for
    /// deposits and withdrawals, with signed `tokenChange` / `quoteChange`
    /// (row and breakdown operations) instead of `tokenAmount` /
    /// `quoteAmount`, positive when liquidity is added. Read as
    /// [`EVENT_ADD`] or [`EVENT_REMOVE`] ([`liquidity_kind`] of the summed
    /// changes of the row's liquidity operations, amounts their absolute
    /// totals): readers, the live
    /// publication and `poolEvent` triggers keep the kinds `add` / `remove`.
    pub const CHANGE_LIQUIDITY: &str = "changeLiquidity";

    /// The kind of a liquidity change from the signs of its token and quote
    /// changes: [`EVENT_REMOVE`] when the token side is negative, or zero
    /// with a negative quote side; [`EVENT_ADD`] otherwise (a one-sided
    /// deposit, nothing changed). The token side decides a change of mixed
    /// signs (a rebalancing; seen only on Meteora DLMM rows, never on the
    /// pools indexed): its amounts are then given unsigned, as the old
    /// `add` / `remove` rows gave them.
    pub fn liquidity_kind(token: std::cmp::Ordering, quote: std::cmp::Ordering) -> u8 {
        use std::cmp::Ordering::{Equal, Less};
        if token == Less || (token == Equal && quote == Less) {
            EVENT_REMOVE
        } else {
            EVENT_ADD
        }
    }

    /// A provider `action` that is a pool event: one of [`EVENTS`] or
    /// [`CHANGE_LIQUIDITY`].
    pub fn is_event_action(action: &str) -> bool {
        action == CHANGE_LIQUIDITY || event_kind(action).is_some()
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
    /// The provider's virtual reserves with their sign, `0` when absent:
    /// PumpSwap sends negative ones (`virtual_*_reserve` then holds `0` and
    /// its flag bit is unset). A side is set when its flag bit is, or when
    /// it is negative. Only filled when named in `ReadRequest::columns`
    /// ([`column::MARKET_SIGNED`]), empty otherwise.
    #[serde(default)]
    pub virtual_token_reserve_signed: Vec<i64>,
    #[serde(default)]
    pub virtual_quote_reserve_signed: Vec<i64>,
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
            virtual_token_reserve_signed: Vec::new(),
            virtual_quote_reserve_signed: Vec::new(),
        }
    }
    fn lens(&self) -> [usize; 14] {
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
            self.virtual_token_reserve_signed.len(),
            self.virtual_quote_reserve_signed.len(),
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
        self.virtual_token_reserve_signed.shrink_to_fit();
        self.virtual_quote_reserve_signed.shrink_to_fit();
    }
    /// Bytes per trade sent to the guest (without [`column::MARKET_SIGNED`]).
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
    /// Grouped by its signature and slot (sealing, live journal or provider
    /// archive).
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

    /// Lengths of the top-level columns, in [`column::ALL`] order.
    fn base_lens(&self) -> [usize; 22] {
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
    }

    /// Every column has `len` entries (with [`HourBatch::columns`]: every
    /// column of the set, the others none).
    pub fn consistent(&self) -> bool {
        let n = self.len;
        let mask = self.columns.unwrap_or(column::EVERY);
        let want = |bit: u64| if mask & bit != 0 { n } else { 0 };
        let base = self
            .base_lens()
            .iter()
            .enumerate()
            .all(|(i, &l)| l == want(1 << i));
        let market = match &self.market {
            // Without `columns`, a market is whole when present.
            None => self.columns.is_none() || mask & (column::MARKET | column::MARKET_SIGNED) == 0,
            Some(m) => {
                (self.columns.is_none() || mask & (column::MARKET | column::MARKET_SIGNED) != 0)
                    && m.lens().iter().enumerate().all(|(i, &l)| {
                        let bit = 1 << (22 + i);
                        // Before `select`, the signed reserves are filled
                        // or not, as the read named them.
                        l == want(bit)
                            || (self.columns.is_none()
                                && bit & column::MARKET_SIGNED != 0
                                && l == n)
                    })
            }
        };
        let signals = self.signal_flags.len() == want(column::SIGNAL_FLAGS)
            || (self.columns.is_none() && self.signal_flags.len() == n);
        let quote_sol = self.quote_price_sol.len() == want(column::QUOTE_PRICE_SOL)
            || (self.columns.is_none() && self.quote_price_sol.len() == n);
        let owner = self.token_owner.len() == want(column::TOKEN_OWNER)
            || (self.columns.is_none() && self.token_owner.len() == n);
        base && market
            && signals
            && quote_sol
            && owner
            && self.signatures.as_ref().is_none_or(|s| s.len() == n)
            && self
                .order
                .as_ref()
                .is_none_or(|o| o.lens().iter().all(|&l| l == n))
            && self
                .tx
                .as_ref()
                .is_none_or(|o| o.lens().iter().all(|&l| l == n))
    }

    /// Bytes of the columns sent to the guest, per trade.
    pub fn row_bytes(&self) -> usize {
        let mask = match self.columns {
            Some(m) => m,
            None if self.market.is_some() => column::EVERY,
            None => column::BASE,
        };
        column::row_bytes(mask)
            + self.order.as_ref().map_or(0, |_| OrderColumns::ROW_BYTES)
            + self.tx.as_ref().map_or(0, |_| TxColumns::ROW_BYTES)
    }

    /// The batch with only the columns of `mask` ([`column`] bits; market
    /// ones only when the batch has `market`), the others emptied, and a
    /// dictionary of the addresses those columns name only: in order of
    /// first use, trade by trade, columns `mint`, `pool`, `trader`,
    /// `quoteMint`, `market.creatorFeeRecipient`, `market.signer`,
    /// `tokenOwner`. The same
    /// trades give the same batch whichever columns the reader filled
    /// beyond `mask`: a read with `columns` does not depend on where it was
    /// served from. `signatures`, `order` and `tx` are kept as they are.
    pub fn select(mut self, mask: u64) -> HourBatch {
        let mask = mask & column::NAMED;
        let n = self.len;
        let old = std::mem::take(&mut self.addresses);
        let mut new_of: Vec<u32> = vec![u32::MAX; old.len()];
        let mut addresses: Vec<String> = Vec::new();
        let mut map = |i: i64| -> i64 {
            if i < 0 || i as usize >= old.len() {
                return i;
            }
            let slot = &mut new_of[i as usize];
            if *slot == u32::MAX {
                *slot = addresses.len() as u32;
                addresses.push(old[i as usize].clone());
            }
            *slot as i64
        };
        let has = |bit: u64| mask & bit != 0;
        // An empty batch has the market columns asked for, empty, as any
        // other (a reader leaves them out when it has no trade).
        let any_market = column::MARKET | column::MARKET_SIGNED;
        if n == 0 && self.market.is_none() && mask & any_market != 0 {
            self.market = Some(MarketColumns::default());
        }
        let market_cols = self.market.is_some() && mask & any_market != 0;
        for i in 0..n {
            if has(column::MINT) {
                self.mint[i] = map(self.mint[i] as i64) as u32;
            }
            if has(column::POOL) {
                self.pool[i] = map(self.pool[i] as i64) as i32;
            }
            if has(column::TRADER) {
                self.trader[i] = map(self.trader[i] as i64) as i32;
            }
            if has(column::QUOTE_MINT) {
                self.quote_mint[i] = map(self.quote_mint[i] as i64) as u32;
            }
            if let Some(m) = self.market.as_mut().filter(|_| market_cols) {
                if has(column::M_CREATOR_FEE_RECIPIENT) {
                    m.creator_fee_recipient[i] = map(m.creator_fee_recipient[i] as i64) as i32;
                }
                if has(column::M_SIGNER) {
                    m.signer[i] = map(m.signer[i] as i64) as i32;
                }
            }
            if has(column::TOKEN_OWNER) && i < self.token_owner.len() {
                self.token_owner[i] = map(self.token_owner[i] as i64) as i32;
            }
        }
        self.addresses = addresses;
        macro_rules! keep {
            ($o:expr; $($bit:ident => $f:ident),*) => {
                $( if !has(column::$bit) { $o.$f = Vec::new(); } )*
            };
        }
        keep!(self; LINE => line, OP => op, SLOT => slot, TIME_MS => time_ms,
            RECEIVED_MS => received_ms, SIDE => side, PROTOCOL => protocol, MINT => mint,
            POOL => pool, TRADER => trader, QUOTE_MINT => quote_mint, TOKEN_RAW => token_raw,
            TOKEN_DECIMALS => token_decimals, QUOTE_RAW => quote_raw,
            QUOTE_DECIMALS => quote_decimals, TOKEN_AMOUNT => token_amount,
            QUOTE_AMOUNT => quote_amount, PRICE => price, PRICE_SOL => price_sol,
            PRICE_USD => price_usd, QUOTE_PRICE_USD => quote_price_usd, USD_VALUE => usd_value,
            SIGNAL_FLAGS => signal_flags, QUOTE_PRICE_SOL => quote_price_sol,
            TOKEN_OWNER => token_owner);
        let mut mask = mask;
        if market_cols {
            let m = self.market.as_mut().unwrap();
            keep!(m; M_TOKEN_RESERVE => token_reserve, M_QUOTE_RESERVE => quote_reserve,
                M_VIRTUAL_TOKEN_RESERVE => virtual_token_reserve,
                M_VIRTUAL_QUOTE_RESERVE => virtual_quote_reserve, M_POOL_FEE_BPS => pool_fee_bps,
                M_ROUTE_FEE_BPS => route_fee_bps, M_HOLDER_REWARDS_BPS => holder_rewards_bps,
                M_CREATOR_FEE_RECIPIENT => creator_fee_recipient, M_SIGNER => signer,
                M_PRIORITY_FEE_RAW => priority_fee_raw, M_FLAGS => flags, M_EVENT => event,
                M_VIRTUAL_TOKEN_RESERVE_SIGNED => virtual_token_reserve_signed,
                M_VIRTUAL_QUOTE_RESERVE_SIGNED => virtual_quote_reserve_signed);
        } else {
            self.market = None;
            mask &= !any_market;
        }
        self.columns = Some(mask);
        self.shrink();
        self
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
            usd_value,
            signal_flags,
            quote_price_sol,
            token_owner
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
    /// `ctx.data.tokenTradesMany`: the next step of a read of many tokens
    /// (a batch, a turn given back after [`crate::many::STEP_READS`] reads'
    /// worth of work, or the end). Each token's batches are those
    /// [`Self::read_hour`] gives its own read, in increasing hour; across
    /// tokens, increasing hour then token order. The default reads each
    /// token with [`Self::read_hour`] ([`crate::many::read_merged`]).
    fn read_many(
        &self,
        cursor: &mut crate::many::ManyCursor,
    ) -> Result<crate::many::ManyStep, ReadError> {
        crate::many::read_merged(self, cursor)
    }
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
    /// `ctx.data.tokenSnapshots` / `creatorHistory`: token states at fixed
    /// ages, pre-computed (one row per token and age).
    fn token_snapshots(
        &self,
        _query: &crate::snapshots::Query,
        _control: &crate::snapshots::Control<'_>,
    ) -> Result<crate::compute::ComputeResult, ReadError> {
        Err(ReadError {
            code: crate::snapshots::codes::UNSUPPORTED.into(),
            message: "This history reader has no token snapshots".into(),
            retry_after_ms: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `changeLiquidity` is an event action of no public kind of its own:
    /// `add` or `remove` by the signs of its changes.
    #[test]
    fn liquidity_changes_are_add_or_remove_by_sign() {
        use market_flags as mf;
        use std::cmp::Ordering::{Equal as Z, Greater as P, Less as N};
        for (token, quote, kind) in [
            (P, P, mf::EVENT_ADD),
            (N, N, mf::EVENT_REMOVE),
            (Z, P, mf::EVENT_ADD),
            (Z, N, mf::EVENT_REMOVE),
            (P, Z, mf::EVENT_ADD),
            (N, Z, mf::EVENT_REMOVE),
            (N, P, mf::EVENT_REMOVE),
            (P, N, mf::EVENT_ADD),
            (Z, Z, mf::EVENT_ADD),
        ] {
            assert_eq!(
                mf::liquidity_kind(token, quote),
                kind,
                "{token:?} {quote:?}"
            );
        }
        assert!(mf::is_event_action(mf::CHANGE_LIQUIDITY));
        assert!(mf::is_event_action("add") && !mf::is_event_action("buy"));
        assert_eq!(mf::event_kind(mf::CHANGE_LIQUIDITY), None);
        assert!(mf::EVENTS.iter().all(|e| e.1 != mf::CHANGE_LIQUIDITY));
    }

    fn batch() -> HourBatch {
        let n = 3;
        let mut b = HourBatch {
            hour: 1,
            len: n,
            addresses: ["pool", "mint", "w1", "sol", "w2"]
                .map(String::from)
                .to_vec(),
            line: vec![1, 2, 3],
            op: vec![0; n],
            slot: vec![1.0; n],
            time_ms: vec![1.0, 2.0, 3.0],
            received_ms: vec![f64::NAN; n],
            side: vec![0, 1, 0],
            protocol: vec![0; n],
            mint: vec![1; n],
            pool: vec![0; n],
            trader: vec![4, -1, 2],
            quote_mint: vec![3; n],
            token_raw: vec![1; n],
            token_decimals: vec![6; n],
            quote_raw: vec![2; n],
            quote_decimals: vec![9; n],
            token_amount: vec![1.0; n],
            quote_amount: vec![2.0; n],
            price: vec![2.0; n],
            price_sol: vec![2.0; n],
            price_usd: vec![f64::NAN; n],
            quote_price_usd: vec![f64::NAN; n],
            usd_value: vec![f64::NAN; n],
            ..Default::default()
        };
        let mut m = MarketColumns::with_capacity(n);
        for i in 0..n {
            m.token_reserve.push(i as u64);
            m.quote_reserve.push(0);
            m.virtual_token_reserve.push(0);
            m.virtual_quote_reserve.push(0);
            m.pool_fee_bps.push(f64::NAN);
            m.route_fee_bps.push(f64::NAN);
            m.holder_rewards_bps.push(f64::NAN);
            m.creator_fee_recipient.push(-1);
            m.signer.push(2);
            m.priority_fee_raw.push(0);
            m.flags.push(16);
            m.event.push(0);
        }
        b.market = Some(m);
        b
    }

    #[test]
    fn select_keeps_the_columns_and_rebuilds_the_dictionary() {
        let b = batch();
        assert!(b.consistent());
        let s = b
            .clone()
            .select(column::TRADER | column::TIME_MS | column::M_FLAGS);
        assert!(s.consistent());
        assert_eq!(
            s.columns,
            Some(column::TRADER | column::TIME_MS | column::M_FLAGS)
        );
        // Traders only, in order of first use: w2, w1.
        assert_eq!(s.addresses, ["w2", "w1"]);
        assert_eq!(s.trader, [0, -1, 1]);
        assert_eq!(s.time_ms, b.time_ms);
        assert!(s.line.is_empty() && s.mint.is_empty() && s.price.is_empty());
        let m = s.market.as_ref().unwrap();
        assert_eq!(m.flags, [16, 16, 16]);
        assert!(m.token_reserve.is_empty() && m.signer.is_empty());
        assert_eq!(s.row_bytes(), 4 + 8 + 2);
        // Without market columns, no market; an empty batch keeps the ones asked for.
        assert!(b.clone().select(column::LINE).market.is_none());
        let e = HourBatch::empty(1, BatchSource::Sealed, false).select(column::M_FLAGS);
        assert!(e.consistent() && e.market.is_some());
        // A column missing from a batch that claims it is inconsistent.
        let mut bad = b.select(column::LINE | column::OP);
        bad.op.pop();
        assert!(!bad.consistent());
        assert_eq!(column::of("market.flags"), Some(column::M_FLAGS));
        assert_eq!(column::of("nope"), None);
        assert_eq!(column::names(column::FAST).len(), 16);
    }

    #[test]
    fn only_fast_columns_without_groups_are_fast() {
        let mut r = ReadRequest {
            scope: Scope::Token("m".into()),
            since_ms: 0,
            until_ms: 1,
            side: SideFilter::Any,
            with_signatures: false,
            allow_partial: false,
            after_hour: None,
            with_market: false,
            with_events: false,
            with_order: false,
            with_tx: false,
            columns: None,
            market_columns_listed: false,
        };
        assert!(!r.fast());
        assert!(!r.fast_v3());
        r.columns = Some(column::FAST);
        assert!(r.fast() && r.fast_v3() && r.reads_market());
        r.columns = Some(column::LINE | column::PRICE);
        assert!(!r.fast());
        r.columns = Some(column::LINE);
        r.with_order = true;
        assert!(r.fast() && r.fast_v3());
        r.columns = Some(column::FAST);
        // The order with `market.flags`: v4 files only.
        assert!(r.fast() && !r.fast_v3());
        r.with_tx = true;
        assert!(!r.fast());
        r.with_tx = false;
        r.with_signatures = true;
        assert!(!r.fast());
        r.with_signatures = false;
        r.with_order = false;
        r.with_tx = true;
        assert!(r.fast());
        r.with_tx = false;
        r.columns = Some(column::LINE);
        r.with_events = true;
        assert!(!r.fast());
        r.with_events = false;
        r.with_market = true;
        assert_eq!(r.batch_columns(), Some(column::LINE | column::MARKET));
        assert!(!r.fast());
        // Opt-in `marketColumns: "listed"`: only listed market columns are kept.
        r.market_columns_listed = true;
        r.with_events = true;
        r.with_order = true;
        r.columns = Some(column::FAST | column::FAST_V4);
        assert_eq!(r.batch_columns(), Some(column::FAST | column::FAST_V4));
        assert!(r.fast() && !r.fast_v3());
        // Adding a non-fast market column falls back to blocks.
        r.columns = Some(column::FAST | column::FAST_V4 | column::M_SIGNER);
        assert!(!r.fast());
    }
}
