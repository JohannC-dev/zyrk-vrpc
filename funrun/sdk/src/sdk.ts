/**
 * `@johannc-dev/zyrk` 0.2: what a hosted program imports.
 *
 * This module is bundled into the program: it has no dependency and its
 * runtime part is a handful of small, neutral helpers (reading a row of an
 * {@link HourBatch}, building a trade id). It ships tooling, never a strategy.
 */

export type Json =
  | null
  | boolean
  | number
  | string
  | Json[]
  | { [key: string]: Json };

/**
 * What a program sends (results, state, job arguments, logs, emits): JSON,
 * read-only arrays accepted, `undefined` properties dropped as by
 * `JSON.stringify`.
 */
export type JsonInput =
  | null
  | boolean
  | number
  | string
  | readonly JsonInput[]
  | { readonly [key: string]: JsonInput | undefined };

/** A base58 Solana address (mint, wallet, pool). */
export type Address = string;

// ---------------------------------------------------------------- history --

/**
 * A history window, `[sinceMs, untilMs)` in milliseconds since the epoch,
 * at most 31 days long.
 */
export interface Window {
  readonly sinceMs: number;
  readonly untilMs: number;
  /**
   * Accept hours with gaps or rejected operations instead of failing with
   * `partial_coverage`. Such batches have `complete: false`.
   */
  readonly allowPartial?: boolean;
  /** Fill `HourBatch.signatures` (88 characters per trade: ask only if needed). */
  readonly withSignatures?: boolean;
  /**
   * Fill `HourBatch.market`: pool reserves, fee rates, signer, priority fee
   * and flags of each trade (75 more bytes per trade, counted in the read
   * limit). Without it these fields are neither read nor sent.
   */
  readonly withMarket?: boolean;
  /**
   * Also return pool events as rows with `side` {@link Side.event} and their
   * kind in `market.event` (implies `withMarket`). Token reads: every event of
   * the mint (creation, migration, pool creation, liquidity added or
   * removed). Wallet reads: the tokens the wallet created. Event rows have
   * `op` 65535; skip them (`side[i] === Side.event`) when you sum trades.
   */
  readonly withEvents?: boolean;
  /**
   * Fill `HourBatch.order` (on-chain order: transaction index, event rank,
   * block time) and deliver each batch in on-chain order instead of provider
   * order. 15 bytes per trade.
   */
  readonly withOrder?: boolean;
  /**
   * Fill `HourBatch.tx`: the transaction of each trade (an id shared by the
   * trades of one transaction, kept after signatures are dropped) and its
   * place in it. Does not change the batch order. 7 bytes per trade.
   */
  readonly withTx?: boolean;
}

/** Options of `ctx.data.walletTrades` and `ctx.data.tokenTrades`. */
export interface TradeQuery extends Window {
  /** Only buys or only sells. Default: both. */
  readonly side?: "buy" | "sell";
  /**
   * Only these columns of each {@link HourBatch} (the others are
   * `undefined`; `hour`, `source`, `complete`, `skipped`, `length` and
   * `addresses` are always there, and the groups `withMarket`, `withOrder`,
   * `withTx`, `withSignatures` ask for come whole unless
   * `marketColumns: "listed"` is set). Same values as without `columns`,
   * but `addresses` holds only the addresses these columns name, so their
   * indexes differ. Token reads of {@link FastColumn}s (and, with
   * `marketColumns: "listed"`, {@link FastMarketColumn}s, `withEvents` and
   * `withOrder`) are served from pre-decoded columns: several times faster
   * for backtests over many tokens. Fewer columns also count less against
   * the read limit.
   */
  readonly columns?: readonly Column[];
  /**
   * Controls which `market.*` columns are kept when `withMarket` or
   * `withEvents` is set alongside `columns`:
   * - `"all"` (default): every non-signed `market.*` column is included,
   *   even if not listed in `columns` (existing behaviour).
   * - `"listed"`: only the `market.*` columns explicitly listed in `columns`
   *   are returned. When `columns` names only {@link FastColumn}s and
   *   {@link FastMarketColumn}s (plus `signalFlags`), `tokenTrades` reads
   *   with `withEvents` and/or `withOrder` are served from pre-decoded
   *   columns (faster, same result).
   */
  readonly marketColumns?: "all" | "listed";
}

/**
 * Options of `ctx.data.tokenTradesMany`: the tokens (`tokens`, all over
 * `sinceMs`/`untilMs`) or one window per token (`tokenWindows`; an entry
 * without `sinceMs`/`untilMs` takes the shared ones), and the options of
 * `tokenTrades` for all of them. 1 to 5000 tokens; a mint may appear twice.
 */
export type TokenTradesManyQuery = Omit<
  TradeQuery,
  "sinceMs" | "untilMs" | "marketColumns"
> &
  (
    | {
        readonly tokens: readonly Address[];
        readonly sinceMs: number;
        readonly untilMs: number;
        readonly tokenWindows?: undefined;
      }
    | {
        readonly tokenWindows: readonly {
          readonly mint: Address;
          readonly sinceMs?: number;
          readonly untilMs?: number;
        }[];
        readonly sinceMs?: number;
        readonly untilMs?: number;
        readonly tokens?: undefined;
      }
  );

/**
 * A batch of `ctx.data.tokenTradesMany`: the {@link HourBatch} that
 * `tokenTrades(token, window)` gives for this hour, with its token.
 */
export interface TokenHourBatch extends HourBatch {
  /** The mint of this batch. */
  readonly token: Address;
  /** Its place in `tokens` (or `tokenWindows`). */
  readonly tokenIndex: number;
}

/** A column of {@link HourBatch} a read can ask for (`columns`). */
export type Column =
  | FastColumn
  | FastMarketColumn
  /**
   * Manipulation signals ({@link SignalFlag}), only sent when named; a read
   * of {@link FastColumn}s / {@link FastMarketColumn}s and `signalFlags` is
   * still served from the pre-decoded columns.
   */
  | "signalFlags"
  /**
   * Provider price of one quote unit in SOL (the SOL leg of a multihop
   * `SOL -> quote -> token` trade), only sent when named.
   */
  | "quotePriceSol"
  /**
   * The wallet whose tokens a router trade moved, when it is not `trader`
   * (index in `addresses`, `-1` otherwise), only sent when named.
   */
  | "tokenOwner"
  | "receivedMs"
  | "price"
  | "priceSol"
  | "priceUsd"
  | "quotePriceUsd"
  | "usdValue"
  | "market.holderRewardsBps"
  | "market.creatorFeeRecipient"
  | "market.signer"
  | "market.priorityFeeRaw";

/**
 * Columns kept pre-decoded for every sealed hour: a token read asking for
 * these only is served from them. The execution price is
 * `quoteAmount[i] / tokenAmount[i]` (or exactly, from `quoteRaw` and
 * `tokenRaw`).
 */
export type FastColumn =
  | "line"
  | "op"
  | "slot"
  | "timeMs"
  | "side"
  | "protocol"
  | "mint"
  | "trader"
  | "quoteMint"
  | "tokenRaw"
  | "tokenDecimals"
  | "quoteRaw"
  | "quoteDecimals"
  | "tokenAmount"
  | "quoteAmount"
  | "market.flags";

/**
 * Pool and market columns also kept pre-decoded (on hours prepared since
 * they were added; older hours read them from blocks, same result): served
 * from pre-decoded columns together with {@link FastColumn}s, including with
 * `withEvents` and/or `withOrder` when `marketColumns: "listed"` is set.
 */
export type FastMarketColumn =
  | "pool"
  | "market.event"
  | "market.tokenReserve"
  | "market.quoteReserve"
  | "market.virtualTokenReserve"
  | "market.virtualQuoteReserve"
  | "market.virtualTokenReserveSigned"
  | "market.virtualQuoteReserveSigned"
  | "market.poolFeeBps"
  | "market.routeFeeBps";

/** `HourBatch.side` values. */
export const Side = { buy: 0, sell: 1, event: 2 } as const;
/** `HourBatch.protocol` values. */
export const Protocol = {
  pumpfun: 0,
  pumpswap: 1,
  meteoraDbc: 2,
  meteoraDammV2: 3,
} as const;
/** Public protocol name. */
export type ProtocolName =
  | "pumpfun"
  | "pumpswap"
  | "meteora-dbc"
  | "meteora-damm-v2";
/** Bits of `HourBatch.order.flags`. A trade has `known` or one `unknown*` reason. */
export const OrderFlag = {
  /** `txIndex` and `eventIndex` are set. */
  known: 1,
  /** Joined by the trade's signature. */
  bySignature: 2,
  /**
   * An identical trade (same slot, pool, trader and amounts) sits in another
   * transaction of the slot: which of the two is which is not certain.
   */
  ambiguous: 4,
  /** An amount of the trade equals none of its chain event's. */
  amountDiffers: 8,
  /** The slot's block was searched; no transaction fits the trade. */
  unknownNoMatch: 16,
  /** Order not known yet: open hour, hour not ordered yet, slot not covered. */
  unknownNotCovered: 32,
  /** Nothing to join (no slot, or no operation with a chain event). */
  unknownNoKey: 64,
  /**
   * The finalized chain has no block at the trade's slot (skipped slot,
   * abandoned fork): the provider published a trade that did not happen.
   * Drop it from a backtest.
   */
  notFinalized: 128,
} as const;
/**
 * Bits of `HourBatch.signalFlags` and of `signalFlags` in `ctx.compute`:
 * why a trade's gains were not reachable by an outside trader (see the
 * docs, "Signaux de manipulation"). Computed per sealed hour once the next
 * hour is sealed too; before that, and in the open hour, a trade has
 * `unchecked` only.
 */
export const SignalFlag = {
  /** The trade's row multiplies its pool's effective SOL (quote) reserve by 5 or more. */
  reserveJump: 1,
  /**
   * A buy in the creation slot of a bundled launch: 3 wallets or more other
   * than the creator buy in that slot, together 5 % of the supply or more.
   */
  bundle: 2,
  /**
   * A leg of a wallet's round trip on the token (a buy and a sell within 2
   * slots, token amounts within 5 %), in one transaction or repeated (3
   * round trips within 30 minutes).
   */
  wash: 4,
  /** No signals for this trade's hour yet: the other bits say nothing. */
  unchecked: 128,
} as const;

/** `order.txIndex` value when unknown. */
export const NO_TX_INDEX = 0xffff_ffff;
/** `order.eventIndex` value when unknown. */
export const NO_EVENT_INDEX = 0xffff;

/**
 * On-chain order of each trade of a batch (`withOrder: true`). With it, the
 * batch is sorted by `(slot, txIndex, eventIndex)`, trades of unknown order
 * last within their slot. `(slot, txIndex)` names the transaction.
 */
export interface OrderColumns {
  /** Index of the transaction in its block (votes included, as `getBlock`); {@link NO_TX_INDEX} when unknown. */
  readonly txIndex: Uint32Array;
  /**
   * Rank of the trade's event among the Pump.fun/PumpSwap events of its
   * transaction, in execution order; {@link NO_EVENT_INDEX} when unknown.
   */
  readonly eventIndex: Uint16Array;
  /** Block time from the chain in ms (1 s resolution); `NaN` when unknown. */
  readonly blockTimeMs: Float64Array;
  /** {@link OrderFlag} bits. */
  readonly flags: Uint8Array;
}

/** `tx.id` value when the transaction is unknown. */
export const NO_TX_ID = 0xffff_ffff;
/**
 * Bits of `HourBatch.tx.flags`. A trade has one grouping bit
 * (`bySignature`, `byChain` or `unknown`) and, when grouped, one index bit
 * (`chainIndex` or `providerIndex`).
 */
export const TxFlag = {
  /** Grouped by its signature and slot (live, sealing or provider archive). */
  bySignature: 1,
  /** Grouped by its on-chain `(slot, txIndex)`, for an hour stored without signatures. */
  byChain: 2,
  /** `index` is the on-chain event rank: exact execution order. */
  chainIndex: 4,
  /**
   * `index` is the provider's order. The provider groups the events of a
   * transaction by type (transfers, trades, liquidity, fees): not exact,
   * though it matched the chain for 99.9 % of the pairs of trades measured.
   */
  providerIndex: 8,
  /** No transaction known: `id` is {@link NO_TX_ID}. */
  unknown: 16,
} as const;

/**
 * The transaction of each trade of a batch (`withTx: true`). Trades of one
 * batch with the same `id` are in the same transaction (a route through
 * several pools, a bundle-like multi-operation transaction): `id` is unique
 * within the hour (the provider line of the transaction's first row), so
 * `(hour, id)` names it. Order the trades of one transaction by `index`
 * when they share the same index bit of `flags`, else by `(line, op)`.
 */
export interface TxColumns {
  /** Transaction id within the hour; {@link NO_TX_ID} when unknown. */
  readonly id: Uint32Array;
  /** Place of the trade in its transaction (see {@link TxFlag}); 65535 when unknown. */
  readonly index: Uint16Array;
  /** {@link TxFlag} bits. */
  readonly flags: Uint8Array;
}

/** Value of an address column (`pool`, `trader`) when the address is absent. */
export const NO_ADDRESS = -1;
export const HOUR_MS = 3_600_000;
/** Wrapped SOL, the usual quote mint. */
export const SOL_MINT: Address = "So11111111111111111111111111111111111111112";

/**
 * The trades of one hour of a window, as columns: entry `i` of every array
 * describes trade `i`. Rows are in provider order `(hour, line, op)`, or in
 * on-chain order with `withOrder: true` (see {@link OrderColumns}).
 *
 * Arrays are read-only views of server memory, valid for the whole
 * execution. Copy what you keep (`Array.from`, `slice`) only if you need to
 * modify it. Floats use `NaN` for an absent value.
 */
export interface HourBatch {
  /**
   * Hour of the file the trades are stored in: `hour * 3_600_000` is its
   * first millisecond. The provider files a trade by its reception, so a few
   * trades may carry a `timeMs` just outside this hour (still in the window).
   */
  readonly hour: number;
  /** `sealed`: final. `live`: the open hour, may still change once sealed. */
  readonly source: "sealed" | "live";
  /**
   * No gap and no rejected operation in this hour for this read. With
   * `allowPartial`, an hour of the window with a coverage gap and no trade
   * still comes, empty (`length: 0`) and `complete: false`.
   */
  readonly complete: boolean;
  /** Operations of this hour that could not be normalized (not in the batch). */
  readonly skipped: number;
  /** Number of trades: the length of every column. */
  readonly length: number;
  /** Dictionary of this batch. `mint`, `pool`, `trader`, `quoteMint` index it. */
  readonly addresses: readonly Address[];

  // Identity and order. The id of trade `i` is `"{hour}:{line[i]}:{op[i]}"`.
  readonly line: Uint32Array;
  readonly op: Uint16Array;
  readonly slot: Float64Array;
  readonly timeMs: Float64Array;
  /** Reception time for live trades; `NaN` when unknown. */
  readonly receivedMs: Float64Array;

  // What and who.
  /** `0` buy, `1` sell (see {@link Side}). */
  readonly side: Uint8Array;
  /** `0` pumpfun (bonding curve), `1` pumpswap (AMM), `2` meteora-dbc (bonding curve), `3` meteora-damm-v2 (AMM) (see {@link Protocol}). */
  readonly protocol: Uint8Array;
  readonly mint: Uint32Array;
  /** `-1` when absent. */
  readonly pool: Int32Array;
  /** `-1` when absent. */
  readonly trader: Int32Array;
  readonly quoteMint: Uint32Array;

  // Amounts: raw integers (exact) and with decimals applied (convenient).
  // What the trader really paid (buy) or received (sell), fees included
  // (since 2026-11-21 14:44:57 UTC from the provider; older rows converted).
  readonly tokenRaw: BigUint64Array;
  readonly tokenDecimals: Uint8Array;
  readonly quoteRaw: BigUint64Array;
  readonly quoteDecimals: Uint8Array;
  readonly tokenAmount: Float64Array;
  readonly quoteAmount: Float64Array;

  // Prices reported by the provider, not validated, not execution prices.
  /** Raw provider price (quote per token). Often the only price present. */
  readonly price: Float64Array;
  readonly priceSol: Float64Array;
  readonly priceUsd: Float64Array;
  readonly quotePriceUsd: Float64Array;
  readonly usdValue: Float64Array;

  /** Only with `withSignatures: true`; `null` when not stored for a trade. */
  readonly signatures?: readonly (string | null)[];
  /** Only with `withMarket: true`. */
  readonly market?: MarketColumns;
  /** Only with `withOrder: true`; the batch is then in on-chain order. */
  readonly order?: OrderColumns;
  /** Only with `withTx: true`. */
  readonly tx?: TxColumns;
  /**
   * Only when `columns` names `"signalFlags"`: {@link SignalFlag} bits of
   * each trade (`unchecked` for a trade of an hour without signals yet).
   */
  readonly signalFlags?: Uint8Array;
  /**
   * Only when `columns` names `"quotePriceSol"`: provider price of one quote
   * unit in SOL (`NaN` when absent, e.g. hours sealed before it was kept).
   * With `quoteAmount`, the SOL value of a trade quoted in another token.
   */
  readonly quotePriceSol?: Float64Array;
  /**
   * Only when `columns` names `"tokenOwner"`: for a trade through a router
   * (the `trader` is the router's account), the wallet that really
   * received the tokens (a buy) or gave them (a sell), as an index in
   * `addresses`; `-1` when it is the trader or unknown (hours sealed
   * before it, rows without the provider's balances). Wallet reads
   * (`walletTrades`) index by `trader`, not by this column; a program that
   * keeps positions by wallet may credit the trade to `tokenOwner` when it
   * is `>= 0` (to `trader` otherwise).
   */
  readonly tokenOwner?: Int32Array;
}

/** `MarketColumns.event` values. */
export const MarketEvent = {
  /** A trade. */
  none: 0,
  /** The token left its bonding curve: `pool` is the new pumpswap pool, reserves are its own. */
  migrate: 1,
  createPool: 2,
  /** Liquidity added by `trader`: amounts added, reserves after. */
  add: 3,
  /** Liquidity removed by `trader`: amounts removed, reserves after. */
  remove: 4,
  /**
   * The token was created: `market.signer` signed it, `market.creatorFeeRecipient`
   * is the creator named by the bonding curve (they differ for 17 % of
   * creations). The creator's initial buy, if any, is the trade of the same
   * `line`, flagged {@link MarketFlag.creatorInitialBuy}.
   */
  create: 5,
  /**
   * Fee distributions (provider `distributeFees` rows, `withEvents` token
   * reads). `quoteMint` is the mint paid (`feeMint`; SOL for `sol`),
   * `quoteRaw` the total paid by the row (at `quoteDecimals`: the mint's
   * decimals when known, else those the amounts are written with),
   * `tokenRaw` 0, `trader` the recipient when the row has a single one
   * ({@link NO_ADDRESS} otherwise). Fees to the token's holders, up to 8
   * recipients per row.
   */
  feeHolders: 6,
  /** Creator fees paid to the shareholders of a fee-sharing token. */
  feeShareholders: 7,
  /**
   * Creator fees collected by the creator. Usually without token
   * ({@link MarketFlag.feeWithoutToken}): such rows are in no token read.
   */
  feeCreator: 8,
  /** Fees claimed by a social account. */
  feeSocial: 9,
  /** A fee distribution of another type. */
  feeOther: 10,
} as const;

/** Bits of `MarketColumns.flags`. */
export const MarketFlag = {
  /** `tokenReserve` and `quoteReserve` are set. */
  reserves: 1,
  /**
   * `virtualTokenReserve` and `virtualQuoteReserve` are both set (always
   * with {@link MarketFlag.virtualTokenReserve} and
   * {@link MarketFlag.virtualQuoteReserve}). PumpSwap trades usually carry
   * one side only: test the side you need instead.
   */
  virtualReserves: 2,
  /**
   * The provider row holds several operations on this pool (e.g. a buy and
   * a sell in one transaction): its reserves are the state after the whole
   * row, not after this operation.
   */
  multiOpRow: 4,
  /**
   * Token reads only: the previous trade of this pool in the batch, with
   * this trade's token amount, does not give this trade's **token**
   * reserve (the SOL side is {@link MarketFlag.quoteChainBreak}'s). An
   * event between them is missing (liquidity, migration, a row the provider
   * did not send) or the provider order differs from the chain order.
   */
  chainBreak: 8,
  /**
   * No token reserve check: no earlier trade of this pool in the batch (first
   * of the pool in the hour, a wallet read), an earlier inverted-pool row
   * without fee rate, or an inverted-pool row of so many operations that its
   * possible fees make more than 256 sums.
   */
  chainUnchecked: 16,
  /** The creator's initial buy, made by the `create` of the token. */
  creatorInitialBuy: 32,
  /** `cashbackEnabled` of the provider row. */
  cashback: 64,
  /** `mayhemMode` of the provider row. */
  mayhem: 128,
  /**
   * A fee distribution that names no token (`mint` is the empty address):
   * creator fees collected from the creator's vault, which pools the fees
   * of all the creator's tokens. No read returns such rows today (they are
   * in no token read): reserved for a read of fee recipients.
   */
  feeWithoutToken: 256,
  /**
   * PumpSwap pool inverted on-chain (token is the on-chain quote): fees are
   * taken in tokens. A buy's `tokenRaw` is what the buyer got, the token fee
   * taken off (the one amount rule; rows before 2026-11-21 14:44:57 UTC
   * converted). The reserve is the provider's, which leaves out the token
   * fee of the row's last trade: a buy of X out of the pool leaves
   * `ceil(X * 25 / 10000)` more tokens in it. `chainBreak` accounts for it.
   */
  invertedPool: 512,
  /** `virtualTokenReserve` is set (a negative provider value is not). */
  virtualTokenReserve: 1024,
  /**
   * `virtualQuoteReserve` is set (a negative provider value is not: see
   * `market.virtualQuoteReserveSigned`). On PumpSwap (pools created by
   * pump.fun) it is the virtual reserve **before** the trade, while
   * `quoteReserve` is after it: see {@link MarketColumns} for the effective
   * reserve.
   */
  virtualQuoteReserve: 2048,
  /**
   * Token reads only (as {@link MarketFlag.chainBreak}): the SOL (quote)
   * reserve does not follow from the previous row of the pool. PumpSwap:
   * the effective reserve before this row
   * (`quoteReserve − quote flow of the row + virtualQuoteReserveSigned`)
   * differs from the previous row's plus that row's quote flow by more than
   * that row's possible fees (`quoteRaw × max(poolFeeBps, routeFeeBps) /
   * 10 000`, rounded up, + 2, plus the row's own fees but its last trade's
   * on a multi-operation row; none on inverted pools, whose SOL side takes no
   * fee). Pump.fun: `quoteReserve` differs from the
   * previous row's plus this row's quote flow by more than 2 raw units a
   * trade. Quote flow: buys and liquidity added count `+quoteRaw`, sells and
   * liquidity removed `−quoteRaw`, each trade read both as `quoteRaw` (what
   * the trader really paid or got) and as the amount before the pool's fee
   * (what moved the pool): a row breaks when no reading fits.
   */
  quoteChainBreak: 4096,
  /**
   * No SOL reserve check: every row with {@link MarketFlag.chainUnchecked},
   * a virtual quote reserve given on one side of the pair only, a previous
   * PumpSwap row without fee rate; rows of exports written before this bit.
   */
  quoteChainUnchecked: 8192,
} as const;

/**
 * Pool state and fees of each trade (`withMarket: true`), entry `i` for
 * trade `i`. Reserves are raw integers (token at `tokenDecimals`, quote at
 * `quoteDecimals`): the state of the pool **after** the provider row of the
 * trade. `0` when absent (see `flags`). Rates in basis points, `NaN` when
 * absent.
 */
export interface MarketColumns {
  /** Real reserves (provider `tokensInPool`, `quoteInPool`). */
  readonly tokenReserve: BigUint64Array;
  readonly quoteReserve: BigUint64Array;
  /**
   * Pumpfun: the total virtual reserves of the bonding curve, the ones its
   * constant product uses (after the row, as the real ones). Pumpswap: a
   * virtual amount added to the real reserve, usually on one side only, and
   * the value **before** the trade (on-chain `virtual_quote_reserves` of the
   * swap event). Each side is set when its flag is
   * ({@link MarketFlag.virtualTokenReserve},
   * {@link MarketFlag.virtualQuoteReserve}), `0` otherwise: a negative
   * provider value too (see the signed columns).
   *
   * PumpSwap's `quoteReserve` is the on-chain reserve before the trade plus
   * `quoteRaw` (buy) or minus it (sell): fees ignored. So the effective
   * quote reserve **before** a trade is
   * `quoteReserve − quoteRaw (buy) / + quoteRaw (sell) +
   * virtualQuoteReserveSigned`; the one after it is that of the pool's next
   * row (no formula from the row alone: the split of the fees is not
   * given). The provider's `price` is
   * `(quoteReserve + virtualQuoteReserve) / tokenReserve` (normal pools),
   * `quoteReserve / (tokenReserve + virtualTokenReserve)` (inverted pools).
   */
  readonly virtualTokenReserve: BigUint64Array;
  readonly virtualQuoteReserve: BigUint64Array;
  /** Provider `poolFeeRate` × 10 000. */
  readonly poolFeeBps: Float64Array;
  /** Provider `solRouteFeeRate` × 10 000. */
  readonly routeFeeBps: Float64Array;
  /** Provider `holderRewardsRate` × 10 000. */
  readonly holderRewardsBps: Float64Array;
  /** Index in `addresses` of the creator fee recipient; `-1` when absent. */
  readonly creatorFeeRecipient: Int32Array;
  /** Index in `addresses` of the transaction signer; `-1` when absent. */
  readonly signer: Int32Array;
  /** Priority fee of the transaction in lamports; `2n ** 64n - 1n` when absent. */
  readonly priorityFeeRaw: BigUint64Array;
  /** {@link MarketFlag} bits. */
  readonly flags: Uint16Array;
  /** {@link MarketEvent}: `0` for a trade. */
  readonly event: Uint8Array;
  /**
   * The provider's virtual reserves with their sign, `0n` when absent. Only
   * when the read names them in `columns` (`withMarket` alone does not send
   * them). A side is set when its flag is set (then equal to the unsigned
   * column) or when it is negative (the unsigned column then holds `0n` and
   * its flag is unset). PumpSwap sends negative ones: fees parked in the
   * SOL vault (`virtualQuoteReserveSigned`), most inverted pools
   * (`virtualTokenReserveSigned`).
   */
  readonly virtualTokenReserveSigned?: BigInt64Array;
  readonly virtualQuoteReserveSigned?: BigInt64Array;
}

/**
 * Latest known token metadata (`ctx.data.tokenInfo`, also `metadata` of
 * `tokenTotals`): provider values copied verbatim from the newest row of the
 * mint that is cheap to reach, `null` when the row lacks them. `name`,
 * `symbol` and `uri` of sealed hours come from the token index of the newest
 * sealed hour that has them, cut at 128, 64 and 512 UTF-8 bytes.
 */
export type TokenMetadata = {
  readonly name: string | null;
  readonly symbol: string | null;
  readonly uri: string | null;
  /** Provider value in token units (may be fractional). */
  readonly supply: number | null;
  readonly decimals: number | null;
  readonly tokenProgram: string | null;
  readonly mintAuthority: string | null;
  readonly freezeAuthority: string | null;
  readonly quoteMint: string | null;
  readonly quoteName: string | null;
  readonly quoteSymbol: string | null;
  readonly quoteUri: string | null;
  /**
   * Decimals of `quoteMint`: the row's, else 9 for SOL and 6 for USDC, else
   * those of the quote table (rows sent before 2026-10-29 18:15 UTC lack
   * them), else `null` (absent from metadata saved by older exports).
   */
  readonly quoteDecimals?: number | null;
  /** Time, slot and signature of the row the values come from. */
  readonly asOfMs: number | null;
  readonly slot: number | null;
  readonly signature: string | null;
  /** `"open"`: the hour being written; `"sealed"`: a stored hour. */
  readonly source: "sealed" | "open";
  /** Time of the row `name`/`symbol`/`uri` come from (absent: no names known). */
  readonly namesAsOfMs?: number | null;
  /** One of `name`/`symbol`/`uri` was longer than its limit and was cut. */
  readonly namesTruncated?: boolean;
};

/** `ctx.data.tokenInfo`: metadata and creation, no volumes. */
export type TokenInfo = {
  readonly mint: Address;
  readonly known: boolean;
  /** `null` when the creation is not in the first retained block. */
  readonly createdMs: number | null;
  readonly creation: Json;
  readonly metadata: TokenMetadata | null;
};

/**
 * Parameters of `ctx.data.volumeSearch` (`since`/`until` in **seconds**,
 * multiples of 60, `[since, until)`, at most 31 days). Paging is handled by
 * `ctx.data.volumeSearch`: there is no `cursor`.
 */
export interface VolumeSearchParams {
  readonly since: number;
  readonly until: number;
  /** Decimal amounts of the quote, as strings (e.g. `"10.5"`). */
  readonly min?: string;
  readonly max?: string;
  /** Quote mint. Default: SOL. */
  readonly quote?: Address;
  readonly currency?: "quote";
  /** Page size. */
  readonly limit?: number;
  readonly allow_partial?: boolean;
}

// ------------------------------------------------------------------- jobs --

export type JobStatus =
  | "queued"
  | "running"
  | "succeeded"
  | "failed"
  | "cancelled"
  | "expired"
  | "acknowledged";

/** Why an execution failed. `kind` is stable; test `code`, not `message`. */
export interface JobFailure {
  readonly kind: "program" | "limit" | "infrastructure" | "permission";
  readonly code: string;
  readonly message: string;
}

/**
 * Where a job stands. Continuations are followed: `id` is the id you asked
 * for, the status is that of the last execution of its chain.
 */
export type JobResult =
  | { readonly id: string; readonly status: "queued" | "running" }
  | { readonly id: string; readonly status: "succeeded"; readonly result: Json }
  | {
      readonly id: string;
      readonly status: "failed";
      readonly error: JobFailure;
    }
  | {
      readonly id: string;
      readonly status: "cancelled" | "expired" | "acknowledged";
    };

/** The job is over: its status will not change any more. */
export function isFinal(result: JobResult): boolean {
  return result.status !== "queued" && result.status !== "running";
}

export interface StartJob {
  /** A function of this program. */
  readonly function: string;
  readonly args: JsonInput;
  /** Called with {@link CompletionArgs} when the job ends. */
  readonly onComplete?: string;
}

// ---------------------------------------------------------- subscriptions --

export type Trigger =
  | {
      readonly kind: "trade";
      readonly mint?: Address;
      readonly wallet?: Address;
    }
  | {
      readonly kind: "volume";
      /**
       * Quote volume threshold, raw units, decimal string: volume since
       * creation, or over the last `windowMs` when given.
       */
      readonly thresholdRaw: string;
      readonly mint?: Address;
      readonly quote?: Address;
      /**
       * Sliding window, 1 000 to 3 600 000 ms: fires on the trade that brings
       * the token's volume of the last `windowMs` from below the threshold to
       * at least it; again only after it fell back below.
       */
      readonly windowMs?: number;
    }
  | {
      readonly kind: "priceVariation";
      readonly mint?: Address;
      readonly mode: "rise" | "fall" | "both";
      /**
       * 1.01 to 11, at most four decimals: `rise` is end ≥ start × factor,
       * `fall` end ≤ start ÷ factor. See {@link priceFactor} for percents.
       */
      readonly factor: number;
      /** 15 000 to 3 600 000. */
      readonly durationMs: number;
    }
  | {
      readonly kind: "interval";
      /** 1 000 to 86 400 000. */
      readonly everyMs: number;
    }
  | {
      /**
       * Pool events of the live feed ({@link PoolEvent}): of `mint`, or of
       * every token without it; of the listed kinds, or every kind.
       */
      readonly kind: "poolEvent";
      readonly mint?: Address;
      /** Non-empty, no duplicate. */
      readonly events?: readonly PoolEventKind[];
    };

/** Names of the pool events ({@link MarketEvent} keys other than `none`). */
export type PoolEventKind = Exclude<keyof typeof MarketEvent, "none">;

export interface Subscription {
  /** Function called with a {@link Delivery}. */
  readonly function: string;
  readonly trigger: Trigger;
  /** After an interruption: `latest` skips to now, `replay` catches up. */
  readonly recovery: "latest" | "replay";
  /** 1 to 10 000, default 1 000 (the runtime caps replay at 1 000). */
  readonly maxReplayEvents?: number;
}

/**
 * A trade as published by the live feed (the `operation` of a `trade` or
 * `volume` event), with `id` the trade id `"hour:line:op"`. Only the fields
 * most programs read are typed; the others are kept as they come.
 */
export interface MarketOperation {
  readonly id: string;
  readonly mint: Address;
  readonly trader: Address | null;
  readonly pool: Address | null;
  readonly side: "buy" | "sell";
  readonly protocol: ProtocolName;
  readonly token: {
    readonly raw: string;
    readonly amount: string;
    readonly decimals: number;
  };
  readonly quote: {
    readonly mint: Address;
    readonly raw: string;
    readonly amount: string;
    readonly decimals: number;
  };
  readonly time: { readonly ms: number; readonly receivedMs: number | null };
  /** `ord` is `"hour:line:op"`, the id used by {@link HourBatch}. */
  readonly order: { readonly ord: string; readonly slot: number } | null;
  /** The trade's transaction, as {@link TxColumns} (absent from older servers). */
  readonly tx?: OperationTx;
  readonly publishSeq: number | null;
  readonly cumulativeQuoteRawAfter: string | null;
  readonly [field: string]: unknown;
}

/**
 * A pool event as published by the live feed: the same values as the
 * `withEvents` row of {@link HourBatch} for the same provider row (`order.ord`
 * is its `"hour:line:65535"` id, `code` its `market.event`).
 */
export interface PoolEvent {
  readonly type: "poolEvent";
  readonly kind: PoolEventKind;
  /** {@link MarketEvent} value. */
  readonly code: number;
  readonly id: string;
  readonly mint: Address;
  /** For a migration, the new pumpswap pool. */
  readonly pool: Address;
  readonly protocol: ProtocolName;
  /** The liquidity provider of `add` / `remove`; `null` otherwise. */
  readonly trader: Address | null;
  readonly signature: string | null;
  /** Amounts added or removed; `"0"` for other kinds. */
  readonly token: {
    readonly raw: string;
    readonly amount: string;
    readonly decimals: number;
  };
  readonly quote: {
    readonly mint: Address;
    readonly raw: string;
    readonly amount: string;
    readonly decimals: number;
  };
  readonly time: { readonly ms: number; readonly receivedMs: number | null };
  readonly order: { readonly ord: string; readonly slot: number };
  /** The event's transaction, as {@link TxColumns} (absent from older servers). */
  readonly tx?: OperationTx;
  readonly publishSeq: number;
  /** The pool after the row: raw reserves (decimal strings), fees, signer. */
  readonly market: {
    readonly tokenReserveRaw: string | null;
    readonly quoteReserveRaw: string | null;
    readonly virtualTokenReserveRaw: string | null;
    readonly virtualQuoteReserveRaw: string | null;
    /**
     * The same with their sign (negative ones are `null` above). Absent
     * from older servers and from local replays of exports without the
     * signed columns.
     */
    readonly virtualTokenReserveSignedRaw?: string | null;
    readonly virtualQuoteReserveSignedRaw?: string | null;
    readonly signer: Address | null;
    readonly [field: string]: unknown;
  };
  readonly [field: string]: unknown;
}

/**
 * The transaction of a published operation: `(hour, id)` names it, as
 * {@link TxColumns}. `id` and `index` are `null` when unknown; `flags` are
 * the {@link TxFlag} names.
 */
export interface OperationTx {
  readonly id: number | null;
  readonly index: number | null;
  readonly flags: readonly (keyof typeof TxFlag)[];
}

/** Names of {@link TxFlag} bits, in bit order (the `tx.flags` of an operation). */
export function txFlagNames(flags: number): (keyof typeof TxFlag)[] {
  return (Object.keys(TxFlag) as (keyof typeof TxFlag)[]).filter(
    (k) => (flags & TxFlag[k]) !== 0,
  );
}

/**
 * Same transaction: trades `i` and `j` of batches read `withTx: true`
 * (possibly two batches of the same hour).
 */
export function sameTransaction(
  a: HourBatch,
  i: number,
  b: HourBatch,
  j: number,
): boolean {
  if (!a.tx || !b.tx)
    throw new RangeError("sameTransaction needs batches read withTx: true");
  const x = a.tx.id[i] ?? NO_TX_ID;
  return a.hour === b.hour && x !== NO_TX_ID && x === b.tx.id[j];
}

export type SubscriptionEvent =
  | {
      readonly kind: "trade";
      readonly operation: MarketOperation;
      /** Replays only: the chain position is unknown, provider order used. */
      readonly orderFallback?: true;
    }
  | {
      readonly kind: "poolEvent";
      readonly event: PoolEvent;
      readonly orderFallback?: true;
    }
  | {
      readonly kind: "volume";
      readonly operation: MarketOperation;
      /** With `windowMs` only: the window and its volume after this trade. */
      readonly windowMs?: number;
      readonly windowQuoteRaw?: string;
      readonly orderFallback?: true;
    }
  | { readonly kind: "interval"; readonly scheduledAt: number }
  | { readonly kind: "priceVariation"; readonly signal: Json }
  | { readonly kind: "priceStatus"; readonly status: Json }
  | {
      readonly kind: "gap";
      /**
       * `retention`, `replay_limit`, `missing_events`, `source_reset`,
       * `price_coverage`, `window_not_observed` (windowed `volume`: trades
       * whose window was not observed)…; replays: `history_gap`,
       * `not_sealed` (with `fromMs`, `toMs`).
       */
      readonly reason: string;
      readonly [field: string]: unknown;
    };

/** Arguments of a subscription handler. */
export interface Delivery {
  readonly kind: "events";
  readonly subscription: string;
  readonly events: readonly SubscriptionEvent[];
  /** Present only in a replay: the simulated clock and the replay. */
  readonly replay?: ReplayInfo;
}

/** `Delivery.replay`: what a replayed delivery adds. */
export interface ReplayInfo {
  readonly id: string;
  /** 1 for the first delivery of the replay. */
  readonly delivery: number;
  /** Simulated time: the time of the last event of this delivery. */
  readonly clockMs: number;
  readonly sinceMs: number;
  readonly untilMs: number;
  readonly simulated: true;
}

/** The time a handler should use: simulated in a replay, real in live. */
export function deliveryNow(delivery: Delivery): number {
  return delivery.replay?.clockMs ?? Date.now();
}

/** Body of `ctx.subscriptions.replay` and `POST programs/{p}/replay`. */
export interface ReplayRequest {
  /** The same spec as a live subscription (`recovery` is optional here). */
  readonly subscription: Omit<Subscription, "recovery"> & {
    readonly recovery?: Subscription["recovery"];
  };
  readonly sinceMs: number;
  /** In the past; window up to 24 h with tokens, 1 h for every token. */
  readonly untilMs: number;
  /**
   * Up to 100 tokens when the trigger names none; neither: every token.
   */
  readonly mints?: readonly Address[];
  /** `subscription` of the deliveries (default `"replay"`). */
  readonly name?: string;
  readonly speed?: "max";
  /**
   * Events per delivery, 1 to 1,000 (default: 32, as live). Larger batches
   * make a replay faster; the function then receives up to `batchSize`
   * events per call, which live never sends. The argument, output and op
   * limits of these deliveries are multiplied by ⌈batchSize / 32⌉ (CPU,
   * wall time and memory stay live's). Not for `interval` (one tick per
   * delivery).
   *
   * Use it for long replays or many tokens where speed matters, with a
   * function that handles each event quickly and independently: up to ~2×
   * faster (every token × 1 h, copy-trading function: 108 s → 53 s with
   * 1000). A heavy function keeps smaller batches (per-delivery CPU, wall and
   * memory do not grow). Decisions are the same whatever the batch size.
   */
  readonly batchSize?: number;
  /**
   * `ctx.storage` of a replay is its own space (empty at start, in the
   * account's `short` quota, deleted at the end). `keepStorage` copies, at
   * the end of a successful replay, the objects of its area `from` (default:
   * `to`), or only `keys` (up to 1000), to the account's area `to`, within
   * that area's quota (refused as a whole: see `ReplayRecord.keptStorage`).
   */
  readonly keepStorage?: {
    readonly to: "long" | "durable";
    readonly from?: "short" | "long" | "durable";
    readonly keys?: readonly string[];
  };
}

/**
 * One item of a replay's live feed (`GET replays/{id}/emits?after_seq=N`,
 * `client.replayEmits`): a `ctx.emit`, or the final record of an execution
 * (after its emits). Reading after `seq` N frees 1..N.
 */
export type ReplayFeedItem =
  | {
      readonly seq: number;
      readonly kind: "emitted";
      readonly executionId: string;
      readonly function: string;
      readonly attempt: number;
      readonly createdAt: number;
      readonly data: Json;
    }
  | {
      readonly seq: number;
      readonly kind: "execution";
      readonly execution: {
        readonly id: string;
        readonly status: JobStatus;
        readonly result?: Json;
        readonly error?: { readonly code: string; readonly message: string };
        readonly logs: readonly Json[];
        readonly [field: string]: unknown;
      };
    };

export interface ReplayRecord {
  readonly id: string;
  readonly program: string;
  readonly status:
    | "running"
    | "cancelling"
    | "succeeded"
    | "failed"
    | "cancelled";
  readonly sinceMs: number;
  readonly untilMs: number;
  readonly progress: {
    readonly simulatedMs: number;
    /** 0 to 1. */
    readonly fraction: number;
    readonly eventsRead: number;
    readonly eventsDelivered: number;
    readonly deliveries: number;
    readonly gaps: number;
    readonly orderFallbacks: number;
    readonly historyReadBytes: number;
  };
  readonly usage: {
    readonly cpuMs: number;
    readonly readBytes: number;
    readonly attempts: number;
  };
  readonly error: { readonly code: string; readonly message: string } | null;
  readonly lastExecution: string | null;
  /** What `keepStorage` copied at the end, or why nothing was. */
  readonly keptStorage?:
    | {
        readonly copied: true;
        readonly objects: number;
        readonly bytes: number;
      }
    | {
        readonly copied: false;
        readonly error: { readonly code: string; readonly message: string };
      };
  readonly [field: string]: unknown;
}

/** Arguments of an `onComplete` handler. */
export interface CompletionArgs {
  readonly kind: "completion";
  readonly executionId: string;
  readonly status: JobStatus;
}

export function isDelivery(args: unknown): args is Delivery {
  return isRecord(args) && args.kind === "events" && Array.isArray(args.events);
}
export function isCompletion(args: unknown): args is CompletionArgs {
  return (
    isRecord(args) &&
    args.kind === "completion" &&
    typeof args.executionId === "string"
  );
}

// ---------------------------------------------------------------- context --

export interface ExecutionInfo {
  readonly id: string;
  /** Shared by an execution, its continuations, children and retries. */
  readonly workflow: string;
  readonly program: string;
  /** SHA-256 of the bundle. */
  readonly version: string;
  /** 1 for the first attempt. */
  readonly attempt: number;
}

// ---------------------------------------------------------------- storage --
// A small object store per account, with TTL areas and a few helpers on top.

/** Options of `put` (every field optional). */
export interface StoragePutOptions {
  /** `type/subtype`; parameters are dropped. Default: `text/plain` for a string, else `application/octet-stream`. */
  readonly contentType?: string;
  /** Up to 16 entries; names `[a-z0-9-]{1,64}`, values printable ASCII (≤ 1024). Served as `x-meta-<name>` over HTTP. */
  readonly metadata?: Readonly<Record<string, string>>;
  /** Fail with `already_exists` instead of replacing an object. */
  readonly ifAbsent?: boolean;
  /**
   * Write only if the object still has this etag (`"*"`: any existing
   * object), else `precondition_failed`. Checked atomically with the write.
   */
  readonly ifMatch?: string;
}

/** The head of a stored object, with where it stands in time. */
export interface StorageObjectHead {
  readonly key: string;
  readonly size: number;
  readonly contentType: string;
  readonly metadata: Readonly<Record<string, string>>;
  /** ISO 8601 of the last write. */
  readonly lastModified: string;
  /** Last write (ms since epoch). Reads do not change it. */
  readonly writtenAt: number;
  /** `writtenAt` + the area's lifetime: the object is gone after it. `null` in `durable`. */
  readonly expiresAt: number | null;
  /** Changes at every write (HTTP `ETag`). */
  readonly etag: string;
}

/** What `get` answers. With a range, `body` is that range and `size` the whole object's. */
export interface StorageReadResult extends StorageObjectHead {
  readonly body: Uint8Array;
}

/** One object of a `list` answer, with its expiry. */
export interface StorageObjectSummary {
  readonly key: string;
  readonly size: number;
  readonly contentType: string;
  readonly lastModified: string;
  readonly expiresAt: number | null;
}

/**
 * What `list` answers: an array of summaries, plus `cursor` (pass it
 * as `after` for the next page, `null` at the end) and `truncated`.
 */
export type StorageListPage = StorageObjectSummary[] & {
  readonly cursor: string | null;
  readonly truncated: boolean;
};

/** Usage of one storage area of the account, with its limits. */
export interface StorageUsage {
  readonly area: "short" | "long" | "durable";
  readonly initialized: boolean;
  /** committed + reserved + uncertain + deleting: what the quota counts. */
  readonly usedBytes: number;
  readonly reservedBytes: number;
  /** Uploads in progress. */
  readonly uncertainBytes: number;
  readonly committedBytes: number;
  readonly deletingBytes: number;
  readonly objects: number;
  readonly reservations: readonly {
    readonly key: string;
    readonly size: number;
    readonly state: "reserved" | "writing" | "deleting";
    readonly updatedAt: string;
  }[];
  readonly quotaBytes: number;
  /** Lifetime of an object after its last write; `null` in `durable` (never expires). */
  readonly ttlMs: number | null;
  readonly maxObjectBytes: number;
}

/** Bytes to store: a string is stored as UTF-8. */
export type StorageBody = Uint8Array | ArrayBuffer | ArrayBufferView | string;

/** Writes one object piece by piece; nothing is visible before `close()`. */
export interface StorageWriter {
  write(chunk: StorageBody): Promise<void>;
  /** Makes the object visible (replacing any previous one). */
  close(): Promise<StorageObjectHead>;
  /** Drops what was written (also done when the execution ends). */
  abort(): Promise<void>;
}

/**
 * One storage area of the account, shared by all its programs and readable
 * over HTTP (`/v1/functions/storage/{area}/{key}`). Keys are 1 to 512 bytes
 * of UTF-8 without control characters (`/` is an ordinary character: use it
 * for prefixes). Each object expires a fixed time after its last write;
 * reads do not extend it. Writes are immediate and not undone if the
 * execution fails afterwards.
 */
export interface StorageArea {
  /** Writes an object. Answers the new head. */
  put(
    key: string,
    body: StorageBody,
    options?: StoragePutOptions,
  ): Promise<StorageObjectHead>;
  /** Reads an object; `range` reads part of a large object. `null` when absent or expired. */
  get(
    key: string,
    range?: { offset?: number; length?: number },
  ): Promise<StorageReadResult | null>;
  head(key: string): Promise<StorageObjectHead | null>;
  /** Idempotent. With `ifMatch`, only if the object still has that etag (`precondition_failed`). */
  delete(key: string, options?: { ifMatch?: string }): Promise<void>;
  /**
   * Lists keys starting with `prefix`, in byte order, at most
   * `maxObjects` (1000). For the next page, pass the last key as `after`.
   */
  list(
    prefix?: string,
    options?: { maxObjects?: number; after?: string },
  ): Promise<StorageListPage>;
  usage(): Promise<StorageUsage>;
  /** Helpers. */
  getText(key: string): Promise<string | null>;
  getJSON(key: string): Promise<Json>;
  /** Stored as `application/json`. */
  putJSON(
    key: string,
    value: JsonInput,
    options?: Omit<StoragePutOptions, "contentType">,
  ): Promise<StorageObjectHead>;
  writer(key: string, options?: StoragePutOptions): Promise<StorageWriter>;
}

// ---------------------------------------------------------------- compute --
// `ctx.compute(plan)`: an aggregate over the trades of every token (or of
// some tokens) in a window, described as data and run natively next to the
// history, which reads each hour once for all tokens. Same trades, amounts,
// quote rules and rejected operations as the same computation written over
// `ctx.data.tokenTrades` (see the docs: "ctx.compute").

/** Milliseconds, or text such as `"500ms"`, `"30s"`, `"15m"`, `"6h"`, `"30d"`. */
export type ComputeDuration =
  | number
  | `${number}${"ms" | "s" | "m" | "h" | "d"}`;

/** `[since, until)` in ms; `until` defaults to the call's time. */
export type ComputeWindow =
  | { readonly since: number; readonly until?: number }
  | { readonly last: ComputeDuration; readonly until?: number };

/** Fields of a trade a filter or a measure reads. */
export type ComputeField =
  | "side"
  | "protocol"
  | "token"
  | "trader"
  | "quoteMint"
  | "timeMs"
  | "ageMs"
  | "quoteRaw"
  | "tokenRaw"
  | "quoteAmount"
  | "tokenAmount"
  | "execPrice"
  | "isCreator"
  | "marketFlags"
  | "orderFlags"
  /** {@link SignalFlag} bits, as `HourBatch.signalFlags`. */
  | "signalFlags";

/** Fields measured by `sum`, `min`, `max`, `avg`, `first`, `last`, `anchor`, `asOf`. */
export type ComputeNumericField =
  | "timeMs"
  | "ageMs"
  | "quoteRaw"
  | "tokenRaw"
  | "quoteAmount"
  | "tokenAmount"
  | "execPrice";

type ComputeValue = string | number | boolean;

/** A comparison of one field: a value (equality), or operators (all must hold). */
export type ComputeCondition =
  | ComputeValue
  | {
      readonly eq?: ComputeValue;
      readonly ne?: ComputeValue;
      readonly gt?: number | string;
      readonly gte?: number | string;
      readonly lt?: number | string;
      readonly lte?: number | string;
      readonly in?: readonly ComputeValue[];
      readonly notIn?: readonly ComputeValue[];
      /** Flag fields (`marketFlags`, `orderFlags`, `signalFlags`): bits of the mask set. */
      readonly hasAll?: number;
      readonly hasAny?: number;
      readonly hasNone?: number;
    };

/**
 * A filter: every field listed must pass (`and`), with `and`, `or`, `not`
 * to combine. In `where`, the fields of a trade (and `"<stage>.<measure>"`);
 * in `having`, the measures and keys of a group. A comparison with an
 * unknown value (no trader, a creation not seen, a missing stage value) is
 * false, `ne` and `notIn` included.
 */
export interface ComputeFilter {
  readonly and?: readonly ComputeFilter[];
  readonly or?: readonly ComputeFilter[];
  readonly not?: ComputeFilter;
  readonly [field: string]:
    | ComputeCondition
    | ComputeFilter
    | readonly ComputeFilter[]
    | undefined;
}

export type ComputeKey =
  | "token"
  | "trader"
  | "quoteMint"
  | "side"
  | "protocol"
  /** `floor(timeMs / width) * width`. */
  | { readonly time: ComputeDuration }
  /** `floor(ageMs / width) * width` (tokens whose creation is known). */
  | { readonly age: ComputeDuration };

type MeasureOptions = {
  /** Only the trades that pass it. */
  readonly where?: ComputeFilter;
  /** Plans with `anchors`: the token's trades in `[anchor + from, anchor + to)` ms. */
  readonly window?: readonly [number, number];
};

export type ComputeMeasure =
  | ({ readonly count: true } & MeasureOptions)
  | ({
      readonly countDistinct: "token" | "trader" | "quoteMint";
    } & MeasureOptions)
  | ({ readonly sum: ComputeNumericField } & MeasureOptions)
  | ({ readonly min: ComputeNumericField } & MeasureOptions)
  | ({ readonly max: ComputeNumericField } & MeasureOptions)
  | ({ readonly avg: ComputeNumericField } & MeasureOptions)
  /** In the token's trade sequence (see the docs). */
  | ({ readonly first: ComputeNumericField } & MeasureOptions)
  | ({ readonly last: ComputeNumericField } & MeasureOptions)
  /** `Number(a) / Number(b)` of two other measures. */
  | { readonly ratio: readonly [string, string] }
  /** Plans with `anchors`: a field of the anchor trade. */
  | { readonly anchor: ComputeNumericField }
  /**
   * Plans with `anchors`: `field` of the token's trade as of `anchor +
   * offsetMs` (the last at or before it; with `direction: "after"`, the
   * first at or after it), within `withinMs` (default and at most 1 h). An
   * array of offsets gives one column each, `"<name>@<offset>"`.
   */
  | ({
      readonly asOf: ComputeNumericField;
      readonly offsetMs: number | readonly number[];
      readonly direction?: "before" | "after";
      readonly withinMs?: number;
    } & Omit<MeasureOptions, "window">);

export interface ComputePlan {
  readonly range: ComputeWindow;
  /** Only these mints (1 to 10 000). */
  readonly tokens?: readonly Address[];
  /** Only the tokens created in this window (creations seen in its hours). */
  readonly created?: ComputeWindow;
  /** `"SOL"` (default), a quote mint, `"auto"` (per token, as `tokenTotals`) or `"any"`. */
  readonly quote?: "SOL" | "auto" | "any" | Address;
  readonly where?: ComputeFilter;
  readonly groupBy?: readonly ComputeKey[];
  /** 1 to 16 named measures; results list them in name order. */
  readonly measures: Readonly<Record<string, ComputeMeasure>>;
  readonly having?: ComputeFilter;
  /** The `n` groups with the largest `by`, per partition of the `per` keys. */
  readonly top?: {
    readonly by: string;
    readonly n: number;
    readonly per?: readonly string[];
  };
  readonly orderBy?: readonly (
    | string
    | { readonly by: string; readonly desc?: boolean }
  )[];
  readonly limit?: number;
  /** Accept a window not fully covered, or rejected operations. */
  readonly allowPartial?: boolean;
  /** Stages: measures per token, read in `where` as `"<stage>.<measure>"`. */
  readonly with?: Readonly<
    Record<
      string,
      {
        readonly where?: ComputeFilter;
        readonly measures: Readonly<Record<string, ComputeMeasure>>;
        readonly having?: ComputeFilter;
      }
    >
  >;
  /**
   * One row per anchor: the first trade, in its token's sequence, of each
   * group of `by` (with `token`) that passes `where`. Measures then read it
   * (`anchor`) and its token's trades around it (`asOf`, `window`).
   */
  readonly anchors?: {
    readonly by: readonly ComputeKey[];
    readonly where?: ComputeFilter;
    readonly pick?: "first";
  };
}

/** A column of a result: addresses and names, numbers, or exact integers. */
export type ComputeColumn =
  | readonly (string | null)[]
  | Float64Array
  | readonly (bigint | null)[];

export interface ComputeStats {
  readonly hours: number;
  readonly derivedHours: number;
  readonly sealedHours: number;
  readonly openHours: number;
  readonly passes: number;
  readonly trades: number;
  readonly groups: number;
  /** Server time of the call, every thread (the history reading; not your CPU). */
  readonly cpuMs: number;
  readonly wallMs: number;
}

interface ComputeSummary {
  readonly length: number;
  /** Key columns, in `groupBy` order. */
  readonly keys: readonly string[];
  /** Measure columns, in name order. */
  readonly measures: readonly string[];
  readonly coverage: Json;
  /** Covered, and no rejected operation counted. */
  readonly complete: boolean;
  /** Operations of the tokens read that normalization rejects, in the range. */
  readonly skipped: number;
  readonly stats: ComputeStats;
}

export interface ComputeResult extends ComputeSummary {
  /** One column per key and measure, `length` values each. */
  readonly columns: Readonly<Record<string, ComputeColumn>>;
}

/** A result written to storage (`output`): JSON lines, one object per row. */
export interface ComputeOutput extends ComputeSummary {
  readonly output: {
    readonly area: "short" | "long" | "durable";
    readonly key: string;
    readonly rows: number;
    readonly bytes: number;
    readonly etag: string;
  };
}

/** The rows of a result as objects (keys and measures by name). */
export function computeRows(
  r: ComputeResult | SnapshotResult,
): Record<string, string | number | bigint | null>[] {
  const names = [...r.keys, ...r.measures];
  const out: Record<string, string | number | bigint | null>[] = [];
  for (let i = 0; i < r.length; i++) {
    const row: Record<string, string | number | bigint | null> = {};
    for (const n of names)
      row[n] =
        (
          (r.columns as Record<string, unknown>)[n] as ArrayLike<
            string | number | bigint | null
          >
        )[i] ?? null;
    out.push(row);
  }
  return out;
}

/** Options of {@link candles}. */
export interface CandleOptions {
  /** Candle width: `"1s"`, `"1m"`, `"5m"`… (UTC buckets of `timeMs`). */
  readonly interval: ComputeDuration;
  /** `[since, until)` in ms; `until` defaults to the call's time. 31 days at most. */
  readonly since: number;
  readonly until?: number;
  /** Quote of the prices and volumes: `"SOL"` (default) or a quote mint. */
  readonly quote?: "SOL" | Address;
  /**
   * Only the trades that pass it, e.g. without manipulation:
   * `{ signalFlags: { hasNone: SignalFlag.reserveJump | SignalFlag.wash } }`.
   */
  readonly where?: ComputeFilter;
}

/** One candle of {@link candles}: prices are execution prices (quote per token). */
export interface Candle {
  /** Start of the bucket, ms. */
  readonly timeMs: number;
  readonly open: number;
  readonly high: number;
  readonly low: number;
  readonly close: number;
  /** Quote volume (decimals applied). */
  readonly volume: number;
  readonly trades: number;
}

/**
 * The `ctx.compute` plan of {@link candles}: one row per bucket with trades
 * (empty buckets have no row), in time order. Open and close follow the
 * token's trade sequence.
 */
export function candlesPlan(mint: Address, o: CandleOptions): ComputePlan {
  return {
    range:
      o.until === undefined
        ? { since: o.since }
        : { since: o.since, until: o.until },
    tokens: [mint],
    quote: o.quote ?? "SOL",
    ...(o.where ? { where: o.where } : {}),
    groupBy: [{ time: o.interval }],
    allowPartial: true,
    measures: {
      open: { first: "execPrice" },
      high: { max: "execPrice" },
      low: { min: "execPrice" },
      close: { last: "execPrice" },
      volume: { sum: "quoteAmount" },
      trades: { count: true },
    },
    orderBy: ["time"],
  };
}

/**
 * Candles of one token (`1s`, `1m`…) computed by the service from its trades
 * (no stored candles): one `ctx.compute` call. 100 000 candles per call at
 * most (`compute_result_limit`: split the window).
 */
export async function candles(
  ctx: Pick<Context, "compute">,
  mint: Address,
  o: CandleOptions,
): Promise<Candle[]> {
  const r = await ctx.compute(candlesPlan(mint, o));
  const col = (n: string) => r.columns[n] as Float64Array;
  const [time, open, high, low, close, volume, trades] = [
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trades",
  ].map(col) as [
    Float64Array,
    Float64Array,
    Float64Array,
    Float64Array,
    Float64Array,
    Float64Array,
    Float64Array,
  ];
  const out: Candle[] = [];
  for (let i = 0; i < r.length; i++)
    out.push({
      timeMs: time[i]!,
      open: open[i]!,
      high: high[i]!,
      low: low[i]!,
      close: close[i]!,
      volume: volume[i]!,
      trades: trades[i]!,
    });
  return out;
}

/**
 * Ages of token snapshots, in ms: 1, 2, 5, 10, 30 min, 1 h, 1 h 30, 2 h,
 * then every 30 min (`snapshotAge(k)`).
 */
export const SNAPSHOT_FIXED_AGES_MS: readonly number[] = [
  60_000, 120_000, 300_000, 600_000, 1_800_000, 3_600_000, 5_400_000, 7_200_000,
];
/** Age `k` of the snapshot ages (0 = 1 min, 7 = 2 h, 8 = 2 h 30...). */
export function snapshotAge(k: number): number {
  return k < 8 ? SNAPSHOT_FIXED_AGES_MS[k]! : (120 + 30 * (k - 7)) * 60_000;
}

/**
 * `ctx.data.tokenSnapshots`: which tokens (exactly one of `created`,
 * `mints`), at which ages (ms, each a snapshot age; all by default), and
 * their latest state (`latest`). `carry`: an asked age a token did not
 * live to (its last trade is before it) gets its last state, `kind:
 * "final"`.
 */
export interface TokenSnapshotQuery {
  /** Tokens created in `[sinceMs, untilMs)`, 31 days at most. */
  readonly created?: { readonly sinceMs: number; readonly untilMs: number };
  /** These tokens (1 000 at most). */
  readonly mints?: readonly Address[];
  readonly ages?: readonly number[];
  readonly latest?: boolean;
  readonly carry?: boolean;
}

/**
 * `ctx.data.creatorHistory`: the window of creations, 31 days at most (by
 * default the 31 days before `untilMs`, now by default).
 */
export interface CreatorHistoryOptions {
  readonly sinceMs?: number;
  readonly untilMs?: number;
  /** Ages to add to each token's latest state (none by default). */
  readonly ages?: readonly number[];
  readonly carry?: boolean;
}

/**
 * Token snapshots: one row per token and age (`kind: "age"` or `"final"`),
 * and its latest state (`kind: "latest"`, `ageMs` NaN). Exact integers
 * (`...Raw`) as `bigint`; times in ms (`NaN`: none); amounts with the
 * decimals of `quoteMint` / the token. `coverage.snapshotsUntilMs`: the end
 * of the hours built (later ages come once their hours are).
 */
export interface SnapshotResult extends ComputeSummary {
  readonly columns: {
    readonly token: readonly string[];
    readonly ageMs: Float64Array;
    readonly kind: readonly ("age" | "final" | "latest")[];
    readonly createdMs: Float64Array;
    readonly creator: readonly (string | null)[];
    readonly quoteMint: readonly (string | null)[];
    readonly quoteDecimals: Float64Array;
    readonly tokenDecimals: Float64Array;
    readonly asOfMs: Float64Array;
    readonly lastTradeMs: Float64Array;
    readonly buys: Float64Array;
    readonly sells: Float64Array;
    readonly buyers: Float64Array;
    readonly sellers: Float64Array;
    readonly holders: Float64Array;
    readonly buyQuoteRaw: readonly (bigint | null)[];
    readonly sellQuoteRaw: readonly (bigint | null)[];
    readonly buyVolume: Float64Array;
    readonly sellVolume: Float64Array;
    readonly lastPrice: Float64Array;
    readonly athPrice: Float64Array;
    readonly athMs: Float64Array;
    readonly top1Raw: readonly (bigint | null)[];
    readonly top10Raw: readonly (bigint | null)[];
    readonly top1Share: Float64Array;
    readonly top10Share: Float64Array;
    readonly creatorBoughtRaw: readonly (bigint | null)[];
    readonly creatorSoldRaw: readonly (bigint | null)[];
    readonly creatorSoldShare: Float64Array;
    readonly creatorFirstSellMs: Float64Array;
    readonly migratedMs: Float64Array;
    readonly curveEndMs: Float64Array;
    readonly otherQuoteTrades: Float64Array;
    readonly skipped: Float64Array;
    readonly flags: Float64Array;
  };
}

export interface Context {
  readonly execution: ExecutionInfo;
  readonly data: {
    /**
     * Trades of a wallet, one hour per batch, oldest first. Each `next()` reads
     * one hour: break out of the loop to stop reading.
     */
    walletTrades(wallet: Address, query: TradeQuery): AsyncIterable<HourBatch>;
    /** Trades of a token, one hour per batch, oldest first. */
    tokenTrades(mint: Address, query: TradeQuery): AsyncIterable<HourBatch>;
    /**
     * Trades of many tokens, read hour by hour: each hour's batch of each
     * token, in increasing hour then in the order of the tokens. A token's
     * batches are exactly those of its own `tokenTrades` read (same columns,
     * same read bytes); with pre-decoded `columns` only, each hour's file
     * is read once for all the tokens: much faster on a cold cache than a
     * `tokenTrades` loop per token.
     */
    tokenTradesMany(query: TokenTradesManyQuery): AsyncIterable<TokenHourBatch>;
    /**
     * Volume of a token since its creation (`cumulativeRaw`, `buyRaw`,
     * `sellRaw`, `buys`, `sells`, `sinceCreation.complete`, `coverage`), its
     * `creation` and `metadata`, as JSON. Amounts are in `quoteMint` at
     * `quoteDecimals`; without `quote`: SOL; `quote: "auto"`: SOL unless the
     * token trades in other quotes only (then its most traded one; `quotes`
     * lists them all).
     */
    tokenTotals(
      mint: Address,
      options?: { quote?: Address | "auto" },
    ): Promise<Json>;
    /**
     * Latest known metadata and the creation, at most two blocks read (no
     * volumes).
     */
    tokenInfo(mint: Address): Promise<TokenInfo>;
    /**
     * Tokens ranked by volume over a window, page by page (`items` of
     * `{mint, volume, buyVolume, sellVolume, buys, sells, volumeRaw}`).
     */
    volumeSearch(params: VolumeSearchParams): AsyncIterable<Json>;
    /**
     * Pre-computed states of tokens at fixed ages since their creation
     * (`SnapshotResult`; `computeRows` gives objects).
     */
    tokenSnapshots(query: TokenSnapshotQuery): Promise<SnapshotResult>;
    /**
     * The tokens a wallet created (signer of the creation): one row each,
     * its latest state (migration, peak, creator's first sell...), plus
     * `ages` if asked.
     */
    creatorHistory(
      wallet: Address,
      options?: CreatorHistoryOptions,
    ): Promise<SnapshotResult>;
  };
  /** Private JSON state of the program, kept between executions. */
  readonly state: {
    /** `null` when the key is absent. */
    get(key: string): Promise<Json>;
    set(key: string, value: JsonInput): Promise<void>;
    delete(key: string): Promise<void>;
  };
  readonly jobs: {
    /** Starts a function of this program in parallel; returns its id. */
    start(job: StartJob): Promise<string>;
    /**
     * Waits until every listed job is final, or until `timeoutMs`. Results are
     * in the order of `ids`; on timeout, some are still `queued`/`running`.
     * Waiting costs no CPU but counts in the 60 s wall time.
     */
    wait(
      ids: string | readonly string[],
      options?: { timeoutMs?: number },
    ): Promise<JobResult[]>;
    /** Current status of a job of this account, without waiting. */
    result(id: string): Promise<JobResult>;
    /**
     * Ends this execution and schedules the same function again with `args`
     * (same version, same workflow budget). Use as `return ctx.jobs.continue(…)`.
     */
    continue(args: JsonInput): Promise<string>;
  };
  /**
   * Files of the account, kept between executions: `short` (1 GiB, 24 h
   * after the last write), `long` (500 MiB, 7 days after the last write) and
   * `durable` (50 MiB, never expires).
   */
  /**
   * Runs a plan (or up to 8 plans over one read) natively over the
   * history: answers columns, or with `output` writes the rows to storage
   * as JSON lines and answers a summary. Errors: `invalid_plan`,
   * `invalid_window`, `partial_coverage`, `compute_result_limit`,
   * `compute_memory_limit`, `compute_limit`, `compute_overflow`, and those of
   * history reads.
   */
  compute(plan: ComputePlan): Promise<ComputeResult>;
  compute(plans: readonly ComputePlan[]): Promise<ComputeResult[]>;
  compute(
    plan: ComputePlan,
    options: {
      readonly output: {
        readonly area: "short" | "long" | "durable";
        readonly key: string;
      };
    },
  ): Promise<ComputeOutput>;
  readonly storage: {
    readonly short: StorageArea;
    readonly long: StorageArea;
    /** 50 MiB, never expires: open positions, order journals. */
    readonly durable: StorageArea;
  };
  readonly subscriptions: {
    set(name: string, subscription: Subscription): Promise<void>;
    remove(name: string): Promise<void>;
    /**
     * Replays history to a function of this program, in the live delivery
     * format. Refused inside a replay.
     */
    replay(request: ReplayRequest): Promise<ReplayRecord>;
  };
  /** Calls another function of this program now, in this execution and budget. */
  invoke(name: string, args: JsonInput): Promise<Json>;
  /** Adds a diagnostic to the execution record (counts in the output limit). */
  log(value: JsonInput): Promise<void>;
  /** Publishes a provisional event on the account stream (counts in the output limit). */
  emit(value: JsonInput): Promise<void>;
  readonly webhook: {
    /**
     * Sends `payload` to the account's webhook URL now (not when the
     * execution ends). JSON, at most 16 KiB, counted in the output limit; at
     * most 32 calls per execution. Rejects with `webhook_not_configured`,
     * `webhook_limit` or `webhook_payload_too_large`, and with
     * `webhook_queue_full` when 1000 messages wait, unless
     * `{ onFull: "drop" }`: the message is then dropped (counted in
     * `dropped` of the delivery log) and the call answers `dropped: true`.
     * A retried execution sends again: the message carries `executionId`,
     * `attempt` and `index` to tell.
     */
    send(
      payload: JsonInput,
      options?: { onFull?: "fail" | "drop" },
    ): Promise<
      | { id: string; seq: number; dropped: false }
      | { id: null; seq: null; dropped: true }
    >;
  };
}

// ---------------------------------------------------------------- program --

type HandlerReturn = JsonInput | void | Promise<JsonInput | void>;
/**
 * A function of the program. `args` can be annotated with a narrower type;
 * validate it anyway: callers send any JSON.
 */
export type Handler = {
  bivarianceHack(ctx: Context, args: Json): HandlerReturn;
}["bivarianceHack"];

export interface Program {
  readonly functions: Readonly<Record<string, Handler>>;
  /** Bump it with a `migration` when the shape of the state changes. */
  readonly stateVersion?: number;
  /** Name of a function receiving `{ from, to, state }` and returning the new state. */
  readonly migration?: string;
  /** Declared at deploy; `ctx.subscriptions` can change them later. */
  readonly subscriptions?: Readonly<Record<string, Subscription>>;
}

/** Marker read by the sandbox at deploy: programs without it are refused. */
export const SDK_MARKER = "__zyrkSdk";
export const SDK_VERSION = "0.2";

export function defineProgram<const T extends Program>(program: T): T {
  Object.defineProperty(program, SDK_MARKER, {
    value: SDK_VERSION,
    enumerable: false,
  });
  return program;
}

// ---------------------------------------------------------------- helpers --
// Neutral reading aids. None of them filters, scores or decides anything.

/** Id of trade `i`: `"{hour}:{line}:{op}"`, unique and stable. */
export function tradeId(batch: HourBatch, i: number): string {
  return `${batch.hour}:${batch.line[i]}:${batch.op[i]}`;
}

export interface TradeKey {
  readonly hour: number;
  readonly line: number;
  readonly op: number;
}

/** Parses `"{hour}:{line}:{op}"`; throws a `RangeError` on anything else. */
export function parseTradeId(id: string): TradeKey {
  const match = /^(\d+):(\d+):(\d+)$/.exec(id);
  if (!match) throw new RangeError(`Invalid trade id: ${id}`);
  return {
    hour: Number(match[1]),
    line: Number(match[2]),
    op: Number(match[3]),
  };
}

/** Provider order of two trade ids, for `Array#sort`. */
export function compareTradeIds(a: string, b: string): number {
  const x = parseTradeId(a),
    y = parseTradeId(b);
  return x.hour - y.hour || x.line - y.line || x.op - y.op;
}

/**
 * Id of a live-feed operation, in the {@link tradeId} format (`operation.id`
 * as delivered to subscriptions, else `order.ord`); `null` without order.
 */
export function operationTradeId(operation: MarketOperation): string | null {
  const id = (operation as { readonly id?: unknown }).id;
  if (typeof id === "string" && /^\d+:\d+:\d+$/.test(id)) return id;
  return operation.order?.ord ?? null;
}

/**
 * `priceVariation` factor for a percent change: `priceFactor(20)` is 1.2
 * (rise of 20 %), `priceFactor(-10)` is 1.1111 (fall of 10 %: 1 / 0.9,
 * rounded down to four decimals so that an exact 10 % fall fires). Throws a
 * `RangeError` outside 1.01 to 11 (+1 % to +1 000 %, −1 % to −90.9 %).
 */
export function priceFactor(percent: number): number {
  const ratio = percent >= 0 ? 1 + percent / 100 : 1 / (1 + percent / 100);
  const factor = Math.floor(ratio * 10_000 + 1e-9) / 10_000;
  if (!(factor >= 1.01 && factor <= 11)) {
    throw new RangeError(`priceFactor: ${percent} % is outside 1.01..11`);
  }
  return factor;
}

/** Entry `index` of the batch dictionary; `null` for {@link NO_ADDRESS}. */
export function addressAt(batch: HourBatch, index: number): Address | null {
  return index < 0 ? null : (batch.addresses[index] ?? null);
}

/**
 * Index of `address` in the batch dictionary, or {@link NO_ADDRESS}. Compare
 * columns to it to test many rows without building strings.
 */
export function addressIndex(batch: HourBatch, address: Address): number {
  return batch.addresses.indexOf(address);
}

export function mintOf(batch: HourBatch, i: number): Address {
  return addressAt(batch, batch.mint[i] ?? NO_ADDRESS) ?? "";
}
export function traderOf(batch: HourBatch, i: number): Address | null {
  return addressAt(batch, batch.trader[i] ?? NO_ADDRESS);
}
export function poolOf(batch: HourBatch, i: number): Address | null {
  return addressAt(batch, batch.pool[i] ?? NO_ADDRESS);
}
export function quoteMintOf(batch: HourBatch, i: number): Address {
  return addressAt(batch, batch.quoteMint[i] ?? NO_ADDRESS) ?? "";
}
export function sideOf(batch: HourBatch, i: number): "buy" | "sell" {
  if (batch.side[i] === Side.event)
    throw new RangeError(`Row ${i} is a pool event (withEvents), not a trade`);
  return batch.side[i] === Side.sell ? "sell" : "buy";
}
export function protocolOf(batch: HourBatch, i: number): ProtocolName {
  switch (batch.protocol[i]) {
    case Protocol.pumpswap:
      return "pumpswap";
    case Protocol.meteoraDbc:
      return "meteora-dbc";
    case Protocol.meteoraDammV2:
      return "meteora-damm-v2";
    default:
      return "pumpfun";
  }
}

/**
 * On-chain order of trades `i` and `j` of batches with `withOrder: true`
 * (possibly two batches), for `Array#sort`: slot, transaction, event; a
 * trade of unknown order after the known ones of its slot. Batches of
 * consecutive hours can overlap by a few slots (the provider files a trade
 * by its reception): sort across batches with this when that matters.
 */
export function compareChainOrder(
  a: HourBatch,
  i: number,
  b: HourBatch,
  j: number,
): number {
  const x = a.order,
    y = b.order;
  if (!x || !y)
    throw new RangeError(
      "compareChainOrder needs batches read withOrder: true",
    );
  return (
    (a.slot[i] ?? 0) - (b.slot[j] ?? 0) ||
    (x.txIndex[i] ?? NO_TX_INDEX) - (y.txIndex[j] ?? NO_TX_INDEX) ||
    (x.eventIndex[i] ?? NO_EVENT_INDEX) - (y.eventIndex[j] ?? NO_EVENT_INDEX) ||
    a.hour - b.hour ||
    (a.line[i] ?? 0) - (b.line[j] ?? 0) ||
    (a.op[i] ?? 0) - (b.op[j] ?? 0)
  );
}

/** First millisecond of an hour number. */
export function hourStartMs(hour: number): number {
  return hour * HOUR_MS;
}

/** One trade as an object. Convenient, but slower than reading the columns. */
export interface Trade {
  readonly id: string;
  readonly hour: number;
  readonly line: number;
  readonly op: number;
  readonly slot: number;
  readonly timeMs: number;
  readonly receivedMs: number | null;
  readonly side: "buy" | "sell";
  readonly protocol: ProtocolName;
  readonly mint: Address;
  readonly pool: Address | null;
  readonly trader: Address | null;
  readonly quoteMint: Address;
  readonly tokenRaw: bigint;
  readonly tokenDecimals: number;
  readonly quoteRaw: bigint;
  readonly quoteDecimals: number;
  readonly tokenAmount: number;
  readonly quoteAmount: number;
  readonly price: number | null;
  readonly priceSol: number | null;
  readonly priceUsd: number | null;
  readonly quotePriceUsd: number | null;
  readonly usdValue: number | null;
  readonly signature: string | null;
}

const orNull = (value: number | undefined): number | null =>
  value === undefined || Number.isNaN(value) ? null : value;

/** Row `i` of a batch as a {@link Trade} (`NaN` becomes `null`). */
export function tradeAt(batch: HourBatch, i: number): Trade {
  if (!Number.isInteger(i) || i < 0 || i >= batch.length)
    throw new RangeError(`Row ${i} out of range (length ${batch.length})`);
  return {
    id: tradeId(batch, i),
    hour: batch.hour,
    line: batch.line[i]!,
    op: batch.op[i]!,
    slot: batch.slot[i]!,
    timeMs: batch.timeMs[i]!,
    receivedMs: orNull(batch.receivedMs[i]),
    side: sideOf(batch, i),
    protocol: protocolOf(batch, i),
    mint: mintOf(batch, i),
    pool: poolOf(batch, i),
    trader: traderOf(batch, i),
    quoteMint: quoteMintOf(batch, i),
    tokenRaw: batch.tokenRaw[i]!,
    tokenDecimals: batch.tokenDecimals[i]!,
    quoteRaw: batch.quoteRaw[i]!,
    quoteDecimals: batch.quoteDecimals[i]!,
    tokenAmount: batch.tokenAmount[i]!,
    quoteAmount: batch.quoteAmount[i]!,
    price: orNull(batch.price[i]),
    priceSol: orNull(batch.priceSol[i]),
    priceUsd: orNull(batch.priceUsd[i]),
    quotePriceUsd: orNull(batch.quotePriceUsd[i]),
    usdValue: orNull(batch.usdValue[i]),
    signature: batch.signatures?.[i] ?? null,
  };
}

// ----------------------------------------------------------------- errors --

/**
 * Stable codes of errors thrown inside a program by `ctx` calls. Test
 * `error.code`; `message` is for humans and may change.
 */
export type SdkErrorCode =
  // History reads.
  | "invalid_window"
  | "partial_coverage"
  | "history_preparing"
  | "storage_busy"
  | "history_unavailable"
  // History read limits of the execution (bytes, then read time).
  | "read_limit"
  | "read_time_limit"
  // Arguments and program.
  | "invalid_argument"
  | "unknown_function"
  | "execution_not_found"
  // Limits of one call (catchable).
  | "state_value_too_large"
  | "state_limit"
  | "children_limit"
  | "subscription_limit"
  | "price_subscription_limit"
  | "output_limit"
  // User storage (ctx.storage).
  | StorageErrorCode
  // Anything newer: always compare to a string.
  | (string & {});

/** Error codes of user storage (`ctx.storage` and the HTTP storage routes). */
export type StorageErrorCode =
  | "quota_exceeded"
  | "too_large"
  | "not_found"
  | "invalid_request"
  | "forbidden"
  | "unavailable"
  | "blocked_type"
  | "already_exists"
  | "value_changed"
  | "io_limit"
  | "upload_limit"
  | "precondition_failed";

/** HTTP status of each storage code. */
export const STORAGE_STATUS_BY_CODE: Readonly<
  Record<StorageErrorCode, number>
> = {
  blocked_type: 415,
  forbidden: 403,
  invalid_request: 400,
  not_found: 404,
  quota_exceeded: 413,
  too_large: 413,
  unavailable: 503,
  already_exists: 409,
  value_changed: 409,
  io_limit: 429,
  upload_limit: 429,
  precondition_failed: 412,
};

/** Error thrown by a `ctx` call. `retryAfterMs` comes with `storage_busy`/`history_preparing`. */
export interface SdkError extends Error {
  readonly code: SdkErrorCode;
  readonly retryAfterMs?: number;
}

/** `true` when `error` was thrown by a `ctx` call (optionally with this `code`). */
export function isSdkError(
  error: unknown,
  code?: SdkErrorCode,
): error is SdkError {
  if (!(error instanceof Error)) return false;
  const actual: unknown = (error as Error & { code?: unknown }).code;
  return typeof actual === "string" && (code === undefined || actual === code);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
