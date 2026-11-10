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
}

/** Options of `ctx.data.walletTrades` and `ctx.data.tokenTrades`. */
export interface TradeQuery extends Window {
  /** Only buys or only sells. Default: both. */
  readonly side?: "buy" | "sell";
}

/** `HourBatch.side` values. */
export const Side = { buy: 0, sell: 1 } as const;
/** `HourBatch.protocol` values. */
export const Protocol = { pumpfun: 0, pumpswap: 1 } as const;
/** Value of an address column (`pool`, `trader`) when the address is absent. */
export const NO_ADDRESS = -1;
export const HOUR_MS = 3_600_000;
/** Wrapped SOL, the usual quote mint. */
export const SOL_MINT: Address = "So11111111111111111111111111111111111111112";

/**
 * The trades of one hour of a window, as columns: entry `i` of every array
 * describes trade `i`. Rows are in provider order `(hour, line, op)`.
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
  /** `0` pumpfun (bonding curve), `1` pumpswap (AMM) (see {@link Protocol}). */
  readonly protocol: Uint8Array;
  readonly mint: Uint32Array;
  /** `-1` when absent. */
  readonly pool: Int32Array;
  /** `-1` when absent. */
  readonly trader: Int32Array;
  readonly quoteMint: Uint32Array;

  // Amounts: raw integers (exact) and with decimals applied (convenient).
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
}

/**
 * Parameters of `/v1/volume/search`, with the same names and units
 * (`since`/`until` in **seconds**, multiples of 60). Paging is handled by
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
      /** Cumulative quote volume since creation, raw units, decimal string. */
      readonly thresholdRaw: string;
      readonly mint?: Address;
      readonly quote?: Address;
    }
  | {
      readonly kind: "priceVariation";
      readonly mint?: Address;
      readonly mode: "rise" | "fall" | "both";
      /** 2 to 11. */
      readonly factor: number;
      /** 15 000 to 3 600 000. */
      readonly durationMs: number;
    }
  | {
      readonly kind: "interval";
      /** 1 000 to 86 400 000. */
      readonly everyMs: number;
    };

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
 * A trade as published by the live feed, in the JSON shape of the public API
 * (`/v1/tokens/{mint}/operations`). Only the fields most programs read are
 * typed; the others are kept as they come.
 */
export interface MarketOperation {
  readonly id: string;
  readonly mint: Address;
  readonly trader: Address | null;
  readonly pool: Address | null;
  readonly side: "buy" | "sell";
  readonly protocol: "pumpfun" | "pumpswap";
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
  readonly publishSeq: number | null;
  readonly cumulativeQuoteRawAfter: string | null;
  readonly [field: string]: unknown;
}

export type SubscriptionEvent =
  | { readonly kind: "trade"; readonly operation: MarketOperation }
  | { readonly kind: "volume"; readonly operation: MarketOperation }
  | { readonly kind: "interval"; readonly scheduledAt: number }
  | { readonly kind: "priceVariation"; readonly signal: Json }
  | { readonly kind: "priceStatus"; readonly status: Json }
  | {
      readonly kind: "gap";
      /** `retention`, `replay_limit`, `missing_events`, `source_reset`, `price_coverage`… */
      readonly reason: string;
      readonly [field: string]: unknown;
    };

/** Arguments of a subscription handler. */
export interface Delivery {
  readonly kind: "events";
  readonly subscription: string;
  readonly events: readonly SubscriptionEvent[];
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
// Shaped like Lakebed's storage (`StorageProvider`, `StorageErrorCode`,
// `StorageLedgerUsage`), with TTL areas and a few helpers on top.

/** Lakebed's `StoragePutOptions` (every field optional here). */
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

/** Lakebed's `StorageObjectHead`, plus where the object stands in time. */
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

/** Lakebed's `StorageReadResult`. With a range, `body` is that range and `size` the whole object's. */
export interface StorageReadResult extends StorageObjectHead {
  readonly body: Uint8Array;
}

/** Lakebed's `StorageObjectSummary` (what `list` answers), plus expiry. */
export interface StorageObjectSummary {
  readonly key: string;
  readonly size: number;
  readonly contentType: string;
  readonly lastModified: string;
  readonly expiresAt: number | null;
}

/**
 * What `list` answers: Lakebed's array of summaries, plus `cursor` (pass it
 * as `after` for the next page, `null` at the end) and `truncated`.
 */
export type StorageListPage = StorageObjectSummary[] & {
  readonly cursor: string | null;
  readonly truncated: boolean;
};

/** Lakebed's `StorageLedgerUsage` for one area of the account, with its limits. */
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
  /** Lakebed's `put`. Answers the new head. */
  put(
    key: string,
    body: StorageBody,
    options?: StoragePutOptions,
  ): Promise<StorageObjectHead>;
  /** Lakebed's `get`; `range` reads part of a large object. `null` when absent or expired. */
  get(
    key: string,
    range?: { offset?: number; length?: number },
  ): Promise<StorageReadResult | null>;
  head(key: string): Promise<StorageObjectHead | null>;
  /** Idempotent. With `ifMatch`, only if the object still has that etag (`precondition_failed`). */
  delete(key: string, options?: { ifMatch?: string }): Promise<void>;
  /**
   * Lakebed's `list`: keys starting with `prefix`, in byte order, at most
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
    /** Same JSON as `/v1/tokens/{mint}/totals`. */
    tokenTotals(mint: Address, options?: { quote?: Address }): Promise<Json>;
    /** Pages of `/v1/volume/search`, in its JSON shape. */
    volumeSearch(params: VolumeSearchParams): AsyncIterable<Json>;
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
  readonly storage: {
    readonly short: StorageArea;
    readonly long: StorageArea;
    /** 50 MiB, never expires: open positions, order journals. */
    readonly durable: StorageArea;
  };
  readonly subscriptions: {
    set(name: string, subscription: Subscription): Promise<void>;
    remove(name: string): Promise<void>;
  };
  /** Calls another function of this program now, in this execution and budget. */
  invoke(name: string, args: JsonInput): Promise<Json>;
  /** Adds a diagnostic to the execution record (counts in the output limit). */
  log(value: JsonInput): Promise<void>;
  /** Publishes a provisional event on the account stream (counts in the output limit). */
  emit(value: JsonInput): Promise<void>;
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
 * as delivered by funrun, else `order.ord`); `null` without order.
 */
export function operationTradeId(operation: MarketOperation): string | null {
  const id = (operation as { readonly id?: unknown }).id;
  if (typeof id === "string" && /^\d+:\d+:\d+$/.test(id)) return id;
  return operation.order?.ord ?? null;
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
  return batch.side[i] === Side.sell ? "sell" : "buy";
}
export function protocolOf(
  batch: HourBatch,
  i: number,
): "pumpfun" | "pumpswap" {
  return batch.protocol[i] === Protocol.pumpswap ? "pumpswap" : "pumpfun";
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
  readonly protocol: "pumpfun" | "pumpswap";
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
  // User storage (ctx.storage), Lakebed's codes then ours.
  | StorageErrorCode
  // Anything newer: always compare to a string.
  | (string & {});

/** Lakebed's `StorageErrorCode`, plus `already_exists`, `value_changed`, `io_limit`, `upload_limit`, `precondition_failed`. */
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

/** HTTP status of each storage code (Lakebed's for its seven). */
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
