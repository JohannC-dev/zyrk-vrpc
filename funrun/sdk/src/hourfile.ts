/**
 * Exported hours (`zyrk export`): one {@link HourBatch} per file, columnar,
 * zstd-compressed. Same layout as the files the server
 * writes:
 *
 * ```text
 * "ZHB1" | u32 LE header length | header JSON | zero padding to 8 |
 * column bytes, little-endian, each at an 8-aligned absolute offset
 * ```
 *
 * The header holds the scalars, `addresses`, `signatures` (when read) and
 * `columns`: `[name, type, offset]`, names as in the SDK (`market.flags`).
 * Columns are the bytes the sandbox hands to V8: decoding is a copy into a
 * typed array, no parsing. Runs on your machine only (uses `node:zlib`).
 */
import { constants, zstdCompressSync, zstdDecompressSync } from "node:zlib";
import { type HourBatch, MarketFlag } from "./sdk.js";

export const HOUR_MAGIC = "ZHB1";

export type ColumnType = "u8" | "u16" | "u32" | "i32" | "u64" | "i64" | "f64";

export interface HourHeader {
  readonly hour: number;
  readonly source: "sealed" | "live";
  readonly complete: boolean;
  readonly skipped: number;
  readonly length: number;
  readonly addresses: readonly string[];
  readonly signatures?: readonly (string | null)[];
  /** Exports: timestamp of each operation counted in `skipped` (`null`: unknown). */
  readonly skippedTimes?: readonly (number | null)[];
  readonly market: boolean;
  /** Market flags with one bit per virtual side; absent from older files. */
  readonly virtualSides?: boolean;
  /**
   * Market flags with the quote chain bits (`quoteChainBreak`,
   * `quoteChainUnchecked`); absent from older files, whose rows read
   * `quoteChainUnchecked`.
   */
  readonly quoteChain?: boolean;
  readonly order: boolean;
  /** Absent from files written before transaction ids. */
  readonly tx?: boolean;
  readonly columns: readonly (readonly [string, ColumnType, number])[];
  /**
   * A read with `columns`: the columns the file holds (names as
   * {@link COLUMN_NAMES}); absent: every column.
   */
  readonly columnSet?: readonly string[];
}

/** Typed array constructors of the realm the batch is built for (a `vm` context, or Node's own). */
export interface Realm {
  readonly Uint8Array: Uint8ArrayConstructor;
  readonly Uint16Array: Uint16ArrayConstructor;
  readonly Uint32Array: Uint32ArrayConstructor;
  readonly Int32Array: Int32ArrayConstructor;
  readonly BigUint64Array: BigUint64ArrayConstructor;
  readonly BigInt64Array: BigInt64ArrayConstructor;
  readonly Float64Array: Float64ArrayConstructor;
  readonly Array: ArrayConstructor;
  readonly Object: ObjectConstructor;
}
export const nodeRealm: Realm = {
  Uint8Array,
  Uint16Array,
  Uint32Array,
  Int32Array,
  BigUint64Array,
  BigInt64Array,
  Float64Array,
  Array,
  Object,
};

/** Column names and types, in the order of the sandbox's batch object. */
export const COLUMNS: readonly (readonly [string, ColumnType])[] = [
  ["line", "u32"],
  ["op", "u16"],
  ["slot", "f64"],
  ["timeMs", "f64"],
  ["receivedMs", "f64"],
  ["side", "u8"],
  ["protocol", "u8"],
  ["mint", "u32"],
  ["pool", "i32"],
  ["trader", "i32"],
  ["quoteMint", "u32"],
  ["tokenRaw", "u64"],
  ["tokenDecimals", "u8"],
  ["quoteRaw", "u64"],
  ["quoteDecimals", "u8"],
  ["tokenAmount", "f64"],
  ["quoteAmount", "f64"],
  ["price", "f64"],
  ["priceSol", "f64"],
  ["priceUsd", "f64"],
  ["quotePriceUsd", "f64"],
  ["usdValue", "f64"],
];
export const MARKET_COLUMNS: readonly (readonly [string, ColumnType])[] = [
  ["tokenReserve", "u64"],
  ["quoteReserve", "u64"],
  ["virtualTokenReserve", "u64"],
  ["virtualQuoteReserve", "u64"],
  ["poolFeeBps", "f64"],
  ["routeFeeBps", "f64"],
  ["holderRewardsBps", "f64"],
  ["creatorFeeRecipient", "i32"],
  ["signer", "i32"],
  ["priorityFeeRaw", "u64"],
  ["flags", "u16"],
  ["event", "u8"],
];
/**
 * Market columns sent only when a read names them in `columns` (not part
 * of `withMarket`): the provider's virtual reserves with their sign.
 */
export const MARKET_SIGNED_COLUMNS: readonly (readonly [string, ColumnType])[] =
  [
    ["virtualTokenReserveSigned", "i64"],
    ["virtualQuoteReserveSigned", "i64"],
  ];
/**
 * `signalFlags` (manipulation signals, `SignalFlag`): sent, and written to
 * an export, only when a read names it in `columns`.
 */
export const SIGNAL_COLUMN: readonly [string, ColumnType] = [
  "signalFlags",
  "u8",
];
/**
 * `quotePriceSol` (provider price of one quote unit in SOL: the SOL leg of a
 * multihop `SOL -> quote -> token` trade): sent, and written to an export,
 * only when a read names it in `columns`.
 */
export const QUOTE_SOL_COLUMN: readonly [string, ColumnType] = [
  "quotePriceSol",
  "f64",
];
/**
 * `tokenOwner` (index in `addresses`, `-1` none): the wallet whose tokens a
 * router trade moved, when it is not `trader`. Sent, and written to an
 * export, only when a read names it in `columns`.
 */
export const TOKEN_OWNER_COLUMN: readonly [string, ColumnType] = [
  "tokenOwner",
  "i32",
];
/** Names (`market.…`) of {@link MARKET_SIGNED_COLUMNS}. */
export const SIGNED_COLUMN_NAMES: readonly string[] = MARKET_SIGNED_COLUMNS.map(
  ([n]) => `market.${n}`,
);
export const ORDER_COLUMNS: readonly (readonly [string, ColumnType])[] = [
  ["txIndex", "u32"],
  ["eventIndex", "u16"],
  ["blockTimeMs", "f64"],
  ["flags", "u8"],
];
export const TX_COLUMNS: readonly (readonly [string, ColumnType])[] = [
  ["id", "u32"],
  ["index", "u16"],
  ["flags", "u8"],
];

/** Every column a read can ask for (`columns`), in the server's order. */
export const COLUMN_NAMES: readonly string[] = [
  ...COLUMNS.map(([n]) => n),
  ...MARKET_COLUMNS.map(([n]) => `market.${n}`),
  ...SIGNED_COLUMN_NAMES,
  SIGNAL_COLUMN[0],
  QUOTE_SOL_COLUMN[0],
  TOKEN_OWNER_COLUMN[0],
];
/** Columns of the pre-decoded files: a read of these only is served from them. */
export const FAST_COLUMNS: readonly string[] = [
  "line",
  "op",
  "slot",
  "timeMs",
  "side",
  "protocol",
  "mint",
  "trader",
  "quoteMint",
  "tokenRaw",
  "tokenDecimals",
  "quoteRaw",
  "quoteDecimals",
  "tokenAmount",
  "quoteAmount",
  "market.flags",
];
/** Bytes per trade of each column (what the service counts against `readBytes`). */
export function columnBytes(name: string): number {
  const base = COLUMNS.find(([n]) => n === name);
  const market = [...MARKET_COLUMNS, ...MARKET_SIGNED_COLUMNS].find(
    ([n]) => `market.${n}` === name,
  );
  const t = (base ??
    market ??
    (name === SIGNAL_COLUMN[0] ? SIGNAL_COLUMN : undefined) ??
    (name === QUOTE_SOL_COLUMN[0] ? QUOTE_SOL_COLUMN : undefined) ??
    (name === TOKEN_OWNER_COLUMN[0] ? TOKEN_OWNER_COLUMN : undefined))?.[1];
  return t === undefined ? 0 : SIZE[t];
}

const SIZE: Record<ColumnType, number> = {
  u8: 1,
  u16: 2,
  u32: 4,
  i32: 4,
  u64: 8,
  i64: 8,
  f64: 8,
};

function ctor(realm: Realm, type: ColumnType) {
  switch (type) {
    case "u8":
      return realm.Uint8Array;
    case "u16":
      return realm.Uint16Array;
    case "u32":
      return realm.Uint32Array;
    case "i32":
      return realm.Int32Array;
    case "u64":
      return realm.BigUint64Array;
    case "i64":
      return realm.BigInt64Array;
    case "f64":
      return realm.Float64Array;
  }
}

export class HourFileError extends Error {
  override readonly name = "HourFileError";
}

/** A decoded `ZHB1` buffer: its header and the raw bytes behind its columns. */
export interface RawHour {
  readonly header: HourHeader;
  readonly bytes: Uint8Array;
}

export function decompressHour(file: Uint8Array): RawHour {
  let bytes: Uint8Array;
  try {
    bytes = new Uint8Array(zstdDecompressSync(file));
  } catch (e) {
    throw new HourFileError(`Not a valid zstd frame: ${(e as Error).message}`);
  }
  return parseHour(bytes);
}

const isInt = (v: unknown, min = 0) =>
  typeof v === "number" && Number.isSafeInteger(v) && v >= min;

/** Checks the header and every column, then the address indexes (see {@link checkIndexes}). */
export function parseHour(bytes: Uint8Array): RawHour {
  if (bytes.length < 8)
    throw new HourFileError(`Truncated exported hour (${bytes.length} bytes)`);
  const magic = String.fromCharCode(...bytes.subarray(0, 4));
  if (magic !== HOUR_MAGIC)
    throw new HourFileError(`Not an exported hour (magic ${magic})`);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const n = view.getUint32(4, true);
  if (8 + n > bytes.length)
    throw new HourFileError("Truncated header of an exported hour");
  let header: HourHeader;
  try {
    header = JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(
        bytes.subarray(8, 8 + n),
      ),
    ) as HourHeader;
  } catch (e) {
    throw new HourFileError(`Unreadable header: ${(e as Error).message}`);
  }
  const h = header as unknown as Record<string, unknown>;
  const fail = (what: string) => {
    throw new HourFileError(`Invalid header: ${what}`);
  };
  if (!isInt(h.hour)) fail("hour");
  if (h.source !== "sealed" && h.source !== "live") fail("source");
  if (typeof h.complete !== "boolean") fail("complete");
  if (!isInt(h.skipped)) fail("skipped");
  if (!isInt(h.length)) fail("length");
  if (typeof h.market !== "boolean" || typeof h.order !== "boolean")
    fail("market/order");
  if (h.tx !== undefined && typeof h.tx !== "boolean") fail("tx");
  if (
    !Array.isArray(h.addresses) ||
    !h.addresses.every((a) => typeof a === "string")
  )
    fail("addresses");
  if (
    h.signatures !== undefined &&
    (!Array.isArray(h.signatures) ||
      h.signatures.length !== header.length ||
      !h.signatures.every((x) => x === null || typeof x === "string"))
  )
    fail("signatures");
  if (
    h.skippedTimes !== undefined &&
    (!Array.isArray(h.skippedTimes) ||
      h.skippedTimes.length !== header.skipped ||
      !h.skippedTimes.every((x) => x === null || isInt(x)))
  )
    fail("skippedTimes");
  if (!Array.isArray(h.columns)) fail("columns");
  if (
    h.columnSet !== undefined &&
    (!Array.isArray(h.columnSet) ||
      !h.columnSet.every(
        (c) => typeof c === "string" && COLUMN_NAMES.includes(c),
      ))
  )
    fail("columnSet");
  const holds = (name: string) =>
    header.columnSet === undefined || header.columnSet.includes(name);
  const expected = [
    ...COLUMNS.filter(([k]) => holds(k)),
    // Only in a file whose `columnSet` names it.
    ...(header.columnSet?.includes(SIGNAL_COLUMN[0]) ? [SIGNAL_COLUMN] : []),
    ...(header.columnSet?.includes(QUOTE_SOL_COLUMN[0])
      ? [QUOTE_SOL_COLUMN]
      : []),
    ...(header.columnSet?.includes(TOKEN_OWNER_COLUMN[0])
      ? [TOKEN_OWNER_COLUMN]
      : []),
    ...(header.market
      ? MARKET_COLUMNS.map(([k, t]) => [`market.${k}`, t] as const).filter(
          ([k]) => holds(k),
        )
      : []),
    // Only in a file whose `columnSet` names them.
    ...(header.market
      ? MARKET_SIGNED_COLUMNS.map(
          ([k, t]) => [`market.${k}`, t] as const,
        ).filter(([k]) => header.columnSet?.includes(k))
      : []),
    ...(header.order
      ? ORDER_COLUMNS.map(([k, t]) => [`order.${k}`, t] as const)
      : []),
    ...(header.tx ? TX_COLUMNS.map(([k, t]) => [`tx.${k}`, t] as const) : []),
  ];
  const at = new Map<string, readonly [string, ColumnType, number]>();
  for (const c of header.columns) {
    if (
      !Array.isArray(c) ||
      typeof c[0] !== "string" ||
      !(c[1] in SIZE) ||
      !isInt(c[2])
    )
      fail("column entry");
    at.set(c[0], c);
  }
  for (const [name, type] of expected) {
    const c = at.get(name);
    if (!c || c[1] !== type) fail(`column ${name}`);
    const [, , offset] = c!;
    if (
      offset % 8 !== 0 ||
      offset < 8 + n ||
      offset + header.length * SIZE[type] > bytes.length
    )
      throw new HourFileError(`Column ${name} out of the file`);
  }
  const raw = { header, bytes };
  checkIndexes(raw);
  return raw;
}

/** Every address column indexes `addresses` (`-1` allowed where the SDK says absent). */
function checkIndexes(raw: RawHour) {
  const { header, bytes } = raw;
  const n = header.addresses.length;
  const at = new Map(header.columns.map((c) => [c[0], c] as const));
  const check = (name: string, signed: boolean) => {
    const c = at.get(name);
    if (!c) return;
    const view = new DataView(
      bytes.buffer,
      bytes.byteOffset + c[2],
      header.length * 4,
    );
    for (let i = 0; i < header.length; i++) {
      const v = signed
        ? view.getInt32(i * 4, true)
        : view.getUint32(i * 4, true);
      if (v >= n || v < (signed ? -1 : 0))
        throw new HourFileError(
          `${name}[${i}] = ${v}: not an index of addresses (${n})`,
        );
    }
  };
  check("mint", false);
  check("quoteMint", false);
  check("pool", true);
  check("trader", true);
  check("market.creatorFeeRecipient", true);
  check("market.signer", true);
}

/**
 * The batch of a raw hour, every column in its own buffer (as in the
 * sandbox), arrays of `realm`. Property order is the sandbox's.
 */
export function batchOf(raw: RawHour, realm: Realm = nodeRealm): HourBatch {
  const { header, bytes } = raw;
  const at = new Map(header.columns.map((c) => [c[0], c] as const));
  const column = (name: string, type: ColumnType) => {
    const c = at.get(name);
    if (!c || c[1] !== type)
      throw new HourFileError(`Missing column ${name}: ${type}`);
    const n = header.length * SIZE[type];
    const copy = new realm.Uint8Array(n);
    copy.set(bytes.subarray(c[2], c[2] + n));
    return new (ctor(realm, type))(copy.buffer, 0, header.length);
  };
  const strings = (list: readonly (string | null)[]) => {
    const out = new realm.Array<string | null>(list.length);
    for (let i = 0; i < list.length; i++) out[i] = list[i] ?? null;
    return out;
  };
  const batch: Record<string, unknown> = new realm.Object() as Record<
    string,
    unknown
  >;
  batch.hour = header.hour;
  batch.source = header.source;
  batch.complete = header.complete;
  batch.skipped = header.skipped;
  batch.length = header.length;
  batch.addresses = strings(header.addresses);
  const holds = (name: string) =>
    header.columnSet === undefined || header.columnSet.includes(name);
  for (const [name, type] of COLUMNS)
    if (holds(name)) batch[name] = column(name, type);
  if (header.columnSet?.includes(SIGNAL_COLUMN[0]))
    batch.signalFlags = column(...SIGNAL_COLUMN);
  if (header.columnSet?.includes(QUOTE_SOL_COLUMN[0]))
    batch.quotePriceSol = column(...QUOTE_SOL_COLUMN);
  if (header.columnSet?.includes(TOKEN_OWNER_COLUMN[0]))
    batch.tokenOwner = column(...TOKEN_OWNER_COLUMN);
  if (header.signatures) batch.signatures = strings(header.signatures);
  if (header.market) {
    const m = new realm.Object() as Record<string, unknown>;
    for (const [name, type] of MARKET_COLUMNS)
      if (holds(`market.${name}`)) m[name] = column(`market.${name}`, type);
    for (const [name, type] of MARKET_SIGNED_COLUMNS)
      if (header.columnSet?.includes(`market.${name}`))
        m[name] = column(`market.${name}`, type);
    // Files written before the one-side bits have only `virtualReserves`
    // (both sides): give them the one-side bits too.
    const flags = m.flags as Uint16Array | undefined;
    if (flags && !header.virtualSides)
      for (let i = 0; i < flags.length; i++)
        if ((flags[i]! & MarketFlag.virtualReserves) !== 0)
          flags[i]! |=
            MarketFlag.virtualTokenReserve | MarketFlag.virtualQuoteReserve;
    // Files written before the quote chain check: not checked.
    if (flags && !header.quoteChain)
      for (let i = 0; i < flags.length; i++)
        flags[i]! |= MarketFlag.quoteChainUnchecked;
    batch.market = m;
  }
  if (header.order) {
    const o = new realm.Object() as Record<string, unknown>;
    for (const [name, type] of ORDER_COLUMNS)
      o[name] = column(`order.${name}`, type);
    batch.order = o;
  }
  if (header.tx) {
    const t = new realm.Object() as Record<string, unknown>;
    for (const [name, type] of TX_COLUMNS) t[name] = column(`tx.${name}`, type);
    batch.tx = t;
  }
  return batch as unknown as HourBatch;
}

/**
 * The `ZHB1` buffer of a batch (what the server writes; used by tests and
 * local re-cuts). A column the batch does not have (a read with `columns`)
 * is not written, and the header then lists those it has (`columnSet`).
 */
export function encodeHour(batch: HourBatch): Uint8Array {
  const parts: { name: string; type: ColumnType; data: Uint8Array }[] = [];
  const add = (name: string, type: ColumnType, values: ArrayBufferView) =>
    parts.push({
      name,
      type,
      data: new Uint8Array(
        values.buffer,
        values.byteOffset,
        batch.length * SIZE[type],
      ),
    });
  const b = batch as unknown as Record<string, ArrayBufferView | undefined>;
  const set: string[] = [];
  let partial = false;
  for (const [name, type] of COLUMNS)
    if (b[name] !== undefined) {
      add(name, type, b[name]);
      set.push(name);
    } else partial = true;
  // Read only from a file whose `columnSet` names it.
  if (b.signalFlags !== undefined) {
    add(SIGNAL_COLUMN[0], SIGNAL_COLUMN[1], b.signalFlags);
    set.push(SIGNAL_COLUMN[0]);
    partial = true;
  }
  if (b.quotePriceSol !== undefined) {
    add(QUOTE_SOL_COLUMN[0], QUOTE_SOL_COLUMN[1], b.quotePriceSol);
    set.push(QUOTE_SOL_COLUMN[0]);
    partial = true;
  }
  if (b.tokenOwner !== undefined) {
    add(TOKEN_OWNER_COLUMN[0], TOKEN_OWNER_COLUMN[1], b.tokenOwner);
    set.push(TOKEN_OWNER_COLUMN[0]);
    partial = true;
  }
  const m = batch.market as unknown as Record<
    string,
    ArrayBufferView | undefined
  >;
  if (m) {
    for (const [name, type] of MARKET_COLUMNS)
      if (m[name] !== undefined) {
        add(`market.${name}`, type, m[name]);
        set.push(`market.${name}`);
      } else partial = true;
    // Read only from a file whose `columnSet` names them.
    for (const [name, type] of MARKET_SIGNED_COLUMNS)
      if (m[name] !== undefined) {
        add(`market.${name}`, type, m[name]);
        set.push(`market.${name}`);
        partial = true;
      }
  }
  const o = batch.order as unknown as Record<string, ArrayBufferView>;
  if (o)
    for (const [name, type] of ORDER_COLUMNS)
      add(`order.${name}`, type, o[name]!);
  const t = batch.tx as unknown as Record<string, ArrayBufferView>;
  if (t)
    for (const [name, type] of TX_COLUMNS) add(`tx.${name}`, type, t[name]!);
  const header = (base: number) => {
    let offset = base;
    const columns = parts.map((p) => {
      offset = Math.ceil(offset / 8) * 8;
      const c = [p.name, p.type, offset] as const;
      offset += p.data.length;
      return c;
    });
    return JSON.stringify({
      hour: batch.hour,
      source: batch.source,
      complete: batch.complete,
      skipped: batch.skipped,
      length: batch.length,
      addresses: batch.addresses,
      market: !!batch.market,
      ...(batch.market ? { quoteChain: true } : {}),
      order: !!batch.order,
      ...(batch.tx ? { tx: true } : {}),
      columns,
      ...(partial ? { columnSet: set } : {}),
      ...(batch.signatures ? { signatures: batch.signatures } : {}),
      ...((batch as { skippedTimes?: unknown }).skippedTimes
        ? { skippedTimes: (batch as { skippedTimes?: unknown }).skippedTimes }
        : {}),
    });
  };
  let base = 0;
  let text = header(base);
  for (;;) {
    const start = Math.ceil((8 + Buffer.byteLength(text)) / 8) * 8;
    if (start === base) break;
    base = start;
    text = header(base);
  }
  const head = new TextEncoder().encode(text);
  let size = base;
  for (const p of parts) size = Math.ceil(size / 8) * 8 + p.data.length;
  const out = new Uint8Array(size);
  out.set(new TextEncoder().encode(HOUR_MAGIC), 0);
  new DataView(out.buffer).setUint32(4, head.length, true);
  out.set(head, 8);
  let offset = base;
  for (const p of parts) {
    offset = Math.ceil(offset / 8) * 8;
    out.set(p.data, offset);
    offset += p.data.length;
  }
  return out;
}

/** zstd with the frame checksum, as the server writes exported hours. */
export function compress(raw: Uint8Array): Uint8Array {
  return new Uint8Array(
    zstdCompressSync(raw, {
      params: {
        [constants.ZSTD_c_compressionLevel]: 3,
        [constants.ZSTD_c_checksumFlag]: 1,
      },
    }),
  );
}

export function compressHour(batch: HourBatch): Uint8Array {
  return compress(encodeHour(batch));
}
