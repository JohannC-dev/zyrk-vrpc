/**
 * Exported hours (`zyrk export`): one {@link HourBatch} per file, columnar,
 * zstd-compressed. Same layout as `crates/history-columns/src/export.rs`,
 * which writes them on the server:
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
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import type { HourBatch } from "./sdk.js";

export const HOUR_MAGIC = "ZHB1";

export type ColumnType = "u8" | "u16" | "u32" | "i32" | "u64" | "f64";

export interface HourHeader {
  readonly hour: number;
  readonly source: "sealed" | "live";
  readonly complete: boolean;
  readonly skipped: number;
  readonly length: number;
  readonly addresses: readonly string[];
  readonly signatures?: readonly (string | null)[];
  readonly market: boolean;
  readonly order: boolean;
  readonly columns: readonly (readonly [string, ColumnType, number])[];
}

/** Typed array constructors of the realm the batch is built for (a `vm` context, or Node's own). */
export interface Realm {
  readonly Uint8Array: Uint8ArrayConstructor;
  readonly Uint16Array: Uint16ArrayConstructor;
  readonly Uint32Array: Uint32ArrayConstructor;
  readonly Int32Array: Int32ArrayConstructor;
  readonly BigUint64Array: BigUint64ArrayConstructor;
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
export const ORDER_COLUMNS: readonly (readonly [string, ColumnType])[] = [
  ["txIndex", "u32"],
  ["eventIndex", "u16"],
  ["blockTimeMs", "f64"],
  ["flags", "u8"],
];

const SIZE: Record<ColumnType, number> = {
  u8: 1,
  u16: 2,
  u32: 4,
  i32: 4,
  u64: 8,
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
  return parseHour(new Uint8Array(zstdDecompressSync(file)));
}

export function parseHour(bytes: Uint8Array): RawHour {
  const magic = String.fromCharCode(...bytes.subarray(0, 4));
  if (magic !== HOUR_MAGIC)
    throw new HourFileError(`Not an exported hour (magic ${magic})`);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const n = view.getUint32(4, true);
  const header = JSON.parse(
    new TextDecoder().decode(bytes.subarray(8, 8 + n)),
  ) as HourHeader;
  for (const [name, type, offset] of header.columns) {
    if (offset % 8 !== 0 || offset + header.length * SIZE[type] > bytes.length)
      throw new HourFileError(`Column ${name} out of the file`);
  }
  return { header, bytes };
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
  for (const [name, type] of COLUMNS) batch[name] = column(name, type);
  if (header.signatures) batch.signatures = strings(header.signatures);
  if (header.market) {
    const m = new realm.Object() as Record<string, unknown>;
    for (const [name, type] of MARKET_COLUMNS)
      m[name] = column(`market.${name}`, type);
    batch.market = m;
  }
  if (header.order) {
    const o = new realm.Object() as Record<string, unknown>;
    for (const [name, type] of ORDER_COLUMNS)
      o[name] = column(`order.${name}`, type);
    batch.order = o;
  }
  return batch as unknown as HourBatch;
}

/** The `ZHB1` buffer of a batch (what the server writes; used by tests and local re-cuts). */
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
  const b = batch as unknown as Record<string, ArrayBufferView>;
  for (const [name, type] of COLUMNS) add(name, type, b[name]!);
  const m = batch.market as unknown as Record<string, ArrayBufferView>;
  if (m)
    for (const [name, type] of MARKET_COLUMNS)
      add(`market.${name}`, type, m[name]!);
  const o = batch.order as unknown as Record<string, ArrayBufferView>;
  if (o)
    for (const [name, type] of ORDER_COLUMNS)
      add(`order.${name}`, type, o[name]!);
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
      order: !!batch.order,
      columns,
      ...(batch.signatures ? { signatures: batch.signatures } : {}),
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

export function compressHour(batch: HourBatch): Uint8Array {
  return new Uint8Array(zstdCompressSync(encodeHour(batch)));
}
