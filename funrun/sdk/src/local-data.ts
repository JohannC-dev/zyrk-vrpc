/**
 * Exported history on disk (`zyrk export`) and the reads of `ctx.data` over
 * it, with the rules of the service's history reader (window check,
 * coverage, `partial_coverage`, empty incomplete hours, one hour per batch).
 *
 * Layout of a data directory:
 *
 * ```text
 * reads/<id>/read.json   what was read (scope, key, side, with*), window,
 *                        coverage, progress (afterHour, done), hours written
 * reads/<id>/<hour>.zhb  one exported hour (see hourfile.ts)
 * totals/<mint>[~<quote>].json   totals of a mint (ctx.data.tokenTotals)
 * info/<mint>.json       info of a mint (ctx.data.tokenInfo); older exports
 *                        lack it: tokenInfo then fails (local_data_missing)
 * volume/<sha256>.json   one volume search page and its parameters
 * compute/<sha256>.json  the answer of ctx.compute(plan) and its plan
 *                        (`zyrk export --compute`; the hash of the plan's
 *                        canonical JSON)
 * snapshots/<sha256>.json  the answer of ctx.data.tokenSnapshots(query)
 *                        (creatorHistory: the query with its `creator`)
 *                        and its query (`zyrk export --snapshots`)
 * errors/totals/..., errors/info/..., errors/volume/...
 *                        the error a call answered instead (same names:
 *                        `{ error: { kind, code, message }, retryAfterMs }`,
 *                        and `params` for a page), thrown by the same call
 * ```
 */
import { createHash } from "node:crypto";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  batchOf,
  decompressHour,
  encodeHour,
  parseHour,
  type HourHeader,
  type RawHour,
  type Realm,
  nodeRealm,
  COLUMNS,
  COLUMN_NAMES,
  columnBytes,
  MARKET_COLUMNS,
  MARKET_SIGNED_COLUMNS,
  SIGNED_COLUMN_NAMES,
  ORDER_COLUMNS,
  TX_COLUMNS,
} from "./hourfile.js";
import { MAX_WINDOW_MS } from "./limits.js";
import type { HourBatch, Json } from "./sdk.js";

export const HOUR_MS = 3_600_000;
export const READ_FORMAT = "zyrk-read/1";

/** What one exported read selects: the options that shape a batch. */
export interface ReadSpec {
  readonly scope: "token" | "wallet";
  readonly key: string;
  readonly side: "any" | "buy" | "sell";
  readonly withSignatures: boolean;
  /** `withMarket || withEvents`, as the sandbox does. */
  readonly withMarket: boolean;
  readonly withEvents: boolean;
  readonly withOrder: boolean;
  /** Absent from exports written before transaction ids (false). */
  readonly withTx?: boolean;
  /**
   * `columns` of the read, in {@link COLUMN_NAMES} order; absent: every
   * column. An export with columns serves reads of some of them.
   */
  readonly columns?: readonly string[];
  /**
   * `"listed"` when `marketColumns: "listed"` was passed (only listed
   * `market.*` columns are kept under `withMarket`/`withEvents`).
   */
  readonly marketColumns?: "all" | "listed";
}

/** `coverage` of the export window, as the server computed it. */
export interface Coverage {
  readonly complete?: boolean;
  readonly preparing?: boolean;
  readonly retentionHorizonMs?: number | null;
  readonly sealedUntilMs?: number | null;
  readonly liveUntilMs?: number | null;
  readonly gaps?: readonly {
    readonly fromMs?: number | null;
    readonly toMs?: number | null;
  }[];
  readonly [field: string]: unknown;
}

export interface ReadMeta extends ReadSpec {
  readonly format: typeof READ_FORMAT;
  readonly sinceMs: number;
  readonly untilMs: number;
  readonly coverage: Coverage | null;
  /** Last hour received (`after_hour` of the next request); `null` before the first. */
  readonly afterHour: number | null;
  readonly done: boolean;
  /** Hours with a file, in order. */
  readonly hours: readonly number[];
  /** SHA-256 (hex) of each hour file, checked before it is read. */
  readonly hashes?: Readonly<Record<string, string>>;
  readonly updatedAt: string;
}

export function spec(input: {
  scope: "token" | "wallet";
  key: string;
  side?: "any" | "buy" | "sell" | undefined;
  withSignatures?: boolean | undefined;
  withMarket?: boolean | undefined;
  withEvents?: boolean | undefined;
  withOrder?: boolean | undefined;
  withTx?: boolean | undefined;
  columns?: readonly string[] | null | undefined;
  marketColumns?: "all" | "listed" | undefined;
}): ReadSpec {
  const withEvents = !!input.withEvents;
  const columns = input.columns ?? undefined;
  if (columns)
    for (const c of columns)
      if (!COLUMN_NAMES.includes(c))
        throw failed(
          "invalid_argument",
          `Unknown column in columns (names of HourBatch columns, e.g. "timeMs", "market.flags"): ${c}`,
        );
  return {
    ...(columns
      ? { columns: COLUMN_NAMES.filter((c) => columns.includes(c)) }
      : {}),
    ...(input.marketColumns === "listed"
      ? { marketColumns: "listed" as const }
      : {}),
    scope: input.scope,
    key: input.key,
    side: input.side ?? "any",
    withSignatures: !!input.withSignatures,
    withMarket: !!input.withMarket || withEvents,
    withEvents,
    withOrder: !!input.withOrder,
    withTx: !!input.withTx,
  };
}

const flagsOf = (s: ReadSpec) =>
  (s.withSignatures ? "s" : "") +
  (s.withMarket ? "m" : "") +
  (s.withEvents ? "e" : "") +
  (s.withOrder ? "o" : "") +
  (s.withTx ? "t" : "") +
  (s.columns
    ? "c" +
      createHash("sha256").update(s.columns.join(",")).digest("hex").slice(0, 8)
    : "");

/** Directory name of an exported read. */
export function readId(s: ReadSpec, sinceMs: number, untilMs: number): string {
  const flags = flagsOf(s);
  return `${s.scope}-${s.key}-${s.side}${flags ? "-" + flags : ""}-${sinceMs}-${untilMs}`;
}

const sameSpec = (a: ReadSpec, b: ReadSpec) =>
  a.scope === b.scope &&
  a.key === b.key &&
  a.side === b.side &&
  a.withSignatures === b.withSignatures &&
  a.withMarket === b.withMarket &&
  a.withEvents === b.withEvents &&
  a.withOrder === b.withOrder &&
  !!a.withTx === !!b.withTx;

/** An export of `have`'s columns serves a read of `want`'s. */
const holds = (have: ReadSpec, want: ReadSpec) =>
  have.columns === undefined
    ? (have.withMarket ||
        !(want.columns ?? []).some((c) => c.startsWith("market."))) &&
      // Only in exports that named them.
      !(want.columns ?? []).some(
        (c) =>
          SIGNED_COLUMN_NAMES.includes(c) ||
          c === "signalFlags" ||
          c === "quotePriceSol" ||
          c === "tokenOwner",
      )
    : want.columns !== undefined &&
      want.columns.every((c) => have.columns!.includes(c));

/**
 * The columns of a read's batches: `columns`, and every market one with
 * `withMarket` (but the signed ones, only sent when named) unless
 * `marketColumns === "listed"`.
 */
export const batchColumns = (s: ReadSpec): readonly string[] | undefined =>
  s.columns === undefined
    ? undefined
    : s.withMarket && s.marketColumns !== "listed"
      ? COLUMN_NAMES.filter(
          (c) =>
            s.columns!.includes(c) ||
            (c.startsWith("market.") && !SIGNED_COLUMN_NAMES.includes(c)),
        )
      : s.columns;

/** The `zyrk export` command that would produce a read. */
export function exportCommand(
  s: ReadSpec,
  sinceMs: number,
  untilMs: number,
  refresh = false,
) {
  return [
    "zyrk export",
    `--${s.scope} ${s.key}`,
    `--since ${new Date(sinceMs).toISOString()}`,
    `--until ${new Date(untilMs).toISOString()}`,
    s.side !== "any" ? `--side ${s.side}` : "",
    s.withSignatures ? "--with-signatures" : "",
    s.withMarket && !s.withEvents ? "--with-market" : "",
    s.withEvents ? "--with-events" : "",
    s.withOrder ? "--with-order" : "",
    s.withTx ? "--with-tx" : "",
    s.columns ? `--columns ${s.columns.join(",") || '""'}` : "",
    refresh ? "--refresh" : "",
  ]
    .filter(Boolean)
    .join(" ");
}

/** An error a read throws in the program: `code` as in production. */
export interface ReadFailure {
  readonly code: string;
  readonly message: string;
  readonly retryAfterMs?: number;
}
export class ReadFailed extends Error {
  constructor(readonly failure: ReadFailure) {
    super(failure.message);
  }
}
const failed = (code: string, message: string, retryAfterMs?: number) =>
  new ReadFailed({
    code,
    message,
    ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
  });

/** A file of the data directory is unreadable, truncated or altered. */
const corrupt = (what: string, error: unknown, again: string) =>
  failed(
    "local_data_corrupt",
    `${what} is corrupt (${error instanceof Error ? error.message : String(error)}). Export it again: ${again}`,
  );

export const sha256 = (bytes: Uint8Array) =>
  createHash("sha256").update(bytes).digest("hex");

// ---------------------------------------------------------------- coverage --
// The service's coverage rules (`complete` of the window, complete hours),
// over the coverage of the export window. A narrower window has
// a subset of its gaps, so the answer is the server's.

const served = (c: Coverage) => {
  const sealed = c.sealedUntilMs ?? 0;
  return c.liveUntilMs == null ? sealed : Math.max(c.liveUntilMs, sealed);
};
const anyGap = (c: Coverage, a: number, b: number) =>
  c.gaps === undefined ||
  c.gaps.some(
    (g) => (g.fromMs == null || g.fromMs < b) && (g.toMs == null || g.toMs > a),
  );

export function windowComplete(c: Coverage, since: number, until: number) {
  const horizon = c.retentionHorizonMs ?? Number.MAX_SAFE_INTEGER;
  return since >= horizon && until <= served(c) && !anyGap(c, since, until);
}

export function hourComplete(
  c: Coverage,
  hour: number,
  since: number,
  until: number,
) {
  const a = Math.max(since, hour * HOUR_MS);
  const b = Math.min(until, (hour + 1) * HOUR_MS);
  if (a >= b) return windowComplete(c, since, until);
  return windowComplete(c, a, b);
}

// ------------------------------------------------------------------ re-cut --

/**
 * The rows of an exported batch whose `timeMs` is in a narrower window.
 * Values are the server's; the address dictionary is rebuilt in provider
 * order (mint, pool, trader, quote, creator, signer), which is the server's
 * order unless the hour held duplicate rows; `market.flags` (`chainBreak`,
 * `chainUnchecked`) keep the export window's values.
 */
function recut(raw: RawHour, keep: readonly number[]): RawHour {
  const b = batchOf(raw);
  const h = raw.header;
  const order = [...keep].sort(
    (x, y) => b.line[x]! - b.line[y]! || b.op[x]! - b.op[y]!,
  );
  const dict = new Map<string, number>();
  const addresses: string[] = [];
  const map = (index: number) => {
    if (index < 0) return index;
    const a = b.addresses[index]!;
    let i = dict.get(a);
    if (i === undefined) {
      i = addresses.length;
      addresses.push(a);
      dict.set(a, i);
    }
    return i;
  };
  const n = keep.length;
  const remap = new Map<string, Int32Array>();
  const fields = ["mint", "pool", "trader", "quoteMint"] as const;
  for (const f of fields) remap.set(f, new Int32Array(b.length).fill(-1));
  const mcols = ["creatorFeeRecipient", "signer"] as const;
  for (const f of mcols) remap.set(f, new Int32Array(b.length).fill(-1));
  for (const i of order) {
    for (const f of fields) remap.get(f)![i] = map(b[f][i]!);
    if (b.market)
      for (const f of mcols) remap.get(f)![i] = map(b.market[f][i]!);
  }
  const pick = (
    source: ArrayLike<number | bigint> & { constructor: unknown },
    name?: string,
  ) => {
    const Ctor = source.constructor as new (n: number) => {
      [i: number]: number | bigint;
    };
    const out = new Ctor(n);
    const re = name ? remap.get(name) : undefined;
    keep.forEach((i, j) => (out[j] = re ? re[i]! : source[i]!));
    return out;
  };
  const cols = b as unknown as Record<
    string,
    ArrayLike<number> & { constructor: unknown }
  >;
  const next: Record<string, unknown> = {
    hour: h.hour,
    source: h.source,
    complete: h.complete,
    skipped: h.skipped,
    length: n,
    addresses,
  };
  for (const [name] of COLUMNS)
    next[name] = pick(cols[name]!, remap.has(name) ? name : undefined);
  if (b.signatures) next.signatures = keep.map((i) => b.signatures![i] ?? null);
  if (b.market) {
    const m = b.market as unknown as Record<
      string,
      ArrayLike<number> & { constructor: unknown }
    >;
    next.market = Object.fromEntries(
      [...MARKET_COLUMNS, ...MARKET_SIGNED_COLUMNS]
        .filter(([name]) => m[name] !== undefined)
        .map(([name]) => [
          name,
          pick(m[name]!, remap.has(name) ? name : undefined),
        ]),
    );
  }
  if (b.order) {
    const o = b.order as unknown as Record<
      string,
      ArrayLike<number> & { constructor: unknown }
    >;
    next.order = Object.fromEntries(
      ORDER_COLUMNS.map(([name]) => [name, pick(o[name]!)]),
    );
  }
  if (b.tx) {
    const t = b.tx as unknown as Record<
      string,
      ArrayLike<number> & { constructor: unknown }
    >;
    next.tx = Object.fromEntries(
      TX_COLUMNS.map(([name]) => [name, pick(t[name]!)]),
    );
  }
  return parseHour(encodeHour(next as unknown as HourBatch));
}

/**
 * The batch of a read with `columns`: those columns only, and a dictionary
 * of the addresses they name, in order of first use (trade by trade:
 * `mint`, `pool`, `trader`, `quoteMint`, `market.creatorFeeRecipient`,
 * `market.signer`), as the service builds it.
 */
export function selectColumns(raw: RawHour, names: readonly string[]): RawHour {
  const b = batchOf(raw);
  const h = raw.header;
  const has = (n: string) => names.includes(n);
  const dict = new Map<string, number>();
  const addresses: string[] = [];
  const map = (index: number) => {
    if (index < 0 || index >= b.addresses.length) return index;
    const a = b.addresses[index]!;
    let i = dict.get(a);
    if (i === undefined) {
      i = addresses.length;
      addresses.push(a);
      dict.set(a, i);
    }
    return i;
  };
  const cols = b as unknown as Record<string, ArrayLike<number> | undefined>;
  const m = b.market as unknown as
    | Record<string, ArrayLike<number> | undefined>
    | undefined;
  const marketNames = [...MARKET_COLUMNS, ...MARKET_SIGNED_COLUMNS]
    .map(([n]) => n)
    .filter((n) => has(`market.${n}`));
  const refs: [ArrayLike<number>, Int32Array][] = [];
  const ref = (source: ArrayLike<number> | undefined) => {
    if (!source) throw new Error("column missing from the export");
    const out = new Int32Array(b.length);
    refs.push([source, out]);
    return out;
  };
  const remapped = new Map<string, Int32Array>();
  for (const f of ["mint", "pool", "trader", "quoteMint"])
    if (has(f)) remapped.set(f, ref(cols[f]));
  for (const f of ["creatorFeeRecipient", "signer"])
    if (m && has(`market.${f}`)) remapped.set(`market.${f}`, ref(m[f]));
  // After the market ones, as the service (`HourBatch::select`).
  if (has("tokenOwner")) {
    if (b.tokenOwner === undefined)
      throw new Error("column tokenOwner missing from the export");
    remapped.set("tokenOwner", ref(b.tokenOwner));
  }
  for (let i = 0; i < b.length; i++)
    for (const [source, out] of refs) out[i] = map(source[i]!);
  const next: Record<string, unknown> = {
    hour: h.hour,
    source: h.source,
    complete: h.complete,
    skipped: h.skipped,
    length: b.length,
    addresses,
  };
  const typed = (name: string, v: ArrayLike<number> | undefined) => {
    const r = remapped.get(name);
    if (!r) return v;
    // The column's own type (Uint32Array or Int32Array).
    const Ctor = (
      v as unknown as { constructor: new (x: Int32Array) => unknown }
    ).constructor;
    return new Ctor(r);
  };
  for (const [name] of COLUMNS)
    if (has(name)) {
      if (cols[name] === undefined)
        throw new Error(`column ${name} missing from the export`);
      next[name] = typed(name, cols[name]);
    }
  if (has("signalFlags")) {
    if (b.signalFlags === undefined)
      throw new Error("column signalFlags missing from the export");
    next.signalFlags = b.signalFlags;
  }
  if (has("quotePriceSol")) {
    if (b.quotePriceSol === undefined)
      throw new Error("column quotePriceSol missing from the export");
    next.quotePriceSol = b.quotePriceSol;
  }
  if (has("tokenOwner")) next.tokenOwner = remapped.get("tokenOwner");
  if (b.signatures) next.signatures = b.signatures;
  if (marketNames.length > 0) {
    if (m)
      next.market = Object.fromEntries(
        marketNames.map((n) => {
          if (m[n] === undefined)
            throw new Error(`column market.${n} missing from the export`);
          return [n, typed(`market.${n}`, m[n])];
        }),
      );
    // An empty batch has the market columns asked for, empty.
    else if (b.length === 0) next.market = {};
    else throw new Error("market columns missing from the export");
  }
  if (b.order) next.order = b.order;
  if (b.tx) next.tx = b.tx;
  const encoded = parseHour(encodeHour(next as unknown as HourBatch));
  // Always the set asked for (`encodeHour` writes one only when columns
  // are missing).
  return {
    header: {
      ...encoded.header,
      columnSet: names,
      ...(h.skippedTimes ? { skippedTimes: h.skippedTimes } : {}),
    },
    bytes: encoded.bytes,
  };
}

const withComplete = (raw: RawHour, complete: boolean): RawHour =>
  raw.header.complete === complete
    ? raw
    : { header: { ...raw.header, complete }, bytes: raw.bytes };

// ------------------------------------------------------------- read bytes --

/** What a batch costs against `readBytes`, as the service counts it. */
export function batchBytes(h: HourHeader): number {
  const set = h.columnSet;
  const perRow =
    (set
      ? set.reduce((n, c) => n + columnBytes(c), 0)
      : 4 + 2 + 14 * 8 + 4 + 4 * 4 + (h.market ? 75 : 0)) +
    (h.order ? 15 : 0) +
    (h.tx ? 7 : 0);
  let strings = 0;
  for (const a of h.addresses) strings += Buffer.byteLength(a) + 16;
  for (const s of h.signatures ?? []) strings += (s?.length ?? 0) + 16;
  return h.length * perRow + strings;
}

// --------------------------------------------------------------- the store --

export interface HourRead {
  readonly batch: HourBatch;
  readonly bytes: number;
  /** The hour was re-cut to a narrower window than the export's. */
  readonly recut: boolean;
  /**
   * The hour may have changed since the export: it was open (`live`) or not
   * sealed yet. `zyrk export` run again downloads such hours again.
   */
  readonly stale: boolean;
}

export class LocalData {
  #reads: ReadMeta[] | undefined;
  readonly #hours = new Map<string, RawHour>();
  constructor(readonly dir: string) {}

  /** Every exported read (re-scanned after {@link refresh}). */
  reads(): readonly ReadMeta[] {
    if (this.#reads) return this.#reads;
    const root = join(this.dir, "reads");
    const out: ReadMeta[] = [];
    if (existsSync(root))
      for (const id of readdirSync(root).sort()) {
        const file = join(root, id, "read.json");
        if (!existsSync(file)) continue;
        let meta: ReadMeta;
        try {
          meta = JSON.parse(readFileSync(file, "utf8")) as ReadMeta;
        } catch (e) {
          throw corrupt(
            file,
            e,
            `zyrk export ... --refresh (or delete ${join(root, id)})`,
          );
        }
        if (meta.format === READ_FORMAT) out.push(meta);
      }
    return (this.#reads = out);
  }
  refresh() {
    this.#reads = undefined;
    this.#hours.clear();
  }

  /** The narrowest export with these options whose window holds `[since, until)`. */
  find(s: ReadSpec, since: number, until: number): ReadMeta | undefined {
    return this.reads()
      .filter(
        (r) =>
          sameSpec(r, s) &&
          holds(r, s) &&
          r.sinceMs <= since &&
          until <= r.untilMs,
      )
      .sort((a, b) => a.untilMs - a.sinceMs - (b.untilMs - b.sinceMs))[0];
  }

  #raw(meta: ReadMeta, hour: number): RawHour {
    const id = readId(meta, meta.sinceMs, meta.untilMs);
    const key = `${id}/${hour}`;
    let raw = this.#hours.get(key);
    if (!raw) {
      const file = join(this.dir, "reads", id, `${hour}.zhb`);
      try {
        const bytes = new Uint8Array(readFileSync(file));
        const want = meta.hashes?.[String(hour)];
        if (want !== undefined && sha256(bytes) !== want)
          throw new Error("its SHA-256 is not the one recorded by the export");
        raw = decompressHour(bytes);
        if (raw.header.hour !== hour)
          throw new Error(`it holds hour ${raw.header.hour}`);
      } catch (e) {
        throw corrupt(
          file,
          e,
          exportCommand(meta, meta.sinceMs, meta.untilMs, true),
        );
      }
      this.#hours.set(key, raw);
    }
    return raw;
  }

  /**
   * The next batch of a read after `afterHour` (`null`: none left), as
   * the service's reader answers it. Throws {@link ReadFailed}.
   */
  readHour(
    s: ReadSpec,
    since: number,
    until: number,
    allowPartial: boolean,
    afterHour: number | null,
    realm: Realm = nodeRealm,
  ): HourRead | null {
    if (since < 0 || until <= since || until - since > MAX_WINDOW_MS)
      throw failed(
        "invalid_window",
        `window must be non-empty, start at 0 or later and span at most ${MAX_WINDOW_MS} ms`,
      );
    const meta = this.find(s, since, until);
    if (!meta)
      throw failed(
        "local_data_missing",
        `No exported data covers this read. Export it with: ${exportCommand(s, since, until)}`,
      );
    if (!meta.done)
      throw failed(
        "local_data_missing",
        `The export of this read is not finished: run again ${exportCommand(meta, meta.sinceMs, meta.untilMs)}`,
      );
    const cov = meta.coverage ?? {};
    if (!allowPartial && !windowComplete(cov, since, until)) {
      if (cov.preparing)
        throw failed(
          "history_preparing",
          "History for the requested period is still being prepared. Please retry later, or read with allowPartial.",
          30_000,
        );
      throw failed(
        "partial_coverage",
        `the window is not fully covered; retry with allowPartial (coverage: ${JSON.stringify(cov)})`,
      );
    }
    const exact = since === meta.sinceMs && until === meta.untilMs;
    const sealedUntil = cov.sealedUntilMs ?? 0;
    const stale = (source: string, h: number) =>
      source === "live" || (h + 1) * HOUR_MS > sealedUntil;
    const files = new Set(meta.hours);
    const first = Math.max(
      Math.floor(since / HOUR_MS) - 1,
      afterHour === null ? -Infinity : afterHour + 1,
    );
    const last = Math.floor((until - 1) / HOUR_MS) + 1;
    const inWindow = (h: number) =>
      h >= Math.floor(since / HOUR_MS) &&
      h <= Math.floor((until - 1) / HOUR_MS);
    for (let hour = first; hour <= last; hour++) {
      let raw = files.has(hour) ? this.#raw(meta, hour) : undefined;
      let recuts = false;
      if (raw && !exact) {
        const times = raw.header.skippedTimes;
        const b = batchOf(raw);
        const keep: number[] = [];
        for (let i = 0; i < b.length; i++) {
          const t = b.timeMs[i]!;
          if (t >= since && t < until) keep.push(i);
        }
        if (keep.length !== b.length) {
          raw = recut(raw, keep);
          recuts = true;
        }
        // `skipped` of this window: the server counts a rejected operation
        // whose time is unknown or in the window.
        if (times) {
          const kept = times.filter(
            (t) => t === null || (t >= since && t < until),
          );
          if (kept.length !== raw.header.skipped)
            raw = {
              header: {
                ...raw.header,
                skipped: kept.length,
                skippedTimes: kept,
              },
              bytes: raw.bytes,
            };
        }
        raw = withComplete(
          raw,
          raw.header.skipped === 0 && hourComplete(cov, hour, since, until),
        );
      }
      if (!raw || (raw.header.length === 0 && raw.header.skipped === 0)) {
        if (inWindow(hour) && !hourComplete(cov, hour, since, until)) {
          const source =
            raw?.header.source ??
            (hour * HOUR_MS < (cov.sealedUntilMs ?? 0) ? "sealed" : "live");
          const empty: Record<string, unknown> = {
            hour,
            source,
            complete: false,
            skipped: 0,
            length: 0,
            addresses: [],
            ...(s.withSignatures ? { signatures: [] } : {}),
          };
          for (const [name] of COLUMNS) empty[name] = new Uint8Array(0);
          let parsed = parseHour(encodeHour(empty as unknown as HourBatch));
          const only = batchColumns(s);
          if (only) parsed = selectColumns(parsed, only);
          return {
            batch: batchOf(parsed, realm),
            bytes: 0,
            recut: false,
            stale: stale(source, hour),
          };
        }
        continue;
      }
      if (raw.header.skipped > 0 && !allowPartial)
        throw failed(
          "partial_coverage",
          `hour ${hour} holds ${raw.header.skipped} operation(s) of this scope that normalization rejects; retry with allowPartial`,
        );
      const only = batchColumns(s);
      if (only) {
        try {
          raw = selectColumns(raw, only);
        } catch (e) {
          throw corrupt(
            `An hour of ${readId(meta, meta.sinceMs, meta.untilMs)}`,
            e,
            exportCommand(meta, meta.sinceMs, meta.untilMs, true),
          );
        }
      }
      return {
        batch: batchOf(raw, realm),
        bytes: batchBytes(raw.header),
        recut: recuts,
        stale:
          stale(raw.header.source, hour) ||
          (raw.header.market && !raw.header.virtualSides),
      };
    }
    return null;
  }

  #json(file: string, again: string): unknown {
    if (!existsSync(file)) return undefined;
    try {
      return JSON.parse(readFileSync(file, "utf8")) as unknown;
    } catch (e) {
      throw corrupt(file, e, again);
    }
  }

  /** The error answer saved for a call (`errors/...`), or `undefined`. */
  #failure(file: string, again: string): ReadFailure | undefined {
    const saved = this.#json(join(this.dir, "errors", file), again) as
      | {
          error?: { code?: unknown; message?: unknown };
          retryAfterMs?: unknown;
        }
      | undefined;
    if (saved === undefined) return undefined;
    const { code, message } = saved?.error ?? {};
    if (typeof code !== "string" || typeof message !== "string")
      throw corrupt(
        join(this.dir, "errors", file),
        new Error("not an error answer"),
        again,
      );
    const retry = saved.retryAfterMs;
    return {
      code,
      message,
      ...(typeof retry === "number" ? { retryAfterMs: retry } : {}),
    };
  }

  /** Totals of a mint saved by the export, or `undefined`. */
  totals(mint: string, quote: string | null): Json | undefined {
    return this.#json(
      join(this.dir, "totals", totalsName(mint, quote)),
      `zyrk export --totals ${mint}${quote ? ` --quote ${quote}` : ""}`,
    ) as Json | undefined;
  }

  /** Info of a mint saved by the export (`--totals`), or `undefined`. */
  info(mint: string): Json | undefined {
    return this.#json(
      join(this.dir, "info", infoName(mint)),
      `zyrk export --totals ${mint}`,
    ) as Json | undefined;
  }

  /** The error `tokenTotals` answered at export, or `undefined`. */
  totalsFailure(mint: string, quote: string | null): ReadFailure | undefined {
    return this.#failure(
      join("totals", totalsName(mint, quote)),
      `zyrk export --totals ${mint}${quote ? ` --quote ${quote}` : ""}`,
    );
  }

  /** The error `tokenInfo` answered at export, or `undefined`. */
  infoFailure(mint: string): ReadFailure | undefined {
    return this.#failure(
      join("info", infoName(mint)),
      `zyrk export --totals ${mint}`,
    );
  }

  /** The error a volume search page answered at export, or `undefined`. */
  volumeFailure(
    params: readonly (readonly [string, string])[],
  ): ReadFailure | undefined {
    return this.#failure(
      join("volume", `${volumeName(params)}.json`),
      "zyrk export --volume-search '<params>'",
    );
  }

  /** The answer `ctx.compute(plan)` gave at export (`zyrk export --compute`). */
  computeResult(plan: unknown): Json | undefined {
    const saved = this.#json(
      join(this.dir, "compute", `${computeName(plan)}.json`),
      "zyrk export --compute '<plan>'",
    ) as { result: Json } | undefined;
    return saved?.result;
  }

  /** The error `ctx.compute(plan)` answered at export, or `undefined`. */
  computeFailure(plan: unknown): ReadFailure | undefined {
    return this.#failure(
      join("compute", `${computeName(plan)}.json`),
      "zyrk export --compute '<plan>'",
    );
  }

  /** The answer `ctx.data.tokenSnapshots(query)` gave at export. */
  snapshotsResult(query: unknown): Json | undefined {
    const saved = this.#json(
      join(this.dir, "snapshots", `${computeName(query)}.json`),
      "zyrk export --snapshots '<query>'",
    ) as { result: Json } | undefined;
    return saved?.result;
  }

  /** The error `ctx.data.tokenSnapshots(query)` answered at export. */
  snapshotsFailure(query: unknown): ReadFailure | undefined {
    return this.#failure(
      join("snapshots", `${computeName(query)}.json`),
      "zyrk export --snapshots '<query>'",
    );
  }

  /** A volume search page saved by the export for exactly these parameters. */
  volumePage(params: readonly (readonly [string, string])[]): Json | undefined {
    const saved = this.#json(
      join(this.dir, "volume", `${volumeName(params)}.json`),
      "zyrk export --volume-search '<params>'",
    ) as { page: Json } | undefined;
    return saved?.page;
  }
}

/** JSON with object keys sorted at every level (the name of a plan). */
export function canonical(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(canonical).join(",")}]`;
  if (v !== null && typeof v === "object")
    return `{${Object.keys(v as object)
      .sort()
      .map(
        (k) =>
          `${JSON.stringify(k)}:${canonical((v as Record<string, unknown>)[k])}`,
      )
      .join(",")}}`;
  return JSON.stringify(v) ?? "null";
}

/** File name of a saved compute answer. */
export function computeName(plan: unknown) {
  return createHash("sha256")
    .update(canonical(plan))
    .digest("hex")
    .slice(0, 32);
}

export const totalsName = (mint: string, quote: string | null) =>
  quote ? `${mint}~${quote}.json` : `${mint}.json`;

export const infoName = (mint: string) => `${mint}.json`;

/** Parameters as the sandbox passes them (`[key, string value]`), sorted. */
export function volumeName(params: readonly (readonly [string, string])[]) {
  const canonical = JSON.stringify(
    [...params].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)),
  );
  return createHash("sha256").update(canonical).digest("hex").slice(0, 32);
}
