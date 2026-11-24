/**
 * Subscription replays from exported history, with the rules of the
 * service's replays, so that a local replay and a hosted one deliver
 * the same events:
 *
 * - order: hour file by hour file; within an hour, chain order
 *   `(slot, txIndex, eventIndex)` then provider order, a pool event after
 *   the trades of its line; without a known position, provider order and
 *   `orderFallback: true` on the event;
 * - one `publishSeq` per history item (1, 2, 3...), gaps included;
 * - gaps where history has holes (`retention`, `history_gap`, `not_sealed`,
 *   with `fromMs`/`toMs`), at their place;
 * - classification as live: `trade`, `poolEvent`, `volume` since creation
 *   (known only for tokens created in the window, lost at a gap or an hour
 *   with rejected operations), `volume` with `windowMs` (a window fires
 *   only once observed entirely, from 30 s after the start or a gap);
 *   `signalEligible` is always `true`, as in replays; trades a window
 *   cannot judge yet give one `window_not_observed` gap per run, as
 *   the service (a run ends at a fire, a quiet trade, a gap or
 *   the end of a source page of {@link SOURCE_PAGE} items).
 *
 * The rules are reproduced, not shared with the service. What a
 * history column cannot give is listed in {@link MISSING_OPERATION_FIELDS}.
 */
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { batchOf, decompressHour } from "./hourfile.js";
import {
  HOUR_MS,
  readId,
  type LocalData,
  type ReadMeta,
} from "./local-data.js";
import {
  MarketEvent,
  MarketFlag,
  NO_EVENT_INDEX,
  NO_TX_ID,
  NO_TX_INDEX,
  TxFlag,
  txFlagNames,
  OrderFlag,
  type HourBatch,
  type Subscription,
} from "./sdk.js";

/** The first 30 s after coverage starts are not trusted (as the service). */
export const LAG_MS = 30_000;
/** Events per delivery, as `delivery_batch` of the service. */
export const DELIVERY_BATCH = 32;
/** Largest `batchSize` of a replay of the service. */
export const REPLAY_MAX_BATCH = 1000;
/** History items per source page of the service's replays. */
export const SOURCE_PAGE = 500;

/**
 * Fields of the live operation JSON that exported
 * columns do not hold: absent from replayed operations.
 */
export const MISSING_OPERATION_FIELDS = [
  "prices (provider strings: read batch.price… instead)",
  "usdValue",
  "finality",
  "provenance",
  "market (the provider's raw object)",
] as const;

export interface PendingEvent {
  readonly event: Record<string, unknown>;
  /** Time of the event (a gap: its start). */
  readonly time: number;
  readonly gap: boolean;
}

export interface ReplayProgress {
  eventsRead: number;
  eventsDelivered: number;
  deliveries: number;
  gaps: number;
  orderFallbacks: number;
}

const ORDER_FLAG_NAMES = Object.entries(OrderFlag) as [string, number][];
const POOL_KINDS = new Map<number, string>(
  Object.entries(MarketEvent)
    .filter(([, v]) => v >= 1 && v <= 5)
    .map(([k, v]) => [v as number, k]),
);

/** Decimal string of a raw amount, as the live JSON writes it. */
export function formatRaw(raw: bigint, decimals: number): string {
  if (decimals === 0) return raw.toString();
  const s = raw.toString().padStart(decimals + 1, "0");
  const whole = s.slice(0, -decimals);
  const frac = s.slice(-decimals).replace(/0+$/, "");
  return frac ? `${whole}.${frac}` : whole;
}

const addressAt = (b: HourBatch, index: number | undefined) =>
  index === undefined || index < 0 ? null : (b.addresses[index] ?? null);
const orNull = (v: number | undefined) =>
  v === undefined || Number.isNaN(v) ? null : v;

/** Row `i` as the live publication shapes it (without {@link MISSING_OPERATION_FIELDS}). */
export function operationOf(b: HourBatch, i: number): Record<string, unknown> {
  const ord = `${b.hour}:${b.line[i]}:${b.op[i]}`;
  const o = b.order;
  const known = o !== undefined && o.txIndex[i] !== NO_TX_INDEX;
  const flags = o?.flags[i] ?? OrderFlag.unknownNotCovered;
  const t = b.tx;
  const txId = t?.id[i] ?? NO_TX_ID;
  const txKnown = txId !== NO_TX_ID;
  return {
    id: ord,
    mint: addressAt(b, b.mint[i]) ?? "",
    pool: addressAt(b, b.pool[i]),
    protocol:
      b.protocol[i] === 1
        ? "pumpswap"
        : b.protocol[i] === 2
          ? "meteora-dbc"
          : b.protocol[i] === 3
            ? "meteora-damm-v2"
            : "pumpfun",
    trader: addressAt(b, b.trader[i]),
    signature: b.signatures?.[i] ?? null,
    side: b.side[i] === 1 ? "sell" : "buy",
    token: {
      raw: b.tokenRaw[i]!.toString(),
      amount: formatRaw(b.tokenRaw[i]!, b.tokenDecimals[i]!),
      decimals: b.tokenDecimals[i]!,
    },
    quote: {
      mint: addressAt(b, b.quoteMint[i]) ?? "",
      raw: b.quoteRaw[i]!.toString(),
      amount: formatRaw(b.quoteRaw[i]!, b.quoteDecimals[i]!),
      decimals: b.quoteDecimals[i]!,
    },
    time: {
      ms: b.timeMs[i]!,
      precision: "provider_timestamp_ms",
      receivedMs: orNull(b.receivedMs[i]),
    },
    order: {
      slot: b.slot[i]!,
      ord,
      basis: "provider_hour_line_operation",
      txIndex: known ? o.txIndex[i]! : null,
      eventIndex:
        known && o.eventIndex[i] !== NO_EVENT_INDEX ? o.eventIndex[i]! : null,
      blockTimeMs: o ? orNull(o.blockTimeMs[i]) : null,
      flags: ORDER_FLAG_NAMES.filter(([, bit]) => (flags & bit) !== 0).map(
        ([name]) => name,
      ),
    },
    tx: {
      id: txKnown ? txId : null,
      index: txKnown ? t!.index[i]! : null,
      flags: txFlagNames(t?.flags[i] ?? TxFlag.unknown),
    },
    publishSeq: null,
    cumulativeQuoteRawAfter: null,
  };
}

/** A `withEvents` row as the live pool event. */
function poolEventOf(
  b: HourBatch,
  i: number,
  kind: string,
): Record<string, unknown> {
  const m = b.market!;
  const flags = m.flags[i]!;
  const reserves = (flags & MarketFlag.reserves) !== 0;
  // Each side alone, as the hosted pool events (`batchOf` gives the one-side
  // bits to older files).
  const vToken = (flags & MarketFlag.virtualTokenReserve) !== 0;
  const vQuote = (flags & MarketFlag.virtualQuoteReserve) !== 0;
  const op = operationOf(b, i);
  return {
    ...op,
    type: "poolEvent",
    kind,
    code: m.event[i]!,
    trader: kind === "add" || kind === "remove" ? op.trader : null,
    market: {
      tokenReserveRaw: reserves ? m.tokenReserve[i]!.toString() : null,
      quoteReserveRaw: reserves ? m.quoteReserve[i]!.toString() : null,
      virtualTokenReserveRaw: vToken
        ? m.virtualTokenReserve[i]!.toString()
        : null,
      virtualQuoteReserveRaw: vQuote
        ? m.virtualQuoteReserve[i]!.toString()
        : null,
      // With their sign, when the export holds them.
      ...(m.virtualTokenReserveSigned && m.virtualQuoteReserveSigned
        ? {
            virtualTokenReserveSignedRaw: signedSide(
              vToken,
              m.virtualTokenReserveSigned[i]!,
            ),
            virtualQuoteReserveSignedRaw: signedSide(
              vQuote,
              m.virtualQuoteReserveSigned[i]!,
            ),
          }
        : {}),
      signer: addressAt(b, m.signer[i]),
    },
  };
}

/** A signed virtual side: set when its flag is, or when negative. */
const signedSide = (flag: boolean, v: bigint): string | null =>
  flag || v < 0n ? v.toString() : null;

/** Rows of one hour file in replay order: chain position, then provider order. */
function hourRows(b: HourBatch, since: number, until: number): number[] {
  const rows: number[] = [];
  for (let i = 0; i < b.length; i++) {
    const t = b.timeMs[i]!;
    if (t >= since && t < until) rows.push(i);
  }
  const o = b.order;
  if (!o)
    return rows.sort((x, y) => b.line[x]! - b.line[y]! || b.op[x]! - b.op[y]!);
  // A pool event takes the position of its line's first trade (op 0), so
  // that it comes after the trades of its line, as published live.
  const lineFirst = new Map<number, number>();
  for (let i = 0; i < b.length; i++)
    if (b.side[i] !== 2) {
      const at = lineFirst.get(b.line[i]!);
      if (at === undefined || b.op[i]! < b.op[at]!)
        lineFirst.set(b.line[i]!, i);
    }
  const pos = (i: number) => {
    const j = b.side[i] === 2 ? (lineFirst.get(b.line[i]!) ?? i) : i;
    return [b.slot[j]!, o.txIndex[j]!, o.eventIndex[j]!] as const;
  };
  return rows.sort((x, y) => {
    const p = pos(x);
    const q = pos(y);
    return (
      p[0] - q[0] ||
      p[1] - q[1] ||
      p[2] - q[2] ||
      b.line[x]! - b.line[y]! ||
      b.op[x]! - b.op[y]!
    );
  });
}

/** The service's volume windows, for one replay (no pruning: a replay is bounded). */
class Windows {
  #covered: number | null = null;
  #series = new Map<
    string,
    { points: { time: number; seq: number; cum: bigint }[] }
  >();
  reset() {
    this.#series.clear();
    this.#covered = null;
  }
  push(key: string, time: number, seq: number, raw: bigint) {
    let s = this.#series.get(key);
    if (!s) this.#series.set(key, (s = { points: [] }));
    const last = s.points[s.points.length - 1];
    // Provider order is not time order: times are made monotonic per series.
    const t = Math.max(time, last?.time ?? 0, 0);
    s.points.push({ time: t, seq, cum: (last?.cum ?? 0n) + raw });
    this.#covered ??= t + LAG_MS;
  }
  lookup(key: string, seq: number, windowMs: number) {
    const s = this.#series.get(key);
    if (!s || this.#covered === null) return null;
    const i = s.points.findIndex((p) => p.seq === seq);
    if (i < 0) return null;
    const entry = s.points[i]!;
    const start = entry.time - windowMs;
    if (start < this.#covered) return null;
    let j = 0;
    while (j < s.points.length && s.points[j]!.time <= start) j++;
    const atStart = j === 0 ? 0n : s.points[j - 1]!.cum;
    const previous = i === 0 ? 0n : s.points[i - 1]!.cum;
    return { before: previous - atStart, after: entry.cum - atStart };
  }
}

const gapEvent = (reason: string, from: number, to: number, after: number) => ({
  kind: "gap",
  reason,
  fromMs: from,
  toMs: to,
  after,
});

/**
 * Every event a subscription receives over `[since, until)`, from the
 * export `meta` (a read of the trigger's token, or wallet), in delivery
 * order.
 */
export function replayEvents(
  data: LocalData,
  meta: ReadMeta,
  sub: Subscription,
  since: number,
  until: number,
  progress: ReplayProgress,
): PendingEvent[] {
  const t = sub.trigger;
  const out: PendingEvent[] = [];
  const cov = meta.coverage ?? {};
  const gaps: [number, number, string][] = [];
  const horizon = cov.retentionHorizonMs ?? 0;
  if (since < horizon)
    gaps.push([since, Math.min(horizon, until), "retention"]);
  for (const g of cov.gaps ?? []) {
    const from = Math.max(g.fromMs ?? since, since);
    const to = Math.min(g.toMs ?? until, until);
    if (from < to) gaps.push([from, to, "history_gap"]);
  }
  const sealed = cov.sealedUntilMs ?? Number.MAX_SAFE_INTEGER;
  if (sealed < until) gaps.push([Math.max(sealed, since), until, "not_sealed"]);
  gaps.sort((a, b) => a[0] - b[0] || a[1] - b[1] || (a[2] < b[2] ? -1 : 1));
  let seq = 0;
  const totals = new Map<string, { total: bigint; complete: boolean }>();
  const windows =
    t.kind === "volume" && t.windowMs !== undefined ? new Windows() : null;
  // The last item read (seq, time) and the run of trades whose window was
  // not observed, as the service tracks them.
  let lastItem: { seq: number; time: number } | null = null;
  let run: { first: number; missed: number } | null = null;
  const closeRun = () => {
    if (run && lastItem)
      out.push({
        event: {
          kind: "gap",
          reason: "window_not_observed",
          after: run.first - 1,
          resumeAfter: lastItem.seq,
          missed: run.missed,
        },
        time: lastItem.time,
        gap: true,
      });
    run = null;
  };
  const gapsUntil = (time: number) => {
    if (gaps.length && gaps[0]![0] <= time) closeRun();
    while (gaps.length && gaps[0]![0] <= time) {
      const [from, to, reason] = gaps.shift()!;
      out.push({
        event: gapEvent(reason, from, to, seq),
        time: from,
        gap: true,
      });
      // The next item is not `seq + 1`: the window index restarts, and
      // since-creation totals are no longer complete.
      seq++;
      windows?.reset();
      for (const v of totals.values()) v.complete = false;
      progress.gaps++;
    }
  };
  const id = readId(meta, meta.sinceMs, meta.untilMs);
  const first = Math.floor(since / HOUR_MS) - 1;
  const last = Math.floor((until - 1) / HOUR_MS) + 1;
  for (const hour of meta.hours) {
    if (hour < first || hour > last) continue;
    const b = batchOf(
      decompressHour(readFileSync(join(data.dir, "reads", id, `${hour}.zhb`))),
    );
    if (b.skipped > 0) for (const v of totals.values()) v.complete = false;
    for (const i of hourRows(b, since, until)) {
      const time = b.timeMs[i]!;
      gapsUntil(time);
      seq++;
      progress.eventsRead++;
      const event = b.side[i] === 2;
      const kind = event ? POOL_KINDS.get(b.market?.event[i] ?? 0) : undefined;
      if (event && !kind) continue; // fee distributions: history only
      const item = event ? poolEventOf(b, i, kind!) : operationOf(b, i);
      item.publishSeq = seq;
      const fallback = (item.order as { txIndex: unknown }).txIndex === null;
      const mint = item.mint as string;
      const quote = (item.quote as { mint: string }).mint;
      if (!event) {
        const key = `${mint}/${quote}`;
        const create =
          b.market !== undefined &&
          (b.market.flags[i]! & MarketFlag.creatorInitialBuy) !== 0;
        if (create && !totals.has(key))
          totals.set(key, { total: 0n, complete: true });
        const v = totals.get(key);
        if (v) v.total += b.quoteRaw[i]!;
        item.cumulativeQuoteRawAfter = v ? v.total.toString() : null;
        item.sinceCreationComplete = v?.complete ?? false;
        item.signalEligible = true;
        windows?.push(key, time, seq, b.quoteRaw[i]!);
      }
      const classified: Record<string, unknown>[] = [];
      if (t.kind === "poolEvent") {
        if (
          event &&
          (!t.mint || t.mint === mint) &&
          (!t.events || (t.events as readonly string[]).includes(kind!))
        )
          classified.push({ kind: "poolEvent", event: item });
      } else if (!event && t.kind === "trade") {
        if (
          (!t.mint || t.mint === mint) &&
          (!t.wallet || t.wallet === item.trader)
        )
          classified.push({ kind: "trade", operation: item });
      } else if (!event && t.kind === "volume") {
        const threshold = BigInt(t.thresholdRaw);
        if ((!t.mint || t.mint === mint) && (!t.quote || t.quote === quote)) {
          if (t.windowMs === undefined) {
            const total =
              item.cumulativeQuoteRawAfter === null
                ? null
                : BigInt(item.cumulativeQuoteRawAfter as string);
            const amount = b.quoteRaw[i]!;
            if (
              total !== null &&
              item.sinceCreationComplete === true &&
              total < threshold + amount &&
              threshold <= total
            )
              classified.push({ kind: "volume", operation: item });
          } else {
            const w = windows!.lookup(`${mint}/${quote}`, seq, t.windowMs);
            if (!w) {
              run ??= { first: seq, missed: 0 };
              run.missed++;
            } else {
              closeRun();
              if (w.before < threshold && threshold <= w.after)
                classified.push({
                  kind: "volume",
                  operation: item,
                  windowMs: t.windowMs,
                  windowQuoteRaw: w.after.toString(),
                });
            }
          }
        }
      }
      for (const e of classified) {
        if (fallback) {
          e.orderFallback = true;
          progress.orderFallbacks++;
        }
        out.push({ event: e, time, gap: false });
      }
      lastItem = { seq, time };
      // The service classifies page by page: a run ends with its page.
      if (progress.eventsRead % SOURCE_PAGE === 0) closeRun();
    }
  }
  closeRun();
  gapsUntil(Number.MAX_SAFE_INTEGER);
  return out;
}

/** `interval`: ticks on the simulated clock, no history read, no gap. */
export function intervalEvents(
  everyMs: number,
  since: number,
  until: number,
): PendingEvent[] {
  const out: PendingEvent[] = [];
  for (let at = since; at < until; at += everyMs)
    out.push({
      event: { kind: "interval", scheduledAt: at },
      time: at,
      gap: false,
    });
  return out;
}
