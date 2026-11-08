/**
 * A MINIMAL STAND-IN for zyrk's research engine (`analyzeHistory` +
 * `runBacktest` of the zyrk repo), so this benchmark runs without that repo.
 *
 * It has the same shape of work (sort the history, pair each first buy of the
 * wallet with its first later sell, scan the market between them, derive
 * TP/SL/max-hold, replay copies with a delay) but none of zyrk's rules on
 * coverage, costs, budgets, curves or groups. Its numbers are NOT zyrk's and
 * it is NOT a strategy: it exists to give the runtime realistic CPU work.
 */

export interface Event {
  id: string;
  token: string;
  wallet: string;
  side: "buy" | "sell";
  timestampMs: number;
  /** Position in provider order. */
  order: number;
  /** Quote per token. */
  price: number;
}

export interface Policy {
  eligible: boolean;
  sampleSize: number;
  takeProfit: number | null;
  stopLoss: number | null;
  maxHoldMs: number | null;
}

const median = (values: number[]): number | null => {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2
    ? sorted[mid]!
    : (sorted[mid - 1]! + sorted[mid]!) / 2;
};
const clamp = (x: number, lo: number, hi: number) =>
  Math.min(hi, Math.max(lo, x));

/** Learns exit parameters from the wallet's own completed round trips. */
export function triage(
  events: readonly Event[],
  wallet: string,
  asOfMs: number,
  minSample = 5,
): Policy {
  const history = events
    .filter((e) => e.timestampMs < asOfMs)
    .sort((a, b) => a.timestampMs - b.timestampMs || a.order - b.order);
  const market = new Map<string, Event[]>();
  const firstBuy = new Map<string, Event>();
  const sells = new Map<string, Event[]>();
  for (const e of history) {
    const m = market.get(e.token) ?? [];
    m.push(e);
    market.set(e.token, m);
    if (e.wallet !== wallet) continue;
    if (e.side === "buy") {
      if (!firstBuy.has(e.token)) firstBuy.set(e.token, e);
    } else {
      const s = sells.get(e.token) ?? [];
      s.push(e);
      sells.set(e.token, s);
    }
  }
  const returns: number[] = [],
    holds: number[] = [],
    ups: number[] = [],
    downs: number[] = [];
  for (const [token, buy] of firstBuy) {
    const sell = sells.get(token)?.find((s) => s.order > buy.order);
    if (!sell) continue;
    returns.push(sell.price / buy.price - 1);
    holds.push(sell.timestampMs - buy.timestampMs);
    let up = 0,
      down = 0;
    for (const q of market.get(token) ?? []) {
      if (q.order <= buy.order || q.order > sell.order) continue;
      const change = q.price / buy.price - 1;
      up = Math.max(up, change);
      down = Math.max(down, -change);
    }
    if (up > 0) ups.push(up);
    if (down > 0) downs.push(down);
  }
  const eligible = returns.length >= minSample;
  holds.sort((a, b) => a - b);
  return {
    eligible,
    sampleSize: returns.length,
    takeProfit: eligible
      ? ups.length >= 2
        ? clamp(median(ups)! * 0.75, 0.02, 0.5)
        : 0.2
      : null,
    stopLoss: eligible
      ? downs.length >= 2
        ? clamp(median(downs)!, 0.02, 0.2)
        : 0.2
      : null,
    maxHoldMs: eligible
      ? Math.max(1000, holds[Math.floor((holds.length - 1) * 0.25)]!)
      : null,
  };
}

export interface Signal {
  id: string;
  token: string;
  atMs: number;
}
export interface BacktestResult {
  trades: number;
  realizedPnl: number;
  open: number;
}

/**
 * Replays copies of `signals`: enter on the first quote of the token at least
 * `latencyMs` after the signal, request an exit at TP/SL/max-hold and fill it
 * on the first quote `latencyMs` later. One position per token. Stake 1.
 */
export function backtest(
  events: readonly Event[],
  signals: readonly Signal[],
  policy: Policy,
  latencyMs: number,
  endMs: number,
): BacktestResult {
  const sorted = [...events].sort(
    (a, b) => a.timestampMs - b.timestampMs || a.order - b.order,
  );
  const pending = new Map(signals.map((s) => [s.token, s]));
  type Position = {
    entry: number | null;
    entryAt: number;
    requestedAt: number;
    exitAt: number | null;
  };
  const open = new Map<string, Position>();
  const result: BacktestResult = { trades: 0, realizedPnl: 0, open: 0 };
  for (const e of sorted) {
    if (e.timestampMs > endMs) break;
    const signal = pending.get(e.token);
    if (signal && e.id === signal.id) {
      open.set(e.token, {
        entry: null,
        entryAt: 0,
        requestedAt: e.timestampMs,
        exitAt: null,
      });
      pending.delete(e.token);
      continue;
    }
    const p = open.get(e.token);
    if (!p) continue;
    if (p.entry === null) {
      if (e.timestampMs >= p.requestedAt + latencyMs) {
        p.entry = e.price;
        p.entryAt = e.timestampMs;
        result.trades++;
      }
      continue;
    }
    if (p.exitAt !== null) {
      if (e.timestampMs >= p.exitAt + latencyMs) {
        result.realizedPnl += e.price / p.entry - 1;
        open.delete(e.token);
      }
      continue;
    }
    const change = e.price / p.entry - 1;
    if (
      change >= policy.takeProfit! ||
      change <= -policy.stopLoss! ||
      e.timestampMs - p.entryAt >= policy.maxHoldMs!
    )
      p.exitAt = e.timestampMs;
  }
  result.open = open.size;
  return result;
}
