/**
 * The `walletBacktest` workload: one wallet over 7 days, its buys plus the
 * trades of its first 60 tokens, then dedupe, provider-order sort,
 * normalization, triage and a copy backtest (engine: `./engine.ts`, a
 * minimal stand-in, see there).
 *
 * Two inputs, same computation:
 * - `fromJson`: pages of JSON text, parsed and validated with zod, as an
 *   SDK 0.1 program received them (`ctx.data.pages`);
 * - the default export: an SDK 0.2 program reading `ctx.data.walletTrades`
 *   and `ctx.data.tokenTrades` hour by hour, straight from the columns.
 */
import { z } from "zod";
import {
  defineProgram,
  mintOf,
  quoteMintOf,
  Side,
  SOL_MINT,
  tradeId,
  traderOf,
  Protocol,
  type HourBatch,
  type Json,
} from "../sdk/src/sdk.ts";
import { backtest, triage, type Event } from "./engine.ts";

/** What the computation needs of a trade, whatever its source. */
interface Op {
  id: string;
  mint: string;
  trader: string | null;
  side: "buy" | "sell";
  pumpswap: boolean;
  quoteMint: string;
  tokenAmount: number;
  quoteAmount: number;
  timeMs: number;
  /** `[hour, line, op]`; `null` when the provider gave no order. */
  ord: [number, number, number] | null;
}

type Timings = Record<string, number>;

function compute(
  wallet: string,
  walletOps: Op[],
  markets: Op[][],
  untilMs: number,
  timings: Timings,
) {
  let mark = Date.now();
  const lap = (name: string) => {
    const now = Date.now();
    timings[name] = now - mark;
    mark = now;
  };
  const tokens = new Set(
    [...new Set(walletOps.map((op) => op.mint))].slice(0, 60),
  );
  const unique = [
    ...new Map(
      [...walletOps.filter((op) => tokens.has(op.mint)), ...markets.flat()].map(
        (op) => [op.id, op],
      ),
    ).values(),
  ];
  const key = (op: Op) => op.ord ?? [Infinity, 0, 0];
  unique.sort((a, b) => {
    const x = key(a),
      y = key(b);
    return x[0] - y[0] || x[1] - y[1] || x[2] - y[2] || a.timeMs - b.timeMs;
  });
  const events: Event[] = [];
  unique.forEach((op, order) => {
    if (!op.trader || op.quoteMint !== SOL_MINT) return;
    const q = op.tokenAmount,
      n = op.quoteAmount;
    if (!(q > 0 && n > 0 && Number.isFinite(q) && Number.isFinite(n))) return;
    events.push({
      id: op.id,
      token: op.mint,
      wallet: op.trader,
      side: op.side,
      timestampMs: op.timeMs,
      order,
      price: n / q,
    });
  });
  lap("normalizeMs");
  const policy = triage(events, wallet, untilMs);
  lap("triageMs");
  const first = new Set<string>();
  const signals = policy.eligible
    ? events
        .filter(
          (e) =>
            e.wallet === wallet &&
            e.side === "buy" &&
            !first.has(e.token) &&
            first.add(e.token),
        )
        .map((e) => ({ id: e.id, token: e.token, atMs: e.timestampMs }))
    : [];
  const result = signals.length
    ? backtest(events, signals, policy, 1000, untilMs)
    : null;
  lap("backtestMs");
  return {
    events: events.length,
    signals: signals.length,
    trades: result?.trades ?? 0,
    realizedPnl: result ? Math.round(result.realizedPnl * 1e9) / 1e9 : null,
    eligible: policy.eligible,
  };
}

// ------------------------------------------------------------- 0.1: JSON --

const operation = z.object({
  id: z.string(),
  mint: z.string(),
  trader: z.string().nullable(),
  protocol: z.enum(["pumpfun", "pumpswap"]),
  side: z.enum(["buy", "sell"]),
  token: z.object({ amount: z.string() }),
  quote: z.object({ mint: z.string(), amount: z.string() }),
  time: z.object({ ms: z.number(), precision: z.string() }),
  order: z.object({ ord: z.string() }).nullish(),
});
const page = z.object({
  items: z.array(operation),
  nextCursor: z.string().nullable(),
  coverage: z.object({ complete: z.boolean() }).passthrough(),
});

const fromOperation = (o: z.infer<typeof operation>): Op => ({
  // Ids differ between formats (sha256 in JSON, "hour:line:op" in columns):
  // use the provider order in both, so dedupe is identical.
  id: o.order?.ord ?? o.id,
  mint: o.mint,
  trader: o.trader,
  side: o.side,
  pumpswap: o.protocol === "pumpswap",
  quoteMint: o.quote.mint,
  tokenAmount: Number(o.token.amount),
  quoteAmount: Number(o.quote.amount),
  timeMs: o.time.ms,
  ord: o.order
    ? (o.order.ord.split(":").map(Number) as [number, number, number])
    : null,
});

export function fromJson(
  wallet: string,
  untilMs: number,
  walletPages: string[],
  marketPages: string[],
) {
  const timings: Timings = {};
  const t0 = Date.now();
  const walletOps = walletPages.flatMap((t) =>
    page.parse(JSON.parse(t)).items.map(fromOperation),
  );
  const markets = marketPages.map((t) =>
    page.parse(JSON.parse(t)).items.map(fromOperation),
  );
  timings.decodeMs = Date.now() - t0;
  const result = compute(wallet, walletOps, markets, untilMs, timings);
  timings.totalMs = Date.now() - t0;
  return { timings, result };
}

// ---------------------------------------------------------- 0.2: columns --

function opsOf(batch: HourBatch, out: Op[]) {
  for (let i = 0; i < batch.length; i++)
    out.push({
      id: tradeId(batch, i),
      mint: mintOf(batch, i),
      trader: traderOf(batch, i),
      side: batch.side[i] === Side.sell ? "sell" : "buy",
      pumpswap: batch.protocol[i] === Protocol.pumpswap,
      quoteMint: quoteMintOf(batch, i),
      tokenAmount: batch.tokenAmount[i]!,
      quoteAmount: batch.quoteAmount[i]!,
      timeMs: batch.timeMs[i]!,
      ord: [batch.hour, batch.line[i]!, batch.op[i]!],
    });
}

export default defineProgram({
  functions: {
    async walletBacktest(ctx, args) {
      const { wallet, sinceMs, untilMs } = args as {
        wallet: string;
        sinceMs: number;
        untilMs: number;
      };
      const timings: Timings = {};
      const t0 = Date.now();
      const window = { sinceMs, untilMs, allowPartial: true };
      const walletOps: Op[] = [];
      for await (const batch of ctx.data.walletTrades(wallet, {
        ...window,
        side: "buy",
      }))
        opsOf(batch, walletOps);
      const tokens = [...new Set(walletOps.map((op) => op.mint))].slice(0, 60);
      const markets: Op[][] = [];
      for (const mint of tokens) {
        const ops: Op[] = [];
        for await (const batch of ctx.data.tokenTrades(mint, window))
          opsOf(batch, ops);
        markets.push(ops);
      }
      timings.decodeMs = Date.now() - t0;
      const result = compute(wallet, walletOps, markets, untilMs, timings);
      timings.totalMs = Date.now() - t0;
      return { timings, result } as unknown as Json;
    },
  },
});
