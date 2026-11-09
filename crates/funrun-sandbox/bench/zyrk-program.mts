// walletBacktest of zyrk as a funrun v2 program: the same compute as
// /tmp/zyrk-perf/bench/entry.mts (`fromColumns`), but the trades come from
// `ctx.data.walletTrades` / `ctx.data.tokenTrades`, hour by hour, as typed
// arrays filled by the sandbox. Built by `build.mjs` (needs a zyrk checkout).
import { analyzeHistory } from "zyrk/src/lib/research/analysis.js";
import { runBacktest } from "zyrk/src/lib/research/backtest.js";
import type { NormalizedTransaction } from "zyrk/src/lib/research/types.js";

const SOL = "So11111111111111111111111111111111111111112";
type Op = {
  id: string; mint: string; trader: string | null; protocol: "pumpfun" | "pumpswap"; side: "buy" | "sell";
  token: { amount: string }; quote: { mint: string; amount: string }; time: { ms: number }; order: { ord: string };
};

// One batch to the objects the zyrk code expects (as `opsOf` in the bench).
function opsOf(b: any, out: Op[]) {
  const a = b.addresses;
  for (let i = 0; i < b.length; i++) {
    const ord = `${b.hour}:${b.line[i]}:${b.op[i]}`;
    out.push({
      id: ord, mint: a[b.mint[i]], trader: b.trader[i] < 0 ? null : a[b.trader[i]],
      protocol: b.protocol[i] ? "pumpswap" : "pumpfun", side: b.side[i] ? "sell" : "buy",
      token: { amount: String(b.tokenAmount[i]) }, quote: { mint: a[b.quoteMint[i]], amount: String(b.quoteAmount[i]) },
      time: { ms: b.timeMs[i] }, order: { ord },
    });
  }
}

function compute(wallet: string, walletOps: Op[], markets: Op[][], untilMs: number, timings: Record<string, number>) {
  let mark = Date.now();
  const lap = (name: string) => { const now = Date.now(); timings[name] = now - mark; mark = now; };
  const keep = new Set([...new Set(walletOps.map((op) => op.mint))].slice(0, 60));
  const unique = [...new Map([...walletOps.filter((op) => keep.has(op.mint)), ...markets.flat()].map((op) => [op.id, op])).values()];
  const key = (op: Op) => op.order.ord.split(":").map(Number);
  unique.sort((a, b) => { const x = key(a), y = key(b); return x[0]! - y[0]! || x[1]! - y[1]! || x[2]! - y[2]! || a.time.ms - b.time.ms; });
  const created = new Map<string, number>();
  for (const op of unique) if (!created.has(op.mint) || op.time.ms < created.get(op.mint)!) created.set(op.mint, op.time.ms);
  const events: NormalizedTransaction[] = [];
  unique.forEach((op, order) => {
    if (!op.trader || op.quote.mint !== SOL) return;
    const quantity = Number(op.token.amount), notional = Number(op.quote.amount);
    if (!(quantity > 0 && notional > 0 && Number.isFinite(quantity) && Number.isFinite(notional))) return;
    events.push({ id: op.id, token: op.mint, wallet: op.trader, side: op.side, timestampMs: op.time.ms,
      timePrecision: "millisecond", order, earlyRankCoverage: "unknown", tokenCreatedAtMs: created.get(op.mint) ?? null,
      priceQuote: { amount: notional / quantity, currency: SOL }, tradeQuote: { amount: notional, currency: SOL },
      priceEur: (notional / quantity) * 100, execution: "success",
      entryMarket: op.protocol === "pumpfun" ? "pump-curve" : "pump-amm", dataSource: "bench" } as NormalizedTransaction);
  });
  lap("normalizeMs");
  const triage = analyzeHistory(events, { asOfMs: untilMs, targetWallets: [wallet] });
  const policy = triage.wallets[0]?.policy;
  lap("triageMs");
  const first = new Set<string>();
  const signals = policy?.eligible ? events.filter((e) => e.wallet === wallet && e.side === "buy" && !first.has(e.token) && first.add(e.token))
    .map((e) => ({ transactionId: e.id, token: e.token, policy: { ...policy, asOfMs: e.timestampMs! - 1 } })) : [];
  const backtest = signals.length ? runBacktest(events, signals as any, { name: "bench", entryExtraRate: 0, exitFeeRate: 0, slippageRate: 0, failedAttemptEur: 0 } as any,
    { stakeEur: 1, capitalEur: 1_000, latencyMs: 1000, endMs: untilMs } as any) : null;
  lap("backtestMs");
  return { events: events.length, signals: signals.length, trades: backtest?.trades.length ?? 0,
    realizedPnlEur: backtest?.realizedPnlEur ?? null, eligible: policy?.eligible ?? null };
}

export default {
  functions: {
    noop: async () => null,
    async walletBacktest(ctx: any, args: { wallet: string; sinceMs: number; untilMs: number }) {
      const { wallet, sinceMs, untilMs } = args;
      const timings: Record<string, number> = {};
      const t0 = Date.now();
      const walletOps: Op[] = [];
      for await (const b of ctx.data.walletTrades(wallet, { sinceMs, untilMs, allowPartial: true })) opsOf(b, walletOps);
      const markets: Op[][] = [];
      for (const mint of [...new Set(walletOps.map((op) => op.mint))].slice(0, 60)) {
        const ops: Op[] = [];
        for await (const b of ctx.data.tokenTrades(mint, { sinceMs, untilMs, allowPartial: true })) opsOf(b, ops);
        markets.push(ops);
      }
      timings.readMs = Date.now() - t0;
      const result = compute(wallet, walletOps, markets, untilMs, timings);
      timings.totalMs = Date.now() - t0;
      return { timings, result, walletOps: walletOps.length, marketOps: markets.reduce((n, m) => n + m.length, 0) };
    },
  },
};
