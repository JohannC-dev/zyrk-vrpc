/**
 * A parameter grid run in parallel: `grid` starts one job per cell with
 * `ctx.jobs.start`, waits for all of them with `ctx.jobs.wait`, and gathers
 * the results.
 *
 * The rule replayed by `cell` (enter on the first trade of the window, leave
 * at a take-profit, a stop-loss or the end) is a placeholder to show the
 * mechanics. It is not a recommended strategy: write your own.
 *
 *   zyrk deploy grid examples/backtest-grid.ts
 *   zyrk run grid grid '{"mint":"<mint>","sinceMs":…,"untilMs":…}'
 */
import {
  defineProgram,
  isFinal,
  SOL_MINT,
  quoteMintOf,
  tradeId,
  type Json,
} from "@johannc-dev/zyrk";

interface Window {
  mint: string;
  sinceMs: number;
  untilMs: number;
}
interface Cell extends Window {
  takeProfit: number;
  stopLoss: number;
}

function window(args: Json): Window {
  const { mint, sinceMs, untilMs } = (args ?? {}) as Record<string, Json>;
  if (
    typeof mint !== "string" ||
    typeof sinceMs !== "number" ||
    typeof untilMs !== "number"
  )
    throw new Error("Expected { mint, sinceMs, untilMs }");
  return { mint, sinceMs, untilMs };
}

const TAKE_PROFITS = [0.1, 0.2, 0.5];
const STOP_LOSSES = [0.05, 0.1, 0.2];

export default defineProgram({
  functions: {
    async grid(ctx, args) {
      const base = window(args);
      // 9 cells: within the 32 children of one execution. The account runs
      // 8 executions at once (this one included); the rest queue.
      const cells: Cell[] = TAKE_PROFITS.flatMap((takeProfit) =>
        STOP_LOSSES.map((stopLoss) => ({ ...base, takeProfit, stopLoss })),
      );
      const ids: string[] = [];
      for (const cell of cells)
        ids.push(await ctx.jobs.start({ function: "cell", args: { ...cell } }));
      // Waiting costs no CPU, but counts in the 60 s wall time.
      const results = await ctx.jobs.wait(ids, { timeoutMs: 50_000 });
      return results.map((r, i) => ({
        takeProfit: cells[i]!.takeProfit,
        stopLoss: cells[i]!.stopLoss,
        status: r.status,
        ...(r.status === "succeeded" ? { outcome: r.result } : {}),
        ...(r.status === "failed" ? { error: r.error.code } : {}),
        ...(isFinal(r) ? {} : { pending: true }),
      }));
    },

    async cell(ctx, args) {
      const { mint, sinceMs, untilMs, takeProfit, stopLoss } =
        args as unknown as Cell;
      let entry: { price: number; id: string } | null = null;
      for await (const batch of ctx.data.tokenTrades(mint, {
        sinceMs,
        untilMs,
      })) {
        for (let i = 0; i < batch.length; i++) {
          if (quoteMintOf(batch, i) !== SOL_MINT) continue;
          const tokens = batch.tokenAmount[i]!;
          if (!(tokens > 0)) continue;
          // Average execution price of the trade, in SOL per token.
          const price = batch.quoteAmount[i]! / tokens;
          if (!entry) {
            entry = { price, id: tradeId(batch, i) };
            continue;
          }
          const change = price / entry.price - 1;
          if (change >= takeProfit || change <= -stopLoss)
            return {
              entryId: entry.id,
              exitId: tradeId(batch, i),
              exit: change >= takeProfit ? "takeProfit" : "stopLoss",
              change,
            };
        }
      }
      return entry ? { entryId: entry.id, exit: "end" } : { exit: "noTrade" };
    },
  },
});
