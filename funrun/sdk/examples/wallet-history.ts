/**
 * Reads the history of a wallet in columns and summarizes it per token:
 * number of buys and sells, quote amounts, first and last trade.
 *
 * It only counts. What to conclude from it is the program author's business.
 *
 *   zyrk deploy wallet-history examples/wallet-history.ts
 *   zyrk run wallet-history summarize '{"wallet":"<address>","days":7}'
 */
import {
  defineProgram,
  isSdkError,
  mintOf,
  quoteMintOf,
  Side,
  SOL_MINT,
  tradeId,
  type Json,
} from "@johannc-dev/zyrk";

interface TokenSummary {
  buys: number;
  sells: number;
  quoteBought: number;
  quoteSold: number;
  firstTradeId: string;
  lastTradeId: string;
}

function parseArgs(args: Json) {
  if (typeof args !== "object" || args === null || Array.isArray(args))
    throw new Error("Expected { wallet, days? }");
  const {
    wallet,
    days = 7,
    untilMs = Date.now(),
  } = args as Record<string, Json>;
  if (typeof wallet !== "string") throw new Error("wallet must be a string");
  if (typeof days !== "number" || days <= 0 || days > 31)
    throw new Error("days must be between 0 and 31");
  if (typeof untilMs !== "number") throw new Error("untilMs must be a number");
  return { wallet, sinceMs: untilMs - days * 86_400_000, untilMs };
}

export default defineProgram({
  functions: {
    async summarize(ctx, args) {
      const { wallet, sinceMs, untilMs } = parseArgs(args);
      const tokens = new Map<string, TokenSummary>();
      let hours = 0,
        trades = 0,
        incompleteHours = 0;
      try {
        for await (const batch of ctx.data.walletTrades(wallet, {
          sinceMs,
          untilMs,
          allowPartial: true,
        })) {
          hours++;
          trades += batch.length;
          if (!batch.complete) incompleteHours++;
          // Columns: read the typed arrays directly, no object per trade.
          for (let i = 0; i < batch.length; i++) {
            if (quoteMintOf(batch, i) !== SOL_MINT) continue;
            const mint = mintOf(batch, i);
            const id = tradeId(batch, i);
            let summary = tokens.get(mint);
            if (!summary) {
              summary = {
                buys: 0,
                sells: 0,
                quoteBought: 0,
                quoteSold: 0,
                firstTradeId: id,
                lastTradeId: id,
              };
              tokens.set(mint, summary);
            }
            if (batch.side[i] === Side.buy) {
              summary.buys++;
              summary.quoteBought += batch.quoteAmount[i]!;
            } else {
              summary.sells++;
              summary.quoteSold += batch.quoteAmount[i]!;
            }
            summary.lastTradeId = id;
          }
        }
      } catch (error) {
        // A stable code: retry later instead of failing the whole run.
        if (isSdkError(error, "history_preparing"))
          return { retryAfterMs: error.retryAfterMs ?? 60_000 };
        throw error;
      }
      const top = [...tokens]
        .sort((a, b) => b[1].buys + b[1].sells - (a[1].buys + a[1].sells))
        .slice(0, 50)
        .map(([mint, s]) => ({ mint, ...s }));
      return {
        wallet,
        sinceMs,
        untilMs,
        hours,
        trades,
        incompleteHours,
        tokens: top,
      };
    },
  },
});
