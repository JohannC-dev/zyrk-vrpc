/**
 * A `volume` subscription: called when a token crosses 100 SOL of cumulative
 * volume since its creation. For each crossing it reads the last hour of the
 * token in columns, counts distinct buyers and publishes that with `ctx.emit`.
 *
 * What to do with a crossing (nothing, a backtest, an alert) is up to you.
 *
 *   zyrk deploy volume-watch examples/volume-subscription.ts
 *   # then follow the account stream: @johannc-dev/zyrk/stream
 */
import {
  defineProgram,
  HOUR_MS,
  isDelivery,
  Side,
  SOL_MINT,
} from "@johannc-dev/zyrk";

export default defineProgram({
  subscriptions: {
    crossings: {
      function: "onVolume",
      trigger: {
        kind: "volume",
        // 100 SOL in lamports.
        thresholdRaw: "100000000000",
        quote: SOL_MINT,
      },
      recovery: "replay",
      maxReplayEvents: 1000,
    },
  },
  functions: {
    async onVolume(ctx, args) {
      if (!isDelivery(args))
        throw new Error("Expected a subscription delivery");
      let handled = 0;
      for (const event of args.events) {
        if (event.kind === "gap") {
          // Events were lost (retention, replay cap…): note it, keep going.
          await ctx.state.set("lastGap", {
            reason: event.reason,
            at: Date.now(),
          });
          continue;
        }
        if (event.kind !== "volume") continue;
        const { mint, time } = event.operation;
        const buyers = new Set<string>();
        let buys = 0;
        for await (const batch of ctx.data.tokenTrades(mint, {
          sinceMs: time.ms - HOUR_MS,
          untilMs: time.ms + 1,
          side: "buy",
          allowPartial: true,
        })) {
          for (let i = 0; i < batch.length; i++) {
            if (batch.side[i] !== Side.buy) continue;
            buys++;
            // Dictionary indexes are per batch: keep the address, not the index.
            const trader = batch.trader[i]!;
            if (trader >= 0) buyers.add(batch.addresses[trader]!);
          }
        }
        await ctx.emit({
          kind: "volumeCrossed",
          mint,
          atMs: time.ms,
          lastHourBuys: buys,
          lastHourBuyers: buyers.size,
        });
        handled++;
      }
      return { handled };
    },
  },
});
