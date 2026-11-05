import { defineProgram } from "@johannc-dev/zyrk";
import { z } from "zod";

const walletInput = z.object({
  wallet: z.string(),
  sinceMs: z.number(),
  untilMs: z.number(),
  cursor: z.string().optional(),
  buys: z.number().int().nonnegative().default(0),
  sells: z.number().int().nonnegative().default(0),
});
const pageSchema = z.object({
  items: z.array(
    z.object({
      side: z.enum(["buy", "sell"]),
      quote: z.object({ mint: z.string(), raw: z.string() }),
    }),
  ),
  nextCursor: z.string().nullable(),
});
const eventInput = z.object({
  events: z.array(
    z.union([
      z.object({
        kind: z.literal("volume"),
        operation: z.object({
          trader: z.string().nullable(),
          time: z.object({ ms: z.number() }),
        }),
      }),
      z.object({ kind: z.literal("gap") }),
    ]),
  ),
});

export default defineProgram({
  stateVersion: 0,
  subscriptions: {
    volume: {
      function: "onEvents",
      trigger: {
        kind: "volume",
        thresholdRaw: "100000000000",
        quote: "So11111111111111111111111111111111111111112",
      },
      recovery: "replay",
      maxReplayEvents: 1000,
    },
  },
  functions: {
    async onEvents(ctx, args) {
      const input = eventInput.parse(args);
      const launched: string[] = [];
      for (const event of input.events) {
        if (event.kind === "gap") {
          await ctx.state.set("coverageWarning", true);
          continue;
        }
        const wallet = event.operation.trader;
        if (!wallet) continue;
        launched.push(
          await ctx.jobs.start({
            function: "analyzeWallet",
            onComplete: "onComplete",
            args: {
              wallet,
              sinceMs: event.operation.time.ms - 86400000,
              untilMs: event.operation.time.ms,
            },
          }),
        );
      }
      return { executions: launched };
    },
    async analyzeWallet(ctx, args) {
      const input = walletInput.parse(args);
      let { buys, sells } = input;
      const page = pageSchema.parse(
        await ctx.data.query({
          kind: "walletOperations",
          wallet: input.wallet,
          params: {
            since_ms: input.sinceMs,
            until_ms: input.untilMs,
            limit: 1000,
            ...(input.cursor ? { cursor: input.cursor } : {}),
          },
        }),
      );
      for (const trade of page.items) {
        if (trade.side === "buy") buys++;
        else sells++;
      }
      if (page.nextCursor)
        return ctx.jobs.continue({
          ...input,
          cursor: page.nextCursor,
          buys,
          sells,
        });
      await ctx.emit({
        kind: "walletAnalyzed",
        wallet: input.wallet,
        buys,
        sells,
      });
      return { wallet: input.wallet, buys, sells };
    },
    async onComplete(ctx, args) {
      const { executionId } = z.object({ executionId: z.string() }).parse(args);
      const outcome = z
        .object({ status: z.string() })
        .parse(await ctx.jobs.result(executionId));
      await ctx.state.set("lastAnalysis", {
        executionId,
        status: outcome.status,
      });
      return { executionId };
    },
  },
});
