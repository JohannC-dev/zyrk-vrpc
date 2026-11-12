/**
 * Program of `examples/fresh_isolates_bench.rs` (docs/research/fresh-isolates.md):
 * one function per workload shape. Built with the real SDK build by
 * `bench/build-fresh.mjs`.
 */
import { defineProgram, type Json } from "@johannc-dev/zyrk";

type Args = Record<string, any>;

export default defineProgram({
  functions: {
    /** Context start only. */
    async noop() {
      return 1;
    },

    /**
     * (a) A delivery handler (`onTrade` style): a few events, a few hundred
     * µs of JS, one state read and one write.
     */
    async onTrade(ctx, args) {
      const { events } = args as Args;
      let notional = 0,
        tokens = 0,
        buys = 0;
      const byTrader = new Map<string, number>();
      for (const e of events) {
        notional += e.price * e.amount;
        tokens += e.amount;
        if (e.side === "buy") buys++;
        byTrader.set(e.trader, (byTrader.get(e.trader) ?? 0) + e.amount);
      }
      let top = "",
        topAmount = -1;
      for (const [trader, amount] of byTrader)
        if (amount > topAmount) [top, topAmount] = [trader, amount];
      const prev = ((await ctx.state.get("vwap")) as Args | null) ?? { notional: 0, tokens: 0 };
      const next = { notional: prev.notional + notional, tokens: prev.tokens + tokens };
      await ctx.state.set("vwap", next);
      return { n: events.length, buys, top, vwap: next.notional / Math.max(next.tokens, 1e-9) };
    },

    /**
     * (b) A medium job: column loops over a few hours of a token (VWAP,
     * one-minute candles, distinct traders, EMA crossings, drawdown).
     */
    async scan(ctx, args) {
      const { mint, sinceMs, untilMs, passes = 1, keepObjects = false } = args as Args;
      // Rows as objects, kept to the end (what many backtests do): old-generation garbage afterwards.
      const kept: { t: number; p: number; v: number; trader: number }[] = [];
      let rows = 0,
        notional = 0,
        volume = 0,
        crossings = 0,
        maxDrawdown = 0;
      const traders = new Set<number>();
      const candles = new Map<number, { o: number; h: number; l: number; c: number; v: number }>();
      for await (const b of ctx.data.tokenTrades(mint, { sinceMs, untilMs })) {
        const n = b.length;
        rows += n;
        for (let pass = 0; pass < passes; pass++) {
          let fast = 0,
            slow = 0,
            peak = 0,
            above = false;
          for (let i = 0; i < n; i++) {
            const tokens = b.tokenAmount[i]!;
            const quote = b.quoteAmount[i]!;
            if (!(tokens > 0)) continue;
            const price = quote / tokens;
            notional += quote;
            volume += tokens;
            fast = fast === 0 ? price : fast + 0.2 * (price - fast);
            slow = slow === 0 ? price : slow + 0.02 * (price - slow);
            const now = fast > slow;
            if (now !== above) crossings++;
            above = now;
            if (price > peak) peak = price;
            const dd = peak > 0 ? 1 - price / peak : 0;
            if (dd > maxDrawdown) maxDrawdown = dd;
          }
        }
        if (keepObjects)
          for (let i = 0; i < n; i++)
            kept.push({
              t: b.timeMs[i]!,
              p: b.quoteAmount[i]! / b.tokenAmount[i]!,
              v: b.tokenAmount[i]!,
              trader: b.trader[i]!,
            });
        for (let i = 0; i < n; i++) {
          traders.add(b.trader[i]! + b.hour * 1_000_000);
          const minute = Math.floor(b.timeMs[i]! / 60_000);
          const tokens = b.tokenAmount[i]!;
          const price = tokens > 0 ? b.quoteAmount[i]! / tokens : 0;
          const c = candles.get(minute);
          if (!c) candles.set(minute, { o: price, h: price, l: price, c: price, v: tokens });
          else {
            if (price > c.h) c.h = price;
            if (price < c.l) c.l = price;
            c.c = price;
            c.v += tokens;
          }
        }
      }
      let up = 0;
      for (const c of candles.values()) if (c.c >= c.o) up++;
      return {
        rows,
        vwap: notional / Math.max(volume, 1e-9),
        traders: traders.size,
        candles: candles.size,
        up,
        crossings,
        maxDrawdown,
        kept: kept.length,
      };
    },

    /**
     * (c) A workflow driver: rounds of `k` children (`scan` on one hour),
     * started one by one and waited for, then aggregated.
     */
    async driver(ctx, args) {
      const { rounds, k, mint, sinceMs } = args as Args;
      let total = 0;
      const statuses: Record<string, number> = {};
      for (let r = 0; r < rounds; r++) {
        const ids: string[] = [];
        for (let i = 0; i < k; i++) {
          const child: Json = { mint, sinceMs, untilMs: sinceMs + 3_600_000, passes: 1 };
          ids.push(await ctx.jobs.start({ function: "scan", args: child }));
        }
        const results = await ctx.jobs.wait(ids);
        for (const res of results) {
          statuses[res.status] = (statuses[res.status] ?? 0) + 1;
          if (res.status === "succeeded") total += ((res.result as Args).rows as number) ?? 0;
        }
      }
      return { total, statuses };
    },

    /** Semantics probes (see the report). */
    async probe() {
      const g = globalThis as Args;
      g.__probeCount = (g.__probeCount ?? 0) + 1;
      return {
        random: Math.random(),
        hasWeakRef: typeof WeakRef,
        hasFinalizationRegistry: typeof g.FinalizationRegistry,
        hasAtomics: typeof Atomics,
        count: g.__probeCount,
        moduleRandom: g.__moduleRandom,
        moduleTime: g.__moduleTime,
        now: Date.now(),
      };
    },
  },
});

// Top-level state of the bundle, as a library would have: in `snap-full` it
// is frozen at snapshot (deploy) time.
(globalThis as Args).__moduleRandom = Math.random();
(globalThis as Args).__moduleTime = Date.now();
