/**
 * Program of the end-to-end tests (`crates/funrun/tests/e2e.rs`), built with
 * the real SDK 0.2 build and run in the real sandbox.
 */
import { defineProgram, tradeId, type Json } from "@johannc-dev/zyrk";

type Args = Record<string, any>;

export default defineProgram({
  functions: {
    /** Reads a token in columns, hour by hour. */
    async count(ctx, args) {
      const { mint, sinceMs, untilMs, allowPartial } = args as Args;
      let hours = 0,
        trades = 0,
        tokenRaw = 0n,
        complete = true;
      let first: string | null = null,
        last: string | null = null;
      const sources: string[] = [];
      for await (const b of ctx.data.tokenTrades(mint, { sinceMs, untilMs, allowPartial })) {
        hours++;
        trades += b.length;
        complete &&= b.complete;
        sources.push(b.source);
        for (let i = 0; i < b.length; i++) tokenRaw += b.tokenRaw[i]!;
        if (b.length > 0) {
          first ??= tradeId(b, 0);
          last = tradeId(b, b.length - 1);
        }
      }
      return { hours, trades, tokenRaw: tokenRaw.toString(), complete, first, last, sources };
    },

    /** A chain of continuations: n, n+1, … until `until`. */
    async cont(ctx, args) {
      const { n, until } = args as Args;
      if (n < until) return ctx.jobs.continue({ n: n + 1, until });
      return { n, workflow: ctx.execution.workflow };
    },

    /**
     * Starts `k` children and waits for them; the first attempt then spins
     * so that the test can kill the sandbox and the parent is retried.
     */
    async parent(ctx, args) {
      const { k } = args as Args;
      const ids: string[] = [];
      for (let i = 0; i < k; i++) ids.push(await ctx.jobs.start({ function: "child", args: { i } }));
      const results = await ctx.jobs.wait(ids);
      if (ctx.execution.attempt === 1) {
        await ctx.state.set("parentWaiting", true);
        for (;;) {}
      }
      return { ids, attempt: ctx.execution.attempt, statuses: results.map((r) => r.status) };
    },
    async child(ctx, args) {
      const { i } = args as Args;
      const key = `runs${i}`;
      const runs = ((await ctx.state.get(key)) as number | null) ?? 0;
      await ctx.state.set(key, runs + 1);
      return i * 10;
    },
    async parentWaiting(ctx) {
      return ctx.state.get("parentWaiting");
    },

    /** Limits. */
    async spin() {
      for (;;) {}
    },
    async hog() {
      const keep: number[][] = [];
      for (;;) keep.push(new Array(1_000_000).fill(1));
    },
    async big() {
      return "x".repeat(200_000);
    },
    /** Busy for `ms`, to be cancelled. */
    async busy(ctx, args) {
      const until = Date.now() + ((args as Args).ms as number);
      let n = 0;
      while (Date.now() < until) n++;
      return n;
    },
    async echo(_ctx, args) {
      return args as Json;
    },

    /** `ctx.compute`: the trades of one token, counted natively. */
    async computeCount(ctx, args) {
      const { mint, sinceMs, untilMs } = args as Args;
      const r = await ctx.compute({
        range: { since: sinceMs, until: untilMs },
        tokens: [mint],
        allowPartial: true,
        measures: { n: { count: true } },
      });
      return { n: r.columns.n![0] as number };
    },

    /** Writes a `mb` MiB object (a byte pattern) and a JSON summary to storage. */
    async storagePut(ctx, args) {
      const { mb } = args as Args;
      const bytes = new Uint8Array(mb * 1024 * 1024);
      for (let i = 0; i < bytes.length; i++) bytes[i] = (i * 31) & 255;
      const head = await ctx.storage.short.put("cache/big", bytes, {
        contentType: "application/x-pattern",
        metadata: { mb: String(mb) },
      });
      await ctx.storage.long.putJSON("cache/summary", { mb, size: head.size });
      return { size: head.size, ttl: head.expiresAt - head.writtenAt, type: head.contentType };
    },
    /** Reads them back in another execution. */
    async storageGet(ctx) {
      const object = await ctx.storage.short.get("cache/big");
      if (object === null) return null;
      const bytes = object.body;
      let ok = true;
      for (let i = 0; i < bytes.length; i++) if (bytes[i] !== ((i * 31) & 255)) ok = false;
      const listed = await ctx.storage.short.list("cache/");
      return {
        size: bytes.length,
        ok,
        metadata: object.metadata,
        summary: await ctx.storage.long.getJSON("cache/summary"),
        keys: listed.map((o) => o.key),
        usage: (await ctx.storage.short.usage()).committedBytes,
        missing: await ctx.storage.long.get("cache/big"),
      };
    },
  },
});
