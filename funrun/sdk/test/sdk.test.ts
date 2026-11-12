/** Guest helpers and the type contract of the 0.2 `Context`. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import { Effect, Exit, Schema } from "effect";
import { Subscription } from "../dist/contracts.js";
import {
  addressAt,
  addressIndex,
  compareChainOrder,
  compareTradeIds,
  defineProgram,
  deliveryNow,
  isCompletion,
  isDelivery,
  isFinal,
  isSdkError,
  mintOf,
  operationTradeId,
  parseTradeId,
  poolOf,
  priceFactor,
  protocolOf,
  SDK_MARKER,
  sideOf,
  tradeAt,
  tradeId,
  traderOf,
  type MarketOperation,
} from "../dist/sdk.js";
import { typecheck } from "../dist/build.js";
import { accountLimits, execLimits, MAX_BUNDLE_BYTES } from "../dist/limits.js";
import { makeBatch, project, SOL } from "./helpers.ts";

const MINT = "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump";
const WALLET = "HpKUzxQetUfbEMRRt96HfGZ5w1MjqYaQkhZaLyxDooDW";

const batch = makeBatch(498192, [
  {
    line: 7,
    op: 0,
    timeMs: 1,
    side: "buy",
    mint: MINT,
    trader: WALLET,
    tokenAmount: 100,
    quoteAmount: 2,
  },
  {
    line: 7,
    op: 1,
    timeMs: 2,
    side: "sell",
    mint: MINT,
    trader: null,
    tokenAmount: 50,
    quoteAmount: 1.5,
  },
]);

test("trade ids are hour:line:op and sort in provider order", () => {
  assert.equal(tradeId(batch, 0), "498192:7:0");
  assert.equal(tradeId(batch, 1), "498192:7:1");
  assert.deepEqual(parseTradeId("498192:7:1"), {
    hour: 498192,
    line: 7,
    op: 1,
  });
  assert.throws(() => parseTradeId("36d9c729ccfb02f5"), RangeError);
  const ids = ["2:0:0", "1:10:0", "1:9:3", "1:9:2"];
  assert.deepEqual(ids.sort(compareTradeIds), [
    "1:9:2",
    "1:9:3",
    "1:10:0",
    "2:0:0",
  ]);
});

test("address helpers read the batch dictionary", () => {
  assert.equal(mintOf(batch, 0), MINT);
  assert.equal(traderOf(batch, 0), WALLET);
  assert.equal(traderOf(batch, 1), null);
  assert.equal(poolOf(batch, 0), null);
  assert.equal(addressAt(batch, -1), null);
  assert.equal(addressIndex(batch, WALLET), batch.trader[0]);
  assert.equal(addressIndex(batch, "nope"), -1);
  assert.equal(sideOf(batch, 1), "sell");
  assert.equal(protocolOf(batch, 0), "pumpfun");
});

test("tradeAt materializes one row, NaN becomes null", () => {
  const t = tradeAt(batch, 0);
  assert.equal(t.id, "498192:7:0");
  assert.equal(t.quoteMint, SOL);
  assert.equal(t.tokenRaw, 100_000_000n);
  assert.equal(t.receivedMs, null);
  assert.equal(t.priceSol, 0.02);
  assert.equal(t.signature, null);
  assert.throws(() => tradeAt(batch, 2), RangeError);
});

test("operationTradeId gives live events the same id as columns", () => {
  const op = {
    order: { ord: "498192:7:0", slot: 1 },
  } as unknown as MarketOperation;
  assert.equal(operationTradeId(op), tradeId(batch, 0));
  assert.equal(
    operationTradeId({ order: null } as unknown as MarketOperation),
    null,
  );
});

test("guards and job helpers", () => {
  const err = Object.assign(new Error("busy"), {
    code: "storage_busy",
    retryAfterMs: 50,
  });
  assert.ok(isSdkError(err));
  assert.ok(isSdkError(err, "storage_busy"));
  assert.ok(!isSdkError(err, "partial_coverage"));
  assert.ok(!isSdkError(new Error("plain")));
  assert.ok(!isSdkError({ code: "storage_busy" }));
  assert.ok(
    isFinal({
      id: "a",
      status: "failed",
      error: { kind: "limit", code: "cpu", message: "" },
    }),
  );
  assert.ok(!isFinal({ id: "a", status: "running" }));
  assert.ok(isDelivery({ kind: "events", subscription: "s", events: [] }));
  assert.ok(!isDelivery({ kind: "completion" }));
  assert.ok(
    isCompletion({ kind: "completion", executionId: "x", status: "succeeded" }),
  );
});

test("defineProgram marks the program for the sandbox, invisibly", () => {
  const program = defineProgram({ functions: { a: () => 1 } });
  assert.equal(
    (program as unknown as Record<string, unknown>)[SDK_MARKER],
    "0.2",
  );
  assert.deepEqual(Object.keys(program), ["functions"]);
});

test("limits mirror funrun-proto", () => {
  assert.equal(execLimits.cpuMs, 10_000);
  assert.equal(execLimits.readMs, 30_000);
  assert.equal(execLimits.wallMs, 60_000);
  assert.equal(execLimits.readWaitMs, 14 * 60_000);
  assert.equal(execLimits.readCallWaitMs, 120_000);
  assert.equal(accountLimits.workflowCpuMs, 60_000);
  assert.equal(accountLimits.workflowReadMs, 180_000);
  assert.equal(accountLimits.workflowReadBytes, 1024 * 1024 * 1024);
  assert.equal(execLimits.heapBytes, 256 * 1024 * 1024);
  assert.equal(accountLimits.parallelExecutions, 8);
  assert.equal(accountLimits.stateBytesPerProgram, 32 * 1024 * 1024);
  assert.equal(accountLimits.stateValueBytes, 1024 * 1024);
  assert.equal(MAX_BUNDLE_BYTES, 1024 * 1024);
});

// ------------------------------------------------------------------ types --

const check = async (source: string) => {
  const dir = project({ "entry.ts": source });
  return Effect.runPromiseExit(typecheck(join(dir, "entry.ts")));
};
const accepts = async (source: string) => {
  const exit = await check(source);
  assert.ok(
    Exit.isSuccess(exit),
    Exit.isFailure(exit) ? String(exit.cause) : "",
  );
};
const rejects = async (source: string, pattern: RegExp) => {
  const exit = await check(source);
  assert.ok(Exit.isFailure(exit), "expected a type error");
  assert.match(String(exit.cause), pattern);
};

test("types: a full 0.2 program type-checks", async () => {
  await accepts(`
    import { defineProgram, tradeId, type HourBatch, type JobResult, type StorageObjectHead, type StorageReadResult, type StorageObjectSummary, type StorageListPage } from "@johannc-dev/zyrk";
    export default defineProgram({
      stateVersion: 1,
      migration: "migrate",
      subscriptions: {
        v: { function: "on", trigger: { kind: "volume", thresholdRaw: "1000" }, recovery: "replay" },
        p: { function: "on", trigger: { kind: "priceVariation", mode: "rise", factor: 2, durationMs: 30000 }, recovery: "latest" },
      },
      functions: {
        async migrate(_ctx, args) { return args; },
        async on(ctx, args) {
          const seen: string[] = [];
          for await (const b of ctx.data.walletTrades("w", { sinceMs: 0, untilMs: 1, side: "buy", withSignatures: true })) {
            const batch: HourBatch = b;
            for (let i = 0; i < batch.length; i++) seen.push(tradeId(batch, i));
            const raw: bigint = batch.tokenRaw[0] ?? 0n;
            void raw; void batch.signatures?.[0];
          }
          for await (const page of ctx.data.volumeSearch({ since: 0, until: 3600, min: "10" })) void page;
          const totals = await ctx.data.tokenTotals("m", { quote: "q" });
          const info = await ctx.data.tokenInfo("m");
          const symbol: string | null = info.metadata?.symbol ?? null;
          const source: "sealed" | "open" | undefined = info.metadata?.source;
          const created: number | null = info.createdMs;
          await ctx.emit({ info, symbol, source: source ?? null, created });
          const id = await ctx.jobs.start({ function: "on", args: { seen }, onComplete: "on" });
          const results: JobResult[] = await ctx.jobs.wait([id], { timeoutMs: 1000 });
          const one = await ctx.jobs.result(id);
          if (one.status === "succeeded") void one.result;
          if (one.status === "failed") void one.error.code;
          await ctx.state.set("k", { n: results.length, maybe: undefined });
          await ctx.subscriptions.set("t", { function: "on", trigger: { kind: "trade", wallet: "w" }, recovery: "latest" });
          await ctx.emit({ totals });
          const put: StorageObjectHead = await ctx.storage.short.put("bt/" + id, new Uint8Array([1]), {
            contentType: "application/x-backtest",
            metadata: { run: "1" },
            ifAbsent: true,
          });
          const read: StorageReadResult | null = await ctx.storage.long.get(put.key, { offset: 0, length: 1 });
          void read?.body.byteLength; void read?.metadata.run;
          await ctx.storage.long.putJSON("cfg", { a: 1 });
          const cfg = await ctx.storage.long.getJSON("cfg");
          const w = await ctx.storage.short.writer("big", { contentType: "text/csv" });
          await w.write("text"); await w.write(new ArrayBuffer(2));
          const listed: StorageListPage = await ctx.storage.short.list("bt/", { maxObjects: 10, after: "bt/0" });
          const u = await ctx.storage.short.usage();
          const used: number = u.usedBytes + u.reservedBytes + u.uncertainBytes + u.committedBytes + u.deletingBytes;
          void cfg; const first: StorageObjectSummary | undefined = listed[0]; void first?.lastModified; const next: string | null = listed.cursor; void next; void listed.truncated; void used; void (await w.close()).etag;
          const gone: void = await ctx.storage.short.delete("big"); void gone;
          void (await ctx.storage.short.head("x"))?.contentType;
          const pos = await ctx.storage.durable.putJSON("positions", { btc: 1 }, { ifAbsent: true });
          const never: number | null = pos.expiresAt;
          await ctx.storage.durable.put("positions", "{}", { ifMatch: pos.etag });
          await ctx.storage.durable.delete("positions", { ifMatch: pos.etag });
          const ttl: number | null = (await ctx.storage.durable.usage()).ttlMs; void never; void ttl;
          const sent = await ctx.webhook.send({ totals }, { onFull: "drop" });
          if (!sent.dropped) { const seq: number = sent.seq; void seq; }
          console.log(new TextEncoder().encode("x"), structuredClone({ a: 1 }));
          crypto.getRandomValues(new Uint8Array(4));
          return ctx.jobs.continue({ cursor: ctx.execution.workflow });
        },
      },
    });
  `);
});

test("types: storage values are bytes or strings, not arbitrary objects", async () => {
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { async f(ctx) {
       await ctx.storage.short.put("k", { a: 1 });
     } } });`,
    /'a' does not exist in type 'Uint8Array|not assignable to parameter of type 'StorageBody'/,
  );
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { async f(ctx) {
       await ctx.storage.medium.put("k", "v");
     } } });`,
    /Property 'medium' does not exist/,
  );
});

test("storage error codes carry Lakebed's HTTP statuses", async () => {
  const { STORAGE_STATUS_BY_CODE } = await import("../dist/sdk.js");
  assert.deepEqual(
    {
      quota_exceeded: STORAGE_STATUS_BY_CODE.quota_exceeded,
      too_large: STORAGE_STATUS_BY_CODE.too_large,
      not_found: STORAGE_STATUS_BY_CODE.not_found,
      invalid_request: STORAGE_STATUS_BY_CODE.invalid_request,
      forbidden: STORAGE_STATUS_BY_CODE.forbidden,
      unavailable: STORAGE_STATUS_BY_CODE.unavailable,
      blocked_type: STORAGE_STATUS_BY_CODE.blocked_type,
      precondition_failed: STORAGE_STATUS_BY_CODE.precondition_failed,
    },
    {
      quota_exceeded: 413,
      too_large: 413,
      not_found: 404,
      invalid_request: 400,
      forbidden: 403,
      unavailable: 503,
      blocked_type: 415,
      precondition_failed: 412,
    },
  );
});

test("replayed deliveries carry the simulated clock", () => {
  const live = { kind: "events" as const, subscription: "s", events: [] };
  const before = Date.now();
  assert.ok(deliveryNow(live) >= before);
  const replayed = {
    ...live,
    replay: {
      id: "r",
      delivery: 1,
      clockMs: 1_700_000_000_000,
      sinceMs: 0,
      untilMs: 1,
      simulated: true as const,
    },
  };
  assert.equal(deliveryNow(replayed), 1_700_000_000_000);
  assert.ok(isDelivery(replayed));
});

test("types: replays take a live subscription spec", async () => {
  await accepts(`
    import { defineProgram, deliveryNow, isDelivery, type ReplayRecord } from "@johannc-dev/zyrk";
    export default defineProgram({
      functions: {
        async on(ctx, args) {
          if (isDelivery(args)) {
            const now: number = deliveryNow(args);
            for (const e of args.events) if (e.kind === "trade" && e.orderFallback) void now;
            if (args.replay) void args.replay.clockMs;
          }
          const r: ReplayRecord = await ctx.subscriptions.replay({
            subscription: { function: "on", trigger: { kind: "volume", thresholdRaw: "100", windowMs: 60000 } },
            mints: ["a", "b"], sinceMs: 0, untilMs: 3600000, speed: "max",
          });
          return r.id;
        },
      },
    });
  `);
});

test("types: the 0.1 data API no longer exists", async () => {
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { async f(ctx) {
       return ctx.data.query({ kind: "tokenTotals", mint: "m", params: {} });
     } } });`,
    /Property 'query' does not exist/,
  );
});

test("types: no fetch, no timers, no Node globals", async () => {
  await rejects(
    `export const a = fetch("https://example.com");`,
    /Cannot find name 'fetch'/,
  );
  await rejects(
    `export const a = setTimeout(() => {}, 1);`,
    /Cannot find name 'setTimeout'/,
  );
  await rejects(`export const a = process.env;`, /Cannot find name 'process'/);
});

test("types: columns are read-only and triggers are checked", async () => {
  await rejects(
    `import type { HourBatch } from "@johannc-dev/zyrk";
     export function f(b: HourBatch) { b.addresses.push("x"); }`,
    /Property 'push' does not exist/,
  );
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { f: () => null },
       subscriptions: { s: { function: "f", trigger: { kind: "volume" }, recovery: "latest" } } });`,
    /thresholdRaw/,
  );
});

test("types: poolEvent triggers and their deliveries", async () => {
  await accepts(`
    import { defineProgram, isDelivery, MarketEvent, type PoolEvent } from "@johannc-dev/zyrk";
    export default defineProgram({
      subscriptions: {
        exits: { function: "on", trigger: { kind: "poolEvent", mint: "m", events: ["migrate", "remove"] }, recovery: "replay" },
        creations: { function: "on", trigger: { kind: "poolEvent", events: ["create"] }, recovery: "latest" },
      },
      functions: {
        async on(_ctx, args) {
          if (!isDelivery(args)) return null;
          const out: string[] = [];
          for (const e of args.events) {
            if (e.kind !== "poolEvent") continue;
            const p: PoolEvent = e.event;
            if (p.kind === "migrate") out.push(p.pool);
            if (p.code === MarketEvent.remove) out.push(p.market.quoteReserveRaw ?? "", p.trader ?? "");
          }
          return out;
        },
      },
    });
  `);
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { f: () => null },
       subscriptions: { s: { function: "f", trigger: { kind: "poolEvent", events: ["swap"] }, recovery: "latest" } } });`,
    /swap/,
  );
});

test("contracts decode poolEvent subscriptions", () => {
  const sub = Schema.decodeUnknownSync(Subscription)({
    function: "on",
    trigger: {
      kind: "poolEvent",
      mint: "So11111111111111111111111111111111111111112",
      events: ["migrate", "remove", "aKindAddedLater"],
    },
    recovery: "replay",
  });
  assert.equal(sub.trigger.kind, "poolEvent");
  assert.equal(sub.maxReplayEvents, 1000);
});

test("types: results must be JSON", async () => {
  await rejects(
    `import { defineProgram } from "@johannc-dev/zyrk";
     export default defineProgram({ functions: { f: () => new Map() } });`,
    /not assignable/,
  );
});

test("compareChainOrder sorts by slot, transaction, event; unknown last in its slot", () => {
  const slots = [10, 10, 10, 9];
  const b = {
    ...batch,
    hour: 1,
    length: 4,
    line: Uint32Array.from([0, 1, 2, 3]),
    op: new Uint16Array(4),
    slot: Float64Array.from(slots),
    order: {
      txIndex: Uint32Array.from([7, 0xffff_ffff, 3, 900]),
      eventIndex: Uint16Array.from([0, 0xffff, 1, 0]),
      blockTimeMs: new Float64Array(4),
      flags: Uint8Array.from([1, 32, 1, 1]),
    },
  };
  const idx = [0, 1, 2, 3].sort((i, j) => compareChainOrder(b, i, b, j));
  assert.deepEqual(idx, [3, 2, 0, 1]);
  assert.throws(() => compareChainOrder(batch, 0, batch, 0), RangeError);
});

test("priceFactor turns percents into factors the service accepts", () => {
  assert.equal(priceFactor(20), 1.2);
  assert.equal(priceFactor(100), 2);
  assert.equal(priceFactor(-50), 2);
  assert.equal(priceFactor(-10), 1.1111);
  assert.equal(priceFactor(1), 1.01);
  assert.equal(priceFactor(1000), 11);
  for (const bad of [0, 0.5, -0.5, 1001, -95, Number.NaN]) {
    assert.throws(() => priceFactor(bad), RangeError, String(bad));
  }
});
