/** zyrk export / zyrk dev: the file format, the local reader, the runner, the export loop. */
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  batchOf,
  compressHour,
  decompressHour,
  encodeHour,
  parseHour,
} from "../dist/hourfile.js";
import { LocalData, READ_FORMAT, readId, spec } from "../dist/local-data.js";
import { LocalRunner, runLocal, sandboxBootstrap } from "../dist/local.js";
import { exportHistory } from "../dist/export.js";
import type { HourBatch } from "../dist/sdk.js";
import { makeBatch, SOL, type Row } from "./helpers.ts";

const MINT = "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump";
const WALLET = "HpKUzxQetUfbEMRRt96HfGZ5w1MjqYaQkhZaLyxDooDW";
const OTHER = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin";
const H = 3_600_000;
const H0 = 498_348;
const T0 = H0 * H;
const DAY = 24 * H;

/** A bundle shaped like `zyrk build` output (IIFE, `__app`), as the Rust tests write them. */
const bundle = (functions: string, extra = "") => ({
  code: `var __app = (() => { const functions = { ${functions} }; return { default: { __zyrkSdk: "0.2", functions${extra ? ", " + extra : ""} } }; })();`,
});

const row = (
  line: number,
  t: number,
  side: "buy" | "sell",
  quote = 1,
  trader = WALLET,
): Row => ({
  line,
  timeMs: t,
  side,
  mint: MINT,
  trader,
  tokenAmount: 1000,
  quoteAmount: quote,
});

const coverage = (
  since: number,
  until: number,
  gaps: { fromMs: number; toMs: number }[] = [],
) => ({
  complete: gaps.length === 0,
  preparing: false,
  retentionHorizonMs: since - 10 * DAY,
  sealedUntilMs: until + 10 * DAY,
  liveUntilMs: null,
  gaps,
});

/** Writes an export of `batches` as `zyrk export` would. */
function dataset(
  batches: HourBatch[],
  options: {
    since?: number;
    until?: number;
    gaps?: { fromMs: number; toMs: number }[];
    dir?: string;
  } = {},
) {
  const dir = options.dir ?? mkdtempSync(join(tmpdir(), "zyrk-local-"));
  const since = options.since ?? T0;
  const until = options.until ?? T0 + 3 * H;
  const s = spec({ scope: "token", key: MINT });
  const id = readId(s, since, until);
  mkdirSync(join(dir, "reads", id), { recursive: true });
  for (const b of batches)
    writeFileSync(join(dir, "reads", id, `${b.hour}.zhb`), compressHour(b));
  writeFileSync(
    join(dir, "reads", id, "read.json"),
    JSON.stringify({
      format: READ_FORMAT,
      ...s,
      sinceMs: since,
      untilMs: until,
      coverage: coverage(since, until, options.gaps),
      afterHour: batches.at(-1)?.hour ?? null,
      done: true,
      hours: batches.map((b) => b.hour),
      updatedAt: new Date(0).toISOString(),
    }),
  );
  return dir;
}

const threeHours = () => [
  makeBatch(H0, [row(1, T0 + 10, "buy", 1), row(2, T0 + 20, "sell", 2)]),
  makeBatch(H0 + 2, [row(3, T0 + 2 * H + 5, "buy", 4, OTHER)]),
];

const SUM = `
  sum: async (ctx, a) => {
    const hours = [];
    let quote = 0;
    for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, allowPartial: a.partial })) {
      hours.push([b.hour, b.length, b.complete, b.addresses.length, b.line instanceof Uint32Array, b.tokenRaw instanceof BigUint64Array]);
      for (let i = 0; i < b.length; i++) quote += b.quoteAmount[i];
    }
    return { hours, quote };
  },
  fails: async (ctx, a) => {
    try {
      for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, allowPartial: a.partial })) {}
      return "ok";
    } catch (e) { return [e.code, e instanceof Error]; }
  },`;

test("the bootstrap shipped with the SDK is the sandbox's", () => {
  const source = readFileSync(
    fileURLToPath(
      new URL(
        "../../../crates/funrun-sandbox/src/bootstrap.js",
        import.meta.url,
      ),
    ),
    "utf8",
  );
  assert.equal(sandboxBootstrap(), source);
});

test("an exported hour keeps every column, type and NaN", () => {
  const b = makeBatch(H0, [
    row(1, T0 + 1, "buy", 1.5),
    row(2, T0 + 2, "sell", 2.5, OTHER),
  ]);
  const raw = parseHour(encodeHour(b));
  assert.equal(raw.header.columns.length, 22);
  const back = batchOf(decompressHour(compressHour(b)));
  for (const [k, v] of Object.entries(b)) {
    const w = (back as unknown as Record<string, unknown>)[k];
    if (ArrayBuffer.isView(v)) {
      assert.equal((w as ArrayBufferView).constructor, v.constructor, k);
      assert.deepEqual(
        new Uint8Array((w as ArrayBufferView).buffer),
        new Uint8Array(
          v.buffer.slice(v.byteOffset, v.byteOffset + v.byteLength),
        ),
        k,
      );
    } else assert.deepEqual(w, v, k);
  }
  assert.deepEqual(Object.keys(back), Object.keys(b));
  assert.ok(Number.isNaN(back.receivedMs[0]!));
});

test("reads go hour by hour, as the sandbox serves them", async () => {
  const data = dataset(threeHours());
  const run = await runLocal(
    bundle(SUM),
    "sum",
    { mint: MINT, since: T0, until: T0 + 3 * H },
    { data },
  );
  assert.equal(run.status, "succeeded", JSON.stringify(run.error));
  assert.deepEqual(run.result, {
    hours: [
      [H0, 2, true, 3, true, true],
      [H0 + 2, 1, true, 3, true, true],
    ],
    quote: 7,
  });
  assert.equal(run.resultText, JSON.stringify(run.result));
  rmSync(data, { recursive: true });
});

test("a narrower window cuts the edge hours and recomputes coverage", async () => {
  const data = dataset(threeHours());
  const run = await runLocal(
    bundle(SUM),
    "sum",
    { mint: MINT, since: T0 + 15, until: T0 + 2 * H },
    { data },
  );
  assert.deepEqual(run.result, {
    hours: [[H0, 1, true, 3, true, true]],
    quote: 2,
  });
  assert.match(run.warnings.join(" "), /narrower window/);
  rmSync(data, { recursive: true });
});

test("coverage gaps: partial_coverage, or empty incomplete hours with allowPartial", async () => {
  const gap = { fromMs: T0 + H, toMs: T0 + 2 * H };
  const batches = [...threeHours()];
  batches.splice(1, 0, {
    ...makeBatch(H0 + 1, []),
    complete: false,
  } as HourBatch);
  batches[2] = { ...batches[2]!, complete: true };
  const data = dataset(batches, { gaps: [gap] });
  const args = { mint: MINT, since: T0, until: T0 + 3 * H };
  assert.deepEqual(
    (await runLocal(bundle(SUM), "fails", args, { data })).result,
    ["partial_coverage", true],
  );
  const run = await runLocal(
    bundle(SUM),
    "sum",
    { ...args, partial: true },
    { data },
  );
  assert.deepEqual(run.result!, {
    hours: [
      [H0, 2, true, 3, true, true],
      [H0 + 1, 0, false, 0, true, true],
      [H0 + 2, 1, true, 3, true, true],
    ],
    quote: 7,
  });
  // A window outside the gap is complete.
  const before = await runLocal(
    bundle(SUM),
    "sum",
    { mint: MINT, since: T0, until: T0 + H },
    { data },
  );
  assert.equal(before.status, "succeeded");
  rmSync(data, { recursive: true });
});

test("window and data errors carry the service's codes", async () => {
  const data = dataset(threeHours());
  const fails = (a: object) =>
    runLocal(bundle(SUM), "fails", { mint: MINT, ...a }, { data });
  assert.deepEqual((await fails({ since: T0, until: T0 + 32 * DAY })).result, [
    "invalid_window",
    true,
  ]);
  assert.deepEqual((await fails({ since: T0 + H, until: T0 })).result, [
    "invalid_window",
    true,
  ]);
  assert.deepEqual((await fails({ since: T0, until: T0 + 4 * H })).result, [
    "local_data_missing",
    true,
  ]);
  // Uncaught: the execution fails with the read error's kind.
  const run = await runLocal(
    bundle(
      `f: async (ctx) => { for await (const b of ctx.data.tokenTrades("${MINT}", { sinceMs: 1, untilMs: 0 })) {} }`,
    ),
    "f",
    null,
    { data },
  );
  assert.deepEqual(
    [run.error?.kind, run.error?.code],
    ["program", "invalid_window"],
  );
  rmSync(data, { recursive: true });
});

test("state is committed with the result only, and kept by a runner", async () => {
  const runner = await LocalRunner.load(
    bundle(`
      inc: async (ctx) => { const n = (await ctx.state.get("n")) ?? 0; await ctx.state.set("n", n + 1); return n + 1; },
      boom: async (ctx) => { await ctx.state.set("n", 100); throw new Error("no"); },
      bad: async (ctx) => { try { await ctx.state.set("1bad", 1); } catch (e) { return e.code; } },
      big: async (ctx) => { try { await ctx.state.set("x", "a".repeat(1024 * 1024 + 1)); } catch (e) { return e.code; } }`),
  );
  assert.equal((await runner.run("inc")).result, 1);
  assert.equal((await runner.run("inc")).result, 2);
  const boom = await runner.run("boom");
  assert.deepEqual(
    [boom.error?.kind, boom.error?.code],
    ["program", "program_error"],
  );
  assert.equal(runner.state.get("n"), 2);
  assert.equal((await runner.run("bad")).result, "invalid_sdk_request");
  assert.equal((await runner.run("big")).result, "state_value_too_large");
});

test("state in a folder survives the runner", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-state-"));
  const p = bundle(
    `inc: async (ctx) => { const n = (await ctx.state.get("n")) ?? 0; await ctx.state.set("n", n + 1); return n + 1; }`,
  );
  assert.equal((await runLocal(p, "inc", null, { state: dir })).result, 1);
  assert.equal((await runLocal(p, "inc", null, { state: dir })).result, 2);
  rmSync(dir, { recursive: true });
});

test("jobs run in-process: start, wait, result, continue, onComplete", async () => {
  const runner = await LocalRunner.load(
    bundle(`
      grid: async (ctx, a) => {
        const ids = [];
        for (let i = 0; i < a.n; i++) ids.push(await ctx.jobs.start({ function: "cell", args: { i }, onComplete: "done" }));
        const results = await ctx.jobs.wait(ids);
        return results.map((r) => r.status === "succeeded" ? r.result : r.error.code);
      },
      cell: async (ctx, a) => { if (a.i === 2) throw new Error("bad cell"); return a.i * 10; },
      done: async (ctx, a) => { await ctx.emit({ completed: a.executionId, status: a.status }); },
      count: async (ctx, a) => a.i < 3 ? ctx.jobs.continue({ i: a.i + 1 }) : { reached: a.i },
      twice: async (ctx) => { await ctx.jobs.continue({}); try { await ctx.jobs.continue({}); } catch (e) { return e.code; } },
      unknown: async (ctx) => { try { await ctx.jobs.start({ function: "nope", args: null }); } catch (e) { return e.code; } }`),
  );
  const grid = await runner.run("grid", { n: 4 });
  assert.deepEqual(grid.result, [0, 10, "program_error", 30]);
  await runner.idle();
  const completions = runner.executions().filter((e) => e.function === "done");
  assert.equal(completions.length, 4);
  const count = await runner.run("count", { i: 0 });
  assert.deepEqual(count.result, { reached: 3 });
  assert.equal(count.executions.length, 4);
  assert.equal((await runner.run("unknown")).result, "unknown_function");
  const twice = await runner.run("twice");
  assert.equal(twice.executions[0]!.result, "continuation_already_requested");
});

test("logs, emits and the output limit", async () => {
  const lines: unknown[] = [];
  const p = bundle(`
    talk: async (ctx) => { console.log("hello", 1); await ctx.log({ a: 1 }); await ctx.emit("e"); return "ok"; },
    flood: async (ctx) => { await ctx.log("x".repeat(70000)); return 1; },
    huge: async () => "x".repeat(70000),
    ops: async (ctx) => { for (let i = 0; i < 20; i++) await ctx.state.get("k"); }`);
  const run = await runLocal(p, "talk", null, {
    console: (l) => lines.push([l.kind, l.value]),
  });
  assert.deepEqual(run.logs, [["hello", 1], { a: 1 }]);
  assert.deepEqual(run.emits, ["e"]);
  assert.equal(lines.length, 3);
  assert.deepEqual(
    [(await runLocal(p, "flood")).error?.code],
    ["output_limit"],
  );
  assert.deepEqual([(await runLocal(p, "huge")).error?.code], ["output_limit"]);
  const ops = await runLocal(p, "ops", null, {
    limits: { exec: { hostOps: 10 } },
  });
  assert.deepEqual([ops.error?.kind, ops.error?.code], ["limit", "op_limit"]);
});

test("the sandbox's globals, not Node's", async () => {
  const run = await runLocal(
    bundle(
      `g: async () => ["fetch", "setTimeout", "process", "require", "WebAssembly", "TextEncoder", "structuredClone", "crypto"].map((n) => typeof globalThis[n])`,
    ),
    "g",
  );
  assert.deepEqual(run.result, [
    "undefined",
    "undefined",
    "undefined",
    "undefined",
    "undefined",
    "function",
    "function",
    "object",
  ]);
});

test("ctx.storage: put, get, ranges, list, writer, quotas, folder", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-storage-"));
  const p = bundle(`
    put: async (ctx) => {
      const s = ctx.storage.short;
      await s.put("bt/a.csv", "x,y\\n1,2", { contentType: "text/csv", metadata: { run: "1" } });
      await s.putJSON("cache/k", { v: 42 });
      const w = await s.writer("big.bin");
      await w.write(new Uint8Array(5 * 1024 * 1024).fill(7));
      await w.close();
      const part = await s.get("big.bin", { offset: 5 * 1024 * 1024 - 2, length: 10 });
      let blocked; try { await s.put("x.html", "<html></html>", { contentType: "text/html" }); } catch (e) { blocked = e.code; }
      let exists; try { await s.put("cache/k", "1", { ifAbsent: true }); } catch (e) { exists = e.code; }
      return {
        text: await s.getText("bt/a.csv"),
        json: await s.getJSON("cache/k"),
        head: (await s.head("bt/a.csv")).metadata,
        part: [part.body.length, part.body[0], part.size],
        list: (await s.list("", { maxObjects: 2 })).map((o) => o.key),
        missing: await s.get("nope"),
        blocked, exists,
        usage: (await s.usage()).objects,
      };
    },
    get: async (ctx) => ctx.storage.short.getJSON("cache/k"),
    full: async (ctx) => { try { await ctx.storage.long.put("a", new Uint8Array(2048)); } catch (e) { return e.code; } }`);
  const run = await runLocal(p, "put", null, { storage: dir });
  assert.equal(run.status, "succeeded", JSON.stringify(run.error));
  assert.deepEqual(run.result, {
    text: "x,y\n1,2",
    json: { v: 42 },
    head: { run: "1" },
    part: [2, 7, 5 * 1024 * 1024],
    list: ["big.bin", "bt/a.csv"],
    missing: null,
    blocked: "blocked_type",
    exists: "already_exists",
    usage: 3,
  });
  assert.deepEqual((await runLocal(p, "get", null, { storage: dir })).result, {
    v: 42,
  });
  const full = await runLocal(p, "full", null, {
    storageAreas: {
      short: { quotaBytes: 1024, ttlMs: 1000 },
      long: { quotaBytes: 1024, ttlMs: 1000 },
    },
  });
  assert.equal(full.result, "quota_exceeded");
  rmSync(dir, { recursive: true });
});

test("replay: a volume subscription receives its crossings in order", async () => {
  const data = dataset([
    makeBatch(H0, [
      row(1, T0 + 1000, "buy", 3),
      row(2, T0 + 2000, "buy", 3),
      row(3, T0 + 3000, "sell", 5),
    ]),
    makeBatch(H0 + 2, [
      row(4, T0 + 2 * H, "buy", 9),
      row(5, T0 + 2 * H + 1000, "buy", 9),
    ]),
  ]);
  const runner = await LocalRunner.load(
    bundle(
      `onVolume: async (ctx, d) => {
         const seen = (await ctx.state.get("seen")) ?? [];
         for (const e of d.events) seen.push([e.kind, e.operation.id, e.windowQuoteRaw ?? e.operation.cumulativeQuoteRawAfter]);
         await ctx.state.set("seen", seen);
         return seen.length;
       }`,
      `subscriptions: {
         total: { function: "onVolume", recovery: "replay", trigger: { kind: "volume", mint: "${MINT}", thresholdRaw: "10000000000" } },
         window: { function: "onVolume", recovery: "replay", trigger: { kind: "volume", mint: "${MINT}", thresholdRaw: "10000000000", windowMs: 60000 } },
       }`,
    ),
    { data },
  );
  const total = await runner.replay({
    subscription: "total",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  assert.equal(total.length, 1);
  assert.deepEqual(runner.state.get("seen"), [
    ["volume", `${H0}:3:0`, "11000000000"],
  ]);
  runner.state.delete("seen");
  const windowed = await runner.replay({
    subscription: "window",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  // 3+3+5 = 11 crosses at line 3; 9 alone does not; 9+9 = 18 crosses again at line 5.
  assert.deepEqual(runner.state.get("seen"), [
    ["volume", `${H0}:3:0`, "11000000000"],
    ["volume", `${H0 + 2}:5:0`, "18000000000"],
  ]);
  assert.equal(windowed.length, 2);
  rmSync(data, { recursive: true });
});

test("an entry point is built as zyrk deploy builds it", async () => {
  const data = dataset(threeHours());
  const example = fileURLToPath(
    new URL("../examples/wallet-history.ts", import.meta.url),
  );
  const runner = await LocalRunner.load(example, { data, typecheck: false });
  assert.ok(runner.subscriptions instanceof Map);
  rmSync(data, { recursive: true });
});

test("export: one request per hour, 429 respected, resumed after an interruption", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  const hours = threeHours();
  const cov = coverage(T0, T0 + 3 * H);
  const calls: string[] = [];
  let failOnce = true;
  let crash = true;
  const fetch = (async (url: URL, init: RequestInit) => {
    assert.equal(
      (init.headers as Record<string, string>).authorization,
      "Bearer thk_test",
    );
    calls.push(url.pathname + url.search);
    if (failOnce) {
      failOnce = false;
      return new Response(JSON.stringify({ error: "rate_limited" }), {
        status: 429,
        headers: { "retry-after": "0" },
      });
    }
    const after = url.searchParams.get("after_hour");
    const next = hours.find((b) => after === null || b.hour > Number(after));
    if (after !== null && crash) {
      crash = false;
      throw new TypeError("connection reset");
    }
    return Response.json({
      format: "zyrk-hour/1",
      coverage: cov,
      batch: next
        ? {
            hour: next.hour,
            length: next.length,
            zstd: Buffer.from(compressHour(next)).toString("base64"),
          }
        : null,
    });
  }) as unknown as typeof globalThis.fetch;
  const read = {
    scope: "token" as const,
    key: MINT,
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  };
  const summary = await exportHistory(
    { url: "http://api.test/", apiKey: "thk_test", fetch },
    out,
    read,
  );
  assert.equal(summary.reads[0]!.done, true);
  assert.deepEqual(summary.reads[0]!.hours, [H0, H0 + 2]);
  assert.match(
    calls[0]!,
    /^\/v1\/functions\/history\/token\/3pc8.*since_ms=.*allow_partial=true/,
  );
  // Run again: nothing left to fetch.
  const again = await exportHistory(
    { url: "http://api.test", apiKey: "thk_test", fetch },
    out,
    read,
  );
  assert.equal(again.requests, 0);
  const run = await runLocal(
    bundle(SUM),
    "sum",
    { mint: MINT, since: T0, until: T0 + 3 * H },
    { data: out },
  );
  assert.equal((run.result as { quote: number }).quote, 7);
  // An interrupted export resumes from its last hour.
  const meta = new LocalData(out).reads()[0]!;
  assert.equal(meta.afterHour, H0 + 2);
  rmSync(out, { recursive: true });
});

test("export: windows over 30 days are cut on day boundaries", async () => {
  const { parts } = await import("../dist/export.js");
  const since = Date.UTC(2026, 9, 1, 13);
  const p = parts(since, since + 45 * DAY);
  assert.equal(p.length, 2);
  assert.equal(p[0]![1] % DAY, 0);
  assert.ok(p.every(([a, b]) => b - a <= 31 * DAY));
});

test("zyrk dev on the command line", () => {
  const data = dataset(threeHours());
  const root = mkdtempSync(join(tmpdir(), "zyrk-cli-"));
  const file = join(root, "program.js");
  writeFileSync(file, bundle(SUM).code);
  const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
  const out = execFileSync(
    process.execPath,
    [
      cli,
      "dev",
      file,
      "sum",
      JSON.stringify({ mint: MINT, since: T0, until: T0 + 3 * H }),
      "--bundle",
      "--data",
      data,
    ],
    { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
  );
  assert.equal(JSON.parse(out).quote, 7);
  rmSync(data, { recursive: true });
  rmSync(root, { recursive: true });
});

void SOL;
