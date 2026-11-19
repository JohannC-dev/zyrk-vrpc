/** zyrk export / zyrk dev: the file format, the local reader, the runner, the export loop. */
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createHash } from "node:crypto";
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
import { READ_FORMAT, readId, sha256, spec } from "../dist/local-data.js";
import { LocalRunner, runLocal, sandboxBootstrap } from "../dist/local.js";
import type { HourBatch } from "../dist/sdk.js";
import { makeBatch, SOL } from "./helpers.ts";
import {
  MINT,
  WALLET,
  OTHER,
  H,
  H0,
  T0,
  DAY,
  bundle,
  row,
  coverage,
  dataset,
  threeHours,
  SUM,
} from "./local-helpers.ts";
// @ts-expect-error untyped build script
import { stripComments } from "../scripts/strip.mjs";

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
  assert.equal(sandboxBootstrap(), stripComments(source));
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

test("ctx.storage: a refused chunk ends the writer, as on the service", async () => {
  const p = bundle(`
    run: async (ctx) => {
      const w = await ctx.storage.long.writer("big.bin");
      let first; try { await w.write(new Uint8Array(2048)); } catch (e) { first = e.code; }
      let second; try { await w.write(new Uint8Array(8)); } catch (e) { second = e.code; }
      return { first, second, kept: await ctx.storage.long.head("big.bin") };
    }`);
  const r = await runLocal(p, "run", null, {
    storageAreas: {
      short: { quotaBytes: 1024, ttlMs: 1000 },
      long: { quotaBytes: 1024, ttlMs: 1000 },
    },
  });
  assert.equal(r.status, "succeeded", JSON.stringify(r.error));
  assert.deepEqual(r.result, {
    first: "quota_exceeded",
    second: "invalid_request",
    kept: null,
  });
});

test("local storage folder: contents are named by etag, a crash never mixes two writes", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-storage-"));
  const { LocalStorage } = await import("../dist/local-storage.js");
  const io = { bytes: 0 };
  const put = (s: InstanceType<typeof LocalStorage>, data: string) =>
    s.op(
      "StoragePut",
      { area: "long", key: "k", data: Buffer.from(data).toString("base64") },
      "x",
      io,
    ) as { etag: string };
  const read = (s: InstanceType<typeof LocalStorage>) => {
    const got = s.op("StorageGet", { area: "long", key: "k" }, "x", io) as {
      data: string;
    } | null;
    return got && Buffer.from(got.data, "base64").toString();
  };
  const one = new LocalStorage(dir);
  const v1 = put(one, "v1");
  const v2 = put(one, "v2");
  const hash = createHash("sha256").update("k").digest("hex");
  const files = () =>
    readdirSync(join(dir, "long")).filter((f) => f !== "index.json");
  // The replaced content is gone; the live one carries its etag.
  assert.deepEqual(files(), [`${hash}.${v2.etag}`]);
  assert.notEqual(v1.etag, v2.etag);
  // A crash after writing a new content, before the index named it.
  writeFileSync(join(dir, "long", `${hash}.deadbeef`), "torn");
  const two = new LocalStorage(dir);
  assert.equal(read(two), "v2");
  assert.deepEqual(files(), [`${hash}.${v2.etag}`]);
  rmSync(dir, { recursive: true });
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

test("tokenTradesMany: each token's batches are those of its own read, hour by hour", async () => {
  const other = "So11111111111111111111111111111111111111112";
  const data = dataset(threeHours());
  const b2 = [
    makeBatch(H0 + 1, [{ ...row(7, T0 + H + 9, "sell", 3), mint: other }]),
    makeBatch(H0 + 2, [{ ...row(8, T0 + 2 * H + 1, "buy", 5), mint: other }]),
  ];
  dataset(b2, { dir: data, spec: { scope: "token", key: other } });
  const fns = `
    own: async (ctx, a) => {
      const out = [];
      for (const [i, m] of a.mints.entries())
        for await (const b of ctx.data.tokenTrades(m, { sinceMs: a.since, untilMs: a.until, columns: ["line", "quoteAmount"] }))
          out.push([i, b.hour, Array.from(b.line), Array.from(b.quoteAmount)]);
      return out;
    },
    many: async (ctx, a) => {
      const out = [];
      for await (const b of ctx.data.tokenTradesMany({ tokens: a.mints, sinceMs: a.since, untilMs: a.until, columns: ["line", "quoteAmount"] }))
        out.push([b.tokenIndex, b.hour, Array.from(b.line), Array.from(b.quoteAmount), b.token]);
      return out;
    },
    manyFirst: async (ctx, a) => {
      for await (const b of ctx.data.tokenTradesMany({ tokens: a.mints, sinceMs: a.since, untilMs: a.until, columns: ["line", "quoteAmount"] }))
        return b.tokenIndex;
    },
    ownFirst: async (ctx, a) => {
      for await (const b of ctx.data.tokenTrades(a.mints[0], { sinceMs: a.since, untilMs: a.until, columns: ["line", "quoteAmount"] }))
        return 0;
    },`;
  const args = { mints: [MINT, other], since: T0, until: T0 + 3 * H };
  const own = await runLocal(bundle(fns), "own", args, { data });
  const many = await runLocal(bundle(fns), "many", args, { data });
  assert.equal(many.status, "succeeded", JSON.stringify(many.error));
  const rows = many.result as [number, number, number[], number[], string][];
  // Increasing hour, then token order; each tagged with its mint.
  assert.deepEqual(
    rows.map((r) => [r[1], r[0], r[4]]),
    [
      [H0, 0, MINT],
      [H0 + 1, 1, other],
      [H0 + 2, 0, MINT],
      [H0 + 2, 1, other],
    ],
  );
  const sorted = (v: unknown[][]) =>
    [...v].sort(
      (x, y) =>
        (x[0] as number) - (y[0] as number) ||
        (x[1] as number) - (y[1] as number),
    );
  assert.deepEqual(
    sorted(rows.map((r) => r.slice(0, 4))),
    sorted(own.result as unknown[][]),
  );
  assert.equal(
    many.executions[0]!.usage.readBytes,
    own.executions[0]!.usage.readBytes,
  );
  // Only the batches delivered are counted (not the other token's, read ahead).
  const manyFirst = await runLocal(bundle(fns), "manyFirst", args, { data });
  const ownFirst = await runLocal(bundle(fns), "ownFirst", args, { data });
  assert.equal(manyFirst.result, 0);
  assert.equal(
    manyFirst.executions[0]!.usage.readBytes,
    ownFirst.executions[0]!.usage.readBytes,
  );
  rmSync(data, { recursive: true });
});
