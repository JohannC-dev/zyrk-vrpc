/** Points of the PR #39 review: corrupt data, exports, limits, jobs, replays. */
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compress, compressHour, encodeHour } from "../dist/hourfile.js";
import { LocalData, readId, spec } from "../dist/local-data.js";
import { LocalRunner, runLocal } from "../dist/local.js";
import { exportHistory, ExportError } from "../dist/export.js";
import type { HourBatch } from "../dist/sdk.js";
import { makeBatch } from "./helpers.ts";
import {
  bundle,
  coverage,
  dataset,
  H,
  H0,
  MINT,
  row,
  SUM,
  T0,
  threeHours,
} from "./local-helpers.ts";

const args = { mint: MINT, since: T0, until: T0 + 3 * H };
const readDir = (dir: string) =>
  join(
    dir,
    "reads",
    readId(spec({ scope: "token", key: MINT }), T0, T0 + 3 * H),
  );
const fileOf = (dir: string, hour: number) => join(readDir(dir), `${hour}.zhb`);
const dropHashes = (dir: string) => {
  const meta = join(readDir(dir), "read.json");
  const m = JSON.parse(readFileSync(meta, "utf8"));
  delete m.hashes;
  writeFileSync(meta, JSON.stringify(m));
};
const failsWith = async (data: string, a = args) =>
  (await runLocal(bundle(SUM), "fails", a, { data })).result;

// ------------------------------------------------------------ corruption --

test("a truncated file is local_data_corrupt, with the export command", async () => {
  const data = dataset(threeHours());
  const file = fileOf(data, H0);
  writeFileSync(file, readFileSync(file).subarray(0, 20));
  dropHashes(data);
  const run = await runLocal(
    bundle(
      `f: async (ctx, a) => { for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until })) {} }`,
    ),
    "f",
    args,
    { data },
  );
  assert.equal(run.error?.code, "local_data_corrupt");
  assert.match(run.error!.message, /zyrk export --token .* --refresh/);
  rmSync(data, { recursive: true });
});

test("an altered file is caught by its hash, and by the zstd checksum without one", async () => {
  const data = dataset(threeHours());
  const file = fileOf(data, H0);
  const bytes = readFileSync(file);
  bytes[bytes.length - 6]! ^= 0x10;
  writeFileSync(file, bytes);
  assert.deepEqual(await failsWith(data), ["local_data_corrupt", true]);
  dropHashes(data);
  assert.deepEqual(await failsWith(data), ["local_data_corrupt", true]);
  rmSync(data, { recursive: true });
});

test("a header with an index outside addresses is refused", async () => {
  const data = dataset(threeHours());
  const b = makeBatch(H0, [row(1, T0 + 10, "buy")]);
  b.trader[0] = 7; // addresses has 3 entries
  writeFileSync(fileOf(data, H0), compress(encodeHour(b)));
  dropHashes(data);
  assert.deepEqual(await failsWith(data), ["local_data_corrupt", true]);
  rmSync(data, { recursive: true });
});

test("a corrupt read.json is local_data_corrupt", async () => {
  const data = dataset(threeHours());
  writeFileSync(join(readDir(data), "read.json"), "{ not json");
  assert.deepEqual(await failsWith(data), ["local_data_corrupt", true]);
  rmSync(data, { recursive: true });
});

// --------------------------------------------------------------- skipped --

test("skipped is recounted for a narrower window", async () => {
  const b = Object.assign(
    makeBatch(H0, [row(1, T0 + 10, "buy"), row(2, T0 + 30 * 60_000, "buy")]),
    {
      skipped: 3,
      complete: false,
      skippedTimes: [T0 + 5, T0 + 40 * 60_000, null],
    },
  );
  const data = dataset([b as HourBatch]);
  const p = bundle(
    `s: async (ctx, a) => { const out = []; for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, allowPartial: true })) out.push([b.length, b.skipped]); return out; }`,
  );
  assert.deepEqual((await runLocal(p, "s", args, { data })).result, [[2, 3]]);
  // [T0 + 20 min, T0 + 3 h): one trade, the rejection at 40 min and the unknown one.
  const part = await runLocal(
    p,
    "s",
    { ...args, since: T0 + 20 * 60_000 },
    { data },
  );
  assert.deepEqual(part.result, [[1, 2]]);
  rmSync(data, { recursive: true });
});

// ----------------------------------------------------------- runner rules --

test("wall_limit is checked before state is committed", async () => {
  const runner = await LocalRunner.load(
    bundle(
      `slow: async (ctx) => { await ctx.state.set("x", 1); const end = Date.now() + 60; while (Date.now() < end) {} return 1; }`,
    ),
    { limits: { exec: { wallMs: 20 } } },
  );
  const run = await runner.run("slow");
  assert.deepEqual([run.error?.kind, run.error?.code], ["limit", "wall_limit"]);
  assert.equal(runner.state.has("x"), false);
});

test("time waiting for tokenTotals is given back to wallMs, each call up to readCallWaitMs", async () => {
  // Totals answered after 40 ms of work, like a slow read on the service.
  class SlowTotals extends LocalData {
    override totals(): ReturnType<LocalData["totals"]> {
      const end = performance.now() + 40;
      while (performance.now() < end) {}
      return { mint: "m" };
    }
  }
  const code = bundle(
    `reads: async (ctx) => { for (let i = 0; i < 4; i++) await ctx.data.tokenTotals("m"); return 1; }`,
  );
  // 160 ms of reads under a 30 ms wall limit.
  const given = await LocalRunner.load(code, {
    data: new SlowTotals(join(tmpdir(), "no-export")),
    limits: { exec: { wallMs: 30 } },
  });
  const run = await given.run("reads");
  assert.equal(run.error, undefined);
  assert.equal(run.result, 1);
  // At most 5 ms of each given back: 35 ms a call counts.
  const capped = await LocalRunner.load(code, {
    data: new SlowTotals(join(tmpdir(), "no-export")),
    limits: { exec: { wallMs: 30, readCallWaitMs: 5 } },
  });
  const over = await capped.run("reads");
  assert.deepEqual(
    [over.error?.kind, over.error?.code],
    ["limit", "wall_limit"],
  );
});

test("a failed parent cancels its children; oversized job args are input_too_large", async () => {
  const runner = await LocalRunner.load(
    bundle(`
      parent: async (ctx) => {
        for (let i = 0; i < 12; i++) await ctx.jobs.start({ function: "child", args: { i } });
        throw new Error("parent failed");
      },
      child: async (ctx, a) => { await ctx.state.set("c" + a.i, 1); return a.i; },
      big: async (ctx) => { try { await ctx.jobs.start({ function: "child", args: "x".repeat(40000) }); } catch (e) { return e.code; } }`),
    { limits: { account: { parallelExecutions: 2 } } },
  );
  const run = await runner.run("parent");
  assert.equal(run.status, "failed");
  await runner.idle();
  const children = runner.jobs().filter((j) => j.id.startsWith(`${run.id}.`));
  assert.equal(children.length, 12);
  // Those that had not finished when the parent failed are cancelled.
  assert.ok(
    children.every((c) => c.status === "succeeded" || c.status === "cancelled"),
  );
  assert.ok(children.some((c) => c.status === "cancelled"));
  // A cancelled child commits nothing.
  const done = children.filter((c) => c.status === "succeeded").length;
  assert.equal(
    [...runner.state.keys()].filter((k) => k.startsWith("c")).length,
    done,
  );
  assert.equal((await runner.run("big")).result, "input_too_large");
});

test("a missing storage body is unavailable; stale temporaries are removed", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-storage-"));
  const p = bundle(`
    put: async (ctx) => { await ctx.storage.short.put("k", "v"); },
    get: async (ctx) => { try { return await ctx.storage.short.getText("k"); } catch (e) { return e.code; } }`);
  await runLocal(p, "put", null, { storage: dir });
  for (const f of readdirSync(join(dir, "short")))
    if (f !== "index.json") rmSync(join(dir, "short", f));
  writeFileSync(join(dir, "short", "index.json.tmp"), "partial");
  assert.equal(
    (await runLocal(p, "get", null, { storage: dir })).result,
    "unavailable",
  );
  assert.equal(existsSync(join(dir, "short", "index.json.tmp")), false);
  rmSync(dir, { recursive: true });
});

// --------------------------------------------------------------- exports --

/** An answer of the export route (`history_columns::export::hour_response`). */
function frame(meta: object, file: Uint8Array = new Uint8Array(0)) {
  const text = new TextEncoder().encode(
    JSON.stringify({ format: "zyrk-hour/2", ...meta }),
  );
  const out = new Uint8Array(8 + text.length + file.length);
  out.set(new TextEncoder().encode("ZXH1"));
  new DataView(out.buffer).setUint32(4, text.length, true);
  out.set(text, 8);
  out.set(file, 8 + text.length);
  return new Response(out.buffer as ArrayBuffer, {
    headers: { "content-type": "application/vnd.zyrk.hour" },
  });
}
const answer = (
  b: HourBatch | null,
  cov: object = coverage(T0, T0 + 3 * H),
) => {
  if (!b)
    return frame({
      coverage: cov,
      batch: null,
      resumeAfterHour: null,
      done: true,
    });
  const file = compressHour(b);
  return frame(
    {
      coverage: cov,
      batch: { hour: b.hour, length: b.length, zstdBytes: file.length },
      resumeAfterHour: null,
      done: false,
    },
    file,
  );
};
const read = {
  scope: "token" as const,
  key: MINT,
  sinceMs: T0,
  untilMs: T0 + 3 * H,
};
const asFetch = (f: (url: URL) => Promise<Response>) =>
  f as unknown as typeof globalThis.fetch;

test("export: binary frames, server cursors over empty hours, hashes", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  const hours = threeHours();
  const asked: (string | null)[] = [];
  const fetch = asFetch(async (url) => {
    const after = url.searchParams.get("after_hour");
    asked.push(after);
    if (after === null) return answer(hours[0]!);
    // The server stopped after scanning the empty hour H0 + 1: a cursor.
    if (after === String(H0))
      return frame({
        coverage: coverage(T0, T0 + 3 * H),
        batch: null,
        resumeAfterHour: H0 + 1,
        done: false,
      });
    if (after === String(H0 + 1)) return answer(hours[1]!);
    return answer(null);
  });
  const summary = await exportHistory(
    { url: "http://api.test", apiKey: "k", fetch },
    out,
    read,
  );
  assert.deepEqual(asked, [null, String(H0), String(H0 + 1), String(H0 + 2)]);
  const meta = summary.reads[0]!;
  assert.deepEqual(meta.hours, [H0, H0 + 2]);
  assert.equal(Object.keys(meta.hashes!).length, 2);
  const run = await runLocal(bundle(SUM), "sum", args, { data: out });
  assert.equal((run.result as { quote: number }).quote, 7);
  rmSync(out, { recursive: true });
});

test("export: history_timeout is not retried in a loop; 503 is, a few times", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  let calls = 0;
  const timeout = asFetch(async () => {
    calls++;
    return Response.json(
      {
        error: {
          kind: "infrastructure",
          code: "history_timeout",
          message: "slow",
        },
        retryAfterMs: 30000,
      },
      { status: 503 },
    );
  });
  await assert.rejects(
    exportHistory(
      { url: "http://api.test", apiKey: "k", fetch: timeout },
      out,
      read,
    ),
    (e: unknown) => e instanceof ExportError && e.code === "history_timeout",
  );
  assert.equal(calls, 1);
  calls = 0;
  const busy = asFetch(async () =>
    ++calls < 3
      ? Response.json(
          { error: { code: "storage_busy" }, retryAfterMs: 1 },
          { status: 503 },
        )
      : answer(null),
  );
  await exportHistory(
    { url: "http://api.test", apiKey: "k", fetch: busy },
    out,
    read,
  );
  assert.equal(calls, 3);
  rmSync(out, { recursive: true });
});

test("export: a long wait (an older server's daily budget) stops the export with a clear error; export_busy and rate_limited wait", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  const budget = asFetch(async () =>
    Response.json(
      {
        error: {
          kind: "limit",
          code: "export_budget_exhausted",
          message: "Daily budget.",
        },
        retryAfterMs: 3_600_000,
      },
      { status: 429 },
    ),
  );
  await assert.rejects(
    exportHistory(
      { url: "http://api.test", apiKey: "k", fetch: budget },
      out,
      read,
    ),
    /export_budget_exhausted: Daily budget\. Retry after 3600 s/,
  );
  let calls = 0;
  const busy = asFetch(async () =>
    ++calls === 1
      ? Response.json(
          { error: { code: "export_busy" }, retryAfterMs: 1 },
          { status: 429 },
        )
      : answer(null),
  );
  await exportHistory(
    { url: "http://api.test", apiKey: "k", fetch: busy },
    out,
    read,
  );
  assert.equal(calls, 2);
  // The gateway's rate limit: 429 with Retry-After in seconds, then retried.
  calls = 0;
  const limited = asFetch(async () =>
    ++calls === 1
      ? Response.json(
          { error: "rate_limited" },
          { status: 429, headers: { "retry-after": "1" } },
        )
      : answer(null),
  );
  rmSync(out, { recursive: true });
  await exportHistory(
    { url: "http://api.test", apiKey: "k", fetch: limited },
    out,
    read,
  );
  assert.equal(calls, 2);
  rmSync(out, { recursive: true });
});

test("export: hours open or not sealed at export are downloaded again; --refresh redoes all", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  const live = {
    ...makeBatch(H0 + 2, [row(3, T0 + 2 * H + 5, "buy", 4)]),
    source: "live" as const,
  };
  let version = 1;
  const asked: (string | null)[] = [];
  const fetch = asFetch(async (url) => {
    const after = url.searchParams.get("after_hour");
    asked.push(after);
    const cov = {
      ...coverage(T0, T0 + 3 * H),
      sealedUntilMs: version === 1 ? T0 + 2 * H : T0 + 10 * H,
    };
    if (after === null)
      return answer(makeBatch(H0, [row(1, T0 + 10, "buy", 1)]), cov);
    if (Number(after) < H0 + 2)
      return answer(
        version === 1
          ? live
          : makeBatch(H0 + 2, [row(3, T0 + 2 * H + 5, "buy", 5)]),
        cov,
      );
    return answer(null, cov);
  });
  const warnings: string[] = [];
  const c = {
    url: "http://api.test",
    apiKey: "k",
    fetch,
    onWarning: (w: string) => warnings.push(w),
  };
  await exportHistory(c, out, read);
  assert.match(warnings.join("\n"), /not sealed yet/);
  const partial = { ...args, partial: true };
  const first = await runLocal(bundle(SUM), "sum", partial, { data: out });
  assert.equal((first.result as { quote: number }).quote, 5);
  assert.match(first.warnings.join(" "), /open or not sealed/);
  version = 2;
  asked.length = 0;
  await exportHistory(c, out, read);
  // From the hour before the first one that could change (its neighbour).
  assert.deepEqual(asked, [String(H0), String(H0 + 2)]);
  const second = await runLocal(bundle(SUM), "sum", partial, { data: out });
  assert.equal((second.result as { quote: number }).quote, 6);
  asked.length = 0;
  await exportHistory(c, out, { ...read, refresh: true });
  assert.equal(asked[0], null);
  rmSync(out, { recursive: true });
});

test("export: temporaries of an interrupted run are removed", async () => {
  const out = mkdtempSync(join(tmpdir(), "zyrk-export-"));
  const dir = readDir(out);
  const fetch = asFetch(async () => answer(null));
  await exportHistory(
    { url: "http://api.test", apiKey: "k", fetch },
    out,
    read,
  );
  writeFileSync(join(dir, `${H0}.zhb.tmp-12345`), "half");
  await exportHistory({ url: "http://api.test", apiKey: "k", fetch }, out, {
    ...read,
    refresh: true,
  });
  assert.deepEqual(
    readdirSync(dir).filter((f) => f.includes(".tmp-")),
    [],
  );
  rmSync(out, { recursive: true });
});

// --------------------------------------------------------------- replays --

/** Marks rows as the creator's initial buy (market flag), as `withMarket` exports them. */
function withCreation(b: HourBatch, creations: number[]): HourBatch {
  const n = b.length;
  const nan = () => new Float64Array(n).fill(Number.NaN);
  const flags = new Uint16Array(n);
  for (const i of creations) flags[i] = 32;
  return {
    ...b,
    market: {
      tokenReserve: new BigUint64Array(n),
      quoteReserve: new BigUint64Array(n),
      virtualTokenReserve: new BigUint64Array(n),
      virtualQuoteReserve: new BigUint64Array(n),
      poolFeeBps: nan(),
      routeFeeBps: nan(),
      holderRewardsBps: nan(),
      creatorFeeRecipient: new Int32Array(n).fill(-1),
      signer: new Int32Array(n).fill(-1),
      priorityFeeRaw: new BigUint64Array(n).fill(2n ** 64n - 1n),
      flags,
      event: new Uint8Array(n),
    },
  };
}

const HANDLER = `onVolume: async (ctx, d) => {
  const seen = (await ctx.state.get("seen")) ?? [];
  for (const e of d.events)
    seen.push(e.kind === "gap" ? ["gap", e.reason, e.fromMs, e.toMs] : [e.kind, e.operation.id, e.operation.publishSeq, e.windowQuoteRaw ?? e.operation.cumulativeQuoteRawAfter, !!e.orderFallback]);
  await ctx.state.set("seen", seen);
  await ctx.emit({ delivery: d.replay.delivery, clock: d.replay.clockMs, simulated: d.replay.simulated, n: d.events.length });
  try { await ctx.subscriptions.remove("total"); } catch (e) { return e.code; }
}`;
const SUBS = `subscriptions: {
  total: { function: "onVolume", recovery: "replay", trigger: { kind: "volume", mint: "${MINT}", thresholdRaw: "10000000000" } },
  window: { function: "onVolume", recovery: "replay", trigger: { kind: "volume", mint: "${MINT}", thresholdRaw: "10000000000", windowMs: 60000 } },
  trades: { function: "onVolume", recovery: "replay", trigger: { kind: "trade", mint: "${MINT}" } },
}`;

test("replay: since-creation volume only for tokens created in the window, isolated state", async () => {
  const data = dataset(
    [
      withCreation(
        makeBatch(H0, [
          row(1, T0 + 1000, "buy", 3),
          row(2, T0 + 2000, "buy", 3),
          row(3, T0 + 3000, "sell", 5),
        ]),
        [0],
      ),
      withCreation(makeBatch(H0 + 2, [row(4, T0 + 2 * H, "buy", 9)]), []),
    ],
    { spec: { scope: "token", key: MINT, withMarket: true } },
  );
  const runner = await LocalRunner.load(bundle(HANDLER, SUBS), {
    data,
    state: { mine: 1 },
  });
  const r = await runner.replay({
    subscription: "total",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  assert.equal(r.status, "succeeded");
  // Created at line 1: 3 + 3 + 5 = 11 SOL crosses 10 at line 3 (publishSeq 3).
  assert.deepEqual(r.state.get("seen"), [
    ["volume", `${H0}:3:0`, 3, "11000000000", true],
  ]);
  assert.equal(r.runs[0]!.result, "replay_isolated");
  assert.deepEqual(r.emits, [
    { delivery: 1, clock: T0 + 3000, simulated: true, n: 1 },
  ]);
  // The runner's own state and subscriptions are untouched.
  assert.deepEqual([...runner.state], [["mine", 1]]);
  assert.ok(runner.subscriptions.has("total"));
  assert.match(r.warnings.join(" "), /provider order/);
  assert.equal(r.progress.orderFallbacks, 1);
  rmSync(data, { recursive: true });
});

test("replay: a token not created in the window never fires since-creation volume", async () => {
  const data = dataset(
    [withCreation(makeBatch(H0, [row(1, T0 + 1000, "buy", 30)]), [])],
    { spec: { scope: "token", key: MINT, withMarket: true } },
  );
  const runner = await LocalRunner.load(bundle(HANDLER, SUBS), { data });
  const r = await runner.replay({
    subscription: "total",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  assert.equal(r.runs.length, 0);
  rmSync(data, { recursive: true });
});

test("replay: gaps at their place, publishSeq, batches of 32, sliding window", async () => {
  const rows = [];
  for (let i = 0; i < 40; i++)
    rows.push(row(i + 1, T0 + 40_000 + i * 1000, "buy", 1));
  const late = [
    row(100, T0 + 2 * H + 40_000, "buy", 6),
    row(101, T0 + 2 * H + 41_000, "buy", 6),
  ];
  const data = dataset([makeBatch(H0, rows), makeBatch(H0 + 2, late)], {
    gaps: [{ fromMs: T0 + H, toMs: T0 + 2 * H }],
    sealedUntilMs: T0 + 2 * H + 30 * 60_000,
  });
  const runner = await LocalRunner.load(bundle(HANDLER, SUBS), { data });
  const trades = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  const seen = trades.state.get("seen") as unknown[][];
  // 40 trades, a gap, 2 trades, a gap: 44 events, delivered as 32 + 12.
  assert.equal(trades.runs.length, 2);
  assert.equal(seen.length, 44);
  assert.deepEqual(seen[40], ["gap", "history_gap", T0 + H, T0 + 2 * H]);
  assert.deepEqual(seen[43], [
    "gap",
    "not_sealed",
    T0 + 2 * H + 30 * 60_000,
    T0 + 3 * H,
  ]);
  // Trades 1..40, the gap takes 41, the next trade is 42.
  assert.equal(seen[41]![2], 42);
  // Window of 60 s: a window is trusted 30 s after the first trade, so the
  // first full one ends at 130 s, after the 40 trades; after the gap the
  // index starts again (6 + 6 = 12 SOL, not observed for 90 s): nothing.
  const w = await runner.replay({
    subscription: "window",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  assert.deepEqual(
    ((w.state.get("seen") ?? []) as unknown[][]).filter(
      (e) => e[0] === "volume",
    ),
    [],
  );
  rmSync(data, { recursive: true });
});

test("replay: a sliding window fires once observed, and again after falling back", async () => {
  // 1 SOL per second for 200 s, then a pause, then a burst.
  const rows = [];
  for (let i = 0; i < 200; i++) rows.push(row(i + 1, T0 + i * 1000, "buy", 1));
  for (let i = 0; i < 12; i++)
    rows.push(row(300 + i, T0 + 400_000 + i * 100, "buy", 1));
  const data = dataset([makeBatch(H0, rows)]);
  const runner = await LocalRunner.load(bundle(HANDLER, SUBS), { data });
  const w = await runner.replay({
    subscription: "window",
    sinceMs: T0,
    untilMs: T0 + 3 * H,
  });
  const fired = ((w.state.get("seen") ?? []) as unknown[][]).filter(
    (e) => e[0] === "volume",
  );
  // Never below 10 SOL once trusted (60 trades in any window): no crossing
  // during the steady part; after the pause the window empties, then the
  // tenth trade of the burst crosses.
  assert.deepEqual(
    fired.map((e) => [e[1], e[3]]),
    [[`${H0}:309:0`, "10000000000"]],
  );
  rmSync(data, { recursive: true });
});

// ------------------------------------------- ctx.storage from the sandbox --

test("local ctx.storage is the sandbox's: durable area, ifMatch, webhook and tokenInfo", async () => {
  const runner = await LocalRunner.load(
    bundle(`
      run: async (ctx) => {
        const d = ctx.storage.durable;
        const first = await d.putJSON("positions", { btc: 1 }, { ifAbsent: true });
        const second = await d.putJSON("positions", { btc: 2 }, { ifMatch: first.etag });
        let stale = null;
        try { await d.putJSON("positions", { btc: 3 }, { ifMatch: first.etag }); } catch (e) { stale = e.code; }
        let staleDelete = null;
        try { await d.delete("positions", { ifMatch: first.etag }); } catch (e) { staleDelete = e.code; }
        const kept = await d.getJSON("positions");
        await d.delete("positions", { ifMatch: second.etag });
        const usage = await d.usage();
        const empty = await ctx.storage.short.put("e", "");
        const shortUsage = await ctx.storage.short.usage();
        const sent = await ctx.webhook.send({ hello: 1 });
        let info = null;
        try { await ctx.data.tokenInfo("${MINT}"); } catch (e) { info = e.code; }
        let replay = null;
        try { await ctx.subscriptions.replay({}); } catch (e) { replay = e.code; }
        return { expires: first.expiresAt, stale, staleDelete, kept, gone: await d.head("positions"),
          ttl: usage.ttlMs, quota: usage.quotaBytes, emptyCost: shortUsage.committedBytes,
          emptyExpires: typeof empty.expiresAt, sent: [sent.seq, sent.dropped], info, replay };
      },`),
    { webhook: { configured: true } },
  );
  const r = await runner.run("run", null);
  assert.equal(r.status, "succeeded", JSON.stringify(r.error));
  assert.deepEqual(r.result, {
    expires: null,
    stale: "precondition_failed",
    staleDelete: "precondition_failed",
    kept: { btc: 2 },
    gone: null,
    ttl: null,
    quota: 50 * 1024 * 1024,
    // An empty object costs 4 KiB plus its key, as the service counts it.
    emptyCost: 4096 + 1,
    emptyExpires: "number",
    sent: [1, false],
    info: "local_data_missing",
    replay: "local_unsupported",
  });
  assert.deepEqual(r.webhooks, [{ hello: 1 }]);
});

test("local ctx.webhook.send answers as the service: not configured, disabled, queue full", async () => {
  const code = bundle(`
      run: async (ctx, n) => {
        const out = [];
        for (let i = 0; i < n; i++) {
          try {
            const sent = await ctx.webhook.send({ i }, { onFull: "drop" });
            out.push(sent.dropped ? "dropped" : sent.seq);
          } catch (e) { out.push(e.code); }
        }
        try { await ctx.webhook.send({ last: true }); } catch (e) { out.push(e.code); }
        return out;
      },`);
  // Default: no webhook, as an account that never set one.
  const none = await (await LocalRunner.load(code)).run("run", 1);
  assert.equal(none.status, "succeeded", JSON.stringify(none.error));
  assert.deepEqual(none.result, [
    "webhook_not_configured",
    "webhook_not_configured",
  ]);
  assert.deepEqual(none.webhooks, []);
  const disabled = await (
    await LocalRunner.load(code, {
      webhook: { configured: true, enabled: false },
    })
  ).run("run", 1);
  assert.deepEqual(disabled.result, [
    "webhook_not_configured",
    "webhook_not_configured",
  ]);
  // Never delivered locally: the queue fills; onFull "drop" drops, the
  // default rejects with webhook_queue_full.
  const full = await (
    await LocalRunner.load(code, {
      webhook: { configured: true, queueLimit: 2 },
    })
  ).run("run", 3);
  assert.deepEqual(full.result, [1, 2, "dropped", "webhook_queue_full"]);
  assert.deepEqual(full.webhooks, [{ i: 0 }, { i: 1 }]);
});

// ------------------------- replay: storage space, live feed, duration --

const TRADES = `subscriptions: { trades: { function: "on", trigger: { kind: "trade", mint: "${MINT}" } } }`;
const fortyTrades = () => {
  const rows = [];
  for (let i = 0; i < 40; i++)
    rows.push(row(i + 1, T0 + 40_000 + i * 1000, "buy", 1));
  return dataset([makeBatch(H0, rows)]);
};

test("replay: its own storage space, dropped at the end or kept with keepStorage", async () => {
  const data = fortyTrades();
  const runner = await LocalRunner.load(
    bundle(
      `on: async (ctx, d) => {
        const before = await ctx.storage.short.getText("k");
        await ctx.storage.short.put("k", "replay" + d.replay.delivery);
        return { before, quota: (await ctx.storage.long.usage()).quotaBytes };
      }`,
      TRADES,
    ),
    { data },
  );
  await runner.storage.op(
    "StoragePut",
    { area: "short", key: "k", data: Buffer.from("live").toString("base64") },
    "x",
    { bytes: 0 },
  );
  const r = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
  });
  assert.equal(r.status, "succeeded", JSON.stringify(r.error));
  // Empty at first (never the account's "live"), then its own writes; the
  // quota of any area is the account's short one.
  assert.deepEqual(
    r.runs.map((run) => (run.result as { before: unknown }).before),
    [null, "replay1"],
  );
  assert.equal((r.runs[0]!.result as { quota: number }).quota, 1024 ** 3);
  const live = runner.storage.op(
    "StorageGet",
    { area: "short", key: "k" },
    "x",
    { bytes: 0 },
  ) as {
    data: string;
  };
  assert.equal(Buffer.from(live.data, "base64").toString(), "live");
  assert.equal(r.keptStorage, undefined);
  const kept = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
    keepStorage: { to: "long", from: "short" },
  });
  assert.deepEqual(kept.keptStorage, { copied: true, objects: 1, bytes: 7 });
  const copied = runner.storage.op(
    "StorageGet",
    { area: "long", key: "k" },
    "x",
    { bytes: 0 },
  ) as {
    data: string;
  };
  assert.equal(Buffer.from(copied.data, "base64").toString(), "replay2");
  rmSync(data, { recursive: true });
});

test("replay: emits and records come as they happen (onFeed), else bounded", async () => {
  const data = fortyTrades();
  const runner = await LocalRunner.load(
    bundle(
      `on: async (ctx, d) => { await ctx.emit("x".repeat(1000)); return d.events.length; }`,
      TRADES,
    ),
    { data },
  );
  const feed: Record<string, unknown>[] = [];
  const r = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
    batchSize: 1,
    onFeed: (item) => feed.push(item),
  });
  assert.equal(r.status, "succeeded");
  assert.equal(feed.length, 80);
  assert.deepEqual(
    feed.slice(0, 2).map((i) => [i.kind, i.seq]),
    [
      ["emitted", 1],
      ["execution", 2],
    ],
  );
  assert.deepEqual(r.runs, [], "nothing kept with onFeed");
  // Nobody reads: over the bound the replay fails, as on the service.
  const full = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
    batchSize: 1,
    feedBytes: 8_000,
  });
  assert.equal(full.status, "failed");
  assert.equal(full.error?.code, "replay_feed_full");
  assert.ok(full.progress.deliveries < 40);
  // A wall-clock bound, as the service's 30 minutes.
  const late = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
    batchSize: 1,
    maxDurationMs: 0,
  });
  assert.equal(late.error?.code, "replay_duration_limit");
  rmSync(data, { recursive: true });
});

test("replay: a large batch's limits are the delivery's, not its children's", async () => {
  const data = fortyTrades();
  const runner = await LocalRunner.load(
    bundle(
      `on: async (ctx, d) => {
        // 40 KB of arguments: fine for a delivery's scaled output, over a
        // child's 32 KiB (children keep live's limits, as on the service).
        let code = null;
        try { await ctx.jobs.start({ function: "child", args: "x".repeat(40_000) }); } catch (e) { code = e.code; }
        return code;
      },
      child: async () => null`,
      TRADES,
    ),
    { data },
  );
  const r = await runner.replay({
    subscription: "trades",
    sinceMs: T0,
    untilMs: T0 + H,
    batchSize: 64,
  });
  assert.equal(r.status, "succeeded", JSON.stringify(r.error));
  assert.equal(r.runs[0]!.result, "input_too_large");
  rmSync(data, { recursive: true });
});
