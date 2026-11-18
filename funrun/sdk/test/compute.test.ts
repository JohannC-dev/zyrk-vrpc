/** ctx.compute in local runs: the answer the service saved (`zyrk export --compute`) read back as a function sees it hosted. */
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
import { computeName } from "../dist/local-data.js";
import { runLocal } from "../dist/local.js";
import { bundle } from "./local-helpers.ts";

// Written by the Rust side (`cargo test -p funrun-proto local_runs`): the
// service's JSON of a result and the JSON lines it writes to storage.
const fixture = JSON.parse(
  readFileSync(
    new URL("./fixtures/compute-answer.json", import.meta.url),
    "utf8",
  ),
) as { plan: unknown; result: unknown; jsonl: string };

const data = () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-compute-"));
  mkdirSync(join(dir, "compute"), { recursive: true });
  writeFileSync(
    join(dir, "compute", `${computeName(fixture.plan)}.json`),
    JSON.stringify({ plan: fixture.plan, result: fixture.result }),
  );
  return dir;
};

const PLAN = JSON.stringify(fixture.plan);

test("a local run answers ctx.compute with the exported answer, typed as hosted", async () => {
  const dir = data();
  try {
    const run = await runLocal(
      bundle(`r: async (ctx) => {
        // Keys in another order: the same plan.
        const p = JSON.parse(${JSON.stringify(PLAN)});
        const r = await ctx.compute({ measures: p.measures, groupBy: p.groupBy, range: p.range });
        return {
          length: r.length, keys: r.keys, measures: r.measures,
          token: r.columns.token, f64: r.columns.p instanceof Float64Array,
          p: Array.from(r.columns.p).map(String), s: r.columns.s.map((x) => x === null ? null : typeof x + ":" + x),
        };
      }`),
      "r",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    assert.deepEqual(run.result, {
      length: 3,
      keys: ["token"],
      measures: ["p", "s"],
      token: ["A", "B", null],
      f64: true,
      p: ["0.30000000000000004", "NaN", "1e+21"],
      s: ["bigint:18446744073709551615", null, "bigint:7"],
    });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("output to storage writes the same JSON lines as the service", async () => {
  const dir = data();
  try {
    const run = await runLocal(
      bundle(`w: async (ctx) => {
        const r = await ctx.compute(${PLAN}, { output: { area: "short", key: "r.jsonl" } });
        const got = await ctx.storage.short.getText("r.jsonl");
        const head = await ctx.storage.short.head("r.jsonl");
        return { output: { rows: r.output.rows, bytes: r.output.bytes, key: r.output.key }, got, type: head.contentType };
      }`),
      "w",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    const result = run.result as {
      output: { rows: number; bytes: number };
      got: string;
      type: string;
    };
    assert.equal(result.got, fixture.jsonl);
    assert.equal(result.output.rows, 3);
    assert.equal(result.output.bytes, Buffer.byteLength(fixture.jsonl));
    assert.equal(result.type, "application/x-ndjson");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("several outputs at once are written one after another, each to its key", async () => {
  const dir = data();
  try {
    const run = await runLocal(
      bundle(`w: async (ctx) => {
        const out = (k) => ctx.compute(${PLAN}, { output: { area: "short", key: k } });
        const first = await Promise.all(["a", "b", "c"].map(out));
        const later = [await out("d"), await out("e")];
        const keys = [...first, ...later].map((r) => r.output.key);
        const texts = [];
        for (const k of keys) texts.push(await ctx.storage.short.getText(k));
        return { keys, texts };
      }`),
      "w",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    const result = run.result as { keys: string[]; texts: string[] };
    assert.deepEqual(result.keys, ["a", "b", "c", "d", "e"]);
    for (const t of result.texts) assert.equal(t, fixture.jsonl);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a plan without an exported answer says how to export it", async () => {
  const dir = data();
  try {
    const run = await runLocal(
      bundle(
        `m: async (ctx) => { try { await ctx.compute({ range: { since: 0, until: 1 }, measures: { n: { count: true } } }); } catch (e) { return e.code + " " + e.message; } }`,
      ),
      "m",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    assert.match(
      String(run.result),
      /^local_data_missing .*zyrk export --compute/,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a result over one storage object (64 MiB of JSON lines) is refused before any write", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-compute-"));
  mkdirSync(join(dir, "compute"), { recursive: true });
  // 700 000 rows of a 100-byte address: about 90 MiB of JSON lines.
  const n = 700_000;
  const big = {
    length: n,
    keys: ["token"],
    measures: ["n"],
    columns: {
      token: {
        type: "text",
        values: Array.from({ length: n }, (_, i) =>
          String(i).padStart(100, "x"),
        ),
      },
      n: { type: "f64", values: Array.from({ length: n }, () => 1) },
    },
    coverage: {},
    complete: true,
    skipped: 0,
    stats: {},
  };
  writeFileSync(
    join(dir, "compute", `${computeName(fixture.plan)}.json`),
    JSON.stringify({ plan: fixture.plan, result: big }),
  );
  try {
    const run = await runLocal(
      bundle(`w: async (ctx) => {
        try { await ctx.compute(${PLAN}, { output: { area: "short", key: "big.jsonl" } }); return "written"; }
        catch (e) { return { code: e.code, message: e.message, stored: await ctx.storage.short.head("big.jsonl") }; }
      }`),
      "w",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    const r = run.result as { code: string; message: string; stored: unknown };
    assert.equal(r.code, "compute_result_limit");
    assert.match(r.message, /more than the 64 MiB of one storage object/);
    assert.equal(r.stored, null);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
