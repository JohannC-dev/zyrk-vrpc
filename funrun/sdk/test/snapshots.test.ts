/** ctx.data.tokenSnapshots / creatorHistory in local runs: the answer the service saved (`zyrk export --snapshots`) read back as a function sees it hosted. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { computeName } from "../dist/local-data.js";
import { runLocal } from "../dist/local.js";
import { bundle } from "./local-helpers.ts";

// The shape of `ComputeResult::to_json` (a few of the columns).
const result = {
  length: 2,
  keys: ["token", "ageMs"],
  measures: ["kind", "buys", "top1Raw"],
  columns: {
    token: { type: "text", values: ["A", "A"] },
    ageMs: { type: "f64", values: [300000, "NaN"] },
    kind: { type: "text", values: ["age", "latest"] },
    buys: { type: "f64", values: [3, 9] },
    top1Raw: { type: "int", values: ["18446744073709551615", "7"] },
  },
  coverage: { snapshotsUntilMs: 7200000 },
  complete: true,
  skipped: 0,
  stats: {},
};

const save = (dir: string, query: unknown) => {
  mkdirSync(join(dir, "snapshots"), { recursive: true });
  writeFileSync(
    join(dir, "snapshots", `${computeName(query)}.json`),
    JSON.stringify({ query, result }),
  );
};

test("a local run answers tokenSnapshots and creatorHistory with the exported answers", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zyrk-snapshots-"));
  try {
    save(dir, { created: { sinceMs: 0, untilMs: 3600000 }, ages: [300000] });
    save(dir, { creator: "W", ages: [300000] });
    const run = await runLocal(
      bundle(`r: async (ctx) => {
        // Keys in another order: the same query.
        const a = await ctx.data.tokenSnapshots({ ages: [300000], created: { untilMs: 3600000, sinceMs: 0 } });
        const b = await ctx.data.creatorHistory("W", { ages: [300000] });
        let missing;
        try { await ctx.data.tokenSnapshots({ mints: ["B"] }); } catch (e) { missing = e.code; }
        return {
          length: a.length, kind: a.columns.kind, f64: a.columns.buys instanceof Float64Array,
          age: Array.from(a.columns.ageMs).map(String), top: a.columns.top1Raw.map((x) => typeof x + ":" + x),
          same: b.length === a.length, missing,
        };
      }`),
      "r",
      {},
      { data: dir },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    assert.deepEqual(run.result, {
      length: 2,
      kind: ["age", "latest"],
      f64: true,
      age: ["300000", "NaN"],
      top: ["bigint:18446744073709551615", "bigint:7"],
      same: true,
      missing: "local_data_missing",
    });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
