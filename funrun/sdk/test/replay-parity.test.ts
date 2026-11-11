/**
 * Replay parity with the service: the local runner replays the shared
 * fixture (crates/funrun/tests/fixtures/replay-parity.json) and must deliver
 * exactly its `expected` deliveries. crates/funrun/tests/replay_parity.rs
 * feeds the same rows to the service's replay (crate::replay) and checks the
 * same `expected`: both passing means both replays deliver the same events,
 * in the same batches, with the same publishSeq, gaps and orderFallback.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, rmSync, writeFileSync } from "node:fs";
import { LocalRunner } from "../dist/local.js";
import { NO_EVENT_INDEX, NO_TX_INDEX, type HourBatch } from "../dist/sdk.js";
import { makeBatch } from "./helpers.ts";
import { bundle, dataset } from "./local-helpers.ts";

const FIXTURE = new URL(
  "../../../crates/funrun/tests/fixtures/replay-parity.json",
  import.meta.url,
);

interface FixtureRow {
  hour: number;
  line: number;
  timeMs: number;
  side: "buy" | "sell";
  quote: number;
  ordered: boolean;
}
interface Fixture {
  mint: string;
  wallet: string;
  sinceMs: number;
  untilMs: number;
  gaps: { fromMs: number; toMs: number }[];
  sealedUntilMs: number;
  rows: FixtureRow[];
  subscriptions: Record<string, Record<string, unknown>>;
  /** Also replayed with these `batchSize`s (expected under "name@size"). */
  batchSizes?: number[];
  expected: Record<string, unknown[][]> | null;
}

/** One delivery as both tests compare it (the service's ids aside). */
export const NORMALIZE = `(d) => d.events.map((e) =>
  e.kind === "gap"
    ? ["gap", e.reason, e.fromMs ?? null, e.toMs ?? null, e.after, e.resumeAfter ?? null, e.missed ?? null]
    : [e.kind, e.operation.order.ord, e.operation.publishSeq, e.windowQuoteRaw ?? null, !!e.orderFallback])`;

/** The rows of one hour as an export `withOrder` holds them. */
function hourBatch(f: Fixture, hour: number): HourBatch {
  const rows = f.rows.filter((r) => r.hour === hour);
  const b = makeBatch(
    hour,
    rows.map((r) => ({
      line: r.line,
      timeMs: r.timeMs,
      side: r.side,
      mint: f.mint,
      trader: f.wallet,
      tokenAmount: 1000,
      quoteAmount: r.quote,
    })),
  );
  const n = rows.length;
  const txIndex = new Uint32Array(n);
  const eventIndex = new Uint16Array(n).fill(NO_EVENT_INDEX);
  rows.forEach((r, i) => {
    txIndex[i] = r.ordered ? r.line % 7 : NO_TX_INDEX;
  });
  return {
    ...b,
    order: {
      txIndex,
      eventIndex,
      blockTimeMs: new Float64Array(n).fill(Number.NaN),
      flags: new Uint8Array(n),
    },
  };
}

/**
 * The deliveries of a replay feed, checked as `tests/replay_parity.rs`
 * checks the service's: `seq` 1, 2, 3…; per delivery an `emitted` item
 * (its number of events) then its `execution` record.
 */
export function checkFeed(
  feed: Record<string, unknown>[],
  key: string,
): unknown[][] {
  assert.deepEqual(
    feed.map((i) => i.seq),
    feed.map((_, n) => n + 1),
    key,
  );
  const out: unknown[][] = [];
  for (let n = 0; n < feed.length; n += 2) {
    const [emit, record] = [feed[n]!, feed[n + 1]!];
    assert.equal(emit.kind, "emitted", key);
    assert.equal(record.kind, "execution", key);
    const result = (record.execution as { result: unknown[] }).result;
    assert.equal(emit.data, result.length, key);
    out.push(result);
  }
  return out;
}

test("replay parity: the local runner delivers the service's deliveries", async () => {
  const f = JSON.parse(readFileSync(FIXTURE, "utf8")) as Fixture;
  const hours = [...new Set(f.rows.map((r) => r.hour))].sort((a, b) => a - b);
  const data = dataset(
    hours.map((h) => hourBatch(f, h)),
    {
      since: f.sinceMs,
      until: f.untilMs,
      gaps: f.gaps,
      sealedUntilMs: f.sealedUntilMs,
      spec: { scope: "token", key: f.mint, withOrder: true },
    },
  );
  const subs = Object.entries(f.subscriptions)
    .map(
      ([name, trigger]) =>
        `${name}: { function: "on", trigger: ${JSON.stringify(trigger)} }`,
    )
    .join(", ");
  const runner = await LocalRunner.load(
    bundle(
      `on: async (ctx, d) => { await ctx.emit(d.events.length); return (${NORMALIZE})(d); }`,
      `subscriptions: { ${subs} }`,
    ),
    { data },
  );
  const got: Record<string, unknown[][]> = {};
  for (const name of Object.keys(f.subscriptions)) {
    for (const size of [undefined, ...(f.batchSizes ?? [])]) {
      // Received as the service sends them (its feed): per delivery, its
      // emit then its record, numbered in order.
      const feed: Record<string, unknown>[] = [];
      const r = await runner.replay({
        subscription: name,
        sinceMs: f.sinceMs,
        untilMs: f.untilMs,
        ...(size === undefined ? {} : { batchSize: size }),
        onFeed: (item) => feed.push(item),
      });
      const key = size === undefined ? name : `${name}@${size}`;
      assert.equal(r.status, "succeeded", key);
      got[key] = checkFeed(feed, key);
    }
  }
  rmSync(data, { recursive: true });
  if (process.env.ZYRK_PARITY_WRITE === "1") {
    writeFileSync(
      FIXTURE,
      JSON.stringify({ ...f, expected: got }, null, 1) + "\n",
    );
    return;
  }
  assert.ok(f.expected, "fixture without expected deliveries");
  assert.deepEqual(got, f.expected);
});
