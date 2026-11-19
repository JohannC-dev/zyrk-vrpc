import { test } from "node:test";
import assert from "node:assert/strict";
import { batchOf, decompressHour, compressHour } from "../dist/hourfile.js";
import {
  SignalFlag,
  candles,
  candlesPlan,
  type ComputePlan,
  type ComputeResult,
} from "../dist/sdk.js";
import { selectColumns } from "../dist/local-data.js";
import { makeBatch } from "./helpers.ts";

const MINT = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";

const rows = [1, 2, 3].map((line) => ({
  line,
  timeMs: 3_600_000 + line,
  side: "buy" as const,
  mint: MINT,
  trader: null,
  tokenAmount: 1,
  quoteAmount: 1,
}));

test("exported hours: signalFlags only in files that name it", () => {
  const plain = makeBatch(1, rows);
  const flags = Uint8Array.from([
    0,
    SignalFlag.wash | SignalFlag.bundle,
    SignalFlag.unchecked,
  ]);
  const raw = decompressHour(compressHour({ ...plain, signalFlags: flags }));
  assert.ok(raw.header.columnSet?.includes("signalFlags"));
  assert.deepEqual(Array.from(batchOf(raw).signalFlags!), Array.from(flags));
  // A read naming it, served from that export.
  const cut = batchOf(selectColumns(raw, ["timeMs", "signalFlags"]));
  assert.deepEqual(Array.from(cut.signalFlags!), Array.from(flags));
  assert.equal(cut.side, undefined);
  // Without it: not in the batch, and a read naming it is refused.
  const without = decompressHour(compressHour(plain));
  assert.equal(batchOf(without).signalFlags, undefined);
  assert.throws(
    () => selectColumns(without, ["signalFlags"]),
    /signalFlags missing/,
  );
});

test("candles: one ctx.compute plan, rows in time order", async () => {
  const plan = candlesPlan(MINT, {
    interval: "1s",
    since: 1000,
    until: 5000,
    where: {
      signalFlags: { hasNone: SignalFlag.reserveJump | SignalFlag.wash },
    },
  });
  assert.deepEqual(plan.tokens, [MINT]);
  assert.deepEqual(plan.groupBy, [{ time: "1s" }]);
  assert.equal(plan.quote, "SOL");
  assert.deepEqual(plan.orderBy, ["time"]);
  let seen: ComputePlan | undefined;
  const ctx = {
    compute: (async (p: ComputePlan) => {
      seen = p;
      const f = (v: number[]) => Float64Array.from(v);
      return {
        length: 2,
        keys: ["time"],
        measures: ["close", "high", "low", "open", "trades", "volume"],
        columns: {
          time: f([1000, 3000]),
          open: f([1, 2]),
          high: f([1.5, 2]),
          low: f([0.5, 2]),
          close: f([1.2, 2]),
          volume: f([10, 1]),
          trades: f([3, 1]),
        },
      } as unknown as ComputeResult;
    }) as never,
  };
  const c = await candles(ctx, MINT, { interval: "1m", since: 0 });
  assert.deepEqual(seen!.groupBy, [{ time: "1m" }]);
  assert.equal("until" in seen!.range, false);
  assert.deepEqual(c[0], {
    timeMs: 1000,
    open: 1,
    high: 1.5,
    low: 0.5,
    close: 1.2,
    volume: 10,
    trades: 3,
  });
  assert.equal(c.length, 2);
});
