import { test } from "node:test";
import assert from "node:assert/strict";
import { batchOf, decompressHour, compressHour } from "../dist/hourfile.js";
import { MarketFlag, type HourBatch } from "../dist/sdk.js";
import { makeBatch } from "./helpers.ts";

const MINT = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";

function withFlags(b: HourBatch, flags: number[]): HourBatch {
  const n = b.length;
  return {
    ...b,
    market: {
      tokenReserve: new BigUint64Array(n),
      quoteReserve: new BigUint64Array(n),
      virtualTokenReserve: new BigUint64Array(n),
      virtualQuoteReserve: new BigUint64Array(n),
      poolFeeBps: new Float64Array(n).fill(Number.NaN),
      routeFeeBps: new Float64Array(n).fill(Number.NaN),
      holderRewardsBps: new Float64Array(n).fill(Number.NaN),
      creatorFeeRecipient: new Int32Array(n).fill(-1),
      signer: new Int32Array(n).fill(-1),
      priorityFeeRaw: new BigUint64Array(n).fill(2n ** 64n - 1n),
      flags: Uint16Array.from(flags),
      event: new Uint8Array(n),
    },
  };
}

test("exported hours: each virtual side has its own bit, older files get both", () => {
  const rows = [1, 2, 3, 4].map((line) => ({
    line,
    timeMs: 3_600_000 + line,
    side: "buy" as const,
    mint: MINT,
    trader: null,
    tokenAmount: 1,
    quoteAmount: 1,
  }));
  const {
    virtualReserves: both,
    virtualTokenReserve: token,
    virtualQuoteReserve: quote,
  } = MarketFlag;
  // A file written before the one-side bits, a quote side only, both, none.
  const written = [both, quote, both | token | quote, MarketFlag.reserves];
  const b = batchOf(
    decompressHour(compressHour(withFlags(makeBatch(1, rows), written))),
  );
  assert.deepEqual(Array.from(b.market!.flags), [
    both | token | quote,
    quote,
    both | token | quote,
    MarketFlag.reserves,
  ]);
});
