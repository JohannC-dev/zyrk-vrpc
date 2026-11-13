import { test } from "node:test";
import assert from "node:assert/strict";
import { batchOf, decompressHour, compressHour } from "../dist/hourfile.js";
import { MarketFlag, type HourBatch } from "../dist/sdk.js";
import { batchColumns, spec } from "../dist/local-data.js";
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

test("exported hours: the signed virtual reserves, only in files that name them", () => {
  const rows = [1, 2].map((line) => ({
    line,
    timeMs: 3_600_000 + line,
    side: "buy" as const,
    mint: MINT,
    trader: null,
    tokenAmount: 1,
    quoteAmount: 1,
  }));
  const { virtualQuoteReserve: quote } = MarketFlag;
  const plain = withFlags(makeBatch(1, rows), [quote, MarketFlag.reserves]);
  const signed = {
    ...plain,
    market: {
      ...plain.market!,
      virtualTokenReserveSigned: BigInt64Array.from([0n, -5_000_000n]),
      virtualQuoteReserveSigned: BigInt64Array.from([
        17_500_000_000n,
        -154_247_351n,
      ]),
    },
  };
  const raw = decompressHour(compressHour(signed));
  assert.ok(raw.header.columnSet?.includes("market.virtualQuoteReserveSigned"));
  assert.equal(raw.header.quoteChain, true);
  const b = batchOf(raw);
  assert.deepEqual(Array.from(b.market!.virtualQuoteReserveSigned!), [
    17_500_000_000n,
    -154_247_351n,
  ]);
  assert.deepEqual(Array.from(b.market!.virtualTokenReserveSigned!), [
    0n,
    -5_000_000n,
  ]);
  // The other market columns as without them.
  assert.deepEqual(Array.from(b.market!.flags), [quote, MarketFlag.reserves]);
  // Without them: not in the batch.
  const without = batchOf(decompressHour(compressHour(plain)));
  assert.equal(without.market!.virtualQuoteReserveSigned, undefined);
  // A file written before the quote chain bits: its rows are not checked.
  const old = decompressHour(compressHour(plain));
  const { quoteChain: _, ...header } = old.header;
  const before = batchOf({ header, bytes: old.bytes });
  assert.deepEqual(Array.from(before.market!.flags), [
    quote | MarketFlag.quoteChainUnchecked,
    MarketFlag.reserves | MarketFlag.quoteChainUnchecked,
  ]);
});

test("withMarket does not bring the signed columns: a read names them", () => {
  const base = { scope: "token" as const, key: MINT, withMarket: true };
  const some = batchColumns(spec({ ...base, columns: ["timeMs"] }))!;
  assert.ok(some.includes("market.virtualQuoteReserve"));
  assert.ok(!some.includes("market.virtualQuoteReserveSigned"));
  const named = batchColumns(
    spec({ ...base, columns: ["timeMs", "market.virtualQuoteReserveSigned"] }),
  )!;
  assert.ok(named.includes("market.virtualQuoteReserveSigned"));
  assert.ok(!named.includes("market.virtualTokenReserveSigned"));
});
