/** Reads with `columns`: local reads keep the columns asked for, from an export with or without `columns`. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
  compress,
  compressHour,
  decompressHour,
  parseHour,
  batchOf,
  encodeHour,
} from "../dist/hourfile.js";
import {
  READ_FORMAT,
  batchBytes,
  readId,
  selectColumns,
  sha256,
  spec,
} from "../dist/local-data.js";
import { runLocal } from "../dist/local.js";
import { makeBatch } from "./helpers.ts";
import {
  MINT,
  OTHER,
  WALLET,
  H,
  H0,
  T0,
  bundle,
  coverage,
  dataset,
  row,
  threeHours,
} from "./local-helpers.ts";

const READ = `
  read: async (ctx, a) => {
    const out = [];
    for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, columns: a.columns })) {
      const cols = Object.keys(b).filter((k) => !["hour", "source", "complete", "skipped", "length", "addresses"].includes(k));
      const traders = b.trader ? Array.from(b.trader, (i) => (i < 0 ? null : b.addresses[i])) : null;
      out.push({ hour: b.hour, length: b.length, cols, addresses: b.addresses.length, traders,
        quote: b.quoteAmount ? Array.from(b.quoteAmount) : null, time: b.timeMs ? Array.from(b.timeMs) : null });
    }
    return out;
  },
  fails: async (ctx, a) => {
    try {
      for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, columns: a.columns })) {}
      return "ok";
    } catch (e) { return e.code; }
  },`;

const run = async (
  data: string,
  fn: string,
  columns: string[] | string | null,
) => {
  const r = await runLocal(
    bundle(READ),
    fn,
    { mint: MINT, since: T0, until: T0 + 3 * H, columns },
    { data },
  );
  assert.equal(r.status, "succeeded", JSON.stringify(r.error));
  return r.result as unknown;
};

/** An export of `columns` only, as the service writes it. */
function columnsDataset(columns: string[]) {
  const s = spec({ scope: "token", key: MINT, columns });
  const dir = dataset([], { spec: { scope: "token", key: MINT, columns } });
  const id = readId(s, T0, T0 + 3 * H);
  const hashes: Record<string, string> = {};
  const batches = threeHours();
  for (const b of batches) {
    const raw = selectColumns(decompressHour(compressHour(b)), s.columns!);
    const file = compress(raw.bytes);
    hashes[String(b.hour)] = sha256(file);
    writeFileSync(join(dir, "reads", id, `${b.hour}.zhb`), file);
  }
  writeFileSync(
    join(dir, "reads", id, "read.json"),
    JSON.stringify({
      format: READ_FORMAT,
      ...s,
      sinceMs: T0,
      untilMs: T0 + 3 * H,
      coverage: coverage(T0, T0 + 3 * H),
      afterHour: batches.at(-1)!.hour,
      done: true,
      hours: batches.map((b) => b.hour),
      hashes,
      updatedAt: new Date(0).toISOString(),
    }),
  );
  return dir;
}

test("a local read with columns holds those columns, same values, a dictionary of what they name", async () => {
  const data = dataset(threeHours());
  const all = (await run(data, "read", null)) as {
    cols: string[];
    traders: (string | null)[];
    quote: number[];
    addresses: number;
  }[];
  assert.equal(all[0]!.cols.length, 22);
  assert.equal(all[0]!.addresses, 3);
  const some = (await run(data, "read", [
    "trader",
    "quoteAmount",
  ])) as typeof all;
  assert.deepEqual(
    some.map((b) => b.cols),
    [
      ["trader", "quoteAmount"],
      ["trader", "quoteAmount"],
    ],
  );
  assert.deepEqual(
    some.map((b) => [b.traders, b.quote]),
    all.map((b) => [b.traders, b.quote]),
  );
  // Traders only in the dictionary (no mint, no quote).
  assert.deepEqual(
    some.map((b) => b.addresses),
    [1, 1],
  );
  // No column at all: lengths only.
  const none = (await run(data, "read", [])) as typeof all;
  assert.deepEqual(
    none.map((b) => [b.cols, b.addresses]),
    [
      [[], 0],
      [[], 0],
    ],
  );
  assert.equal(await run(data, "fails", ["nope"]), "invalid_argument");
  assert.equal(await run(data, "fails", "timeMs"), "invalid_argument");
  rmSync(data, { recursive: true });
});

test("an export with columns serves reads of those columns or fewer, not more", async () => {
  const data = columnsDataset(["timeMs", "trader", "quoteAmount"]);
  const full = dataset(threeHours());
  for (const cols of [["timeMs", "trader", "quoteAmount"], ["trader"]])
    assert.deepEqual(
      await run(data, "read", cols),
      await run(full, "read", cols),
    );
  assert.equal(
    await run(data, "fails", ["timeMs", "price"]),
    "local_data_missing",
  );
  assert.equal(await run(data, "fails", null), "local_data_missing");
  // `market.*` from an export without the market columns: not there.
  assert.equal(
    await run(full, "fails", ["market.flags"]),
    "local_data_missing",
  );
  rmSync(data, { recursive: true });
  rmSync(full, { recursive: true });
});

test("a columns hour file: its set in the header, the columns it lists, the bytes it costs", () => {
  const b = makeBatch(H0, [
    row(1, T0 + 10, "buy", 1),
    row(2, T0 + 20, "sell", 2, OTHER),
  ]);
  const raw = selectColumns(decompressHour(compressHour(b)), [
    "timeMs",
    "trader",
  ]);
  assert.deepEqual(raw.header.columnSet, ["timeMs", "trader"]);
  assert.deepEqual(
    raw.header.columns.map((c) => c[0]),
    ["timeMs", "trader"],
  );
  assert.deepEqual(raw.header.addresses, [WALLET, OTHER]);
  // 8 + 4 bytes per trade, and the addresses.
  assert.equal(batchBytes(raw.header), 2 * 12 + 2 * (44 + 16));
  const again = batchOf(parseHour(encodeHour(batchOf(raw))));
  assert.equal((again as unknown as Record<string, unknown>).price, undefined);
  assert.deepEqual(Array.from(again.timeMs), [T0 + 10, T0 + 20]);
});

test('marketColumns: "listed" keeps only listed market columns in local reads', async () => {
  const base = makeBatch(H0, [row(1, T0 + 10, "buy", 1)]);
  const n = base.length;
  const nan = () => new Float64Array(n).fill(Number.NaN);
  const b = {
    ...base,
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
      flags: new Uint16Array(n),
      event: new Uint8Array(n),
    },
  };
  const data = dataset([b], {
    spec: { scope: "token", key: MINT, withMarket: true, withEvents: true },
  });
  const code = bundle(`
    read: async (ctx, a) => {
      const out = [];
      for await (const h of ctx.data.tokenTrades(a.mint, {
        sinceMs: a.since, untilMs: a.until,
        withEvents: true, columns: a.columns, marketColumns: a.marketColumns,
      })) {
        out.push({ market: h.market ? Object.keys(h.market) : null, length: h.length });
      }
      return out;
    },
  `);
  const def = await runLocal(
    code,
    "read",
    {
      mint: MINT,
      since: T0,
      until: T0 + H,
      columns: ["line", "market.flags", "market.event"],
    },
    { data },
  );
  assert.equal(def.status, "succeeded", JSON.stringify(def.error));
  assert.equal((def.result as { market: string[] }[])[0]!.market.length, 12);
  const listed = await runLocal(
    code,
    "read",
    {
      mint: MINT,
      since: T0,
      until: T0 + H,
      columns: ["line", "market.flags", "market.event"],
      marketColumns: "listed",
    },
    { data },
  );
  assert.equal(listed.status, "succeeded", JSON.stringify(listed.error));
  assert.deepEqual((listed.result as { market: string[] }[])[0]!.market, [
    "flags",
    "event",
  ]);
  rmSync(data, { recursive: true });
});
