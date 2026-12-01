import { test } from "node:test";
import assert from "node:assert/strict";
import { batchOf, decompressHour, compressHour } from "../dist/hourfile.js";
import { selectColumns } from "../dist/local-data.js";
import { makeBatch } from "./helpers.ts";

const MINT = "78oUjGKTgHiFGqsKE4BiVdK6CPqB6nm7kZvWdpd2ka7E";
const ROUTER = "ARu4n5mFdZogZAravu7CcizaojWnS6oqka37gdLT5SZn";
const SIGNER = "44gphomgwHFbjcMLdP2T8RjaDp4RaAHvFnom9cUURs63";

test("exported hours: tokenOwner only in files that name it, remapped as an address", () => {
  const plain = makeBatch(
    1,
    [1, 2].map((line) => ({
      line,
      timeMs: 3_600_000 + line,
      side: "buy" as const,
      mint: MINT,
      trader: ROUTER,
      tokenAmount: 1,
      quoteAmount: 1,
    })),
  );
  const addresses = [...plain.addresses, SIGNER];
  const owner = Int32Array.from([addresses.length - 1, -1]);
  const raw = decompressHour(
    compressHour({ ...plain, addresses, tokenOwner: owner }),
  );
  assert.ok(raw.header.columnSet?.includes("tokenOwner"));
  const full = batchOf(raw);
  assert.equal(full.addresses[full.tokenOwner![0]!], SIGNER);
  assert.equal(full.tokenOwner![1], -1);
  // A read of `tokenOwner` alone: its dictionary holds the owner only.
  const cut = batchOf(selectColumns(raw, ["tokenOwner"]));
  assert.deepEqual(Array.from(cut.tokenOwner!), [0, -1]);
  assert.deepEqual(cut.addresses, [SIGNER]);
  const without = decompressHour(compressHour(plain));
  assert.equal(batchOf(without).tokenOwner, undefined);
  assert.throws(
    () => selectColumns(without, ["tokenOwner"]),
    /tokenOwner missing/,
  );
});
