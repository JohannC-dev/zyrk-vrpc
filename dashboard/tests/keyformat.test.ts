import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { generateKey, sha256Hex } from "../convex/keyformat.ts";

test("key format matches the Phoenix parser and hash", async () => {
  const g = await generateKey();
  const parts = g.key.split("_");
  assert.equal(parts.length, 3);
  assert.equal(parts[0], "thk");
  assert.equal(parts[1], g.keyId);
  assert.ok(parts[2].length >= 32);
  assert.equal(g.hash, createHash("sha256").update(g.key).digest("hex"));
  assert.equal(await sha256Hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
});
