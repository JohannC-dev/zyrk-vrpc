import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { generateKey, sha256Hex } from "../convex/keyformat.ts";

test("key format matches the Phoenix parser and hash", async () => {
  const g = await generateKey();
  const parts = g.key.split("_");
  assert.equal(parts.length, 3);
  assert.equal(parts[0], "thk");
  assert.equal(parts[1], g.keyId);
  assert.match(parts[1], /^[0-9a-f]{16}$/);
  assert.match(parts[2], /^[0-9a-f]{64}$/);
  assert.equal(g.hash, createHash("sha256").update(g.key).digest("hex"));
  assert.equal(await sha256Hex("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
});

test("shared key fixture matches the dashboard hash and format", async () => {
  const fixture = JSON.parse(await readFile(new URL("../../gateway/test/fixtures/key_format.json", import.meta.url), "utf8"));
  assert.match(fixture.key, /^thk_[0-9a-f]{16}_[0-9a-f]{64}$/);
  assert.equal(fixture.key.split("_")[1], fixture.keyId);
  assert.equal(await sha256Hex(fixture.key), fixture.hash);
  for (const key of fixture.invalid) assert.doesNotMatch(key, /^thk_[0-9a-f]{16}_[0-9a-f]{64}$/);
});
