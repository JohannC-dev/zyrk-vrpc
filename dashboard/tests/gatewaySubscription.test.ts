import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as gateway from "../convex/gateway.ts";
import { GATEWAY_JWT_ISSUER, GATEWAY_JWT_SUBJECT } from "../convex/gatewayAuth.ts";

const app = defineTestApp({ schema }).defineModules({ gateway });
const sessionId = "abcdefghijklmnopqrstuv";
const day = "2026-11-05";

async function setup() {
  const t = app.createTest();
  await t.run(async ({ db }) => {
    const userId = await db.insert("users", { googleId: "g", email: "a@example.com", role: "user", status: "active" });
    await db.insert("apiKeys", { userId, keyId: "key", hash: "hash", label: "key", status: "active", createdAt: 0 });
  });
  return t;
}

test("subscription rejects anonymous callers and dashboard users", async () => {
  const t = await setup();
  await assert.rejects(t.query(app.api.gateway.subscription, { sessionId, day }), /unauthorized/);
  const user = t.withIdentity({ issuer: "https://example.convex.site", subject: GATEWAY_JWT_SUBJECT });
  await assert.rejects(user.query(app.api.gateway.subscription, { sessionId, day }), /unauthorized/);
  const wrongSubject = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: "someone" });
  await assert.rejects(wrongSubject.query(app.api.gateway.subscription, { sessionId, day }), /unauthorized/);
});

test("subscription returns the snapshot to the gateway identity", async () => {
  const t = await setup();
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  const result = await gw.query(app.api.gateway.subscription, { sessionId, day });
  assert.deepEqual(result.keys.map((k) => k.keyId), ["key"]);
  assert.equal(result.keys[0].functionsEnabled, false);
  await assert.rejects(gw.query(app.api.gateway.subscription, { sessionId: "short", day }), /invalid session/);
});

test("function access follows the account flag and suspension", async () => {
  const t = await setup();
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  const userId = await t.run(async ({ db }) => {
    const user = await db.query("users").unique();
    assert.ok(user);
    await db.patch(user._id, { functionsEnabled: true });
    return user._id;
  });
  const result = await gw.query(app.api.gateway.subscription, { sessionId, day });
  assert.equal(result.keys[0].accountId, userId);
  assert.equal(result.keys[0].functionsEnabled, true);
  await t.run(({ db }) => db.patch(userId, { status: "suspended" }));
  assert.equal((await gw.query(app.api.gateway.subscription, { sessionId, day })).keys.length, 0);
});

test("subscription reads usage for its explicit UTC day", async () => {
  const t = await setup();
  await t.run(async ({ db }) => {
    const key = await db.query("apiKeys").unique();
    assert.ok(key);
    for (const [usageDay, requests] of [["2026-11-05", 10], ["2026-11-06", 20]] as const) {
      await db.insert("usageDaily", { keyId: key.keyId, userId: key.userId, day: usageDay, requests, wsMessages: 0, rejected: 0 });
      await db.insert("usageSessions", { sessionId, keyId: key.keyId, day: usageDay, kind: "requests", count: requests - 1 });
    }
  });
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  for (const [usageDay, requests] of [["2026-11-05", 10], ["2026-11-06", 20]] as const) {
    const result = await gw.query(app.api.gateway.subscription, { sessionId, day: usageDay });
    assert.equal(result.keys[0].usageDay, usageDay);
    assert.equal(result.keys[0].usageToday, requests);
    assert.equal(result.keys[0].usageSessionToday, requests - 1);
  }
  await assert.rejects(gw.query(app.api.gateway.subscription, { sessionId, day: "2026-02-30" }), /invalid day/);
});

test("the daily quota is the account's: every key, revoked ones included", async () => {
  const t = await setup();
  await t.run(async ({ db }) => {
    const key = await db.query("apiKeys").unique();
    assert.ok(key);
    // A revoked key and a second active key of the same account.
    await db.insert("apiKeys", { userId: key.userId, keyId: "old", hash: "h2", label: "old", status: "revoked", createdAt: 0, revokedAt: 1 });
    await db.insert("apiKeys", { userId: key.userId, keyId: "key2", hash: "h3", label: "two", status: "active", createdAt: 0 });
    for (const [keyId, requests, mine] of [["key", 3, 1], ["old", 5, 5], ["key2", 2, 0]] as const) {
      await db.insert("usageDaily", { keyId, userId: key.userId, day, requests, wsMessages: 0, rejected: 0 });
      if (mine) await db.insert("usageSessions", { sessionId, keyId, day, kind: "requests", count: mine });
    }
    // Another account's usage does not count.
    const other = await db.insert("users", { googleId: "g2", email: "b@example.com", role: "user", status: "active" });
    await db.insert("apiKeys", { userId: other, keyId: "other", hash: "h4", label: "x", status: "active", createdAt: 0 });
    await db.insert("usageDaily", { keyId: "other", userId: other, day, requests: 100, wsMessages: 0, rejected: 0 });
  });
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  const result = await gw.query(app.api.gateway.subscription, { sessionId, day });
  const byId = Object.fromEntries(result.keys.map((k) => [k.keyId, k]));
  assert.deepEqual(Object.keys(byId).sort(), ["key", "key2", "other"]);
  for (const id of ["key", "key2"]) {
    assert.equal(byId[id].accountUsageToday, 10);
    assert.equal(byId[id].accountUsageSessionToday, 6);
  }
  assert.equal(byId.key.usageToday, 3, "per key kept for display");
  assert.equal(byId.other.accountUsageToday, 100);
});
