import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as gateway from "../convex/gateway.ts";
import { GATEWAY_JWT_ISSUER, GATEWAY_JWT_SUBJECT } from "../convex/gatewayAuth.ts";
import { DEFAULT_LIMITS, RATE_LIMIT_PER_SECOND } from "../convex/lib.ts";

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

test("the snapshot carries no usage, whatever the day; the day is optional and checked", async () => {
  const t = await setup();
  await t.run(async ({ db }) => {
    const key = await db.query("apiKeys").unique();
    assert.ok(key);
    await db.insert("usageDaily", { keyId: key.keyId, userId: key.userId, day, requests: 10, wsMessages: 0, rejected: 0 });
    await db.insert("usageSessions", { sessionId, keyId: key.keyId, day, kind: "requests", count: 9 });
  });
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  const withDay = await gw.query(app.api.gateway.subscription, { sessionId, day });
  const withoutDay = await gw.query(app.api.gateway.subscription, { sessionId });
  assert.deepEqual(withDay, withoutDay);
  const k = withDay.keys[0] as Record<string, unknown>;
  for (const field of ["usageDay", "usageToday", "usageSessionToday", "accountUsageToday", "accountUsageSessionToday"])
    assert.equal(field in k, false, field);
  await assert.rejects(gw.query(app.api.gateway.subscription, { sessionId, day: "2026-02-30" }), /invalid day/);
});

test("limits: the account's ws and subs, plus the old rpm/daily an older gateway requires", async () => {
  const t = await setup();
  const gw = t.withIdentity({ issuer: GATEWAY_JWT_ISSUER, subject: GATEWAY_JWT_SUBJECT });
  // No limits stored: the defaults.
  assert.deepEqual((await gw.query(app.api.gateway.subscription, { sessionId })).keys[0].limits,
    { ws: DEFAULT_LIMITS.ws, subs: DEFAULT_LIMITS.subs, rpm: RATE_LIMIT_PER_SECOND * 60, daily: 1_000_000_000 });
  // An existing document with the old rpm/daily: they are not passed on.
  await t.run(async ({ db }) => {
    const user = await db.query("users").unique();
    assert.ok(user);
    await db.patch(user._id, { limits: { rpm: 60, daily: 10_000, ws: 3, subs: 7 } });
  });
  assert.deepEqual((await gw.query(app.api.gateway.subscription, { sessionId })).keys[0].limits,
    { ws: 3, subs: 7, rpm: RATE_LIMIT_PER_SECOND * 60, daily: 1_000_000_000 });
});
