import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as gateway from "../convex/gateway.ts";

const app = defineTestApp({ schema }).defineModules({ gateway });
const sessionId = "abcdefghijklmnopqrstuv";

async function setup() {
  const t = app.createTest();
  await t.run(async ({ db }) => {
    const userId = await db.insert("users", { googleId: "g", email: "a@example.com", role: "user", status: "active" });
    await db.insert("apiKeys", { userId, keyId: "key", hash: "hash", label: "key", status: "active", createdAt: 0 });
  });
  return t;
}

test("committed retries, stale reports, and separate sessions preserve totals", async () => {
  const t = await setup();
  const report = { keyId: "key", day: new Date().toISOString().slice(0, 10), kind: "requests" as const, count: 5 };
  const apply = (id: string, count: number) => t.mutation(app.internal.gateway.applyUsage, { sessionId: id, reports: [{ ...report, count }] });
  await apply(sessionId, 5); // The response may be lost after this commit.
  await apply(sessionId, 5);
  await apply(sessionId, 3);
  await apply(sessionId, 7);
  await apply("zyxwvutsrqponmlkjihgfe", 4);
  const rows = await t.run(async ({ db }) => ({ daily: await db.query("usageDaily").collect(), sessions: await db.query("usageSessions").collect() }));
  assert.equal(rows.daily[0].requests, 11);
  assert.deepEqual(rows.sessions.map((row) => row.count).sort(), [4, 7]);
});

test("pruning expired sessions preserves aggregates and expired retries cannot recreate them", async () => {
  const t = await setup();
  const day = "2000-01-01";
  await t.run(async ({ db }) => {
    const key = await db.query("apiKeys").first();
    if (!key) throw new Error("missing key");
    await db.insert("usageDaily", { userId: key.userId, keyId: "key", day, requests: 7, wsMessages: 0, rejected: 0 });
    await db.insert("usageSessions", { sessionId, keyId: "key", day, kind: "requests", count: 7 });
  });
  await t.mutation(app.internal.gateway.pruneUsageSessions, {});
  const result = await t.mutation(app.internal.gateway.applyUsage, { sessionId, reports: [{ keyId: "key", day, kind: "requests", count: 8 }] });
  assert.deepEqual(result.expiredDays, [day]);
  const rows = await t.run(async ({ db }) => ({ daily: await db.query("usageDaily").collect(), sessions: await db.query("usageSessions").collect() }));
  assert.equal(rows.daily[0].requests, 7);
  assert.equal(rows.sessions.length, 0);
});
