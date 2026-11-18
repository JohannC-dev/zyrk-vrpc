import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as admin from "../convex/admin.ts";
import * as me from "../convex/me.ts";
import * as usage from "../convex/usage.ts";
import { DEFAULT_LIMITS, RATE_LIMIT_PER_SECOND } from "../convex/lib.ts";

const app = defineTestApp({ schema }).defineModules({ admin, me, usage });

async function setup() {
  const t = app.createTest();
  const ids = await t.run(async ({ db }) => ({
    // An account created before this change: the old rpm/daily are still in its document.
    alice: await db.insert("users", { googleId: "g1", email: "alice@example.com", role: "user", status: "active", limits: { rpm: 60, daily: 10_000, ws: 3, subs: 7 } }),
    admin: await db.insert("users", { googleId: "g2", email: "admin@example.com", role: "admin", status: "active" }),
  }));
  return { t, alice: t.withIdentity({ subject: ids.alice }), admin: t.withIdentity({ subject: ids.admin }), ids };
}

test("the rate limit is 30 requests per second, no daily quota", () => {
  assert.equal(RATE_LIMIT_PER_SECOND, 30);
  assert.deepEqual(DEFAULT_LIMITS, { ws: 2, subs: 50 });
});

test("an account sees its WebSocket limits and the rate, never the old rpm/daily", async () => {
  const { alice, admin } = await setup();
  const mine = await alice.query(app.api.me.get, {});
  assert.deepEqual(mine?.limits, { ws: 3, subs: 7 });
  assert.equal(mine?.ratePerSecond, 30);
  const u = await alice.query(app.api.usage.mine, {});
  assert.deepEqual(u.limits, { ws: 3, subs: 7 });
  assert.equal(u.ratePerSecond, 30);
  assert.deepEqual((await admin.query(app.api.me.get, {}))?.limits, DEFAULT_LIMITS);
});

test("an admin edits ws and subs only; saving drops the old rpm/daily", async () => {
  const { t, admin, ids } = await setup();
  await admin.mutation(app.api.admin.setLimits, { userId: ids.alice, limits: { ws: 4, subs: 9 } });
  const doc = await t.run(({ db }) => db.get(ids.alice));
  assert.deepEqual(doc?.limits, { ws: 4, subs: 9 });
  const listed = (await admin.query(app.api.admin.users, {})).find((u) => u.id === ids.alice);
  assert.deepEqual(listed?.limits, { ws: 4, subs: 9 });
  // An older admin page still sends rpm/daily: accepted, ignored, never stored.
  await admin.mutation(app.api.admin.setLimits, { userId: ids.alice, limits: { ws: 5, subs: 9, rpm: 1, daily: 1 } });
  assert.deepEqual((await t.run(({ db }) => db.get(ids.alice)))?.limits, { ws: 5, subs: 9 });
  await assert.rejects(admin.mutation(app.api.admin.setLimits, { userId: ids.alice, limits: { ws: -1, subs: 9 } }), /invalid_limit/);
});
