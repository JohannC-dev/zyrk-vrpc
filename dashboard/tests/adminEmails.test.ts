import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as admin from "../convex/admin.ts";
import { displayedAccounts, type Snapshot } from "../lib/funrun.ts";

const app = defineTestApp({ schema }).defineModules({ admin });

async function setup() {
  const t = app.createTest();
  const ids = await t.run(async ({ db }) => ({
    admin: await db.insert("users", { googleId: "g0", email: "admin@example.com", role: "admin", status: "active" }),
    shown: await db.insert("users", { googleId: "g1", email: "shown@example.com", role: "user", status: "active" }),
    hidden: await db.insert("users", { googleId: "g2", email: "hidden@example.com", role: "user", status: "active" }),
    user: await db.insert("users", { googleId: "g3", email: "user@example.com", role: "user", status: "active" }),
  }));
  return { t, ids };
}

test("emails : seulement les comptes demandés, et seulement pour un admin", async () => {
  const { t, ids } = await setup();
  const asAdmin = t.withIdentity({ subject: ids.admin });
  const out = await asAdmin.query(app.api.admin.emails, { ids: [ids.shown, ids.shown, "not-an-id", "acct_unknown"] });
  assert.deepEqual(out, { [ids.shown]: "shown@example.com" });
  assert.equal(Object.values(out).includes("hidden@example.com"), false);
  await assert.rejects(asAdmin.query(app.api.admin.emails, { ids: Array.from({ length: 301 }, (_, i) => `x${i}`) }), /too_many_ids/);
  const asUser = t.withIdentity({ subject: ids.user });
  await assert.rejects(asUser.query(app.api.admin.emails, { ids: [ids.shown] }), /forbidden/);
  await assert.rejects(t.query(app.api.admin.emails, { ids: [ids.shown] }), /unauthenticated/);
});

test("comptes affichés : triés, sans doublon, bornés", () => {
  const entry = (account?: string) => ({ id: "1", at: 0, updatedAt: 0, kind: "cpu", code: "cpu_limit", account, count: 1 });
  const s = {
    accounts: [{ account: "b" }, { account: "a" }],
    sandboxes: [{ account: "a" }, { account: "c" }],
    failures: [entry("d"), entry(undefined)],
    serviceFailures: [entry("e")],
    incidents: [entry("b")],
  } as unknown as Snapshot;
  assert.deepEqual(displayedAccounts(s), ["a", "b", "c", "d", "e"]);
  assert.deepEqual(displayedAccounts(s, 2), ["a", "b"]);
  assert.deepEqual(displayedAccounts(null), []);
});

test("comptes affichés : ceux des tableaux stockage, webhooks, replays et exports aussi, bornés à 300", () => {
  const s = {
    accounts: [], sandboxes: [], failures: [], incidents: [],
    storage: { accountCount: 1, otherAccounts: 0, accounts: [{ account: "st" }] },
    webhooks: { accounts: [{ account: "wh" }] },
    replays: { accounts: [{ account: "rp" }] },
    exports: { top: Array.from({ length: 400 }, (_, i) => ({ account: `x${String(i).padStart(3, "0")}` })) },
  } as unknown as Snapshot;
  const shown = displayedAccounts(s);
  assert.equal(shown.length, 300);
  for (const id of ["rp", "st", "wh"]) assert.ok(shown.includes(id), id);
  assert.ok(shown.includes("x000"));
});
