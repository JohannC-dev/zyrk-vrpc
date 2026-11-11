import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as keys from "../convex/keys.ts";
import * as gateway from "../convex/gateway.ts";
import { decryptKey, encryptKey, encryptionSecret } from "../convex/keycrypto.ts";
import { sha256Hex } from "../convex/keyformat.ts";

const app = defineTestApp({ schema }).defineModules({ keys, gateway });
const SECRET = btoa(String.fromCharCode(...new Uint8Array(32).map((_, i) => i)));
const saved = process.env.API_KEY_ENCRYPTION_KEY;

beforeEach(() => { process.env.API_KEY_ENCRYPTION_KEY = SECRET; });
afterEach(() => {
  if (saved === undefined) delete process.env.API_KEY_ENCRYPTION_KEY;
  else process.env.API_KEY_ENCRYPTION_KEY = saved;
});

async function setup() {
  const t = app.createTest();
  const ids = await t.run(async ({ db }) => ({
    alice: await db.insert("users", { googleId: "g1", email: "alice@example.com", role: "user", status: "active" }),
    admin: await db.insert("users", { googleId: "g2", email: "admin@example.com", role: "admin", status: "active" }),
  }));
  return { t, alice: t.withIdentity({ subject: ids.alice }), admin: t.withIdentity({ subject: ids.admin }), ids };
}

const rows = (t: Awaited<ReturnType<typeof setup>>["t"]) => t.run(({ db }) => db.query("apiKeys").collect());

test("chiffrement : aller-retour, nonce différent, lié au keyId, mauvais secret refusé", async () => {
  const secret = await encryptionSecret();
  assert.ok(secret);
  const a = await encryptKey(secret, "id1", "thk_id1_secret");
  const b = await encryptKey(secret, "id1", "thk_id1_secret");
  assert.notEqual(a.iv, b.iv);
  assert.equal(a.v, 1);
  assert.equal(a.ct.includes("secret"), false);
  assert.equal(await decryptKey(secret, "id1", a), "thk_id1_secret");
  assert.equal(await decryptKey(secret, "id2", a), null);
  process.env.API_KEY_ENCRYPTION_KEY = btoa(String.fromCharCode(...new Uint8Array(32).fill(7)));
  const other = await encryptionSecret();
  assert.ok(other);
  assert.equal(await decryptKey(other, "id1", a), null);
  process.env.API_KEY_ENCRYPTION_KEY = btoa("trop court");
  assert.equal(await encryptionSecret(), null);
  assert.equal(await encryptionSecret(2), null);
});

test("création chiffrée, copie par le propriétaire, liste sans hash ni chiffré", async () => {
  const { t, alice } = await setup();
  const created = await alice.action(app.api.keys.create, { label: "prod" });
  assert.equal(created.copyable, true);
  const [row] = await rows(t);
  assert.equal(row.hash, await sha256Hex(created.key));
  assert.ok(row.encrypted);
  assert.equal(JSON.stringify(row.encrypted).includes(created.key.slice(21)), false);
  assert.deepEqual(await alice.action(app.api.keys.reveal, { keyId: created.keyId }), { key: created.key });
  const listed = await alice.query(app.api.keys.mine, {});
  assert.equal(listed[0].copyable, true);
  const allowed = new Set(["copyable", "createdAt", "keyId", "label", "preview", "revokedAt", "status"]);
  assert.deepEqual(Object.keys(listed[0]).filter((k) => !allowed.has(k)), []);
  assert.equal(await alice.query(app.api.keys.copyEnabled, {}), true);
});

test("copie refusée à un autre compte (admin compris), sans session, ou compte suspendu", async () => {
  const { t, alice, admin, ids } = await setup();
  const { keyId } = await alice.action(app.api.keys.create, { label: "k" });
  await assert.rejects(admin.action(app.api.keys.reveal, { keyId }), /not_found/);
  await assert.rejects(t.action(app.api.keys.reveal, { keyId }), /unauthenticated/);
  await assert.rejects(admin.action(app.api.keys.regenerate, { keyId }), /not_found/);
  await t.run(({ db }) => db.patch(ids.alice, { status: "suspended" }));
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId }), /account_not_active/);
});

test("copie refusée pour une clé révoquée", async () => {
  const { alice } = await setup();
  const { keyId } = await alice.action(app.api.keys.create, { label: "k" });
  await alice.mutation(app.api.keys.revoke, { keyId });
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId }), /not_found/);
});

test("sans API_KEY_ENCRYPTION_KEY : création possible, pas de copie", async () => {
  delete process.env.API_KEY_ENCRYPTION_KEY;
  const { t, alice } = await setup();
  const created = await alice.action(app.api.keys.create, { label: "k" });
  assert.equal(created.copyable, false);
  assert.equal((await rows(t))[0].encrypted, undefined);
  assert.equal((await alice.query(app.api.keys.mine, {}))[0].copyable, false);
  assert.equal(await alice.query(app.api.keys.copyEnabled, {}), false);
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId: created.keyId }), /copy_unavailable/);
  // Chiffrée avant, secret retiré ensuite : copie indisponible, pas d'erreur interne.
  process.env.API_KEY_ENCRYPTION_KEY = SECRET;
  const later = await alice.action(app.api.keys.create, { label: "k2" });
  delete process.env.API_KEY_ENCRYPTION_KEY;
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId: later.keyId }), /copy_unavailable/);
});

test("ancienne clé sans chiffré : pas copiable", async () => {
  const { t, alice, ids } = await setup();
  await t.run(({ db }) => db.insert("apiKeys", { userId: ids.alice, keyId: "old", hash: "h", label: "old", status: "active", createdAt: 0 }));
  assert.equal((await alice.query(app.api.keys.mine, {}))[0].copyable, false);
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId: "old" }), /copy_unavailable/);
});

test("régénération : même nom, nouvelle clé chiffrée, ancienne révoquée et retirée de la gateway", async () => {
  const { t, alice } = await setup();
  const before = await alice.action(app.api.keys.create, { label: "prod" });
  const versionBefore = (await t.run(({ db }) => db.query("authVersion").first()))?.version ?? 0;
  const after = await alice.action(app.api.keys.regenerate, { keyId: before.keyId });
  assert.notEqual(after.keyId, before.keyId);
  assert.notEqual(after.key, before.key);
  assert.equal(after.copyable, true);
  const all = await rows(t);
  const old = all.find((k) => k.keyId === before.keyId);
  const neu = all.find((k) => k.keyId === after.keyId);
  assert.equal(old?.status, "revoked");
  assert.ok(old?.revokedAt);
  assert.equal(neu?.status, "active");
  assert.equal(neu?.label, "prod");
  assert.equal(neu?.hash, await sha256Hex(after.key));
  assert.equal((await t.run(({ db }) => db.query("authVersion").first()))?.version, versionBefore + 1);
  assert.deepEqual(await alice.action(app.api.keys.reveal, { keyId: after.keyId }), { key: after.key });
  await assert.rejects(alice.action(app.api.keys.reveal, { keyId: before.keyId }), /not_found/);
  await assert.rejects(alice.action(app.api.keys.regenerate, { keyId: before.keyId }), /not_found/);
  const snap = await t.query(app.internal.gateway.snapshot, { sessionId: "abcdefghijklmnopqrstuv" });
  assert.deepEqual(snap.keys.map((k) => k.keyId), [after.keyId]);
  assert.equal(JSON.stringify(snap).includes("encrypted"), false);
});

test("régénération possible même avec le maximum de clés actives", async () => {
  const { alice } = await setup();
  const made = [];
  for (let i = 0; i < 5; i++) made.push(await alice.action(app.api.keys.create, { label: `k${i}` }));
  await assert.rejects(alice.action(app.api.keys.create, { label: "trop" }), /too_many_keys/);
  await alice.action(app.api.keys.regenerate, { keyId: made[0].keyId });
  const active = (await alice.query(app.api.keys.mine, {})).filter((k) => k.status === "active");
  assert.equal(active.length, 5);
});
