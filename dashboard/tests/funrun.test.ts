import { test } from "node:test";
import assert from "node:assert/strict";
import { BUCKET_MS, STALE_MS, budgetShare, downtimes, failed, gaps, refreshBanner, trendSlots, type Bucket, type Outcomes } from "../lib/funrun.ts";
import { fetchFunrunSnapshot } from "../convex/funrunFetch.ts";

const secret = "s".repeat(32);
const bucket = (t: number, attempts = 1): Bucket => ({ t, attempts, ok: attempts, failed: 0, serviceFailed: 0, cancelled: 0, refused: 0, cpuMs: 0, readMs: 0, maxRunning: 0, maxReady: 0, maxSandboxes: 0 });

test("bandeau : vert si réponse récente, rouge si panne ou silence", () => {
  const now = 1_000_000;
  assert.equal(refreshBanner({ lastOk: now - 5_000, lastError: null }, now).tone, "good");
  assert.equal(refreshBanner({ lastOk: now - STALE_MS - 1, lastError: null }, now).tone, "bad");
  const down = refreshBanner({ lastOk: now - 20_000, lastError: { at: now - 1_000, error: "funrun_unreachable", detail: "http_502" } }, now);
  assert.equal(down.tone, "bad");
  assert.match(down.text, /funrun injoignable \(http_502\) — dernière réponse il y a 20 s/);
  assert.match(refreshBanner({ lastOk: null, lastError: { at: now, error: "gateway_unreachable" } }, now).text, /gateway injoignable/);
  // Une erreur plus ancienne que la dernière réponse n'est plus affichée.
  assert.equal(refreshBanner({ lastOk: now - 1_000, lastError: { at: now - 5_000, error: "gateway_unreachable" } }, now).tone, "good");
});

test("arrêts déduits des démarrages, propres ou brutaux", () => {
  const d = downtimes([
    { startedAt: 300, version: "b", lastSeenAt: 400, stoppedAt: null },
    { startedAt: 200, version: "a", lastSeenAt: 250, stoppedAt: 260 },
    { startedAt: 100, version: "a", lastSeenAt: 150, stoppedAt: null },
  ]);
  assert.deepEqual(d, [
    { from: 260, to: 300, clean: true, version: "b", previousVersion: "a" },
    { from: 150, to: 200, clean: false, version: "a", previousVersion: "a" },
  ]);
});

test("tranches de 5 min et trous d'enregistrement", () => {
  const now = 100 * BUCKET_MS + 10;
  const end = 100 * BUCKET_MS;
  const slots = trendSlots([bucket(end - 9 * BUCKET_MS), bucket(end - 8 * BUCKET_MS), bucket(end - 3 * BUCKET_MS), bucket(end)], now, 10);
  assert.equal(slots.length, 10);
  assert.notEqual(slots[0], null);
  assert.deepEqual(gaps(slots, now), [{ from: end - 7 * BUCKET_MS, to: end - 3 * BUCKET_MS }, { from: end - 2 * BUCKET_MS, to: end }]);
  const o = { ok: 5, program: 1, cpu: 2, read: 0, wall: 0, memory: 1, sandbox: 0, cancelled: 3, budget: 0, limit: 0, infra: 0, refused: 4 } satisfies Outcomes;
  assert.equal(failed(o), 4);
});

test("l'action distingue gateway injoignable, funrun injoignable et secret refusé", async () => {
  const answer = (status: number, body: unknown) => (async () => new Response(JSON.stringify(body), { status })) as unknown as typeof fetch;
  assert.equal((await fetchFunrunSnapshot(undefined, secret)).ok, false);
  const ok = await fetchFunrunSnapshot("http://gw/", secret, (async (url: string, init: RequestInit) => {
    assert.equal(url, "http://gw/internal/funrun/snapshot");
    assert.deepEqual(init.headers, { authorization: `Bearer ${secret}` });
    return new Response(JSON.stringify({ schema: 1, startedAt: 5 }), { status: 200 });
  }) as unknown as typeof fetch);
  assert.equal(ok.ok, true);
  const down = await fetchFunrunSnapshot("http://gw", secret, answer(503, { error: "funrun_unreachable", reason: "http_502" }));
  assert.deepEqual(down.ok ? null : [down.error, down.detail], ["funrun_unreachable", "http_502"]);
  const denied = await fetchFunrunSnapshot("http://gw", secret, answer(401, {}));
  assert.equal(denied.ok ? null : denied.error, "gateway_unauthorized");
  const refused = await fetchFunrunSnapshot("http://gw", secret, (async () => { throw new TypeError("fetch failed"); }) as unknown as typeof fetch);
  assert.equal(refused.ok ? null : refused.error, "gateway_unreachable");
  const garbage = await fetchFunrunSnapshot("http://gw", secret, answer(200, { schema: 2 }));
  assert.equal(garbage.ok ? null : garbage.error, "invalid_snapshot");
});

test("budgetShare: part of a daily budget, capped, null without a budget", () => {
  assert.equal(budgetShare(512, 1024), 0.5);
  assert.equal(budgetShare(4096, 1024), 1);
  assert.equal(budgetShare(10, null), null);
});
