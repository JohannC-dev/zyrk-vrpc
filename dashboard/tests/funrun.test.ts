import { test } from "node:test";
import assert from "node:assert/strict";
import { BUCKET_MS, STALE_MS, dailySeries, downtimes, failed, gaps, mainCause, refreshBanner, trendSlots, type Bucket, type Outcomes } from "../lib/funrun.ts";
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


const none: Outcomes = { ok: 0, program: 0, cpu: 0, read: 0, wall: 0, memory: 0, sandbox: 0, cancelled: 0, budget: 0, limit: 0, infra: 0, refused: 0 };

test("cause principale : celle du service passe avant, sinon la plus fréquente ; refus et annulations ne comptent pas", () => {
  assert.deepEqual(mainCause({ ...none, ok: 9, cpu: 2, program: 7, refused: 50 }), { kind: "program", n: 7, service: false });
  assert.deepEqual(mainCause({ ...none, program: 70, memory: 3 }), { kind: "memory", n: 3, service: true });
  assert.equal(mainCause({ ...none, ok: 3, cancelled: 2, refused: 4 }), null);
});

test("30 jours d'un compte : jours manquants à zéro, refus hors exécutions", () => {
  const now = Date.UTC(2026, 10, 17, 12);
  const series = dailySeries([{ day: "2026-11-17", outcomes: { ...none, ok: 4, memory: 1, refused: 7 } }, { day: "2026-10-01", outcomes: { ...none, ok: 1 } }], now);
  assert.equal(series.length, 30);
  assert.equal(series[0].day, "2026-10-19");
  assert.deepEqual(series.at(-1), { day: "2026-11-17", attempts: 5, failed: 1, service: 1 });
  assert.equal(series.reduce((n, d) => n + d.attempts, 0), 5, "le 1er octobre est hors fenêtre");
  assert.equal(dailySeries(undefined, now).length, 30);
});
