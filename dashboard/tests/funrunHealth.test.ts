import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { BUCKET_MS, type Bucket } from "../lib/funrun.ts";
import { assess, recent, shareTone, sinceWhen, timeline, topCauses } from "../lib/funrunHealth.ts";
import { FunrunView } from "../components/funrun/view.tsx";
import { EMAILS, NOW, oldSnapshot, snapshot } from "./fixtures/funrunSnapshots.ts";

const b = (t: number, over: Partial<Bucket> = {}): Bucket => ({ t, attempts: 10, ok: 10, failed: 0, serviceFailed: 0, cancelled: 0, refused: 0, cpuMs: 0, readMs: 0, maxRunning: 0, maxReady: 0, maxSandboxes: 0, ...over });

test("santé : un service sain est vert, sans raison", () => {
  const h = assess(snapshot("healthy"));
  assert.equal(h.level, "good", JSON.stringify(h.reasons));
  assert.ok(h.since <= NOW);
});

test("santé : un service dégradé est rouge, avec chaque problème et depuis quand", () => {
  const h = assess(snapshot("degraded"));
  assert.equal(h.level, "bad");
  const titles = h.reasons.map((r) => r.title);
  for (const t of ["Exécutions en échec à cause du service", "Service de données injoignable", "Webhooks en retard", "Stockage des comptes presque plein",
    "Des jobs prêts attendent leur tour", "Lectures en attente presque au plafond", "Mémoire du conteneur presque pleine", "Incidents du service", "Lancements refusés (file pleine)",
    "Aucune nouvelle donnée de marché reçue", "Exécutions presque au maximum"]) assert.ok(titles.includes(t), `${t} manque : ${titles.join(" | ")}`);
  // Les rouges d'abord.
  const firstWarn = h.reasons.findIndex((r) => r.level === "warn");
  assert.ok(h.reasons.slice(firstWarn).every((r) => r.level === "warn"));
  // Les échecs dus au service durent depuis les 8 dernières tranches (40 min).
  const svc = h.reasons.find((r) => r.title === "Exécutions en échec à cause du service")!;
  assert.equal(svc.since, NOW - (NOW % BUCKET_MS) - 7 * BUCKET_MS);
});

test("santé : un déploiement neuf et vide n'est pas en alerte, un funrun ancien non plus pour des champs absents", () => {
  assert.equal(assess(snapshot("empty")).level, "good");
  const old = assess(oldSnapshot());
  assert.equal(old.level, "bad");
  assert.ok(!old.reasons.some((r) => r.title.includes("données") || r.title.includes("Lectures en attente")), "pas de raison tirée d'un champ absent");
});

test("fenêtre récente et début d'un problème", () => {
  const now = 100 * BUCKET_MS + 30_000, end = 100 * BUCKET_MS;
  const trend = [b(end - 3 * BUCKET_MS), b(end - 2 * BUCKET_MS, { serviceFailed: 1 }), b(end - BUCKET_MS, { serviceFailed: 2 }), b(end, { attempts: 0 })];
  assert.deepEqual(recent(trend, now), { attempts: 20, failed: 0, serviceFailed: 3, refused: 0, buckets: 3, from: end - 2 * BUCKET_MS });
  // La tranche en cours, encore vide, ne coupe pas la série.
  assert.equal(sinceWhen(trend, now, (x) => x.serviceFailed > 0), end - 2 * BUCKET_MS);
  assert.equal(sinceWhen(trend, now, (x) => x.refused > 0), null);
  assert.equal(shareTone(9, 10), "warn");
  assert.equal(shareTone(10, 10), "bad");
  assert.equal(shareTone(1, 10), "good");
  assert.equal(shareTone(1, 0), "muted");
});

test("chronologie : du plus récent au plus ancien, échecs des programmes seulement sur demande", () => {
  const s = snapshot("degraded");
  const service = timeline(s, { programs: false });
  assert.ok(service.every((e) => e.kind !== "programme"));
  assert.ok(service.some((e) => e.kind === "redémarrage" && e.tone === "bad"), "arrêt brutal");
  for (let i = 1; i < service.length; i++) assert.ok(service[i - 1].until >= service[i].until);
  assert.ok(timeline(s, { programs: true }).some((e) => e.kind === "programme"));
  assert.ok(topCauses(s).length > 0);
});

test("la page s'affiche pour chaque état, et dit « non disponible » avec un funrun ancien", () => {
  const name = (a?: string) => (a ? EMAILS[a] ?? a : "—");
  const refresh = { tone: "good" as const, text: "funrun répond", lastOk: NOW, stale: false };
  for (const s of [snapshot("healthy"), snapshot("degraded"), snapshot("empty"), oldSnapshot()]) {
    const html = renderToStaticMarkup(createElement(FunrunView, { s, now: NOW, name, refresh }));
    assert.match(html, /Indicateurs clés/);
    assert.match(html, /24 dernières heures/);
  }
  const empty = renderToStaticMarkup(createElement(FunrunView, { s: snapshot("empty"), now: NOW, name, refresh }));
  assert.match(empty, /Aucune exécution sur les 24 dernières heures : rien à tracer/);
  assert.match(empty, /Tout fonctionne/);
  const old = renderToStaticMarkup(createElement(FunrunView, { s: oldSnapshot(), now: NOW, name, refresh }));
  assert.match(old, /non disponible \(funrun plus ancien\)/);
  const bad = renderToStaticMarkup(createElement(FunrunView, { s: snapshot("degraded"), now: NOW, name, refresh }));
  assert.match(bad, /Problème en cours/);
  assert.match(bad, /utilisateur3@exemple\.test/);
});
