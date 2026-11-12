import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { BUCKET_MS, type Bucket, type Snapshot } from "../lib/funrun.ts";
import { assess, avgWall, group, recent, shareTone, sinceWhen, timeline, topCauses, type Reason } from "../lib/funrunHealth.ts";
import { Series } from "../components/funrun/chart.tsx";
import { FunrunView } from "../components/funrun/view.tsx";
import { EMAILS, NOW, oldSnapshot, snapshot } from "./fixtures/funrunSnapshots.ts";

const b = (t: number, over: Partial<Bucket> = {}): Bucket => ({ t, attempts: 10, ok: 10, failed: 0, serviceFailed: 0, cancelled: 0, refused: 0, cpuMs: 0, readMs: 0, maxRunning: 0, maxReady: 0, maxSandboxes: 0, ...over });
const ids = (s: Snapshot) => assess(s).reasons.map((r) => r.id);
const noteIds = (s: Snapshot) => assess(s).notes.map((r) => r.id);
/** Copie modifiable d'un instantané. */
const edit = (s: Snapshot, f: (s: Snapshot) => void) => { const c = structuredClone(s); f(c); return c; };
const name = (a?: string) => (a ? EMAILS[a] ?? a : "—");
const refresh = { tone: "good" as const, text: "funrun répond", lastOk: NOW, stale: false };
const render = (s: Snapshot) => renderToStaticMarkup(createElement(FunrunView, { s, now: NOW, name, refresh }));

test("santé : un service sain est vert, sans raison", () => {
  const h = assess(snapshot("healthy"));
  assert.equal(h.level, "good", JSON.stringify(h.reasons));
  assert.ok(h.since <= NOW);
});

test("santé : un service dégradé est rouge ; la mémoire pleine est la cause probable, ses conséquences repliées dessous", () => {
  const h = assess(snapshot("degraded"));
  assert.equal(h.level, "bad");
  for (const id of ["memory", "serviceFailures", "data", "dataStale", "webhooksLate", "storage", "queue", "heldReads", "incidents", "running", "sandboxes"])
    assert.ok(h.reasons.some((r) => r.id === id), `${id} manque : ${h.reasons.map((r) => r.id).join(" | ")}`);
  const memory = h.groups[0];
  assert.equal(memory.cause.id, "memory");
  for (const id of ["serviceFailures", "incidents", "sandboxes", "queue", "running", "webhooksLate", "heldReads"])
    assert.ok(memory.consequences.some((r) => r.id === id), `${id} devrait être sous la mémoire`);
  // Le service de données explique le flux muet ; le stockage reste à part.
  assert.deepEqual(h.groups.find((g) => g.cause.id === "data")?.consequences.map((r) => r.id), ["dataStale"]);
  assert.deepEqual(h.others.map((r) => r.id), ["storage"]);
  // Aucune raison cachée : chacune une seule fois, cause, conséquence ou autre.
  const shown = [...h.groups.flatMap((g) => [g.cause, ...g.consequences]), ...h.others].map((r) => r.id).sort();
  assert.deepEqual(shown, h.reasons.map((r) => r.id).sort());
  // Les rouges d'abord.
  const firstWarn = h.reasons.findIndex((r) => r.level === "warn");
  assert.ok(h.reasons.slice(firstWarn).every((r) => r.level === "warn"));
  // Les échecs dus au service durent depuis les 8 dernières périodes (40 min).
  assert.equal(h.reasons.find((r) => r.id === "serviceFailures")!.since, NOW - (NOW % BUCKET_MS) - 7 * BUCKET_MS);
  // Le serveur lent d'un compte est une note, pas une raison.
  assert.ok(h.notes.some((r) => r.id === "webhooksSlow"));
});

test("regroupement : une conséquence sans sa cause reste une raison à part ; une cause seule n'est pas une « cause probable »", () => {
  const r = (id: string, level: "warn" | "bad" = "warn"): Reason => ({ id, level, component: "x", title: id, detail: "", since: null, anchor: "" });
  const alone = group([r("queue"), r("webhooksLate")]);
  assert.equal(alone.groups.length, 0);
  assert.equal(alone.others.length, 2);
  assert.equal(group([r("memory", "bad")]).groups.length, 0);
  // Exécutions au maximum expliquées par la mémoire : leurs conséquences passent sous la mémoire.
  const chain = group([r("memory", "bad"), r("running"), r("waiting")]);
  assert.deepEqual(chain.groups.map((g) => [g.cause.id, g.consequences.map((c) => c.id)]), [["memory", ["running", "waiting"]]]);
});

test("fausse alerte : un seul compte avec 500 jobs en file et un gros replay, le service a de la place → vert", () => {
  const s = snapshot("busy");
  const h = assess(s);
  assert.equal(h.level, "good", JSON.stringify(h.reasons));
  // L'ancien signal (le plus ancien job, tous comptes) aurait dit rouge : 40 min.
  assert.ok(NOW - s.capacity.oldestReadyAt! > 30 * 60_000);
  const waiting = h.notes.find((r) => r.id === "accountsWaiting")!;
  assert.ok(waiting, "une note dit qui attend");
  assert.deepEqual(waiting.accounts?.[0], s.accounts[0].account);
  assert.match(waiting.detail, /exécutions en parallèle/);
  const html = render(s);
  assert.match(html, /Vert — tout fonctionne/);
  assert.match(html, /prêts retenus : ses exécutions en parallèle sont toutes prises/);
});

test("file : des jobs qui pourraient démarrer et attendent → orange après 1 min, rouge après 5 min", () => {
  const at = (ms: number) => edit(snapshot("healthy"), (s) => { s.capacity.runnable = { jobs: 4, accounts: 2, oldestAt: NOW - ms }; });
  assert.ok(!ids(at(30_000)).includes("queue"));
  assert.equal(assess(at(2 * 60_000)).reasons.find((r) => r.id === "queue")?.level, "warn");
  assert.equal(assess(at(6 * 60_000)).reasons.find((r) => r.id === "queue")?.level, "bad");
});

test("fausse alerte : un compte à sa propre limite de file (refus) ne change pas le statut, il est nommé", () => {
  const s = edit(snapshot("healthy"), (x) => {
    const end = NOW - (NOW % BUCKET_MS);
    for (const t of x.trend) if (t.t >= end - 2 * BUCKET_MS) t.refused = 40;
    x.programs!.top[0].refused = 120;
  });
  const h = assess(s);
  assert.equal(h.level, "good");
  const note = h.notes.find((r) => r.id === "refusals")!;
  assert.match(note.detail, /120 refus|refus en 15 min/);
  assert.equal(note.accounts?.[0], s.programs!.top[0].account);
});

test("fausse alerte : aucun abonnement, funrun ne lit pas le flux → pas d'alerte « données de marché », même avec une vieille publication", () => {
  const busy = snapshot("busy");
  assert.ok(NOW - busy.health.upstream!.newestEventSeenAt! >= 3 * 3_600_000);
  assert.ok(!ids(busy).includes("dataStale"));
  const never = edit(snapshot("healthy"), (s) => { s.health.upstream!.lastEventsReadAt = null; s.health.upstream!.newestEventSeenAt = null; });
  assert.ok(!ids(never).includes("dataStale"));
  // funrun plus ancien (pas de lastEventsReadAt) : non évalué, pas d'alerte.
  const old = edit(snapshot("healthy"), (s) => { delete s.health.upstream!.lastEventsReadAt; s.health.upstream!.newestEventSeenAt = NOW - 3_600_000; });
  assert.ok(!ids(old).includes("dataStale"));
});

test("flux de marché : lu sans rien de neuf depuis 30 min → orange ; lecture qui vient de reprendre → pas encore", () => {
  const stale = edit(snapshot("healthy"), (s) => { const u = s.health.upstream!; u.lastEventsReadAt = NOW - 2_000; u.eventsReadingSince = NOW - 3_600_000; u.newestEventSeenAt = NOW - 40 * 60_000; });
  assert.equal(assess(stale).reasons.find((r) => r.id === "dataStale")?.level, "warn");
  const resumed = edit(stale, (s) => { s.health.upstream!.eventsReadingSince = NOW - 5 * 60_000; });
  assert.ok(!ids(resumed).includes("dataStale"));
});

test("gateway et service de données comptés à part : une gateway en panne ne dit pas « service de données injoignable »", () => {
  const s = edit(snapshot("healthy"), (x) => { Object.assign(x.health.upstream!.gateway!, { consecutiveFailures: 5, lastFailureAt: NOW - 1_000, lastFailureCode: "authorization_unavailable" }); });
  const h = assess(s);
  assert.ok(h.reasons.some((r) => r.id === "gateway" && r.level === "bad"));
  assert.ok(!h.reasons.some((r) => r.id === "data"));
  assert.match(h.reasons.find((r) => r.id === "gateway")!.detail, /la gateway n'a pas répondu/);
});

test("stockage : la part et la couleur viennent de funrun (usedFraction, nearCap)", () => {
  const s = edit(snapshot("healthy"), (x) => { if (x.storage?.enabled) { x.storage.usedFraction = 0.985; x.storage.nearCap = true; } });
  const r = assess(s).reasons.find((x) => x.id === "storage")!;
  assert.equal(r.level, "bad");
  assert.match(r.detail, /99 %|98,5 %/);
  const near = edit(snapshot("healthy"), (x) => { if (x.storage?.enabled) { x.storage.usedFraction = 0.5; x.storage.nearCap = true; } });
  assert.equal(assess(near).reasons.find((x) => x.id === "storage")?.level, "warn");
});

test("mémoire : le cache que le noyau libère ne compte pas ; sans memory.stat, seuil relevé et jamais rouge", () => {
  const cache = edit(snapshot("healthy"), (s) => { Object.assign(s.capacity.cgroup!, { memoryBytes: 7.8 * 2 ** 30, memoryInactiveFileBytes: 4 * 2 ** 30 }); });
  assert.ok(!ids(cache).includes("memory"), "7,8 Go dont 4 Go de cache : 3,8 Go réellement pris");
  const full = edit(cache, (s) => { s.capacity.cgroup!.memoryInactiveFileBytes = 0.1 * 2 ** 30; });
  assert.equal(assess(full).reasons.find((r) => r.id === "memory")?.level, "bad");
  const old = edit(full, (s) => { delete s.capacity.cgroup!.memoryInactiveFileBytes; s.capacity.cgroup!.memoryBytes = 7.0 * 2 ** 30; });
  assert.ok(!ids(old).includes("memory"), "87 % cache compris : pas d'alerte");
  const oldFull = edit(old, (s) => { s.capacity.cgroup!.memoryBytes = 7.9 * 2 ** 30; });
  assert.equal(assess(oldFull).reasons.find((r) => r.id === "memory")?.level, "warn");
});

test("webhooks : en retard chez un compte au serveur normal → raison ; seulement chez un serveur lent → note", () => {
  const late = (slow: boolean) => edit(snapshot("healthy"), (s) => {
    s.webhooks!.accounts = [{ account: s.accounts[3].account, enabled: true, pending: 50, failed: 0, oldestPendingAgeMs: 10 * 60_000, dropped: 0, failedTotal: 0, slow }];
    s.webhooks!.oldestPendingAgeMs = 10 * 60_000; s.webhooks!.slowAccounts = slow ? 1 : 0;
  });
  assert.equal(assess(late(false)).reasons.find((r) => r.id === "webhooksLate")?.level, "warn");
  assert.equal(assess(late(true)).level, "good");
  assert.ok(noteIds(late(true)).includes("webhooksSlow"));
});

test("durée moyenne : sur les exécutions qui ont tourné ; une période sans ranAttempts est non mesurée (trou), pas zéro", () => {
  assert.equal(avgWall(b(0, { attempts: 4, wallMs: 3000, ranAttempts: 3 })), 1000);
  assert.equal(avgWall(b(0, { attempts: 4, wallMs: 0 })), null, "enregistrée avant la mise à jour");
  assert.equal(avgWall(b(0, { attempts: 4, wallMs: 0, ranAttempts: 0 })), null, "rien n'a tourné");
  assert.equal(avgWall(null), null);
  // Le sain mêle les deux : des trous au début, des valeurs ensuite, jamais 0.
  const values = snapshot("healthy").trend.map(avgWall);
  assert.ok(values.some((v) => v == null) && values.some((v) => v != null));
  assert.ok(values.every((v) => v == null || v > 0));
});

test("courbe de durée : l'échelle suit les données, une limite loin au-dessus est dite en texte", () => {
  const starts = [0, 1, 2], xLabels: { at: number; text: string }[] = [];
  const html = renderToStaticMarkup(createElement(Series, { title: "Durée", what: "", unit: "ms", window: "24 h", bucket: "5 min", starts, xLabels,
    lines: [{ label: "durée", color: "red", values: [900, 1100, 1000] }], limit: { value: 60_000, label: "limite 1 min" }, format: (v: number) => `${Math.round(v)}`, empty: "vide", scaleToData: true }));
  assert.match(html, /limite 1 min, hors échelle/);
  assert.ok(!html.includes(">60000<"), "l'axe ne monte pas jusqu'à la limite");
  const fixed = renderToStaticMarkup(createElement(Series, { title: "Durée", what: "", unit: "ms", window: "24 h", bucket: "5 min", starts, xLabels,
    lines: [{ label: "durée", color: "red", values: [900, 1100, 1000] }], limit: { value: 60_000, label: "limite 1 min" }, format: (v: number) => `${Math.round(v)}`, empty: "vide" }));
  assert.ok(!fixed.includes("hors échelle"));
});

test("santé : un déploiement neuf et vide n'est pas en alerte ; un funrun ancien non plus pour des champs absents", () => {
  const empty = snapshot("empty");
  assert.equal(assess(empty).level, "good");
  // Compteurs remis à zéro au démarrage : aucun échec antérieur au démarrage.
  const up = empty.health.upstream!;
  assert.ok(up.lastFailureAt == null || up.lastFailureAt >= empty.startedAt);
  for (const e of [...empty.failures, ...empty.serviceFailures, ...empty.incidents]) assert.ok(e.at >= empty.startedAt);
  const old = assess(oldSnapshot());
  assert.ok(!old.reasons.some((r) => ["data", "dataStale", "heldReads", "queue", "gateway"].includes(r.id)), "pas de raison tirée d'un champ absent");
});

test("fenêtre récente et début d'un problème", () => {
  const now = 100 * BUCKET_MS + 30_000, end = 100 * BUCKET_MS;
  const trend = [b(end - 3 * BUCKET_MS), b(end - 2 * BUCKET_MS, { serviceFailed: 1 }), b(end - BUCKET_MS, { serviceFailed: 2 }), b(end, { attempts: 0 })];
  assert.deepEqual(recent(trend, now), { attempts: 20, failed: 0, serviceFailed: 3, refused: 0, buckets: 3, from: end - 2 * BUCKET_MS });
  // La période en cours, encore vide, ne coupe pas la série.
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

test("la page s'affiche pour chaque état ; niveau écrit en toutes lettres ; codes expliqués ; « non évalué » avec un funrun ancien", () => {
  for (const s of [snapshot("healthy"), snapshot("degraded"), snapshot("empty"), snapshot("busy"), oldSnapshot()]) {
    const html = render(s);
    assert.match(html, /Indicateurs clés/);
    assert.match(html, /24 dernières heures/);
    assert.ok(!/p95|tranche|heures ouvertes/.test(html), "pas de jargon");
  }
  const empty = render(snapshot("empty"));
  assert.match(empty, /Aucune exécution sur les 24 dernières heures : rien à tracer/);
  assert.match(empty, /Vert — tout fonctionne/);
  const old = render(oldSnapshot());
  assert.match(old, /non disponible \(funrun plus ancien\)/);
  // La file de 142 jobs n'est pas un gris rassurant : non évalué, dit en toutes lettres.
  assert.match(old, /File : jobs qui pourraient démarrer<span class="fr-na"> · non évalué/);
  assert.match(old, /142 jobs en file : non évalué/);
  const bad = render(snapshot("degraded"));
  assert.match(bad, /Rouge — problème en cours/);
  assert.match(bad, /Cause probable/);
  assert.match(bad, /history_unavailable<\/code><span class="muted fr-small"> — le service de données n&#x27;a pas répondu/);
  assert.match(bad, /utilisateur3@exemple\.test/);
  // Les erreurs des utilisateurs, neutres : pas en gros comme une alerte.
  const healthy = render(snapshot("healthy"));
  assert.match(healthy, /Échecs d&#x27;aujourd&#x27;hui dus au service/);
  assert.match(healthy, /erreur du programme [\d\s ]+ <span class="muted">\(utilisateurs\)/);
});
