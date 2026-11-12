// État de santé de funrun déduit de l'instantané (page admin « Fonctions ») :
// un statut, les raisons, depuis quand, et la chronologie des événements.
// Fonctions pures, testées dans tests/funrunHealth.test.ts. Tolère un funrun
// plus ancien (champs absents : la vérification correspondante est sautée).
import {
  OUTCOME_LABELS, SERVICE_OUTCOMES, BUCKET_MS, downtimes, failed, fmtBytes, fmtDuration, fmtMs, fmtPct, trendSlots,
  type Bucket, type Entry, type OutcomeName, type Snapshot,
} from "./funrun";

export type Tone = "good" | "warn" | "bad" | "muted";
export type Reason = { level: "warn" | "bad"; title: string; detail: string; since: number | null; anchor: string };
export type Health = { level: "good" | "warn" | "bad"; reasons: Reason[]; since: number };

/** Seuils de la page (affichés dans la section « Réglages » pour qu'on sache d'où vient une couleur). */
export const T = {
  /** Fenêtre « maintenant » : 3 tranches de 5 min. */
  windowBuckets: 3,
  /** Part des exécutions en échec à cause du service (mémoire, sandbox, panne interne). */
  serviceFailWarn: 0.01, serviceFailBad: 0.05,
  /** En dessous, une part n'a pas de sens : seul le nombre compte. */
  minAttempts: 20,
  /** Part des exécutions en échec à cause des programmes eux-mêmes. */
  programFailWarn: 0.5,
  /** Occupation d'une capacité (exécutions, sandboxes, lectures en attente, processus). */
  busyWarn: 0.9,
  /** Âge du plus ancien job prêt mais pas encore lancé. */
  queueAgeWarnMs: 60_000, queueAgeBadMs: 5 * 60_000,
  memoryWarn: 0.85, memoryBad: 0.95,
  storageWarn: 0.9, storageBad: 0.98,
  webhookAgeWarnMs: 5 * 60_000, webhookAgeBadMs: 30 * 60_000,
  /** Échecs consécutifs des appels au service de données. */
  upstreamBadFailures: 3,
  upstreamRecentMs: 5 * 60_000,
  /** Plus aucune nouvelle publication reçue depuis. */
  dataStaleMs: 30 * 60_000,
  restartRecentMs: 10 * 60_000,
  incidentRecentMs: 15 * 60_000,
  throttleWarn: 0.05,
} as const;

/** Couleur d'une valeur rapportée à sa limite. */
export const shareTone = (used: number | null | undefined, limit: number | null | undefined, warn: number = T.busyWarn, bad: number = 1): Tone => {
  if (used == null || !limit) return "muted";
  const x = used / limit;
  return x >= bad ? "bad" : x >= warn ? "warn" : "good";
};

export type Window = { attempts: number; failed: number; serviceFailed: number; refused: number; buckets: number; from: number };

/** Somme des dernières tranches (la tranche en cours comprise). */
export function recent(trend: Bucket[], now: number, buckets: number = T.windowBuckets): Window {
  const slots = trendSlots(trend, now, buckets);
  const w: Window = { attempts: 0, failed: 0, serviceFailed: 0, refused: 0, buckets, from: now - (now % BUCKET_MS) - (buckets - 1) * BUCKET_MS };
  for (const b of slots) if (b) { w.attempts += b.attempts; w.failed += b.failed; w.serviceFailed += b.serviceFailed; w.refused += b.refused; }
  return w;
}

/** Début de la série de tranches consécutives (jusqu'à la dernière) où `cond` est vrai ; null sinon. */
export function sinceWhen(trend: Bucket[], now: number, cond: (b: Bucket) => boolean): number | null {
  const slots = trendSlots(trend, now);
  let since: number | null = null;
  for (let i = slots.length - 1; i >= 0; i--) {
    const b = slots[i];
    if (!b || !cond(b)) {
      // La tranche en cours peut être encore vide : on regarde la précédente.
      if (i === slots.length - 1 && since === null) continue;
      break;
    }
    since = b.t;
  }
  return since;
}

const lastIncident = (entries: Entry[]) => entries.reduce<number | null>((m, e) => (m == null || e.updatedAt > m ? e.updatedAt : m), null);

export function assess(s: Snapshot): Health {
  const now = s.now, cfg = s.config, c = s.capacity, h = s.health;
  const reasons: Reason[] = [];
  const add = (level: "warn" | "bad", anchor: string, title: string, detail: string, since: number | null = null) =>
    reasons.push({ level, title, detail, since, anchor });

  if (h.stopping) add("bad", "sante", "Arrêt en cours", "funrun s'arrête : plus aucune exécution n'est lancée.");
  if (h.probe && !h.probe.ok) add("bad", "sante", "Contrôle d'isolation des sandboxes en échec", h.probe.message || "Le contrôle fait au démarrage a échoué.", h.probe.at);
  const li = h.liveIndex;
  if (li.enabled && !li.running) add("bad", "sante", "Index des heures ouvertes arrêté", `Les programmes ne voient plus les heures en cours. Dernière sortie : ${li.lastExit || "inconnue"}.`, li.lastExitAt);
  else if (li.enabled && li.lastExitAt && now - li.lastExitAt < T.incidentRecentMs)
    add("warn", "sante", "Index des heures ouvertes redémarré", `${li.restarts} redémarrage(s) depuis le lancement ; dernier : ${li.lastExit || "?"}.`, li.lastExitAt);

  // Échecs et refus, 15 dernières minutes.
  const w = recent(s.trend, now);
  const svcShare = w.attempts ? w.serviceFailed / w.attempts : 0;
  if (w.serviceFailed > 0) {
    const bad = w.attempts >= T.minAttempts ? svcShare >= T.serviceFailBad : w.serviceFailed >= 3;
    const warn = bad || w.attempts < T.minAttempts || svcShare >= T.serviceFailWarn;
    if (warn) add(bad ? "bad" : "warn", "erreurs", "Exécutions en échec à cause du service",
      `${w.serviceFailed} sur ${w.attempts} en 15 min (${fmtPct(svcShare)}) : mémoire, sandbox ou panne interne.`,
      sinceWhen(s.trend, now, (b) => b.serviceFailed > 0));
  }
  const progFailed = w.failed - w.serviceFailed;
  if (w.attempts >= T.minAttempts && progFailed / w.attempts >= T.programFailWarn)
    add("warn", "erreurs", "Beaucoup d'échecs des programmes", `${progFailed} sur ${w.attempts} en 15 min (${fmtPct(progFailed / w.attempts)}). Souvent un programme d'un compte : voir « Qui consomme ».`,
      sinceWhen(s.trend, now, (b) => b.attempts > 0 && (b.failed - b.serviceFailed) / b.attempts >= T.programFailWarn));
  if (w.refused > 0) add("warn", "capacite", "Lancements refusés (file pleine)", `${w.refused} refus en 15 min : un compte a atteint sa file (${cfg.accountQueued} max) ou le service est plein.`,
    sinceWhen(s.trend, now, (b) => b.refused > 0));

  // Capacité en direct.
  if (c.running >= cfg.maxRunning * T.busyWarn) add("warn", "capacite", "Exécutions presque au maximum", `${c.running} en cours pour ${cfg.maxRunning} permises.`,
    sinceWhen(s.trend, now, (b) => b.maxRunning >= cfg.maxRunning * T.busyWarn));
  if (c.sandboxes >= cfg.maxSandboxes * T.busyWarn) add("warn", "capacite", "Sandboxes presque toutes utilisées", `${c.sandboxes} sur ${cfg.maxSandboxes}.`,
    sinceWhen(s.trend, now, (b) => b.maxSandboxes >= cfg.maxSandboxes * T.busyWarn));
  if (c.waiting >= cfg.maxWaiting) add("warn", "capacite", "Trop de jobs attendent d'autres jobs", `${c.waiting} pour ${cfg.maxWaiting} permis.`);
  if (c.oldestReadyAt != null) {
    const age = now - c.oldestReadyAt;
    if (age >= T.queueAgeWarnMs) add(age >= T.queueAgeBadMs ? "bad" : "warn", "capacite", "Des jobs prêts attendent leur tour",
      `Le plus ancien attend depuis ${fmtDuration(age)} (${c.queued} en file).`, c.oldestReadyAt);
  }
  const hr = s.heldReads, maxHeld = cfg.heldReadsMax;
  if (hr && maxHeld && hr.held >= maxHeld * T.busyWarn) add("warn", "capacite", "Lectures en attente presque au plafond", `${hr.held} sur ${maxHeld} : au-delà, les clients reçoivent une réponse immédiate et relancent plus souvent.`);

  // Ressources du conteneur.
  const cg = c.cgroup;
  if (cg?.memoryMaxBytes && cg.memoryBytes != null) {
    const x = cg.memoryBytes / cg.memoryMaxBytes;
    if (x >= T.memoryWarn) add(x >= T.memoryBad ? "bad" : "warn", "ressources", "Mémoire du conteneur presque pleine", `${fmtBytes(cg.memoryBytes)} sur ${fmtBytes(cg.memoryMaxBytes)} (${fmtPct(x)}).`);
  }
  if (cg?.pidsMax && cg.pids != null && cg.pids >= cg.pidsMax * T.busyWarn) add("warn", "ressources", "Presque plus de processus disponibles", `${cg.pids} sur ${cg.pidsMax}.`);
  const st = s.storage;
  if (st?.enabled && st.diskCapBytes) {
    const x = st.committedBytes / st.diskCapBytes;
    if (x >= T.storageWarn || st.nearCap) add(x >= T.storageBad ? "bad" : "warn", "ressources", "Stockage des comptes presque plein", `${fmtBytes(st.committedBytes)} sur ${fmtBytes(st.diskCapBytes)} (${fmtPct(x)}) : au plafond, les écritures échouent.`);
  }

  // Webhooks.
  const wh = s.webhooks;
  if (wh?.oldestPendingAgeMs != null && wh.oldestPendingAgeMs >= T.webhookAgeWarnMs)
    add(wh.oldestPendingAgeMs >= T.webhookAgeBadMs ? "bad" : "warn", "webhooks", "Webhooks en retard", `${wh.pending} en attente, le plus ancien depuis ${fmtDuration(wh.oldestPendingAgeMs)}.`, now - wh.oldestPendingAgeMs);
  else if (wh && wh.slowAccounts > 0) add("warn", "webhooks", "Webhooks lents", `${wh.slowAccounts} compte(s) dont le serveur répond lentement ou échoue.`);

  // Service de données (token-api).
  const up = h.upstream;
  if (up) {
    if (up.consecutiveFailures >= T.upstreamBadFailures)
      add("bad", "sante", "Service de données injoignable", `${up.consecutiveFailures} appels de suite en échec (${up.lastFailureCode ?? "?"}).`, up.lastOkAt);
    else if (up.lastFailureAt && now - up.lastFailureAt < T.upstreamRecentMs && up.consecutiveFailures > 0)
      add("warn", "sante", "Appels au service de données en échec", `Dernier échec ${fmtDuration(now - up.lastFailureAt)} avant cet instantané (${up.lastFailureCode ?? "?"}).`, up.lastFailureAt);
    if (up.newestEventSeenAt && now - up.newestEventSeenAt >= T.dataStaleMs)
      add("warn", "sante", "Aucune nouvelle donnée de marché reçue", `Dernière publication vue il y a ${fmtDuration(now - up.newestEventSeenAt)}.`, up.newestEventSeenAt);
  }

  // Redémarrages et incidents récents.
  // Un tout premier démarrage (aucun arrêt connu) n'est pas un redémarrage.
  const last = downtimes(s.starts)[0];
  if (s.uptimeMs < T.restartRecentMs && last) {
    add(last && !last.clean ? "bad" : "warn", "evenements", last && !last.clean ? "Redémarré après un arrêt brutal" : "Redémarré récemment",
      `En marche depuis ${fmtDuration(s.uptimeMs)}.`, s.startedAt);
  }
  const fresh = s.incidents.filter((e) => now - e.updatedAt < T.incidentRecentMs);
  if (fresh.length) {
    const n = fresh.reduce((k, e) => k + e.count, 0);
    add("warn", "evenements", "Incidents du service", `${n} en 15 min : ${[...new Set(fresh.map((e) => e.kind))].slice(0, 4).join(", ")}.`,
      Math.min(...fresh.map((e) => e.at)));
  }

  reasons.sort((a, b) => (a.level === b.level ? 0 : a.level === "bad" ? -1 : 1));
  const level = reasons.some((r) => r.level === "bad") ? "bad" : reasons.length ? "warn" : "good";
  let since: number;
  if (level === "good") {
    // Sain depuis le dernier signe de problème (ou le démarrage).
    const problem = [...s.trend].reverse().find((b) => b.serviceFailed > 0 || b.refused > 0);
    const marks = [s.startedAt, lastIncident(s.incidents), lastIncident(s.serviceFailures ?? []), problem ? problem.t + BUCKET_MS : null];
    since = Math.max(...marks.filter((m): m is number => m != null));
  } else {
    const known = reasons.map((r) => r.since).filter((m): m is number => m != null);
    since = known.length ? Math.min(...known) : now;
  }
  return { level, reasons, since: Math.min(since, now) };
}

/** Causes d'échec d'aujourd'hui (tous comptes), de la plus fréquente à la moins fréquente. */
export function topCauses(s: Snapshot, limit = 5): { name: OutcomeName; label: string; n: number; service: boolean }[] {
  const today = s.days.at(-1);
  if (!today) return [];
  return (Object.keys(OUTCOME_LABELS) as OutcomeName[])
    .filter((k) => k !== "ok" && k !== "cancelled" && (today.outcomes[k] ?? 0) > 0)
    .map((k) => ({ name: k, label: OUTCOME_LABELS[k], n: today.outcomes[k], service: SERVICE_OUTCOMES.includes(k) }))
    .sort((a, b) => b.n - a.n)
    .slice(0, limit);
}

/** Codes d'erreur les plus vus parmi les échecs gardés (les 50 derniers de chaque liste). */
export function topCodes(s: Snapshot, since: number, limit = 6): { code: string; n: number; service: boolean }[] {
  const by = new Map<string, { n: number; service: boolean }>();
  for (const [list, service] of [[s.failures, false], [s.serviceFailures ?? [], true]] as const)
    for (const e of list) if (e.updatedAt >= since) {
      const v = by.get(e.code) ?? { n: 0, service };
      v.n += e.count; by.set(e.code, v);
    }
  return [...by].map(([code, v]) => ({ code, ...v })).sort((a, b) => b.n - a.n).slice(0, limit);
}

export type Event = {
  at: number; until: number; tone: Tone; kind: "service" | "programme" | "redémarrage";
  title: string; code?: string; account?: string; program?: string; count: number; detail?: string;
};

/** Événements récents, du plus récent au plus ancien : incidents, échecs, redémarrages. */
export function timeline(s: Snapshot, opts: { programs: boolean; limit?: number }): Event[] {
  const out: Event[] = [];
  for (const e of s.incidents) out.push({ at: e.at, until: e.updatedAt, tone: "bad", kind: "service", title: e.kind, code: e.code !== e.kind ? e.code : undefined, account: e.account, count: e.count, detail: e.message });
  for (const e of s.serviceFailures ?? []) out.push({ at: e.at, until: e.updatedAt, tone: "bad", kind: "service", title: `Échec dû au service : ${OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}`, code: e.code, account: e.account, program: e.program, count: e.count, detail: e.execution });
  if (opts.programs) for (const e of s.failures) out.push({ at: e.at, until: e.updatedAt, tone: e.kind === "cancelled" || e.kind === "refused" ? "muted" : "warn", kind: "programme", title: `Échec du programme : ${OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}`, code: e.code, account: e.account, program: e.program, count: e.count, detail: e.execution });
  for (const d of downtimes(s.starts)) out.push({ at: d.from, until: d.to, tone: d.clean ? "muted" : "bad", kind: "redémarrage", title: d.clean ? "Arrêt normal puis reprise" : "Arrêt brutal puis reprise", count: 1,
    detail: `${fmtDuration(d.to - d.from)} d'interruption${d.version !== d.previousVersion ? ` · version ${d.previousVersion.slice(0, 8)} → ${d.version.slice(0, 8)}` : ""}` });
  return out.sort((a, b) => b.until - a.until).slice(0, opts.limit ?? 40);
}

/** Valeurs d'une tranche pour les courbes ; null quand la donnée manque (funrun arrêté, champ absent). */
export const avgWall = (b: Bucket | null) => (b && b.wallMs != null && b.attempts > 0 ? b.wallMs / b.attempts : null);
export const failShare = (b: Bucket | null) => (b && b.attempts > 0 ? b.failed / b.attempts : null);

/** Résumé d'une latence pour l'affichage. */
export const latencyText = (p50: number | null | undefined, p95: number | null | undefined) =>
  p50 == null ? "—" : `${fmtMs(p50)} · p95 ${fmtMs(p95)}`;

export { failed };
