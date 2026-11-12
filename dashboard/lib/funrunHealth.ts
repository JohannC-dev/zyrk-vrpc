// État de santé de funrun déduit de l'instantané (page admin « Fonctions ») :
// un statut, les raisons, depuis quand, et la chronologie des événements.
// Fonctions pures, testées dans tests/funrunHealth.test.ts. Tolère un funrun
// plus ancien (champ absent : la vérification correspondante n'est pas
// faite, et l'indicateur le dit, « non évalué »).
//
// Principe : seule une gêne du SERVICE change la couleur. Ce qu'un compte
// s'inflige à lui-même (sa file pleine, ses exécutions parallèles toutes
// prises, un gros replay, ses programmes en erreur, un serveur de webhooks
// lent) est une « note » : affichée, avec les comptes concernés, mais sans
// effet sur le statut. Sinon la page virerait à l'orange pour un seul client
// et on apprendrait à ignorer ses couleurs.
//
// Règles (condition → niveau) :
//  - arrêt en cours → rouge ; contrôle d'isolation des sandboxes en échec → rouge
//  - index des heures en cours arrêté → rouge ; redémarré il y a moins de 15 min → orange
//  - échecs dus au service sur 15 min : ≥ 20 exécutions : orange dès 1 %, rouge dès 5 % ;
//    moins de 20 : orange dès 1 échec, rouge dès 3
//  - exécutions en cours ≥ 90 % du maximum → orange ; sandboxes ≥ 90 % → orange ;
//    jobs qui attendent d'autres jobs au maximum → orange ; lectures en attente ≥ 90 % → orange
//  - jobs prêts qui POURRAIENT démarrer (compte avec une place libre, programme pas en
//    déploiement, compte non refusé : `capacity.runnable`) : le plus ancien attend
//    ≥ 1 min → orange, ≥ 5 min → rouge. Les jobs retenus par leur compte → note.
//  - mémoire du conteneur sans le cache récupérable (memory.current − inactive_file) :
//    orange dès 85 %, rouge dès 95 % ; funrun plus ancien (cache compris) : orange dès 95 %, jamais rouge
//  - processus ≥ 90 % du plafond → orange
//  - stockage des comptes (part donnée par funrun, `usedFraction` / `nearCap`) :
//    orange dès 90 % ou `nearCap`, rouge dès 98 %
//  - webhooks en attente depuis ≥ 5 min (rouge ≥ 30 min) chez un compte dont le serveur
//    répond normalement → orange / rouge ; seulement chez des comptes lents → note
//  - service de données : 3 échecs de suite → rouge ; un échec il y a moins de 5 min → orange
//  - gateway (vérification des comptes), compté à part : mêmes seuils
//  - flux de marché : funrun le lit (lecture il y a moins de 5 min) et rien de nouveau
//    depuis 30 min (ni depuis le début de la série de lectures) → orange ;
//    funrun ne le lit pas (aucun abonnement) → rien à évaluer
//  - redémarré il y a moins de 10 min → orange (rouge après un arrêt brutal)
//  - incidents du service dans les 15 dernières minutes → orange
//  - notes : refus de lancement (file du compte pleine), échecs des programmes ≥ 50 %,
//    comptes retenus par leurs propres limites, webhooks lents chez un compte
//
// Cause probable (CAUSES ci-dessous) : quand une raison en explique d'autres
// (mémoire pleine → sandboxes qui plantent → exécutions en échec → file et
// webhooks en retard), elle est affichée d'abord et les autres sont repliées
// dessous, jamais cachées. Règles fixes, sans calcul de corrélation.
import {
  OUTCOME_LABELS, SERVICE_OUTCOMES, BUCKET_MS, HELD_BY_LABELS, codeLabel, downtimes, failed, fmtBytes, fmtDuration, fmtMs, fmtPct, trendSlots,
  type Bucket, type CallStats, type Entry, type HeldBy, type OutcomeName, type Snapshot,
} from "./funrun";

/** `na` : le seuil ne peut pas être évalué (funrun plus ancien, donnée absente). */
export type Tone = "good" | "warn" | "bad" | "muted" | "na";
/** `note` : affiché, sans effet sur le statut. */
export type Level = "warn" | "bad" | "note";
export type Reason = {
  id: string; level: Level; component: string; title: string; detail: string; since: number | null; anchor: string;
  /** Comptes concernés (la page affiche leur e-mail). */
  accounts?: string[];
};
export type Group = { cause: Reason; why: string; consequences: Reason[] };
export type Health = {
  level: "good" | "warn" | "bad";
  /** Raisons orange et rouges, rouges d'abord. */
  reasons: Reason[];
  /** Causes probables et leurs conséquences (chaque raison n'apparaît qu'une fois, ici ou dans `others`). */
  groups: Group[];
  /** Raisons non rattachées à une cause, rouges d'abord puis par composant. */
  others: Reason[];
  notes: Reason[];
  since: number;
};

/** Seuils de la page (affichés dans la section « Réglages » pour qu'on sache d'où vient une couleur). */
export const T = {
  /** Fenêtre « maintenant » : 3 périodes de 5 min. */
  windowBuckets: 3,
  /** Part des exécutions en échec à cause du service (mémoire, sandbox, panne interne). */
  serviceFailWarn: 0.01, serviceFailBad: 0.05,
  /** En dessous, une part n'a pas de sens : seul le nombre compte. */
  minAttempts: 20,
  /** Part des exécutions en échec à cause des programmes eux-mêmes (note). */
  programFailWarn: 0.5,
  /** Occupation d'une capacité (exécutions, sandboxes, lectures en attente, processus). */
  busyWarn: 0.9,
  /** Âge du plus ancien job prêt qui pourrait démarrer. */
  queueAgeWarnMs: 60_000, queueAgeBadMs: 5 * 60_000,
  /** Mémoire sans le cache récupérable. */
  memoryWarn: 0.85, memoryBad: 0.95,
  /** Mémoire cache comprise (funrun plus ancien) : orange seulement, plus tard. */
  memoryWithCacheWarn: 0.95,
  storageWarn: 0.9, storageBad: 0.98,
  webhookAgeWarnMs: 5 * 60_000, webhookAgeBadMs: 30 * 60_000,
  /** Échecs consécutifs des appels au service de données (ou à la gateway). */
  upstreamBadFailures: 3,
  upstreamRecentMs: 5 * 60_000,
  /** funrun lit le flux si sa dernière lecture date de moins que ça. */
  feedReadingMs: 5 * 60_000,
  /** Lu sans aucune nouvelle publication depuis. */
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

/** Somme des dernières périodes (celle en cours comprise). */
export function recent(trend: Bucket[], now: number, buckets: number = T.windowBuckets): Window {
  const slots = trendSlots(trend, now, buckets);
  const w: Window = { attempts: 0, failed: 0, serviceFailed: 0, refused: 0, buckets, from: now - (now % BUCKET_MS) - (buckets - 1) * BUCKET_MS };
  for (const b of slots) if (b) { w.attempts += b.attempts; w.failed += b.failed; w.serviceFailed += b.serviceFailed; w.refused += b.refused; }
  return w;
}

/** Début de la série de périodes consécutives (jusqu'à la dernière) où `cond` est vrai ; null sinon. */
export function sinceWhen(trend: Bucket[], now: number, cond: (b: Bucket) => boolean): number | null {
  const slots = trendSlots(trend, now);
  let since: number | null = null;
  for (let i = slots.length - 1; i >= 0; i--) {
    const b = slots[i];
    if (!b || !cond(b)) {
      // La période en cours peut être encore vide : on regarde la précédente.
      if (i === slots.length - 1 && since === null) continue;
      break;
    }
    since = b.t;
  }
  return since;
}

const lastIncident = (entries: Entry[]) => entries.reduce<number | null>((m, e) => (m == null || e.updatedAt > m ? e.updatedAt : m), null);

/** Mémoire du conteneur prise en compte pour l'alerte : sans le cache que le noyau libère seul, si funrun le donne. */
export function memoryUse(cg: NonNullable<Snapshot["capacity"]["cgroup"]>): { used: number; cache: number | null } | null {
  if (cg.memoryBytes == null) return null;
  const cache = cg.memoryInactiveFileBytes ?? null;
  return { used: cache == null ? cg.memoryBytes : Math.max(0, cg.memoryBytes - cache), cache };
}

/** Couleur de la mémoire du conteneur (mêmes seuils que la santé). */
export function memoryTone(cg: Snapshot["capacity"]["cgroup"]): Tone {
  const m = cg ? memoryUse(cg) : null;
  if (!cg?.memoryMaxBytes || !m) return "na";
  const x = m.used / cg.memoryMaxBytes;
  if (m.cache == null) return x >= T.memoryWithCacheWarn ? "warn" : "good";
  return x >= T.memoryBad ? "bad" : x >= T.memoryWarn ? "warn" : "good";
}

/** Part du stockage utilisée, telle que funrun la calcule (sinon recalculée, funrun plus ancien). */
export function storageShare(st: Snapshot["storage"]): number | null {
  if (!st?.enabled || !st.diskCapBytes) return null;
  return st.usedFraction ?? st.committedBytes / st.diskCapBytes;
}
export function storageTone(st: Snapshot["storage"]): Tone {
  const x = storageShare(st);
  if (x == null || !st?.enabled) return "muted";
  return x >= T.storageBad ? "bad" : x >= T.storageWarn || st.nearCap ? "warn" : "good";
}

/** Âge du plus ancien job qui pourrait démarrer ; `undefined` : non évaluable (funrun plus ancien). */
export function runnableAge(s: Snapshot): number | null | undefined {
  const r = s.capacity.runnable;
  if (!r) return undefined;
  return r.oldestAt == null ? null : Math.max(0, s.now - r.oldestAt);
}
export function queueTone(s: Snapshot): Tone {
  const age = runnableAge(s);
  if (age === undefined) return "na";
  return age == null ? "good" : age >= T.queueAgeBadMs ? "bad" : age >= T.queueAgeWarnMs ? "warn" : "good";
}

/** Part des périodes où le CPU a été freiné par la limite du conteneur (null : non disponible). */
export function cpuThrottle(cg: Snapshot["capacity"]["cgroup"]): { share: number; exact: boolean } | null {
  if (cg?.cpuPeriods != null && cg.cpuThrottledPeriods != null) return cg.cpuPeriods > 0 ? { share: cg.cpuThrottledPeriods / cg.cpuPeriods, exact: true } : { share: 0, exact: true };
  return null;
}

/** Les comptes concernés par une note (les plus touchés d'abord). */
const top = (rows: { account: string; n: number }[], k = 3) => {
  const by = new Map<string, number>();
  for (const r of rows) if (r.n > 0) by.set(r.account, (by.get(r.account) ?? 0) + r.n);
  return [...by].sort((a, b) => b[1] - a[1]).slice(0, k).map(([a]) => a);
};

/** Une cause probable et ce qu'elle explique (identifiants des raisons). Première cause présente servie d'abord. */
export const CAUSES: { id: string; explains: string[]; why: string }[] = [
  { id: "stopping", explains: ["queue", "running", "serviceFailures", "incidents"], why: "funrun s'arrête : plus rien n'est lancé." },
  { id: "memory", explains: ["serviceFailures", "incidents", "sandboxes", "queue", "running", "webhooksLate", "heldReads"],
    why: "Mémoire pleine : les sandboxes plantent ou sont tuées, les exécutions échouent ou traînent, la file et les webhooks prennent du retard." },
  { id: "restart", explains: ["serviceFailures", "incidents", "liveIndexRestarted"], why: "Redémarrage : les exécutions en cours ont été interrompues." },
  { id: "data", explains: ["serviceFailures", "dataStale", "incidents"], why: "Service de données injoignable : les lectures de l'historique échouent." },
  { id: "gateway", explains: ["queue", "serviceFailures"], why: "Gateway injoignable : funrun ne peut pas vérifier les comptes, les jobs ne démarrent pas." },
  { id: "running", explains: ["queue", "heldReads", "waiting", "sandboxes"], why: "Toutes les exécutions sont prises : les jobs prêts attendent leur tour." },
];

const COMPONENTS = ["service", "mémoire", "sandboxes", "exécutions", "file", "données", "gateway", "stockage", "webhooks", "index", "redémarrage", "incidents", "comptes"];

/** Rattache les conséquences à leur cause probable ; chaque raison une seule fois. */
export function group(reasons: Reason[]): { groups: Group[]; others: Reason[] } {
  const byId = new Map(reasons.map((r) => [r.id, r]));
  const owner = new Map<string, string>(); // conséquence -> racine
  const groups: Group[] = [];
  for (const c of CAUSES) {
    const cause = byId.get(c.id);
    if (!cause) continue;
    // Une cause déjà expliquée par une autre range ses conséquences sous la même racine.
    const root = owner.get(c.id) ?? c.id;
    const taken = c.explains.filter((id) => id !== root && byId.has(id) && !owner.has(id) && !groups.some((g) => g.cause.id === id));
    if (!taken.length) continue;
    let g = groups.find((x) => x.cause.id === root);
    if (!g) { g = { cause, why: c.why, consequences: [] }; groups.push(g); }
    for (const id of taken) { owner.set(id, root); g.consequences.push(byId.get(id)!); }
  }
  const sev = (r: Reason) => (r.level === "bad" ? 0 : 1);
  for (const g of groups) g.consequences.sort((a, b) => sev(a) - sev(b));
  const used = new Set([...groups.map((g) => g.cause.id), ...owner.keys()]);
  const others = reasons.filter((r) => !used.has(r.id))
    .sort((a, b) => sev(a) - sev(b) || COMPONENTS.indexOf(a.component) - COMPONENTS.indexOf(b.component));
  return { groups, others };
}

export function assess(s: Snapshot): Health {
  const now = s.now, cfg = s.config, c = s.capacity, h = s.health;
  const all: Reason[] = [];
  const add = (level: Level, id: string, component: string, anchor: string, title: string, detail: string, since: number | null = null, accounts?: string[]) =>
    all.push({ id, level, component, title, detail, since, anchor, ...(accounts?.length ? { accounts } : {}) });

  if (h.stopping) add("bad", "stopping", "service", "sante", "Arrêt en cours", "funrun s'arrête : plus aucune exécution n'est lancée.");
  if (h.probe && !h.probe.ok) add("bad", "probe", "sandboxes", "sante", "Contrôle d'isolation des sandboxes en échec", h.probe.message || "Le contrôle fait au démarrage a échoué.", h.probe.at);
  const li = h.liveIndex;
  if (li.enabled && !li.running) add("bad", "liveIndexDown", "index", "sante", "Index des heures en cours arrêté", `Les programmes ne voient plus l'heure qui n'est pas encore close. Dernière sortie : ${li.lastExit || "inconnue"}.`, li.lastExitAt);
  else if (li.enabled && li.lastExitAt && now - li.lastExitAt < T.incidentRecentMs)
    add("warn", "liveIndexRestarted", "index", "sante", "Index des heures en cours redémarré", `${li.restarts} redémarrage(s) depuis le lancement ; dernier : ${li.lastExit || "?"}.`, li.lastExitAt);

  // Échecs et refus, 15 dernières minutes.
  const w = recent(s.trend, now);
  const svcShare = w.attempts ? w.serviceFailed / w.attempts : 0;
  if (w.serviceFailed > 0) {
    const bad = w.attempts >= T.minAttempts ? svcShare >= T.serviceFailBad : w.serviceFailed >= 3;
    const warn = bad || w.attempts < T.minAttempts || svcShare >= T.serviceFailWarn;
    if (warn) add(bad ? "bad" : "warn", "serviceFailures", "exécutions", "erreurs", "Exécutions en échec à cause du service",
      `${w.serviceFailed} sur ${w.attempts} en 15 min (${fmtPct(svcShare)}) : mémoire, sandbox ou panne interne.`,
      sinceWhen(s.trend, now, (b) => b.serviceFailed > 0));
  }
  const progFailed = w.failed - w.serviceFailed;
  if (w.attempts >= T.minAttempts && progFailed / w.attempts >= T.programFailWarn)
    add("note", "programFailures", "comptes", "qui", "Beaucoup d'échecs des programmes eux-mêmes", `${progFailed} sur ${w.attempts} en 15 min (${fmtPct(progFailed / w.attempts)}) : erreurs dans le code des utilisateurs, pas du service.`,
      sinceWhen(s.trend, now, (b) => b.attempts > 0 && (b.failed - b.serviceFailed) / b.attempts >= T.programFailWarn),
      top((s.programs?.top ?? []).map((p) => ({ account: p.account, n: p.failed - p.serviceFailed }))));
  // Tous les refus viennent de la file du compte (`service_capacity` est le nom
  // historique du code renvoyé aux utilisateurs) : jamais la faute du service.
  if (w.refused > 0) add("note", "refusals", "comptes", "qui", "Lancements refusés : file du compte pleine",
    `${w.refused} refus en 15 min : ces comptes avaient déjà ${cfg.accountQueued} jobs en file, leur limite. Le service n'est pas en cause.`,
    sinceWhen(s.trend, now, (b) => b.refused > 0),
    top([...(s.programs?.top ?? []).map((p) => ({ account: p.account, n: p.refused })), ...s.accounts.map((a) => ({ account: a.account, n: a.today.outcomes.refused ?? 0 }))]));

  // Capacité en direct.
  if (c.running >= cfg.maxRunning * T.busyWarn) add("warn", "running", "exécutions", "capacite", "Exécutions presque au maximum", `${c.running} en cours pour ${cfg.maxRunning} permises.`,
    sinceWhen(s.trend, now, (b) => b.maxRunning >= cfg.maxRunning * T.busyWarn));
  if (c.sandboxes >= cfg.maxSandboxes * T.busyWarn) add("warn", "sandboxes", "sandboxes", "capacite", "Sandboxes presque toutes utilisées", `${c.sandboxes} sur ${cfg.maxSandboxes}.`,
    sinceWhen(s.trend, now, (b) => b.maxSandboxes >= cfg.maxSandboxes * T.busyWarn));
  if (c.waiting >= cfg.maxWaiting) add("warn", "waiting", "exécutions", "capacite", "Trop de jobs attendent d'autres jobs", `${c.waiting} pour ${cfg.maxWaiting} permis.`);
  const age = runnableAge(s);
  if (age != null && age >= T.queueAgeWarnMs) {
    const r = c.runnable!;
    add(age >= T.queueAgeBadMs ? "bad" : "warn", "queue", "file", "capacite", "Des jobs pourraient démarrer mais attendent",
      `Le plus ancien attend depuis ${fmtDuration(age)} ; ${r.jobs} job(s) de ${r.accounts} compte(s) que rien ne retient côté compte : le service manque de place (exécutions, sandboxes) ou la gateway ne répond pas.`, r.oldestAt);
  }
  const held = c.heldBack ? Object.values(c.heldBack).reduce((n, v) => n + v, 0) : 0;
  if (held > 0) {
    const kinds = (Object.entries(c.heldBack!) as [HeldBy, number][]).filter(([, n]) => n > 0).map(([k, n]) => `${n} car ${HELD_BY_LABELS[k]}`);
    add("note", "accountsWaiting", "comptes", "qui", "Des comptes attendent à cause de leurs propres limites",
      `${held} job(s) prêts restent en file exprès : ${kinds.join(", ")}. Normal tant que le service a de la place.`, null,
      top(s.accounts.filter((a) => a.heldBy).map((a) => ({ account: a.account, n: a.ready ?? a.queued }))));
  }
  const hr = s.heldReads, maxHeld = cfg.heldReadsMax;
  if (hr && maxHeld && hr.held >= maxHeld * T.busyWarn) add("warn", "heldReads", "exécutions", "capacite", "Lectures en attente presque au plafond", `${hr.held} sur ${maxHeld} : au-delà, les clients reçoivent une réponse immédiate et relancent plus souvent.`);

  // Ressources du conteneur.
  const cg = c.cgroup;
  const mem = cg ? memoryUse(cg) : null;
  if (cg?.memoryMaxBytes && mem) {
    const x = mem.used / cg.memoryMaxBytes, tone = memoryTone(cg);
    if (tone === "warn" || tone === "bad") add(tone, "memory", "mémoire", "ressources", "Mémoire du conteneur presque pleine",
      mem.cache == null
        ? `${fmtBytes(mem.used)} sur ${fmtBytes(cg.memoryMaxBytes)} (${fmtPct(x)}), cache compris : funrun trop ancien pour séparer le cache que le noyau libère seul.`
        : `${fmtBytes(mem.used)} sur ${fmtBytes(cg.memoryMaxBytes)} (${fmtPct(x)}) sans compter ${fmtBytes(mem.cache)} de cache que le noyau libère seul.`);
  }
  if (cg?.pidsMax && cg.pids != null && cg.pids >= cg.pidsMax * T.busyWarn) add("warn", "pids", "sandboxes", "ressources", "Presque plus de processus disponibles", `${cg.pids} sur ${cg.pidsMax}.`);
  const st = s.storage, stx = storageShare(st), stTone = storageTone(st);
  if (st?.enabled && stx != null && (stTone === "warn" || stTone === "bad"))
    add(stTone, "storage", "stockage", "ressources", "Stockage des comptes presque plein", `${fmtBytes(st.committedBytes)} sur ${fmtBytes(st.diskCapBytes)} (${fmtPct(stx)}) : au plafond, les écritures échouent.`);

  // Webhooks : un retard chez un compte dont le serveur est lent est son affaire.
  const wh = s.webhooks;
  if (wh) {
    const late = wh.accounts.filter((a) => a.oldestPendingAgeMs != null && a.oldestPendingAgeMs >= T.webhookAgeWarnMs);
    const ours = late.filter((a) => !a.slow);
    // Le plus en retard n'est pas listé (hors des comptes listés) : on ne sait pas qui, compté comme service.
    const unlisted = late.length === 0 && wh.oldestPendingAgeMs != null && wh.oldestPendingAgeMs >= T.webhookAgeWarnMs;
    if (ours.length || unlisted) {
      const oldest = unlisted ? wh.oldestPendingAgeMs! : Math.max(...ours.map((a) => a.oldestPendingAgeMs!));
      add(oldest >= T.webhookAgeBadMs ? "bad" : "warn", "webhooksLate", "webhooks", "qui", "Webhooks en retard",
        `${unlisted ? wh.pending : ours.reduce((n, a) => n + a.pending, 0)} en attente, le plus ancien depuis ${fmtDuration(oldest)}, chez des comptes dont le serveur répond normalement : le retard vient de funrun.`, now - oldest,
        top(ours.map((a) => ({ account: a.account, n: a.pending }))));
    }
    const slow = late.filter((a) => a.slow);
    if (slow.length || wh.slowAccounts > 0)
      add("note", "webhooksSlow", "comptes", "qui", "Webhooks lents chez certains comptes",
        `${Math.max(wh.slowAccounts, slow.length)} compte(s) dont le serveur répond lentement ou échoue${slow.length ? ` ; ${slow.reduce((n, a) => n + a.pending, 0)} message(s) en attente chez eux` : ""}.`, null,
        top([...slow, ...wh.accounts.filter((a) => a.slow)].map((a) => ({ account: a.account, n: a.pending + 1 }))));
  }

  // Service de données (token-api) et gateway, comptés à part.
  const up = h.upstream;
  const calls = (x: CallStats, id: string, comp: string, what: string, down: string) => {
    if (x.consecutiveFailures >= T.upstreamBadFailures)
      add("bad", id, comp, "sante", down, `${x.consecutiveFailures} appels de suite en échec (${x.lastFailureCode ?? "?"}${codeLabel(x.lastFailureCode) ? ` : ${codeLabel(x.lastFailureCode)}` : ""}).`, x.lastOkAt);
    else if (x.lastFailureAt && now - x.lastFailureAt < T.upstreamRecentMs && x.consecutiveFailures > 0)
      add("warn", `${id}Recent`, comp, "sante", `Appels ${what} en échec`, `Dernier échec ${fmtDuration(now - x.lastFailureAt)} avant cet instantané (${x.lastFailureCode ?? "?"}).`, x.lastFailureAt);
  };
  if (up) {
    calls(up, "data", "données", "au service de données", "Service de données injoignable");
    if (up.gateway) calls(up.gateway, "gateway", "gateway", "à la gateway", "Gateway injoignable (vérification des comptes)");
    // Seulement si funrun lit le flux : sans abonnement, il ne le lit pas et une vieille date ne dit rien.
    const reading = up.lastEventsReadAt != null && now - up.lastEventsReadAt < T.feedReadingMs;
    if (reading) {
      const ref = Math.max(up.eventsReadingSince ?? 0, up.newestEventSeenAt ?? 0);
      if (now - ref >= T.dataStaleMs)
        add("warn", "dataStale", "données", "sante", "Le flux de marché ne donne plus rien de neuf",
          `funrun lit le flux (dernière lecture ${fmtDuration(now - up.lastEventsReadAt!)} avant cet instantané) mais aucune nouvelle publication depuis ${fmtDuration(now - ref)}.`, ref);
    }
  }

  // Redémarrages et incidents récents.
  // Un tout premier démarrage (aucun arrêt connu) n'est pas un redémarrage.
  const last = downtimes(s.starts)[0];
  if (s.uptimeMs < T.restartRecentMs && last)
    add(!last.clean ? "bad" : "warn", "restart", "redémarrage", "evenements", !last.clean ? "Redémarré après un arrêt brutal" : "Redémarré récemment",
      `En marche depuis ${fmtDuration(s.uptimeMs)}.`, s.startedAt);
  const fresh = s.incidents.filter((e) => now - e.updatedAt < T.incidentRecentMs);
  if (fresh.length) {
    const n = fresh.reduce((k, e) => k + e.count, 0);
    const kinds = [...new Set(fresh.map((e) => e.kind))].slice(0, 4).map((k) => `${k}${codeLabel(k) ? ` (${codeLabel(k)})` : ""}`);
    add("warn", "incidents", "incidents", "evenements", "Incidents du service", `${n} en 15 min : ${kinds.join(", ")}.`, Math.min(...fresh.map((e) => e.at)));
  }

  const sev = (r: Reason) => (r.level === "bad" ? 0 : 1);
  const reasons = all.filter((r) => r.level !== "note").sort((a, b) => sev(a) - sev(b));
  const notes = all.filter((r) => r.level === "note");
  const level = reasons.some((r) => r.level === "bad") ? "bad" : reasons.length ? "warn" : "good";
  let since: number;
  if (level === "good") {
    // Sain depuis le dernier signe de problème du service (ou le démarrage).
    const problem = [...s.trend].reverse().find((b) => b.serviceFailed > 0);
    const marks = [s.startedAt, lastIncident(s.incidents), lastIncident(s.serviceFailures ?? []), problem ? problem.t + BUCKET_MS : null];
    since = Math.max(...marks.filter((m): m is number => m != null));
  } else {
    const known = reasons.map((r) => r.since).filter((m): m is number => m != null);
    since = known.length ? Math.min(...known) : now;
  }
  return { level, reasons, ...group(reasons), notes, since: Math.min(since, now) };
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
  for (const e of s.incidents) out.push({ at: e.at, until: e.updatedAt, tone: "bad", kind: "service", title: codeLabel(e.kind) ? `Incident : ${codeLabel(e.kind)}` : `Incident : ${e.kind}`, code: e.code !== e.kind ? e.code : e.kind, account: e.account, count: e.count, detail: e.message });
  for (const e of s.serviceFailures ?? []) out.push({ at: e.at, until: e.updatedAt, tone: "bad", kind: "service", title: `Échec dû au service : ${OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}`, code: e.code, account: e.account, program: e.program, count: e.count, detail: e.execution });
  if (opts.programs) for (const e of s.failures) out.push({ at: e.at, until: e.updatedAt, tone: e.kind === "cancelled" || e.kind === "refused" ? "muted" : "warn", kind: "programme", title: `Échec du programme : ${OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}`, code: e.code, account: e.account, program: e.program, count: e.count, detail: e.execution });
  for (const d of downtimes(s.starts)) out.push({ at: d.from, until: d.to, tone: d.clean ? "muted" : "bad", kind: "redémarrage", title: d.clean ? "Arrêt normal puis reprise" : "Arrêt brutal puis reprise", count: 1,
    detail: `${fmtDuration(d.to - d.from)} d'interruption${d.version !== d.previousVersion ? ` · version ${d.previousVersion.slice(0, 8)} → ${d.version.slice(0, 8)}` : ""}` });
  return out.sort((a, b) => b.until - a.until).slice(0, opts.limit ?? 40);
}

/**
 * Durée moyenne d'une période pour la courbe : sur les exécutions qui ont vraiment tourné.
 * null (trou dans la courbe) quand funrun ne tournait pas, quand rien n'a tourné, ou quand
 * la période a été enregistrée avant `ranAttempts` (durée non mesurée, pas zéro).
 */
export const avgWall = (b: Bucket | null) => (b && b.wallMs != null && b.ranAttempts != null && b.ranAttempts > 0 ? b.wallMs / b.ranAttempts : null);
export const failShare = (b: Bucket | null) => (b && b.attempts > 0 ? b.failed / b.attempts : null);

/** Résumé d'une durée pour l'affichage : la médiane, et la durée sous laquelle restent 95 % des exécutions. */
export const latencyText = (p50: number | null | undefined, p95: number | null | undefined) =>
  p50 == null ? "—" : `${fmtMs(p50)} · 95 % sous ${fmtMs(p95)}`;

export { failed };
