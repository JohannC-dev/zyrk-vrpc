// Types et calculs de la page admin « Fonctions » (instantané de funrun,
// crates/funrun/src/admin.rs). Fonctions pures, testées dans tests/funrun.test.ts.

export const OUTCOMES = ["ok", "program", "cpu", "read", "wall", "memory", "sandbox", "cancelled", "budget", "limit", "infra", "refused"] as const;
export type OutcomeName = (typeof OUTCOMES)[number];
export type Outcomes = Record<OutcomeName, number>;

export const OUTCOME_LABELS: Record<OutcomeName, string> = {
  ok: "réussies",
  program: "erreur du programme",
  cpu: "limite CPU",
  read: "limite de lecture",
  wall: "trop longues",
  memory: "mémoire",
  sandbox: "sandbox (crash, arrêt)",
  cancelled: "annulées",
  budget: "budget du workflow épuisé",
  limit: "autre limite",
  infra: "panne interne",
  refused: "refusées (file du compte pleine)",
};

/** Explication courte des codes affichés (le code reste affiché, pour les journaux). */
export const CODE_LABELS: Record<string, string> = {
  program_error: "erreur dans le code du programme",
  cpu_limit: "le programme a dépassé son temps de calcul",
  read_limit: "le programme a lu trop de données",
  read_time_limit: "le programme a passé trop de temps à lire",
  query_work_limit: "requête trop lourde",
  wall_limit: "exécution trop longue",
  execution_timeout: "exécution trop longue",
  memory_limit: "le programme a dépassé sa mémoire",
  account_memory_limit: "mémoire du compte presque pleine : cette exécution, la plus grosse, a été arrêtée",
  process_memory_limit: "le processus du compte a dépassé sa mémoire",
  sandbox_crashed: "le processus du compte s'est arrêté brutalement",
  sandbox_killed: "le processus du compte a été tué",
  sandbox_memory_limit: "le processus du compte a dépassé sa mémoire",
  sandbox_preempted: "processus arrêté pour laisser la place à un autre compte (ancien comportement)",
  sandbox_draining: "processus libéré pour un autre compte qui attend : ses exécutions en cours finissent, les nouvelles attendent",
  sandbox_probe_failed: "le contrôle d'isolation au démarrage a échoué",
  history_unavailable: "le service de données n'a pas répondu",
  history_request_failed: "requête refusée par le service de données",
  upstream_unavailable: "service de données injoignable",
  invalid_upstream_response: "réponse illisible du service de données",
  authorization_unavailable: "la gateway n'a pas répondu (vérification du compte)",
  service_restarted: "exécution interrompue par un redémarrage",
  service_capacity: "file du compte pleine",
  store_error: "erreur de la base SQLite de funrun",
  claim_error: "erreur de la base au lancement d'un job",
  scheduler_error: "erreur du planificateur",
  live_index_restart: "l'index des heures en cours a redémarré",
  execution_failed: "exécution en échec",
  workflow_budget_exhausted: "budget du workflow épuisé",
  cancelled: "annulée",
  functions_disabled: "fonctions désactivées pour ce compte",
  program_not_found: "programme introuvable",
  output_limit: "sortie trop grosse",
  webhook_queue_full: "file des webhooks du compte pleine",
};
export const codeLabel = (code: string | null | undefined) => (code ? CODE_LABELS[code] ?? (code.startsWith("http_") ? `réponse HTTP ${code.slice(5)}` : null) : null);

/** Causes qui viennent du service plutôt que du code des utilisateurs. */
export const SERVICE_OUTCOMES: OutcomeName[] = ["memory", "sandbox", "infra"];

export type Usage = { attempts: number; cpuMs: number; wallMs: number; readMs: number; readBytes: number; outputBytes: number; outcomes: Outcomes };
/** Limite propre au compte qui retient ses jobs prêts (funrun les laisse en file exprès). */
export type HeldBy = "accountParallel" | "replaySlots" | "deploying" | "refused";
export const HELD_BY_LABELS: Record<HeldBy, string> = {
  accountParallel: "ses exécutions en parallèle sont toutes prises",
  replaySlots: "ses places de replay sont prises",
  deploying: "programme en cours de déploiement",
  refused: "compte refusé par la gateway",
};
export type Account = {
  account: string; running: number; waiting: number; queued: number; workflows: number;
  /** Absents d'un funrun plus ancien : jobs prêts, le plus ancien, et ce qui les retient. */
  ready?: number; oldestReadyAt?: number | null; heldBy?: HeldBy | null;
  sandbox: { rssBytes: number; idleMs: number; active: number; startedAt: number; bundles: number } | null;
  today: Usage; month: Usage;
  /** Résultats par jour UTC sur 30 jours (absent d'un funrun plus ancien). */
  daily?: { day: string; outcomes: Outcomes }[];
};
export type Entry = { id: string; at: number; updatedAt: number; kind: string; code: string; account?: string; program?: string; execution?: string; message?: string; count: number };
export type Bucket = { t: number; attempts: number; ok: number; failed: number; serviceFailed: number; cancelled: number; refused: number; cpuMs: number; readMs: number; maxRunning: number; maxReady: number; maxSandboxes: number;
  /** Absent d'un funrun plus ancien. */
  wallMs?: number;
  /** Exécutions qui ont vraiment tourné (durée moyenne = wallMs / ranAttempts). Absent : durée non mesurée. */
  ranAttempts?: number };
export type Start = { startedAt: number; version: string; lastSeenAt: number; stoppedAt: number | null };
export type Cgroup = { memoryBytes: number | null; memoryMaxBytes: number | null; memoryPeakBytes: number | null; oomKills: number | null; pids: number | null; pidsMax: number | null; cpuUsageUs: number | null; cpuThrottledUs: number | null;
  /** Absents d'un funrun plus ancien (memory.stat, cpu.stat). */
  memoryAnonBytes?: number | null; memoryInactiveFileBytes?: number | null; cpuPeriods?: number | null; cpuThrottledPeriods?: number | null } | null;

export type Snapshot = {
  schema: 1; now: number; version: string; startedAt: number; uptimeMs: number;
  starts: Start[];
  health: {
    stopping: boolean;
    probe: { ok: boolean; at: number; message: string } | null;
    liveIndex: { enabled: boolean; running: boolean; startedAt: number | null; restarts: number; lastExitAt: number | null; lastExit: string };
    /** Appels de funrun au service de données ; absent (funrun ancien) ou null (non suivi). */
    upstream?: Upstream | null;
  };
  config: { maxSandboxes: number; maxRunning: number; maxWaiting: number; sandboxRssBytes: number; sandboxIdleMs: number; accountParallel: number; accountQueued: number; execCpuMs: number; execWallMs: number; execReadMs: number; execHeapBytes: number; workflowCpuMs: number; workflowReadMs: number; workflowReadBytes: number;
    heldReadsMax?: number; heldReadsPerAccount?: number;
    /** Variables de lecture, décodeur et lots transmises aux sandboxes (absentes : réglage par défaut). */
    sandboxSwitches?: Record<string, string> };
  capacity: { sandboxes: number; sandboxesRssBytes: number; running: number; runningAccounts: number; waiting: number; queued: number; workflows: number; deploying: number; dbBytes: number; processRssBytes: number; cgroup: Cgroup;
    /** Heure de disponibilité du plus ancien job prêt à tourner (null : aucun). */
    oldestReadyAt?: number | null; sandboxesStarted?: number;
    /** Jobs prêts qui pourraient démarrer maintenant (seule la capacité du service les retient). Absent : funrun plus ancien. */
    runnable?: { jobs: number; accounts: number; oldestAt: number | null };
    /** Jobs prêts retenus exprès par les limites de leur compte. */
    heldBack?: Record<HeldBy, number> };
  sandboxes: { account: string; pid: number; startedAt: number; rssBytes: number; active: number; idleMs: number; bundles: number }[];
  accountCount: number;
  accounts: Account[];
  otherAccounts: (Omit<Account, "account" | "sandbox" | "workflows"> & { accounts: number; sandboxes: number }) | null;
  days: (Usage & { day: string })[];
  totals: Outcomes;
  incidentCounts: Record<string, number>;
  trend: Bucket[];
  failures: Entry[];
  /** Échecs dus au service (mémoire, sandbox, panne interne) : liste séparée. */
  serviceFailures: Entry[];
  incidents: Entry[];
  /** Absents d'un funrun plus ancien que ces champs. */
  latency?: Latency[];
  heldReads?: HeldReads;
  programs?: Programs;
  storage?: StorageSummary;
  webhooks?: WebhookSummary;
  replays?: ReplaySummary;
  exports?: ExportSummary;
};

export type CallStats = {
  ok: number; failed: number; consecutiveFailures: number;
  lastOkAt: number | null; lastFailureAt: number | null; lastFailureCode: string | null;
};
/** Appels au service de données (token-api) ; `gateway` à part (absent d'un funrun plus ancien, où les deux étaient mêlés). */
export type Upstream = CallStats & {
  newestEventMs: number | null; newestEventSeenAt: number | null; headSeq: number | null; streamLosses: number | null;
  gateway?: CallStats;
  /** Dernière lecture réussie du flux de marché et début de la série de lectures (null : pas lu depuis le démarrage). */
  lastEventsReadAt?: number | null; eventsReadingSince?: number | null;
};
export type Latency = { windowMs: number; coveredMs: number; samples: number; wallP50Ms: number | null; wallP95Ms: number | null; readP50Ms: number | null; readP95Ms: number | null };
export type HeldReads = { held: number; peak: number; accounts: number; granted: number; refused: number };
export type ProgramRow = { account: string; program: string; attempts: number; failed: number; serviceFailed: number; refused: number; cpuMs: number; readMs: number; wallMs: number; lastCode: string | null };
export type Programs = { since: number; programCount: number; untracked: number; top: ProgramRow[] };

export type StorageSummary =
  | { enabled: false }
  | {
      enabled: true; committedBytes: number; ledgerBytes: number; diskCapBytes: number; nearCap?: boolean; usedFraction?: number;
      accountCount: number; otherAccounts: number;
      accounts: { account: string; committedBytes: number; objects: number; areas: Record<string, number> }[];
    };
export type WebhookSummary = {
  configured: number; pending: number; failed: number; dropped: number; slowAccounts: number;
  oldestPendingAgeMs: number | null; otherAccounts: number;
  accounts: { account: string; enabled: boolean; pending: number; failed: number; oldestPendingAgeMs: number | null; dropped: number; failedTotal: number; slow: boolean }[];
};
export type ReplaySummary = {
  limits: { concurrent: number; global: number; cpuMs: number; readBytes: number; maxDeliveries: number };
  active: number; startedToday: number;
  accounts: { account: string; active: number; startedToday: number; failedToday: number }[];
};
export type ExportSummary = {
  // Limites par requête (pas de budget quotidien). Un funrun plus ancien
  // envoie à la place `dailyBytes`/`dailyReadMs` : champs alors absents.
  enabled: boolean; limits: { maxHours?: number; maxBytes?: number; readMs?: number; global?: number } | null;
  accounts: number; requests: number; bytes: number; readMs: number;
  top: { account: string; requests: number; bytes: number; readMs: number }[];
};

export const BUCKET_MS = 5 * 60_000;
/** Rafraîchissement de la page ouverte ; au-delà de STALE_MS sans réponse, alerte rouge. */
export const REFRESH_MS = 15_000;
export const STALE_MS = 45_000;

export const fmtBytes = (n: number | null | undefined) => {
  if (n == null) return "—";
  const units = ["o", "Ko", "Mo", "Go", "To"];
  let v = n, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toLocaleString("fr-FR", { maximumFractionDigits: v < 10 && i > 0 ? 1 : 0 })} ${units[i]}`;
};

export const fmtDuration = (ms: number) => {
  const s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} min`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h} h ${m % 60 ? `${m % 60} min` : ""}`.trim();
  return `${Math.floor(h / 24)} j`;
};

/** Heure seule (même jour) ou date et heure. */
export const fmtClock = (ms: number, now: number) => {
  const d = new Date(ms);
  const same = new Date(now).toDateString() === d.toDateString();
  return d.toLocaleString("fr-FR", same ? { hour: "2-digit", minute: "2-digit" } : { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
};

/** « il y a 3 min », « dans 2 s » ; « à l'instant » sous 5 s. */
export const fmtAgo = (ms: number, now: number) => {
  const d = now - ms;
  if (Math.abs(d) < 5_000) return "à l'instant";
  return d > 0 ? `il y a ${fmtDuration(d)}` : `dans ${fmtDuration(-d)}`;
};

/** Durée courte d'une exécution : « 850 ms », « 2,4 s », « 3 min ». */
export const fmtMs = (ms: number | null | undefined) => {
  if (ms == null || !Number.isFinite(ms)) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toLocaleString("fr-FR", { maximumFractionDigits: ms < 10_000 ? 1 : 0 })} s`;
  return fmtDuration(ms);
};

export const fmtPct = (x: number | null | undefined, digits = 1) =>
  x == null || !Number.isFinite(x) ? "—" : `${(x * 100).toLocaleString("fr-FR", { maximumFractionDigits: x > 0 && x < 0.1 ? digits : 0 })} %`;

export const fmtTime = (ms: number) => new Date(ms).toLocaleString("fr-FR", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });

/** Échecs (hors réussies, annulées et refus), toutes causes. */
export function failed(o: Outcomes): number {
  return OUTCOMES.filter((k) => k !== "ok" && k !== "cancelled" && k !== "refused").reduce((n, k) => n + (o[k] ?? 0), 0);
}

/** Bandeau d'état : vert si une réponse récente, rouge sinon (avec la raison). */
export type Refresh = { lastOk: number | null; lastError: { at: number; error: string; detail?: string } | null };
export function refreshBanner(r: Refresh, now: number): { tone: "good" | "bad" | "muted"; text: string } {
  const since = r.lastOk == null ? null : now - r.lastOk;
  const failing = r.lastError && (r.lastOk == null || r.lastError.at > r.lastOk);
  const last = since == null ? "aucune réponse depuis l'ouverture de la page" : `dernière réponse il y a ${fmtDuration(since)}`;
  if (failing) {
    const why: Record<string, string> = {
      funrun_unreachable: "funrun injoignable",
      gateway_unreachable: "gateway injoignable",
      gateway_unauthorized: "la gateway refuse l'accès (FUNRUN_ADMIN_SECRET différent ?)",
      not_configured: "Convex n'est pas configuré (GATEWAY_URL / FUNRUN_ADMIN_SECRET)",
      invalid_snapshot: "réponse de funrun illisible",
      action_failed: "l'appel Convex a échoué",
    };
    const detail = r.lastError!.detail ? ` (${r.lastError!.detail})` : "";
    return { tone: "bad", text: `${why[r.lastError!.error] ?? r.lastError!.error}${detail} — ${last}` };
  }
  if (since == null) return { tone: "muted", text: "Chargement…" };
  if (since > STALE_MS) return { tone: "bad", text: `Pas de réponse récente — ${last}` };
  return { tone: "good", text: `funrun répond — ${last}` };
}

/** Arrêts de funrun déduits des démarrages (du plus récent au plus ancien). */
export type Downtime = { from: number; to: number; clean: boolean; version: string; previousVersion: string };
export function downtimes(starts: Start[]): Downtime[] {
  const out: Downtime[] = [];
  for (let i = 0; i + 1 < starts.length; i++) {
    const next = starts[i], prev = starts[i + 1];
    out.push({ from: prev.stoppedAt ?? prev.lastSeenAt, to: next.startedAt, clean: prev.stoppedAt != null, version: next.version, previousVersion: prev.version });
  }
  return out;
}

/** Les 24 dernières heures en tranches de 5 min, tranches absentes à null (funrun ne tournait pas). */
export function trendSlots(trend: Bucket[], now: number, slots = 288): (Bucket | null)[] {
  const end = now - (now % BUCKET_MS);
  const byT = new Map(trend.map((b) => [b.t, b]));
  return Array.from({ length: slots }, (_, i) => byT.get(end - (slots - 1 - i) * BUCKET_MS) ?? null);
}

/** Plages sans aucune tranche enregistrée (en ms), sur les 24 h. */
export function gaps(slots: (Bucket | null)[], now: number): { from: number; to: number }[] {
  const end = now - (now % BUCKET_MS);
  const start = end - (slots.length - 1) * BUCKET_MS;
  const firstSeen = slots.findIndex((s) => s !== null);
  if (firstSeen < 0) return [];
  const out: { from: number; to: number }[] = [];
  let open: number | null = null;
  slots.forEach((s, i) => {
    if (i < firstSeen) return; // avant le premier enregistrement : historique absent, pas une panne
    const t = start + i * BUCKET_MS;
    if (s === null && open === null) open = t;
    if (s !== null && open !== null) { out.push({ from: open, to: t }); open = null; }
  });
  if (open !== null) out.push({ from: open, to: end + BUCKET_MS });
  return out;
}

/** Identifiants de comptes affichés (pour leurs e-mails), triés, sans doublon, bornés. */
export function displayedAccounts(s: Snapshot | null, max = 300): string[] {
  if (!s) return [];
  const ids = new Set<string>();
  for (const a of s.accounts) ids.add(a.account);
  for (const b of s.sandboxes) ids.add(b.account);
  for (const e of [...s.failures, ...(s.serviceFailures ?? []), ...s.incidents]) if (e.account) ids.add(e.account);
  // Comptes des tableaux stockage, webhooks, replays et exports : leur e-mail aussi.
  const storage = s.storage && "accounts" in s.storage ? s.storage.accounts : [];
  for (const a of [...storage, ...(s.webhooks?.accounts ?? []), ...(s.replays?.accounts ?? []), ...(s.exports?.top ?? []), ...(s.programs?.top ?? [])]) ids.add(a.account);
  return [...ids].sort().slice(0, max);
}

/** Échecs dus au service (mémoire, sandbox, panne interne). */
export const serviceFailed = (o: Outcomes) => SERVICE_OUTCOMES.reduce((n, k) => n + (o[k] ?? 0), 0);

/** Cause d'échec à montrer : la plus fréquente due au service s'il y en a, sinon la plus fréquente ; null sans échec. */
export function mainCause(o: Outcomes): { kind: OutcomeName; n: number; service: boolean } | null {
  let best: { kind: OutcomeName; n: number; service: boolean } | null = null;
  for (const k of OUTCOMES) {
    if (k === "ok" || k === "cancelled" || k === "refused" || !o[k]) continue;
    const service = SERVICE_OUTCOMES.includes(k);
    if (!best || (service && !best.service) || (service === best.service && o[k] > best.n)) best = { kind: k, n: o[k], service };
  }
  return best;
}

/** Les 30 jours UTC finissant aujourd'hui, jours sans activité à zéro (refus non comptés comme exécutions). */
export function dailySeries(daily: { day: string; outcomes: Outcomes }[] | undefined, now: number, n = 30): { day: string; attempts: number; failed: number; service: number }[] {
  const byDay = new Map((daily ?? []).map((d) => [d.day, d.outcomes]));
  return Array.from({ length: n }, (_, i) => {
    const day = new Date(now - (n - 1 - i) * 86_400_000).toISOString().slice(0, 10);
    const o = byDay.get(day);
    if (!o) return { day, attempts: 0, failed: 0, service: 0 };
    return { day, attempts: OUTCOMES.reduce((k, x) => (x === "refused" ? k : k + (o[x] ?? 0)), 0), failed: failed(o), service: serviceFailed(o) };
  });
}
