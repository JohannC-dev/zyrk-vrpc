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
  refused: "refusées (file pleine)",
};

/** Causes qui viennent du service plutôt que du code des utilisateurs. */
export const SERVICE_OUTCOMES: OutcomeName[] = ["memory", "sandbox", "infra"];

export type Usage = { attempts: number; cpuMs: number; wallMs: number; readMs: number; readBytes: number; outputBytes: number; outcomes: Outcomes };
export type Account = {
  account: string; running: number; waiting: number; queued: number; workflows: number;
  sandbox: { rssBytes: number; idleMs: number; active: number; startedAt: number; bundles: number } | null;
  today: Usage; month: Usage;
};
export type Entry = { id: string; at: number; updatedAt: number; kind: string; code: string; account?: string; program?: string; execution?: string; message?: string; count: number };
export type Bucket = { t: number; attempts: number; ok: number; failed: number; serviceFailed: number; cancelled: number; refused: number; cpuMs: number; readMs: number; maxRunning: number; maxReady: number; maxSandboxes: number };
export type Start = { startedAt: number; version: string; lastSeenAt: number; stoppedAt: number | null };
export type Cgroup = { memoryBytes: number | null; memoryMaxBytes: number | null; memoryPeakBytes: number | null; oomKills: number | null; pids: number | null; pidsMax: number | null; cpuUsageUs: number | null; cpuThrottledUs: number | null } | null;

export type Snapshot = {
  schema: 1; now: number; version: string; startedAt: number; uptimeMs: number;
  starts: Start[];
  health: {
    stopping: boolean;
    probe: { ok: boolean; at: number; message: string } | null;
    liveIndex: { enabled: boolean; running: boolean; startedAt: number | null; restarts: number; lastExitAt: number | null; lastExit: string };
  };
  config: { maxSandboxes: number; maxRunning: number; maxWaiting: number; sandboxRssBytes: number; sandboxIdleMs: number; accountParallel: number; accountQueued: number; execCpuMs: number; execWallMs: number; execReadMs: number; execHeapBytes: number; workflowCpuMs: number; workflowReadMs: number; workflowReadBytes: number };
  capacity: { sandboxes: number; sandboxesRssBytes: number; running: number; runningAccounts: number; waiting: number; queued: number; workflows: number; deploying: number; dbBytes: number; processRssBytes: number; cgroup: Cgroup };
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
  /** Absents d'un funrun plus ancien que ces fonctions. */
  storage?: StorageSummary;
  webhooks?: WebhookSummary;
  replays?: ReplaySummary;
  exports?: ExportSummary;
};

export type StorageSummary =
  | { enabled: false }
  | {
      enabled: true; committedBytes: number; ledgerBytes: number; diskCapBytes: number;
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
  enabled: boolean; limits: { dailyBytes: number; dailyReadMs: number } | null;
  accounts: number; requests: number; bytes: number; readMs: number;
  top: { account: string; requests: number; bytes: number; readMs: number }[];
};

/** Part d'un budget utilisée (0 à 1), `null` sans budget. */
export const budgetShare = (used: number, limit: number | null | undefined) =>
  limit ? Math.min(1, Math.max(0, used / limit)) : null;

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
  for (const a of [...storage, ...(s.webhooks?.accounts ?? []), ...(s.replays?.accounts ?? []), ...(s.exports?.top ?? [])]) ids.add(a.account);
  return [...ids].sort().slice(0, max);
}
