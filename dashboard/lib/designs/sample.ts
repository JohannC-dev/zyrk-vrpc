// Données d'exemple des pages /design/vN : mêmes formes que les réponses Convex
// et funrun, valeurs fixes (générateur pseudo-aléatoire à graine, heure figée)
// pour que le rendu serveur, le rendu navigateur et les captures soient identiques.
import type { AdminUser, ApiKey, Me, UserId } from "@/lib/views";
import type { Limits, UsageRow } from "@/lib/usage";
import { BUCKET_MS, OUTCOMES, type Bucket, type Entry, type Outcomes, type Snapshot, type Usage } from "@/lib/funrun";

/** 10 nov. 2026, 14:32 UTC. */
export const SAMPLE_NOW = Date.UTC(2026, 10, 10, 14, 32, 0);
const DAY = 86_400_000;
const HOUR = 3_600_000;

function rng(seed: number) {
  let s = seed >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = s;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const isoDay = (ms: number) => new Date(ms).toISOString().slice(0, 10);

// ---------- Client ----------

export const SAMPLE_LIMITS: Limits = { rpm: 600, daily: 200_000, ws: 5, subs: 50 };

export const SAMPLE_ME: Me = { email: "camille.durand@exemple.fr", role: "user", status: "active", limits: SAMPLE_LIMITS };
export const SAMPLE_ADMIN: Me = { email: "ops@exemple.fr", role: "admin", status: "active", limits: SAMPLE_LIMITS };

export const SAMPLE_KEYS: ApiKey[] = [
  { keyId: "9f3a1c07d2e4b811", label: "production", status: "active", createdAt: SAMPLE_NOW - 84 * DAY, revokedAt: undefined, preview: "thk_9f3a1c07d2e4b811_…" },
  { keyId: "41be09c3aa7d5e20", label: "bot-arbitrage", status: "active", createdAt: SAMPLE_NOW - 26 * DAY, revokedAt: undefined, preview: "thk_41be09c3aa7d5e20_…" },
  { keyId: "c7d2f8e1093b6a4f", label: "staging", status: "active", createdAt: SAMPLE_NOW - 12 * DAY, revokedAt: undefined, preview: "thk_c7d2f8e1093b6a4f_…" },
  { keyId: "0a5e6d4c3b2a1908", label: "ancien-test", status: "revoked", createdAt: SAMPLE_NOW - 140 * DAY, revokedAt: SAMPLE_NOW - 30 * DAY, preview: "thk_0a5e6d4c3b2a1908_…" },
];

/** 30 jours de consommation pour les trois clés actives (production domine, un pic de refus). */
export function sampleUsageRows(): UsageRow[] {
  const r = rng(42);
  const rows: UsageRow[] = [];
  const weights: [string, number, number][] = [
    ["9f3a1c07d2e4b811", 92_000, 0],
    ["41be09c3aa7d5e20", 38_000, 26],
    ["c7d2f8e1093b6a4f", 6_500, 12],
  ];
  for (let i = 29; i >= 0; i--) {
    const day = isoDay(SAMPLE_NOW - i * DAY);
    const weekday = new Date(SAMPLE_NOW - i * DAY).getUTCDay();
    const weekend = weekday === 0 || weekday === 6 ? 0.62 : 1;
    const growth = 0.7 + ((29 - i) / 29) * 0.45;
    for (const [keyId, base, startDay] of weights) {
      if (29 - i < startDay) continue;
      // Aujourd'hui : journée en cours (14 h 32 sur 24 h).
      const partial = i === 0 ? 0.6 : 1;
      const requests = Math.round(base * weekend * growth * partial * (0.82 + r() * 0.36));
      const spike = keyId === "41be09c3aa7d5e20" && (i === 6 || i === 5) ? 0.09 : 0;
      rows.push({
        keyId, day, requests,
        wsMessages: Math.round(requests * (keyId === "41be09c3aa7d5e20" ? 3.4 : 0.4) * (0.9 + r() * 0.2)),
        rejected: Math.round(requests * (spike + r() * 0.004)),
      });
    }
  }
  return rows;
}

// ---------- Admin : comptes ----------

const uid = (n: number) => `k57${n.toString(36).padStart(4, "0")}h2x9mfr0q1v8t3c6a` as UserId;
const L = (rpm: number, daily: number, ws: number, subs: number): Limits => ({ rpm, daily, ws, subs });

export const SAMPLE_USERS: AdminUser[] = [
  { id: uid(1), email: "ops@exemple.fr", name: "Équipe ops", role: "admin", status: "active", limits: L(1200, 500_000, 10, 100), functionsEnabled: true, createdAt: SAMPLE_NOW - 210 * DAY, reviewedAt: undefined },
  { id: uid(2), email: "camille.durand@exemple.fr", name: "Camille Durand", role: "user", status: "active", limits: L(600, 200_000, 5, 50), functionsEnabled: true, createdAt: SAMPLE_NOW - 120 * DAY, reviewedAt: SAMPLE_NOW - 119 * DAY },
  { id: uid(3), email: "trading-desk@fonds-aurore.com", name: "Fonds Aurore", role: "user", status: "active", limits: L(1200, 400_000, 8, 100), functionsEnabled: true, createdAt: SAMPLE_NOW - 64 * DAY, reviewedAt: SAMPLE_NOW - 63 * DAY },
  { id: uid(4), email: "nadia.benali@studio-pixel.io", name: "Nadia Benali", role: "user", status: "active", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 33 * DAY, reviewedAt: SAMPLE_NOW - 32 * DAY },
  { id: uid(5), email: "j.martin@labo-chain.org", name: "Julien Martin", role: "user", status: "pending", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 3 * HOUR, reviewedAt: undefined },
  { id: uid(6), email: "hello@mev-watch.xyz", name: undefined, role: "user", status: "pending", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 26 * HOUR, reviewedAt: undefined },
  { id: uid(7), email: "lea.rousseau.dev+solana-indexer-experiments@gmail.com", name: "Léa Rousseau", role: "user", status: "pending", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 2 * DAY, reviewedAt: undefined },
  { id: uid(8), email: "bot-farm-7731@mailinator.com", name: undefined, role: "user", status: "suspended", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 18 * DAY, reviewedAt: SAMPLE_NOW - 4 * DAY },
  { id: uid(9), email: "thomas.leroy@agence-nova.fr", name: "Thomas Leroy", role: "user", status: "active", limits: L(300, 50_000, 3, 50), functionsEnabled: true, createdAt: SAMPLE_NOW - 9 * DAY, reviewedAt: SAMPLE_NOW - 8 * DAY },
  { id: uid(10), email: "spam-signup@example.net", name: undefined, role: "user", status: "refused", limits: L(60, 10_000, 2, 50), functionsEnabled: false, createdAt: SAMPLE_NOW - 40 * DAY, reviewedAt: SAMPLE_NOW - 39 * DAY },
];

// ---------- Admin : funrun ----------

const ACC = {
  aurore: "acc_3k9f2m7q",
  camille: "acc_8h1x5t0v",
  thomas: "acc_2c6a9r4w",
  ops: "acc_0p7e3n5b",
  nadia: "acc_6d4y8j1s",
};

/** Identifiant de compte funrun -> e-mail (ce que renvoie api.admin.emails). */
export const SAMPLE_EMAILS: Record<string, string> = {
  [ACC.aurore]: "trading-desk@fonds-aurore.com",
  [ACC.camille]: "camille.durand@exemple.fr",
  [ACC.thomas]: "thomas.leroy@agence-nova.fr",
  [ACC.ops]: "ops@exemple.fr",
  [ACC.nadia]: "nadia.benali@studio-pixel.io",
};

const outcomes = (o: Partial<Outcomes>): Outcomes => Object.fromEntries(OUTCOMES.map((k) => [k, o[k] ?? 0])) as Outcomes;

function usage(attempts: number, o: Partial<Outcomes>, cpuMs: number, readMs: number, readBytes: number, outputBytes: number): Usage {
  const ok = attempts - Object.values(o).reduce((n, v) => n + (v ?? 0), 0);
  return { attempts, cpuMs, wallMs: cpuMs * 3, readMs, readBytes, outputBytes, outcomes: outcomes({ ...o, ok }) };
}

const MB = 1024 * 1024;
const GB = 1024 * MB;

function sampleTrend(): Bucket[] {
  const r = rng(7);
  const end = SAMPLE_NOW - (SAMPLE_NOW % BUCKET_MS);
  const out: Bucket[] = [];
  for (let i = 287; i >= 0; i--) {
    const t = end - i * BUCKET_MS;
    // Trou de 35 min il y a ~9 h (redémarrage brutal).
    if (i >= 104 && i < 111) continue;
    const hour = new Date(t).getUTCHours();
    const load = 0.45 + 0.55 * Math.sin(((hour - 6) / 24) * Math.PI * 2) ** 2;
    const attempts = Math.round(40 + load * 160 * (0.8 + r() * 0.4));
    const failedN = Math.round(attempts * (0.01 + r() * 0.025));
    const serviceFailed = i === 112 || i === 113 ? 6 : r() < 0.05 ? 1 : 0;
    const refused = load > 0.9 && r() < 0.35 ? Math.round(r() * 14) : 0;
    const cancelled = r() < 0.2 ? 1 : 0;
    out.push({
      t, attempts, ok: attempts - failedN - cancelled, failed: failedN + serviceFailed, serviceFailed, cancelled, refused,
      cpuMs: attempts * 38, readMs: attempts * 12, maxRunning: Math.min(32, Math.round(4 + load * 24)),
      maxReady: refused ? 40 + Math.round(r() * 60) : Math.round(load * 18 * r()), maxSandboxes: Math.min(24, Math.round(6 + load * 14)),
    });
  }
  return out;
}

function sampleDays(): (Usage & { day: string })[] {
  const r = rng(11);
  return Array.from({ length: 30 }, (_, j) => {
    const i = 29 - j;
    const attempts = Math.round((26_000 + j * 700) * (0.85 + r() * 0.3) * (i === 0 ? 0.6 : 1));
    const prog = Math.round(attempts * 0.012), cpu = Math.round(attempts * 0.003), mem = i === 0 ? 14 : Math.round(r() * 5);
    return { day: isoDay(SAMPLE_NOW - i * DAY), ...usage(attempts, { program: prog, cpu, memory: mem, cancelled: 20, refused: Math.round(r() * 80) }, attempts * 41, attempts * 13, attempts * 52_000, attempts * 2_100) };
  });
}

let entryN = 0;
const entry = (minsAgo: number, kind: string, code: string, extra: Partial<Entry> = {}): Entry => ({
  id: `e${++entryN}`, at: SAMPLE_NOW - (minsAgo + (extra.count && extra.count > 1 ? 90 : 0)) * 60_000, updatedAt: SAMPLE_NOW - minsAgo * 60_000, kind, code, count: 1, ...extra,
});

export function sampleSnapshot(): Snapshot {
  entryN = 0;
  const startedAt = SAMPLE_NOW - 8 * HOUR - 52 * 60_000;
  return {
    schema: 1, now: SAMPLE_NOW, version: "4af089f2c1d07be35e9a", startedAt, uptimeMs: SAMPLE_NOW - startedAt,
    starts: [
      { startedAt, version: "4af089f2c1d07be35e9a", lastSeenAt: SAMPLE_NOW, stoppedAt: null },
      { startedAt: SAMPLE_NOW - 3 * DAY, version: "8594382ab01ce4f7d2aa", lastSeenAt: startedAt - 35 * 60_000, stoppedAt: null },
      { startedAt: SAMPLE_NOW - 6 * DAY, version: "8594382ab01ce4f7d2aa", lastSeenAt: SAMPLE_NOW - 3 * DAY - 40_000, stoppedAt: SAMPLE_NOW - 3 * DAY - 38_000 },
    ],
    health: {
      stopping: false,
      probe: { ok: true, at: SAMPLE_NOW - 40_000, message: "sandbox isolée : réseau, fichiers et processus bloqués" },
      liveIndex: { enabled: true, running: true, startedAt, restarts: 1, lastExitAt: startedAt + 20 * 60_000, lastExit: "signal 9 (mémoire)" },
    },
    config: {
      maxSandboxes: 24, maxRunning: 32, maxWaiting: 64, sandboxRssBytes: 256 * MB, sandboxIdleMs: 10 * 60_000,
      accountParallel: 4, accountQueued: 200, execCpuMs: 2_000, execWallMs: 10_000, execReadMs: 3_000, execHeapBytes: 128 * MB,
      workflowCpuMs: 60_000, workflowReadMs: 30_000, workflowReadBytes: 2 * GB,
    },
    capacity: {
      sandboxes: 17, sandboxesRssBytes: 2.9 * GB, running: 21, runningAccounts: 4, waiting: 9, queued: 143, workflows: 38, deploying: 1,
      dbBytes: 412 * MB, processRssBytes: 186 * MB,
      cgroup: { memoryBytes: 5.4 * GB, memoryMaxBytes: 8 * GB, memoryPeakBytes: 7.1 * GB, oomKills: 2, pids: 312, pidsMax: 1024, cpuUsageUs: 9.8e11, cpuThrottledUs: 6.2e10 },
    },
    sandboxes: [
      { account: ACC.aurore, pid: 40211, startedAt: SAMPLE_NOW - 4 * HOUR, rssBytes: 231 * MB, active: 4, idleMs: 0, bundles: 6 },
      { account: ACC.camille, pid: 40388, startedAt: SAMPLE_NOW - 2 * HOUR, rssBytes: 148 * MB, active: 2, idleMs: 0, bundles: 3 },
      { account: ACC.thomas, pid: 41022, startedAt: SAMPLE_NOW - 50 * 60_000, rssBytes: 96 * MB, active: 0, idleMs: 6 * 60_000, bundles: 1 },
      { account: ACC.ops, pid: 41190, startedAt: SAMPLE_NOW - 20 * 60_000, rssBytes: 64 * MB, active: 1, idleMs: 0, bundles: 2 },
    ],
    accountCount: 23,
    accounts: [
      { account: ACC.aurore, running: 4, waiting: 6, queued: 97, workflows: 21, sandbox: { rssBytes: 231 * MB, idleMs: 0, active: 4, startedAt: SAMPLE_NOW - 4 * HOUR, bundles: 6 },
        today: usage(18_420, { program: 212, cpu: 38, memory: 9, refused: 140, cancelled: 4 }, 812_000, 240_000, 1.8 * GB, 46 * MB),
        month: usage(512_300, { program: 4_102, cpu: 911, memory: 41, sandbox: 3, refused: 2_210, cancelled: 88, budget: 12 }, 21_400_000, 6_900_000, 49 * GB, 1.2 * GB) },
      { account: ACC.camille, running: 2, waiting: 0, queued: 12, workflows: 7, sandbox: { rssBytes: 148 * MB, idleMs: 0, active: 2, startedAt: SAMPLE_NOW - 2 * HOUR, bundles: 3 },
        today: usage(6_204, { program: 41, read: 6 }, 190_000, 88_000, 420 * MB, 9 * MB),
        month: usage(148_900, { program: 902, read: 88, wall: 12, cancelled: 30 }, 4_800_000, 2_100_000, 11 * GB, 260 * MB) },
      { account: ACC.thomas, running: 0, waiting: 0, queued: 0, workflows: 3, sandbox: { rssBytes: 96 * MB, idleMs: 6 * 60_000, active: 0, startedAt: SAMPLE_NOW - 50 * 60_000, bundles: 1 },
        today: usage(880, { program: 3 }, 21_000, 9_000, 38 * MB, 1.1 * MB),
        month: usage(9_400, { program: 77, infra: 2 }, 260_000, 110_000, 610 * MB, 14 * MB) },
      { account: ACC.ops, running: 1, waiting: 0, queued: 2, workflows: 4, sandbox: { rssBytes: 64 * MB, idleMs: 0, active: 1, startedAt: SAMPLE_NOW - 20 * 60_000, bundles: 2 },
        today: usage(312, {}, 6_100, 2_400, 9 * MB, 300_000),
        month: usage(7_020, { program: 11 }, 140_000, 52_000, 240 * MB, 6 * MB) },
    ],
    otherAccounts: {
      accounts: 19, running: 14, waiting: 3, queued: 32, sandboxes: 13,
      today: usage(4_870, { program: 66, cpu: 9, wall: 4, refused: 21 }, 140_000, 61_000, 290 * MB, 7 * MB),
      month: usage(121_000, { program: 1_420, cpu: 210, wall: 61, memory: 6, refused: 540, cancelled: 41 }, 3_900_000, 1_600_000, 8.4 * GB, 190 * MB),
    },
    days: sampleDays(),
    totals: outcomes({ ok: 30_100, program: 322, cpu: 47, memory: 9, read: 6, refused: 161 }),
    incidentCounts: { sandbox_crash: 1, oom_kill: 2, live_index_exit: 1 },
    trend: sampleTrend(),
    failures: [
      entry(2, "program", "TypeError", { account: ACC.aurore, program: "arb-watch", execution: "ex_7f21c9", message: "Cannot read properties of undefined (reading 'price')", count: 37 }),
      entry(9, "cpu", "cpu_limit", { account: ACC.aurore, program: "backfill-pools", execution: "ex_7f1e02", message: "2 000 ms de CPU dépassées" }),
      entry(24, "read", "read_limit", { account: ACC.camille, program: "daily-report", execution: "ex_7ef8a4", message: "lecture > 3 000 ms", count: 4 }),
      entry(71, "program", "RangeError", { account: ACC.thomas, program: "nft-floor", execution: "ex_7ec3d0", message: "Invalid array length" }),
      entry(130, "wall", "wall_limit", { account: ACC.camille, program: "slow-scan", execution: "ex_7e9911", message: "10 s de durée dépassées" }),
    ],
    serviceFailures: [
      entry(14, "memory", "oom", { account: ACC.aurore, program: "orderbook-replay", execution: "ex_7f0b33", message: "sandbox tuée à 256 Mo", count: 3 }),
      entry(538, "sandbox", "sandbox_exit", { account: ACC.camille, program: "daily-report", execution: "ex_7c02ee", message: "sandbox arrêtée pendant l'exécution (redémarrage)", count: 6 }),
    ],
    incidents: [
      entry(512, "oom_kill", "oom_kill", { message: "le noyau a tué un processus du conteneur (mémoire du cgroup pleine)", count: 2 }),
      entry(531, "live_index_exit", "live_index_exit", { message: "index des heures ouvertes arrêté (signal 9), relancé automatiquement" }),
    ],
    storage: {
      enabled: true, committedBytes: 61 * GB, ledgerBytes: 2.3 * GB, diskCapBytes: 200 * GB, accountCount: 14, otherAccounts: 10,
      accounts: [
        { account: ACC.aurore, committedBytes: 38 * GB, objects: 182_400, areas: { kv: 1.2 * GB, files: 31 * GB, tables: 5.8 * GB } },
        { account: ACC.camille, committedBytes: 9.6 * GB, objects: 41_200, areas: { kv: 210 * MB, files: 8.9 * GB, tables: 500 * MB } },
        { account: ACC.thomas, committedBytes: 2.1 * GB, objects: 3_900, areas: { kv: 40 * MB, files: 2 * GB } },
        { account: ACC.ops, committedBytes: 640 * MB, objects: 1_120, areas: { kv: 12 * MB, tables: 628 * MB } },
      ],
    },
    webhooks: {
      configured: 31, pending: 214, failed: 7, dropped: 2, slowAccounts: 1, oldestPendingAgeMs: 4 * 60_000, otherAccounts: 0,
      accounts: [
        { account: ACC.aurore, enabled: true, pending: 188, failed: 5, oldestPendingAgeMs: 4 * 60_000, dropped: 2, failedTotal: 19, slow: true },
        { account: ACC.camille, enabled: true, pending: 26, failed: 2, oldestPendingAgeMs: 40_000, dropped: 0, failedTotal: 2, slow: false },
        { account: ACC.thomas, enabled: false, pending: 0, failed: 0, oldestPendingAgeMs: null, dropped: 0, failedTotal: 0, slow: false },
      ],
    },
    replays: {
      limits: { concurrent: 2, perDay: 20, global: 8, cpuMs: 600_000, readBytes: 20 * GB, maxDeliveries: 100_000 },
      active: 3, startedToday: 11,
      accounts: [
        { account: ACC.aurore, active: 2, startedToday: 7, failedToday: 1 },
        { account: ACC.camille, active: 1, startedToday: 4, failedToday: 0 },
      ],
    },
    exports: {
      enabled: true, limits: { dailyBytes: 5 * GB, dailyReadMs: 600_000 }, accounts: 5, requests: 64, bytes: 6.8 * GB, readMs: 410_000,
      top: [
        { account: ACC.aurore, requests: 41, bytes: 4.3 * GB, readMs: 260_000 },
        { account: ACC.camille, requests: 15, bytes: 1.9 * GB, readMs: 110_000 },
      ],
    },
  };
}
