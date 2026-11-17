// Instantanés fictifs de funrun (aucune donnée réelle) : service sain, service
// dégradé avec plusieurs problèmes à la fois (cause : mémoire pleine),
// déploiement neuf et vide (compteurs remis à zéro au démarrage), service
// chargé mais sain (un compte avec 500 jobs en file et un gros replay), et un
// funrun plus ancien sans les champs récents. Servent aux tests et au rendu
// local de la page admin « Fonctions ».
import { BUCKET_MS, OUTCOMES, type Account, type Bucket, type Entry, type Outcomes, type Snapshot, type Usage } from "../../lib/funrun.ts";

const HOUR = 3_600_000, DAY = 24 * HOUR;
/** 12 nov. 2026, 14:37:20 UTC. */
export const NOW = Date.UTC(2026, 10, 12, 14, 37, 20);

/** Pseudo-aléatoire déterministe. */
function rng(seed: number) {
  let x = seed;
  return () => { x = (x * 1103515245 + 12345) % 2 ** 31; return x / 2 ** 31; };
}

const zero = (): Outcomes => Object.fromEntries(OUTCOMES.map((k) => [k, 0])) as Outcomes;
function usage(r: () => number, scale: number, fail = 0.03, service = 0): Usage {
  const o = zero();
  const attempts = Math.round(scale * (0.5 + r()));
  o.program = Math.round(attempts * fail * 0.7); o.cpu = Math.round(attempts * fail * 0.2); o.read = Math.round(attempts * fail * 0.1);
  o.sandbox = Math.round(attempts * service * 0.6); o.memory = Math.round(attempts * service * 0.4);
  o.cancelled = Math.round(attempts * 0.01);
  o.ok = attempts - o.program - o.cpu - o.read - o.sandbox - o.memory - o.cancelled;
  return { attempts, cpuMs: attempts * (40 + 200 * r()), wallMs: attempts * 900, readMs: attempts * (30 + 120 * r()), readBytes: attempts * 400_000, outputBytes: attempts * 2_000, outcomes: o };
}
const add = (a: Usage, b: Usage): Usage => {
  const o = zero(); for (const k of OUTCOMES) o[k] = a.outcomes[k] + b.outcomes[k];
  return { attempts: a.attempts + b.attempts, cpuMs: a.cpuMs + b.cpuMs, wallMs: a.wallMs + b.wallMs, readMs: a.readMs + b.readMs, readBytes: a.readBytes + b.readBytes, outputBytes: a.outputBytes + b.outputBytes, outcomes: o };
};

const id = (i: number) => `k17${(i * 7919).toString(36).padStart(6, "0")}q2m4x8z${i.toString(36)}`;
export const EMAILS: Record<string, string> = Object.fromEntries(Array.from({ length: 40 }, (_, i) => [id(i), `utilisateur${i + 1}@exemple.test`]));

type Kind = "healthy" | "degraded" | "empty" | "busy";

function trend(kind: Kind, r: () => number): Bucket[] {
  if (kind === "empty") {
    // Démarré il y a 6 minutes : deux tranches, presque rien.
    const end = NOW - (NOW % BUCKET_MS);
    return [end - BUCKET_MS, end].map((t) => ({ t, attempts: 0, ok: 0, failed: 0, serviceFailed: 0, cancelled: 0, refused: 0, cpuMs: 0, readMs: 0, wallMs: 0, ranAttempts: 0, maxRunning: 0, maxReady: 0, maxSandboxes: 0 }));
  }
  const end = NOW - (NOW % BUCKET_MS);
  const out: Bucket[] = [];
  for (let i = 287; i >= 0; i--) {
    const t = end - i * BUCKET_MS;
    // Dégradé : funrun arrêté 25 min hier soir (trou), incident depuis 40 min.
    if (kind === "degraded" && i >= 150 && i < 155) continue;
    const hour = new Date(t).getUTCHours();
    const load = 60 + 50 * Math.sin(((hour - 8) / 24) * 2 * Math.PI) + 20 * r();
    const incident = kind === "degraded" && i < 8;
    const attempts = Math.round(load * (incident ? 1.6 : 1));
    const serviceFailed = incident ? Math.round(attempts * (0.06 + 0.04 * r())) : r() < 0.03 ? 1 : 0;
    const failed = serviceFailed + Math.round(attempts * (0.02 + 0.02 * r()));
    // Chargé : un compte bute sur sa file (refus) depuis 20 min et garde des centaines de jobs prêts.
    const busy = kind === "busy" && i < 48;
    const refused = incident ? Math.round(5 + 10 * r()) : busy && i < 4 ? Math.round(20 + 10 * r()) : 0;
    // Une annulation avant le départ par période : pas de durée, pas dans la moyenne.
    const ran = attempts - 1;
    out.push({
      t, attempts, ok: attempts - failed - 1, failed, serviceFailed, cancelled: 1, refused,
      // Période enregistrée avant la mise à jour (il y a plus de 20 h) : sans `ranAttempts` et `wallMs` à 0, durée non mesurée.
      cpuMs: attempts * 180, readMs: attempts * 90, ...(kind === "healthy" && i > 240 ? { wallMs: 0 } : { wallMs: ran * (incident ? 4200 : 850 + 300 * r()), ranAttempts: ran }),
      maxRunning: Math.min(32, Math.round(load / 6 + (incident ? 22 : busy ? 3 : 0))), maxReady: incident ? Math.round(40 + 30 * r()) : busy ? Math.round(420 + 80 * r()) : r() < 0.1 ? Math.round(3 * r()) : 0,
      maxSandboxes: Math.min(16, Math.round(load / 12 + (incident ? 9 : 0))),
    });
  }
  return out;
}

function entry(i: number, at: number, kind: string, code: string, extra: Partial<Entry> = {}): Entry {
  return { id: `${NOW - DAY}-${i}`, at, updatedAt: at, kind, code, count: 1, ...extra };
}

export function snapshot(kind: Kind): Snapshot {
  const r = rng(kind === "healthy" || kind === "busy" ? 7 : kind === "degraded" ? 11 : 3);
  const busy = kind === "busy";
  const n = kind === "empty" ? 0 : kind === "healthy" ? 25 : 25;
  const accounts: Account[] = Array.from({ length: n }, (_, i) => {
    const scale = 2000 / (i + 1);
    const hot = kind === "degraded" && i === 2;
    // Chargé : le compte n° 1 a 500 jobs en file, ses 4 exécutions parallèles prises et 2 replays.
    const greedy = busy && i === 0;
    const running = hot ? 4 : greedy ? 4 : i < 6 ? Math.round(3 * r()) : 0;
    const queued = hot ? 64 : greedy ? 500 : i < 4 ? Math.round(5 * r()) : 0;
    return {
      account: id(i),
      running, waiting: hot ? 4 : 0, queued, workflows: i < 5 ? 1 : 0,
      ready: queued, oldestReadyAt: queued ? NOW - (greedy ? 40 * 60_000 : hot ? 7 * 60_000 + 12_000 : 2_000) : null,
      heldBy: greedy || hot ? "accountParallel" : null,
      sandbox: i < (kind === "degraded" ? 15 : 7) ? { rssBytes: Math.round((hot ? 0.93 : 0.2 + 0.4 * r()) * 512 * 2 ** 20), idleMs: i < 3 ? 0 : Math.round(60_000 * r()), active: i < 3 ? 2 : 0, startedAt: NOW - Math.round(5 * HOUR * r()), bundles: 1 + Math.round(3 * r()) } : null,
      today: usage(r, scale / 4, hot ? 0.3 : 0.03, hot ? 0.12 : 0), month: usage(r, scale * 20),
      // Son propre tirage, pour ne pas décaler les autres valeurs du fixture.
      daily: ((rd) => Array.from({ length: 30 }, (_, k) => ({ day: new Date(NOW - (29 - k) * DAY).toISOString().slice(0, 10), outcomes: usage(rd, k === 29 ? scale / 4 : scale * (0.6 + 0.4 * Math.sin(k / 4 + i)), hot && k > 26 ? 0.3 : 0.03, hot && k === 29 ? 0.12 : 0).outcomes })))(rng(100 + i)),
    };
  });
  const days: (Usage & { day: string })[] = kind === "empty" ? [] : Array.from({ length: 31 }, (_, i) => {
    const d = new Date(NOW - (30 - i) * DAY).toISOString().slice(0, 10);
    const u = usage(r, i === 30 ? 9000 : 18000 + 4000 * Math.sin(i / 3), 0.03, kind === "degraded" && i === 30 ? 0.04 : 0.001);
    return { ...u, day: d };
  });
  const todayTotal = days.at(-1);
  const listedToday = accounts.reduce((u, a) => add(u, a.today), usage(() => 0, 0));
  const listedMonth = accounts.reduce((u, a) => add(u, a.month), usage(() => 0, 0));
  const minus = (a: Usage, b: Usage): Usage => {
    const o = zero(); for (const k of OUTCOMES) o[k] = Math.max(0, a.outcomes[k] - b.outcomes[k]);
    return { attempts: Math.max(0, a.attempts - b.attempts), cpuMs: Math.max(0, a.cpuMs - b.cpuMs), wallMs: 0, readMs: Math.max(0, a.readMs - b.readMs), readBytes: Math.max(0, a.readBytes - b.readBytes), outputBytes: Math.max(0, a.outputBytes - b.outputBytes), outcomes: o };
  };
  const t = trend(kind, r);
  const degraded = kind === "degraded";
  const started = kind === "empty" ? NOW - 6 * 60_000 : degraded ? NOW - 18 * HOUR : NOW - 3 * DAY - 5 * HOUR;
  const empty = kind === "empty";
  const failures: Entry[] = kind === "empty" ? [] : [
    entry(1, NOW - 4 * 60_000, "program", "program_error", { account: id(2), program: "scan-wallets", execution: "ex_8f2a", count: degraded ? 37 : 3, at: NOW - 9 * 60_000 }),
    entry(2, NOW - 22 * 60_000, "cpu", "cpu_limit", { account: id(5), program: "backtest-ema", execution: "ex_77c1", count: 4 }),
    entry(3, NOW - 2 * HOUR, "read", "read_limit", { account: id(1), program: "daily-report", execution: "ex_1b90" }),
  ];
  const serviceFailures: Entry[] = !degraded ? [] : [
    entry(10, NOW - 60_000, "sandbox", "sandbox_crashed", { account: id(2), program: "scan-wallets", execution: "ex_9a01", count: 41, at: NOW - 38 * 60_000 }),
    entry(11, NOW - 3 * 60_000, "memory", "process_memory_limit", { account: id(2), program: "scan-wallets", execution: "ex_9a07", count: 12, at: NOW - 30 * 60_000 }),
    entry(12, NOW - 7 * 60_000, "infra", "history_unavailable", { account: id(4), program: "price-alerts", execution: "ex_3c3c", count: 6, at: NOW - 12 * 60_000 }),
  ];
  const incidents: Entry[] = !degraded ? (kind === "healthy" ? [entry(20, NOW - 26 * HOUR, "sandbox_preempted", "sandbox_preempted", { account: id(3), message: "busy for 600 s" })] : []) : [
    entry(21, NOW - 90_000, "sandbox_crashed", "sandbox_crashed", { account: id(2), message: "signal 9", count: 41, at: NOW - 38 * 60_000 }),
    entry(22, NOW - 6 * 60_000, "store_error", "store_error", { message: "database is locked", count: 3, at: NOW - 14 * 60_000 }),
    entry(23, NOW - 18 * HOUR + 30_000, "live_index_restart", "live_index_restart", { message: "exited with status 1" }),
  ];
  const starts = kind === "empty"
    ? [{ startedAt: started, version: "4c1e2a9d0f3b", lastSeenAt: NOW, stoppedAt: null }]
    : degraded
      ? [{ startedAt: started, version: "4c1e2a9d0f3b", lastSeenAt: NOW, stoppedAt: null }, { startedAt: NOW - 3 * DAY, version: "9ab31f0c22de", lastSeenAt: started - 25 * 60_000, stoppedAt: null }]
      : [{ startedAt: started, version: "4c1e2a9d0f3b", lastSeenAt: NOW, stoppedAt: null }, { startedAt: started - 4 * DAY, version: "9ab31f0c22de", lastSeenAt: started - 40_000, stoppedAt: started - 35_000 }];
  const totalToday = todayTotal ?? usage(() => 0, 0);
  const s: Snapshot = {
    schema: 1, now: NOW, version: "4c1e2a9d0f3b7e61", startedAt: started, uptimeMs: NOW - started, starts,
    health: {
      stopping: false,
      probe: { ok: true, at: started + 2000, message: "" },
      liveIndex: { enabled: true, running: true, startedAt: started + 3000, restarts: degraded ? 1 : 0, lastExitAt: degraded ? NOW - 18 * HOUR + 30_000 : null, lastExit: degraded ? "exited with status 1" : "" },
      // Compteurs en mémoire : remis à zéro au démarrage (un service démarré il y a 6 min n'a pas d'échec d'il y a 9 h).
      upstream: empty
        ? { ok: 14, failed: 0, consecutiveFailures: 0, lastOkAt: NOW - 20_000, lastFailureAt: null, lastFailureCode: null, newestEventMs: null, newestEventSeenAt: null, headSeq: null, streamLosses: null,
            gateway: { ok: 3, failed: 0, consecutiveFailures: 0, lastOkAt: NOW - 30_000, lastFailureAt: null, lastFailureCode: null }, lastEventsReadAt: null, eventsReadingSince: null }
        : {
          ok: 482_113, failed: degraded ? 57 : 3, consecutiveFailures: degraded ? 4 : 0,
          lastOkAt: degraded ? NOW - 2 * 60_000 : NOW - 1_000, lastFailureAt: degraded ? NOW - 20_000 : NOW - 9 * HOUR, lastFailureCode: degraded ? "history_unavailable" : "upstream_unavailable",
          // Chargé : aucun abonnement, funrun ne lit plus le flux depuis 3 h ; sa dernière publication vue est vieille, sans que ce soit une panne.
          newestEventMs: NOW - (degraded ? 41 * 60_000 : busy ? 3 * HOUR : 3_000), newestEventSeenAt: NOW - (degraded ? 40 * 60_000 : busy ? 3 * HOUR : 2_000), headSeq: 91_552_310, streamLosses: 0,
          gateway: { ok: 9_420, failed: 1, consecutiveFailures: 0, lastOkAt: NOW - 4_000, lastFailureAt: NOW - 30 * HOUR, lastFailureCode: "authorization_unavailable" },
          lastEventsReadAt: busy ? NOW - 3 * HOUR : NOW - 1_000, eventsReadingSince: busy ? NOW - 9 * HOUR : NOW - 2 * DAY,
        },
    },
    config: {
      maxSandboxes: 16, maxRunning: 32, maxWaiting: 16, sandboxRssBytes: 512 * 2 ** 20, sandboxIdleMs: 5 * 60_000, accountParallel: 4, accountQueued: 64,
      execCpuMs: 30_000, execWallMs: 60_000, execReadMs: 20_000, execHeapBytes: 128 * 2 ** 20, workflowCpuMs: 600_000, workflowReadMs: 300_000, workflowReadBytes: 4 * 2 ** 30,
      heldReadsMax: 16, heldReadsPerAccount: 4, ...(busy ? { accountQueued: 500 } : {}),
      sandboxSwitches: kind === "healthy" ? { FUNRUN_BATCH_READS: "on", HISTORY_COLUMNS_DECODER: "v2", TOKEN_HISTORY_READ_AHEAD: "1" } : degraded ? { FUNRUN_BATCH_READS: "on" } : {},
    },
    capacity: {
      sandboxes: empty ? 0 : degraded ? 15 : 7, sandboxesRssBytes: (degraded ? 15 : 7) * 210 * 2 ** 20, running: empty ? 0 : degraded ? 31 : busy ? 12 : 9,
      runningAccounts: empty ? 0 : degraded ? 6 : 4, waiting: degraded ? 6 : 0, queued: empty ? 0 : degraded ? 142 : busy ? 503 : 3, workflows: degraded ? 9 : 2, deploying: 0,
      dbBytes: empty ? 180_000 : 412 * 2 ** 20, processRssBytes: 96 * 2 ** 20,
      // Dégradé : 7,9 Go sur 8 Go dont presque pas de cache, la mémoire est vraiment pleine. Sain : 3,1 Go dont 1,2 Go de cache.
      cgroup: { memoryBytes: (degraded ? 7.9 : empty ? 0.4 : 3.1) * 2 ** 30, memoryMaxBytes: 8 * 2 ** 30, memoryPeakBytes: (empty ? 0.5 : 7.95) * 2 ** 30, oomKills: degraded ? 2 : 0, pids: degraded ? 410 : empty ? 12 : 120, pidsMax: 4096,
        cpuUsageUs: empty ? 2e8 : 9e10, cpuThrottledUs: degraded ? 8.1e9 : empty ? 0 : 4e8,
        memoryAnonBytes: (degraded ? 7.7 : empty ? 0.2 : 1.8) * 2 ** 30, memoryInactiveFileBytes: (degraded ? 0.05 : empty ? 0.1 : 1.2) * 2 ** 30,
        cpuPeriods: empty ? 3_600 : 2_600_000, cpuThrottledPeriods: degraded ? 210_000 : empty ? 0 : 9_000 },
      oldestReadyAt: empty ? null : degraded ? NOW - 7 * 60_000 - 12_000 : busy ? NOW - 40 * 60_000 : NOW - 2_000, sandboxesStarted: empty ? 0 : degraded ? 388 : 112,
      // Dégradé : jobs qui pourraient tourner mais attendent (le service est plein). Chargé : tout ce qui attend est retenu par son compte.
      runnable: empty ? { jobs: 0, accounts: 0, oldestAt: null } : degraded ? { jobs: 78, accounts: 5, oldestAt: NOW - 7 * 60_000 - 12_000 } : { jobs: 3, accounts: 2, oldestAt: NOW - 2_000 },
      heldBack: { accountParallel: degraded ? 64 : busy ? 380 : 0, replaySlots: busy ? 120 : 0, deploying: 0, refused: 0 },
    },
    sandboxes: accounts.filter((a) => a.sandbox).map((a, i) => ({ account: a.account, pid: 4000 + i, ...a.sandbox! })).sort((a, b) => b.rssBytes - a.rssBytes),
    accountCount: empty ? 0 : degraded ? 2_340 : 1_870,
    accounts,
    otherAccounts: kind === "empty" ? null : { accounts: (degraded ? 2_340 : 1_870) - 25, running: 2, waiting: 0, queued: 5, sandboxes: 0, today: minus(totalToday, listedToday), month: minus(days.reduce((u, d) => add(u, d), usage(() => 0, 0)), listedMonth) },
    days, totals: totalToday.outcomes, incidentCounts: degraded ? { sandbox_crashed: 41, store_error: 3, live_index_restart: 1 } : kind === "healthy" ? { sandbox_preempted: 1 } : {},
    trend: t, failures, serviceFailures, incidents,
    latency: kind === "empty"
      ? [{ windowMs: 15 * 60_000, coveredMs: 15 * 60_000, samples: 0, wallP50Ms: null, wallP95Ms: null, readP50Ms: null, readP95Ms: null }, { windowMs: HOUR, coveredMs: HOUR, samples: 0, wallP50Ms: null, wallP95Ms: null, readP50Ms: null, readP95Ms: null }]
      : [{ windowMs: 15 * 60_000, coveredMs: degraded ? 11 * 60_000 : 15 * 60_000, samples: degraded ? 4096 : 1_830, wallP50Ms: degraded ? 2_900 : 640, wallP95Ms: degraded ? 41_000 : 3_100, readP50Ms: degraded ? 1_400 : 120, readP95Ms: degraded ? 15_800 : 900 },
        { windowMs: HOUR, coveredMs: degraded ? 11 * 60_000 : HOUR, samples: 4096, wallP50Ms: 700, wallP95Ms: 3_400, readP50Ms: 130, readP95Ms: 980 }],
    heldReads: kind === "empty" ? { held: 0, peak: 0, accounts: 0, granted: 0, refused: 0 } : { held: degraded ? 16 : 5, peak: 16, accounts: degraded ? 5 : 3, granted: 88_120, refused: degraded ? 1_204 : 12 },
    programs: {
      since: NOW - (NOW % HOUR) - (kind === "empty" ? 0 : HOUR), programCount: kind === "empty" ? 0 : degraded ? 212 : 180, untracked: 0,
      top: kind === "empty" ? [] : [
        ...(busy ? [{ account: id(0), program: "bulk-backfill", attempts: 1_900, failed: 4, serviceFailed: 0, refused: 140, cpuMs: 3_100_000, readMs: 1_900_000, wallMs: 2_300_000, lastCode: "program_error" }] : []),
        { account: id(2), program: "scan-wallets", attempts: degraded ? 2_410 : 400, failed: degraded ? 690 : 3, serviceFailed: degraded ? 412 : 0, refused: degraded ? 133 : 0, cpuMs: degraded ? 5_900_000 : 400_000, readMs: degraded ? 3_100_000 : 90_000, wallMs: degraded ? 9_800_000 : 380_000, lastCode: degraded ? "sandbox_crashed" : "program_error" },
        { account: id(0), program: "copy-trader", attempts: 1_820, failed: 12, serviceFailed: 0, refused: 0, cpuMs: 2_400_000, readMs: 800_000, wallMs: 1_500_000, lastCode: "program_error" },
        { account: id(1), program: "daily-report", attempts: 24, failed: 1, serviceFailed: 0, refused: 0, cpuMs: 1_100_000, readMs: 2_200_000, wallMs: 900_000, lastCode: "read_limit" },
        { account: id(4), program: "price-alerts", attempts: 3_600, failed: degraded ? 6 : 0, serviceFailed: degraded ? 6 : 0, refused: 0, cpuMs: 300_000, readMs: 60_000, wallMs: 1_400_000, lastCode: degraded ? "history_unavailable" : null },
        { account: id(5), program: "backtest-ema", attempts: 40, failed: 4, serviceFailed: 0, refused: 0, cpuMs: 1_180_000, readMs: 400_000, wallMs: 1_300_000, lastCode: "cpu_limit" },
      ],
    },
    storage: kind === "empty" ? { enabled: true, committedBytes: 0, ledgerBytes: 0, diskCapBytes: 50 * 2 ** 30, accountCount: 0, otherAccounts: 0, accounts: [] } : {
      enabled: true, committedBytes: (degraded ? 46.8 : 12.4) * 2 ** 30, ledgerBytes: 2 ** 30, diskCapBytes: 50 * 2 ** 30, nearCap: degraded, usedFraction: degraded ? 0.936 : 0.248, accountCount: 640, otherAccounts: 615,
      accounts: accounts.slice(0, 8).map((a, i) => ({ account: a.account, committedBytes: Math.round((degraded && i === 2 ? 22 : 3 / (i + 1)) * 2 ** 30), objects: 12_000 / (i + 1) | 0, areas: { short: 2 ** 29 / (i + 1), long: 2 ** 28 / (i + 1), durable: 2 ** 24 } })),
    },
    webhooks: {
      configured: empty ? 0 : 140, pending: degraded ? 2_310 : empty ? 0 : 4, failed: degraded ? 83 : 0, dropped: degraded ? 12 : 0, slowAccounts: degraded ? 1 : 0,
      oldestPendingAgeMs: degraded ? 34 * 60_000 : kind === "empty" ? null : 4_000, otherAccounts: 0,
      accounts: !degraded ? [] : [
        { account: id(6), enabled: true, pending: 2_200, failed: 80, oldestPendingAgeMs: 34 * 60_000, dropped: 12, failedTotal: 400, slow: true },
        { account: id(7), enabled: true, pending: 110, failed: 3, oldestPendingAgeMs: 6 * 60_000, dropped: 0, failedTotal: 9, slow: false },
      ],
    },
    replays: { limits: { concurrent: 2, global: 8, cpuMs: 1_800_000, readBytes: 8 * 2 ** 30, maxDeliveries: 100_000 }, active: degraded ? 8 : empty ? 0 : busy ? 3 : 1, startedToday: degraded ? 31 : empty ? 0 : 6,
      accounts: busy ? [{ account: id(0), active: 2, startedToday: 4, failedToday: 0 }] : [] },
    exports: { enabled: true, limits: { maxHours: 48, maxBytes: 64 * 2 ** 20, readMs: 8_000, global: 4 }, accounts: kind === "empty" ? 0 : 9, requests: kind === "empty" ? 0 : 212, bytes: kind === "empty" ? 0 : (degraded ? 5.1 : 1.3) * 2 ** 30,
      readMs: 200_000, top: kind === "empty" ? [] : [{ account: id(8), requests: 90, bytes: (degraded ? 1.9 : 0.6) * 2 ** 30, readMs: 120_000 }, { account: id(9), requests: 20, bytes: 0.2 * 2 ** 30, readMs: 30_000 }] },
  };
  return s;
}

/** Un funrun d'avant ces champs : la page doit afficher « non disponible » sans casser. */
export function oldSnapshot(): Snapshot {
  const s = snapshot("degraded") as Record<string, unknown> & Snapshot;
  const copy = JSON.parse(JSON.stringify(s)) as Record<string, any>;
  for (const k of ["latency", "heldReads", "programs"]) delete copy[k];
  delete copy.health.upstream;
  for (const k of ["heldReadsMax", "heldReadsPerAccount", "sandboxSwitches"]) delete copy.config[k];
  for (const k of ["oldestReadyAt", "sandboxesStarted", "runnable", "heldBack"]) delete copy.capacity[k];
  for (const k of ["memoryAnonBytes", "memoryInactiveFileBytes", "cpuPeriods", "cpuThrottledPeriods"]) delete copy.capacity.cgroup[k];
  for (const b of copy.trend) { delete b.wallMs; delete b.ranAttempts; }
  for (const a of copy.accounts) { delete a.ready; delete a.oldestReadyAt; delete a.heldBy; delete a.daily; }
  for (const k of ["nearCap", "usedFraction"]) delete copy.storage[k];
  return copy as Snapshot;
}
