export type UsageRow = { keyId: string; day: string; requests: number; wsMessages: number; rejected: number };
/** Limites WebSocket d'un compte (le débit HTTP est le même pour tous : `ratePerSecond`). */
export type Limits = { ws: number; subs: number };
export type Counts = { requests: number; ws: number; rejected: number };
export type UsageSummary = {
  days: { day: string; counts: Counts }[];
  today: Counts;
  total: Counts;
  peak: number;
  /** Trié par requêtes décroissantes (ordre d'insertion). */
  perKey: Map<string, Counts>;
};

const zero = (): Counts => ({ requests: 0, ws: 0, rejected: 0 });
const add = (c: Counts, r: UsageRow) => { c.requests += r.requests; c.ws += r.wsMessages; c.rejected += r.rejected; };
const isoDay = (ms: number) => new Date(ms).toISOString().slice(0, 10);

/** Agrège les lignes journalières par jour (fenêtre complète, jours vides inclus) et par clé. */
export function summarizeUsage(rows: UsageRow[], nowMs: number, windowDays = 30): UsageSummary {
  const byDay = new Map<string, Counts>();
  for (let i = windowDays - 1; i >= 0; i--) byDay.set(isoDay(nowMs - i * 86_400_000), zero());
  const byKey = new Map<string, Counts>();
  const total = zero();
  for (const r of rows) {
    const d = byDay.get(r.day);
    if (!d) continue;
    add(d, r);
    add(total, r);
    if (!byKey.has(r.keyId)) byKey.set(r.keyId, zero());
    add(byKey.get(r.keyId)!, r);
  }
  const days = [...byDay].map(([day, counts]) => ({ day, counts }));
  return {
    days,
    today: byDay.get(isoDay(nowMs))!,
    total,
    peak: Math.max(1, ...days.map(({ counts }) => counts.requests + counts.rejected)),
    perKey: new Map([...byKey].sort((a, b) => b[1].requests - a[1].requests)),
  };
}
