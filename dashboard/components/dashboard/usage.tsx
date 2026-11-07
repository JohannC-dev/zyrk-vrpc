import { fmt } from "@/lib/format";
import type { Counts, UsageSummary } from "@/lib/usage";

const API_BASE = process.env.NEXT_PUBLIC_API_BASE_URL;
type LimitsT = { rpm: number; daily: number; ws: number; subs: number };

function Meter({ value, max }: { value: number; max: number }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return <div className={`meter ${pct > 90 ? "bad" : pct > 70 ? "warn" : ""}`}><span style={{ width: `${pct}%` }} /></div>;
}

export function Limits({ limits, today, activeKeys, totalKeys }: { limits: LimitsT; today: Counts; activeKeys: number; totalKeys: number }) {
  return (
    <>
      <h2>Limites</h2>
      <div className="stats">
        <div><span className="muted">Requêtes aujourd'hui</span><strong>{fmt(today.requests)} / {fmt(limits.daily)}</strong><Meter value={today.requests} max={limits.daily} /></div>
        <div><span className="muted">Débit</span><strong>{fmt(limits.rpm)} req/min</strong></div>
        <div><span className="muted">WebSocket</span><strong>{limits.ws} connexions</strong><span className="muted">{limits.subs} abonnements chacune</span></div>
        <div><span className="muted">Clés actives</span><strong>{activeKeys} / {totalKeys}</strong></div>
      </div>
      {API_BASE && <p className="muted">API : <code>{API_BASE}</code> · <a href={API_BASE}>documentation</a></p>}
    </>
  );
}

export function UsageChart({ summary }: { summary: UsageSummary }) {
  const h = (n: number) => `${(n / summary.peak) * 100}%`;
  return (
    <>
      <h2>Consommation (30 jours)</h2>
      <p className="muted">{fmt(summary.total.requests)} requêtes · <span className="bad">{fmt(summary.total.rejected)} refusées par quota</span> · remontée environ chaque minute.</p>
      <div className="chart" role="img" aria-label="Requêtes par jour">
        {summary.days.map(({ day, counts }) => (
          <div key={day} title={`${day} : ${fmt(counts.requests)} requêtes, ${fmt(counts.rejected)} refusées`}>
            <span style={{ height: h(counts.requests) }} />
            <span className="rej" style={{ height: h(counts.rejected) }} />
          </div>
        ))}
      </div>
    </>
  );
}

export function KeyUsageTable({ perKey, labels }: { perKey: [string, Counts][]; labels: Map<string, string> }) {
  if (perKey.length === 0) return null;
  return (
    <table>
      <thead><tr><th>Clé</th><th className="num">Requêtes</th><th className="num">Messages WS</th><th className="num">Refus quota</th></tr></thead>
      <tbody>
        {perKey.map(([id, c]) => (
          <tr key={id}><td>{labels.get(id) ?? <code>{id}</code>}</td><td className="num">{fmt(c.requests)}</td><td className="num">{fmt(c.ws)}</td><td className={`num ${c.rejected ? "bad" : "muted"}`}>{fmt(c.rejected)}</td></tr>
        ))}
      </tbody>
    </table>
  );
}
