"use client";
// Petits graphes SVG sur un même axe de temps (sans bibliothèque). Survoler
// l'un place le curseur au même instant sur tous et ouvre une info-bulle
// avec toutes les valeurs. Une limite est tracée en pointillé rouge, sauf si
// elle est bien au-dessus des valeurs (elle écraserait la courbe) : elle est
// alors seulement dite sous le graphe. Zone grise : funrun ne tournait pas.
import { useState } from "react";

export type Metric = {
  label: string;
  /** Une valeur par point ; null = rien de mesuré (funrun arrêté, ou funrun trop ancien). */
  values: (number | null)[];
  color: string;
  format: (v: number) => string;
  limit?: { value: number; label: string } | null;
  /** Ton du chiffre affiché en grand (le dernier point). */
  tone?: string;
};

const H = 46;
const W = 1000;

/** Aire sous la courbe, coupée aux valeurs manquantes. */
function areaPath(values: (number | null)[], top: number): string {
  const n = values.length, step = W / Math.max(1, n - 1);
  const y = (v: number) => H - 1 - (Math.min(v, top) / top) * (H - 4);
  let d = "", run: [number, number][] = [];
  const flush = () => {
    if (!run.length) return;
    if (run.length === 1) run.push([run[0][0] + step / 2, run[0][1]]); // point isolé : reste visible
    d += `M${run[0][0].toFixed(1)},${H}${run.map(([x, v]) => `L${x.toFixed(1)},${v.toFixed(1)}`).join("")}L${run.at(-1)![0].toFixed(1)},${H}Z`;
    run = [];
  };
  values.forEach((v, i) => (v == null ? flush() : run.push([i * step, y(v)])));
  flush();
  return d;
}

/** Échelle : le maximum des valeurs, ou la limite si elle est proche (moins de 3 fois le maximum). */
function scale(m: Metric) {
  const max = Math.max(0, ...m.values.map((v) => v ?? 0));
  const shown = !!m.limit && m.limit.value <= Math.max(max, 1e-9) * 3;
  return { max, top: Math.max(max, shown ? m.limit!.value : 0) * 1.05 || 1, limitShown: shown };
}

type Hover = { i: number; x: number; y: number } | null;

function useHover(n: number) {
  const [h, setH] = useState<Hover>(null);
  const onMove = (e: React.MouseEvent<SVGSVGElement>) => {
    const r = e.currentTarget.getBoundingClientRect();
    setH({ i: Math.max(0, Math.min(n - 1, Math.round(((e.clientX - r.left) / r.width) * (n - 1)))), x: e.clientX, y: e.clientY });
  };
  return { h, onMove, onLeave: () => setH(null) };
}

/** Info-bulle fixe à l'écran (un tableau qui défile ne la coupe pas), retournée près des bords. */
function Tip({ h, children }: { h: NonNullable<Hover>; children: React.ReactNode }) {
  const left = h.x + 300 > window.innerWidth ? h.x - 300 : h.x + 14;
  const top = h.y + 280 > window.innerHeight ? h.y - 260 : h.y + 14;
  return <div className="fr-tip" role="tooltip" style={{ left: Math.max(4, left), top: Math.max(4, top) }}>{children}</div>;
}

export function MetricGrid({ metrics, pointLabel, axis, off, markers = [], current }: {
  metrics: Metric[];
  /** Ce que couvre le point i (« 14:05 – 14:10 », « 12 nov. »). */
  pointLabel: (i: number) => string;
  /** Repères sous la grille : [indice, texte]. */
  axis: [number, string][];
  /** Points où funrun ne tournait pas (zone grise). */
  off: boolean[];
  /** Traits verticaux (redémarrages). */
  markers?: { i: number; text: string; tone: "bad" | "muted" }[];
  /** Ce que montre le chiffre en grand hors survol (« dernière période de 5 min »). */
  current: string;
}) {
  const n = metrics[0]?.values.length ?? 0;
  const { h, onMove, onLeave } = useHover(n);
  const x = (i: number) => (i / Math.max(1, n - 1)) * W;
  const band = W / Math.max(1, n);
  const near = h ? markers.filter((m) => Math.abs(m.i - h.i) <= 1) : [];
  return (
    <div className="fr-mgrid">
      {metrics.map((m) => {
        const { max, top, limitShown } = scale(m);
        const last = [...m.values].reverse().find((v) => v != null);
        const v = h ? m.values[h.i] : last;
        const ly = limitShown ? H - 1 - (m.limit!.value / top) * (H - 4) : 0;
        return (
          <div key={m.label} className="fr-mtile">
            <div className="fr-mhead">
              <span>{m.label}</span>
              <strong className={h ? undefined : m.tone} title={h ? pointLabel(h.i) : current}>{v == null ? "—" : m.format(v)}</strong>
            </div>
            <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" height={H} onMouseMove={onMove} onMouseLeave={onLeave}
              role="img" aria-label={`${m.label} : maximum ${m.format(max)}${m.limit ? `, ${m.limit.label}` : ""}`}>
              {off.map((o, i) => o && <rect key={i} x={x(i) - band / 2} width={band + 1} y={0} height={H} className="fr-off" />)}
              <path d={areaPath(m.values, top)} fill={m.color} fillOpacity={0.22} stroke={m.color} strokeWidth={1.5} vectorEffect="non-scaling-stroke" strokeLinejoin="round" />
              {limitShown && <line x1={0} x2={W} y1={ly} y2={ly} className="fr-limit" vectorEffect="non-scaling-stroke" />}
              {markers.map((k) => <line key={k.i} x1={x(k.i)} x2={x(k.i)} y1={0} y2={H} className={`fr-marker fr-marker-${k.tone}`} vectorEffect="non-scaling-stroke" />)}
              {h && <line x1={x(h.i)} x2={x(h.i)} y1={0} y2={H} className="fr-cursor" vectorEffect="non-scaling-stroke" />}
              <line x1={0} x2={W} y1={H - 0.5} y2={H - 0.5} className="fr-grid" vectorEffect="non-scaling-stroke" />
            </svg>
            <div className="fr-mfoot muted"><span>max {m.format(max)}</span>{m.limit && <span className={limitShown ? "bad" : undefined}>{m.limit.label}{limitShown ? "" : " (hors échelle)"}</span>}</div>
          </div>
        );
      })}
      <div className="fr-maxis muted">
        {axis.map(([i, t]) => <span key={i} style={{ left: `${(i / Math.max(1, n - 1)) * 100}%`, transform: i === n - 1 ? "translateX(-100%)" : i === 0 ? undefined : "translateX(-50%)" }}>{t}</span>)}
      </div>
      {h && (
        <Tip h={h}>
          <b>{pointLabel(h.i)}</b>
          {off[h.i] ? <div className="bad">funrun ne tournait pas</div> : (
            <table><tbody>{metrics.map((m) => (
              <tr key={m.label}>
                <td><i style={{ background: m.color }} />{m.label}</td>
                <td className="num">{m.values[h.i] == null ? "—" : m.format(m.values[h.i]!)}</td>
              </tr>
            ))}</tbody></table>
          )}
          {near.map((k) => <div key={k.i} className={k.tone}>{k.text}</div>)}
        </Tip>
      )}
    </div>
  );
}

/** Mini-courbe d'une ligne de tableau, avec info-bulle par point. */
export function Sparkline({ values, tip, label, width = 120 }: { values: number[]; tip: (i: number) => React.ReactNode; label: string; width?: number }) {
  const { h, onMove, onLeave } = useHover(values.length);
  const top = Math.max(1, ...values) * 1.05;
  const x = (i: number) => (i / Math.max(1, values.length - 1)) * W;
  return (
    <>
      <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" width={width} height={24} className="fr-spark" onMouseMove={onMove} onMouseLeave={onLeave} role="img" aria-label={label}>
        <path d={areaPath(values, top)} fill="var(--accent)" fillOpacity={0.22} stroke="var(--accent)" strokeWidth={1.25} vectorEffect="non-scaling-stroke" />
        {h && <line x1={x(h.i)} x2={x(h.i)} y1={0} y2={H} className="fr-cursor" vectorEffect="non-scaling-stroke" />}
      </svg>
      {h && <Tip h={h}>{tip(h.i)}</Tip>}
    </>
  );
}
