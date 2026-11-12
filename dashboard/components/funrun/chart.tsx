// Courbe d'une série dans le temps (SVG, sans bibliothèque). Dit toujours ce
// qui est tracé, l'unité, la fenêtre et la taille des tranches ; trace la
// limite quand il y en a une ; grise les tranches où funrun ne tournait pas ;
// et remplace le dessin par une phrase quand il n'y a rien à montrer.

export type Line = { label: string; color: string; values: (number | null)[]; dashed?: boolean };

const W = 640, H = 150, L = 46, R = 8, TOP = 10, B = 22;

function niceMax(v: number) {
  if (v <= 0) return 1;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * p >= v) return m * p;
  return 10 * p;
}

export function Series({ title, what, unit, window, bucket, starts, lines, limit, format, empty, xLabels, scaleToData }: {
  title: string;
  /** Une phrase : ce que montre la courbe et à quoi elle sert. */
  what: string;
  unit: string;
  window: string;
  bucket: string;
  /** Début de chaque tranche (ms) ; null = funrun ne tournait pas. */
  starts: (number | null)[];
  lines: Line[];
  limit?: { value: number; label: string } | null;
  format: (v: number) => string;
  /** Phrase affichée quand aucune valeur n'est au-dessus de zéro. */
  empty: string;
  xLabels: { at: number; text: string }[];
  /** Échelle sur les données : une limite bien au-dessus (plus de 3 fois le maximum) n'écrase pas la courbe, elle est dite en texte. */
  scaleToData?: boolean;
}) {
  const n = starts.length;
  const all = lines.flatMap((l) => l.values.filter((v): v is number => v != null));
  const hasData = all.some((v) => v > 0);
  const dataMax = Math.max(...all, 0);
  const offScale = !!(scaleToData && limit && limit.value > dataMax * 3);
  const top = niceMax(Math.max(dataMax, offScale ? 0 : limit?.value ?? 0, 0) * 1.05);
  const x = (i: number) => L + ((W - L - R) * (i + 0.5)) / n;
  const y = (v: number) => TOP + (H - TOP - B) * (1 - Math.min(v, top) / top);
  const band = (W - L - R) / n;
  return (
    <figure className="fr-chart">
      <figcaption>
        <strong>{title}</strong> <span className="muted">— {unit}, {window}, une valeur par {bucket}</span>
        <span className="muted fr-what">{what}</span>
      </figcaption>
      {!hasData ? <p className="fr-empty muted">{empty}</p> : (
        <>
          <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`${title} (${unit}, ${window})`}>
            {starts.map((t, i) => t == null && <rect key={i} x={x(i) - band / 2} y={TOP} width={band + 0.5} height={H - TOP - B} className="fr-off" />)}
            {[0, top / 2, top].map((v) => (
              <g key={v}>
                <line x1={L} x2={W - R} y1={y(v)} y2={y(v)} className="fr-grid" />
                <text x={L - 4} y={y(v) + 4} textAnchor="end" className="fr-axis">{format(v)}</text>
              </g>
            ))}
            {xLabels.map((l) => <text key={l.at} x={x(l.at)} y={H - 6} textAnchor="middle" className="fr-axis">{l.text}</text>)}
            {limit && limit.value <= top && (
              <g>
                <line x1={L} x2={W - R} y1={y(limit.value)} y2={y(limit.value)} className="fr-limit" />
                <text x={W - R - 2} y={y(limit.value) - 3} textAnchor="end" className="fr-axis fr-limit-text">{limit.label}</text>
              </g>
            )}
            {lines.map((l) => <path key={l.label} d={path(l.values, x, y)} stroke={l.color} strokeDasharray={l.dashed ? "4 3" : undefined} className="fr-line" />)}
          </svg>
          <div className="fr-legend">
            {lines.map((l) => {
              const last = [...l.values].reverse().find((v) => v != null);
              return <span key={l.label}><i style={{ background: l.color }} />{l.label}{last != null && <span className="muted"> (dernière : {format(last)})</span>}</span>;
            })}
            {limit && (offScale ? <span className="muted">{limit.label}, hors échelle (bien au-dessus des valeurs)</span> : <span><i className="fr-limit-key" />{limit.label}</span>)}
            {starts.some((t) => t == null) && <span><i className="fr-off-key" />funrun arrêté</span>}
          </div>
        </>
      )}
    </figure>
  );
}

/** Segments d'une série, coupés aux valeurs manquantes. */
function path(values: (number | null)[], x: (i: number) => number, y: (v: number) => number) {
  let d = "", open = false;
  values.forEach((v, i) => {
    if (v == null) { open = false; return; }
    // Un point isolé (entre deux trous) reste visible : un segment de longueur quasi nulle, bouts ronds.
    d += open ? `L${x(i).toFixed(1)},${y(v).toFixed(1)}` : `M${x(i).toFixed(1)},${y(v).toFixed(1)}h0.01`;
    open = true;
  });
  return d;
}
