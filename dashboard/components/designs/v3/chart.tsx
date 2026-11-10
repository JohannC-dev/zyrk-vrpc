"use client";
// Graphique en colonnes minimaliste : pas de quadrillage, une ligne de base,
// annotations posées directement sur le dessin, détail au survol en légende.
import { useState, type ReactNode } from "react";
import { cn } from "@/lib/utils";

export type Col = {
  id: string;
  /** Segments empilés, du bas vers le haut. */
  parts: { v: number; cls: string }[];
  /** Phrase affichée au survol. */
  tip: string;
  /** Tranche sans donnée (grisée). */
  absent?: boolean;
};
export type Mark = { index: number; label: ReactNode; strong?: boolean };

const place = (index: number, n: number) => {
  const r = (index + 0.5) / n;
  return { left: `${r * 100}%`, transform: r < 0.12 ? "translateX(-0.5rem)" : r > 0.88 ? "translateX(calc(-100% + 0.5rem))" : "translateX(-50%)" };
};

export function Columns({ cols, max, height = 180, gap = true, notes = [], axis = [], label, idle, className }: {
  cols: Col[]; max: number; height?: number; gap?: boolean;
  /** Annotations au-dessus des colonnes (pic, événement). */
  notes?: Mark[];
  /** Repères sous l'axe (dates, « aujourd'hui »). */
  axis?: Mark[];
  label: string; idle: ReactNode; className?: string;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const n = cols.length;
  const top = (c: Col) => c.parts.reduce((s, p) => s + p.v, 0) / max;
  return (
    <figure className={cn("select-none", className)}>
      <figcaption aria-live="polite" className="v3-num min-h-12 text-[15px] leading-snug text-foreground sm:min-h-6">
        {hover == null ? <span className="text-muted-foreground">{idle}</span> : cols[hover].tip}
      </figcaption>
      <div className="relative mt-8" style={{ height }}>
        {notes.map((m) => (
          <div key={`n${m.index}`} className="pointer-events-none absolute z-10 flex flex-col items-start" style={{ ...place(m.index, n), bottom: `calc(${cols[m.index].absent ? 100 : Math.min(1, top(cols[m.index])) * 100}% + 4px)` }}>
            <span className={cn("v3-num font-heading text-sm whitespace-nowrap italic", m.strong ? "text-foreground" : "text-muted-foreground")}>{m.label}</span>
          </div>
        ))}
        <div role="img" aria-label={label} className="flex h-full items-end border-b border-(--v3-rule)" onMouseLeave={() => setHover(null)}>
          {cols.map((c, i) => (
            <div key={c.id} onMouseEnter={() => setHover(i)} onPointerDown={() => setHover(i)}
              className={cn("flex h-full min-w-0 flex-1 flex-col-reverse", gap && "px-px sm:px-[2px]", c.absent && "bg-muted", hover === i && !c.absent && "bg-foreground/[0.06]")}>
              {c.parts.map((p, j) => <span key={j} className={cn("block w-full shrink-0", p.cls)} style={{ height: `${Math.min(100, (p.v / max) * 100)}%` }} />)}
            </div>
          ))}
        </div>
      </div>
      <div className="relative mt-1.5 h-5 text-[13px] text-muted-foreground">
        {axis.map((m) => (
          <span key={`a${m.index}`} className={cn("v3-num absolute whitespace-nowrap", m.strong && "font-semibold text-foreground")} style={place(m.index, n)}>{m.label}</span>
        ))}
      </div>
    </figure>
  );
}

/** Pastille de légende intégrée à une phrase. */
export function Swatch({ cls }: { cls: string }) {
  return <span aria-hidden className={cn("mr-1 inline-block size-2.5 translate-y-[-1px] align-middle", cls)} />;
}
