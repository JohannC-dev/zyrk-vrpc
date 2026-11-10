"use client";
// Briques de la v5 : cadre, navigation en segments, cases chiffrées, jauges à
// 10 blocs, boutons à ombre dure, histogrammes nets.
import { useState, type ComponentProps, type ReactNode } from "react";
import Link from "next/link";
import { DesignScope } from "@/components/designs/scope";
import { ThemeToggle } from "@/components/theme-toggle";
import { cn } from "@/lib/utils";
import { hrefFor, type Section, type Session } from "@/lib/views";
import { grotesk, mono } from "./fonts";
import "./theme.css";

export type Tone = "good" | "warn" | "bad" | "muted" | undefined;

export function Scope({ children }: { children: ReactNode }) {
  return <DesignScope id="v5" sans={grotesk} mono={mono} heading={grotesk}>{children}</DesignScope>;
}

export const toneText = (t: Tone) =>
  t === "bad" ? "text-destructive" : t === "warn" ? "bg-accent px-1 text-accent-foreground" : t === "muted" ? "text-muted-foreground" : "";

/** Libellé en capitales espacées. */
export function Kicker({ children, className }: { children: ReactNode; className?: string }) {
  return <span className={cn("font-mono text-[0.68rem] font-bold uppercase tracking-[0.14em]", className)}>{children}</span>;
}

/** Bouton rectangulaire à ombre dure. */
export function Btn({ tone = "plain", className, ...props }: ComponentProps<"button"> & { tone?: "plain" | "solid" | "danger" | "signal" }) {
  return (
    <button
      type="button"
      {...props}
      className={cn(
        "v5-press inline-flex h-9 shrink-0 items-center justify-center gap-2 px-3 font-mono text-xs font-bold uppercase tracking-[0.1em] whitespace-nowrap [&_svg]:size-4",
        tone === "plain" && "bg-background text-foreground",
        tone === "solid" && "bg-foreground text-background",
        tone === "danger" && "bg-destructive text-white",
        tone === "signal" && "bg-accent text-accent-foreground",
        className,
      )}
    />
  );
}

/** Jauge en 10 blocs ; rouge au-delà de 90 %, jaune au-delà de 70 %. */
export function Gauge({ value, max, className }: { value: number; max: number; className?: string }) {
  const share = max > 0 ? Math.min(1, Math.max(0, value / max)) : 0;
  const on = value > 0 ? Math.max(1, Math.round(share * 10)) : 0;
  const fill = share > 0.9 ? "bg-destructive" : share > 0.7 ? "bg-accent" : "bg-foreground";
  const pct = (share * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 });
  return (
    <div className={cn("flex items-center gap-2", className)} role="meter" aria-valuemin={0} aria-valuemax={100} aria-valuenow={share * 100} aria-label={`${pct} %`}>
      <div className="grid flex-1 grid-cols-10 gap-[3px]">
        {Array.from({ length: 10 }, (_, i) => (
          <span key={i} className={cn("h-3 border-2 border-foreground", i < on ? fill : "bg-background")} />
        ))}
      </div>
      <span className="w-12 text-right font-mono text-[0.7rem] font-bold tabular-nums">{pct}%</span>
    </div>
  );
}

/** Case chiffrée : libellé, énorme chiffre mono, unité en petit, détail, jauge. */
export function Cell({ label, value, unit, sub, tone, gauge, title, className, size = "lg" }: {
  label: ReactNode; value: ReactNode; unit?: ReactNode; sub?: ReactNode; tone?: Tone; gauge?: [number, number];
  title?: string; className?: string; size?: "lg" | "md";
}) {
  return (
    <div title={title} className={cn("flex min-w-0 flex-col gap-2 border-2 border-foreground bg-background p-3 sm:p-4", className)}>
      <Kicker className="text-muted-foreground">{label}</Kicker>
      <div className="flex min-w-0 flex-wrap items-baseline gap-x-2">
        <span className={cn(
          "font-mono font-extrabold leading-none tracking-tight tabular-nums break-all",
          size === "lg" ? "text-4xl sm:text-5xl" : "text-2xl sm:text-3xl",
          toneText(tone),
        )}>{value}</span>
        {unit && <span className="font-mono text-xs font-bold uppercase tracking-wider text-muted-foreground">{unit}</span>}
      </div>
      {gauge && <Gauge value={gauge[0]} max={gauge[1]} />}
      {sub && <p className="font-mono text-[0.72rem] leading-snug text-muted-foreground">{sub}</p>}
    </div>
  );
}

/** En-tête de section : numéro, grand titre en capitales, complément à droite. */
export function SectionHead({ n, title, aside, info }: { n: string; title: ReactNode; aside?: ReactNode; info?: ReactNode }) {
  return (
    <div className="mt-12 mb-4 border-t-4 border-foreground pt-3">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <h2 className="flex items-baseline gap-3 font-heading text-2xl font-bold uppercase leading-none tracking-tight sm:text-4xl">
          <span className="font-mono text-sm font-bold tracking-widest text-muted-foreground">{n}</span>
          {title}
        </h2>
        {aside}
      </div>
      {info && <p className="mt-2 max-w-3xl font-mono text-xs leading-relaxed text-muted-foreground">{info}</p>}
    </div>
  );
}

/** Tableau-grille dans son propre conteneur défilant. */
export function GridTable({ children, label, className }: { children: ReactNode; label?: string; className?: string }) {
  return (
    <div className={cn("w-full max-w-full min-w-0 overflow-x-auto bg-background", className)} role="region" aria-label={label} tabIndex={0}>
      <table className="v5-table text-sm">{children}</table>
    </div>
  );
}

export function Note({ children, tone, className }: { children: ReactNode; tone?: Tone; className?: string }) {
  return (
    <div className={cn(
      "border-2 border-foreground p-3 font-mono text-xs leading-relaxed sm:p-4",
      tone === "bad" ? "bg-destructive text-white" : tone === "warn" ? "bg-accent text-accent-foreground" : "bg-background",
      className,
    )}>{children}</div>
  );
}

// ---------- Cadre et navigation ----------

const SECTIONS: { id: Section; n: string; label: string; admin: boolean }[] = [
  { id: "dashboard", n: "01", label: "Clés", admin: false },
  { id: "admin", n: "02", label: "Comptes", admin: true },
  { id: "functions", n: "03", label: "Fonctions", admin: true },
];

export function Brand({ className }: { className?: string }) {
  return (
    <span className={cn("inline-flex items-center gap-2 font-heading text-lg font-bold uppercase tracking-tight", className)}>
      <span aria-hidden className="inline-block size-4 bg-accent outline-2 outline-foreground" />Zyrk
    </span>
  );
}

export function Shell({ session, section, children }: { session: Session; section: Section; children: ReactNode }) {
  const admin = session.me.role === "admin";
  const items = SECTIONS.filter((s) => !s.admin || admin);
  return (
    <Scope>
      <div className="flex min-h-dvh flex-col bg-background text-foreground">
        <header className="border-b-2 border-foreground">
          <div className="mx-auto flex max-w-[1320px] flex-wrap items-center gap-x-4 gap-y-2 px-4 py-3 sm:px-6">
            <Brand />
            <Kicker className="hidden text-muted-foreground md:inline">Espace développeur / passerelle API</Kicker>
            <div className="ml-auto flex min-w-0 items-center gap-3">
              <span className="min-w-0 truncate font-mono text-xs" title={session.me.email}>{session.me.email}</span>
              {admin && <span className="hidden bg-foreground px-1.5 py-0.5 font-mono text-[0.62rem] font-bold uppercase tracking-widest text-background sm:inline">admin</span>}
              <ThemeToggle variant="outline" className="v5-press size-9 rounded-none bg-background hover:bg-accent hover:text-accent-foreground dark:bg-background dark:hover:bg-accent" />
              <Btn onClick={session.signOut} aria-label="Déconnexion"><span className="hidden sm:inline">Déconnexion</span><span className="sm:hidden">Quitter</span></Btn>
            </div>
          </div>
        </header>
        <nav aria-label="Rubriques" className="border-b-2 border-foreground">
          <div className={cn("grid", items.length === 3 ? "grid-cols-3" : "grid-cols-1")}>
            {items.map((s, i) => {
              const on = s.id === section;
              return (
                <Link key={s.id} href={hrefFor(session, s.id)} aria-current={on ? "page" : undefined}
                  className={cn(
                    "group flex min-w-0 flex-col gap-1 px-3 py-3 sm:flex-row sm:items-baseline sm:gap-4 sm:px-6 sm:py-5",
                    i > 0 && "border-l-2 border-foreground",
                    on ? "bg-foreground text-background" : "hover:bg-accent hover:text-accent-foreground",
                  )}>
                  <span className={cn("font-mono text-xs font-bold sm:text-sm", on ? "w-fit bg-accent px-1 text-accent-foreground" : "text-muted-foreground group-hover:text-accent-foreground")}>{s.n}</span>
                  <span className="truncate font-heading text-base font-bold uppercase leading-none tracking-tight sm:text-3xl">{s.label}</span>
                  {on && <span aria-hidden className="ml-auto hidden font-mono text-sm sm:inline">■</span>}
                </Link>
              );
            })}
          </div>
        </nav>
        <main className="v5-grid flex-1">
          <div className="mx-auto max-w-[1320px] min-w-0 px-4 pt-8 pb-24 sm:px-6">{children}</div>
        </main>
      </div>
    </Scope>
  );
}

/** Grand titre de page, en capitales. */
export function PageTitle({ kicker, children, aside }: { kicker: string; children: ReactNode; aside?: ReactNode }) {
  return (
    <div className="flex flex-wrap items-end justify-between gap-4">
      <div className="min-w-0">
        <Kicker className="text-muted-foreground">{kicker}</Kicker>
        <h1 className="mt-1 font-heading text-[2.6rem] font-bold uppercase leading-[0.88] tracking-[-0.03em] break-words sm:text-7xl lg:text-8xl">{children}</h1>
      </div>
      {aside}
    </div>
  );
}

// ---------- Histogramme ----------

export type Bar = { key: string | number; parts: { value: number; className: string }[]; title: string; empty?: boolean; tick?: string };

/** Barres verticales empilées, axes et quadrillage visibles ; la barre survolée est détaillée dans la ligne de lecture. */
export function Bars({ bars, peak, height = 220, gap = 2, label, fmtTick, idle, className }: {
  bars: Bar[]; peak: number; height?: number; gap?: number; label: string; fmtTick: (n: number) => string; idle: ReactNode; className?: string;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const top = Math.max(1, peak);
  const ticks = [1, 0.75, 0.5, 0.25, 0];
  const read = hover != null ? bars[hover] : null;
  return (
    <div className={cn("border-2 border-foreground bg-background", className)}>
      <div className="flex min-h-10 items-center gap-2 border-b-2 border-foreground px-3 py-2 font-mono text-xs" aria-live="polite">
        <span className="shrink-0 bg-foreground px-1.5 py-0.5 text-[0.62rem] font-bold tracking-widest text-background">LECTURE</span>
        <span className="min-w-0 truncate">{read ? read.title : idle}</span>
      </div>
      <div className="flex p-3 pr-4">
        <div className="relative w-12 shrink-0 font-mono text-[0.62rem] tabular-nums text-muted-foreground" style={{ height }} aria-hidden>
          {ticks.map((t) => (
            <span key={t} className="absolute right-2 -translate-y-1/2 leading-none" style={{ top: `${(1 - t) * 100}%` }}>{fmtTick(top * t)}</span>
          ))}
        </div>
        <div className="min-w-0 flex-1">
          <div className="relative border-b-2 border-l-2 border-foreground" style={{ height }} role="img" aria-label={label}
            onMouseLeave={() => setHover(null)}>
            {ticks.slice(0, 4).map((t) => (
              <span key={t} aria-hidden className="absolute inset-x-0 border-t border-foreground/20" style={{ top: `${(1 - t) * 100}%` }} />
            ))}
            <div className="absolute inset-0 flex items-end" style={{ gap }}>
              {bars.map((b, i) => (
                <div key={b.key} title={b.title} onMouseEnter={() => setHover(i)}
                  className={cn("relative flex h-full min-w-0 flex-1 flex-col-reverse", b.empty && "v5-hatch bg-muted", hover === i && "bg-accent/40")}>
                  {!b.empty && b.parts.map((p, j) => (
                    <span key={j} className={cn("block w-full shrink-0", p.className)} style={{ height: `${(p.value / top) * 100}%` }} />
                  ))}
                </div>
              ))}
            </div>
          </div>
          <div className="relative mt-1 h-4 font-mono text-[0.62rem] text-muted-foreground" aria-hidden>
            {bars.map((b, i) => b.tick && (
              <span key={b.key} className="absolute -translate-x-1/2 whitespace-nowrap" style={{ left: `${((i + 0.5) / bars.length) * 100}%` }}>{b.tick}</span>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}

export function Legend({ items }: { items: { label: string; className: string }[] }) {
  return (
    <div className="flex flex-wrap gap-x-4 gap-y-1 font-mono text-[0.68rem] font-bold uppercase tracking-wider">
      {items.map((i) => (
        <span key={i.label} className="inline-flex items-center gap-1.5"><span className={cn("inline-block size-3 border-2 border-foreground", i.className)} />{i.label}</span>
      ))}
    </div>
  );
}

/** Nombre compact pour les axes (12 k, 1,2 M). */
export const compact = (n: number) => n.toLocaleString("fr-FR", { notation: "compact", maximumFractionDigits: 1 });
