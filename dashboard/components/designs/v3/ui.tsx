"use client";
// Briques de la version éditoriale : en-tête de journal, colonne de lecture,
// sections numérotées, faits chiffrés, jauges fines, tableaux à filets.
import { useState, type ReactNode } from "react";
import Link from "next/link";
import { MenuIcon, XIcon } from "lucide-react";
import { DesignScope } from "@/components/designs/scope";
import { ThemeToggle } from "@/components/theme-toggle";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { cn } from "@/lib/utils";
import { hrefFor, type Section as Rubrique, type Session } from "@/lib/views";
import { heading, mono, sans } from "./fonts";

export type Tone = "good" | "warn" | "bad" | "muted";
export const TONE_TEXT: Record<Tone, string> = {
  good: "text-success", warn: "text-warning", bad: "text-destructive", muted: "text-muted-foreground",
};

/** Enveloppe commune à tous les écrans (polices, jetons, fond papier). */
export function Scope({ children }: { children: ReactNode }) {
  return (
    <DesignScope id="v3" sans={sans} mono={mono} heading={heading}>
      <div className="min-h-svh bg-background font-sans text-[17px] leading-relaxed text-foreground antialiased">{children}</div>
    </DesignScope>
  );
}

export function Logotype({ className }: { className?: string }) {
  return <span className={cn("v3-display font-heading font-semibold tracking-tight", className)}>Zyrk</span>;
}

const RUBRIQUES: { id: Rubrique; label: string; admin?: boolean }[] = [
  { id: "dashboard", label: "Clés et consommation" },
  { id: "admin", label: "Administration", admin: true },
  { id: "functions", label: "Fonctions", admin: true },
];

/** En-tête horizontal centré, façon une de journal. */
function Masthead({ session, section }: { session: Session; section: Rubrique }) {
  const [open, setOpen] = useState(false);
  const links = RUBRIQUES.filter((r) => !r.admin || session.me.role === "admin");
  return (
    <header className="px-4 sm:px-6">
      {/* Bureau */}
      <div className="mx-auto hidden max-w-[1100px] sm:block">
        <div className="flex items-center justify-between gap-4 border-b border-border py-2 text-sm text-muted-foreground">
          <span className="v3-caps">Espace développeur</span>
          <span className="flex min-w-0 items-center gap-3">
            <span className="truncate" title={session.me.email}>{session.me.email}</span>
            <span aria-hidden className="text-border">|</span>
            <button type="button" onClick={session.signOut} className="v3-link text-foreground">Déconnexion</button>
            <ThemeToggle className="-mr-2" />
          </span>
        </div>
        <div className="pt-7 pb-5 text-center">
          <Link href={hrefFor(session, "dashboard")} className="inline-block"><Logotype className="text-5xl" /></Link>
        </div>
        <nav aria-label="Rubriques" className="flex justify-center gap-9 border-y-[3px] border-double border-(--v3-rule) py-2.5 text-[15px]">
          {links.map((r) => (
            <Link key={r.id} href={hrefFor(session, r.id)} aria-current={r.id === section ? "page" : undefined}
              className={cn("v3-link", r.id === section ? "text-foreground" : "text-muted-foreground hover:text-foreground")}>{r.label}</Link>
          ))}
        </nav>
      </div>
      {/* Mobile */}
      <Collapsible open={open} onOpenChange={setOpen} className="sm:hidden">
        <div className="flex items-center justify-between border-b-[3px] border-double border-(--v3-rule) py-3">
          <Link href={hrefFor(session, "dashboard")}><Logotype className="text-3xl" /></Link>
          <span className="flex items-center gap-1">
            <ThemeToggle />
            <CollapsibleTrigger className="inline-flex items-center gap-1.5 rounded-md px-2 py-1.5 text-sm" aria-label={open ? "Fermer le menu" : "Ouvrir le menu"}>
              {open ? <XIcon className="size-4" /> : <MenuIcon className="size-4" />} Menu
            </CollapsibleTrigger>
          </span>
        </div>
        <CollapsibleContent>
          <nav aria-label="Rubriques" className="flex flex-col border-b border-border py-2">
            {links.map((r) => (
              <Link key={r.id} href={hrefFor(session, r.id)} aria-current={r.id === section ? "page" : undefined}
                className={cn("v3-link py-2 font-heading text-xl", r.id !== section && "text-muted-foreground")} onClick={() => setOpen(false)}>{r.label}</Link>
            ))}
            <div className="mt-2 flex items-center justify-between gap-3 border-t border-border pt-3 text-sm">
              <span className="min-w-0 truncate text-muted-foreground">{session.me.email}</span>
              <button type="button" onClick={session.signOut} className="v3-link shrink-0">Déconnexion</button>
            </div>
          </nav>
        </CollapsibleContent>
      </Collapsible>
    </header>
  );
}

function Colophon() {
  return (
    <footer className="mx-auto mt-24 max-w-[1100px] px-4 pb-16 sm:px-6">
      <div className="flex flex-col items-center gap-1 border-t border-border pt-6 text-center text-sm text-muted-foreground">
        <Logotype className="text-xl text-foreground" />
        <span>Espace développeur · clés API, consommation et quotas</span>
      </div>
    </footer>
  );
}

/** Page avec en-tête : une colonne de lecture centrale. */
export function Page({ session, section, children, wide }: { session: Session; section: Rubrique; children: ReactNode; wide?: boolean }) {
  return (
    <Scope>
      <Masthead session={session} section={section} />
      <main className={cn("mx-auto px-4 pt-12 sm:px-6 sm:pt-16", wide ? "max-w-[1008px]" : "max-w-[904px]")}>{children}</main>
      <Colophon />
    </Scope>
  );
}

/** Titre d'article : surtitre, grand titre, chapeau. */
export function Headline({ kicker, title, lede }: { kicker: ReactNode; title: ReactNode; lede?: ReactNode }) {
  return (
    <div className="pb-10">
      <p className="v3-caps text-sm text-primary">{kicker}</p>
      <h1 className="v3-display mt-3 font-heading text-[2.5rem] leading-[1.08] font-medium text-balance sm:text-[3.6rem]">{title}</h1>
      {lede && <div className="mt-5 max-w-[42rem] text-lg leading-relaxed text-muted-foreground sm:text-xl">{lede}</div>}
    </div>
  );
}

/** Section d'article : filet, numéro, titre en serif, introduction. */
export function Section({ n, title, intro, children, aside }: { n?: number | string; title: ReactNode; intro?: ReactNode; children?: ReactNode; aside?: ReactNode }) {
  return (
    <section className="border-t border-(--v3-rule) pt-6 pb-14">
      <div className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-2">
        <h2 className="flex items-baseline gap-3 font-heading text-[1.75rem] leading-tight font-medium sm:text-[2.1rem]">
          {n != null && <span className="v3-num font-heading text-lg font-normal text-primary italic">{typeof n === "number" ? String(n).padStart(2, "0") : n}</span>}
          <span className="v3-display">{title}</span>
        </h2>
        {aside}
      </div>
      {intro && <div className="mt-3 max-w-[44rem] text-muted-foreground">{intro}</div>}
      {children && <div className="mt-8">{children}</div>}
    </section>
  );
}

/** Intertitre à l'intérieur d'une section. */
export function Subhead({ children, className }: { children: ReactNode; className?: string }) {
  return <h3 className={cn("v3-caps mb-3 text-sm text-muted-foreground", className)}>{children}</h3>;
}

/** Jauge horizontale fine ; orange au-delà de 70 %, rouge au-delà de 90 %. */
export function Gauge({ value, max, className, label }: { value: number; max: number; className?: string; label?: string }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <div role="meter" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.round(pct)} aria-label={label}
      className={cn("relative h-[3px] w-full bg-border", className)}>
      <span className={cn("absolute inset-y-0 left-0", pct > 90 ? "bg-destructive" : pct > 70 ? "bg-warning" : "bg-foreground")} style={{ width: `${pct}%` }} />
    </div>
  );
}

/** Fait chiffré : petite légende, grand chiffre en serif, jauge et note. */
export function Fact({ label, value, sub, tone, gauge, size = "md", className }: {
  label: ReactNode; value: ReactNode; sub?: ReactNode; tone?: Tone; gauge?: [number, number]; size?: "md" | "lg"; className?: string;
}) {
  return (
    <div className={cn("min-w-0", className)}>
      <p className="v3-caps text-[13px] text-muted-foreground">{label}</p>
      <p className={cn("v3-num mt-1 font-heading leading-tight font-medium break-words", size === "lg" ? "text-4xl" : "text-[1.7rem]", tone && TONE_TEXT[tone])}>{value}</p>
      {gauge && <Gauge value={gauge[0]} max={gauge[1]} className="mt-2.5" label={typeof label === "string" ? label : undefined} />}
      {sub && <p className="mt-1.5 text-[15px] leading-snug text-muted-foreground">{sub}</p>}
    </div>
  );
}

/** Grille de faits séparés par des filets. */
export function Facts({ children, cols = 2 }: { children: ReactNode; cols?: 2 | 3 | 4 }) {
  return (
    <div className={cn("grid gap-x-10 gap-y-8", cols === 2 && "sm:grid-cols-2", cols === 3 && "sm:grid-cols-3", cols === 4 && "sm:grid-cols-2 lg:grid-cols-4")}>{children}</div>
  );
}

/** État en badge texte (petites capitales et pastille). */
export function Mark({ tone, children, className }: { tone: Tone; children: ReactNode; className?: string }) {
  return (
    <span className={cn("v3-caps inline-flex items-center gap-1.5 text-[13px] whitespace-nowrap", TONE_TEXT[tone], className)}>
      <span aria-hidden className="size-1.5 rounded-full bg-current" />{children}
    </span>
  );
}

/** Encadré d'avertissement façon note de la rédaction. */
export function Note({ tone = "muted", title, children, className, role }: { tone?: Tone; title?: ReactNode; children?: ReactNode; className?: string; role?: string }) {
  const bar = { good: "border-success", warn: "border-warning", bad: "border-destructive", muted: "border-foreground/40" }[tone];
  return (
    <div role={role} className={cn("border-l-[3px] py-1 pl-5", bar, className)}>
      {title && <p className={cn("font-heading text-xl font-medium", tone !== "muted" && TONE_TEXT[tone])}>{title}</p>}
      {children && <div className={cn("text-[16px] text-muted-foreground", title && "mt-1")}>{children}</div>}
    </div>
  );
}

export type Column<T> = { head: ReactNode; cell: (row: T) => ReactNode; num?: boolean; className?: string; hideOnCard?: boolean };

/** Tableau éditorial ; sur mobile, chaque ligne devient une fiche. */
export function DataTable<T>({ columns, rows, rowKey, rowClassName, caption }: {
  columns: Column<T>[]; rows: T[]; rowKey: (row: T, i: number) => string | number; rowClassName?: (row: T) => string | undefined; caption?: string;
}) {
  const [first, ...rest] = columns;
  return (
    <>
      <div className="hidden overflow-x-auto sm:block">
        <table className="v3-table">
          {caption && <caption className="sr-only">{caption}</caption>}
          <thead><tr>{columns.map((c, i) => <th key={i} className={cn(c.num && "num", c.className)}>{c.head}</th>)}</tr></thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={rowKey(r, i)} className={rowClassName?.(r)}>
                {columns.map((c, j) => <td key={j} className={cn(c.num && "num", c.className)}>{c.cell(r)}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <ul className="divide-y divide-border border-y border-(--v3-rule) sm:hidden" aria-label={caption}>
        {rows.map((r, i) => (
          <li key={rowKey(r, i)} className={cn("py-4", rowClassName?.(r))}>
            <div className="font-heading text-lg leading-snug font-medium break-words">{first.cell(r)}</div>
            <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-[15px]">
              {rest.filter((c) => !c.hideOnCard).map((c, j) => (
                <div key={j} className="contents">
                  <dt className="v3-caps text-[13px] text-muted-foreground">{c.head}</dt>
                  <dd className={cn("min-w-0 text-right break-words", c.num && "v3-num")}>{c.cell(r)}</dd>
                </div>
              ))}
            </dl>
          </li>
        ))}
      </ul>
    </>
  );
}

/** Onglets en liens soulignés (filtres, périodes). */
export function LinkTabs<K extends string>({ value, onChange, items, label }: { value: K; onChange: (k: K) => void; items: { id: K; label: ReactNode }[]; label: string }) {
  return (
    <div role="group" aria-label={label} className="flex flex-wrap gap-x-6 gap-y-2 text-[16px]">
      {items.map((it) => (
        <button key={it.id} type="button" aria-pressed={it.id === value} onClick={() => onChange(it.id)}
          className={cn("v3-link", it.id === value ? "text-foreground" : "text-muted-foreground hover:text-foreground")}>{it.label}</button>
      ))}
    </div>
  );
}

/** Bouton texte souligné (actions secondaires). */
export function TextButton({ className, tone, ...props }: React.ComponentProps<"button"> & { tone?: Tone }) {
  return (
    <button type="button" {...props}
      className={cn("text-[15px] font-medium underline decoration-current/35 decoration-1 underline-offset-4 transition-colors hover:decoration-current disabled:opacity-50", tone ? TONE_TEXT[tone] : "text-primary", className)} />
  );
}
