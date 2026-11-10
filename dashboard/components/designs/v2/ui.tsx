"use client";
// Briques de la console v2 : enveloppe, barre supérieure, tuiles, panneaux,
// jauges segmentées, sparklines, points de statut.
import { useEffect, type ReactNode } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { Area, AreaChart, Bar, BarChart, YAxis } from "recharts";
import { InfoIcon, LogOutIcon, MenuIcon } from "lucide-react";
import { DesignScope } from "@/components/designs/scope";
import { ThemeToggle } from "@/components/theme-toggle";
import { Button } from "@/components/ui/button";
import { ChartContainer, type ChartConfig } from "@/components/ui/chart";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Kbd } from "@/components/ui/kbd";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { cn } from "@/lib/utils";
import { hrefFor, type Section, type Session } from "@/lib/views";
import { mono, sans } from "./fonts";

export type Tone = "good" | "warn" | "bad" | "muted" | "info" | undefined;

export const toneText = (t: Tone) =>
  t === "good" ? "text-success" : t === "warn" ? "text-warning" : t === "bad" ? "text-destructive" : t === "muted" ? "text-muted-foreground" : t === "info" ? "text-primary" : "";
export const toneBg = (t: Tone) =>
  t === "good" ? "bg-success" : t === "warn" ? "bg-warning" : t === "bad" ? "bg-destructive" : t === "info" ? "bg-primary" : "bg-muted-foreground/60";

/** Enveloppe de chaque écran : polices, jetons, taille de texte de la console. */
export function Scope({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <DesignScope id="v2" sans={sans} mono={mono}>
      <div className={cn("min-h-svh bg-background font-sans text-[13px] leading-snug text-foreground antialiased", className)}>{children}</div>
    </DesignScope>
  );
}

const SECTIONS: { id: Section; label: string; short: string; key: string; admin?: boolean }[] = [
  { id: "dashboard", label: "Clés et consommation", short: "Clés", key: "1" },
  { id: "admin", label: "Comptes", short: "Comptes", key: "2", admin: true },
  { id: "functions", label: "Fonctions", short: "Fonctions", key: "3", admin: true },
];

/** Barre supérieure fine (44 px) : onglets de rubriques, état en direct, e-mail, thème, déconnexion. */
export function TopBar({ session, section, live }: { session: Session; section: Section; live?: { tone: Tone; text: string } }) {
  const router = useRouter();
  const isAdmin = session.me.role === "admin";
  const tabs = SECTIONS.filter((s) => !s.admin || isAdmin);
  useEffect(() => {
    const allowed = SECTIONS.filter((s) => !s.admin || isAdmin);
    // Raccourcis 1 / 2 / 3 (hors champs de saisie).
    const onKey = (e: KeyboardEvent) => {
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const el = e.target as HTMLElement | null;
      if (el && (el.isContentEditable || ["INPUT", "TEXTAREA", "SELECT"].includes(el.tagName))) return;
      const t = allowed.find((s) => s.key === e.key);
      if (t) router.push(hrefFor(session, t.id));
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [isAdmin, router, session]);
  const status = live ?? { tone: "good" as Tone, text: "en ligne" };
  return (
    <header className="sticky top-0 z-40 border-b bg-card/95 backdrop-blur supports-[backdrop-filter]:bg-card/80">
      <div className="flex h-11 items-center gap-2 px-3">
        <Link href={hrefFor(session, "dashboard")} className="flex items-center gap-1.5 pr-2 font-mono text-[13px] font-bold tracking-tight">
          <span className="text-primary">▌</span>zyrk<span className="font-normal text-muted-foreground">/console</span>
        </Link>
        <nav aria-label="Rubriques" className="hidden h-full items-stretch md:flex">
          {tabs.map((t) => {
            const on = t.id === section;
            return (
              <Link key={t.id} href={hrefFor(session, t.id)} aria-current={on ? "page" : undefined}
                className={cn("relative flex items-center gap-2 px-3 text-[12.5px] transition-colors hover:text-foreground",
                  on ? "text-foreground after:absolute after:inset-x-2 after:bottom-0 after:h-0.5 after:bg-primary" : "text-muted-foreground")}>
                {t.label}
                <Kbd className="h-4 min-w-4 rounded-[3px] border bg-transparent px-1 font-mono text-[10px]">{t.key}</Kbd>
              </Link>
            );
          })}
        </nav>
        <div className="ml-auto flex min-w-0 items-center gap-2">
          <span className="flex shrink-0 items-center gap-1.5 rounded-[3px] border px-1.5 py-0.5 font-mono text-[11px]" role="status">
            <Dot tone={status.tone} live={status.tone === "good"} />
            <span className={cn("hidden sm:inline", toneText(status.tone))}>{status.text}</span>
          </span>
          <span className="hidden max-w-[22ch] truncate font-mono text-[11.5px] text-muted-foreground lg:inline" title={session.me.email}>{session.me.email}</span>
          <ThemeToggle className="size-7" />
          <Button variant="ghost" size="sm" className="hidden h-7 gap-1.5 px-2 text-[12px] md:inline-flex" onClick={session.signOut}>
            <LogOutIcon /> Déconnexion
          </Button>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="outline" size="icon" className="size-7 md:hidden" aria-label="Menu"><MenuIcon /></Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-60 font-sans text-[13px]">
              <DropdownMenuLabel className="truncate font-mono text-[11.5px] font-normal text-muted-foreground">{session.me.email}</DropdownMenuLabel>
              <DropdownMenuSeparator />
              {tabs.map((t) => (
                <DropdownMenuItem key={t.id} asChild className={cn(t.id === section && "bg-accent text-accent-foreground")}>
                  <Link href={hrefFor(session, t.id)} aria-current={t.id === section ? "page" : undefined}>
                    <span className={cn("size-1.5 rounded-full", t.id === section ? "bg-primary" : "bg-transparent")} />{t.label}
                  </Link>
                </DropdownMenuItem>
              ))}
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={session.signOut}><LogOutIcon /> Déconnexion</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </div>
    </header>
  );
}

/** Point de statut coloré (avec pulsation pour « en direct »). */
export function Dot({ tone, live, className }: { tone: Tone; live?: boolean; className?: string }) {
  return <span aria-hidden className={cn("inline-block size-1.5 shrink-0 rounded-full", toneBg(tone), live && "v2-live", className)} />;
}

/** Infobulle « i » pour garder les explications d'origine sans encombrer. */
export function Info({ children, label = "Explication" }: { children: ReactNode; label?: string }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button type="button" aria-label={label} className="inline-flex text-muted-foreground/70 hover:text-foreground"><InfoIcon className="size-3" /></button>
      </TooltipTrigger>
      <TooltipContent className="max-w-72 text-[12px] leading-snug">{children}</TooltipContent>
    </Tooltip>
  );
}

/** Panneau : bordure 1 px, rayon faible, en-tête en petites capitales. */
export function Panel({ title, info, right, children, className, bodyClassName, id }: {
  title: ReactNode; info?: ReactNode; right?: ReactNode; children: ReactNode; className?: string; bodyClassName?: string; id?: string;
}) {
  return (
    <section id={id} aria-label={typeof title === "string" ? title : undefined} className={cn("flex min-w-0 flex-col rounded-[4px] border bg-card", className)}>
      <header className="flex min-h-8 flex-wrap items-center gap-x-2 gap-y-1 border-b px-2.5 py-1">
        <h2 className="v2-label flex items-center gap-1.5 text-foreground/80">{title}{info && <Info>{info}</Info>}</h2>
        {right && <div className="ml-auto flex flex-wrap items-center gap-2 text-[11.5px] text-muted-foreground">{right}</div>}
      </header>
      <div className={cn("min-w-0 flex-1", bodyClassName)}>{children}</div>
    </section>
  );
}

/** Jauge en barre fine segmentée ; couleur selon le remplissage. */
export function SegMeter({ value, max, segments = 24, className, label }: { value: number; max: number; segments?: number; className?: string; label?: string }) {
  const share = max > 0 ? Math.min(1, Math.max(0, value / max)) : 0;
  const lit = Math.round(share * segments);
  const tone: Tone = share > 0.9 ? "bad" : share > 0.7 ? "warn" : "info";
  return (
    <div role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={value} aria-label={label ?? "Remplissage"}
      className={cn("flex h-1.5 w-full gap-px", className)}>
      {Array.from({ length: segments }, (_, i) => (
        <span key={i} className={cn("flex-1 rounded-[1px]", i < lit ? toneBg(tone) : "bg-muted-foreground/15")} />
      ))}
    </div>
  );
}

export const pct = (value: number, max: number) => (max > 0 ? `${Math.round(Math.min(1, value / max) * 100)} %` : "—");

/** Mini-courbe sans axes. Les valeurs `null` laissent un trou. */
export function Spark({ data, color = "var(--chart-1)", kind = "area", className, max }: {
  data: (number | null)[]; color?: string; kind?: "area" | "bar"; className?: string; max?: number;
}) {
  const rows = data.map((v, i) => ({ i, v }));
  const config: ChartConfig = { v: { label: "valeur", color } };
  return (
    <ChartContainer config={config} className={cn("aspect-auto h-7 w-full", className)} aria-hidden initialDimension={{ width: 160, height: 28 }}>
      {kind === "bar" ? (
        <BarChart data={rows} margin={{ top: 1, right: 0, bottom: 0, left: 0 }} barCategoryGap={1}>
          <YAxis hide domain={[0, max ?? "dataMax"]} />
          <Bar dataKey="v" fill="var(--color-v)" isAnimationActive={false} radius={[1, 1, 0, 0]} />
        </BarChart>
      ) : (
        <AreaChart data={rows} margin={{ top: 2, right: 0, bottom: 0, left: 0 }}>
          <YAxis hide domain={[0, max ?? "dataMax"]} />
          <Area dataKey="v" type="monotone" stroke="var(--color-v)" strokeWidth={1.25} fill="var(--color-v)" fillOpacity={0.14} isAnimationActive={false} connectNulls={false} dot={false} />
        </AreaChart>
      )}
    </ChartContainer>
  );
}

/** Tuile de supervision : libellé, valeur mono, sous-texte, jauge ou sparkline. */
export function Tile({ label, value, unit, sub, tone, meter, spark, info, className }: {
  label: ReactNode; value: ReactNode; unit?: ReactNode; sub?: ReactNode; tone?: Tone; meter?: [number, number]; spark?: ReactNode; info?: ReactNode; className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-col gap-1 rounded-[4px] border bg-card px-2.5 py-2", className)}>
      <div className="flex items-center gap-1.5">
        {tone && tone !== "muted" && <Dot tone={tone} />}
        <span className="v2-label line-clamp-2" title={typeof label === "string" ? label : undefined}>{label}</span>
        {info && <span className="ml-auto"><Info>{info}</Info></span>}
      </div>
      <div className={cn("flex items-baseline gap-1 truncate font-mono text-[17px] font-medium leading-tight tabular-nums", toneText(tone))}>
        {value}{unit && <span className="text-[11px] font-normal text-muted-foreground">{unit}</span>}
        {meter && <span className="ml-auto hidden pl-1 text-[10.5px] sm:inline font-normal text-muted-foreground">{pct(meter[0], meter[1])}</span>}
      </div>
      {meter && <SegMeter value={meter[0]} max={meter[1]} label={typeof label === "string" ? label : undefined} />}
      {spark}
      {sub && <div className="line-clamp-2 text-[11.5px] text-muted-foreground" title={typeof sub === "string" ? sub : undefined}>{sub}</div>}
    </div>
  );
}

/** Conteneur de tableau à défilement interne (en-têtes collants). */
export function TableBox({ children, className }: { children: ReactNode; className?: string }) {
  return <div className={cn("max-w-full overflow-auto", className)}>{children}</div>;
}

/** Petit badge d'état mono. */
export function StateTag({ tone, children }: { tone: Tone; children: ReactNode }) {
  return (
    <span className={cn("inline-flex items-center gap-1.5 whitespace-nowrap rounded-[3px] border px-1.5 py-px font-mono text-[11px]", toneText(tone))}>
      <Dot tone={tone} />{children}
    </span>
  );
}

/** Page « console » : barre supérieure + contenu. */
export function Page({ session, section, live, children, title, meta }: {
  session: Session; section: Section; live?: { tone: Tone; text: string }; children: ReactNode; title: ReactNode; meta?: ReactNode;
}) {
  return (
    <Scope>
      <TopBar session={session} section={section} live={live} />
      <main className="mx-auto w-full max-w-[1600px] px-3 pb-16 pt-3 sm:px-4">
        <div className="mb-3 flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h1 className="font-mono text-[15px] font-semibold tracking-tight">{title}</h1>
          {meta && <div className="text-[12px] text-muted-foreground">{meta}</div>}
        </div>
        {children}
      </main>
    </Scope>
  );
}
