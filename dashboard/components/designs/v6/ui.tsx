"use client";
// Briques visuelles de v6 : pastilles, jauges, chiffres en ligne, panneaux verre,
// liste maître au clavier (↑/↓) et détail en Sheet sur mobile.
import { useRef, useSyncExternalStore, type KeyboardEvent, type ReactNode } from "react";
import { InfoIcon } from "lucide-react";
import { cn } from "@/lib/utils";
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";

export type Tone = "good" | "warn" | "bad" | "muted" | "info";

export const TONE_TEXT: Record<Tone, string> = {
  good: "text-success",
  warn: "text-warning",
  bad: "text-destructive",
  muted: "text-muted-foreground",
  info: "text-primary",
};
const TONE_PILL: Record<Tone, string> = {
  good: "border-success/30 bg-success/10 text-success",
  warn: "border-warning/35 bg-warning/10 text-warning",
  bad: "border-destructive/35 bg-destructive/10 text-destructive",
  muted: "border-border bg-muted/60 text-muted-foreground",
  info: "border-primary/30 bg-primary/10 text-primary",
};

export function Dot({ tone, className }: { tone: Tone; className?: string }) {
  return <span aria-hidden className={cn("v6-dot", TONE_TEXT[tone], tone === "muted" && "opacity-60", className)} />;
}

export function Pill({ tone, children, className }: { tone: Tone; children: ReactNode; className?: string }) {
  return (
    <span className={cn("inline-flex h-5 items-center gap-1.5 rounded-full border px-2 text-[11px] font-semibold whitespace-nowrap", TONE_PILL[tone], className)}>
      <span aria-hidden className="v6-dot size-1.5!" />
      {children}
    </span>
  );
}

/** Jauge fine ; passe à l'orange au-delà de 70 %, au rouge au-delà de 90 %. */
export function Meter({ value, max, className, label }: { value: number; max: number; className?: string; label?: string }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  const color = pct > 90 ? "bg-destructive" : pct > 70 ? "bg-warning" : "bg-primary";
  return (
    <div role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={value} aria-label={label}
      className={cn("h-1.5 w-full overflow-hidden rounded-full bg-muted", className)}>
      <div className={cn("h-full rounded-full transition-[width] duration-500", color)} style={{ width: `${pct}%` }} />
    </div>
  );
}

/** Petite icône « i » avec infobulle (titres et explications d'origine). */
export function Hint({ children, label = "Explication" }: { children: ReactNode; label?: string }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button type="button" aria-label={label} className="inline-flex size-4 items-center justify-center rounded-full text-muted-foreground hover:text-foreground">
          <InfoIcon className="size-3.5" />
        </button>
      </TooltipTrigger>
      <TooltipContent className="max-w-xs text-pretty">{children}</TooltipContent>
    </Tooltip>
  );
}

/** Chiffre clé en ligne (en-tête de détail). */
export function Figure({ label, value, sub, tone, meter, hint, className }: {
  label: ReactNode; value: ReactNode; sub?: ReactNode; tone?: Tone; meter?: [number, number]; hint?: ReactNode; className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-col gap-0.5", className)}>
      <span className="flex items-center gap-1 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">{label}{hint && <Hint>{hint}</Hint>}</span>
      <span className={cn("font-heading text-lg leading-tight font-bold tabular-nums", tone && TONE_TEXT[tone])}>{value}</span>
      {meter && <Meter value={meter[0]} max={meter[1]} className="mt-1" />}
      {sub && <span className="text-xs text-muted-foreground tabular-nums">{sub}</span>}
    </div>
  );
}

/** Rangée de chiffres séparés par de fins filets. */
export function FigureRow({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={cn("grid grid-cols-2 gap-x-6 gap-y-4 sm:flex sm:flex-wrap sm:items-start sm:gap-0 sm:[&>*]:border-l sm:[&>*]:px-5 sm:[&>*:first-child]:border-l-0 sm:[&>*:first-child]:pl-0", className)}>
      {children}
    </div>
  );
}

export function Panel({ title, icon, actions, children, className, bodyClassName, id, description }: {
  title?: ReactNode; icon?: ReactNode; actions?: ReactNode; children: ReactNode; className?: string; bodyClassName?: string; id?: string; description?: ReactNode;
}) {
  return (
    <section id={id} className={cn("v6-glass min-w-0 rounded-xl", className)}>
      {(title || actions) && (
        <header className="flex flex-wrap items-center gap-x-3 gap-y-2 border-b border-[var(--v6-glass-border)] px-4 py-3">
          {icon && <span className="text-primary [&_svg]:size-4">{icon}</span>}
          <div className="min-w-0 flex-1">
            {title && <h2 className="font-heading text-sm font-bold">{title}</h2>}
            {description && <p className="text-xs text-muted-foreground">{description}</p>}
          </div>
          {actions && <div className="flex basis-full flex-wrap items-center gap-2 sm:basis-auto">{actions}</div>}
        </header>
      )}
      <div className={cn("p-4", bodyClassName)}>{children}</div>
    </section>
  );
}

/** Bloc de code mono compact. */
export function Code({ children, className }: { children: ReactNode; className?: string }) {
  return <code className={cn("rounded-md bg-muted px-1.5 py-0.5 font-mono text-[12px] break-all", className)}>{children}</code>;
}

const subscribe = (cb: () => void) => {
  const m = window.matchMedia("(max-width: 1023px)");
  m.addEventListener("change", cb);
  return () => m.removeEventListener("change", cb);
};
/** Vrai sous 1024 px : le détail s'ouvre alors en Sheet plein écran. */
export const useIsMobile = () => useSyncExternalStore(subscribe, () => window.matchMedia("(max-width: 1023px)").matches, () => false);

/**
 * Liste maître sélectionnable : ↑/↓, Début/Fin, Entrée. Un seul élément dans
 * l'ordre de tabulation (tabindex mobile), les autres via les flèches.
 */
export function MasterList<T>({ items, getId, selected, onSelect, onOpen, render, label, className, itemClassName }: {
  items: T[]; getId: (t: T) => string; selected: string | undefined; onSelect: (id: string) => void; onOpen?: (id: string) => void;
  render: (t: T, active: boolean) => ReactNode; label: string; className?: string; itemClassName?: string;
}) {
  const refs = useRef(new Map<string, HTMLButtonElement>());
  const ids = items.map(getId);
  const current = selected && ids.includes(selected) ? selected : ids[0];
  const move = (e: KeyboardEvent, id: string) => {
    const i = ids.indexOf(id);
    const to = e.key === "ArrowDown" || e.key === "j" ? i + 1 : e.key === "ArrowUp" || e.key === "k" ? i - 1 : e.key === "Home" ? 0 : e.key === "End" ? ids.length - 1 : null;
    if (to == null) return;
    e.preventDefault();
    const next = ids[Math.max(0, Math.min(ids.length - 1, to))];
    onSelect(next);
    refs.current.get(next)?.focus();
  };
  return (
    <div role="listbox" aria-label={label} className={cn("flex flex-col gap-1", className)}>
      {items.map((t) => {
        const id = getId(t);
        const active = id === current;
        return (
          <button key={id} type="button" role="option" aria-selected={active} tabIndex={active ? 0 : -1}
            ref={(el) => { if (el) refs.current.set(id, el); else refs.current.delete(id); }}
            onClick={() => { onSelect(id); onOpen?.(id); }}
            onKeyDown={(e) => { if (e.key === "Enter") { onOpen?.(id); return; } move(e, id); }}
            className={cn("v6-item group/item flex w-full items-center gap-3 rounded-lg border border-transparent px-3 py-2.5 text-left text-sm outline-none transition-colors hover:bg-accent/60 focus-visible:ring-2 focus-visible:ring-ring/60", itemClassName)}>
            {render(t, active)}
          </button>
        );
      })}
    </div>
  );
}

/** Détail plein écran sur mobile. */
export function DetailSheet({ open, onOpenChange, title, description, children }: {
  open: boolean; onOpenChange: (o: boolean) => void; title: ReactNode; description?: ReactNode; children: ReactNode;
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="v6-bg w-full gap-0 overflow-y-auto p-0 data-[side=right]:w-full data-[side=right]:sm:max-w-full">
        <SheetHeader className="v6-glass-strong sticky top-0 z-10 rounded-none border-x-0 border-t-0 px-4 py-3 pr-12">
          <SheetTitle className="font-heading truncate">{title}</SheetTitle>
          {description && <SheetDescription className="truncate">{description}</SheetDescription>}
        </SheetHeader>
        <div className="flex flex-col gap-4 p-4">{children}</div>
      </SheetContent>
    </Sheet>
  );
}

/** Tableau compact, défile dans son propre conteneur. */
export function TableBox({ children, className }: { children: ReactNode; className?: string }) {
  return <div className={cn("-mx-4 overflow-x-auto px-4 [&_td]:py-1.5 [&_th]:h-8 [&_th]:text-[11px] [&_th]:font-semibold [&_th]:tracking-wide [&_th]:text-muted-foreground [&_th]:uppercase", className)}>{children}</div>;
}
