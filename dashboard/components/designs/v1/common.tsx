"use client";
// Briques partagées de la v1 : logo, cartes de chiffres, jauges, badges d'état.
import type { ReactNode } from "react";
import { InfoIcon } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent } from "@/components/ui/card";
import { Progress } from "@/components/ui/progress";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import { cn } from "@/lib/utils";

export type Tone = "good" | "warn" | "bad" | "muted" | "info";

const TONE_BADGE: Record<Tone, string> = {
  good: "bg-success/12 text-success border-success/20",
  warn: "bg-warning/14 text-warning border-warning/25",
  bad: "bg-destructive/10 text-destructive border-destructive/20",
  muted: "bg-muted text-muted-foreground border-border",
  info: "bg-primary/10 text-primary border-primary/20",
};
const TONE_DOT: Record<Tone, string> = {
  good: "bg-success", warn: "bg-warning", bad: "bg-destructive", muted: "bg-muted-foreground/60", info: "bg-primary",
};
export const TONE_TEXT: Record<Tone, string> = {
  good: "text-success", warn: "text-warning", bad: "text-destructive", muted: "text-muted-foreground", info: "text-primary",
};

export function Logo({ className }: { className?: string }) {
  return (
    <span className={cn("flex size-8 shrink-0 items-center justify-center rounded-lg bg-primary text-primary-foreground shadow-sm", className)} aria-hidden>
      <svg viewBox="0 0 24 24" className="size-4" fill="none" stroke="currentColor" strokeWidth={2.4} strokeLinecap="round" strokeLinejoin="round">
        <path d="M6 6h12L6 18h12" />
      </svg>
    </span>
  );
}

export function ToneBadge({ tone, children, dot = true, className }: { tone: Tone; children: ReactNode; dot?: boolean; className?: string }) {
  return (
    <Badge variant="outline" className={cn("gap-1.5 font-medium", TONE_BADGE[tone], className)}>
      {dot && <span className={cn("size-1.5 rounded-full", TONE_DOT[tone])} />}
      {children}
    </Badge>
  );
}

export function StatusBadge({ status }: { status: AccountStatus }) {
  const s = ACCOUNT_STATUS[status];
  return <ToneBadge tone={s.tone}>{s.label}</ToneBadge>;
}

/** Jauge colorée selon le remplissage (ambre au-delà de 70 %, rouge au-delà de 90 %). */
export function Meter({ value, max, className }: { value: number; max: number; className?: string }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  const color = pct > 90 ? "[&>[data-slot=progress-indicator]]:bg-destructive" : pct > 70 ? "[&>[data-slot=progress-indicator]]:bg-warning" : "";
  return <Progress value={pct} aria-label={`${pct.toFixed(0)} %`} className={cn("h-1.5", color, className)} />;
}

/** Info-bulle « i » à côté d'un libellé. */
export function Hint({ children }: { children: ReactNode }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <button type="button" aria-label="Plus d'informations" className="inline-flex text-muted-foreground/70 hover:text-foreground">
          <InfoIcon className="size-3.5" />
        </button>
      </TooltipTrigger>
      <TooltipContent className="max-w-64">{children}</TooltipContent>
    </Tooltip>
  );
}

/** Carte de chiffre clé : petit libellé, gros nombre, sous-texte, jauge éventuelle. */
export function Kpi({ label, value, unit, sub, tone, meter, icon, hint, badge, className }: {
  label: string; value: ReactNode; unit?: ReactNode; sub?: ReactNode; tone?: Tone; meter?: [number, number];
  icon?: ReactNode; hint?: ReactNode; badge?: ReactNode; className?: string;
}) {
  return (
    <Card size="sm" className={cn("gap-0", className)}>
      <CardContent className="flex h-full flex-col gap-2 px-3 py-1 sm:px-4">
        <div className="flex items-center gap-1.5 text-[0.8rem] text-muted-foreground">
          {icon && <span className="[&_svg]:size-3.5">{icon}</span>}
          <span className="truncate">{label}</span>
          {hint && <Hint>{hint}</Hint>}
          {badge && <span className="ml-auto">{badge}</span>}
        </div>
        <div className={cn("flex flex-wrap items-baseline gap-x-1.5 font-heading text-xl sm:text-2xl font-semibold tracking-tight tabular-nums", tone && TONE_TEXT[tone])}>
          <span className="min-w-0 truncate">{value}</span>
          {unit && <span className="text-sm font-normal text-muted-foreground">{unit}</span>}
        </div>
        {meter && <Meter value={meter[0]} max={meter[1]} />}
        {sub && <div className="mt-auto text-xs leading-relaxed text-muted-foreground">{sub}</div>}
      </CardContent>
    </Card>
  );
}

/** Titre de section entre les cartes. */
export function SectionTitle({ title, description, action }: { title: string; description?: ReactNode; action?: ReactNode }) {
  return (
    <div className="flex flex-wrap items-end justify-between gap-x-4 gap-y-2">
      <div className="min-w-0">
        <h2 className="font-heading text-base font-semibold tracking-tight">{title}</h2>
        {description && <p className="text-sm text-muted-foreground">{description}</p>}
      </div>
      {action}
    </div>
  );
}

export const initials = (email: string) => {
  const local = email.split("@")[0] ?? "";
  const parts = local.split(/[._+-]+/).filter(Boolean);
  return ((parts[0]?.[0] ?? "?") + (parts[1]?.[0] ?? parts[0]?.[1] ?? "")).toUpperCase();
};

export const pct = (n: number, max: number) => (max > 0 ? `${((n / max) * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %` : "—");
