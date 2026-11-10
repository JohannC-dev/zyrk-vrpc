"use client";
// Briques communes de v4 : tuiles bento, jauges circulaires, pastilles, fenêtre
// adaptative (Drawer sur téléphone, Dialog sur bureau).
import { useSyncExternalStore, type ComponentType, type ReactNode } from "react";
import { PolarAngleAxis, RadialBar, RadialBarChart } from "recharts";
import { ChartContainer } from "@/components/ui/chart";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Drawer, DrawerContent, DrawerDescription, DrawerFooter, DrawerHeader, DrawerTitle } from "@/components/ui/drawer";
import { cn } from "@/lib/utils";

export type Hue = "violet" | "lime" | "peach" | "sky" | "rose" | "stone";
export type Tone = "good" | "warn" | "bad" | "muted";
export const TONE_HUE: Record<Tone, Hue> = { good: "lime", warn: "peach", bad: "rose", muted: "stone" };

/** Carte de la grille bento. `fill` : aplat pastel ; sinon carte blanche. */
export function Tile({ hue, fill, className, children, ...props }: { hue?: Hue; fill?: boolean; className?: string; children: ReactNode } & React.ComponentProps<"section">) {
  return (
    <section
      className={cn(
        "relative min-w-0 rounded-[1.5rem] p-5 sm:p-6",
        hue && `v4-${hue}`,
        fill && hue ? "v4-fill" : "bg-card text-card-foreground ring-1 ring-border",
        className,
      )}
      {...props}
    >
      {children}
    </section>
  );
}

/** Pastille ronde d'icône. */
export function Chip({ icon: Icon, hue, soft, className }: { icon: ComponentType<{ className?: string }>; hue?: Hue; soft?: boolean; className?: string }) {
  return (
    <span className={cn("inline-flex size-10 shrink-0 items-center justify-center rounded-full", hue && `v4-${hue}`, soft ? "v4-chip-soft" : "v4-chip", className)} aria-hidden>
      <Icon className="size-5" />
    </span>
  );
}

/** Petit titre de tuile avec pastille. */
export function TileHead({ icon, hue, title, soft, action, className }: { icon: ComponentType<{ className?: string }>; hue?: Hue; title: ReactNode; soft?: boolean; action?: ReactNode; className?: string }) {
  return (
    <div className={cn("flex items-center gap-3", className)}>
      <Chip icon={icon} hue={hue} soft={soft} className="size-9" />
      <h3 className="min-w-0 flex-1 font-heading text-base leading-tight font-bold">{title}</h3>
      {action}
    </div>
  );
}

/** Titre de section de page. */
export function SectionTitle({ children, sub, action }: { children: ReactNode; sub?: ReactNode; action?: ReactNode }) {
  return (
    <div className="mt-10 mb-4 flex flex-wrap items-end gap-x-4 gap-y-1 first:mt-0">
      <div className="min-w-0 flex-1">
        <h2 className="font-heading text-2xl font-extrabold tracking-tight">{children}</h2>
        {sub && <p className="mt-0.5 text-sm text-muted-foreground">{sub}</p>}
      </div>
      {action}
    </div>
  );
}

/** Part utilisée en %, bornée. */
export const pctOf = (value: number, max: number) => (max > 0 ? Math.min(100, Math.max(0, (value / max) * 100)) : 0);
/** Couleur d'une jauge : franche, orange au-delà de 70 %, rouge au-delà de 90 %. */
export const gaugeColor = (pct: number) => (pct > 90 ? "var(--destructive)" : pct > 70 ? "var(--warning)" : "var(--tile-strong, var(--primary))");

/** Jauge circulaire (RadialBarChart), valeur au centre. */
export function Gauge({ value, max, size = 120, thickness = 12, label, sub, className }: {
  value: number; max: number; size?: number; thickness?: number; label?: ReactNode; sub?: ReactNode; className?: string;
}) {
  const pct = pctOf(value, max);
  const outer = size / 2;
  return (
    <div className={cn("relative shrink-0", className)} style={{ width: size, height: size }} role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={value}>
      <ChartContainer config={{ v: { label: "part" } }} className="aspect-square size-full [&_.recharts-radial-bar-background-sector]:fill-current [&_.recharts-radial-bar-background-sector]:opacity-15" initialDimension={{ width: size, height: size }}>
        <RadialBarChart data={[{ v: pct }]} startAngle={90} endAngle={-270} innerRadius={outer - thickness} outerRadius={outer} barSize={thickness}>
          <PolarAngleAxis type="number" domain={[0, 100]} tick={false} axisLine={false} />
          <RadialBar dataKey="v" background cornerRadius={thickness} fill={gaugeColor(pct)} isAnimationActive={false} />
        </RadialBarChart>
      </ChartContainer>
      <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center text-center leading-none">
        <span className="font-heading text-xl font-extrabold tabular-nums" style={size < 90 ? { fontSize: size / 5 } : undefined}>{label ?? `${Math.round(pct)} %`}</span>
        {sub && <span className="v4-soft mt-1 text-[0.7rem] font-medium">{sub}</span>}
      </div>
    </div>
  );
}

/** Barre de remplissage arrondie (pour les listes). */
export function Bar({ value, max, className }: { value: number; max: number; className?: string }) {
  const pct = pctOf(value, max);
  return (
    <div className={cn("h-2 w-full overflow-hidden rounded-full bg-current/10", className)} role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={value}>
      <div className="h-full rounded-full" style={{ width: `${pct}%`, background: gaugeColor(pct) }} />
    </div>
  );
}

/** Pastille d'état (point coloré + libellé). */
export function Pill({ hue, children, className }: { hue: Hue; children: ReactNode; className?: string }) {
  return (
    <span className={cn(`v4-${hue}`, "v4-fill inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-semibold whitespace-nowrap", className)}>
      <span className="v4-dot size-1.5 rounded-full" aria-hidden />
      {children}
    </span>
  );
}

const subscribeMql = (cb: () => void) => {
  const m = window.matchMedia("(min-width: 768px)");
  m.addEventListener("change", cb);
  return () => m.removeEventListener("change", cb);
};
/** Vrai sur un écran large (≥ 768 px). Faux côté serveur. */
export const useDesktop = () => useSyncExternalStore(subscribeMql, () => window.matchMedia("(min-width: 768px)").matches, () => false);

/** Fenêtre : feuille du bas sur téléphone, dialogue centré sur bureau. */
export function Sheet({ open, onOpenChange, title, description, children, footer, locked }: {
  open: boolean; onOpenChange: (o: boolean) => void; title: ReactNode; description?: ReactNode; children: ReactNode; footer?: ReactNode;
  /** Empêche la fermeture par clic extérieur / glissement (clé affichée une seule fois). */
  locked?: boolean;
}) {
  const desktop = useDesktop();
  if (desktop) {
    return (
      <Dialog open={open} onOpenChange={(o) => { if (!locked || o) onOpenChange(o); }}>
        <DialogContent showCloseButton={!locked} className="rounded-[1.75rem] p-6 sm:max-w-md">
          <DialogHeader>
            <DialogTitle className="font-heading text-xl font-extrabold">{title}</DialogTitle>
            {description && <DialogDescription>{description}</DialogDescription>}
          </DialogHeader>
          {children}
          {footer && <DialogFooter className="gap-2">{footer}</DialogFooter>}
        </DialogContent>
      </Dialog>
    );
  }
  return (
    <Drawer open={open} onOpenChange={(o) => { if (!locked || o) onOpenChange(o); }} dismissible={!locked}>
      <DrawerContent className="rounded-t-[1.75rem]">
        <DrawerHeader className="text-left">
          <DrawerTitle className="font-heading text-xl font-extrabold">{title}</DrawerTitle>
          {description && <DrawerDescription>{description}</DrawerDescription>}
        </DrawerHeader>
        <div className="px-4">{children}</div>
        {footer && <DrawerFooter className="v4-safe-bottom">{footer}</DrawerFooter>}
      </DrawerContent>
    </Drawer>
  );
}

const AVATAR_HUES: Hue[] = ["violet", "lime", "peach", "sky", "rose"];
/** Teinte stable dérivée d'un texte (e-mail). */
export function hueOf(text: string): Hue {
  let h = 0;
  for (let i = 0; i < text.length; i++) h = (h * 31 + text.charCodeAt(i)) >>> 0;
  return AVATAR_HUES[h % AVATAR_HUES.length];
}

/** Pastille ronde avec l'initiale. */
export function Initial({ text, className }: { text: string; className?: string }) {
  return (
    <span className={cn(`v4-${hueOf(text)}`, "v4-chip inline-flex size-10 shrink-0 items-center justify-center rounded-full font-heading text-base font-extrabold uppercase")} aria-hidden>
      <span className={className}>{text.trim().charAt(0) || "?"}</span>
    </span>
  );
}
