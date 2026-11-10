"use client";
// Graphiques v6 : courbes lissées avec dégradé, infobulles riches.
import type { ReactNode } from "react";
import { Area, AreaChart, CartesianGrid, ReferenceArea, XAxis, YAxis } from "recharts";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { cn } from "@/lib/utils";
import { fmt } from "@/lib/format";

export type Series = { key: string; label: string; color: string; stack?: string };
export type TipRow = { label: string; value: ReactNode; color?: string; tone?: string };

/** Contenu d'infobulle : titre + lignes libres. */
export function TipBox({ title, rows, foot }: { title: ReactNode; rows: TipRow[]; foot?: ReactNode }) {
  return (
    <div className="v6-glass-strong min-w-44 rounded-lg px-3 py-2 text-xs">
      <div className="mb-1.5 font-semibold">{title}</div>
      <div className="flex flex-col gap-1">
        {rows.map((r) => (
          <div key={r.label} className="flex items-center gap-2">
            {r.color && <span className="size-2 rounded-full" style={{ background: r.color, boxShadow: `0 0 6px ${r.color}` }} />}
            <span className="flex-1 text-muted-foreground">{r.label}</span>
            <span className={cn("font-mono font-medium tabular-nums", r.tone)}>{r.value}</span>
          </div>
        ))}
      </div>
      {foot && <div className="mt-1.5 border-t pt-1.5 text-muted-foreground">{foot}</div>}
    </div>
  );
}

const compact = (n: number) => (n >= 1000 ? `${(n / 1000).toLocaleString("fr-FR", { maximumFractionDigits: n >= 10_000 ? 0 : 1 })} k` : fmt(n));

/** Courbes lissées empilables, dégradé sous chaque courbe. */
export function SmoothChart<T extends Record<string, unknown>>({ id, data, x, series, tip, height = 220, tickFormatter, bands, ticks, className, ariaLabel }: {
  id: string; data: T[]; x: keyof T & string; series: Series[]; tip: (row: T) => ReactNode; height?: number;
  tickFormatter?: (v: unknown) => string; bands?: { from: unknown; to: unknown }[]; ticks?: unknown[]; className?: string; ariaLabel: string;
}) {
  const config: ChartConfig = Object.fromEntries(series.map((s) => [s.key, { label: s.label, color: s.color }]));
  return (
    <div role="img" aria-label={ariaLabel} className={className}>
      <ChartContainer config={config} className="aspect-auto w-full" style={{ height }}>
        <AreaChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
          <defs>
            {series.map((s) => (
              <linearGradient key={s.key} id={`v6-${id}-${s.key}`} x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={s.color} stopOpacity={0.45} />
                <stop offset="95%" stopColor={s.color} stopOpacity={0.02} />
              </linearGradient>
            ))}
          </defs>
          <CartesianGrid vertical={false} strokeDasharray="3 4" stroke="var(--border)" />
          {bands?.map((b, i) => (
            <ReferenceArea key={i} x1={b.from as number} x2={b.to as number} fill="var(--muted-foreground)" fillOpacity={0.12} strokeOpacity={0} ifOverflow="hidden" />
          ))}
          <XAxis dataKey={x as string} tickLine={false} axisLine={false} tickMargin={8} minTickGap={24} tickFormatter={tickFormatter} ticks={ticks as (string | number)[] | undefined} />
          <YAxis tickLine={false} axisLine={false} width={44} tickFormatter={(v: number) => compact(v)} />
          <ChartTooltip cursor={{ stroke: "var(--primary)", strokeOpacity: 0.4, strokeDasharray: "3 3" }}
            content={({ active, payload }) => (active && payload?.length ? tip(payload[0].payload as T) : null)} />
          {series.map((s) => (
            <Area key={s.key} dataKey={s.key} name={s.label} type="monotone" stackId={s.stack} stroke={s.color} strokeWidth={2}
              fill={`url(#v6-${id}-${s.key})`} connectNulls={false} isAnimationActive={false}
              activeDot={{ r: 4, strokeWidth: 2, stroke: "var(--background)" }} dot={false} />
          ))}
        </AreaChart>
      </ChartContainer>
    </div>
  );
}

export function Legend({ items }: { items: { label: string; color: string }[] }) {
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
      {items.map((i) => (
        <span key={i.label} className="flex items-center gap-1.5">
          <span className="h-0.5 w-3 rounded-full" style={{ background: i.color, boxShadow: `0 0 6px ${i.color}` }} />{i.label}
        </span>
      ))}
    </div>
  );
}

export const dayLabel = (day: string, long = false) =>
  new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", long ? { weekday: "long", day: "numeric", month: "long", timeZone: "UTC" } : { day: "numeric", month: "short", timeZone: "UTC" });
