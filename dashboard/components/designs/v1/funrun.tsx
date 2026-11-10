"use client";
// Admin « Fonctions » : état de funrun (santé, capacité, 24 h, comptes, problèmes, stockage).
import { useState, type ReactNode } from "react";
import { Bar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import {
  ActivityIcon, AlertTriangleIcon, BoxIcon, CheckCircle2Icon, CpuIcon, DatabaseIcon, GitCommitHorizontalIcon, HardDriveIcon,
  HeartPulseIcon, LayersIcon, ListOrderedIcon, MemoryStickIcon, RefreshCwIcon, ServerCrashIcon, ShieldCheckIcon, SkullIcon, TimerIcon,
  WebhookIcon, WifiOffIcon, HistoryIcon, DownloadIcon, CloudOffIcon,
} from "lucide-react";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardAction, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "@/components/ui/card";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { fmt } from "@/lib/format";
import {
  BUCKET_MS, OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps,
  refreshBanner, trendSlots, type Bucket, type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Kpi, Meter, SectionTitle, ToneBadge, type Tone } from "./common";
import { AppShell } from "./shell";

type Name = (account?: string) => string;
type Period = "today" | "month";

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const banner = refreshBanner(refresh, now);
  const stale = banner.tone === "bad";
  return (
    <AppShell session={session} section="functions" title="Fonctions hébergées (funrun)"
      description="État de l'orchestrateur funrun, lu à la demande via la gateway ; rien n'est stocké dans Convex."
      actions={<Button variant="outline" onClick={onRefresh}><RefreshCwIcon data-icon="inline-start" /> Actualiser</Button>}>
      <StatusBanner tone={banner.tone} text={banner.text} onRefresh={onRefresh} />
      {s && stale && refresh.lastOk != null && (
        <Alert className="border-warning/30 bg-warning/8">
          <AlertTriangleIcon className="text-warning!" />
          <AlertTitle>Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l'état actuel.</AlertTitle>
          <AlertDescription>Ils resteront figés jusqu'à la prochaine réponse de funrun.</AlertDescription>
        </Alert>
      )}
      {!s ? (banner.tone === "muted" ? <FunrunSkeleton /> : (
        <Card className="py-0">
          <Empty className="py-16">
            <EmptyHeader>
              <EmptyMedia variant="icon" className="bg-destructive/10 text-destructive"><WifiOffIcon /></EmptyMedia>
              <EmptyTitle>Aucune donnée reçue de funrun</EmptyTitle>
              <EmptyDescription>{banner.text}</EmptyDescription>
            </EmptyHeader>
            <Button variant="outline" onClick={onRefresh}><RefreshCwIcon /> Réessayer</Button>
          </Empty>
        </Card>
      )) : (
        <div className={cn("transition-opacity", stale && "pointer-events-auto opacity-55 saturate-50")} aria-live="off">
          <Body s={s} now={now} name={name} />
        </div>
      )}
    </AppShell>
  );
}

function StatusBanner({ tone, text, onRefresh }: { tone: "good" | "bad" | "muted"; text: string; onRefresh: () => void }) {
  return (
    <Card size="sm" role="status" className={cn("flex-row flex-wrap items-center gap-x-4 gap-y-2 px-4", tone === "bad" && "bg-destructive/5 ring-destructive/30")}>
      <span className="relative flex size-2.5 shrink-0">
        {tone === "good" && <span className="absolute inline-flex size-full animate-ping rounded-full bg-success opacity-50 motion-reduce:hidden" />}
        {tone === "muted" ? <Spinner className="size-3.5 text-muted-foreground" /> :
          <span className={cn("relative inline-flex size-2.5 rounded-full", tone === "good" ? "bg-success" : "bg-destructive")} />}
      </span>
      <div className="min-w-0 flex-1">
        <p className={cn("text-sm font-medium", tone === "bad" && "text-destructive")}>{text}</p>
        <p className="text-xs text-muted-foreground">
          Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les logs.
        </p>
      </div>
      <Button variant={tone === "bad" ? "default" : "ghost"} size="sm" onClick={onRefresh} aria-label="Actualiser maintenant"><RefreshCwIcon /> Actualiser</Button>
    </Card>
  );
}

function FunrunSkeleton() {
  return (
    <div className="flex flex-col gap-6" role="status" aria-label="Chargement de l'état de funrun">
      <Skeleton className="h-8 w-80 max-w-full" />
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">{Array.from({ length: 8 }, (_, i) => <Skeleton key={i} className="h-28 rounded-xl" />)}</div>
      <Skeleton className="h-72 rounded-xl" />
    </div>
  );
}

function Body({ s, now, name }: { s: Snapshot; now: number; name: Name }) {
  const [period, setPeriod] = useState<Period>("today");
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  const hasFeatures = !!(st || w || r || e);
  const serviceProblems = (s.serviceFailures ?? []).length + s.incidents.length;
  const problems = serviceProblems + s.failures.length;
  return (
    <Tabs defaultValue="overview" className="gap-6">
      <div className="-mx-4 overflow-x-auto px-4 md:mx-0 md:px-0">
        <TabsList variant="line" className="w-max gap-4 border-b-0">
          <TabsTrigger value="overview" className="px-1">Vue d'ensemble</TabsTrigger>
          <TabsTrigger value="accounts" className="gap-1.5 px-1">Comptes <Badge variant="secondary" className="h-4.5 px-1.5 tabular-nums">{fmt(s.accountCount)}</Badge></TabsTrigger>
          <TabsTrigger value="problems" className="gap-1.5 px-1">Problèmes
            <Badge variant="secondary" className={cn("h-4.5 px-1.5 tabular-nums", serviceProblems > 0 && "bg-destructive/12 text-destructive")}>{fmt(problems)}</Badge>
          </TabsTrigger>
          {hasFeatures && <TabsTrigger value="storage" className="px-1">Stockage et intégrations</TabsTrigger>}
          <TabsTrigger value="limits" className="px-1">Limites</TabsTrigger>
        </TabsList>
      </div>
      <TabsContent value="overview" className="flex flex-col gap-8">
        <Health s={s} />
        <Capacity s={s} />
        <Trend s={s} now={now} />
        <Restarts s={s} />
        <Days s={s} />
      </TabsContent>
      <TabsContent value="accounts" className="flex flex-col gap-6">
        <Accounts s={s} name={name} period={period} setPeriod={setPeriod} />
        <Sandboxes s={s} name={name} />
      </TabsContent>
      <TabsContent value="problems" className="flex flex-col gap-6">
        <Problems title="Échecs dus au service" description="Mémoire, sandbox, panne interne : à traiter côté service." icon={<ServerCrashIcon />}
          entries={s.serviceFailures ?? []} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." serious />
        <Problems title="Échecs récents des programmes" description="Erreurs et limites atteintes par le code des utilisateurs." icon={<AlertTriangleIcon />}
          entries={s.failures} name={name} empty="Aucun échec récent." />
        <Problems title="Incidents du service" description="Événements de l'orchestrateur et du conteneur." icon={<SkullIcon />}
          entries={s.incidents} name={name} empty="Aucun incident récent." serious counts={s.incidentCounts} />
      </TabsContent>
      {hasFeatures && (
        <TabsContent value="storage" className="flex flex-col gap-6">
          <Features s={s} name={name} />
        </TabsContent>
      )}
      <TabsContent value="limits"><ConfigLimits s={s} /></TabsContent>
    </Tabs>
  );
}

// ---------- Vue d'ensemble ----------

function Health({ s }: { s: Snapshot }) {
  const h = s.health, live = h.liveIndex;
  const probeTone: Tone = h.probe == null ? "warn" : h.probe.ok ? "good" : "bad";
  const liveTone: Tone = !live.enabled ? "warn" : live.running ? "good" : "bad";
  return (
    <section className="flex flex-col gap-3">
      <SectionTitle title="Santé" />
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        <Kpi icon={<GitCommitHorizontalIcon />} label="Version" value={<code className="font-mono text-xl">{s.version.slice(0, 12)}</code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <Kpi icon={<TimerIcon />} label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
          badge={h.stopping ? <ToneBadge tone="warn">arrêt en cours</ToneBadge> : undefined}
          sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
        <Kpi icon={<ShieldCheckIcon />} label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"} tone={probeTone}
          sub={h.probe ? <>{h.probe.message}<span className="block text-muted-foreground/80">{fmtTime(h.probe.at)}</span></> : undefined} />
        <Kpi icon={<HeartPulseIcon />} label="Index des heures ouvertes" tone={liveTone}
          value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
          sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
      </div>
    </section>
  );
}

function Capacity({ s }: { s: Snapshot }) {
  const c = s.capacity, cfg = s.config, cg = c.cgroup;
  const throttled = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  return (
    <section className="flex flex-col gap-3">
      <SectionTitle title="Capacité en direct" description="Occupation actuelle face aux plafonds configurés." />
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        <Kpi icon={<BoxIcon />} label="Sandboxes (comptes)" value={fmt(c.sandboxes)} unit={`/ ${fmt(cfg.maxSandboxes)}`} meter={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
        <Kpi icon={<ActivityIcon />} label="Exécutions en cours" value={fmt(c.running)} unit={`/ ${fmt(cfg.maxRunning)}`} meter={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
        <Kpi icon={<LayersIcon />} label="En attente d'autres jobs" value={fmt(c.waiting)} unit={`/ ${fmt(cfg.maxWaiting)}`} meter={[c.waiting, cfg.maxWaiting]}
          hint="Exécutions bloquées en attendant le résultat d'un autre job." />
        <Kpi icon={<ListOrderedIcon />} label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
        {cg && (
          <Kpi icon={<MemoryStickIcon />} label="Mémoire du conteneur" value={fmtBytes(cg.memoryBytes)} unit={`/ ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
            meter={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />
        )}
        {cg && <Kpi icon={<SkullIcon />} label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
        {cg && cg.pids != null && (
          <Kpi icon={<CpuIcon />} label="Processus" value={fmt(cg.pids)} unit={`/ ${cg.pidsMax != null ? fmt(cg.pidsMax) : "∞"}`} meter={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />
        )}
        {throttled != null && (
          <Kpi icon={<TimerIcon />} label="CPU freiné" value={`${(throttled * 100).toFixed(1).replace(".", ",")} %`} tone={throttled > 0.05 ? "warn" : undefined}
            sub="du temps CPU, depuis le démarrage du conteneur" />
        )}
        <Kpi icon={<DatabaseIcon />} label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
      </div>
      {!cg && <p className="text-sm text-muted-foreground">Mémoire du conteneur non disponible (cgroup illisible).</p>}
    </section>
  );
}

type TrendRow = { t: number; b: Bucket | null; ok: number; failed: number; refused: number; gap: number; ready: number };

const trendConfig = {
  ok: { label: "Exécutions terminées", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--chart-3)" },
  refused: { label: "Refus (file pleine)", color: "var(--chart-4)" },
  gap: { label: "Aucun enregistrement", color: "var(--chart-5)" },
  ready: { label: "File prête (max)", color: "var(--chart-4)" },
} satisfies ChartConfig;

const hhmm = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });

function TipBox({ children }: { children: ReactNode }) {
  return <div className="grid min-w-44 gap-1 rounded-lg border bg-popover px-2.5 py-1.5 text-xs text-popover-foreground shadow-lg">{children}</div>;
}
function TipLine({ color, label, value }: { color?: string; label: string; value: ReactNode }) {
  return (
    <div className="flex items-center justify-between gap-4">
      <span className="flex items-center gap-1.5 text-muted-foreground">{color && <span className="size-2 rounded-[2px]" style={{ background: color }} />}{label}</span>
      <span className="font-mono font-medium tabular-nums">{value}</span>
    </div>
  );
}

function SlotTip({ active, payload }: { active?: boolean; payload?: readonly { payload?: TrendRow }[] }) {
  const row = payload?.[0]?.payload;
  if (!active || !row) return null;
  const b = row.b;
  return (
    <TipBox>
      <div className="font-medium">{fmtTime(row.t)}</div>
      {!b ? <span className="text-muted-foreground">aucun enregistrement</span> : (
        <>
          <TipLine color="var(--chart-1)" label="exécutions" value={fmt(b.attempts)} />
          <TipLine color="var(--chart-3)" label="échecs" value={<>{fmt(b.failed)} <span className="text-muted-foreground">(dont {fmt(b.serviceFailed)} du service)</span></>} />
          <TipLine color="var(--chart-4)" label="refus" value={fmt(b.refused)} />
          <TipLine label="file max" value={fmt(b.maxReady)} />
          <TipLine label="en cours au plus" value={fmt(b.maxRunning)} />
        </>
      )}
    </TipBox>
  );
}

function Trend({ s, now }: { s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const peak = Math.max(1, ...slots.map((b) => b?.attempts ?? 0), ...slots.map((b) => b?.refused ?? 0));
  const end = s.now - (s.now % BUCKET_MS);
  const rows: TrendRow[] = slots.map((b, i) => ({
    t: b?.t ?? end - (slots.length - 1 - i) * BUCKET_MS, b,
    ok: b ? b.ok + b.cancelled : 0, failed: b?.failed ?? 0, refused: b?.refused ?? 0, gap: b ? 0 : peak, ready: b?.maxReady ?? 0,
  }));
  const holes = gaps(slots, s.now);
  const last = slots.at(-1);
  return (
    <Card>
      <CardHeader>
        <CardTitle>Dernières 24 heures</CardTitle>
        <CardDescription>
          Par tranche de 5 min : exécutions terminées, échecs, refus pour file pleine. Une colonne grisée = funrun ne tournait pas.
        </CardDescription>

      </CardHeader>
      <CardContent className="flex flex-col gap-4">
        {last && (
          <p className="text-xs text-muted-foreground tabular-nums">
            Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.
          </p>
        )}
        <ChartContainer config={trendConfig} className="aspect-auto h-56 w-full" aria-label="Exécutions par tranche de 5 minutes">
          <BarChart data={rows} margin={{ left: 0, right: 0, top: 4 }} barCategoryGap="8%">
            <CartesianGrid vertical={false} />
            <XAxis dataKey="t" tickLine={false} axisLine={false} tickMargin={8} interval={35} tickFormatter={(t: number) => hhmm(t)} />
            <YAxis width={40} tickLine={false} axisLine={false} allowDecimals={false} />
            <ChartTooltip cursor={{ fillOpacity: 0.5 }} content={<SlotTip />} />
            <Bar dataKey="ok" stackId="a" fill="var(--color-ok)" isAnimationActive={false} />
            <Bar dataKey="failed" stackId="a" fill="var(--color-failed)" isAnimationActive={false} />
            <Bar dataKey="refused" stackId="a" fill="var(--color-refused)" isAnimationActive={false} />
            <Bar dataKey="gap" stackId="a" fill="var(--color-gap)" fillOpacity={0.7} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
        <div>
          <div className="mb-1 flex items-center gap-1.5 text-xs text-muted-foreground">File d'attente prête (maximum par tranche)</div>
          <ChartContainer config={trendConfig} className="aspect-auto h-16 w-full" aria-label="File d'attente">
            <BarChart data={rows} margin={{ left: 40, right: 0, top: 2, bottom: 0 }} barCategoryGap="8%">
              <XAxis dataKey="t" hide />
              <ChartTooltip cursor={{ fillOpacity: 0.5 }} content={<SlotTip />} />
              <Bar dataKey="ready" fill="var(--color-ready)" fillOpacity={0.8} isAnimationActive={false} />
            </BarChart>
          </ChartContainer>
        </div>
        {holes.length > 0 && (
          <Alert variant="destructive" className="border-destructive/30 bg-destructive/5">
            <CloudOffIcon />
            <AlertTitle>Trous dans l'enregistrement</AlertTitle>
            <AlertDescription>
              <ul className="tabular-nums">
                {holes.map((g) => <li key={g.from}>{fmtTime(g.from)} → {g.to > now ? "maintenant" : fmtTime(g.to)} ({fmtDuration(g.to - g.from)})</li>)}
              </ul>
            </AlertDescription>
          </Alert>
        )}
      </CardContent>
      <CardFooter className="flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
        <Legend color="bg-chart-1" label="Exécutions terminées" /><Legend color="bg-chart-3" label="Échecs" />
        <Legend color="bg-chart-4" label="Refus pour file pleine" /><Legend color="bg-chart-5" label="funrun ne tournait pas" />
      </CardFooter>
    </Card>
  );
}

function Legend({ color, label }: { color: string; label: string }) {
  return <span className="flex items-center gap-1.5"><span className={cn("size-2 rounded-[2px]", color)} />{label}</span>;
}

function Restarts({ s }: { s: Snapshot }) {
  const downs = downtimes(s.starts);
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle>Redémarrages</CardTitle>
        <CardDescription>Arrêts déduits des démarrages enregistrés, du plus récent au plus ancien.</CardDescription>
      </CardHeader>
      {downs.length === 0 ? <p className="px-4 py-6 text-sm text-muted-foreground">Aucun redémarrage connu.</p> : (
        <Table className="min-w-[720px]">
          <TableHeader className="bg-muted/40">
            <TableRow className="text-xs hover:bg-transparent">
              <TableHead className="pl-4">Arrêt</TableHead><TableHead>Reprise</TableHead><TableHead className="text-right">Interruption</TableHead><TableHead>Type</TableHead><TableHead className="pr-4">Version</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {downs.map((d) => (
              <TableRow key={d.to}>
                <TableCell className="pl-4 whitespace-nowrap">{fmtTime(d.from)}</TableCell>
                <TableCell className="whitespace-nowrap">{fmtTime(d.to)}</TableCell>
                <TableCell className="text-right tabular-nums">{fmtDuration(d.to - d.from)}</TableCell>
                <TableCell>{d.clean ? <ToneBadge tone="muted">arrêt normal (déploiement, redémarrage)</ToneBadge> : <ToneBadge tone="bad">arrêt brutal (crash, mémoire, machine)</ToneBadge>}</TableCell>
                <TableCell className="pr-4 font-mono text-xs">{d.previousVersion.slice(0, 8)}{d.version !== d.previousVersion && <> <span className="text-muted-foreground">→</span> {d.version.slice(0, 8)}</>}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </Card>
  );
}

const daysConfig = {
  ok: { label: "Réussies", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--chart-3)" },
} satisfies ChartConfig;
type DayRow = { day: string; ok: number; failed: number; d: Usage };

function DayTip({ active, payload }: { active?: boolean; payload?: readonly { payload?: DayRow }[] }) {
  const row = payload?.[0]?.payload;
  if (!active || !row) return null;
  return (
    <TipBox>
      <div className="font-medium">{row.day}</div>
      <TipLine label="exécutions" value={fmt(row.d.attempts)} />
      <TipLine color="var(--chart-1)" label="réussies" value={fmt(row.d.outcomes.ok)} />
      <TipLine color="var(--chart-3)" label="échecs" value={fmt(row.failed)} />
      <TipLine label="CPU" value={fmtDuration(row.d.cpuMs)} />
    </TipBox>
  );
}

function Days({ s }: { s: Snapshot }) {
  if (s.days.length === 0) return null;
  const rows: DayRow[] = s.days.map((d) => ({ day: d.day, ok: d.outcomes.ok, failed: failed(d.outcomes), d }));
  const total = s.days.reduce((n, d) => n + d.attempts, 0);
  const fails = rows.reduce((n, d) => n + d.failed, 0);
  return (
    <Card>
      <CardHeader className="sm:grid-cols-[1fr_auto]">
        <CardTitle>30 derniers jours (tous comptes)</CardTitle>
        <CardDescription>Exécutions réussies et échecs par jour (UTC).</CardDescription>
        <div className="mt-2 flex gap-6 sm:col-start-2 sm:row-span-2 sm:row-start-1 sm:mt-0 sm:justify-self-end sm:text-right">
          <div><div className="text-xs text-muted-foreground">Exécutions</div><div className="font-heading text-lg font-semibold tabular-nums">{fmt(total)}</div></div>
          <div><div className="text-xs text-muted-foreground">Échecs</div><div className="font-heading text-lg font-semibold tabular-nums text-destructive">{fmt(fails)}</div></div>
        </div>
      </CardHeader>
      <CardContent>
        <ChartContainer config={daysConfig} className="aspect-auto h-52 w-full" aria-label="Exécutions par jour">
          <BarChart data={rows} margin={{ left: 0, right: 0, top: 4 }} barCategoryGap="18%">
            <CartesianGrid vertical={false} />
            <XAxis dataKey="day" tickLine={false} axisLine={false} tickMargin={8} minTickGap={24}
              tickFormatter={(d: string) => new Date(`${d}T00:00:00Z`).toLocaleDateString("fr-FR", { timeZone: "UTC", day: "numeric", month: "short" })} />
            <YAxis width={48} tickLine={false} axisLine={false} tickFormatter={(v: number) => (v >= 1000 ? `${fmt(Math.round(v / 1000))} k` : fmt(v))} />
            <ChartTooltip cursor={{ fillOpacity: 0.6 }} content={<DayTip />} />
            <Bar dataKey="ok" stackId="a" fill="var(--color-ok)" radius={[0, 0, 2, 2]} />
            <Bar dataKey="failed" stackId="a" fill="var(--color-failed)" radius={[2, 2, 0, 0]} />
          </BarChart>
        </ChartContainer>
      </CardContent>
    </Card>
  );
}

// ---------- Comptes ----------

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]);
  if (!parts.length) return <span className="text-muted-foreground">—</span>;
  return (
    <ul className="flex flex-col gap-0.5 text-xs leading-snug">
      {parts.map((k) => (
        <li key={k} className={cn("flex items-center gap-1.5 whitespace-nowrap",
          SERVICE_OUTCOMES.includes(k) ? "text-destructive" : k === "refused" || k === "cancelled" ? "text-muted-foreground" : "text-warning")}>
          <span className="size-1.5 shrink-0 rounded-full bg-current" />{OUTCOME_LABELS[k]} : <span className="tabular-nums">{fmt(o[k])}</span>
        </li>
      ))}
    </ul>
  );
}

function UsageCells({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  return (
    <>
      <TableCell className="text-right tabular-nums">{fmt(u.attempts)}</TableCell>
      <TableCell className="text-right tabular-nums text-success">{fmt(u.outcomes.ok)}</TableCell>
      <TableCell className={cn("text-right tabular-nums", f ? "font-medium text-destructive" : "text-muted-foreground")}>{fmt(f)}</TableCell>
      <TableCell><Causes o={u.outcomes} /></TableCell>
      <TableCell className="text-right whitespace-nowrap tabular-nums">{fmtDuration(u.cpuMs)}</TableCell>
      <TableCell className="text-right whitespace-nowrap tabular-nums">{fmtDuration(u.readMs)}<span className="block text-xs text-muted-foreground">{fmtBytes(u.readBytes)}</span></TableCell>
      <TableCell className="pr-4 text-right whitespace-nowrap tabular-nums">{fmtBytes(u.outputBytes)}</TableCell>
    </>
  );
}

function Accounts({ s, name, period, setPeriod }: { s: Snapshot; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle>Comptes</CardTitle>
        <CardDescription>
          {s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.
        </CardDescription>
        <CardAction>
          <ToggleGroup type="single" variant="outline" size="sm" value={period} onValueChange={(v) => { if (v) setPeriod(v as Period); }} aria-label="Période">
            <ToggleGroupItem value="today" className="px-2.5 text-xs">Aujourd'hui (UTC)</ToggleGroupItem>
            <ToggleGroupItem value="month" className="px-2.5 text-xs">30 derniers jours</ToggleGroupItem>
          </ToggleGroup>
        </CardAction>
      </CardHeader>
      {s.accounts.length === 0 ? <p className="px-4 py-6 text-sm text-muted-foreground">Aucune activité.</p> : (
        <Table className="min-w-[1120px]">
          <TableHeader className="bg-muted/40">
            <TableRow className="text-xs hover:bg-transparent">
              <TableHead className="pl-4">Compte</TableHead><TableHead className="text-right">En cours</TableHead><TableHead className="text-right">File</TableHead>
              <TableHead>Sandbox</TableHead><TableHead className="text-right">Exécutions</TableHead><TableHead className="text-right">OK</TableHead>
              <TableHead className="text-right">Échecs</TableHead><TableHead>Causes</TableHead><TableHead className="text-right">CPU</TableHead>
              <TableHead className="text-right">Lecture</TableHead><TableHead className="pr-4 text-right">Sorties</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {s.accounts.map((a) => (
              <TableRow key={a.account} className="align-top">
                <TableCell className="max-w-56 pl-4"><span className="block truncate font-medium" title={name(a.account)}>{name(a.account)}</span>
                  <span className="text-xs text-muted-foreground">{fmt(a.workflows)} workflow(s)</span></TableCell>
                <TableCell className="text-right tabular-nums">{a.running}{a.waiting ? <span className="block text-xs whitespace-nowrap text-muted-foreground">+{a.waiting} attendent</span> : null}</TableCell>
                <TableCell className="text-right tabular-nums">{fmt(a.queued)}</TableCell>
                <TableCell className="min-w-40">
                  {a.sandbox ? (
                    <div className="flex flex-col gap-1">
                      <span className="text-xs whitespace-nowrap tabular-nums">{fmtBytes(a.sandbox.rssBytes)} / {fmtBytes(cap)}</span>
                      <Meter value={a.sandbox.rssBytes} max={cap} />
                      <span className="text-xs text-muted-foreground">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</span>
                    </div>
                  ) : <span className="text-muted-foreground">—</span>}
                </TableCell>
                <UsageCells u={a[period]} />
              </TableRow>
            ))}
            {o && (
              <TableRow className="bg-muted/30 align-top text-muted-foreground">
                <TableCell className="pl-4 italic">{o.accounts} autres comptes</TableCell>
                <TableCell className="text-right tabular-nums">{o.running}{o.waiting ? <span className="block text-xs whitespace-nowrap">+{o.waiting} attendent</span> : null}</TableCell>
                <TableCell className="text-right tabular-nums">{fmt(o.queued)}</TableCell>
                <TableCell>{o.sandboxes} sandbox(es)</TableCell>
                <UsageCells u={o[period]} />
              </TableRow>
            )}
          </TableBody>
        </Table>
      )}
    </Card>
  );
}

function Sandboxes({ s, name }: { s: Snapshot; name: Name }) {
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle>Sandboxes vivantes</CardTitle>
        <CardDescription>Un processus par compte ; arrêté après {fmtDuration(s.config.sandboxIdleMs)} d'inactivité.</CardDescription>
      </CardHeader>
      {s.sandboxes.length === 0 ? <p className="px-4 py-6 text-sm text-muted-foreground">Aucune sandbox en marche.</p> : (
        <Table className="min-w-[720px]">
          <TableHeader className="bg-muted/40">
            <TableRow className="text-xs hover:bg-transparent">
              <TableHead className="pl-4">Compte</TableHead><TableHead className="text-right">Mémoire</TableHead><TableHead className="text-right">Actives</TableHead>
              <TableHead className="text-right">Inactive depuis</TableHead><TableHead className="text-right">Programmes chargés</TableHead><TableHead className="pr-4">Démarrée</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {s.sandboxes.map((b) => (
              <TableRow key={b.pid}>
                <TableCell className="max-w-64 pl-4"><span className="block truncate font-medium">{name(b.account)}</span><span className="font-mono text-xs text-muted-foreground">pid {b.pid}</span></TableCell>
                <TableCell className={cn("text-right tabular-nums", b.rssBytes > s.config.sandboxRssBytes * 0.8 && "font-medium text-destructive")}>{fmtBytes(b.rssBytes)}</TableCell>
                <TableCell className="text-right tabular-nums">{b.active}</TableCell>
                <TableCell className="text-right tabular-nums">{b.active ? "—" : fmtDuration(b.idleMs)}</TableCell>
                <TableCell className="text-right tabular-nums">{b.bundles}</TableCell>
                <TableCell className="pr-4 whitespace-nowrap">{fmtTime(b.startedAt)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </Card>
  );
}

// ---------- Problèmes ----------

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function Problems({ title, description, icon, entries, name, empty, serious, counts }: {
  title: string; description: string; icon: ReactNode; entries: Entry[]; name: Name; empty: string; serious?: boolean; counts?: Record<string, number>;
}) {
  const countList = counts ? Object.entries(counts).filter(([, n]) => n > 0) : [];
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle className="flex items-center gap-2">
          <span className={cn("[&_svg]:size-4", entries.length ? (serious ? "text-destructive" : "text-warning") : "text-muted-foreground")}>{icon}</span>
          {title}
          <Badge variant="secondary" className={cn("h-4.5 px-1.5 tabular-nums", entries.length && serious && "bg-destructive/12 text-destructive")}>{entries.length}</Badge>
        </CardTitle>
        <CardDescription>{description}</CardDescription>
        {countList.length > 0 && (
          <CardAction className="flex flex-wrap justify-end gap-1">
            {countList.map(([k, n]) => <Badge key={k} variant="outline" className="font-mono text-[10px]">{k} × {fmt(n)}</Badge>)}
          </CardAction>
        )}
      </CardHeader>
      {entries.length === 0 ? (
        <div className="flex items-center gap-2 px-4 py-6 text-sm text-muted-foreground"><CheckCircle2Icon className="size-4 text-success" /> {empty}</div>
      ) : (
        <Table className="min-w-[900px]">
          <TableHeader className="bg-muted/40">
            <TableRow className="text-xs hover:bg-transparent">
              <TableHead className="pl-4">Quand</TableHead><TableHead>Compte</TableHead><TableHead>Programme</TableHead><TableHead>Code</TableHead>
              <TableHead className="text-right">Fois</TableHead><TableHead className="pr-4">Détail</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {entries.map((e) => (
              <TableRow key={e.id} className="align-top">
                <TableCell className="pl-4 whitespace-nowrap">{fmtTime(e.updatedAt)}{e.count > 1 && <span className="block text-xs text-muted-foreground">depuis {fmtTime(e.at)}</span>}</TableCell>
                <TableCell className="max-w-56"><span className="block truncate">{name(e.account)}</span></TableCell>
                <TableCell>{e.program ? <span className="font-mono text-xs">{e.program}</span> : <span className="text-muted-foreground">—</span>}</TableCell>
                <TableCell className="whitespace-nowrap">
                  <code className={cn("rounded px-1.5 py-0.5 font-mono text-xs", serviceSide(e) ? "bg-destructive/10 text-destructive" : "bg-muted")}>{e.code}</code>
                  {e.kind !== e.code && <span className="mt-1 block text-xs text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span>}
                </TableCell>
                <TableCell className="text-right tabular-nums">{e.count > 1 ? <Badge variant="secondary" className="tabular-nums">× {fmt(e.count)}</Badge> : e.count}</TableCell>
                <TableCell className="min-w-64 pr-4 whitespace-normal">
                  {e.message && <span className="block">{e.message}</span>}
                  {e.execution && <code className="font-mono text-xs text-muted-foreground">{e.execution}</code>}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
    </Card>
  );
}

// ---------- Stockage, webhooks, replays, exports ----------

function SmallTable({ title, description, head, children, minW = "min-w-[560px]" }: { title: string; description?: string; head: ReactNode; children: ReactNode; minW?: string }) {
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b"><CardTitle>{title}</CardTitle>{description && <CardDescription>{description}</CardDescription>}</CardHeader>
      <Table className={minW}>
        <TableHeader className="bg-muted/40"><TableRow className="text-xs hover:bg-transparent">{head}</TableRow></TableHeader>
        <TableBody>{children}</TableBody>
      </Table>
    </Card>
  );
}

function Features({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const hooks = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  return (
    <>
      <section className="flex flex-col gap-3">
        <SectionTitle title="Stockage, webhooks, replays, exports" description="Fonctions récentes de funrun ; absentes d'un funrun plus ancien." />
        <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
          {st && (st.enabled
            ? <Kpi icon={<HardDriveIcon />} label="Stockage des comptes" value={fmtBytes(st.committedBytes)} unit={`/ ${fmtBytes(st.diskCapBytes)}`}
                meter={[st.committedBytes, st.diskCapBytes]} sub={`${fmt(st.accountCount)} compte(s) · journal ${fmtBytes(st.ledgerBytes)}`} />
            : <Kpi icon={<HardDriveIcon />} label="Stockage des comptes" value="désactivé" tone="warn" />)}
          {w && (
            <Kpi icon={<WebhookIcon />} label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
              badge={w.slowAccounts > 0 ? <ToneBadge tone="warn">{w.slowAccounts} lent(s)</ToneBadge> : undefined}
              sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />
          )}
          {r && (
            <Kpi icon={<HistoryIcon />} label="Replays en cours" value={fmt(r.active)} unit={`/ ${r.limits.global}`} meter={[r.active, r.limits.global]}
              sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`}
              hint={`Par compte : ${r.limits.concurrent} en parallèle, ${r.limits.perDay} par jour, CPU ${fmtDuration(r.limits.cpuMs)}, lecture ${fmtBytes(r.limits.readBytes)}, ${fmt(r.limits.maxDeliveries)} livraisons au plus.`} />
          )}
          {e && (
            <Kpi icon={<DownloadIcon />} label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
              sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />
          )}
        </div>
      </section>
      {st?.enabled && st.accounts.length > 0 && (
        <SmallTable title="Stockage par compte" description={st.otherAccounts ? `${fmt(st.otherAccounts)} autre(s) compte(s) non listé(s).` : undefined}
          head={<><TableHead className="pl-4">Compte</TableHead><TableHead className="text-right">Stockage</TableHead><TableHead className="text-right">Objets</TableHead><TableHead className="pr-4">Par espace</TableHead></>}>
          {st.accounts.map((a) => (
            <TableRow key={a.account}>
              <TableCell className="max-w-64 pl-4"><span className="block truncate font-medium">{name(a.account)}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmtBytes(a.committedBytes)}
                <Meter value={a.committedBytes} max={st.committedBytes} className="mt-1 ml-auto h-1 w-20 [&>[data-slot=progress-indicator]]:bg-chart-1" /></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.objects)}</TableCell>
              <TableCell className="pr-4">
                <div className="flex flex-wrap gap-1">{Object.entries(a.areas).map(([k, v]) => <Badge key={k} variant="outline" className="font-normal tabular-nums"><span className="font-mono text-muted-foreground">{k}</span> {fmtBytes(v)}</Badge>)}</div>
              </TableCell>
            </TableRow>
          ))}
        </SmallTable>
      )}
      {w && hooks.length > 0 && (
        <SmallTable title="Webhooks à surveiller" description={`Comptes avec des livraisons en attente ou échouées${w.otherAccounts ? ` · ${fmt(w.otherAccounts)} autre(s) compte(s)` : ""}.`}
          head={<><TableHead className="pl-4">Compte (webhook)</TableHead><TableHead className="text-right">En attente</TableHead><TableHead className="text-right">Plus ancien</TableHead><TableHead className="text-right">Échoués</TableHead><TableHead className="text-right">Perdus</TableHead><TableHead className="pr-4">État</TableHead></>}>
          {hooks.map((a) => (
            <TableRow key={a.account}>
              <TableCell className="max-w-64 pl-4"><span className="block truncate font-medium">{name(a.account)}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.pending)}</TableCell>
              <TableCell className="text-right tabular-nums text-muted-foreground">{a.oldestPendingAgeMs != null ? fmtDuration(a.oldestPendingAgeMs) : "—"}</TableCell>
              <TableCell className={cn("text-right tabular-nums", a.failed > 0 && "font-medium text-destructive")}>{fmt(a.failed)}{a.failedTotal > a.failed && <span className="block text-xs font-normal text-muted-foreground">{fmt(a.failedTotal)} au total</span>}</TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.dropped)}</TableCell>
              <TableCell className="pr-4">{!a.enabled ? <ToneBadge tone="muted">désactivé</ToneBadge> : a.slow ? <ToneBadge tone="warn">lent</ToneBadge> : <ToneBadge tone="good">normal</ToneBadge>}</TableCell>
            </TableRow>
          ))}
        </SmallTable>
      )}
      {r && r.accounts.length > 0 && (
        <SmallTable title="Replays par compte"
          head={<><TableHead className="pl-4">Compte</TableHead><TableHead className="text-right">En cours</TableHead><TableHead className="text-right">Lancés aujourd'hui</TableHead><TableHead className="pr-4 text-right">Échoués aujourd'hui</TableHead></>}>
          {r.accounts.map((a) => (
            <TableRow key={a.account}>
              <TableCell className="max-w-64 pl-4"><span className="block truncate font-medium">{name(a.account)}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.active)} <span className="text-muted-foreground">/ {r.limits.concurrent}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.startedToday)} <span className="text-muted-foreground">/ {r.limits.perDay}</span></TableCell>
              <TableCell className={cn("pr-4 text-right tabular-nums", a.failedToday > 0 && "text-destructive")}>{fmt(a.failedToday)}</TableCell>
            </TableRow>
          ))}
        </SmallTable>
      )}
      {e && e.top.length > 0 && (
        <SmallTable title="Exports du jour par compte" description={`${fmt(e.accounts)} compte(s) · lecture totale ${fmtDuration(e.readMs)}${e.limits ? ` · budget lecture ${fmtDuration(e.limits.dailyReadMs)} par compte` : ""}.`}
          head={<><TableHead className="pl-4">Compte</TableHead><TableHead className="text-right">Requêtes</TableHead><TableHead className="text-right">Volume</TableHead><TableHead className="pr-4 text-right">Lecture</TableHead></>}>
          {e.top.map((a) => (
            <TableRow key={a.account}>
              <TableCell className="max-w-64 pl-4"><span className="block truncate font-medium">{name(a.account)}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(a.requests)}</TableCell>
              <TableCell className="text-right tabular-nums">{fmtBytes(a.bytes)}
                {e.limits && <Meter value={a.bytes} max={e.limits.dailyBytes} className="mt-1 ml-auto h-1 w-20" />}</TableCell>
              <TableCell className="pr-4 text-right tabular-nums">{fmtDuration(a.readMs)}</TableCell>
            </TableRow>
          ))}
        </SmallTable>
      )}
    </>
  );
}

// ---------- Limites ----------

function ConfigLimits({ s }: { s: Snapshot }) {
  const cfg = s.config;
  const groups: { title: string; icon: ReactNode; rows: [string, string][] }[] = [
    { title: "Par exécution", icon: <ActivityIcon />, rows: [["CPU", `${fmt(cfg.execCpuMs)} ms`], ["Lecture", `${fmt(cfg.execReadMs)} ms`], ["Durée", `${fmt(cfg.execWallMs)} ms`], ["Tas", fmtBytes(cfg.execHeapBytes)]] },
    { title: "Par workflow", icon: <LayersIcon />, rows: [["CPU", `${fmt(cfg.workflowCpuMs)} ms`], ["Lecture", `${fmt(cfg.workflowReadMs)} ms`], ["Volume lu", fmtBytes(cfg.workflowReadBytes)]] },
    { title: "Par compte", icon: <BoxIcon />, rows: [["En parallèle", fmt(cfg.accountParallel)], ["En file", fmt(cfg.accountQueued)], ["Mémoire", fmtBytes(cfg.sandboxRssBytes)], ["Arrêt après inactivité", fmtDuration(cfg.sandboxIdleMs)]] },
    { title: "Global", icon: <CpuIcon />, rows: [["Sandboxes", fmt(cfg.maxSandboxes)], ["Exécutions en cours", fmt(cfg.maxRunning)], ["En attente d'autres jobs", fmt(cfg.maxWaiting)]] },
  ];
  return (
    <section className="flex flex-col gap-3">
      <SectionTitle title="Limites configurées" description="Valeurs lues dans la configuration de funrun." />
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        {groups.map((g) => (
          <Card key={g.title} size="sm">
            <CardHeader className="px-4"><CardTitle className="flex items-center gap-2 text-sm"><span className="text-muted-foreground [&_svg]:size-4">{g.icon}</span>{g.title}</CardTitle></CardHeader>
            <CardContent className="px-4">
              <dl className="divide-y text-sm">
                {g.rows.map(([k, v]) => (
                  <div key={k} className="flex items-baseline justify-between gap-3 py-1.5">
                    <dt className="text-muted-foreground">{k}</dt><dd className="font-mono text-xs font-medium tabular-nums">{v}</dd>
                  </div>
                ))}
              </dl>
            </CardContent>
          </Card>
        ))}
      </div>
    </section>
  );
}
