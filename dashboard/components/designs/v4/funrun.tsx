"use client";
// Admin funrun v4 : bento de santé et de capacité (jauges), tendance 24 h en
// grande carte, comptes / sandboxes / problèmes en onglets pilule.
import { useState, type ComponentType, type ReactNode } from "react";
import { Bar as RBar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import {
  Activity, AlertTriangle, Archive, Boxes, CircleCheck, Clock, Cpu, Database, Download, GitCommit, HardDrive, Hourglass, Layers, ListOrdered,
  Loader, MemoryStick, Power, RefreshCw, Repeat, ScanSearch, ShieldCheck, Skull, Webhook, Workflow,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { fmt } from "@/lib/format";
import {
  BUCKET_MS, OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps, refreshBanner, trendSlots,
  type Account, type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Bar, Chip, Gauge, type Hue, Pill, SectionTitle, Tile, TileHead, type Tone, TONE_HUE } from "./kit";
import { DataList, type Col } from "./data-list";
import { TipCard } from "./client";
import { PageHead, Shell } from "./shell";

type Name = (a?: string) => string;
type Period = "today" | "month";
type Icon = ComponentType<{ className?: string }>;

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const banner = refreshBanner(refresh, now);
  const hue = TONE_HUE[banner.tone === "good" ? "good" : banner.tone === "bad" ? "bad" : "muted"];
  const BannerIcon = banner.tone === "good" ? CircleCheck : banner.tone === "bad" ? AlertTriangle : Loader;
  return (
    <Shell session={session} current="functions">
      <PageHead kicker="Administration" title="Fonctions hébergées (funrun)" />
      <Tile hue={hue} fill role="status" className="flex flex-col gap-4 sm:flex-row sm:items-center">
        <Chip icon={BannerIcon} hue={hue} className="size-12" />
        <div className="min-w-0 flex-1">
          <p className="font-heading text-lg leading-snug font-bold break-words">{banner.text}</p>
          <p className="v4-soft mt-1 text-sm">Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les logs.</p>
        </div>
        <Button onClick={onRefresh} size="lg" className="h-11 shrink-0 rounded-full bg-foreground px-5 font-bold text-background hover:bg-foreground/90"><RefreshCw /> Actualiser</Button>
      </Tile>
      {s && banner.tone === "bad" && refresh.lastOk != null && (
        <p className="v4-rose v4-fill mt-3 flex items-center gap-2 rounded-2xl px-4 py-3 text-sm font-semibold" role="alert">
          <AlertTriangle className="size-4 shrink-0" /> Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l'état actuel.
        </p>
      )}
      {s && (
        <div className={cn("transition-opacity", banner.tone === "bad" && "opacity-50")}>
          <Body s={s} now={now} name={name} />
        </div>
      )}
    </Shell>
  );
}

/** Tuile chiffre (avec jauge circulaire facultative). */
function StatTile({ icon, hue, label, value, sub, gauge, tone, className }: {
  icon: Icon; hue: Hue; label: string; value: ReactNode; sub?: ReactNode; gauge?: [number, number]; tone?: Tone; className?: string;
}) {
  const h = tone && tone !== "muted" ? TONE_HUE[tone] : hue;
  return (
    <Tile hue={h} fill className={cn("flex flex-col gap-3 p-4 sm:p-5", className)}>
      <TileHead icon={icon} hue={h} title={<span className="text-sm">{label}</span>} />
      <div className="flex flex-1 items-end justify-between gap-3">
        <div className="min-w-0">
          <p className="font-heading text-2xl leading-tight font-extrabold break-words tabular-nums sm:text-[1.7rem]">{value}</p>
          {sub && <p className="v4-soft mt-1 text-xs leading-snug break-words">{sub}</p>}
        </div>
        {gauge && <Gauge value={gauge[0]} max={gauge[1]} size={72} thickness={9} />}
      </div>
    </Tile>
  );
}

function Body({ s, now, name }: { s: Snapshot; now: number; name: Name }) {
  const c = s.capacity, cfg = s.config, h = s.health, cg = c.cgroup;
  const probeTone: Tone = h.probe == null ? "warn" : h.probe.ok ? "good" : "bad";
  const live = h.liveIndex;
  const throttled = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  return (
    <>
      <SectionTitle>Santé</SectionTitle>
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        <StatTile icon={GitCommit} hue="violet" label="Version" value={<code className="font-mono text-base font-normal sm:text-xl">{s.version.slice(0, 12)}</code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <StatTile icon={Clock} hue="sky" label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
          sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
        <StatTile icon={ShieldCheck} hue="lime" label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"} tone={probeTone} sub={h.probe?.message} />
        <StatTile icon={ScanSearch} hue="lime" label="Index des heures ouvertes" tone={!live.enabled ? "warn" : live.running ? "good" : "bad"}
          value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
          sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
      </div>

      <SectionTitle>Capacité en direct</SectionTitle>
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        <StatTile className="col-span-2 lg:col-span-1" icon={Boxes} hue="violet" label="Sandboxes (comptes)" value={`${c.sandboxes} / ${cfg.maxSandboxes}`} gauge={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
        <StatTile className="col-span-2 lg:col-span-1" icon={Activity} hue="sky" label="Exécutions en cours" value={`${c.running} / ${cfg.maxRunning}`} gauge={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
        <StatTile className="col-span-2 lg:col-span-1" icon={Hourglass} hue="peach" label="En attente d'autres jobs" value={`${c.waiting} / ${cfg.maxWaiting}`} gauge={[c.waiting, cfg.maxWaiting]} />
        <StatTile icon={ListOrdered} hue="lime" label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
        {cg && <StatTile className="col-span-2" icon={MemoryStick} hue="sky" label="Mémoire du conteneur"
          value={`${fmtBytes(cg.memoryBytes)} / ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
          gauge={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
        {cg && <StatTile icon={Skull} hue="lime" label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
        {cg && cg.pids != null && <StatTile icon={Layers} hue="violet" label="Processus" value={`${cg.pids} / ${cg.pidsMax ?? "∞"}`} gauge={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
        {throttled != null && <StatTile className="lg:col-span-2" icon={Cpu} hue="sky" label="CPU freiné" value={`${(throttled * 100).toFixed(1)} %`} tone={throttled > 0.05 ? "warn" : undefined} sub="du temps CPU, depuis le démarrage du conteneur" />}
        <StatTile className="lg:col-span-2" icon={Database} hue="peach" label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
      </div>
      {!cg && <p className="mt-3 text-sm text-muted-foreground">Mémoire du conteneur non disponible (cgroup illisible).</p>}

      <Trend s={s} now={now} />
      <Restarts s={s} />
      <Lists s={s} name={name} />
      <Days s={s} />
      <Features s={s} name={name} />

      <SectionTitle>Limites configurées</SectionTitle>
      <div className="grid gap-3 sm:gap-4 md:grid-cols-3">
        <LimitTile icon={Activity} hue="violet" title="Par exécution" items={[`CPU ${fmt(cfg.execCpuMs)} ms`, `lecture ${fmt(cfg.execReadMs)} ms`, `durée ${fmt(cfg.execWallMs)} ms`, `tas ${fmtBytes(cfg.execHeapBytes)}`]} />
        <LimitTile icon={Workflow} hue="sky" title="Par workflow" items={[`CPU ${fmt(cfg.workflowCpuMs)} ms`, `lecture ${fmt(cfg.workflowReadMs)} ms et ${fmtBytes(cfg.workflowReadBytes)}`]} />
        <LimitTile icon={Power} hue="peach" title="Par compte" items={[`${cfg.accountParallel} en parallèle`, `${fmt(cfg.accountQueued)} en file`, `${fmtBytes(cfg.sandboxRssBytes)} de mémoire`, `arrêt après ${fmtDuration(cfg.sandboxIdleMs)} d'inactivité`]} />
      </div>
    </>
  );
}

function LimitTile({ icon, hue, title, items }: { icon: Icon; hue: Hue; title: string; items: string[] }) {
  return (
    <Tile hue={hue} fill className="p-5">
      <TileHead icon={icon} hue={hue} title={title} />
      <ul className="mt-3 flex flex-wrap gap-1.5">
        {items.map((t) => <li key={t} className="rounded-full bg-current/10 px-3 py-1 text-sm font-medium tabular-nums">{t}</li>)}
      </ul>
    </Tile>
  );
}

const trendConfig = {
  ok: { label: "Exécutions terminées", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--destructive)" },
  refused: { label: "Refus (file pleine)", color: "var(--warning)" },
  gap: { label: "Aucun enregistrement", color: "var(--v4-gap)" },
  queue: { label: "File prête (max)", color: "var(--warning)" },
} satisfies ChartConfig;

const hourOf = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });

function Trend({ s, now }: { s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const end = s.now - (s.now % BUCKET_MS);
  const peak = Math.max(1, ...slots.map((b) => b?.attempts ?? 0), ...slots.map((b) => b?.refused ?? 0));
  const holes = gaps(slots, s.now);
  const last = slots.at(-1);
  const rows = slots.map((b, i) => ({
    i, t: end - (slots.length - 1 - i) * BUCKET_MS, b,
    ok: b ? b.ok + b.cancelled : 0, failed: b?.failed ?? 0, refused: b?.refused ?? 0, gap: b ? 0 : peak, queue: b?.maxReady ?? 0,
  }));
  const sum = slots.reduce((a, b) => b ? { attempts: a.attempts + b.attempts, failed: a.failed + b.failed, refused: a.refused + b.refused } : a, { attempts: 0, failed: 0, refused: 0 });
  type Row = (typeof rows)[number];
  const tip = ({ active, payload }: { active?: boolean; payload?: readonly { payload?: unknown }[] }) => {
    const r = active ? payload?.[0]?.payload as Row | undefined : undefined;
    if (!r) return null;
    const b = r.b;
    return b ? <TipCard title={fmtTime(b.t)} rows={[
      { label: "Exécutions", value: fmt(b.attempts), color: "var(--chart-1)" },
      { label: `Échecs (dont ${b.serviceFailed} du service)`, value: fmt(b.failed), color: "var(--destructive)" },
      { label: "Refus", value: fmt(b.refused), color: "var(--warning)" },
      { label: "File max", value: fmt(b.maxReady) },
    ]} /> : <TipCard title={fmtTime(r.t)} rows={[{ label: "aucun enregistrement", value: "—", color: "var(--v4-gap)" }]} />;
  };
  return (
    <>
      <SectionTitle sub="Par tranche de 5 min : exécutions terminées (violet), échecs (rouge), refus pour file pleine (orange). Une colonne vide grisée = funrun ne tournait pas.">Dernières 24 heures</SectionTitle>
      <Tile className="pb-4">
        <div className="mb-4 flex flex-wrap gap-2">
          <span className="v4-violet v4-fill rounded-full px-4 py-2 font-heading font-extrabold tabular-nums">{fmt(sum.attempts)} <span className="text-sm font-semibold">exécutions</span></span>
          <span className="v4-rose v4-fill rounded-full px-4 py-2 font-heading font-extrabold tabular-nums">{fmt(sum.failed)} <span className="text-sm font-semibold">échecs</span></span>
          <span className="v4-peach v4-fill rounded-full px-4 py-2 font-heading font-extrabold tabular-nums">{fmt(sum.refused)} <span className="text-sm font-semibold">refus</span></span>
        </div>
        {last && <p className="mb-3 text-sm text-muted-foreground">Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</p>}
        <ChartContainer config={trendConfig} className="aspect-auto h-56 w-full" role="img" aria-label="Exécutions par tranche de 5 minutes">
          <BarChart data={rows} barCategoryGap={0} margin={{ left: 0, right: 0, top: 6 }}>
            <CartesianGrid vertical={false} strokeDasharray="4 6" />
            <XAxis dataKey="t" tickLine={false} axisLine={false} tickFormatter={hourOf} minTickGap={40} tickMargin={8} />
            <YAxis tickLine={false} axisLine={false} width={36} />
            <ChartTooltip cursor={{ fillOpacity: 0.5 }} content={tip} />
            <RBar dataKey="gap" stackId="a" fill="var(--color-gap)" fillOpacity={0.6} isAnimationActive={false} />
            <RBar dataKey="ok" stackId="a" fill="var(--color-ok)" isAnimationActive={false} />
            <RBar dataKey="failed" stackId="a" fill="var(--color-failed)" isAnimationActive={false} />
            <RBar dataKey="refused" stackId="a" fill="var(--color-refused)" radius={[2, 2, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
        <p className="mt-4 mb-1 text-sm font-semibold">File d'attente prête (maximum par tranche)</p>
        <ChartContainer config={trendConfig} className="aspect-auto h-20 w-full" role="img" aria-label="File d'attente">
          <BarChart data={rows} barCategoryGap={0} margin={{ left: 36, right: 0, top: 4, bottom: 0 }}>
            <XAxis dataKey="t" hide />
            <ChartTooltip cursor={{ fillOpacity: 0.5 }} content={tip} />
            <RBar dataKey="queue" fill="var(--color-queue)" radius={[2, 2, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
        {holes.length > 0 && (
          <div className="mt-4 flex flex-wrap items-center gap-2">
            <span className="text-sm font-semibold text-destructive">Trous dans l'enregistrement :</span>
            {holes.map((g) => (
              <Pill key={g.from} hue="rose">{fmtTime(g.from)} → {g.to > now ? "maintenant" : fmtTime(g.to)} ({fmtDuration(g.to - g.from)})</Pill>
            ))}
          </div>
        )}
      </Tile>
    </>
  );
}

function Restarts({ s }: { s: Snapshot }) {
  const downs = downtimes(s.starts);
  if (downs.length === 0) return null;
  return (
    <>
      <SectionTitle>Redémarrages</SectionTitle>
      <DataList rows={downs} rowKey={(d) => d.to} cols={[
        { head: "Arrêt", cell: (d) => fmtTime(d.from) },
        { head: "Reprise", cell: (d) => fmtTime(d.to) },
        { head: "Interruption", num: true, cell: (d) => fmtDuration(d.to - d.from) },
        { head: "Type", wide: true, cell: (d) => d.clean ? <Pill hue="stone">arrêt normal (déploiement, redémarrage)</Pill> : <Pill hue="rose">arrêt brutal (crash, mémoire, machine)</Pill> },
        { head: "Version", wide: true, cell: (d) => <><Code>{d.previousVersion.slice(0, 8)}</Code>{d.version !== d.previousVersion && <> → <Code>{d.version.slice(0, 8)}</Code></>}</> },
      ]} />
    </>
  );
}

const Code = ({ children, className }: { children: ReactNode; className?: string }) => <code className={cn("rounded-md bg-muted px-1.5 py-0.5 font-mono text-xs font-light", className)}>{children}</code>;

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]);
  if (!parts.length) return <span className="text-muted-foreground">—</span>;
  return (
    <span className="flex flex-wrap gap-1">
      {parts.map((k) => (
        <Pill key={k} hue={SERVICE_OUTCOMES.includes(k) ? "rose" : k === "refused" || k === "cancelled" ? "stone" : "peach"} className="py-0.5 text-[0.7rem]">{OUTCOME_LABELS[k]} : {fmt(o[k])}</Pill>
      ))}
    </span>
  );
}

type AccRow = { kind: "acc"; a: Account } | { kind: "other"; o: NonNullable<Snapshot["otherAccounts"]> };

const usageCols = (period: Period): Col<AccRow>[] => {
  const u = (r: AccRow): Usage => (r.kind === "acc" ? r.a[period] : r.o[period]);
  return [
    { head: "Exécutions", num: true, cell: (r) => fmt(u(r).attempts) },
    { head: "OK", num: true, cell: (r) => <span className="text-success">{fmt(u(r).outcomes.ok)}</span> },
    { head: "Échecs", num: true, cell: (r) => { const f = failed(u(r).outcomes); return <span className={f ? "font-semibold text-destructive" : "text-muted-foreground"}>{fmt(f)}</span>; } },
    { head: "Causes", wide: true, className: "min-w-52", cell: (r) => <Causes o={u(r).outcomes} /> },
    { head: "CPU", num: true, className: "whitespace-nowrap", cell: (r) => fmtDuration(u(r).cpuMs) },
    { head: "Lecture", num: true, className: "whitespace-nowrap", cell: (r) => <>{fmtDuration(u(r).readMs)}<span className="block text-xs text-muted-foreground">{fmtBytes(u(r).readBytes)}</span></> },
    { head: "Sorties", num: true, className: "whitespace-nowrap", cell: (r) => fmtBytes(u(r).outputBytes) },
  ];
};

function Lists({ s, name }: { s: Snapshot; name: Name }) {
  const [period, setPeriod] = useState<Period>("today");
  const problems = (s.serviceFailures ?? []).length + s.failures.length + s.incidents.length;
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  const rows: AccRow[] = [...s.accounts.map((a) => ({ kind: "acc" as const, a })), ...(o ? [{ kind: "other" as const, o }] : [])];
  const accCols: Col<AccRow>[] = [
    { head: "Compte", cell: (r) => r.kind === "acc" ? <span className="break-all">{name(r.a.account)}</span> : <span className="text-muted-foreground">{r.o.accounts} autres comptes</span> },
    { head: "En cours", num: true, cell: (r) => r.kind === "acc" ? <>{r.a.running}{r.a.waiting ? <span className="block text-xs whitespace-nowrap text-muted-foreground">+{r.a.waiting} attendent</span> : null}</> : r.o.running },
    { head: "File", num: true, cell: (r) => fmt(r.kind === "acc" ? r.a.queued : r.o.queued) },
    {
      head: "Sandbox", wide: true, className: "min-w-40 whitespace-nowrap", cell: (r) => r.kind === "other" ? `${r.o.sandboxes} sandbox(es)` : r.a.sandbox ? (
        <span className="block">
          {fmtBytes(r.a.sandbox.rssBytes)} / {fmtBytes(cap)}
          <Bar value={r.a.sandbox.rssBytes} max={cap} className="my-1 max-w-40 text-muted-foreground" />
          <span className="text-xs text-muted-foreground">{r.a.sandbox.active ? `${r.a.sandbox.active} actif(s)` : `inactif ${fmtDuration(r.a.sandbox.idleMs)}`}</span>
        </span>
      ) : <span className="text-muted-foreground">—</span>,
    },
    ...usageCols(period),
  ];
  return (
    <Tabs defaultValue="accounts" className="mt-10 gap-4">
      <div className="v4-scroll -mx-4 overflow-x-auto px-4">
        <TabsList className="h-12! w-max gap-1 rounded-full bg-muted p-1">
          {[{ v: "accounts", l: "Comptes", n: s.accountCount }, { v: "sandboxes", l: "Sandboxes vivantes", n: s.sandboxes.length }, { v: "problems", l: "Problèmes", n: problems }].map(({ v, l, n }) => (
            <TabsTrigger key={v} value={v} className="h-full rounded-full px-4 font-semibold data-active:bg-primary! data-active:text-primary-foreground! data-active:shadow-none">
              {l}<span className="rounded-full bg-current/15 px-2 text-xs tabular-nums">{n}</span>
            </TabsTrigger>
          ))}
        </TabsList>
      </div>

      <TabsContent value="accounts" className="space-y-4">
        <div className="flex flex-wrap items-center gap-3">
          <ToggleGroup type="single" value={period} onValueChange={(v) => v && setPeriod(v as Period)} spacing={1} className="rounded-full bg-muted p-1" aria-label="Période">
            <ToggleGroupItem value="today" className="h-9 rounded-full px-4 data-[state=on]:bg-background data-[state=on]:shadow-sm">aujourd'hui (UTC)</ToggleGroupItem>
            <ToggleGroupItem value="month" className="h-9 rounded-full px-4 data-[state=on]:bg-background data-[state=on]:shadow-sm">30 derniers jours</ToggleGroupItem>
          </ToggleGroup>
          <p className="text-sm text-muted-foreground">{s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.</p>
        </div>
        {s.accounts.length === 0 ? <EmptyTile>Aucune activité.</EmptyTile> : (
          <DataList rows={rows} cols={accCols} rowKey={(r) => r.kind === "acc" ? r.a.account : "__other"} rowClass={(r) => r.kind === "other" ? "bg-muted/50" : undefined} />
        )}
      </TabsContent>

      <TabsContent value="sandboxes">
        {s.sandboxes.length === 0 ? <EmptyTile>Aucune sandbox vivante.</EmptyTile> : (
          <DataList rows={s.sandboxes} rowKey={(b) => b.pid} cols={[
            { head: "Compte", cell: (b) => <span className="break-all">{name(b.account)}</span> },
            { head: "Mémoire", num: true, cell: (b) => <span className={b.rssBytes > s.config.sandboxRssBytes * 0.8 ? "font-semibold text-destructive" : ""}>{fmtBytes(b.rssBytes)}</span> },
            { head: "Actives", num: true, cell: (b) => b.active },
            { head: "Inactive depuis", num: true, cell: (b) => (b.active ? "—" : fmtDuration(b.idleMs)) },
            { head: "Programmes chargés", num: true, cell: (b) => b.bundles },
            { head: "Démarrée", cell: (b) => fmtTime(b.startedAt) },
          ]} />
        )}
      </TabsContent>

      <TabsContent value="problems" className="space-y-2">
        <Problems icon={HardDrive} hue="rose" title="Échecs dus au service" entries={s.serviceFailures ?? []} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." />
        <Problems icon={AlertTriangle} hue="peach" title="Échecs récents des programmes" entries={s.failures} name={name} empty="Aucun échec récent." />
        <Problems icon={Repeat} hue="violet" title="Incidents du service" entries={s.incidents} name={name} empty="Aucun incident récent." />
      </TabsContent>
    </Tabs>
  );
}

function EmptyTile({ children }: { children: ReactNode }) {
  return <Tile hue="stone" fill className="text-center text-sm font-medium">{children}</Tile>;
}

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function Problems({ icon, hue, title, entries, name, empty }: { icon: Icon; hue: Hue; title: string; entries: Entry[]; name: Name; empty: string }) {
  return (
    <section className="pt-4">
      <TileHead icon={icon} hue={hue} soft className="mb-3" title={<span className="text-lg">{title} <span className="text-sm font-semibold text-muted-foreground tabular-nums">({entries.length})</span></span>} />
      {entries.length === 0 ? <EmptyTile>{empty}</EmptyTile> : (
        <DataList rows={entries} rowKey={(e) => e.id} cols={[
          { head: "Quand", className: "whitespace-nowrap", cell: (e) => <>{fmtTime(e.updatedAt)}{e.count > 1 && <span className="block text-xs font-normal text-muted-foreground">depuis {fmtTime(e.at)}</span>}</> },
          { head: "Compte", cell: (e) => <span className="break-all">{name(e.account)}</span> },
          { head: "Programme", cell: (e) => e.program ?? "—" },
          { head: "Code", className: "whitespace-nowrap", cell: (e) => <><Code className={serviceSide(e) ? "bg-destructive/15 text-destructive" : ""}>{e.code}</Code>
            {e.kind !== e.code && <span className="block text-xs text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span>}</> },
          { head: "Fois", num: true, cell: (e) => e.count },
          { head: "Détail", wide: true, className: "min-w-64", cell: (e) => <>{e.execution && <Code className="text-muted-foreground">{e.execution}</Code>}{e.message && <> {e.message}</>}</> },
        ]} />
      )}
    </section>
  );
}

const daysConfig = {
  ok: { label: "Réussies", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--destructive)" },
} satisfies ChartConfig;

function Days({ s }: { s: Snapshot }) {
  if (s.days.length === 0) return null;
  const rows = s.days.map((d) => ({ day: d.day, ok: d.outcomes.ok, failed: failed(d.outcomes), d }));
  const label = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", { day: "numeric", month: "short", timeZone: "UTC" });
  return (
    <>
      <SectionTitle>30 derniers jours (tous comptes)</SectionTitle>
      <Tile className="pb-3">
        <ChartContainer config={daysConfig} className="aspect-auto h-56 w-full" role="img" aria-label="Exécutions par jour">
          <BarChart data={rows} barGap={2} margin={{ left: 0, right: 0, top: 6 }}>
            <CartesianGrid vertical={false} strokeDasharray="4 6" />
            <XAxis dataKey="day" tickLine={false} axisLine={false} tickFormatter={label} minTickGap={24} tickMargin={8} />
            <YAxis tickLine={false} axisLine={false} width={44} tickFormatter={(v: number) => (v >= 1000 ? `${Math.round(v / 1000)}k` : `${v}`)} />
            <ChartTooltip cursor={{ radius: 8 }} content={({ active, payload }) => {
              const r = active ? payload?.[0]?.payload as (typeof rows)[number] | undefined : undefined;
              return r ? <TipCard title={label(r.day)} rows={[
                { label: "Exécutions", value: fmt(r.d.attempts) },
                { label: "Réussies", value: fmt(r.ok), color: "var(--chart-1)" },
                { label: "Échecs", value: fmt(r.failed), color: "var(--destructive)" },
                { label: "CPU", value: fmtDuration(r.d.cpuMs) },
              ]} /> : null;
            }} />
            <RBar dataKey="ok" fill="var(--color-ok)" radius={[8, 8, 8, 8]} isAnimationActive={false} />
            <RBar dataKey="failed" fill="var(--color-failed)" radius={[8, 8, 8, 8]} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
      </Tile>
    </>
  );
}

/** Stockage des comptes, webhooks, replays et exports (funrun récent seulement). */
function Features({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  if (!st && !w && !r && !e) return null;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const webhookRows = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  return (
    <>
      <SectionTitle>Stockage, webhooks, replays, exports</SectionTitle>
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        {st && (st.enabled
          ? <StatTile className="col-span-2 lg:col-span-1" icon={Archive} hue="violet" label="Stockage des comptes" value={`${fmtBytes(st.committedBytes)} / ${fmtBytes(st.diskCapBytes)}`}
              gauge={[st.committedBytes, st.diskCapBytes]} sub={`${fmt(st.accountCount)} compte(s)`} />
          : <StatTile icon={Archive} hue="violet" label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <StatTile icon={Webhook} hue="sky" label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <StatTile className="col-span-2 lg:col-span-1" icon={Repeat} hue="lime" label="Replays en cours" value={`${fmt(r.active)} / ${r.limits.global}`} gauge={[r.active, r.limits.global]}
          sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`} />}
        {e && <StatTile icon={Download} hue="peach" label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </div>
      {st?.enabled && st.accounts.length > 0 && (
        <div className="mt-4">
          <DataList rows={st.accounts} rowKey={(a) => a.account} cols={[
            { head: "Compte", cell: (a) => <span className="break-all">{name(a.account)}</span> },
            { head: "Stockage", num: true, cell: (a) => fmtBytes(a.committedBytes) },
            { head: "Objets", num: true, cell: (a) => fmt(a.objects) },
            { head: "Par espace", wide: true, cell: (a) => <span className="flex flex-wrap gap-1">{Object.entries(a.areas).map(([k, v]) => <Pill key={k} hue="violet" className="py-0.5 text-[0.7rem]">{k} {fmtBytes(v)}</Pill>)}</span> },
          ]} />
        </div>
      )}
      {webhookRows.length > 0 && (
        <div className="mt-4">
          <DataList rows={webhookRows} rowKey={(a) => a.account} cols={[
            { head: "Compte (webhook)", cell: (a) => <span className="break-all">{name(a.account)}</span> },
            { head: "En attente", num: true, cell: (a) => fmt(a.pending) },
            { head: "Échoués", num: true, cell: (a) => <span className={a.failed > 0 ? "font-semibold text-destructive" : ""}>{fmt(a.failed)}</span> },
            { head: "Perdus", num: true, cell: (a) => fmt(a.dropped) },
            { head: "État", cell: (a) => !a.enabled ? <Pill hue="stone">désactivé</Pill> : a.slow ? <Pill hue="peach">lent</Pill> : <Pill hue="lime">normal</Pill> },
          ]} />
        </div>
      )}
      {r && r.accounts.length > 0 && (
        <div className="mt-4">
          <DataList rows={r.accounts} rowKey={(a) => a.account} cols={[
            { head: "Compte (replays)", cell: (a) => <span className="break-all">{name(a.account)}</span> },
            { head: "En cours", num: true, cell: (a) => fmt(a.active) },
            { head: "Lancés aujourd'hui", num: true, cell: (a) => `${fmt(a.startedToday)} / ${fmt(r.limits.perDay)}` },
            { head: "Échoués aujourd'hui", num: true, cell: (a) => <span className={a.failedToday > 0 ? "font-semibold text-destructive" : ""}>{fmt(a.failedToday)}</span> },
          ]} />
        </div>
      )}
      {e && e.top.length > 0 && (
        <div className="mt-4">
          <DataList rows={e.top} rowKey={(a) => a.account} cols={[
            { head: "Compte (exports)", cell: (a) => <span className="break-all">{name(a.account)}</span> },
            { head: "Requêtes", num: true, cell: (a) => fmt(a.requests) },
            { head: "Volume", num: true, cell: (a) => <>{fmtBytes(a.bytes)}{e.limits && <Bar value={a.bytes} max={e.limits.dailyBytes} className="mt-1 ml-auto max-w-28 text-muted-foreground" />}</> },
            { head: "Lecture", num: true, cell: (a) => fmtDuration(a.readMs) },
          ]} />
        </div>
      )}
    </>
  );
}
