"use client";
// Admin funrun : bandeau d'état + chiffres clés, puis sections (maître, avec pastilles
// de gravité) et contenu de la section choisie (détail).
import { useState, type ReactNode } from "react";
import {
  ActivityIcon, AlertOctagonIcon, BugIcon, CalendarDaysIcon, CpuIcon, DatabaseIcon, GaugeIcon, HeartPulseIcon, PowerIcon, RefreshCwIcon,
  ServerCrashIcon, SettingsIcon, BoxesIcon, UsersIcon, type LucideIcon,
} from "lucide-react";
import { fmt } from "@/lib/format";
import {
  OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, BUCKET_MS, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps, refreshBanner, trendSlots,
  type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { Kbd } from "@/components/ui/kbd";
import { Skeleton } from "@/components/ui/skeleton";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { AppShell, useHotkey, type Cmd } from "./shell";
import { Code, DetailSheet, Dot, Figure, FigureRow, Hint, MasterList, Meter, Panel, TableBox, TONE_TEXT, useIsMobile, type Tone } from "./ui";
import { Legend, SmoothChart, TipBox, dayLabel } from "./charts";

type Period = "today" | "month";
type Name = (a?: string) => string;
type Sec = { id: string; label: string; icon: LucideIcon; tone: Tone; badge?: ReactNode; description?: ReactNode; render: () => ReactNode };

const C_OK = "var(--chart-1)";
const C_FAIL = "var(--chart-5)";
const C_REFUSED = "var(--chart-4)";
const pct = (a: number, b: number) => (b > 0 ? a / b : 0);
const ratioTone = (r: number): Tone => (r > 0.9 ? "bad" : r > 0.7 ? "warn" : "good");
const worst = (...t: Tone[]): Tone => (t.includes("bad") ? "bad" : t.includes("warn") ? "warn" : t.includes("good") ? "good" : "muted");
const hhmm = (ms: number) => new Date(ms).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const banner = refreshBanner(refresh, now);
  const [period, setPeriod] = useState<Period>("today");
  const [selected, setSelected] = useState<string | undefined>();
  const [sheet, setSheet] = useState(false);
  const mobile = useIsMobile();
  useHotkey("r", onRefresh);

  const sections = s ? buildSections(s, now, name, period, setPeriod) : [];
  const current = sections.find((x) => x.id === selected) ?? sections[0];
  const stale = banner.tone === "bad";
  const commands: Cmd[] = [
    { id: "refresh", group: "Actions", label: "Actualiser", icon: RefreshCwIcon, shortcut: "R", run: onRefresh },
    { id: "period-today", group: "Actions", label: "Comptes : aujourd'hui (UTC)", icon: UsersIcon, run: () => { setPeriod("today"); setSelected("accounts"); } },
    { id: "period-month", group: "Actions", label: "Comptes : 30 derniers jours", icon: UsersIcon, run: () => { setPeriod("month"); setSelected("accounts"); } },
    ...sections.map((x): Cmd => ({ id: `sec-${x.id}`, group: "Sections", label: x.label, icon: x.icon, run: () => { setSelected(x.id); if (mobile) setSheet(true); } })),
  ];

  const toneText = banner.tone === "good" ? "text-success" : banner.tone === "bad" ? "text-destructive" : "text-muted-foreground";
  const sectionBody = current && (
    <div className={cn("flex flex-col gap-4 transition-opacity", stale && "opacity-50")}>
      {current.description && <p className="text-sm text-pretty text-muted-foreground">{current.description}</p>}
      {current.render()}
    </div>
  );

  return (
    <AppShell session={session} section="functions" title="Fonctions hébergées (funrun)" commands={commands}
      actions={<Button size="sm" variant="outline" onClick={onRefresh} className="hidden sm:inline-flex"><RefreshCwIcon /> Actualiser <Kbd>R</Kbd></Button>}>
      {/* Bandeau d'état */}
      <div role="status" className={cn("v6-glass flex flex-wrap items-center gap-x-4 gap-y-2 rounded-xl px-4 py-3", stale && "border-destructive/50 bg-destructive/8")}>
        <span className={cn("flex min-w-0 items-center gap-2.5 text-sm font-semibold", toneText)}>
          {banner.tone === "muted" ? <span className="size-2 animate-pulse rounded-full bg-muted-foreground" /> : <Dot tone={banner.tone === "good" ? "good" : "bad"} className={banner.tone === "good" ? "animate-pulse" : ""} />}
          <span className="min-w-0 break-words">{banner.text}</span>
        </span>
        <span className="flex-1 basis-72 text-xs text-muted-foreground">
          Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les logs.
        </span>
        <Button size="sm" variant={stale ? "default" : "outline"} onClick={onRefresh} className="sm:hidden"><RefreshCwIcon /> Actualiser</Button>
      </div>
      {s && stale && refresh.lastOk != null && (
        <p className="flex items-center gap-2 rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm font-medium text-destructive">
          <AlertOctagonIcon className="size-4 shrink-0" /> Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l'état actuel.
        </p>
      )}

      {!s ? (
        <div className="grid gap-4 lg:grid-cols-[300px_1fr]">
          <div className="v6-glass flex flex-col gap-2 rounded-xl p-3">{Array.from({ length: 8 }, (_, i) => <Skeleton key={i} className="h-10 w-full" />)}</div>
          <div className="v6-glass rounded-xl p-4"><Skeleton className="h-64 w-full" /></div>
        </div>
      ) : (
        <>
          <Summary s={s} stale={stale} />
          <div className="grid items-start gap-4 lg:grid-cols-[minmax(240px,270px)_1fr]">
            <Panel className="lg:sticky lg:top-20" bodyClassName="p-2" title="Sections" icon={<GaugeIcon />} description="Gravité : pastille colorée">
              <MasterList label="Sections" items={sections} getId={(x) => x.id} selected={current?.id} onSelect={setSelected}
                onOpen={() => { if (mobile) setSheet(true); }} itemClassName="py-2"
                render={(x) => (
                  <>
                    <x.icon className="size-4 shrink-0 text-muted-foreground group-aria-selected/item:text-primary" />
                    <span className="min-w-0 flex-1 truncate font-medium">{x.label}</span>
                    {x.badge != null && <span className={cn("font-mono text-[11px] tabular-nums", TONE_TEXT[x.tone === "good" ? "muted" : x.tone])}>{x.badge}</span>}
                    <Dot tone={x.tone} />
                  </>
                )} />
              <div className="mt-1 hidden items-center justify-between border-t border-[var(--v6-glass-border)] px-2 pt-2 pb-1 text-[11px] text-muted-foreground lg:flex">
                <span className="flex items-center gap-1"><Kbd>↑</Kbd><Kbd>↓</Kbd> sections</span>
                <span className="flex items-center gap-1"><Kbd>R</Kbd> actualiser</span>
              </div>
            </Panel>
            <div className="hidden min-w-0 lg:block">
              {current && (
                <Panel title={current.label} icon={<current.icon />} actions={<Dot tone={current.tone} />}>
                  {sectionBody}
                </Panel>
              )}
            </div>
          </div>
          {current && <DetailSheet open={sheet && mobile} onOpenChange={setSheet} title={current.label} description="Fonctions hébergées (funrun)">{sectionBody}</DetailSheet>}
        </>
      )}
    </AppShell>
  );
}

/** En-tête : chiffres clés en ligne. */
function Summary({ s, stale }: { s: Snapshot; stale: boolean }) {
  const c = s.capacity, cfg = s.config;
  const slots = trendSlots(s.trend, s.now);
  const fails = slots.reduce((n, b) => n + (b?.failed ?? 0), 0);
  const runs = slots.reduce((n, b) => n + (b?.attempts ?? 0), 0);
  return (
    <div className={cn("v6-glass rounded-xl px-4 py-3", stale && "opacity-50")}>
      <FigureRow>
        <Figure label="Version" value={<span className="font-mono text-base">{s.version.slice(0, 12)}</span>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <Figure label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined} />
        <Figure label="Exécutions en cours" value={<>{c.running} <span className="text-sm font-medium text-muted-foreground">/ {cfg.maxRunning}</span></>} tone={ratioTone(pct(c.running, cfg.maxRunning)) === "good" ? undefined : ratioTone(pct(c.running, cfg.maxRunning))} />
        <Figure label="File d'attente" value={fmt(c.queued)} />
        <Figure label="Exécutions 24 h" value={fmt(runs)} sub={<span className={fails ? "text-destructive" : undefined}>{fmt(fails)} échecs</span>} />
      </FigureRow>
    </div>
  );
}

/** Cellule de grille de chiffres (sections). */
function Cell({ label, value, sub, tone, meter, hint }: { label: string; value: ReactNode; sub?: ReactNode; tone?: Tone; meter?: [number, number]; hint?: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-1 border-t border-l p-3">
      <span className="flex items-center gap-1 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">
        {tone && tone !== "muted" && <Dot tone={tone} className="size-1.5" />}{label}{hint && <Hint>{hint}</Hint>}
      </span>
      <span className={cn("font-heading text-base font-bold break-words tabular-nums", tone && tone !== "good" && TONE_TEXT[tone])}>{value}</span>
      {meter && <Meter value={meter[0]} max={meter[1]} label={label} />}
      {sub && <span className="text-xs break-words text-muted-foreground">{sub}</span>}
    </div>
  );
}
function Cells({ children, cols = "sm:grid-cols-2 xl:grid-cols-3" }: { children: ReactNode; cols?: string }) {
  return (
    <div className="overflow-hidden rounded-lg border bg-card/60 dark:bg-card/30">
      <div className={cn("-mt-px -ml-px grid grid-cols-1", cols)}>{children}</div>
    </div>
  );
}
const Muted = ({ children }: { children: ReactNode }) => <p className="text-sm text-muted-foreground">{children}</p>;

function buildSections(s: Snapshot, now: number, name: Name, period: Period, setPeriod: (p: Period) => void): Sec[] {
  const c = s.capacity, cfg = s.config, h = s.health, cg = c.cgroup, live = h.liveIndex;
  const probeTone: Tone = h.probe == null ? "warn" : h.probe.ok ? "good" : "bad";
  const liveTone: Tone = !live.enabled ? "warn" : live.running ? "good" : "bad";
  const throttle = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  const slots = trendSlots(s.trend, s.now);
  const holes = gaps(slots, s.now);
  const downs = downtimes(s.starts);
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const svc = s.serviceFailures ?? [];
  const out: (Sec | false)[] = [
    {
      id: "health", label: "Santé", icon: HeartPulseIcon,
      tone: worst(probeTone, liveTone, s.uptimeMs < 600_000 || h.stopping ? "warn" : "good"),
      render: () => (
        <Cells cols="sm:grid-cols-2">
          <Cell label="Version" value={<Code>{s.version.slice(0, 12)}</Code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
          <Cell label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
            sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
          <Cell label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"} tone={probeTone}
            sub={h.probe && <>{h.probe.message} · {fmtTime(h.probe.at)}</>} />
          <Cell label="Index des heures ouvertes" tone={liveTone} value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
            sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
        </Cells>
      ),
    },
    {
      id: "capacity", label: "Capacité en direct", icon: CpuIcon,
      tone: worst(ratioTone(pct(c.sandboxes, cfg.maxSandboxes)), ratioTone(pct(c.running, cfg.maxRunning)), ratioTone(pct(c.waiting, cfg.maxWaiting)),
        cg?.memoryMaxBytes ? ratioTone(pct(cg.memoryBytes ?? 0, cg.memoryMaxBytes)) : "good", cg?.oomKills ? "warn" : "good", throttle != null && throttle > 0.05 ? "warn" : "good"),
      badge: `${c.running}/${cfg.maxRunning}`,
      render: () => (
        <>
          <Cells>
            <Cell label="Sandboxes (comptes)" value={`${c.sandboxes} / ${cfg.maxSandboxes}`} meter={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
            <Cell label="Exécutions en cours" value={`${c.running} / ${cfg.maxRunning}`} meter={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
            <Cell label="En attente d'autres jobs" value={`${c.waiting} / ${cfg.maxWaiting}`} meter={[c.waiting, cfg.maxWaiting]} />
            <Cell label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
            {cg && <Cell label="Mémoire du conteneur" value={`${fmtBytes(cg.memoryBytes)} / ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
              meter={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
            {cg && <Cell label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
            {cg && cg.pids != null && <Cell label="Processus" value={`${cg.pids} / ${cg.pidsMax ?? "∞"}`} meter={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
            {throttle != null && <Cell label="CPU freiné" value={`${(throttle * 100).toFixed(1)} %`} tone={throttle > 0.05 ? "warn" : undefined} sub="du temps CPU, depuis le démarrage du conteneur" />}
            <Cell label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
          </Cells>
          {!cg && <Muted>Mémoire du conteneur non disponible (cgroup illisible).</Muted>}
        </>
      ),
    },
    {
      id: "trend", label: "Dernières 24 heures", icon: ActivityIcon, tone: holes.length ? "warn" : "good",
      badge: holes.length ? `${holes.length} trou(s)` : undefined,
      description: "Par tranche de 5 min : exécutions terminées, échecs, refus pour file pleine. Une zone grisée = funrun ne tournait pas.",
      render: () => <Trend s={s} now={now} />,
    },
    downs.length > 0 && {
      id: "restarts", label: "Redémarrages", icon: PowerIcon, tone: downs.some((d) => !d.clean) ? "bad" : "muted", badge: downs.length,
      render: () => (
        <TableBox>
          <Table>
            <TableHeader><TableRow><TableHead>Arrêt</TableHead><TableHead>Reprise</TableHead><TableHead className="text-right">Interruption</TableHead><TableHead>Type</TableHead><TableHead>Version</TableHead></TableRow></TableHeader>
            <TableBody>
              {downs.map((d) => (
                <TableRow key={d.to}>
                  <TableCell className="whitespace-nowrap">{fmtTime(d.from)}</TableCell>
                  <TableCell className="whitespace-nowrap">{fmtTime(d.to)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmtDuration(d.to - d.from)}</TableCell>
                  <TableCell><span className={cn("flex items-center gap-2", d.clean ? "text-muted-foreground" : "text-destructive")}><Dot tone={d.clean ? "muted" : "bad"} />{d.clean ? "arrêt normal (déploiement, redémarrage)" : "arrêt brutal (crash, mémoire, machine)"}</span></TableCell>
                  <TableCell className="whitespace-nowrap"><Code>{d.previousVersion.slice(0, 8)}</Code>{d.version !== d.previousVersion && <> → <Code>{d.version.slice(0, 8)}</Code></>}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </TableBox>
      ),
    },
    {
      id: "accounts", label: "Comptes", icon: UsersIcon, tone: "muted", badge: s.accountCount,
      render: () => <Accounts s={s} name={name} period={period} setPeriod={setPeriod} />,
    },
    s.sandboxes.length > 0 && {
      id: "sandboxes", label: "Sandboxes vivantes", icon: BoxesIcon, badge: s.sandboxes.length,
      tone: s.sandboxes.some((b) => b.rssBytes > cfg.sandboxRssBytes * 0.8) ? "warn" : "good",
      render: () => (
        <TableBox>
          <Table>
            <TableHeader><TableRow><TableHead>Compte</TableHead><TableHead className="text-right">Mémoire</TableHead><TableHead className="text-right">Actives</TableHead><TableHead className="text-right">Inactive depuis</TableHead><TableHead className="text-right">Programmes chargés</TableHead><TableHead>Démarrée</TableHead></TableRow></TableHeader>
            <TableBody>
              {s.sandboxes.map((b) => (
                <TableRow key={b.pid}>
                  <TableCell className="font-medium">{name(b.account)}<span className="block font-mono text-[11px] text-muted-foreground">pid {b.pid}</span></TableCell>
                  <TableCell className={cn("text-right tabular-nums", b.rssBytes > cfg.sandboxRssBytes * 0.8 && "text-destructive")}>
                    {fmtBytes(b.rssBytes)}<Meter value={b.rssBytes} max={cfg.sandboxRssBytes} className="mt-1 ml-auto w-20" />
                  </TableCell>
                  <TableCell className="text-right tabular-nums">{b.active}</TableCell>
                  <TableCell className="text-right tabular-nums">{b.active ? "—" : fmtDuration(b.idleMs)}</TableCell>
                  <TableCell className="text-right tabular-nums">{b.bundles}</TableCell>
                  <TableCell className="whitespace-nowrap">{fmtTime(b.startedAt)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </TableBox>
      ),
    },
    {
      id: "service", label: "Échecs dus au service", icon: ServerCrashIcon, tone: svc.length ? "bad" : "good", badge: svc.length,
      description: "Mémoire, sandbox, panne interne : causes qui viennent du service plutôt que du code des utilisateurs.",
      render: () => <Problems entries={svc} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." />,
    },
    {
      id: "failures", label: "Échecs récents des programmes", icon: BugIcon, tone: s.failures.length ? "warn" : "good", badge: s.failures.length,
      render: () => <Problems entries={s.failures} name={name} empty="Aucun échec récent." />,
    },
    {
      id: "incidents", label: "Incidents du service", icon: AlertOctagonIcon, tone: s.incidents.length ? "bad" : "good", badge: s.incidents.length,
      render: () => <Problems entries={s.incidents} name={name} empty="Aucun incident récent." />,
    },
    s.days.length > 0 && {
      id: "days", label: "30 derniers jours", icon: CalendarDaysIcon, tone: "muted",
      description: "Tous comptes : exécutions réussies et échecs par jour.",
      render: () => <Days s={s} />,
    },
    !!(st || w || r || e) && {
      id: "features", label: "Stockage, webhooks, replays, exports", icon: DatabaseIcon,
      tone: worst(st && !st.enabled ? "warn" : st?.enabled ? ratioTone(pct(st.committedBytes, st.diskCapBytes)) : "good",
        w && (w.failed > 0 || w.slowAccounts > 0) ? "warn" : "good", exportShare != null && exportShare > 0.8 ? "warn" : "good"),
      render: () => <Features s={s} name={name} />,
    },
    {
      id: "limits", label: "Limites configurées", icon: SettingsIcon, tone: "muted",
      render: () => (
        <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
          {[
            { title: "Par exécution", rows: [["CPU", `${fmt(cfg.execCpuMs)} ms`], ["Lecture", `${fmt(cfg.execReadMs)} ms`], ["Durée", `${fmt(cfg.execWallMs)} ms`], ["Tas", fmtBytes(cfg.execHeapBytes)]] },
            { title: "Par workflow", rows: [["CPU", `${fmt(cfg.workflowCpuMs)} ms`], ["Lecture", `${fmt(cfg.workflowReadMs)} ms`], ["Volume lu", fmtBytes(cfg.workflowReadBytes)]] },
            { title: "Par compte", rows: [["En parallèle", fmt(cfg.accountParallel)], ["En file", fmt(cfg.accountQueued)], ["Mémoire", fmtBytes(cfg.sandboxRssBytes)], ["Arrêt après inactivité", fmtDuration(cfg.sandboxIdleMs)]] },
            { title: "Globales", rows: [["Sandboxes", fmt(cfg.maxSandboxes)], ["Exécutions", fmt(cfg.maxRunning)], ["En attente", fmt(cfg.maxWaiting)]] },
          ].map((g) => (
            <dl key={g.title} className="rounded-lg border bg-background/40 p-3 text-sm">
              <dt className="mb-2 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">{g.title}</dt>
              {g.rows.map(([k, v]) => (
                <div key={k} className="flex justify-between gap-3 border-t border-dashed py-1 first-of-type:border-t-0">
                  <dd className="text-muted-foreground">{k}</dd><dd className="font-mono tabular-nums">{v}</dd>
                </div>
              ))}
            </dl>
          ))}
        </div>
      ),
    },
  ];
  return out.filter((x): x is Sec => !!x);
}

function Trend({ s, now }: { s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const end = s.now - (s.now % BUCKET_MS);
  const data = slots.map((b, i) => {
    const t = end - (slots.length - 1 - i) * BUCKET_MS;
    return b
      ? { t, done: b.ok + b.cancelled, failed: b.failed, refused: b.refused, queue: b.maxReady, b }
      : { t, done: null, failed: null, refused: null, queue: null, b: null };
  });
  const holes = gaps(slots, s.now);
  const lastT = data.at(-1)!.t;
  const bands = holes.map((g) => ({ from: g.from, to: Math.min(g.to, lastT) }));
  const last = slots.at(-1);
  const tip = (r: (typeof data)[number]) => r.b ? (
    <TipBox title={fmtTime(r.t)} rows={[
      { label: "Exécutions", value: fmt(r.b.attempts) },
      { label: "Terminées", value: fmt(r.b.ok + r.b.cancelled), color: C_OK },
      { label: "Échecs", value: fmt(r.b.failed), color: C_FAIL, tone: r.b.failed ? "text-destructive" : undefined },
      { label: "dont dus au service", value: fmt(r.b.serviceFailed) },
      { label: "Refus (file pleine)", value: fmt(r.b.refused), color: C_REFUSED },
      { label: "File max", value: fmt(r.b.maxReady) },
      { label: "En cours au plus", value: fmt(r.b.maxRunning) },
    ]} />
  ) : <TipBox title={fmtTime(r.t)} rows={[{ label: "aucun enregistrement", value: "—" }]} />;
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Legend items={[{ label: "Terminées", color: C_OK }, { label: "Échecs", color: C_FAIL }, { label: "Refus (file pleine)", color: C_REFUSED }]} />
        {last && <span className="text-xs text-muted-foreground tabular-nums">Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</span>}
      </div>
      <SmoothChart id="trend" ariaLabel="Exécutions par tranche de 5 minutes" data={data} x="t" height={240} bands={bands}
        tickFormatter={(v) => hhmm(Number(v))} tip={tip}
        series={[{ key: "done", label: "Terminées", color: C_OK }, { key: "failed", label: "Échecs", color: C_FAIL }, { key: "refused", label: "Refus", color: C_REFUSED }]} />
      <div>
        <p className="mb-1 text-xs font-semibold text-muted-foreground">File d'attente prête (maximum par tranche)</p>
        <SmoothChart id="queue" ariaLabel="File d'attente" data={data} x="t" height={110} bands={bands} tickFormatter={(v) => hhmm(Number(v))} tip={tip}
          series={[{ key: "queue", label: "File max", color: C_REFUSED }]} />
      </div>
      {holes.length > 0 && (
        <div className="rounded-lg border border-destructive/40 bg-destructive/8 px-3 py-2 text-sm text-destructive">
          <p className="font-semibold">Trous dans l'enregistrement</p>
          <ul className="mt-1 flex flex-col gap-0.5 tabular-nums">
            {holes.map((g) => <li key={g.from}>{fmtTime(g.from)} → {g.to > now ? "maintenant" : fmtTime(g.to)} ({fmtDuration(g.to - g.from)})</li>)}
          </ul>
        </div>
      )}
    </>
  );
}

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]);
  if (!parts.length) return <span className="text-muted-foreground">—</span>;
  return (
    <span className="flex flex-col gap-0.5 text-[12px] leading-snug">
      {parts.map((k) => {
        const tone: Tone = SERVICE_OUTCOMES.includes(k) ? "bad" : k === "refused" || k === "cancelled" ? "muted" : "warn";
        return <span key={k} className={cn("flex items-center gap-1.5 whitespace-nowrap", TONE_TEXT[tone])}><Dot tone={tone} className="size-1.5" />{OUTCOME_LABELS[k]} : {fmt(o[k])}</span>;
      })}
    </span>
  );
}

function UsageCells({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  return (
    <>
      <TableCell className="text-right tabular-nums">{fmt(u.attempts)}</TableCell>
      <TableCell className="text-right tabular-nums text-success">{fmt(u.outcomes.ok)}</TableCell>
      <TableCell className={cn("text-right tabular-nums", f ? "text-destructive" : "text-muted-foreground")}>{fmt(f)}</TableCell>
      <TableCell><Causes o={u.outcomes} /></TableCell>
      <TableCell className="text-right tabular-nums whitespace-nowrap">{fmtDuration(u.cpuMs)}</TableCell>
      <TableCell className="text-right tabular-nums whitespace-nowrap">{fmtDuration(u.readMs)}<span className="block text-[11px] text-muted-foreground">{fmtBytes(u.readBytes)}</span></TableCell>
      <TableCell className="text-right tabular-nums whitespace-nowrap">{fmtBytes(u.outputBytes)}</TableCell>
    </>
  );
}

function Accounts({ s, name, period, setPeriod }: { s: Snapshot; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <>
      <div className="flex flex-wrap items-center gap-3">
        <ToggleGroup type="single" variant="outline" size="sm" value={period} onValueChange={(v) => { if (v) setPeriod(v as Period); }} aria-label="Période">
          <ToggleGroupItem value="today">aujourd'hui (UTC)</ToggleGroupItem>
          <ToggleGroupItem value="month">30 derniers jours</ToggleGroupItem>
        </ToggleGroup>
        <span className="text-xs text-muted-foreground">{s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.</span>
      </div>
      {s.accounts.length === 0 ? <Muted>Aucune activité.</Muted> : (
        <TableBox>
          <Table>
            <TableHeader><TableRow>
              <TableHead>Compte</TableHead><TableHead className="text-right">En cours</TableHead><TableHead className="text-right">File</TableHead><TableHead>Sandbox</TableHead>
              <TableHead className="text-right">Exécutions</TableHead><TableHead className="text-right">OK</TableHead><TableHead className="text-right">Échecs</TableHead><TableHead>Causes</TableHead>
              <TableHead className="text-right">CPU</TableHead><TableHead className="text-right">Lecture</TableHead><TableHead className="text-right">Sorties</TableHead>
            </TableRow></TableHeader>
            <TableBody>
              {s.accounts.map((a) => (
                <TableRow key={a.account} className="align-top">
                  <TableCell className="max-w-44 truncate font-medium">{name(a.account)}</TableCell>
                  <TableCell className="text-right tabular-nums">{a.running}{a.waiting ? <span className="block text-[11px] whitespace-nowrap text-muted-foreground">+{a.waiting} attendent</span> : null}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.queued)}</TableCell>
                  <TableCell className="min-w-36 whitespace-nowrap">
                    {a.sandbox ? (
                      <>
                        <span className="font-mono text-xs">{fmtBytes(a.sandbox.rssBytes)} / {fmtBytes(cap)}</span>
                        <Meter value={a.sandbox.rssBytes} max={cap} className="my-1" />
                        <span className="text-[11px] text-muted-foreground">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</span>
                      </>
                    ) : <span className="text-muted-foreground">—</span>}
                  </TableCell>
                  <UsageCells u={a[period]} />
                </TableRow>
              ))}
              {o && (
                <TableRow className="align-top text-muted-foreground">
                  <TableCell className="italic">{o.accounts} autres comptes</TableCell>
                  <TableCell className="text-right tabular-nums">{o.running}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(o.queued)}</TableCell>
                  <TableCell>{o.sandboxes} sandbox(es)</TableCell>
                  <UsageCells u={o[period]} />
                </TableRow>
              )}
            </TableBody>
          </Table>
        </TableBox>
      )}
    </>
  );
}

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function Problems({ entries, name, empty }: { entries: Entry[]; name: Name; empty: string }) {
  if (entries.length === 0) return <p className="flex items-center gap-2 rounded-lg border border-dashed px-3 py-4 text-sm text-muted-foreground"><Dot tone="good" /> {empty}</p>;
  return (
    <TableBox>
      <Table>
        <TableHeader><TableRow><TableHead>Quand</TableHead><TableHead>Compte</TableHead><TableHead>Programme</TableHead><TableHead>Code</TableHead><TableHead className="text-right">Fois</TableHead><TableHead>Détail</TableHead></TableRow></TableHeader>
        <TableBody>
          {entries.map((e) => (
            <TableRow key={e.id} className="align-top">
              <TableCell className="whitespace-nowrap">{fmtTime(e.updatedAt)}{e.count > 1 && <span className="block text-[11px] text-muted-foreground">depuis {fmtTime(e.at)}</span>}</TableCell>
              <TableCell className="max-w-48 truncate">{name(e.account)}</TableCell>
              <TableCell className="font-mono text-xs">{e.program ?? "—"}</TableCell>
              <TableCell className="whitespace-nowrap">
                <Code className={serviceSide(e) ? "bg-destructive/10 text-destructive" : ""}>{e.code}</Code>
                {e.kind !== e.code && <span className="block text-[11px] text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span>}
              </TableCell>
              <TableCell className="text-right tabular-nums">{e.count}</TableCell>
              <TableCell className="min-w-64 whitespace-normal">{e.execution && <Code className="text-muted-foreground">{e.execution}</Code>}{e.message && <> {e.message}</>}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </TableBox>
  );
}

function Days({ s }: { s: Snapshot }) {
  const data = s.days.map((d) => ({ day: d.day, ok: d.outcomes.ok, failed: failed(d.outcomes), d }));
  return (
    <>
      <Legend items={[{ label: "Réussies", color: C_OK }, { label: "Échecs", color: C_FAIL }]} />
      <SmoothChart id="days" ariaLabel="Exécutions par jour" data={data} x="day" height={240} tickFormatter={(v) => dayLabel(String(v))}
        series={[{ key: "ok", label: "Réussies", color: C_OK }, { key: "failed", label: "Échecs", color: C_FAIL }]}
        tip={(r) => (
          <TipBox title={dayLabel(r.day, true)} rows={[
            { label: "Exécutions", value: fmt(r.d.attempts) },
            { label: "Réussies", value: fmt(r.ok), color: C_OK },
            { label: "Échecs", value: fmt(r.failed), color: C_FAIL, tone: r.failed ? "text-destructive" : undefined },
            { label: "CPU", value: fmtDuration(r.d.cpuMs) },
          ]} />
        )} />
    </>
  );
}

function Features({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const hooks = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  return (
    <>
      <Cells cols="sm:grid-cols-2">
        {st && (st.enabled
          ? <Cell label="Stockage des comptes" value={`${fmtBytes(st.committedBytes)} / ${fmtBytes(st.diskCapBytes)}`} meter={[st.committedBytes, st.diskCapBytes]}
              sub={`${fmt(st.accountCount)} compte(s) · registre ${fmtBytes(st.ledgerBytes)}`} />
          : <Cell label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <Cell label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <Cell label="Replays en cours" value={`${fmt(r.active)} / ${r.limits.global}`} meter={[r.active, r.limits.global]} sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`} />}
        {e && <Cell label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </Cells>
      {st?.enabled && st.accounts.length > 0 && (
        <Sub title="Stockage par compte">
          <Table>
            <TableHeader><TableRow><TableHead>Compte</TableHead><TableHead className="text-right">Stockage</TableHead><TableHead className="text-right">Objets</TableHead><TableHead>Par espace</TableHead></TableRow></TableHeader>
            <TableBody>
              {st.accounts.map((a) => (
                <TableRow key={a.account}>
                  <TableCell className="font-medium">{name(a.account)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmtBytes(a.committedBytes)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.objects)}</TableCell>
                  <TableCell className="text-xs text-muted-foreground">{Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ")}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Sub>
      )}
      {hooks.length > 0 && (
        <Sub title="Webhooks">
          <Table>
            <TableHeader><TableRow><TableHead>Compte (webhook)</TableHead><TableHead className="text-right">En attente</TableHead><TableHead className="text-right">Échoués</TableHead><TableHead className="text-right">Perdus</TableHead><TableHead>État</TableHead></TableRow></TableHeader>
            <TableBody>
              {hooks.map((a) => (
                <TableRow key={a.account}>
                  <TableCell className="font-medium">{name(a.account)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.pending)}</TableCell>
                  <TableCell className={cn("text-right tabular-nums", a.failed > 0 && "text-destructive")}>{fmt(a.failed)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.dropped)}</TableCell>
                  <TableCell><span className="flex items-center gap-1.5"><Dot tone={!a.enabled ? "muted" : a.slow ? "warn" : "good"} />{!a.enabled ? "désactivé" : a.slow ? "lent" : "normal"}</span></TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Sub>
      )}
      {r && r.accounts.length > 0 && (
        <Sub title={`Replays (limites : ${r.limits.concurrent} simultanés, ${r.limits.perDay} par jour et par compte)`}>
          <Table>
            <TableHeader><TableRow><TableHead>Compte</TableHead><TableHead className="text-right">En cours</TableHead><TableHead className="text-right">Lancés aujourd'hui</TableHead><TableHead className="text-right">Échoués aujourd'hui</TableHead></TableRow></TableHeader>
            <TableBody>
              {r.accounts.map((a) => (
                <TableRow key={a.account}>
                  <TableCell className="font-medium">{name(a.account)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.active)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.startedToday)}</TableCell>
                  <TableCell className={cn("text-right tabular-nums", a.failedToday > 0 && "text-destructive")}>{fmt(a.failedToday)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Sub>
      )}
      {e && e.top.length > 0 && (
        <Sub title="Exports (comptes les plus gros)">
          <Table>
            <TableHeader><TableRow><TableHead>Compte</TableHead><TableHead className="text-right">Requêtes</TableHead><TableHead className="text-right">Volume</TableHead><TableHead className="text-right">Lecture</TableHead></TableRow></TableHeader>
            <TableBody>
              {e.top.map((a) => (
                <TableRow key={a.account}>
                  <TableCell className="font-medium">{name(a.account)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(a.requests)}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmtBytes(a.bytes)}{e.limits && <Meter value={a.bytes} max={e.limits.dailyBytes} className="mt-1 ml-auto w-20" />}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmtDuration(a.readMs)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Sub>
      )}
    </>
  );
}

function Sub({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div>
      <h3 className="mb-1 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">{title}</h3>
      <TableBox>{children}</TableBox>
    </div>
  );
}
