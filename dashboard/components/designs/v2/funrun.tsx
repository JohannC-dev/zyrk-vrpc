"use client";
// Mur de supervision funrun : écran phare de la v2.
import { useEffect, useState, type ReactNode } from "react";
import { Bar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import { RefreshCwIcon, TriangleAlertIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { Kbd } from "@/components/ui/kbd";
import { Skeleton } from "@/components/ui/skeleton";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { fmt } from "@/lib/format";
import {
  BUCKET_MS, OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps, refreshBanner, trendSlots,
  type Bucket, type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Dot, Info, Page, Panel, SegMeter, Spark, TableBox, Tile, toneText, type Tone } from "./ui";

type Name = (a?: string) => string;
type Period = "today" | "month";

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const [period, setPeriod] = useState<Period>("today");
  const banner = refreshBanner(refresh, now);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "r" || e.metaKey || e.ctrlKey || e.altKey) return;
      const el = e.target as HTMLElement | null;
      if (el && (el.isContentEditable || ["INPUT", "TEXTAREA", "SELECT"].includes(el.tagName))) return;
      onRefresh();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onRefresh]);
  const live = { tone: (banner.tone === "muted" ? "muted" : banner.tone) as Tone, text: banner.tone === "good" ? "funrun en ligne" : banner.tone === "bad" ? "funrun injoignable" : "chargement" };
  const stale = !!s && banner.tone === "bad";
  return (
    <Page session={session} section="functions" live={live} title="fonctions hébergées (funrun)"
      meta={s && <span className="font-mono">v{s.version.slice(0, 8)} · {s.accountCount} comptes · instantané {fmtTime(s.now)}</span>}>
      <div role="status" className={cn("mb-2 flex flex-wrap items-center gap-x-3 gap-y-1 rounded-[4px] border border-l-2 bg-card px-2.5 py-1.5",
        banner.tone === "good" ? "border-l-success" : banner.tone === "bad" ? "border-l-destructive bg-destructive/5" : "border-l-muted-foreground")}>
        <span className={cn("font-mono text-[13px] font-bold", toneText(banner.tone === "muted" ? "muted" : banner.tone))}>
          {banner.tone === "good" ? "●" : banner.tone === "bad" ? "▲" : "…"}
        </span>
        <span className={cn("min-w-0 font-mono text-[12px]", banner.tone === "bad" && "text-destructive")}>{banner.text}</span>
        <Button size="xs" variant="outline" className="h-6 gap-1.5 rounded-[3px] text-[11.5px]" onClick={onRefresh}>
          <RefreshCwIcon /> Actualiser <Kbd className="h-4 min-w-4 rounded-[2px] border bg-transparent font-mono text-[10px]">R</Kbd>
        </Button>
        <span className="text-[11.5px] text-muted-foreground lg:ml-auto">
          Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d&apos;alerte automatique : un problème n&apos;apparaît qu&apos;ici et dans les logs.
        </span>
      </div>
      {stale && refresh.lastOk != null && (
        <p className="mb-2 flex items-center gap-2 rounded-[4px] border border-destructive/40 bg-destructive/10 px-2.5 py-1.5 font-mono text-[12px] text-destructive">
          <TriangleAlertIcon className="size-3.5 shrink-0" /> Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l&apos;état actuel.
        </p>
      )}
      {!s ? <WallSkeleton /> : (
        <div className={cn("space-y-2 transition-opacity", stale && "opacity-50 grayscale-[40%]")}>
          <Body s={s} now={now} name={name} period={period} setPeriod={setPeriod} />
        </div>
      )}
    </Page>
  );
}

function WallSkeleton() {
  return (
    <div className="space-y-2" aria-busy="true" aria-label="Chargement">
      <div className="grid grid-cols-[repeat(auto-fill,minmax(160px,1fr))] gap-2">{Array.from({ length: 12 }, (_, i) => <Skeleton key={i} className="h-[86px] rounded-[4px]" />)}</div>
      <Skeleton className="h-80 rounded-[4px]" />
    </div>
  );
}

function GroupHead({ children, info, right }: { children: ReactNode; info?: ReactNode; right?: ReactNode }) {
  return (
    <div className="flex items-center gap-2 pt-1">
      <h2 className="v2-label flex items-center gap-1.5 text-foreground/80">{children}{info && <Info>{info}</Info>}</h2>
      <span className="h-px flex-1 bg-border" />
      {right}
    </div>
  );
}

const TILES = "grid grid-cols-2 gap-2 sm:grid-cols-[repeat(auto-fill,minmax(168px,1fr))]";

function Body({ s, now, name, period, setPeriod }: { s: Snapshot; now: number; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const c = s.capacity, cfg = s.config, h = s.health, cg = c.cgroup;
  const live = h.liveIndex;
  const slots = trendSlots(s.trend, s.now);
  const series = (f: (b: Bucket) => number) => slots.map((b) => (b ? f(b) : null));
  const throttle = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  return (
    <>
      <div className="grid gap-2 xl:grid-cols-[minmax(0,1fr)_minmax(0,2.2fr)]">
        <div className="space-y-2">
          <GroupHead>Santé</GroupHead>
          <div className="grid grid-cols-2 gap-2">
            <Tile label="Version" value={<code className="text-[15px]">{s.version.slice(0, 12)}</code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
            <Tile label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : "good"}
              sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
            <Tile label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"}
              tone={h.probe == null ? "warn" : h.probe.ok ? "good" : "bad"} sub={h.probe?.message} />
            <Tile label="Index des heures ouvertes" tone={!live.enabled ? "warn" : live.running ? "good" : "bad"}
              value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
              sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
          </div>
        </div>
        <div className="space-y-2">
          <GroupHead info="Valeurs instantanées ; les mini-courbes montrent le maximum par tranche de 5 min sur 24 h.">Capacité en direct</GroupHead>
          <div className={TILES}>
            <Tile label="Sandboxes (comptes)" value={c.sandboxes} unit={`/ ${cfg.maxSandboxes}`} meter={[c.sandboxes, cfg.maxSandboxes]}
              sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} spark={<Spark data={series((b) => b.maxSandboxes)} max={cfg.maxSandboxes} />} />
            <Tile label="Exécutions en cours" value={c.running} unit={`/ ${cfg.maxRunning}`} meter={[c.running, cfg.maxRunning]}
              sub={`${c.runningAccounts} compte(s)`} spark={<Spark data={series((b) => b.maxRunning)} max={cfg.maxRunning} />} />
            <Tile label="En attente d'autres jobs" value={c.waiting} unit={`/ ${cfg.maxWaiting}`} meter={[c.waiting, cfg.maxWaiting]} />
            <Tile label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`}
              spark={<Spark data={series((b) => b.maxReady)} color="var(--warning)" />} />
            {cg && <Tile label="Mémoire du conteneur" value={fmtBytes(cg.memoryBytes)} unit={`/ ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
              meter={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
            {cg && <Tile label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
            {cg && cg.pids != null && <Tile label="Processus" value={cg.pids} unit={`/ ${cg.pidsMax ?? "∞"}`} meter={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
            {throttle != null && <Tile label="CPU freiné" value={`${(throttle * 100).toFixed(1)} %`} tone={throttle > 0.05 ? "warn" : undefined}
              sub="du temps CPU, depuis le démarrage du conteneur" />}
            <Tile label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
          </div>
          {!cg && <p className="font-mono text-[11.5px] text-muted-foreground">Mémoire du conteneur non disponible (cgroup illisible).</p>}
        </div>
      </div>

      <div className="grid gap-2 xl:grid-cols-[minmax(0,3fr)_minmax(0,1fr)]">
        <Trend s={s} slots={slots} now={now} />
        <div className="flex min-w-0 flex-col gap-2">
          <Totals s={s} />
          <Restarts s={s} />
        </div>
      </div>

      <Accounts s={s} name={name} period={period} setPeriod={setPeriod} />

      <div className="grid gap-2 xl:grid-cols-[minmax(0,1.25fr)_minmax(0,1fr)]">
        <Sandboxes s={s} name={name} />
        <Days s={s} />
      </div>

      <GroupHead info="Journaux de problèmes : rouge = côté service (mémoire, sandbox, panne interne), ambre = code des utilisateurs.">Problèmes</GroupHead>
      <div className="grid gap-2 xl:grid-cols-3">
        <Problems title="Échecs dus au service" tone="bad" entries={s.serviceFailures ?? []} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." />
        <Problems title="Échecs récents des programmes" tone="warn" entries={s.failures} name={name} empty="Aucun échec récent." />
        <Problems title="Incidents du service" tone="bad" entries={s.incidents} name={name} empty="Aucun incident récent." />
      </div>

      <Features s={s} name={name} />
      <ConfigLimits s={s} />
    </>
  );
}

// ---------- 24 h ----------

const trendConfig: ChartConfig = {
  done: { label: "Exécutions terminées", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--chart-2)" },
  refused: { label: "Refus (file pleine)", color: "var(--chart-3)" },
  gap: { label: "funrun ne tournait pas", color: "var(--v2-gap)" },
};
const hhmm = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });
type Slot = { t: number; b: Bucket | null; done: number; failed: number; refused: number; gap: number };

function Trend({ s, slots, now }: { s: Snapshot; slots: (Bucket | null)[]; now: number }) {
  const end = s.now - (s.now % BUCKET_MS);
  const peak = Math.max(1, ...slots.map((b) => (b ? b.ok + b.cancelled + b.failed + b.refused : 0)));
  const rows: Slot[] = slots.map((b, i) => ({
    t: end - (slots.length - 1 - i) * BUCKET_MS, b,
    done: b ? b.ok + b.cancelled : 0, failed: b?.failed ?? 0, refused: b?.refused ?? 0, gap: b ? 0 : peak,
  }));
  const ticks = rows.filter((r) => r.t % (3 * 3_600_000) === 0).map((r) => r.t);
  const holes = gaps(slots, s.now);
  const last = slots.at(-1);
  return (
    <Panel title="Dernières 24 heures · tranches de 5 min"
      info="Par tranche de 5 min : exécutions terminées (cyan), échecs (rouge), refus pour file pleine (ambre). Une colonne vide grisée = funrun ne tournait pas."
      right={<Legend items={[["bg-chart-1", "exécutions"], ["bg-chart-2", "échecs"], ["bg-chart-3", "refus"], ["bg-[var(--v2-gap)]", "absent"]]} />}>
      <div className="px-1 pt-2">
        <ChartContainer config={trendConfig} className="aspect-auto h-[240px] w-full" role="img" aria-label="Exécutions par tranche de 5 minutes">
          <BarChart data={rows} margin={{ top: 4, right: 6, bottom: 0, left: 0 }} barCategoryGap={0} barGap={0}>
            <CartesianGrid vertical={false} stroke="var(--v2-grid)" />
            <XAxis dataKey="t" ticks={ticks} tickFormatter={hhmm} tickLine={false} axisLine={false} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} />
            <YAxis width={32} tickLine={false} axisLine={false} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} allowDecimals={false} />
            <ChartTooltip cursor={{ fill: "var(--accent)", opacity: 0.6 }} content={<SlotTip />} />
            <Bar dataKey="done" stackId="a" fill="var(--color-done)" isAnimationActive={false} />
            <Bar dataKey="failed" stackId="a" fill="var(--color-failed)" isAnimationActive={false} />
            <Bar dataKey="refused" stackId="a" fill="var(--color-refused)" isAnimationActive={false} />
            <Bar dataKey="gap" stackId="a" fill="var(--color-gap)" fillOpacity={0.7} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
      </div>
      <div className="space-y-1 px-2.5 pb-2 pl-[42px]">
        <Strip label="File d'attente prête (maximum par tranche)" rows={rows} value={(b) => b.maxReady} tone="bg-warning"
          title={(r) => `${fmtTime(r.t)} : file max ${r.b!.maxReady}`} />
        <Strip label="Exécutions en cours (maximum)" rows={rows} value={(b) => b.maxRunning} tone="bg-primary"
          title={(r) => `${fmtTime(r.t)} : ${r.b!.maxRunning} en cours au plus`} />
      </div>
      <div className="space-y-0.5 border-t px-2.5 py-1.5 font-mono text-[11.5px]">
        {last ? (
          <p className="text-muted-foreground"><span className="text-primary">›</span> Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</p>
        ) : <p className="text-muted-foreground"><span className="text-primary">›</span> Tranche en cours : aucun enregistrement.</p>}
        {holes.map((g) => (
          <p key={g.from} className="text-destructive">
            <span className="mr-2 rounded-[2px] bg-destructive/15 px-1">TROU</span>
            {fmtTime(g.from)} → {g.to > now ? "maintenant" : fmtTime(g.to)} ({fmtDuration(g.to - g.from)})
          </p>
        ))}
        {holes.length === 0 && <p className="text-success">Aucun trou dans l&apos;enregistrement.</p>}
      </div>
    </Panel>
  );
}

function Strip({ label, rows, value, tone, title }: { label: string; rows: Slot[]; value: (b: Bucket) => number; tone: string; title: (r: Slot) => string }) {
  const peak = Math.max(1, ...rows.map((r) => (r.b ? value(r.b) : 0)));
  return (
    <div>
      <div className="mb-0.5 flex justify-between text-[10.5px] text-muted-foreground"><span className="v2-label">{label}</span><span className="font-mono">max {peak}</span></div>
      <div className="flex h-4 w-full overflow-hidden rounded-[2px]" role="img" aria-label={label}>
        {rows.map((r, i) => {
          if (!r.b) return <span key={i} className="flex-1 bg-[var(--v2-gap)]" title="aucun enregistrement" />;
          const v = value(r.b);
          return <span key={i} className={cn("flex-1", v ? tone : "bg-muted")} style={v ? { opacity: 0.15 + 0.85 * (v / peak) } : undefined} title={title(r)} />;
        })}
      </div>
    </div>
  );
}

function SlotTip({ active, payload }: { active?: boolean; payload?: { payload: Slot }[] }) {
  const r = active && payload?.[0]?.payload;
  if (!r) return null;
  const b = r.b;
  return (
    <div className="rounded-[4px] border bg-popover px-2 py-1.5 font-mono text-[11.5px] text-popover-foreground shadow-lg">
      <div className="mb-1 text-muted-foreground">{fmtTime(r.t)}</div>
      {!b ? <div>aucun enregistrement</div> : (
        <div className="grid grid-cols-[auto_auto] gap-x-4">
          <span>exécutions</span><b className="text-right font-medium">{b.attempts}</b>
          <span className="text-destructive">échecs</span><b className="text-right font-medium">{b.failed}</b>
          <span className="pl-2 text-muted-foreground">dont service</span><b className="text-right font-medium">{b.serviceFailed}</b>
          <span className="text-warning">refus</span><b className="text-right font-medium">{b.refused}</b>
          <span>file max</span><b className="text-right font-medium">{b.maxReady}</b>
        </div>
      )}
    </div>
  );
}

function Legend({ items }: { items: [string, string][] }) {
  return <>{items.map(([c, l]) => <span key={l} className="flex items-center gap-1"><span className={cn("size-2 rounded-[1px]", c)} />{l}</span>)}</>;
}

/** Totaux par cause (tuiles de droite). */
function Totals({ s }: { s: Snapshot }) {
  const t = s.totals;
  const total = OUTCOMES.reduce((n, k) => n + (t[k] ?? 0), 0);
  const f = failed(t);
  const incidents = Object.entries(s.incidentCounts ?? {});
  return (
    <Panel title="Totaux" info="Totaux par cause renvoyés par funrun, et compteurs d'incidents du service.">
      <div className="space-y-1 p-2.5 font-mono text-[12px]">
        <div className="flex justify-between"><span className="text-muted-foreground">exécutions</span><b className="font-medium">{fmt(total)}</b></div>
        <div className="flex justify-between"><span className="text-success">réussies</span><b className="font-medium">{fmt(t.ok)}</b></div>
        <div className="flex justify-between"><span className="text-destructive">échecs</span><b className="font-medium">{fmt(f)}</b></div>
        <div className="flex h-1.5 w-full gap-px overflow-hidden rounded-[1px]">
          {OUTCOMES.filter((k) => t[k]).map((k) => (
            <span key={k} title={`${OUTCOME_LABELS[k]} : ${fmt(t[k])}`} style={{ flexGrow: t[k] }}
              className={k === "ok" ? "bg-success" : SERVICE_OUTCOMES.includes(k) ? "bg-destructive" : k === "refused" || k === "cancelled" ? "bg-muted-foreground/40" : "bg-warning"} />
          ))}
        </div>
        <Causes o={t} />
        {incidents.length > 0 && (
          <div className="border-t pt-1">
            {incidents.map(([k, v]) => <div key={k} className="flex justify-between"><span className="text-muted-foreground">{k}</span><b className="font-medium text-destructive">{fmt(v)}</b></div>)}
          </div>
        )}
      </div>
    </Panel>
  );
}

function Restarts({ s }: { s: Snapshot }) {
  const downs = downtimes(s.starts);
  if (downs.length === 0) return null;
  return (
    <Panel title="Redémarrages" right={<span className="font-mono">{downs.length}</span>}>
      <ul className="divide-y font-mono text-[11.5px]">
        {downs.map((d) => (
          <li key={d.to} className="space-y-0.5 px-2.5 py-1.5">
            <div className="flex items-center gap-1.5">
              <Dot tone={d.clean ? "muted" : "bad"} />
              <span className={d.clean ? "text-muted-foreground" : "text-destructive"}>{d.clean ? "arrêt normal (déploiement, redémarrage)" : "arrêt brutal (crash, mémoire, machine)"}</span>
            </div>
            <div className="text-muted-foreground">{fmtTime(d.from)} → {fmtTime(d.to)} <span className="text-foreground">({fmtDuration(d.to - d.from)})</span></div>
            <div><code>{d.previousVersion.slice(0, 8)}</code>{d.version !== d.previousVersion && <> → <code className="text-primary">{d.version.slice(0, 8)}</code></>}</div>
          </li>
        ))}
      </ul>
    </Panel>
  );
}

// ---------- Comptes ----------

const causeTone = (k: OutcomeName) => (SERVICE_OUTCOMES.includes(k) ? "text-destructive" : k === "refused" || k === "cancelled" ? "text-muted-foreground" : "text-warning");

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]);
  if (!parts.length) return <span className="text-muted-foreground">—</span>;
  return (
    <span className="flex flex-col text-[11px] leading-[1.35]">
      {parts.map((k) => <span key={k} className={cn("whitespace-nowrap", causeTone(k))}>{OUTCOME_LABELS[k]} : {fmt(o[k])}</span>)}
    </span>
  );
}

function UsageCells({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  return (
    <>
      <td className="n">{fmt(u.attempts)}</td>
      <td className="n text-success">{fmt(u.outcomes.ok)}</td>
      <td className={cn("n", f ? "text-destructive" : "text-muted-foreground")}>{fmt(f)}</td>
      <td className="font-mono"><Causes o={u.outcomes} /></td>
      <td className="n">{fmtDuration(u.cpuMs)}</td>
      <td className="n">{fmtDuration(u.readMs)}<div className="text-[11px] text-muted-foreground">{fmtBytes(u.readBytes)}</div></td>
      <td className="n">{fmtBytes(u.outputBytes)}</td>
    </>
  );
}

function Accounts({ s, name, period, setPeriod }: { s: Snapshot; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <Panel title="Comptes"
      right={<>
        <span>{s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.</span>
        <ToggleGroup type="single" value={period} onValueChange={(v) => v && setPeriod(v as Period)} variant="outline" size="sm" spacing={0} aria-label="Période">
          <ToggleGroupItem value="today" className="h-6 rounded-none px-2 font-mono text-[11px] first:rounded-l-[3px] data-[state=on]:bg-primary data-[state=on]:text-primary-foreground">aujourd&apos;hui (UTC)</ToggleGroupItem>
          <ToggleGroupItem value="month" className="h-6 rounded-none px-2 font-mono text-[11px] last:rounded-r-[3px] data-[state=on]:bg-primary data-[state=on]:text-primary-foreground">30 derniers jours</ToggleGroupItem>
        </ToggleGroup>
      </>}>
      {s.accounts.length === 0 ? <p className="p-3 text-muted-foreground">Aucune activité.</p> : (
        <TableBox className="max-h-[520px]">
          <table className="v2-table min-w-[1120px]">
            <thead><tr><th>Compte</th><th className="n">En cours</th><th className="n">File</th><th>Sandbox</th>
              <th className="n">Exécutions</th><th className="n">OK</th><th className="n">Échecs</th><th>Causes</th>
              <th className="n">CPU</th><th className="n">Lecture</th><th className="n">Sorties</th></tr></thead>
            <tbody>
              {s.accounts.map((a) => (
                <tr key={a.account}>
                  <td className="max-w-[240px] truncate font-mono" title={name(a.account)}>{name(a.account)}</td>
                  <td className="n">{a.running}{a.waiting ? <div className="text-[11px] text-muted-foreground">+{a.waiting} attendent</div> : null}</td>
                  <td className="n">{fmt(a.queued)}</td>
                  <td className="w-[170px]">{a.sandbox ? (
                    <div className="space-y-0.5 font-mono text-[11.5px]">
                      <div className="whitespace-nowrap">{fmtBytes(a.sandbox.rssBytes)} <span className="text-muted-foreground">/ {fmtBytes(cap)}</span></div>
                      <SegMeter value={a.sandbox.rssBytes} max={cap} segments={16} label="Mémoire de la sandbox" />
                      <div className="text-[11px] text-muted-foreground">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</div>
                    </div>
                  ) : <span className="text-muted-foreground">—</span>}</td>
                  <UsageCells u={a[period]} />
                </tr>
              ))}
              {o && (
                <tr className="text-muted-foreground">
                  <td className="italic">{o.accounts} autres comptes</td><td className="n">{o.running}</td><td className="n">{fmt(o.queued)}</td>
                  <td className="font-mono text-[11.5px]">{o.sandboxes} sandbox(es)</td>
                  <UsageCells u={o[period]} />
                </tr>
              )}
            </tbody>
          </table>
        </TableBox>
      )}
    </Panel>
  );
}

function Sandboxes({ s, name }: { s: Snapshot; name: Name }) {
  if (s.sandboxes.length === 0) return <Panel title="Sandboxes vivantes"><p className="p-3 text-muted-foreground">Aucune sandbox vivante.</p></Panel>;
  const cap = s.config.sandboxRssBytes;
  return (
    <Panel title="Sandboxes vivantes" right={<span className="font-mono">{s.sandboxes.length}</span>}>
      <TableBox>
        <table className="v2-table min-w-[600px]">
          <thead><tr><th>Compte</th><th className="n">PID</th><th className="n">Mémoire</th><th className="n">Actives</th><th className="n">Inactive depuis</th><th className="n" title="Programmes chargés">Prog. chargés</th><th>Démarrée</th></tr></thead>
          <tbody>
            {s.sandboxes.map((b) => (
              <tr key={b.pid}>
                <td className="max-w-[200px] truncate font-mono" title={name(b.account)}>
                  <span className="mr-1.5 inline-block align-middle"><Dot tone={b.active ? "good" : "muted"} live={!!b.active} /></span>{name(b.account)}
                </td>
                <td className="n text-muted-foreground">{b.pid}</td>
                <td className={cn("n", b.rssBytes > cap * 0.8 && "text-destructive")}>{fmtBytes(b.rssBytes)}</td>
                <td className="n">{b.active}</td>
                <td className="n">{b.active ? "—" : fmtDuration(b.idleMs)}</td>
                <td className="n">{b.bundles}</td>
                <td className="whitespace-nowrap font-mono text-[11.5px] text-muted-foreground">{fmtTime(b.startedAt)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </TableBox>
    </Panel>
  );
}

// ---------- Journaux ----------

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);
const logTime = (ms: number) => new Date(ms).toLocaleString("fr-FR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit" });

function Problems({ title, tone, entries, name, empty }: { title: string; tone: Tone; entries: Entry[]; name: Name; empty: string }) {
  return (
    <Panel title={<><Dot tone={entries.length ? tone : "good"} />{title}</>} right={<span className="font-mono">{entries.length}</span>}>
      {entries.length === 0 ? <p className="px-2.5 py-3 font-mono text-[11.5px] text-success">✓ {empty}</p> : (
        <ol className="max-h-[360px] divide-y divide-border/60 overflow-auto bg-background/40 font-mono text-[11.5px] leading-[1.45]" aria-label={title}>
          {entries.map((e) => (
            <li key={e.id} className="px-2.5 py-1.5 hover:bg-accent/50">
              <div className="flex flex-wrap items-baseline gap-x-2">
                <time className="text-muted-foreground" dateTime={new Date(e.updatedAt).toISOString()} title={fmtTime(e.updatedAt)}>{logTime(e.updatedAt)}</time>
                <span className={cn("rounded-[2px] px-1 font-bold", serviceSide(e) ? "bg-destructive/15 text-destructive" : "bg-warning/15 text-warning")}>{e.code}</span>
                {e.kind !== e.code && <span className="text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span>}
                {e.count > 1 && <span className="ml-auto text-foreground" title={`depuis ${fmtTime(e.at)}`}>×{e.count}</span>}
              </div>
              {(e.account || e.program || e.execution) && (
                <div className="truncate text-muted-foreground">
                  <span className="text-primary">{name(e.account)}</span>
                  {" · "}{e.program ?? "—"}
                  {e.execution && <> · <span>{e.execution}</span></>}
                </div>
              )}
              {e.message && <div className="break-words text-foreground/90">{e.message}</div>}
              {e.count > 1 && <div className="text-[10.5px] text-muted-foreground">depuis {fmtTime(e.at)}</div>}
            </li>
          ))}
        </ol>
      )}
    </Panel>
  );
}

// ---------- 30 jours ----------

const daysConfig: ChartConfig = {
  ok: { label: "Réussies", color: "var(--chart-1)" },
  failed: { label: "Échecs", color: "var(--chart-2)" },
};
type DayRow = { day: string; ok: number; failed: number; attempts: number; cpuMs: number };

function Days({ s }: { s: Snapshot }) {
  if (s.days.length === 0) return <Panel title="30 derniers jours (tous comptes)"><p className="p-3 text-muted-foreground">Pas encore d&apos;historique.</p></Panel>;
  const rows: DayRow[] = s.days.map((d) => ({ day: d.day, ok: d.outcomes.ok, failed: failed(d.outcomes), attempts: d.attempts, cpuMs: d.cpuMs }));
  const total = rows.reduce((n, r) => n + r.attempts, 0);
  return (
    <Panel title="30 derniers jours (tous comptes)" right={<><Legend items={[["bg-chart-1", "réussies"], ["bg-chart-2", "échecs"]]} /><span className="font-mono text-foreground">{fmt(total)}</span></>}>
      <div className="px-1 pt-2">
        <ChartContainer config={daysConfig} className="aspect-auto h-[200px] w-full" role="img" aria-label="Exécutions par jour">
          <BarChart data={rows} margin={{ top: 4, right: 6, bottom: 0, left: 0 }} barCategoryGap={2}>
            <CartesianGrid vertical={false} stroke="var(--v2-grid)" />
            <XAxis dataKey="day" tickFormatter={(d: string) => d.slice(8, 10) + "/" + d.slice(5, 7)} tickLine={false} axisLine={false} minTickGap={20} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} />
            <YAxis width={36} tickLine={false} axisLine={false} tickFormatter={(n: number) => (n >= 1000 ? `${Math.round(n / 1000)}k` : `${n}`)} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} />
            <ChartTooltip cursor={{ fill: "var(--accent)", opacity: 0.6 }} content={<DayTip />} />
            <Bar dataKey="ok" stackId="a" fill="var(--color-ok)" isAnimationActive={false} />
            <Bar dataKey="failed" stackId="a" fill="var(--color-failed)" isAnimationActive={false} radius={[1, 1, 0, 0]} />
          </BarChart>
        </ChartContainer>
      </div>
    </Panel>
  );
}

function DayTip({ active, payload }: { active?: boolean; payload?: { payload: DayRow }[] }) {
  const r = active && payload?.[0]?.payload;
  if (!r) return null;
  return (
    <div className="rounded-[4px] border bg-popover px-2 py-1.5 font-mono text-[11.5px] text-popover-foreground shadow-lg">
      <div className="mb-1 text-muted-foreground">{r.day}</div>
      <div className="grid grid-cols-[auto_auto] gap-x-4">
        <span>exécutions</span><b className="text-right font-medium">{fmt(r.attempts)}</b>
        <span className="text-destructive">échecs</span><b className="text-right font-medium">{fmt(r.failed)}</b>
        <span>CPU</span><b className="text-right font-medium">{fmtDuration(r.cpuMs)}</b>
      </div>
    </div>
  );
}

// ---------- Stockage, webhooks, replays, exports ----------

function Features({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  if (!st && !w && !r && !e) return null;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const pendingW = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  return (
    <>
      <GroupHead>Stockage, webhooks, replays, exports</GroupHead>
      <div className="grid grid-cols-2 gap-2 lg:grid-cols-4">
        {st && (st.enabled
          ? <Tile label="Stockage des comptes" value={fmtBytes(st.committedBytes)} unit={`/ ${fmtBytes(st.diskCapBytes)}`} meter={[st.committedBytes, st.diskCapBytes]}
              sub={`${fmt(st.accountCount)} compte(s) · registre ${fmtBytes(st.ledgerBytes)}`} />
          : <Tile label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <Tile label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <Tile label="Replays en cours" value={fmt(r.active)} unit={`/ ${r.limits.global}`} meter={[r.active, r.limits.global]}
          sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`}
          info={`Par compte : ${r.limits.concurrent} en même temps, ${r.limits.perDay} par jour ; par replay : CPU ${fmtDuration(r.limits.cpuMs)}, lecture ${fmtBytes(r.limits.readBytes)}, ${fmt(r.limits.maxDeliveries)} livraisons au plus.`} />}
        {e && <Tile label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </div>
      <div className="grid gap-2 lg:grid-cols-2">
        {st?.enabled && st.accounts.length > 0 && (
          <Panel title="Stockage par compte" right={st.otherAccounts ? <span>+{st.otherAccounts} autres comptes</span> : undefined}>
            <TableBox>
              <table className="v2-table min-w-[480px]">
                <thead><tr><th>Compte</th><th className="n">Stockage</th><th className="n">Objets</th><th>Par espace</th></tr></thead>
                <tbody>
                  {st.accounts.map((a) => (
                    <tr key={a.account}>
                      <td className="max-w-[200px] truncate font-mono" title={name(a.account)}>{name(a.account)}</td>
                      <td className="n">{fmtBytes(a.committedBytes)}</td>
                      <td className="n">{fmt(a.objects)}</td>
                      <td className="font-mono text-[11px] text-muted-foreground">{Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ")}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </TableBox>
          </Panel>
        )}
        {w && pendingW.length > 0 && (
          <Panel title="Webhooks en retard ou en échec">
            <TableBox>
              <table className="v2-table min-w-[480px]">
                <thead><tr><th>Compte (webhook)</th><th className="n">En attente</th><th className="n">Échoués</th><th className="n">Perdus</th><th>État</th></tr></thead>
                <tbody>
                  {pendingW.map((a) => (
                    <tr key={a.account}>
                      <td className="max-w-[200px] truncate font-mono" title={name(a.account)}>{name(a.account)}</td>
                      <td className="n">{fmt(a.pending)}{a.oldestPendingAgeMs != null && <div className="text-[11px] text-muted-foreground">{fmtDuration(a.oldestPendingAgeMs)}</div>}</td>
                      <td className={cn("n", a.failed > 0 && "text-destructive")}>{fmt(a.failed)}</td>
                      <td className="n">{fmt(a.dropped)}</td>
                      <td>{!a.enabled ? <span className="text-muted-foreground">désactivé</span> : a.slow ? <span className="text-warning">lent</span> : <span className="text-success">normal</span>}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </TableBox>
          </Panel>
        )}
        {r && r.accounts.length > 0 && (
          <Panel title="Replays par compte">
            <TableBox>
              <table className="v2-table min-w-[400px]">
                <thead><tr><th>Compte</th><th className="n">En cours</th><th className="n">Lancés aujourd&apos;hui</th><th className="n">Échoués aujourd&apos;hui</th></tr></thead>
                <tbody>
                  {r.accounts.map((a) => (
                    <tr key={a.account}>
                      <td className="max-w-[200px] truncate font-mono" title={name(a.account)}>{name(a.account)}</td>
                      <td className="n">{a.active} <span className="text-muted-foreground">/ {r.limits.concurrent}</span></td>
                      <td className="n">{a.startedToday} <span className="text-muted-foreground">/ {r.limits.perDay}</span></td>
                      <td className={cn("n", a.failedToday > 0 && "text-destructive")}>{a.failedToday}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </TableBox>
          </Panel>
        )}
        {e && e.top.length > 0 && (
          <Panel title="Plus gros exports aujourd'hui" right={<span className="font-mono">{e.accounts} compte(s) · lecture {fmtDuration(e.readMs)}</span>}>
            <TableBox>
              <table className="v2-table min-w-[440px]">
                <thead><tr><th>Compte</th><th className="n">Requêtes</th><th className="n">Volume</th><th className="w-[120px]">Budget</th><th className="n">Lecture</th></tr></thead>
                <tbody>
                  {e.top.map((a) => (
                    <tr key={a.account}>
                      <td className="max-w-[200px] truncate font-mono" title={name(a.account)}>{name(a.account)}</td>
                      <td className="n">{fmt(a.requests)}</td>
                      <td className="n">{fmtBytes(a.bytes)}</td>
                      <td className="align-middle">{e.limits ? <SegMeter value={a.bytes} max={e.limits.dailyBytes} segments={12} label="Budget d'export" /> : "—"}</td>
                      <td className="n">{fmtDuration(a.readMs)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </TableBox>
          </Panel>
        )}
      </div>
    </>
  );
}

// ---------- Limites ----------

function ConfigLimits({ s }: { s: Snapshot }) {
  const cfg = s.config;
  const groups: [string, [string, string][]][] = [
    ["Par exécution", [["CPU", `${fmt(cfg.execCpuMs)} ms`], ["lecture", `${fmt(cfg.execReadMs)} ms`], ["durée", `${fmt(cfg.execWallMs)} ms`], ["tas", fmtBytes(cfg.execHeapBytes)]]],
    ["Par workflow", [["CPU", `${fmt(cfg.workflowCpuMs)} ms`], ["lecture", `${fmt(cfg.workflowReadMs)} ms`], ["lecture (volume)", fmtBytes(cfg.workflowReadBytes)]]],
    ["Par compte", [["en parallèle", `${cfg.accountParallel}`], ["en file", fmt(cfg.accountQueued)], ["mémoire", fmtBytes(cfg.sandboxRssBytes)], ["arrêt après inactivité", fmtDuration(cfg.sandboxIdleMs)]]],
    ["Global", [["sandboxes", `${cfg.maxSandboxes}`], ["exécutions", `${cfg.maxRunning}`], ["en attente", `${cfg.maxWaiting}`]]],
  ];
  return (
    <Panel title="Limites configurées">
      <div className="grid gap-px bg-border sm:grid-cols-2 xl:grid-cols-4">
        {groups.map(([g, kv]) => (
          <dl key={g} className="bg-card px-2.5 py-2 font-mono text-[12px]">
            <dt className="v2-label mb-1">{g}</dt>
            {kv.map(([k, v]) => (
              <dd key={k} className="flex justify-between gap-2"><span className="text-muted-foreground">{k}</span><span className="tabular-nums">{v}</span></dd>
            ))}
          </dl>
        ))}
      </div>
    </Panel>
  );
}
