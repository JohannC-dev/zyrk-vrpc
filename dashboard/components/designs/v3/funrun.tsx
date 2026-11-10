"use client";
// Bulletin de santé de funrun : une phrase de synthèse, puis des sections
// numérotées ; le détail technique est replié dans des accordéons.
import { useState, type ReactNode } from "react";
import { RefreshCwIcon } from "lucide-react";
import { Accordion, AccordionContent, AccordionItem, AccordionTrigger } from "@/components/ui/accordion";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { fmt } from "@/lib/format";
import {
  OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps, refreshBanner, trendSlots,
  type Account, type Bucket, type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Columns, Swatch, type Col } from "./chart";
import { DataTable, Fact, Facts, Gauge, Headline, LinkTabs, Note, Page, Section, Subhead, TONE_TEXT, type Tone } from "./ui";

type Name = (account?: string) => string;
type Period = "today" | "month";

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const [period, setPeriod] = useState<Period>("today");
  const banner = refreshBanner(refresh, now);
  const stale = banner.tone === "bad";
  const points = s ? watchList(s) : [];
  const title = stale ? "funrun ne répond pas." : !s ? "En attente de funrun…" : points.length === 0 ? "Tout va bien." : <>Tout tourne, avec {points.length} point{points.length > 1 ? "s" : ""} à surveiller.</>;
  return (
    <Page session={session} section="functions" wide>
      <Headline kicker="Administration · fonctions hébergées (funrun) · bulletin de santé"
        title={<span className={cn(stale && "text-destructive")}>{title}</span>}
        lede={s && !stale ? <>Version <code className="font-mono text-base">{s.version.slice(0, 12)}</code>, en marche depuis {fmtDuration(s.uptimeMs)}.
          En ce moment : {s.capacity.running} exécution{s.capacity.running > 1 ? "s" : ""} en cours, {fmt(s.capacity.queued)} en file, {s.capacity.sandboxes} sandboxes ouvertes.</> : undefined} />

      <div role="status" className={cn("flex flex-col gap-3 border-y-[3px] border-double py-4 sm:flex-row sm:items-start sm:justify-between",
        stale ? "border-destructive" : "border-(--v3-rule)")}>
        <div className="min-w-0">
          <p className={cn("flex items-start gap-2 font-medium", TONE_TEXT[banner.tone])}>
            <span aria-hidden className="mt-2 size-2 shrink-0 rounded-full bg-current" />
            <span className="break-words">{banner.text}</span>
          </p>
          <p className="mt-1 text-sm text-muted-foreground">Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les logs.</p>
        </div>
        <Button variant="outline" onClick={onRefresh} className="shrink-0 self-start"><RefreshCwIcon /> Actualiser</Button>
      </div>

      {points.length > 0 && !stale && (
        <div className="mt-8">
          <Subhead>À surveiller</Subhead>
          <ul className="space-y-2">
            {points.map((p, i) => (
              <li key={i} className="flex gap-3 text-[17px]"><span aria-hidden className={cn("mt-2.5 size-1.5 shrink-0 rounded-full", p.tone === "bad" ? "bg-destructive" : "bg-warning")} />{p.text}</li>
            ))}
          </ul>
        </div>
      )}

      {s && stale && refresh.lastOk != null && (
        <Note tone="bad" className="mt-8" title="Ces chiffres ne sont pas l'état actuel.">
          Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l'état actuel.
        </Note>
      )}
      {!s && (
        <div className="mt-12 space-y-4" aria-busy="true"><Skeleton className="h-8 w-1/3" /><Skeleton className="h-24 w-full" /><Skeleton className="h-24 w-full" /></div>
      )}
      {s && (
        <div className={cn("mt-14", stale && "opacity-50")}>
          <Body s={s} now={now} name={name} period={period} setPeriod={setPeriod} />
        </div>
      )}
    </Page>
  );
}

/** Points d'attention déduits de l'instantané, pour la synthèse. */
function watchList(s: Snapshot): { tone: "warn" | "bad"; text: ReactNode }[] {
  const out: { tone: "warn" | "bad"; text: ReactNode }[] = [];
  const h = s.health, c = s.capacity, cfg = s.config, cg = c.cgroup;
  if (h.stopping) out.push({ tone: "warn", text: "funrun est en cours d'arrêt." });
  if (h.probe == null) out.push({ tone: "warn", text: "Le contrôle d'isolation n'a pas encore été fait." });
  else if (!h.probe.ok) out.push({ tone: "bad", text: <>Le contrôle d'isolation a échoué : {h.probe.message}</> });
  if (!h.liveIndex.enabled) out.push({ tone: "warn", text: "L'index des heures ouvertes est désactivé." });
  else if (!h.liveIndex.running) out.push({ tone: "bad", text: "L'index des heures ouvertes est arrêté." });
  if (s.uptimeMs < 600_000) out.push({ tone: "warn", text: <>funrun a redémarré il y a {fmtDuration(s.uptimeMs)}.</> });
  if (cg?.oomKills) out.push({ tone: "bad", text: <>{fmt(cg.oomKills)} processus tué{cg.oomKills > 1 ? "s" : ""} par manque de mémoire depuis la création du conteneur.</> });
  const svc = (s.serviceFailures ?? []).reduce((n, e) => n + e.count, 0);
  if (svc) out.push({ tone: "bad", text: <>{fmt(svc)} échec{svc > 1 ? "s" : ""} récent{svc > 1 ? "s" : ""} dû{svc > 1 ? "s" : ""} au service (mémoire, sandbox, panne interne).</> });
  if (s.incidents.length) out.push({ tone: "warn", text: <>{s.incidents.length} incident{s.incidents.length > 1 ? "s" : ""} du service enregistré{s.incidents.length > 1 ? "s" : ""}.</> });
  const holes = gaps(trendSlots(s.trend, s.now), s.now);
  if (holes.length) out.push({ tone: "warn", text: <>{holes.length} trou{holes.length > 1 ? "s" : ""} dans l'enregistrement des dernières 24 heures ({fmtDuration(holes.reduce((n, g) => n + g.to - g.from, 0))} au total).</> });
  if (cg?.memoryMaxBytes && (cg.memoryBytes ?? 0) / cg.memoryMaxBytes > 0.9) out.push({ tone: "bad", text: "La mémoire du conteneur dépasse 90 %." });
  if (c.sandboxes / Math.max(1, cfg.maxSandboxes) > 0.9) out.push({ tone: "warn", text: "Presque toutes les sandboxes sont occupées." });
  if (c.running / Math.max(1, cfg.maxRunning) > 0.9) out.push({ tone: "warn", text: "Le nombre d'exécutions simultanées approche de la limite." });
  if (cg?.cpuUsageUs && (cg.cpuThrottledUs ?? 0) / cg.cpuUsageUs > 0.05) out.push({ tone: "warn", text: <>Le CPU est freiné {(((cg.cpuThrottledUs ?? 0) / cg.cpuUsageUs) * 100).toFixed(1)} % du temps.</> });
  if (s.webhooks && (s.webhooks.failed > 0 || s.webhooks.slowAccounts > 0)) out.push({ tone: "warn", text: <>Webhooks : {fmt(s.webhooks.failed)} en échec, {fmt(s.webhooks.slowAccounts)} compte(s) lent(s).</> });
  return out;
}

function Body({ s, now, name, period, setPeriod }: { s: Snapshot; now: number; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const sections: { key: string; render: (n: number) => ReactNode }[] = [
    { key: "health", render: (n) => <Health n={n} s={s} /> },
    { key: "capacity", render: (n) => <Capacity n={n} s={s} /> },
    { key: "trend", render: (n) => <Trend n={n} s={s} now={now} /> },
    ...(downtimes(s.starts).length ? [{ key: "restarts", render: (n: number) => <Restarts n={n} s={s} /> }] : []),
    { key: "accounts", render: (n) => <Accounts n={n} s={s} name={name} period={period} setPeriod={setPeriod} /> },
    ...(s.sandboxes.length ? [{ key: "sandboxes", render: (n: number) => <Sandboxes n={n} s={s} name={name} /> }] : []),
    { key: "problems", render: (n) => <Problems n={n} s={s} name={name} /> },
    ...(s.days.length ? [{ key: "days", render: (n: number) => <Days n={n} s={s} /> }] : []),
    ...(s.storage || s.webhooks || s.replays || s.exports ? [{ key: "features", render: (n: number) => <Features n={n} s={s} name={name} /> }] : []),
    { key: "limits", render: (n) => <Configured n={n} s={s} /> },
  ];
  return <>{sections.map((x, i) => <div key={x.key}>{x.render(i + 1)}</div>)}</>;
}

/** Libellé avec explication au survol. */
function Hint({ children, tip }: { children: ReactNode; tip: ReactNode }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild><span tabIndex={0} className="cursor-help underline decoration-dotted decoration-current/40 underline-offset-4">{children}</span></TooltipTrigger>
      <TooltipContent className="max-w-xs">{tip}</TooltipContent>
    </Tooltip>
  );
}

function Health({ n, s }: { n: number; s: Snapshot }) {
  const h = s.health, live = h.liveIndex;
  const probeTone: Tone = h.probe == null ? "warn" : h.probe.ok ? "good" : "bad";
  return (
    <Section n={n} title="Santé" intro="Le service lui-même : quelle version tourne, depuis quand, et si ses protections fonctionnent.">
      <Facts cols={2}>
        <Fact label="Version" value={<code className="font-mono text-2xl">{s.version.slice(0, 12)}</code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <Fact label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
          sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
        <Fact label={<Hint tip="Vérifie qu'une sandbox ne peut accéder ni au réseau, ni aux fichiers, ni aux autres processus.">Contrôle d'isolation</Hint>}
          value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"} tone={probeTone} sub={h.probe?.message} />
        <Fact label="Index des heures ouvertes" tone={!live.enabled ? "warn" : live.running ? "good" : "bad"}
          value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
          sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
      </Facts>
    </Section>
  );
}

function Capacity({ n, s }: { n: number; s: Snapshot }) {
  const c = s.capacity, cfg = s.config, cg = c.cgroup;
  const throttle = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  return (
    <Section n={n} title="Capacité en direct" intro="Ce qui est occupé en ce moment, rapporté aux limites configurées.">
      <Facts cols={3}>
        <Fact label="Sandboxes (comptes)" value={`${c.sandboxes} / ${cfg.maxSandboxes}`} gauge={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
        <Fact label="Exécutions en cours" value={`${c.running} / ${cfg.maxRunning}`} gauge={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
        <Fact label="En attente d'autres jobs" value={`${c.waiting} / ${cfg.maxWaiting}`} gauge={[c.waiting, cfg.maxWaiting]} />
        <Fact label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
        {cg && <Fact label="Mémoire du conteneur" value={`${fmtBytes(cg.memoryBytes)} / ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
          gauge={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
        {cg && <Fact label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
        {cg && cg.pids != null && <Fact label="Processus" value={`${cg.pids} / ${cg.pidsMax ?? "∞"}`} gauge={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
        {throttle != null && <Fact label="CPU freiné" value={`${(throttle * 100).toFixed(1)} %`} tone={throttle > 0.05 ? "warn" : undefined} sub="du temps CPU, depuis le démarrage du conteneur" />}
        <Fact label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
      </Facts>
      {!cg && <p className="mt-6 text-muted-foreground italic">Mémoire du conteneur non disponible (cgroup illisible).</p>}
    </Section>
  );
}

const hourLabel = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });

function Trend({ n, s, now }: { n: number; s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const peak = Math.max(1, ...slots.map((b) => (b ? b.ok + b.cancelled + b.failed + b.refused : 0)));
  const queuePeak = Math.max(1, ...slots.map((b) => b?.maxReady ?? 0));
  const holes = gaps(slots, s.now);
  const last = slots.at(-1);
  const end = s.now - (s.now % 300_000);
  const tAt = (i: number) => end - (slots.length - 1 - i) * 300_000;
  const peakI = slots.reduce((best, b, i) => ((b?.attempts ?? 0) > (slots[best]?.attempts ?? 0) ? i : best), 0);
  const tip = (b: Bucket | null, i: number) => b
    ? `${fmtTime(b.t)} : ${b.attempts} exécutions, ${b.failed} échecs (dont ${b.serviceFailed} du service), ${b.refused} refus, file max ${b.maxReady}`
    : `${fmtTime(tAt(i))} : aucun enregistrement`;
  const cols: Col[] = slots.map((b, i) => ({
    id: String(i), absent: !b, tip: tip(b, i),
    parts: b ? [{ v: b.ok + b.cancelled, cls: "bg-chart-1" }, { v: b.failed, cls: "bg-chart-2" }, { v: b.refused, cls: "bg-chart-3" }] : [],
  }));
  const queue: Col[] = slots.map((b, i) => ({ id: String(i), absent: !b, tip: b ? `${fmtTime(b.t)} : file prête max ${b.maxReady}` : tip(b, i), parts: b ? [{ v: b.maxReady, cls: "bg-chart-3" }] : [] }));
  const axis = [{ index: 0, label: hourLabel(tAt(0)) }, { index: 72, label: hourLabel(tAt(72)) }, { index: 144, label: hourLabel(tAt(144)) }, { index: 216, label: hourLabel(tAt(216)) }, { index: slots.length - 1, label: "maintenant", strong: true }];
  const firstHole = holes[0];
  const holeI = firstHole ? slots.findIndex((_, i) => tAt(i) >= firstHole.from) : -1;
  return (
    <Section n={n} title="Dernières 24 heures"
      intro={<>Par tranche de 5 min : <Swatch cls="bg-chart-1" />exécutions terminées, <Swatch cls="bg-chart-2" />échecs, <Swatch cls="bg-chart-3" />refus pour file pleine. Une colonne vide grisée = funrun ne tournait pas.</>}>
      {last && <p className="v3-num mb-6 font-heading text-xl leading-snug">Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</p>}
      <Columns cols={cols} max={peak} gap={false} height={200} label="Exécutions par tranche de 5 minutes" idle="Survolez le graphique pour lire une tranche de 5 minutes." axis={axis}
        notes={[{ index: peakI, label: `pic · ${slots[peakI]?.attempts ?? 0}` }, ...(holeI >= 0 ? [{ index: holeI, label: "arrêt", strong: true }] : [])]} />
      <Subhead className="mt-10">File d'attente prête (maximum par tranche)</Subhead>
      <Columns cols={queue} max={queuePeak} gap={false} height={56} label="File d'attente" idle="" axis={axis} />
      {holes.length > 0 && (
        <p className="mt-6 text-destructive">Trous dans l'enregistrement : {holes.map((g) => `${fmtTime(g.from)} → ${g.to > now ? "maintenant" : fmtTime(g.to)} (${fmtDuration(g.to - g.from)})`).join(" · ")}</p>
      )}
    </Section>
  );
}

function Restarts({ n, s }: { n: number; s: Snapshot }) {
  const downs = downtimes(s.starts);
  const brutal = downs.filter((d) => !d.clean).length;
  return (
    <Section n={n} title="Redémarrages" intro={<>{downs.length} arrêt{downs.length > 1 ? "s" : ""} connu{downs.length > 1 ? "s" : ""}, dont {brutal} brutal{brutal > 1 ? "aux" : ""}.</>}>
      <DataTable caption="Redémarrages" rows={downs} rowKey={(d) => d.to}
        columns={[
          { head: "Arrêt", cell: (d) => fmtTime(d.from) },
          { head: "Reprise", cell: (d) => fmtTime(d.to) },
          { head: "Interruption", num: true, cell: (d) => fmtDuration(d.to - d.from) },
          { head: "Type", cell: (d) => <span className={d.clean ? "text-muted-foreground" : "text-destructive"}>{d.clean ? "arrêt normal (déploiement, redémarrage)" : "arrêt brutal (crash, mémoire, machine)"}</span> },
          { head: "Version", cell: (d) => <span className="font-mono text-[13px] whitespace-nowrap">{d.previousVersion.slice(0, 8)}{d.version !== d.previousVersion && <> → {d.version.slice(0, 8)}</>}</span> },
        ]} />
    </Section>
  );
}

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]).map((k) => (
    <span key={k} className={cn("whitespace-nowrap", SERVICE_OUTCOMES.includes(k) ? "text-destructive" : k === "refused" || k === "cancelled" ? "text-muted-foreground" : "text-warning")}>
      {OUTCOME_LABELS[k]} : {fmt(o[k])}
    </span>
  ));
  return parts.length ? <span className="flex flex-wrap gap-x-4 gap-y-0.5 text-[14px] leading-snug">{parts}</span> : <span className="text-muted-foreground">—</span>;
}

function UsageLine({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  const cells: [string, ReactNode, string?][] = [
    ["Exécutions", fmt(u.attempts)],
    ["OK", fmt(u.outcomes.ok), "text-success"],
    ["Échecs", fmt(f), f ? "text-destructive" : "text-muted-foreground"],
    ["CPU", fmtDuration(u.cpuMs)],
    ["Lecture", <>{fmtDuration(u.readMs)} <span className="text-sm text-muted-foreground">· {fmtBytes(u.readBytes)}</span></>],
    ["Sorties", fmtBytes(u.outputBytes)],
  ];
  return (
    <>
      <dl className="grid grid-cols-2 gap-x-6 gap-y-3 sm:grid-cols-3 lg:grid-cols-6">
        {cells.map(([k, v, cls]) => (
          <div key={k} className="min-w-0"><dt className="v3-caps text-[12px] text-muted-foreground">{k}</dt><dd className={cn("v3-num font-heading text-lg whitespace-nowrap", cls)}>{v}</dd></div>
        ))}
      </dl>
      <div className="mt-3"><span className="v3-caps mr-3 text-[12px] text-muted-foreground">Causes</span><Causes o={u.outcomes} /></div>
    </>
  );
}

function Accounts({ n, s, name, period, setPeriod }: { n: number; s: Snapshot; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <Section n={n} title="Comptes"
      intro={<>{s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.</>}
      aside={<LinkTabs label="Période" value={period} onChange={setPeriod} items={[{ id: "today", label: "aujourd'hui (UTC)" }, { id: "month", label: "30 derniers jours" }]} />}>
      {s.accounts.length === 0 ? <p className="text-muted-foreground italic">Aucune activité.</p> : (
        <ol className="divide-y divide-border border-y border-(--v3-rule)">
          {s.accounts.map((a: Account) => (
            <li key={a.account} className="py-6">
              <div className="grid gap-x-8 gap-y-3 md:grid-cols-[1fr_16rem]">
                <div className="min-w-0">
                  <p className="font-heading text-xl font-medium break-all">{name(a.account)}</p>
                  <p className="v3-num mt-0.5 text-[15px] text-muted-foreground">
                    {a.running} en cours{a.waiting ? ` (+${a.waiting} attendent)` : ""} · {fmt(a.queued)} en file
                  </p>
                </div>
                <div className="text-[15px]">
                  {a.sandbox ? <>
                    <p className="v3-num flex justify-between gap-2"><span className="v3-caps text-[12px] text-muted-foreground">Sandbox</span><span>{fmtBytes(a.sandbox.rssBytes)} / {fmtBytes(cap)}</span></p>
                    <Gauge value={a.sandbox.rssBytes} max={cap} className="mt-1.5" label="Mémoire de la sandbox" />
                    <p className="mt-1 text-sm text-muted-foreground">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</p>
                  </> : <p className="text-muted-foreground"><span className="v3-caps text-[12px]">Sandbox</span> —</p>}
                </div>
              </div>
              <div className="mt-4"><UsageLine u={a[period]} /></div>
            </li>
          ))}
          {o && (
            <li className="py-6 text-muted-foreground">
              <p className="font-heading text-xl font-medium italic">{o.accounts} autres comptes</p>
              <p className="v3-num mt-0.5 text-[15px]">{o.running} en cours · {fmt(o.queued)} en file · {o.sandboxes} sandbox(es)</p>
              <div className="mt-4 text-foreground/80"><UsageLine u={o[period]} /></div>
            </li>
          )}
        </ol>
      )}
    </Section>
  );
}

function Sandboxes({ n, s, name }: { n: number; s: Snapshot; name: Name }) {
  return (
    <Section n={n} title="Sandboxes vivantes" intro={`${s.sandboxes.length} sandbox(es) ouvertes, une par compte. En rouge : plus de 80 % de la mémoire autorisée (${fmtBytes(s.config.sandboxRssBytes)}).`}>
      <DataTable caption="Sandboxes vivantes" rows={s.sandboxes} rowKey={(b) => b.pid}
        columns={[
          { head: "Compte", cell: (b) => <span className="break-all">{name(b.account)}</span> },
          { head: "Mémoire", num: true, cell: (b) => <span className={b.rssBytes > s.config.sandboxRssBytes * 0.8 ? "text-destructive" : undefined}>{fmtBytes(b.rssBytes)}</span> },
          { head: "Actives", num: true, cell: (b) => b.active },
          { head: "Inactive depuis", num: true, cell: (b) => (b.active ? "—" : fmtDuration(b.idleMs)) },
          { head: "Programmes chargés", num: true, cell: (b) => b.bundles },
          { head: "Démarrée", cell: (b) => <span className="whitespace-nowrap">{fmtTime(b.startedAt)}</span> },
        ]} />
    </Section>
  );
}

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function EntryList({ entries, name, empty }: { entries: Entry[]; name: Name; empty: string }) {
  if (entries.length === 0) return <p className="pb-2 text-muted-foreground italic">{empty}</p>;
  return (
    <ol className="divide-y divide-border">
      {entries.map((e) => (
        <li key={e.id} className="grid gap-x-6 gap-y-1 py-4 sm:grid-cols-[10.5rem_1fr]">
          <div className="v3-num text-sm text-muted-foreground">
            <span className="text-foreground">{fmtTime(e.updatedAt)}</span>
            {e.count > 1 && <><br />depuis {fmtTime(e.at)}</>}
          </div>
          <div className="min-w-0 text-[15px]">
            <p className="flex flex-wrap items-baseline gap-x-3">
              <code className={cn("font-mono text-sm font-medium", serviceSide(e) && "text-destructive")}>{e.code}</code>
              {e.kind !== e.code && <span className="text-sm text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span>}
              <span className="v3-num text-sm text-muted-foreground">× {e.count}</span>
            </p>
            <p className="mt-0.5 break-words"><span className="text-muted-foreground">Compte</span> {name(e.account)} · <span className="text-muted-foreground">programme</span> {e.program ?? "—"}</p>
            {(e.execution || e.message) && (
              <p className="mt-0.5 break-words">{e.execution && <code className="mr-2 font-mono text-[13px] text-muted-foreground">{e.execution}</code>}{e.message}</p>
            )}
          </div>
        </li>
      ))}
    </ol>
  );
}

function Problems({ n, s, name }: { n: number; s: Snapshot; name: Name }) {
  const svc = s.serviceFailures ?? [];
  const lists = [
    { id: "service", title: "Échecs dus au service", entries: svc, empty: "Aucun échec dû au service (mémoire, sandbox, panne interne).", tone: "bad" as Tone },
    { id: "programs", title: "Échecs récents des programmes", entries: s.failures, empty: "Aucun échec récent.", tone: "warn" as Tone },
    { id: "incidents", title: "Incidents du service", entries: s.incidents, empty: "Aucun incident récent.", tone: "bad" as Tone },
  ];
  return (
    <Section n={n} title="Problèmes récents"
      intro="Ce qui a échoué récemment. Les échecs dus au service sont de notre ressort ; ceux des programmes viennent du code des utilisateurs.">
      <Accordion type="multiple" defaultValue={["service", "incidents"]} className="border-y border-(--v3-rule)">
        {lists.map((l, i) => (
          <AccordionItem key={l.id} value={l.id}>
            <AccordionTrigger className="items-center py-4 hover:no-underline">
              <span className="flex items-baseline gap-3">
                <span className="v3-num font-heading text-primary italic">{String.fromCharCode(97 + i)}.</span>
                <span className="font-heading text-xl font-medium">{l.title}</span>
                <span className={cn("v3-num text-[15px]", l.entries.length ? TONE_TEXT[l.tone] : "text-muted-foreground")}>{l.entries.length}</span>
              </span>
            </AccordionTrigger>
            <AccordionContent><EntryList entries={l.entries} name={name} empty={l.empty} /></AccordionContent>
          </AccordionItem>
        ))}
      </Accordion>
    </Section>
  );
}

function Days({ n, s }: { n: number; s: Snapshot }) {
  const peak = Math.max(1, ...s.days.map((d) => d.attempts));
  const total = s.days.reduce((t, d) => t + d.attempts, 0);
  const fails = s.days.reduce((t, d) => t + failed(d.outcomes), 0);
  const last = s.days.length - 1;
  const peakI = s.days.reduce((b, d, i) => (d.attempts > s.days[b].attempts ? i : b), 0);
  const short = (day: string) => new Date(`${day}T12:00:00Z`).toLocaleDateString("fr-FR", { day: "numeric", month: "short", timeZone: "UTC" });
  const cols: Col[] = s.days.map((d) => ({
    id: d.day, tip: `${d.day} : ${fmt(d.attempts)} exécutions, ${fmt(failed(d.outcomes))} échecs, CPU ${fmtDuration(d.cpuMs)}`,
    parts: [{ v: d.outcomes.ok, cls: "bg-chart-1" }, { v: failed(d.outcomes), cls: "bg-chart-2" }],
  }));
  return (
    <Section n={n} title="30 derniers jours" intro={<>Tous comptes confondus : <strong className="v3-num font-semibold text-foreground">{fmt(total)}</strong> exécutions, dont <span className="v3-num text-destructive">{fmt(fails)}</span> échecs. <Swatch cls="bg-chart-1" />réussies, <Swatch cls="bg-chart-2" />échecs.</>}>
      <Columns cols={cols} max={peak} label="Exécutions par jour" idle="Survolez une colonne pour lire le détail du jour."
        notes={[{ index: peakI, label: `pic · ${fmt(s.days[peakI].attempts)}` }]}
        axis={[{ index: 0, label: short(s.days[0].day) }, { index: Math.floor(last / 2), label: short(s.days[Math.floor(last / 2)].day) }, { index: last, label: "aujourd'hui", strong: true }]} />
    </Section>
  );
}

function Features({ n, s, name }: { n: number; s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const webhookRows = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  const details: { id: string; title: string; body: ReactNode }[] = [];
  if (st?.enabled && st.accounts.length > 0) details.push({
    id: "storage", title: `Stockage par compte (${st.accounts.length}${st.otherAccounts ? ` + ${st.otherAccounts} autres` : ""})`,
    body: <DataTable caption="Stockage par compte" rows={st.accounts} rowKey={(a) => a.account} columns={[
      { head: "Compte", cell: (a) => <span className="break-all">{name(a.account)}</span> },
      { head: "Stockage", num: true, cell: (a) => fmtBytes(a.committedBytes) },
      { head: "Objets", num: true, cell: (a) => fmt(a.objects) },
      { head: "Par espace", cell: (a) => Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ") },
    ]} />,
  });
  if (webhookRows.length > 0) details.push({
    id: "webhooks", title: `Webhooks en souffrance (${webhookRows.length})`,
    body: <DataTable caption="Webhooks par compte" rows={webhookRows} rowKey={(a) => a.account} columns={[
      { head: "Compte (webhook)", cell: (a) => <span className="break-all">{name(a.account)}</span> },
      { head: "En attente", num: true, cell: (a) => fmt(a.pending) },
      { head: "Échoués", num: true, cell: (a) => <span className={a.failed > 0 ? "text-destructive" : undefined}>{fmt(a.failed)}</span> },
      { head: "Perdus", num: true, cell: (a) => fmt(a.dropped) },
      { head: "Plus ancien", num: true, cell: (a) => (a.oldestPendingAgeMs != null ? fmtDuration(a.oldestPendingAgeMs) : "—") },
      { head: "État", cell: (a) => (!a.enabled ? "désactivé" : a.slow ? <span className="text-warning">lent</span> : "normal") },
    ]} />,
  });
  if (r && r.accounts.length > 0) details.push({
    id: "replays", title: `Replays par compte (${r.accounts.length})`,
    body: <>
      <DataTable caption="Replays par compte" rows={r.accounts} rowKey={(a) => a.account} columns={[
        { head: "Compte", cell: (a) => <span className="break-all">{name(a.account)}</span> },
        { head: "En cours", num: true, cell: (a) => fmt(a.active) },
        { head: "Lancés aujourd'hui", num: true, cell: (a) => fmt(a.startedToday) },
        { head: "Échoués aujourd'hui", num: true, cell: (a) => <span className={a.failedToday ? "text-destructive" : undefined}>{fmt(a.failedToday)}</span> },
      ]} />
      <p className="mt-3 text-sm text-muted-foreground">Limites : {r.limits.concurrent} en parallèle et {r.limits.perDay} par jour par compte, {r.limits.global} au total ; CPU {fmtDuration(r.limits.cpuMs)}, lecture {fmtBytes(r.limits.readBytes)}, {fmt(r.limits.maxDeliveries)} livraisons au plus par replay.</p>
    </>,
  });
  if (e && e.top.length > 0) details.push({
    id: "exports", title: `Exports : plus gros comptes (${e.top.length} sur ${e.accounts})`,
    body: <DataTable caption="Exports par compte" rows={e.top} rowKey={(a) => a.account} columns={[
      { head: "Compte", cell: (a) => <span className="break-all">{name(a.account)}</span> },
      { head: "Requêtes", num: true, cell: (a) => fmt(a.requests) },
      { head: "Volume", num: true, cell: (a) => fmtBytes(a.bytes) },
      { head: "Lecture", num: true, cell: (a) => fmtDuration(a.readMs) },
      ...(e.limits ? [{ head: "Budget du jour", num: true, cell: (a: ExportTop) => `${Math.round((budgetShare(a.bytes, e.limits!.dailyBytes) ?? 0) * 100)} %` }] : []),
    ]} />,
  });
  return (
    <Section n={n} title="Stockage, webhooks, replays, exports" intro="Les services annexes des fonctions hébergées.">
      <Facts cols={2}>
        {st && (st.enabled
          ? <Fact label="Stockage des comptes" value={`${fmtBytes(st.committedBytes)} / ${fmtBytes(st.diskCapBytes)}`} gauge={[st.committedBytes, st.diskCapBytes]}
              sub={`${fmt(st.accountCount)} compte(s) · journal ${fmtBytes(st.ledgerBytes)}`} />
          : <Fact label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <Fact label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <Fact label="Replays en cours" value={`${fmt(r.active)} / ${r.limits.global}`} gauge={[r.active, r.limits.global]} sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`} />}
        {e && <Fact label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </Facts>
      {details.length > 0 && (
        <Accordion type="multiple" className="mt-10 border-y border-(--v3-rule)">
          {details.map((d) => (
            <AccordionItem key={d.id} value={d.id}>
              <AccordionTrigger className="py-4 text-[16px] hover:no-underline"><span className="font-heading text-lg font-medium">{d.title}</span></AccordionTrigger>
              <AccordionContent>{d.body}</AccordionContent>
            </AccordionItem>
          ))}
        </Accordion>
      )}
    </Section>
  );
}
type ExportTop = NonNullable<Snapshot["exports"]>["top"][number];

function Configured({ n, s }: { n: number; s: Snapshot }) {
  const cfg = s.config;
  return (
    <Section n={n} title="Limites configurées">
      <div className="grid gap-x-10 gap-y-6 text-[16px] sm:grid-cols-3">
        <div><Subhead>Par exécution</Subhead><p>CPU {fmt(cfg.execCpuMs)} ms, lecture {fmt(cfg.execReadMs)} ms, durée {fmt(cfg.execWallMs)} ms, tas {fmtBytes(cfg.execHeapBytes)}.</p></div>
        <div><Subhead>Par workflow</Subhead><p>CPU {fmt(cfg.workflowCpuMs)} ms, lecture {fmt(cfg.workflowReadMs)} ms et {fmtBytes(cfg.workflowReadBytes)}.</p></div>
        <div><Subhead>Par compte</Subhead><p>{cfg.accountParallel} en parallèle, {fmt(cfg.accountQueued)} en file, {fmtBytes(cfg.sandboxRssBytes)} de mémoire, arrêt après {fmtDuration(cfg.sandboxIdleMs)} d'inactivité.</p></div>
      </div>
    </Section>
  );
}
