"use client";
import { useState, type ReactNode } from "react";
import { RefreshCwIcon } from "lucide-react";
import { Skeleton } from "@/components/ui/skeleton";
import { fmt } from "@/lib/format";
import {
  BUCKET_MS, OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, budgetShare, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps,
  refreshBanner, trendSlots, type Entry, type OutcomeName, type Outcomes, type Snapshot, type Usage,
} from "@/lib/funrun";
import type { AdminFunrunProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Bars, Btn, Cell, Gauge, GridTable, Kicker, Legend, Note, PageTitle, SectionHead, Shell, compact } from "./ui";

type Name = (a?: string) => string;
type Period = "today" | "month";

export function AdminFunrun({ session, snapshot: s, refresh, now, onRefresh, name }: AdminFunrunProps) {
  const [period, setPeriod] = useState<Period>("today");
  const banner = refreshBanner(refresh, now);
  const bad = banner.tone === "bad";
  return (
    <Shell session={session} section="functions">
      <PageTitle kicker="03 / Fonctions hébergées (funrun)">Fonctions</PageTitle>

      <section aria-label="État de funrun" role="status" className="mt-10 grid border-2 border-foreground bg-background shadow-[8px_8px_0_var(--foreground)] md:grid-cols-12">
        <div className={cn(
          "flex flex-col justify-between gap-4 border-b-2 border-foreground p-4 sm:p-6 md:col-span-5 md:border-r-2 md:border-b-0",
          banner.tone === "good" && "bg-accent text-accent-foreground",
          bad && "bg-destructive text-white",
          banner.tone === "muted" && "bg-muted",
        )}>
          <Kicker>État · funrun</Kicker>
          <p className="font-heading text-[5.5rem] font-bold uppercase leading-[0.8] tracking-[-0.05em] sm:text-[9rem]">
            {banner.tone === "good" ? "OK" : bad ? "Panne" : "…"}
          </p>
          <Kicker>{banner.tone === "good" ? "● répond" : bad ? "▲ sans réponse récente" : "chargement"}</Kicker>
        </div>
        <div className="flex flex-col gap-4 p-4 sm:p-6 md:col-span-7">
          <p className="font-mono text-sm leading-relaxed font-bold sm:text-base">{banner.text}</p>
          <div className="flex flex-wrap items-center gap-3">
            <Btn tone="solid" onClick={onRefresh}><RefreshCwIcon />Actualiser</Btn>
            {refresh.lastOk != null && <span className="font-mono text-xs text-muted-foreground">reçu le {fmtTime(refresh.lastOk)}</span>}
          </div>
          <p className="font-mono text-xs leading-relaxed text-muted-foreground">
            Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d&apos;alerte automatique : un problème n&apos;apparaît qu&apos;ici et dans les logs.
          </p>
          {s && bad && refresh.lastOk != null && (
            <Note tone="bad" className="mt-auto font-bold">Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l&apos;état actuel.</Note>
          )}
        </div>
      </section>

      {!s ? (
        <div className="mt-12 grid grid-cols-2 gap-3 lg:grid-cols-4" aria-busy="true" aria-label="Chargement">
          {[0, 1, 2, 3, 4, 5, 6, 7].map((i) => <Skeleton key={i} className="h-32 rounded-none border-2 border-foreground/30" />)}
        </div>
      ) : (
        <div className={cn(bad && "opacity-50 grayscale")} aria-disabled={bad || undefined}>
          <Body s={s} now={now} name={name} period={period} setPeriod={setPeriod} />
        </div>
      )}
    </Shell>
  );
}

function Body({ s, now, name, period, setPeriod }: { s: Snapshot; now: number; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const c = s.capacity, cfg = s.config, h = s.health, cg = c.cgroup;
  const live = h.liveIndex;
  const throttle = cg && cg.cpuUsageUs != null ? (cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) : null;
  return (
    <>
      <SectionHead n="§01" title="Santé" />
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-12">
        <Cell className="lg:col-span-3" size="md" label="Version" value={s.version.slice(0, 12)} title={s.version} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <Cell className="lg:col-span-3" size="md" label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
          sub={h.stopping ? "arrêt en cours" : s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"} />
        <Cell className="lg:col-span-3" size="md" label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"}
          tone={h.probe == null ? "warn" : h.probe.ok ? undefined : "bad"} sub={h.probe?.message} />
        <Cell className="lg:col-span-3" size="md" label="Index des heures ouvertes" value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
          tone={!live.enabled ? "warn" : live.running ? undefined : "bad"}
          sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
      </div>

      <SectionHead n="§02" title="Capacité en direct" />
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-12">
        <Cell className="lg:col-span-4" label="Sandboxes (comptes)" value={c.sandboxes} unit={`/ ${cfg.maxSandboxes}`} gauge={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
        <Cell className="lg:col-span-4" label="Exécutions en cours" value={c.running} unit={`/ ${cfg.maxRunning}`} gauge={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
        <Cell className="lg:col-span-4" label="En attente d'autres jobs" value={c.waiting} unit={`/ ${cfg.maxWaiting}`} gauge={[c.waiting, cfg.maxWaiting]} />
        <Cell className="lg:col-span-3" size="md" label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
        {cg && <Cell className="lg:col-span-5" size="md" label="Mémoire du conteneur" value={fmtBytes(cg.memoryBytes)} unit={`/ ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
          gauge={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined} sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
        {cg && <Cell className="lg:col-span-4" size="md" label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} unit="OOM" tone={cg.oomKills ? "bad" : undefined} sub="depuis la création du conteneur" />}
        {cg && cg.pids != null && <Cell className="lg:col-span-4" size="md" label="Processus" value={cg.pids} unit={`/ ${cg.pidsMax ?? "∞"}`} gauge={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
        {throttle != null && <Cell className="lg:col-span-4" size="md" label="CPU freiné" value={(throttle * 100).toFixed(1).replace(".", ",")} unit="%"
          tone={throttle > 0.05 ? "warn" : undefined} sub="du temps CPU, depuis le démarrage du conteneur" />}
        <Cell className="lg:col-span-4" size="md" label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
      </div>
      {!cg && <Note className="mt-3">Mémoire du conteneur non disponible (cgroup illisible).</Note>}

      <Trend s={s} now={now} />
      <Restarts s={s} />
      <Accounts s={s} name={name} period={period} setPeriod={setPeriod} />
      <Sandboxes s={s} name={name} />
      <Problems n="§07" title="Échecs dus au service" entries={s.serviceFailures ?? []} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." />
      <Problems n="§08" title="Échecs des programmes" full="Échecs récents des programmes" entries={s.failures} name={name} empty="Aucun échec récent." />
      <Problems n="§09" title="Incidents du service" entries={s.incidents} name={name} empty="Aucun incident récent." />
      <Days s={s} />
      <Features s={s} name={name} />
      <Config s={s} />
    </>
  );
}

const hhmm = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });

function Trend({ s, now }: { s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const end = s.now - (s.now % BUCKET_MS);
  const at = (i: number) => end - (slots.length - 1 - i) * BUCKET_MS;
  const peak = Math.max(1, ...slots.map((b) => b?.attempts ?? 0), ...slots.map((b) => b?.refused ?? 0));
  const queuePeak = Math.max(1, ...slots.map((b) => b?.maxReady ?? 0));
  const holes = gaps(slots, s.now);
  const last = slots.at(-1);
  const tick = (i: number) => (i % 48 === 0 ? hhmm(at(i)) : undefined);
  return (
    <>
      <SectionHead n="§03" title="Dernières 24 h"
        info={<>Par tranche de 5 min : exécutions terminées, échecs, refus pour file pleine. Une colonne vide hachurée = funrun ne tournait pas.
          {last && <> Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</>}</>}
        aside={<Legend items={[{ label: "Exécutions", className: "bg-foreground" }, { label: "Échecs", className: "bg-destructive" }, { label: "Refus (file pleine)", className: "bg-accent" }, { label: "Absent", className: "v5-hatch bg-muted" }]} />} />
      <Bars label="Exécutions par tranche de 5 minutes" peak={peak} gap={0} height={240} fmtTick={compact}
        idle="Survolez une tranche pour son détail."
        bars={slots.map((b, i) => b ? {
          key: i, tick: tick(i),
          title: `${fmtTime(b.t)} : ${b.attempts} exécutions, ${b.failed} échecs (dont ${b.serviceFailed} du service), ${b.refused} refus, file max ${b.maxReady}`,
          parts: [{ value: b.ok + b.cancelled, className: "bg-foreground" }, { value: b.failed, className: "bg-destructive" }, { value: b.refused, className: "bg-accent" }],
        } : { key: i, tick: tick(i), empty: true, parts: [], title: `${fmtTime(at(i))} : aucun enregistrement` })} />
      <div className="mt-3">
        <Bars label="File d'attente" peak={queuePeak} gap={0} height={70} fmtTick={compact}
          idle="File d'attente prête (maximum par tranche)."
          bars={slots.map((b, i) => ({
            key: i, tick: tick(i), empty: !b,
            title: b ? `${fmtTime(b.t)} : file max ${b.maxReady}` : `${fmtTime(at(i))} : aucun enregistrement`,
            parts: b ? [{ value: b.maxReady, className: "bg-foreground" }] : [],
          }))} />
      </div>
      {holes.length > 0 && (
        <Note tone="bad" className="mt-3">
          <strong>TROUS DANS L&apos;ENREGISTREMENT :</strong> {holes.map((g) => `${fmtTime(g.from)} → ${g.to > now ? "maintenant" : fmtTime(g.to)} (${fmtDuration(g.to - g.from)})`).join(" · ")}
        </Note>
      )}
    </>
  );
}

function Restarts({ s }: { s: Snapshot }) {
  const downs = downtimes(s.starts);
  if (downs.length === 0) return null;
  return (
    <>
      <SectionHead n="§04" title="Redémarrages" />
      <GridTable label="Redémarrages">
        <thead><tr><th>Arrêt</th><th>Reprise</th><th className="num">Interruption</th><th>Type</th><th>Version</th></tr></thead>
        <tbody>
          {downs.map((d) => (
            <tr key={d.to}>
              <td className="font-mono text-xs whitespace-nowrap">{fmtTime(d.from)}</td>
              <td className="font-mono text-xs whitespace-nowrap">{fmtTime(d.to)}</td>
              <td className="num">{fmtDuration(d.to - d.from)}</td>
              <td className={d.clean ? "text-muted-foreground" : "font-bold text-destructive"}>{d.clean ? "arrêt normal (déploiement, redémarrage)" : "arrêt brutal (crash, mémoire, machine)"}</td>
              <td className="font-mono text-xs whitespace-nowrap">{d.previousVersion.slice(0, 8)}{d.version !== d.previousVersion && <> → <strong>{d.version.slice(0, 8)}</strong></>}</td>
            </tr>
          ))}
        </tbody>
      </GridTable>
    </>
  );
}

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]).map((k) => {
    const service = SERVICE_OUTCOMES.includes(k);
    const quiet = k === "refused" || k === "cancelled";
    return (
      <span key={k} title={service ? "dû au service" : quiet ? undefined : "dû au programme de l'utilisateur"}
        className={cn("w-fit px-1 whitespace-nowrap", service ? "bg-destructive font-bold text-white" : quiet ? "text-muted-foreground" : "bg-accent text-accent-foreground")}>
        {OUTCOME_LABELS[k]} : {fmt(o[k])}
      </span>
    );
  });
  return parts.length ? <span className="flex flex-col gap-0.5 font-mono text-[0.7rem] leading-snug">{parts}</span> : <span className="text-muted-foreground">—</span>;
}

function UsageCells({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  return (
    <>
      <td className="num">{fmt(u.attempts)}</td>
      <td className="num">{fmt(u.outcomes.ok)}</td>
      <td className={cn("num", f ? "font-bold text-destructive" : "text-muted-foreground")}>{fmt(f)}</td>
      <td><Causes o={u.outcomes} /></td>
      <td className="num whitespace-nowrap">{fmtDuration(u.cpuMs)}</td>
      <td className="num whitespace-nowrap">{fmtDuration(u.readMs)}<br /><span className="text-muted-foreground">{fmtBytes(u.readBytes)}</span></td>
      <td className="num whitespace-nowrap">{fmtBytes(u.outputBytes)}</td>
    </>
  );
}

function Accounts({ s, name, period, setPeriod }: { s: Snapshot; name: Name; period: Period; setPeriod: (p: Period) => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <>
      <SectionHead n="§05" title="Comptes"
        info={`${s.accountCount} compte(s) actifs ou mesurés ; les ${s.accounts.length} plus occupés listés${o ? `, ${o.accounts} autres regroupés` : ""}.`}
        aside={
          <div role="radiogroup" aria-label="Période" className="grid grid-cols-2 border-2 border-foreground font-mono text-xs font-bold uppercase tracking-wider">
            {([["today", "Aujourd'hui (UTC)"], ["month", "30 derniers jours"]] as const).map(([p, l], i) => (
              <button key={p} type="button" role="radio" aria-checked={period === p} onClick={() => setPeriod(p)}
                className={cn("px-3 py-2 whitespace-nowrap", i > 0 && "border-l-2 border-foreground", period === p ? "bg-foreground text-background" : "bg-background hover:bg-accent hover:text-accent-foreground")}>{l}</button>
            ))}
          </div>
        } />
      {s.accounts.length === 0 ? <Note>Aucune activité.</Note> : (
        <GridTable label="Comptes">
          <thead><tr><th>Compte</th><th className="num">En cours</th><th className="num">File</th><th>Sandbox</th>
            <th className="num">Exécutions</th><th className="num">OK</th><th className="num">Échecs</th><th>Causes</th>
            <th className="num">CPU</th><th className="num">Lecture</th><th className="num">Sorties</th></tr></thead>
          <tbody>
            {s.accounts.map((a) => (
              <tr key={a.account}>
                <td className="font-bold [overflow-wrap:anywhere]">{name(a.account)}</td>
                <td className="num">{a.running}{a.waiting ? <><br /><span className="whitespace-nowrap text-muted-foreground">+{a.waiting} attendent</span></> : null}</td>
                <td className="num">{fmt(a.queued)}</td>
                <td className="min-w-52">{a.sandbox ? (
                  <div className="flex flex-col gap-1 font-mono text-xs">
                    <span className="whitespace-nowrap tabular-nums">{fmtBytes(a.sandbox.rssBytes)} / {fmtBytes(cap)}</span>
                    <Gauge value={a.sandbox.rssBytes} max={cap} />
                    <span className="text-muted-foreground">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</span>
                  </div>
                ) : <span className="text-muted-foreground">—</span>}</td>
                <UsageCells u={a[period]} />
              </tr>
            ))}
            {o && (
              <tr className="bg-muted text-muted-foreground">
                <td className="font-bold">{o.accounts} autres comptes</td><td className="num">{o.running}</td><td className="num">{fmt(o.queued)}</td>
                <td className="font-mono text-xs">{o.sandboxes} sandbox(es)</td>
                <UsageCells u={o[period]} />
              </tr>
            )}
          </tbody>
        </GridTable>
      )}
    </>
  );
}

function Sandboxes({ s, name }: { s: Snapshot; name: Name }) {
  if (s.sandboxes.length === 0) return null;
  return (
    <>
      <SectionHead n="§06" title="Sandboxes vivantes" />
      <GridTable label="Sandboxes vivantes">
        <thead><tr><th>Compte</th><th className="num">Mémoire</th><th className="num">Actives</th><th className="num">Inactive depuis</th><th className="num">Programmes chargés</th><th>Démarrée</th></tr></thead>
        <tbody>
          {s.sandboxes.map((b) => (
            <tr key={b.pid}>
              <td className="font-bold [overflow-wrap:anywhere]">{name(b.account)}</td>
              <td className={cn("num", b.rssBytes > s.config.sandboxRssBytes * 0.8 && "font-bold text-destructive")}>{fmtBytes(b.rssBytes)}</td>
              <td className="num">{b.active}</td>
              <td className="num">{b.active ? "—" : fmtDuration(b.idleMs)}</td>
              <td className="num">{b.bundles}</td>
              <td className="font-mono text-xs whitespace-nowrap">{fmtTime(b.startedAt)}</td>
            </tr>
          ))}
        </tbody>
      </GridTable>
    </>
  );
}

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function Problems({ n, title, full, entries, name, empty }: { n: string; title: string; full?: string; entries: Entry[]; name: Name; empty: string }) {
  return (
    <>
      <SectionHead n={n} title={<span title={full}>{title}</span>}
        aside={<span className={cn("px-2 py-1 font-mono text-sm font-extrabold tabular-nums", entries.length ? "bg-destructive text-white" : "border-2 border-foreground")}>{entries.length}</span>} />
      {entries.length === 0 ? <Note>{empty}</Note> : (
        <GridTable label={full ?? title}>
          <thead><tr><th>Quand</th><th>Compte</th><th>Programme</th><th>Code</th><th className="num">Fois</th><th>Détail</th></tr></thead>
          <tbody>
            {entries.map((e) => (
              <tr key={e.id}>
                <td className="font-mono text-xs whitespace-nowrap">{fmtTime(e.updatedAt)}{e.count > 1 && <><br /><span className="text-muted-foreground">depuis {fmtTime(e.at)}</span></>}</td>
                <td className="[overflow-wrap:anywhere]">{name(e.account)}</td>
                <td className="font-mono text-xs">{e.program ?? "—"}</td>
                <td className="whitespace-nowrap">
                  <code className={cn("px-1 font-mono text-xs font-bold", serviceSide(e) ? "bg-destructive text-white" : "bg-muted")}>{e.code}</code>
                  {e.kind !== e.code && <><br /><span className="font-mono text-[0.7rem] text-muted-foreground">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span></>}
                </td>
                <td className="num">{e.count}</td>
                <td className="min-w-56 text-xs">{e.execution && <code className="font-mono text-muted-foreground">{e.execution}</code>}{e.message && <> {e.message}</>}</td>
              </tr>
            ))}
          </tbody>
        </GridTable>
      )}
    </>
  );
}

function Days({ s }: { s: Snapshot }) {
  if (s.days.length === 0) return null;
  const peak = Math.max(1, ...s.days.map((d) => d.attempts));
  return (
    <>
      <SectionHead n="§10" title="30 derniers jours" info="Tous comptes."
        aside={<Legend items={[{ label: "Réussies", className: "bg-foreground" }, { label: "Échecs", className: "bg-destructive" }]} />} />
      <Bars label="Exécutions par jour" peak={peak} fmtTick={compact} idle="Survolez un jour pour son détail."
        bars={s.days.map((d, i) => ({
          key: d.day,
          tick: i % 5 === 0 || i === s.days.length - 1 ? `${d.day.slice(8, 10)}/${d.day.slice(5, 7)}` : undefined,
          title: `${d.day} : ${fmt(d.attempts)} exécutions, ${fmt(failed(d.outcomes))} échecs, CPU ${fmtDuration(d.cpuMs)}`,
          parts: [{ value: d.outcomes.ok, className: "bg-foreground" }, { value: failed(d.outcomes), className: "bg-destructive" }],
        }))} />
    </>
  );
}

/** Stockage des comptes, webhooks, replays et exports (funrun récent seulement). */
function Features({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  if (!st && !w && !r && !e) return null;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  const slow = w?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  return (
    <>
      <SectionHead n="§11" title="Stockage, webhooks, replays, exports" />
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-12">
        {st && (st.enabled
          ? <Cell className="lg:col-span-3" size="md" label="Stockage des comptes" value={fmtBytes(st.committedBytes)} unit={`/ ${fmtBytes(st.diskCapBytes)}`}
              gauge={[st.committedBytes, st.diskCapBytes]} sub={`${fmt(st.accountCount)} compte(s)`} />
          : <Cell className="lg:col-span-3" size="md" label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <Cell className="lg:col-span-3" size="md" label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <Cell className="lg:col-span-3" size="md" label="Replays en cours" value={fmt(r.active)} unit={`/ ${r.limits.global}`} gauge={[r.active, r.limits.global]}
          sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`} />}
        {e && <Cell className="lg:col-span-3" size="md" label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </div>
      {st?.enabled && st.accounts.length > 0 && (
        <SubTable title="Stockage par compte">
          <GridTable label="Stockage par compte">
            <thead><tr><th>Compte</th><th className="num">Stockage</th><th className="num">Objets</th><th>Par espace</th></tr></thead>
            <tbody>
              {st.accounts.map((a) => (
                <tr key={a.account}>
                  <td className="font-bold [overflow-wrap:anywhere]">{name(a.account)}</td>
                  <td className="num">{fmtBytes(a.committedBytes)}</td>
                  <td className="num">{fmt(a.objects)}</td>
                  <td className="font-mono text-xs">{Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ")}</td>
                </tr>
              ))}
            </tbody>
          </GridTable>
        </SubTable>
      )}
      {slow.length > 0 && (
        <SubTable title="Webhooks à surveiller">
          <GridTable label="Webhooks par compte">
            <thead><tr><th>Compte (webhook)</th><th className="num">En attente</th><th className="num">Échoués</th><th className="num">Perdus</th><th>État</th></tr></thead>
            <tbody>
              {slow.map((a) => (
                <tr key={a.account}>
                  <td className="font-bold [overflow-wrap:anywhere]">{name(a.account)}</td>
                  <td className="num">{fmt(a.pending)}</td>
                  <td className={cn("num", a.failed > 0 && "font-bold text-destructive")}>{fmt(a.failed)}</td>
                  <td className="num">{fmt(a.dropped)}</td>
                  <td><span className={cn("px-1 font-mono text-xs font-bold uppercase", a.slow && "bg-accent text-accent-foreground", !a.enabled && "text-muted-foreground")}>{!a.enabled ? "désactivé" : a.slow ? "lent" : "normal"}</span></td>
                </tr>
              ))}
            </tbody>
          </GridTable>
        </SubTable>
      )}
    </>
  );
}

function SubTable({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="mt-6">
      <Kicker className="mb-2 block">▮ {title}</Kicker>
      {children}
    </div>
  );
}

function Config({ s }: { s: Snapshot }) {
  const cfg = s.config;
  const groups: [string, [string, string][]][] = [
    ["Par exécution", [["CPU", `${fmt(cfg.execCpuMs)} ms`], ["Lecture", `${fmt(cfg.execReadMs)} ms`], ["Durée", `${fmt(cfg.execWallMs)} ms`], ["Tas", fmtBytes(cfg.execHeapBytes)]]],
    ["Par workflow", [["CPU", `${fmt(cfg.workflowCpuMs)} ms`], ["Lecture", `${fmt(cfg.workflowReadMs)} ms`], ["Volume lu", fmtBytes(cfg.workflowReadBytes)]]],
    ["Par compte", [["En parallèle", fmt(cfg.accountParallel)], ["En file", fmt(cfg.accountQueued)], ["Mémoire", fmtBytes(cfg.sandboxRssBytes)], ["Arrêt après inactivité", fmtDuration(cfg.sandboxIdleMs)]]],
  ];
  return (
    <>
      <SectionHead n="§12" title="Limites configurées" />
      <div className="grid gap-3 md:grid-cols-3">
        {groups.map(([g, rows]) => (
          <div key={g} className="border-2 border-foreground bg-background">
            <div className="bg-foreground px-3 py-2 font-mono text-[0.68rem] font-bold uppercase tracking-[0.12em] text-background">{g}</div>
            <dl className="divide-y-2 divide-foreground">
              {rows.map(([k, v]) => (
                <div key={k} className="flex items-baseline justify-between gap-3 px-3 py-2">
                  <dt className="text-sm">{k}</dt><dd className="font-mono text-sm font-bold tabular-nums">{v}</dd>
                </div>
              ))}
            </dl>
          </div>
        ))}
      </div>
    </>
  );
}
