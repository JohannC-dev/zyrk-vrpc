"use client";
// Contenu de la page admin « Fonctions », organisé autour des questions de
// l'exploitant, de haut en bas : est-ce que ça va ? sinon quoi et depuis
// quand ? quelles limites sont proches ? qui consomme ? que s'est-il passé ?
// quels réglages ? Sans Convex : la page lui passe l'instantané et les
// e-mails, ce qui permet aussi de l'afficher avec des données d'exemple.
import { Fragment, useMemo, useState } from "react";
import { fmt } from "@/lib/format";
import {
  BUCKET_MS, OUTCOMES, OUTCOME_LABELS, REFRESH_MS, SERVICE_OUTCOMES, dailySeries, downtimes, failed, fmtAgo, fmtBytes, fmtClock, fmtDuration, fmtMs, fmtPct, fmtTime, gaps, mainCause,
  serviceFailed, trendSlots, HELD_BY_LABELS, codeLabel,
  type Account, type CallStats, type Snapshot, type Usage,
} from "@/lib/funrun";
import {
  T, assess, avgWall, cpuThrottle, latencyText, memoryTone, memoryUse, queueTone, recent, runnableAge, shareTone, storageShare, storageTone, timeline, topCauses, topCodes,
  type Reason, type Tone,
} from "@/lib/funrunHealth";
import { MetricGrid, Sparkline, type Metric } from "./chart";

type Name = (account?: string) => string;
const NA = <span className="muted">non disponible</span>;
const NA_OLD = "non disponible (funrun plus ancien)";

// ---------------------------------------------------------------------------
// Petits éléments

function Meter({ value, max, tone }: { value: number; max: number; tone?: Tone }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return <div className={`meter ${tone === "bad" ? "bad" : tone === "warn" ? "warn" : ""}`} aria-hidden><span style={{ width: `${pct}%` }} /></div>;
}

/** Un indicateur : valeur, limite, jauge, explication d'une ligne. */
function Kpi({ label, value, limit, tone = "muted", meter, help, sub }: {
  label: string; value: React.ReactNode; limit?: React.ReactNode; tone?: Tone; meter?: [number, number]; help: string; sub?: React.ReactNode;
}) {
  return (
    <div className={`fr-kpi fr-${tone}`} title={help}>
      <span className="fr-kpi-label">{label}{tone === "na" && <span className="fr-na"> · non évalué</span>} <span className="fr-help" aria-hidden>?</span></span>
      <strong className={tone === "muted" ? undefined : tone}>{value}{limit != null && <span className="fr-limit-of"> / {limit}</span>}</strong>
      {meter && <Meter value={meter[0]} max={meter[1]} tone={tone} />}
      {sub && <span className="fr-kpi-sub muted">{sub}</span>}
      <span className="fr-sr">{help}</span>
    </div>
  );
}

const Dot = ({ tone }: { tone: Tone }) => <span className={`fr-dot fr-dot-${tone}`} aria-hidden />;

function AccountCell({ id, name }: { id?: string; name: Name }) {
  if (!id) return <span className="muted">—</span>;
  const label = name(id);
  return <span title={id} className="fr-account">{label}{label !== id && <><br /><code className="muted fr-id">{id}</code></>}</span>;
}

/** Un code d'erreur avec son explication courte (le code reste, pour chercher dans les journaux). */
function CodeText({ code, bad }: { code: string; bad?: boolean }) {
  const text = codeLabel(code);
  return <span><code className={bad ? "bad" : "muted"}>{code}</code>{text && <span className="muted fr-small"> — {text}</span>}</span>;
}

// ---------------------------------------------------------------------------
// La page

export type RefreshState = { tone: "good" | "bad" | "muted"; text: string; lastOk: number | null; stale: boolean };

export function FunrunView({ s, now, name, refresh, onRefresh }: { s: Snapshot | null; now: number; name: Name; refresh: RefreshState; onRefresh?: () => void }) {
  return (
    <>
      <header className="fr-head">
        <h1>Fonctions hébergées (funrun)</h1>
        <div className={`fr-refresh fr-${refresh.tone}`} role="status">
          <Dot tone={refresh.tone} />
          <span>{refresh.text}</span>
          {refresh.lastOk != null && <span className="muted">· mis à jour à {new Date(refresh.lastOk).toLocaleTimeString("fr-FR")}</span>}
          <span className="muted">· actualisé toutes les {REFRESH_MS / 1000} s tant que la page est visible</span>
          {onRefresh && <button onClick={onRefresh}>Actualiser</button>}
        </div>
      </header>
      {s && refresh.stale && <p className="notice bad">Pas de réponse récente de funrun : les chiffres ci-dessous datent de {fmtTime(refresh.lastOk ?? s.now)} et ne sont plus l'état actuel.</p>}
      {s && <div className={refresh.stale ? "fr-stale" : undefined}><Body s={s} now={now} name={name} /></div>}
    </>
  );
}

function Body({ s, now, name }: { s: Snapshot; now: number; name: Name }) {
  const health = useMemo(() => assess(s), [s]);
  return (
    <>
      <nav className="fr-toc" aria-label="Sections">
        <a href="#sante">Santé</a><a href="#capacite">Indicateurs</a><a href="#courbes">Activité</a><a href="#qui">Comptes</a><a href="#evenements">Événements</a><a href="#reglages">Réglages</a>
      </nav>
      <HealthCard s={s} health={health} now={now} name={name} />
      <Indicators s={s} health={health} />
      <Charts s={s} now={now} />
      <Consumers s={s} name={name} />
      <Events s={s} name={name} now={now} />
      <Settings s={s} />
    </>
  );
}

// ---------------------------------------------------------------------------
// (a) Santé

function HealthCard({ s, health, now, name }: { s: Snapshot; health: ReturnType<typeof assess>; now: number; name: Name }) {
  // Le niveau dit en toutes lettres : la couleur seule ne suffit pas.
  const label = { good: "Vert — tout fonctionne", warn: "Orange — à surveiller", bad: "Rouge — problème en cours" }[health.level];
  const h = s.health, li = h.liveIndex, up = h.upstream;
  const callTone = (x: CallStats | undefined | null): Tone => (x == null ? "na" : x.consecutiveFailures >= T.upstreamBadFailures ? "bad" : x.consecutiveFailures > 0 ? "warn" : "good");
  const parts: { tone: Tone; text: React.ReactNode }[] = [
    { tone: h.probe == null ? "muted" : h.probe.ok ? "good" : "bad", text: <>Isolation des sandboxes : {h.probe == null ? "pas encore contrôlée" : h.probe.ok ? "OK" : "échec"}</> },
    { tone: !li.enabled ? "muted" : li.running ? "good" : "bad", text: <span title="Publie l'heure en cours, pas encore close, pour que les programmes la lisent.">Index des heures en cours : {!li.enabled ? "désactivé" : li.running ? "en marche" : "arrêté"}{li.restarts ? ` (${li.restarts} redémarrage(s))` : ""}</span> },
    {
      tone: callTone(up),
      text: up === undefined ? <>Service de données : {NA_OLD}</> : up === null ? <>Service de données : non suivi</> :
        <>Service de données : {up.consecutiveFailures ? `${up.consecutiveFailures} échec(s) de suite` : "répond"}</>,
    },
    { tone: callTone(up?.gateway), text: <>Gateway (vérification des comptes) : {!up ? "non suivie" : !up.gateway ? NA_OLD : up.gateway.consecutiveFailures ? `${up.gateway.consecutiveFailures} échec(s) de suite` : "répond"}</> },
    { tone: feedTone(s), text: <>Flux de marché : {feedText(s)}</> },
  ];
  const nb = health.reasons.filter((r) => r.level === "bad").length, nw = health.reasons.length - nb;
  return (
    <section id="sante" className={`fr-health fr-health-${health.level}`}>
      <div className="fr-health-top">
        <Dot tone={health.level} />
        <div>
          <h2 title="Statut calculé par cette page à partir de l'instantané (seuils dans « Réglages »). Seule une gêne du service change la couleur. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les journaux.">{label}</h2>
          <span className="muted">
            {health.level === "good" ? "Aucun problème du service détecté" : [nb ? `${nb} point(s) rouge(s)` : "", nw ? `${nw} point(s) orange(s)` : ""].filter(Boolean).join(", ")} depuis {fmtDuration(s.now - health.since)} ({fmtClock(health.since, now)})
            {" "}· version <code>{s.version.slice(0, 12)}</code> · en marche depuis {fmtDuration(s.uptimeMs)}{h.stopping ? " · arrêt en cours" : ""}
          </span>
        </div>
      </div>
      {health.groups.map((g) => (
        <div key={g.cause.id} className="fr-cause">
          <p className="fr-cause-head"><span className="fr-tag">Cause probable</span> <span className="muted fr-small">{g.why}</span></p>
          <ReasonLine r={g.cause} s={s} now={now} name={name} />
          <details className="fr-consequences">
            <summary>{g.consequences.length} conséquence(s) probable(s) : {g.consequences.map((r) => r.title).join(" · ")}</summary>
            <ul className="fr-reasons">{g.consequences.map((r) => <li key={r.id}><ReasonLine r={r} s={s} now={now} name={name} /></li>)}</ul>
          </details>
        </div>
      ))}
      {(["bad", "warn"] as const).map((lvl) => {
        const rows = health.others.filter((r) => r.level === lvl);
        if (!rows.length) return null;
        return (
          <div key={lvl}>
            <h3 className={`fr-level-head ${lvl}`}>{health.groups.length ? "Autres points " : ""}{lvl === "bad" ? "rouges (problème)" : "orange (à surveiller)"}</h3>
            <ul className="fr-reasons">{rows.map((r) => <li key={r.id}><ReasonLine r={r} s={s} now={now} name={name} /></li>)}</ul>
          </div>
        );
      })}
      {health.notes.length > 0 && (
        <div className="fr-notes">
          <h3 className="fr-level-head">À noter, sans effet sur le statut <span className="muted fr-small">(ce que des comptes s'infligent à eux-mêmes)</span></h3>
          <ul className="fr-reasons">{health.notes.map((r) => <li key={r.id}><ReasonLine r={r} s={s} now={now} name={name} /></li>)}</ul>
        </div>
      )}
      <p className="fr-health-parts">{parts.map((p, i) => <span key={i}><Dot tone={p.tone} />{p.text}</span>)}</p>
    </section>
  );
}

const LEVEL_TEXT = { bad: "Rouge", warn: "Orange", note: "Note" } as const;

function ReasonLine({ r, s, now, name }: { r: Reason; s: Snapshot; now: number; name: Name }) {
  return (
    <div className="fr-reason">
      <Dot tone={r.level === "note" ? "muted" : r.level} />
      <div>
        <span className={`fr-level fr-level-${r.level}`}>{LEVEL_TEXT[r.level]}</span>{" "}
        <span className="fr-tag">{r.component}</span>{" "}
        <a href={`#${r.anchor}`}><strong className={r.level === "note" ? undefined : r.level}>{r.title}</strong></a>
        {r.since != null && <span className="muted"> — depuis {fmtDuration(s.now - r.since)} ({fmtClock(r.since, now)})</span>}
        <br /><span>{r.detail}</span>
        {r.accounts && <><br /><span className="muted fr-small">Comptes : {r.accounts.map((a, i) => <span key={a}>{i ? ", " : ""}<span title={a}>{name(a)}</span></span>)}</span></>}
      </div>
    </div>
  );
}

/** État du flux de marché, sans fausse alerte quand funrun ne le lit pas. */
function feedTone(s: Snapshot): Tone {
  const up = s.health.upstream;
  if (!up || up.lastEventsReadAt === undefined) return "na";
  if (up.lastEventsReadAt == null || s.now - up.lastEventsReadAt >= T.feedReadingMs) return "muted";
  const ref = Math.max(up.eventsReadingSince ?? 0, up.newestEventSeenAt ?? 0);
  return s.now - ref >= T.dataStaleMs ? "warn" : "good";
}
function feedText(s: Snapshot): string {
  const up = s.health.upstream;
  if (!up) return up === null ? "non suivi" : NA_OLD;
  const seen = up.newestEventSeenAt ? `dernière nouvelle publication reçue ${fmtAgo(up.newestEventSeenAt, s.now)}` : "aucune publication reçue depuis le démarrage";
  if (up.lastEventsReadAt === undefined) return `${seen} (non évalué : funrun trop ancien pour savoir s'il lit le flux)`;
  if (up.lastEventsReadAt == null) return "pas lu depuis le démarrage (aucun abonnement ni fenêtre de volume ne le demande) — normal";
  if (s.now - up.lastEventsReadAt >= T.feedReadingMs) return `plus lu depuis ${fmtDuration(s.now - up.lastEventsReadAt)} (aucun abonnement actif) — normal ; ${seen}`;
  return `lu ${fmtAgo(up.lastEventsReadAt, s.now)}, ${seen}`;
}

// ---------------------------------------------------------------------------
// (b) Indicateurs clés

function Indicators({ s, health }: { s: Snapshot; health: ReturnType<typeof assess> }) {
  const c = s.capacity, cfg = s.config, cg = c.cgroup;
  const w = recent(s.trend, s.now);
  const lat = s.latency?.[0];
  const svcShare = w.attempts ? w.serviceFailed / w.attempts : 0;
  const progFailed = w.failed - w.serviceFailed;
  const errTone: Tone = w.serviceFailed === 0 ? (w.attempts ? "good" : "muted")
    : w.attempts >= T.minAttempts ? (svcShare >= T.serviceFailBad ? "bad" : svcShare >= T.serviceFailWarn ? "warn" : "good") : w.serviceFailed >= 3 ? "bad" : "warn";
  const age = runnableAge(s);
  const held = c.heldBack ? Object.values(c.heldBack).reduce((n, v) => n + v, 0) : null;
  const causes = topCauses(s, 3);
  const serviceToday = causes.filter((x) => x.service).reduce((n, x) => n + x.n, 0);
  const hr = s.heldReads;
  const st = s.storage, wh = s.webhooks, rp = s.replays, ex = s.exports;
  const stx = storageShare(st);
  const exportTop = ex?.top[0];
  const throttle = cpuThrottle(cg);
  const up = s.health.upstream, gw = up?.gateway;
  const mem = cg ? memoryUse(cg) : null;
  const callSub = (x: CallStats) => `${fmt(x.ok)} appels réussis · ${fmt(x.failed)} échoués depuis le démarrage${x.lastFailureCode ? ` · dernier échec : ${x.lastFailureCode}${codeLabel(x.lastFailureCode) ? ` (${codeLabel(x.lastFailureCode)})` : ""}${x.lastFailureAt ? `, ${fmtAgo(x.lastFailureAt, s.now)}` : ""}` : ""}`;
  const callTone = (x: CallStats | undefined | null): Tone => (!x ? "na" : x.consecutiveFailures >= T.upstreamBadFailures ? "bad" : x.consecutiveFailures ? "warn" : "good");
  return (
    <section id="capacite">
      <h2>Indicateurs clés</h2>
      <div className="fr-kpis fr-kpis-main">
        <Kpi label="Exécutions en cours" value={fmt(c.running)} limit={fmt(cfg.maxRunning)} meter={[c.running, cfg.maxRunning]} tone={shareTone(c.running, cfg.maxRunning)}
          sub={`${c.runningAccounts} compte(s)`} help="Programmes qui tournent en ce moment. À la limite, les suivants attendent dans la file." />
        <Kpi label="File : jobs qui pourraient démarrer" value={c.runnable ? fmt(c.runnable.jobs) : fmt(c.queued)} tone={queueTone(s)}
          sub={age === undefined ? <>{fmt(c.queued)} jobs en file : non évalué (funrun trop ancien pour séparer ceux que leur compte retient)</>
            : <>{age == null ? "aucun n'attend" : `le plus ancien attend depuis ${fmtDuration(age)}`} · {fmt(c.queued)} en file au total{held ? `, dont ${fmt(held)} retenus par leur compte (normal)` : ""}</>}
          help={`Jobs prêts que rien ne retient côté compte : s'ils attendent, le service manque de place. Orange après ${fmtDuration(T.queueAgeWarnMs)}, rouge après ${fmtDuration(T.queueAgeBadMs)}.`} />
        <Kpi label="Échecs dus au service (15 min)" value={w.attempts ? fmtPct(svcShare) : "—"} tone={errTone}
          sub={`${fmt(w.serviceFailed)} dus au service · ${fmt(progFailed)} dus aux programmes · sur ${fmt(w.attempts)} exécutions`}
          help={`Mémoire, sandbox ou panne interne : la faute du service, pas des utilisateurs. Orange dès ${fmtPct(T.serviceFailWarn)}, rouge dès ${fmtPct(T.serviceFailBad)}.`} />
        <Kpi label={mem?.cache != null ? "Mémoire du conteneur (sans cache)" : "Mémoire du conteneur (cache compris)"} value={cg && mem ? fmtBytes(mem.used) : NA} limit={cg ? (cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée") : undefined}
          meter={cg?.memoryMaxBytes && mem ? [mem.used, cg.memoryMaxBytes] : undefined} tone={memoryTone(cg)}
          sub={cg ? <>{mem?.cache != null ? `+ ${fmtBytes(mem.cache)} de cache que le noyau libère seul · ` : ""}pic {fmtBytes(cg.memoryPeakBytes)} · <span className={cg.oomKills ? "bad" : undefined}>{fmt(cg.oomKills ?? 0)} processus tué(s) faute de mémoire</span> depuis la création du conteneur</> : undefined}
          help={mem?.cache != null ? `Tout funrun : orchestrateur (${fmtBytes(c.processRssBytes)}) et sandboxes, sans le cache de fichiers. Orange dès ${fmtPct(T.memoryWarn)}, rouge dès ${fmtPct(T.memoryBad)}.`
            : `Tout funrun, cache de fichiers compris (le noyau en libère une partie seul) : funrun trop ancien pour l'en séparer. Seuil relevé : orange dès ${fmtPct(T.memoryWithCacheWarn)}, jamais rouge.`} />
        <Kpi label="Sandboxes (un processus par compte)" value={fmt(c.sandboxes)} limit={fmt(cfg.maxSandboxes)} meter={[c.sandboxes, cfg.maxSandboxes]} tone={shareTone(c.sandboxes, cfg.maxSandboxes)}
          sub={`${fmtBytes(c.sandboxesRssBytes)} de mémoire au total${c.sandboxesStarted != null ? ` · ${fmt(c.sandboxesStarted)} démarrées depuis le lancement` : ""}`}
          help={`Processus isolés qui exécutent le code des comptes, ${fmtBytes(cfg.sandboxRssBytes)} max chacun, arrêtés après ${fmtDuration(cfg.sandboxIdleMs)} sans travail.`} />
      </div>
      <details className="fr-fold" open={health.level !== "good"}>
        <summary>Tous les indicateurs <span className="muted fr-small">— survolez un indicateur pour son explication et ses seuils · bordure : vert normal, orange à surveiller, rouge problème, hachuré non évalué (funrun trop ancien)</span></summary>
      <h3>Exécutions</h3>
      <div className="fr-kpis">
        <Kpi label="Attendent d'autres jobs" value={fmt(c.waiting)} limit={fmt(cfg.maxWaiting)} meter={[c.waiting, cfg.maxWaiting]} tone={shareTone(c.waiting, cfg.maxWaiting)}
          help="Exécutions en pause qui attendent la fin de leurs jobs enfants." />
        <Kpi label="Refus, file du compte pleine (15 min)" value={fmt(w.refused)} tone="muted"
          help={`Lancements refusés parce que le compte avait déjà ${fmt(cfg.accountQueued)} jobs en file (sa limite). Ne change pas le statut : voir « Qui consomme ».`} />
        <Kpi label="Échecs d'aujourd'hui dus au service" value={causes.length ? fmt(serviceToday) : "aucun échec"} tone={serviceToday ? "warn" : "muted"}
          sub={causes.length ? <>Causes les plus fréquentes : {causes.map((x, i) => <span key={x.name}>{i ? " · " : ""}{x.label} {fmt(x.n)} <span className="muted">({x.service ? "service" : "utilisateurs"})</span></span>)}</> : undefined}
          help="Tous comptes, depuis minuit UTC. Les erreurs des programmes sont celles des utilisateurs : normales, sans effet sur le statut." />
        <Kpi label="Durée d'une exécution (15 min)" value={lat ? latencyText(lat.wallP50Ms, lat.wallP95Ms) : NA_OLD} limit={lat ? fmtMs(cfg.execWallMs) : undefined}
          tone={!lat ? "na" : lat.wallP95Ms == null ? "muted" : shareTone(lat.wallP95Ms, cfg.execWallMs, 0.5, 0.9)}
          sub={lat ? `médiane, puis la durée sous laquelle restent 95 % des exécutions · ${fmt(lat.samples)} exécutions${lat.coveredMs < lat.windowMs ? `, sur les ${fmtDuration(lat.coveredMs)} dernières` : ""}` : undefined}
          help="Temps réel du début à la fin. La limite est la durée maximale permise ; orange si 5 % des exécutions dépassent la moitié." />
        <Kpi label="Lecture de l'historique (15 min)" value={lat ? latencyText(lat.readP50Ms, lat.readP95Ms) : NA_OLD} limit={lat ? fmtMs(cfg.execReadMs) : undefined}
          tone={!lat ? "na" : lat.readP95Ms == null ? "muted" : shareTone(lat.readP95Ms, cfg.execReadMs, 0.5, 0.9)}
          help="Temps passé à lire l'historique, par exécution (médiane · 95 % sous). La limite est le temps de lecture permis à une exécution." />
        <Kpi label="Lectures en attente" value={hr ? fmt(hr.held) : NA_OLD} limit={hr && cfg.heldReadsMax ? fmt(cfg.heldReadsMax) : undefined}
          meter={hr && cfg.heldReadsMax ? [hr.held, cfg.heldReadsMax] : undefined} tone={hr ? shareTone(hr.held, cfg.heldReadsMax) : "na"}
          sub={hr ? `pic ${fmt(hr.peak)} · ${fmt(hr.refused)} refusée(s) sur ${fmt(hr.granted + hr.refused)} depuis le démarrage` : undefined}
          help={`Clients qui attendent la fin d'une exécution sur une connexion ouverte (${cfg.heldReadsPerAccount ?? "?"} max par compte). Au plafond, ils reçoivent une réponse immédiate.`} />
      </div>
      <h3 id="ressources">Ressources</h3>
      <div className="fr-kpis">
        <Kpi label="Processus" value={cg?.pids != null ? fmt(cg.pids) : NA} limit={cg?.pidsMax ? fmt(cg.pidsMax) : undefined}
          meter={cg?.pidsMax && cg.pids != null ? [cg.pids, cg.pidsMax] : undefined} tone={cg?.pidsMax ? shareTone(cg.pids, cg.pidsMax) : "muted"}
          help="Processus et fils du conteneur. Au plafond, plus aucune sandbox ne peut démarrer." />
        {throttle
          ? <Kpi label="Freinage CPU (limite du conteneur)" value={fmtPct(throttle.share)} tone={throttle.share > T.throttleWarn ? "warn" : "good"}
              help={`Part des périodes d'ordonnancement (100 ms) où le conteneur a atteint sa limite de CPU et a dû attendre, depuis sa création. Orange au-delà de ${fmtPct(T.throttleWarn)}.`} />
          : <Kpi label="Freinage CPU (limite du conteneur)" value={cg?.cpuUsageUs ? fmtDuration((cg.cpuThrottledUs ?? 0) / 1000) : NA} tone={cg?.cpuUsageUs ? "na" : "muted"}
              sub={cg?.cpuUsageUs ? `de temps freiné depuis la création, pour ${fmtDuration(cg.cpuUsageUs / 1000)} de CPU consommé (tous cœurs)` : undefined}
              help="funrun trop ancien pour donner la part des périodes freinées : seule la durée est connue, non comparable au temps CPU (additionné sur tous les cœurs)." />}
        <Kpi label="Stockage des comptes" value={st == null ? NA_OLD : st.enabled ? fmtBytes(st.committedBytes) : "désactivé"} limit={st?.enabled ? fmtBytes(st.diskCapBytes) : undefined}
          meter={st?.enabled && stx != null ? [stx, 1] : undefined} tone={st == null ? "na" : storageTone(st)}
          sub={st?.enabled ? `${fmtPct(stx)} du plafond · ${fmt(st.accountCount)} compte(s)` : undefined}
          help={`Données que les programmes gardent (ctx.storage), tous comptes. Orange dès ${fmtPct(T.storageWarn)}, rouge dès ${fmtPct(T.storageBad)} ; au plafond, les écritures échouent.`} />
        <Kpi label="Base SQLite de funrun" value={fmtBytes(c.dbBytes)} help="Programmes, jobs, compteurs. Une seule connexion : une base qui grossit vite ralentit tout." />
      </div>
      <h3>Services appelés et fonctions annexes</h3>
      <div className="fr-kpis">
        <Kpi label="Service de données (token-api)" value={up === undefined ? NA_OLD : up === null ? "non suivi" : up.consecutiveFailures ? `${up.consecutiveFailures} échec(s) de suite` : "répond"}
          tone={callTone(up)} sub={up ? <>{callSub(up)}{!gw && <><br />Appels à la gateway compris (funrun plus ancien).</>}</> : undefined}
          help={`Historique, événements de marché, signaux de prix, replays. Rouge après ${T.upstreamBadFailures} échecs de suite.`} />
        <Kpi label="Gateway (vérification des comptes)" value={!up ? (up === null ? "non suivie" : NA_OLD) : !gw ? NA_OLD : gw.consecutiveFailures ? `${gw.consecutiveFailures} échec(s) de suite` : "répond"}
          tone={callTone(gw)} sub={gw ? callSub(gw) : undefined}
          help={`funrun demande à la gateway si un compte a droit aux fonctions. Sans réponse, les jobs ne démarrent pas. Rouge après ${T.upstreamBadFailures} échecs de suite.`} />
        <Kpi label="Flux de marché" value={feedTone(s) === "good" ? "à jour" : feedTone(s) === "warn" ? "rien de neuf" : feedTone(s) === "na" ? "—" : "pas lu"} tone={feedTone(s)}
          sub={feedText(s)} help={`funrun ne lit le flux que si un abonnement ou une fenêtre de volume en a besoin. Orange s'il le lit sans rien de nouveau depuis ${fmtDuration(T.dataStaleMs)}.`} />
        <Kpi label="Webhooks en attente" value={wh ? fmt(wh.pending) : NA_OLD}
          tone={!wh ? "na" : assessTone(s, "webhooksLate")}
          sub={wh ? `${wh.oldestPendingAgeMs != null ? `le plus ancien depuis ${fmtDuration(wh.oldestPendingAgeMs)} · ` : ""}${fmt(wh.failed)} en échec · ${fmt(wh.dropped)} perdu(s) · ${wh.slowAccounts} compte(s) au serveur lent` : undefined}
          help={`Notifications vers les serveurs des comptes (${wh ? fmt(wh.configured) : "?"} configurés). Orange après ${fmtDuration(T.webhookAgeWarnMs)} d'attente chez un compte dont le serveur répond normalement ; un serveur lent ne compte pas.`} />
        <Kpi label="Replays en cours" value={rp ? fmt(rp.active) : NA_OLD} limit={rp ? fmt(rp.limits.global) : undefined} meter={rp ? [rp.active, rp.limits.global] : undefined}
          tone={rp ? shareTone(rp.active, rp.limits.global) : "na"} sub={rp ? `${fmt(rp.startedToday)} lancé(s) aujourd'hui · ${rp.limits.concurrent} max par compte` : undefined}
          help="Rejeux d'historique (replay). Au plafond, les suivants attendent." />
        <Kpi label="Exports : compte le plus gros" value={ex ? (ex.enabled ? fmtBytes(exportTop?.bytes ?? 0) : "route désactivée") : NA_OLD}
          tone="muted"
          sub={ex ? `${fmtBytes(ex.bytes)} exportés aujourd'hui, ${fmt(ex.requests)} requête(s), ${fmt(ex.accounts)} compte(s)` : undefined}
          help="Pas de budget quotidien d'export : seules les limites par requête (taille d'une heure, heures lues, temps de lecture) et une lecture à la fois par compte s'appliquent." />
      </div>
      </details>
    </section>
  );
}

/** Couleur d'un indicateur tirée de la même règle que la santé. */
function assessTone(s: Snapshot, id: string): Tone {
  const r = assess(s).reasons.find((x) => x.id === id);
  return r ? (r.level === "bad" ? "bad" : "warn") : "good";
}

// ---------------------------------------------------------------------------
// Courbes

const dayLabel = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", { day: "numeric", month: "short", timeZone: "UTC" });
const int = (v: number) => fmt(Math.round(v));
const hours = (ms: number) => `${(ms / 3_600_000).toLocaleString("fr-FR", { maximumFractionDigits: ms < 36_000_000 ? 2 : 1 })} h`;

/** Petits graphes sur un même axe de temps : 24 h par 5 min, ou 30 jours. */
function Charts({ s, now }: { s: Snapshot; now: number }) {
  const [range, setRange] = useState<"24h" | "30d">("24h");
  return (
    <section id="courbes">
      <div className="fr-section-head">
        <h2>Activité</h2>
        <span className="fr-tabs" role="group" aria-label="Période">
          <button aria-pressed={range === "24h"} onClick={() => setRange("24h")}>24 dernières heures</button>
          <button aria-pressed={range === "30d"} onClick={() => setRange("30d")}>30 derniers jours</button>
        </span>
      </div>
      <p className="muted fr-small">Une valeur par {range === "24h" ? "période de 5 min" : "jour (UTC)"}. Survolez un graphe : même instant sur tous, toutes les valeurs dans l'info-bulle. Pointillé rouge : limite ; zone grise : funrun arrêté ; trait vertical : redémarrage.</p>
      {range === "24h" ? <Day s={s} now={now} /> : <Month s={s} />}
    </section>
  );
}

function Day({ s, now }: { s: Snapshot; now: number }) {
  const slots = useMemo(() => trendSlots(s.trend, s.now), [s.trend, s.now]);
  const end = s.now - (s.now % BUCKET_MS);
  const start = end - (slots.length - 1) * BUCKET_MS;
  // Avant le premier enregistrement (déploiement neuf) : pas une panne, pas de zone grise.
  const first = slots.findIndex((b) => b != null);
  const off = slots.map((b, i) => b == null && first >= 0 && i > first);
  const holes = gaps(slots, s.now);
  const cfg = s.config;
  const val = (f: (b: NonNullable<(typeof slots)[number]>) => number | null) => slots.map((b) => (b ? f(b) : null));
  const hasWall = s.trend.some((b) => b.ranAttempts != null);
  const last = slots.findLast((b) => b != null) ?? null;
  const metrics: Metric[] = [
    { label: "Exécutions terminées", values: val((b) => b.attempts), color: "var(--accent)", format: int },
    { label: "Échecs dus au service", values: val((b) => b.serviceFailed), color: "var(--bad)", format: int, tone: last?.serviceFailed ? "bad" : undefined },
    { label: "Échecs des programmes", values: val((b) => b.failed - b.serviceFailed), color: "var(--warn)", format: int },
    { label: "Refus (file du compte pleine)", values: val((b) => b.refused), color: "var(--ref)", format: int },
    { label: "Exécutions simultanées (max)", values: val((b) => b.maxRunning), color: "var(--accent)", format: int, limit: { value: cfg.maxRunning, label: `limite ${cfg.maxRunning}` } },
    { label: "File d'attente (max)", values: val((b) => b.maxReady), color: "var(--ref)", format: int },
    { label: "Sandboxes ouvertes (max)", values: val((b) => b.maxSandboxes), color: "var(--good)", format: int, limit: { value: cfg.maxSandboxes, label: `limite ${cfg.maxSandboxes}` } },
    ...(hasWall ? [{ label: "Durée moyenne d'une exécution", values: slots.map(avgWall), color: "var(--good)", format: (v: number) => fmtMs(v), limit: { value: cfg.execWallMs, label: `limite ${fmtMs(cfg.execWallMs)}` } }] : []),
  ];
  const hhmm = (t: number) => new Date(t).toLocaleTimeString("fr-FR", { hour: "2-digit", minute: "2-digit" });
  const axis: [number, string][] = [];
  slots.forEach((_, i) => { const t = start + i * BUCKET_MS; if (t % (6 * 3_600_000) === 0) axis.push([i, fmtClock(t, now)]); });
  axis.push([slots.length - 1, "maintenant"]);
  const markers = downtimes(s.starts)
    .map((d) => ({ i: Math.round((d.to - start) / BUCKET_MS), tone: d.clean ? "muted" as const : "bad" as const, text: `${d.clean ? "Redémarrage" : "Redémarrage après un arrêt brutal"} à ${hhmm(d.to)} (${fmtDuration(d.to - d.from)} d'arrêt)` }))
    .filter((m) => m.i >= 0 && m.i < slots.length);
  if (!s.trend.some((b) => b.attempts > 0 || b.maxRunning > 0 || b.maxReady > 0 || b.maxSandboxes > 0)) return <p className="fr-empty muted">Aucune exécution sur les 24 dernières heures : rien à tracer.</p>;
  return (
    <>
      <MetricGrid metrics={metrics} off={off} axis={axis} markers={markers} current="dernière période de 5 min"
        pointLabel={(i) => `${hhmm(start + i * BUCKET_MS)} – ${hhmm(start + (i + 1) * BUCKET_MS)}`} />
      {!hasWall && <p className="muted fr-small">Durée moyenne d'une exécution : {NA_OLD}.</p>}
      {holes.length > 0 && <p className="warn fr-small">funrun ne tournait pas : {holes.map((g) => `${fmtTime(g.from)} → ${g.to > s.now ? "maintenant" : fmtTime(g.to)} (${fmtDuration(g.to - g.from)})`).join(" · ")}</p>}
    </>
  );
}

function Month({ s }: { s: Snapshot }) {
  const days = dailySeries(undefined, s.now).map((d) => d.day);
  const byDay = new Map(s.days.map((d) => [d.day, d]));
  const col = (f: (u: Usage) => number) => days.map((d) => { const u = byDay.get(d); return u ? f(u) : 0; });
  const metrics: Metric[] = [
    { label: "Exécutions terminées", values: col((u) => u.attempts), color: "var(--accent)", format: int },
    { label: "Échecs dus au service", values: col((u) => serviceFailed(u.outcomes)), color: "var(--bad)", format: int },
    { label: "Échecs des programmes", values: col((u) => failed(u.outcomes) - serviceFailed(u.outcomes)), color: "var(--warn)", format: int },
    { label: "Refus (file du compte pleine)", values: col((u) => u.outcomes.refused ?? 0), color: "var(--ref)", format: int },
    { label: "Temps CPU", values: col((u) => u.cpuMs), color: "var(--good)", format: hours },
    { label: "Temps de lecture", values: col((u) => u.readMs), color: "var(--good)", format: hours },
    { label: "Données lues", values: col((u) => u.readBytes), color: "var(--accent)", format: (v) => fmtBytes(v) },
    { label: "Sorties", values: col((u) => u.outputBytes), color: "var(--accent)", format: (v) => fmtBytes(v) },
  ];
  if (!s.days.some((d) => d.attempts > 0 || d.outcomes.refused)) return <p className="fr-empty muted">Aucune exécution enregistrée sur les 30 derniers jours.</p>;
  return (
    <MetricGrid metrics={metrics} off={days.map(() => false)} current="aujourd'hui (journée en cours)"
      axis={[[0, dayLabel(days[0])], [10, dayLabel(days[10])], [20, dayLabel(days[20])], [days.length - 1, "aujourd'hui"]]}
      pointLabel={(i) => `${dayLabel(days[i])} (UTC)${i === days.length - 1 ? ", en cours" : ""}`} />
  );
}

// ---------------------------------------------------------------------------
// (c) Qui consomme

type SortBy = "cpu" | "read" | "attempts" | "failed" | "output";
const METRICS: Record<SortBy, { label: string; of: (u: Usage) => number }> = {
  cpu: { label: "CPU", of: (u) => u.cpuMs },
  read: { label: "temps de lecture", of: (u) => u.readMs },
  attempts: { label: "exécutions", of: (u) => u.attempts },
  failed: { label: "échecs", of: (u) => failed(u.outcomes) },
  output: { label: "sorties", of: (u) => u.outputBytes },
};
const ROWS = 10;

function Consumers({ s, name }: { s: Snapshot; name: Name }) {
  const [period, setPeriod] = useState<"today" | "month">("today");
  const [metric, setMetric] = useState<SortBy | "attention">("attention");
  const [all, setAll] = useState(false);
  const [open, setOpen] = useState<string | null>(null);
  const cap = s.config.sandboxRssBytes;
  const by = metric === "attention" ? null : METRICS[metric];
  const accounts = useMemo(() => {
    // « À surveiller » : échecs dus au service, puis sandbox presque pleine, puis taux d'échec ; à égalité, l'ordre de funrun.
    const key = (a: Account): number[] => by ? [by.of(a[period])]
      : [serviceFailed(a[period].outcomes), a.sandbox && a.sandbox.rssBytes >= cap * 0.8 ? 1 : 0, a[period].attempts ? failed(a[period].outcomes) / a[period].attempts : 0];
    return s.accounts.map((a, i) => ({ a, i, k: key(a) })).sort((x, y) => {
      for (let j = 0; j < x.k.length; j++) if (x.k[j] !== y.k[j]) return y.k[j] - x.k[j];
      return x.i - y.i;
    }).map((x) => x.a);
  }, [s.accounts, by, period, cap]);
  const shown = all ? accounts : accounts.slice(0, ROWS);
  const o = s.otherAccounts;
  const hasDaily = s.accounts.some((a) => a.daily);
  const cause = (u: Usage) => {
    const c = mainCause(u.outcomes);
    return c ? <span className={c.service ? "bad" : "warn"}>{OUTCOME_LABELS[c.kind]} ×{fmt(c.n)}</span> : <span className="muted">—</span>;
  };
  const Th = ({ k, children }: { k: SortBy; children: React.ReactNode }) => (
    <th className="num fr-sort" aria-sort={metric === k ? "descending" : undefined} onClick={() => setMetric(k)} title="Trier par cette colonne">{children}{metric === k ? " ▾" : ""}</th>
  );
  return (
    <section id="qui">
      <div className="fr-section-head">
        <h2>Comptes</h2>
        <span className="fr-tabs" role="group" aria-label="Période">
          <button aria-pressed={period === "today"} onClick={() => setPeriod("today")}>Aujourd'hui (UTC)</button>
          <button aria-pressed={period === "month"} onClick={() => setPeriod("month")}>30 jours</button>
        </span>
      </div>
      <p className="muted fr-small">
        {fmt(s.accountCount)} compte(s) actifs ou mesurés, les {s.accounts.length} plus occupés listés{o ? `, ${fmt(o.accounts)} autres regroupés en bas` : ""}.
        {" "}Tri : <button className="fr-link" aria-pressed={metric === "attention"} onClick={() => setMetric("attention")}>à surveiller d'abord</button> ou cliquer un titre de colonne. Cliquer une ligne pour le détail.
      </p>
      {accounts.length === 0 ? <p className="muted">Aucun compte actif.</p> : (
        <div className="fr-scroll">
          <table className="fr-table">
            <thead><tr><th>Compte</th><th>30 jours</th><Th k="attempts">Exécutions</Th><Th k="failed">Échecs</Th><th>Cause principale</th><Th k="cpu">CPU</Th><th>Sandbox</th><th className="num">En cours / file</th></tr></thead>
            <tbody>
              {shown.map((a: Account) => {
                const u = a[period], f = failed(u.outcomes), svc = serviceFailed(u.outcomes);
                const days = dailySeries(a.daily, s.now);
                const isOpen = open === a.account;
                return (
                  <Fragment key={a.account}>
                    <tr className={`fr-row${isOpen ? " fr-open" : ""}`} onClick={() => setOpen(isOpen ? null : a.account)} aria-expanded={isOpen}>
                      <td><AccountCell id={a.account} name={name} /></td>
                      <td onClick={(e) => e.stopPropagation()}>{a.daily
                        ? <Sparkline values={days.map((d) => d.attempts)} label={`Exécutions par jour sur 30 jours, ${name(a.account)}`}
                            tip={(i) => <><b>{dayLabel(days[i].day)}</b><br />{fmt(days[i].attempts)} exécutions<br />
                              <span className={days[i].service ? "bad" : days[i].failed ? "warn" : "muted"}>{fmt(days[i].failed)} échec(s){days[i].service ? `, dont ${fmt(days[i].service)} dus au service` : ""}</span></>} />
                        : <span className="muted" title={hasDaily ? undefined : NA_OLD}>—</span>}</td>
                      <td className="num">{fmt(u.attempts)}</td>
                      <td className={`num ${svc ? "bad" : f ? "warn" : "muted"}`} title={`${fmt(f)} échec(s), dont ${fmt(svc)} dus au service`}>{u.attempts ? fmtPct(f / u.attempts) : "—"}</td>
                      <td>{cause(u)}</td>
                      <td className="num">{fmtDuration(u.cpuMs)}</td>
                      <td className="fr-sbx" title={a.sandbox ? `${fmtBytes(a.sandbox.rssBytes)} sur ${fmtBytes(cap)} permis` : undefined}>{a.sandbox
                        ? <><Meter value={a.sandbox.rssBytes} max={cap} tone={shareTone(a.sandbox.rssBytes, cap, 0.8)} /><span className="muted fr-small">{fmtBytes(a.sandbox.rssBytes)} · {a.sandbox.active ? `${a.sandbox.active} active(s)` : `inactive ${fmtDuration(a.sandbox.idleMs)}`}</span></>
                        : <span className="muted">aucune</span>}</td>
                      <td className="num">{a.running}{a.waiting ? <span className="muted"> +{a.waiting}</span> : null} / {fmt(a.queued)}
                        {a.heldBy && a.ready ? <><br /><span className="muted fr-small" title={a.oldestReadyAt ? `Le plus ancien attend depuis ${fmtDuration(s.now - a.oldestReadyAt)}` : undefined}>{fmt(a.ready)} prêts retenus : {HELD_BY_LABELS[a.heldBy]}</span></> : null}</td>
                    </tr>
                    {isOpen && (
                      <tr className="fr-open"><td colSpan={8}>
                        <div className="fr-detail">
                          <div><span className="muted">Résultats</span><br /><Outcomes o={u.outcomes} /></div>
                          <div><span className="muted">Lecture</span><br />{fmtDuration(u.readMs)} · {fmtBytes(u.readBytes)}</div>
                          <div><span className="muted">Sorties</span><br />{fmtBytes(u.outputBytes)}</div>
                          <div><span className="muted">Workflows actifs</span><br />{fmt(a.workflows)}</div>
                          {a.sandbox && <div><span className="muted">Sandbox</span><br />démarrée {fmtTime(a.sandbox.startedAt)} · {a.sandbox.bundles} programme(s) chargé(s)</div>}
                        </div>
                      </td></tr>
                    )}
                  </Fragment>
                );
              })}
              {o && (all || accounts.length <= ROWS) && (
                <tr className="muted">
                  <td>{fmt(o.accounts)} autres comptes</td><td />
                  <td className="num">{fmt(o[period].attempts)}</td>
                  <td className="num">{o[period].attempts ? fmtPct(failed(o[period].outcomes) / o[period].attempts) : "—"}</td>
                  <td>{cause(o[period])}</td>
                  <td className="num">{fmtDuration(o[period].cpuMs)}</td>
                  <td>{o.sandboxes} sandbox(es)</td>
                  <td className="num">{o.running} / {fmt(o.queued)}</td>
                </tr>
              )}
            </tbody>
          </table>
          {accounts.length > ROWS && <button className="fr-more" onClick={() => setAll(!all)}>{all ? `Afficher les ${ROWS} premiers` : `Afficher les ${accounts.length} comptes listés`}</button>}
        </div>
      )}
      <Programs s={s} name={name} />
      <Others s={s} name={name} />
    </section>
  );
}

/** Tous les résultats d'une période, échecs dus au service en rouge. */
function Outcomes({ o }: { o: Usage["outcomes"] }) {
  const parts = OUTCOMES.filter((k) => o[k]).map((k) => (
    <span key={k} className={`nowrap ${k === "ok" ? "good" : SERVICE_OUTCOMES.includes(k) ? "bad" : k === "refused" || k === "cancelled" ? "muted" : "warn"}`}>{OUTCOME_LABELS[k]} {fmt(o[k])}</span>
  ));
  return parts.length ? <span className="fr-outcomes">{parts}</span> : <span className="muted">aucune exécution</span>;
}

function Programs({ s, name }: { s: Snapshot; name: Name }) {
  const p = s.programs;
  const [by, setBy] = useState<"cpu" | "failed">("cpu");
  const rows = useMemo(() => (p ? [...p.top].sort((a, b) => (by === "cpu" ? b.cpuMs - a.cpuMs : b.failed + b.refused - (a.failed + a.refused))).slice(0, ROWS) : []), [p, by]);
  return (
    <>
      <h3>Programmes <span className="muted fr-small">(dernière heure environ)</span></h3>
      {!p ? <p className="muted">{NA_OLD}.</p> : (
        <>
          <div className="row fr-small">
            <label>Trier par <select value={by} onChange={(e) => setBy(e.target.value as "cpu" | "failed")}><option value="cpu">CPU</option><option value="failed">échecs et refus</option></select></label>
            <span className="muted">Depuis {fmtTime(p.since)} (une à deux heures, remis à zéro au redémarrage) · {fmt(p.programCount)} programme(s) actif(s), comptés par compte (un même nom dans deux comptes compte deux fois){p.untracked ? ` · ${fmt(p.untracked)} exécution(s) non suivies (trop de programmes)` : ""}.</span>
          </div>
          {rows.length === 0 ? <p className="muted">Aucune exécution depuis {fmtTime(p.since)}.</p> : (
            <div className="fr-scroll">
              <table className="fr-table">
                <thead><tr><th>Programme</th><th>Compte</th><th className="num">Exécutions</th><th className="num">Échecs</th><th>Dernière erreur</th><th className="num">CPU</th><th className="num">Lecture</th><th className="num">Durée moyenne</th></tr></thead>
                <tbody>
                  {rows.map((r) => (
                    <tr key={`${r.account}/${r.program}`}>
                      <td><code>{r.program}</code></td>
                      <td><AccountCell id={r.account} name={name} /></td>
                      <td className="num">{fmt(r.attempts)}{r.refused ? <><br /><span className="muted">{fmt(r.refused)} refus (file pleine)</span></> : null}</td>
                      <td className={`num ${r.serviceFailed ? "bad" : r.failed ? "warn" : "muted"}`}>{fmt(r.failed)}{r.serviceFailed ? <><br />{fmt(r.serviceFailed)} dus au service</> : null}</td>
                      <td>{r.lastCode ? <CodeText code={r.lastCode} /> : <span className="muted">—</span>}</td>
                      <td className="num">{fmtDuration(r.cpuMs)}</td>
                      <td className="num">{fmtDuration(r.readMs)}</td>
                      <td className="num">{r.attempts ? fmtMs(r.wallMs / r.attempts) : "—"}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </>
  );
}

/** Stockage, webhooks, exports, sandboxes : repliés, ouverts d'office s'il y a un problème. */
function Others({ s, name }: { s: Snapshot; name: Name }) {
  const st = s.storage && s.storage.enabled ? s.storage : null;
  const hooks = s.webhooks?.accounts.filter((a) => a.pending > 0 || a.failed > 0) ?? [];
  const ex = s.exports;
  const sandboxes = s.sandboxes;
  const hot = sandboxes.filter((b) => b.rssBytes >= s.config.sandboxRssBytes * 0.8).length;
  return (
    <>
      {st && st.accounts.length > 0 && (
        <details open={st.committedBytes >= st.diskCapBytes * T.storageWarn}>
          <summary>Stockage par compte <span className="muted">— les {st.accounts.length} plus gros sur {fmt(st.accountCount)}</span></summary>
          <div className="fr-scroll"><table className="fr-table">
            <thead><tr><th>Compte</th><th className="num">Utilisé</th><th className="num">Part du plafond</th><th className="num">Objets</th><th>Par espace</th></tr></thead>
            <tbody>{st.accounts.map((a) => (
              <tr key={a.account}><td><AccountCell id={a.account} name={name} /></td><td className="num">{fmtBytes(a.committedBytes)}</td>
                <td className="num">{fmtPct(a.committedBytes / Math.max(1, st.diskCapBytes))}</td><td className="num">{fmt(a.objects)}</td>
                <td className="fr-small">{Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ")}</td></tr>
            ))}</tbody>
          </table></div>
        </details>
      )}
      {hooks.length > 0 && (
        <details open>
          <summary>Webhooks en retard ou en échec <span className="muted">— {hooks.length} compte(s)</span></summary>
          <div className="fr-scroll"><table className="fr-table">
            <thead><tr><th>Compte</th><th className="num">En attente</th><th className="num">Plus ancien</th><th className="num">Échoués</th><th className="num">Perdus</th><th>État</th></tr></thead>
            <tbody>{hooks.map((a) => (
              <tr key={a.account}><td><AccountCell id={a.account} name={name} /></td><td className="num">{fmt(a.pending)}</td>
                <td className="num">{a.oldestPendingAgeMs != null ? fmtDuration(a.oldestPendingAgeMs) : "—"}</td>
                <td className={`num ${a.failed ? "bad" : ""}`}>{fmt(a.failed)}</td><td className="num">{fmt(a.dropped)}</td>
                <td>{!a.enabled ? "désactivé" : a.slow ? <span className="warn">lent</span> : "normal"}</td></tr>
            ))}</tbody>
          </table></div>
        </details>
      )}
      {ex && ex.top.length > 0 && (
        <details>
          <summary>Exports d'aujourd'hui par compte <span className="muted">— {ex.top.length} compte(s)</span></summary>
          <div className="fr-scroll"><table className="fr-table">
            <thead><tr><th>Compte</th><th className="num">Requêtes</th><th className="num">Volume</th><th className="num">Temps de lecture</th></tr></thead>
            <tbody>{ex.top.map((a) => (
              <tr key={a.account}><td><AccountCell id={a.account} name={name} /></td><td className="num">{fmt(a.requests)}</td><td className="num">{fmtBytes(a.bytes)}</td>
                <td className="num">{fmtDuration(a.readMs)}</td></tr>
            ))}</tbody>
          </table></div>
        </details>
      )}
      {sandboxes.length > 0 && (
        <details open={hot > 0}>
          <summary>Sandboxes ouvertes <span className="muted">— {sandboxes.length}{hot ? `, dont ${hot} au-delà de 80 % de leur mémoire` : ""}</span></summary>
          <div className="fr-scroll"><table className="fr-table">
            <thead><tr><th>Compte</th><th className="num">Mémoire</th><th className="num">Exécutions actives</th><th className="num">Inactive depuis</th><th className="num">Programmes chargés</th><th>Démarrée</th></tr></thead>
            <tbody>{sandboxes.map((b) => (
              <tr key={b.pid}><td><AccountCell id={b.account} name={name} /></td>
                <td className={`num ${b.rssBytes >= s.config.sandboxRssBytes * 0.8 ? "bad" : ""}`}>{fmtBytes(b.rssBytes)} <span className="muted">/ {fmtBytes(s.config.sandboxRssBytes)}</span></td>
                <td className="num">{b.active}</td><td className="num">{b.active ? "—" : fmtDuration(b.idleMs)}</td><td className="num">{b.bundles}</td><td>{fmtTime(b.startedAt)}</td></tr>
            ))}</tbody>
          </table></div>
        </details>
      )}
    </>
  );
}

// ---------------------------------------------------------------------------
// (d) Événements

function Events({ s, name, now }: { s: Snapshot; name: Name; now: number }) {
  const [programs, setPrograms] = useState(false);
  const [all, setAll] = useState(false);
  const events = useMemo(() => timeline(s, { programs, limit: 200 }), [s, programs]);
  const shown = all ? events : events.slice(0, 15);
  const codes = useMemo(() => topCodes(s, s.now - 24 * 3_600_000), [s]);
  return (
    <section id="evenements">
      <h2>Événements récents</h2>
      <div className="row fr-small">
        <label><input type="checkbox" checked={programs} onChange={(e) => setPrograms(e.target.checked)} /> inclure les échecs des programmes (erreurs des utilisateurs)</label>
        {codes.length > 0 && <span className="muted">Codes d'erreur les plus vus (24 h) : {codes.map((c, i) => <span key={c.code}>{i ? ", " : ""}<CodeText code={c.code} bad={c.service} /> ×{fmt(c.n)}</span>)}</span>}
      </div>
      {events.length === 0 ? <p className="muted">Aucun incident, échec dû au service ni redémarrage enregistré{programs ? ", ni échec de programme" : ""}.</p> : (
        <div className="fr-scroll">
          <table className="fr-table">
            <thead><tr><th>Quand</th><th>Type</th><th>Quoi</th><th>Compte / programme</th><th className="num">Fois</th><th>Détail</th></tr></thead>
            <tbody>
              {shown.map((e, i) => (
                <tr key={i}>
                  <td className="nowrap" title={fmtTime(e.until)}>{fmtAgo(e.until, now)}<br /><span className="muted">{fmtClock(e.until, now)}{e.count > 1 && e.at !== e.until ? `, depuis ${fmtClock(e.at, now)}` : ""}</span></td>
                  <td className="nowrap"><Dot tone={e.tone} />{e.kind}</td>
                  <td>{e.title}{e.code && <><br /><CodeText code={e.code} bad={e.tone === "bad"} /></>}</td>
                  <td>{e.account ? <AccountCell id={e.account} name={name} /> : <span className="muted">—</span>}{e.program && <><br /><code>{e.program}</code></>}</td>
                  <td className="num">{fmt(e.count)}</td>
                  <td className="fr-small">{e.detail ?? ""}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {events.length > 15 && <button className="fr-more" onClick={() => setAll(!all)}>{all ? "Afficher les 15 plus récents" : `Afficher les ${events.length} événements`}</button>}
        </div>
      )}
      <p className="muted fr-small">funrun garde les 50 derniers de chaque liste (échecs des programmes, échecs dus au service, incidents) ; une répétition dans les 10 minutes est comptée sur la même ligne (« Fois »).
        {Object.keys(s.incidentCounts).length > 0 && <> Incidents depuis le démarrage : {Object.entries(s.incidentCounts).map(([k, v]) => `${codeLabel(k) ?? k} (${k}) ${fmt(v)}`).join(", ")}.</>}</p>
    </section>
  );
}

// ---------------------------------------------------------------------------
// (e) Réglages

function Settings({ s }: { s: Snapshot }) {
  const cfg = s.config;
  const sw = cfg.sandboxSwitches;
  const rows: [string, string, string][] = [
    ["Exécutions simultanées", fmt(cfg.maxRunning), "tous comptes"],
    ["Sandboxes", fmt(cfg.maxSandboxes), `${fmtBytes(cfg.sandboxRssBytes)} de mémoire chacune, arrêt après ${fmtDuration(cfg.sandboxIdleMs)} d'inactivité`],
    ["Par compte", `${cfg.accountParallel} en parallèle`, `${fmt(cfg.accountQueued)} jobs en file au plus (au-delà : refus)`],
    ["Par exécution", `${fmtMs(cfg.execWallMs)} de durée`, `CPU ${fmtMs(cfg.execCpuMs)}, lecture ${fmtMs(cfg.execReadMs)}, tas ${fmtBytes(cfg.execHeapBytes)}`],
    ["Par workflow", `CPU ${fmtMs(cfg.workflowCpuMs)}`, `lecture ${fmtMs(cfg.workflowReadMs)} et ${fmtBytes(cfg.workflowReadBytes)}`],
    ["Lectures en attente", cfg.heldReadsMax != null ? fmt(cfg.heldReadsMax) : NA_OLD, cfg.heldReadsPerAccount != null ? `${cfg.heldReadsPerAccount} par compte` : ""],
  ];
  if (s.replays) rows.push(["Replays", `${s.replays.limits.global} en même temps`, `${s.replays.limits.concurrent} par compte, CPU ${fmtMs(s.replays.limits.cpuMs)}, lecture ${fmtBytes(s.replays.limits.readBytes)}`]);
  const xl = s.exports?.limits;
  if (xl?.maxBytes != null) rows.push(["Exports", `${fmtBytes(xl.maxBytes)} par heure exportée`, `par requête : ${xl.maxHours ?? "?"} h lues, ${xl.readMs != null ? fmtMs(xl.readMs) : "?"} de lecture ; ${xl.global ?? "?"} lectures à la fois (une par compte) ; pas de budget quotidien`]);
  if (s.storage?.enabled) rows.push(["Stockage des comptes", fmtBytes(s.storage.diskCapBytes), "tous comptes ; au-delà, les écritures échouent"]);
  return (
    <section id="reglages">
      <details className="fr-fold">
      <summary><h2 className="fr-inline">Réglages en vigueur</h2> <span className="muted fr-small">— limites, chemin de lecture, seuils des couleurs, version</span></summary>
      <div className="fr-scroll"><table className="fr-table fr-settings"><tbody>{rows.map(([k, v, d]) => <tr key={k}><th>{k}</th><td>{v}</td><td className="muted">{d}</td></tr>)}</tbody></table></div>
      <h3>Chemin de lecture des sandboxes</h3>
      {sw === undefined ? <p className="muted">{NA_OLD}.</p> : Object.keys(sw).length === 0
        ? <p className="muted">Aucune variable posée : décodeur, lectures par lots et chemin de lecture sont aux réglages par défaut (lectures par lots désactivées).</p>
        : (
          <>
            <p className="muted fr-small">Variables transmises à chaque sandbox au démarrage de funrun (docs/READ_PATH.md). Une variable absente garde sa valeur par défaut.</p>
            <div className="fr-scroll"><table className="fr-table fr-settings"><tbody>{Object.entries(sw).map(([k, v]) => <tr key={k}><th><code>{k}</code></th><td><code>{v}</code></td></tr>)}</tbody></table></div>
          </>
        )}
      <details>
        <summary>Seuils utilisés par cette page pour les couleurs</summary>
        <p className="fr-small">Seule une gêne du service change la couleur ; ce qu'un compte s'inflige à lui-même est une note (voir l'en-tête de dashboard/lib/funrunHealth.ts).</p>
        <ul className="fr-small">
          <li>Échecs dus au service sur 15 min : orange dès {fmtPct(T.serviceFailWarn)}, rouge dès {fmtPct(T.serviceFailBad)} (avec au moins {T.minAttempts} exécutions ; en dessous, orange dès 1 échec, rouge dès 3).</li>
          <li>Capacités (exécutions, sandboxes, lectures en attente, processus) : orange dès {fmtPct(T.busyWarn)}, rouge à la limite.</li>
          <li>File : seulement les jobs qui pourraient démarrer (leur compte a une place libre, programme pas en déploiement, compte non refusé) ; orange après {fmtDuration(T.queueAgeWarnMs)} d'attente du plus ancien, rouge après {fmtDuration(T.queueAgeBadMs)}. Les jobs retenus par leur compte : note.</li>
          <li>Mémoire du conteneur sans le cache que le noyau libère seul : orange dès {fmtPct(T.memoryWarn)}, rouge dès {fmtPct(T.memoryBad)} (funrun plus ancien, cache compris : orange dès {fmtPct(T.memoryWithCacheWarn)}). Stockage, part donnée par funrun : {fmtPct(T.storageWarn)} / {fmtPct(T.storageBad)}.</li>
          <li>Webhooks : orange après {fmtDuration(T.webhookAgeWarnMs)} d'attente, rouge après {fmtDuration(T.webhookAgeBadMs)}, chez un compte dont le serveur répond normalement ; serveur lent : note.</li>
          <li>Service de données et gateway, comptés à part : rouge après {T.upstreamBadFailures} échecs de suite, orange après un échec de moins de {fmtDuration(T.upstreamRecentMs)}.</li>
          <li>Flux de marché : orange si funrun le lit et ne reçoit rien de nouveau depuis {fmtDuration(T.dataStaleMs)} ; pas lu (aucun abonnement) : rien à évaluer.</li>
          <li>Redémarrage récent : moins de {fmtDuration(T.restartRecentMs)} ; incidents récents : moins de {fmtDuration(T.incidentRecentMs)}.</li>
          <li>Notes, sans effet sur le statut : refus (file du compte pleine), échecs des programmes dès {fmtPct(T.programFailWarn)}, comptes retenus par leurs limites, webhooks lents.</li>
          <li>Cause probable : mémoire pleine, redémarrage, service de données ou gateway injoignable, exécutions au maximum ; leurs conséquences habituelles sont repliées dessous.</li>
        </ul>
      </details>
      <p className="muted fr-small">Version <code>{s.version}</code>, démarrée le {fmtTime(s.startedAt)}. Instantané pris à {fmtTime(s.now)} (funrun le garde 10 s en cache).</p>
      </details>
    </section>
  );
}
