"use client";
// État de funrun pour les administrateurs. Lu à la demande (action Convex ->
// gateway -> funrun) toutes les 15 s tant que l'onglet est visible ; rien
// n'est stocké dans Convex.
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useAction, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";
import { Loading } from "@/components/ui";
import { fmt } from "@/lib/format";
import {
  OUTCOMES, OUTCOME_LABELS, budgetShare, displayedAccounts, REFRESH_MS, SERVICE_OUTCOMES, downtimes, failed, fmtBytes, fmtDuration, fmtTime, gaps, refreshBanner, trendSlots,
  type Account, type Entry, type OutcomeName, type Outcomes, type Refresh, type Snapshot, type Usage,
} from "@/lib/funrun";

function Meter({ value, max }: { value: number; max: number }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return <div className={`meter ${pct > 90 ? "bad" : pct > 70 ? "warn" : ""}`}><span style={{ width: `${pct}%` }} /></div>;
}

function Stat({ label, value, sub, tone, meter }: { label: string; value: React.ReactNode; sub?: React.ReactNode; tone?: string; meter?: [number, number] }) {
  return (
    <div>
      <span className="muted">{label}</span>
      <strong className={tone}>{value}</strong>
      {sub && <span className="muted">{sub}</span>}
      {meter && <Meter value={meter[0]} max={meter[1]} />}
    </div>
  );
}

/** Rafraîchit tant que l'onglet est visible ; jamais deux appels en même temps. */
function useFunrun(enabled: boolean) {
  const fetchSnapshot = useAction(api.funrun.snapshot);
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [refresh, setRefresh] = useState<Refresh>({ lastOk: null, lastError: null });
  const busy = useRef(false);
  const run = useCallback(async () => {
    if (busy.current || document.visibilityState !== "visible") return;
    busy.current = true;
    try {
      const r = await fetchSnapshot({});
      if (r.ok) {
        setSnapshot(r.snapshot as unknown as Snapshot);
        setRefresh((p) => ({ ...p, lastOk: r.fetchedAt }));
      } else {
        setRefresh((p) => ({ ...p, lastError: { at: r.fetchedAt, error: r.error, detail: r.detail } }));
      }
    } catch (e) {
      setRefresh((p) => ({ ...p, lastError: { at: Date.now(), error: "action_failed", detail: String(e).slice(0, 120) } }));
    } finally {
      busy.current = false;
    }
  }, [fetchSnapshot]);
  useEffect(() => {
    if (!enabled) return;
    void run();
    const timer = setInterval(() => void run(), REFRESH_MS);
    const onVisible = () => { if (document.visibilityState === "visible") void run(); };
    document.addEventListener("visibilitychange", onVisible);
    return () => { clearInterval(timer); document.removeEventListener("visibilitychange", onVisible); };
  }, [enabled, run]);
  return { snapshot, refresh, run };
}

function useNow(every = 1000) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => { const t = setInterval(() => setNow(Date.now()), every); return () => clearInterval(t); }, [every]);
  return now;
}

export default function Functions() {
  const me = useQuery(api.me.get);
  const isAdmin = me?.role === "admin";
  const { snapshot: s, refresh, run } = useFunrun(isAdmin);
  // Seulement les profils des comptes affichés (pas toute la table) ; mêmes
  // arguments tant que la liste ne change pas, donc un seul abonnement.
  const key = displayedAccounts(s).join(",");
  const ids = useMemo(() => (key ? key.split(",") : []), [key]);
  const emails = useQuery(api.admin.emails, isAdmin && ids.length ? { ids } : "skip");
  const now = useNow();
  const [period, setPeriod] = useState<"today" | "month">("today");
  if (me === undefined) return <Loading />;
  if (!isAdmin) return <main>Accès réservé aux administrateurs.</main>;
  const name = (account?: string) => (account ? emails?.[account] ?? account : "—");
  const banner = refreshBanner(refresh, now);
  return (
    <main style={{ maxWidth: 1240 }}>
      <Nav />
      <h1>Fonctions hébergées (funrun)</h1>
      <div className={`notice ${banner.tone === "bad" ? "bad" : ""}`} role="status">
        <span className="row"><strong className={banner.tone}>{banner.tone === "good" ? "●" : banner.tone === "bad" ? "▲" : "…"}</strong> {banner.text}
          <button onClick={() => void run()}>Actualiser</button></span>
        <span className="muted">Mise à jour toutes les {REFRESH_MS / 1000} s tant que cette page est visible. Pas d'alerte automatique : un problème n'apparaît qu'ici et dans les logs.</span>
      </div>
      {s && banner.tone === "bad" && refresh.lastOk != null && (
        <p className="bad">Chiffres ci-dessous : dernière réponse reçue ({fmtTime(refresh.lastOk)}), pas l'état actuel.</p>
      )}
      {s && (
        <div style={banner.tone === "bad" ? { opacity: 0.5 } : undefined}>
          <Body s={s} now={now} name={name} period={period} setPeriod={setPeriod} />
        </div>
      )}
    </main>
  );
}

function Body({ s, now, name, period, setPeriod }: { s: Snapshot; now: number; name: (a?: string) => string; period: "today" | "month"; setPeriod: (p: "today" | "month") => void }) {
  const c = s.capacity, cfg = s.config, h = s.health, cg = c.cgroup;
  const probeTone = h.probe == null ? "warn" : h.probe.ok ? "good" : "bad";
  const live = h.liveIndex;
  return (
    <>
      <h2>Santé</h2>
      <div className="stats">
        <Stat label="Version" value={<code>{s.version.slice(0, 12)}</code>} sub={`démarré le ${fmtTime(s.startedAt)}`} />
        <Stat label="En marche depuis" value={fmtDuration(s.uptimeMs)} tone={s.uptimeMs < 600_000 ? "warn" : undefined}
          sub={h.stopping ? "arrêt en cours" : `${s.starts.length > 1 ? `${s.starts.length - 1} redémarrage(s) connus` : "aucun redémarrage connu"}`} />
        <Stat label="Contrôle d'isolation" value={h.probe == null ? "non fait" : h.probe.ok ? "OK" : "ÉCHEC"} tone={probeTone} sub={h.probe?.message} />
        <Stat label="Index des heures ouvertes" tone={!live.enabled ? "warn" : live.running ? "good" : "bad"}
          value={!live.enabled ? "désactivé" : live.running ? "en marche" : "arrêté"}
          sub={live.restarts ? `${live.restarts} redémarrage(s), dernier ${live.lastExitAt ? fmtTime(live.lastExitAt) : ""} : ${live.lastExit}` : undefined} />
      </div>

      <h2>Capacité en direct</h2>
      <div className="stats">
        <Stat label="Sandboxes (comptes)" value={`${c.sandboxes} / ${cfg.maxSandboxes}`} meter={[c.sandboxes, cfg.maxSandboxes]} sub={`${fmtBytes(c.sandboxesRssBytes)} au total`} />
        <Stat label="Exécutions en cours" value={`${c.running} / ${cfg.maxRunning}`} meter={[c.running, cfg.maxRunning]} sub={`${c.runningAccounts} compte(s)`} />
        <Stat label="En attente d'autres jobs" value={`${c.waiting} / ${cfg.maxWaiting}`} meter={[c.waiting, cfg.maxWaiting]} />
        <Stat label="File d'attente" value={fmt(c.queued)} sub={`${fmt(c.workflows)} workflow(s) actifs · ${c.deploying} déploiement(s)`} />
        {cg && <Stat label="Mémoire du conteneur" value={`${fmtBytes(cg.memoryBytes)} / ${cg.memoryMaxBytes ? fmtBytes(cg.memoryMaxBytes) : "illimitée"}`}
          meter={cg.memoryMaxBytes ? [cg.memoryBytes ?? 0, cg.memoryMaxBytes] : undefined}
          sub={`pic ${fmtBytes(cg.memoryPeakBytes)}`} />}
        {cg && <Stat label="Tués par manque de mémoire" value={fmt(cg.oomKills ?? 0)} tone={cg.oomKills ? "bad" : "good"} sub="depuis la création du conteneur" />}
        {cg && cg.pids != null && <Stat label="Processus" value={`${cg.pids} / ${cg.pidsMax ?? "∞"}`} meter={cg.pidsMax ? [cg.pids, cg.pidsMax] : undefined} />}
        {cg && cg.cpuUsageUs != null && <Stat label="CPU freiné" value={`${(((cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs)) * 100).toFixed(1)} %`}
          tone={(cg.cpuThrottledUs ?? 0) / Math.max(1, cg.cpuUsageUs) > 0.05 ? "warn" : undefined} sub="du temps CPU, depuis le démarrage du conteneur" />}
        <Stat label="Base SQLite" value={fmtBytes(c.dbBytes)} sub={`orchestrateur ${fmtBytes(c.processRssBytes)}`} />
      </div>
      {!cg && <p className="muted">Mémoire du conteneur non disponible (cgroup illisible).</p>}

      <Trend s={s} now={now} />
      <Restarts s={s} />
      <Accounts s={s} name={name} period={period} setPeriod={setPeriod} />
      <Sandboxes s={s} name={name} />
      <Problems title="Échecs dus au service" entries={s.serviceFailures ?? []} name={name} empty="Aucun échec dû au service (mémoire, sandbox, panne interne)." />
      <Problems title="Échecs récents des programmes" entries={s.failures} name={name} empty="Aucun échec récent." />
      <Problems title="Incidents du service" entries={s.incidents} name={name} empty="Aucun incident récent." />
      <Days s={s} />
      <Features s={s} name={name} />
      <h2>Limites configurées</h2>
      <p className="muted">
        Par exécution : CPU {fmt(cfg.execCpuMs)} ms, lecture {fmt(cfg.execReadMs)} ms, durée {fmt(cfg.execWallMs)} ms, tas {fmtBytes(cfg.execHeapBytes)}.
        Par workflow : CPU {fmt(cfg.workflowCpuMs)} ms, lecture {fmt(cfg.workflowReadMs)} ms et {fmtBytes(cfg.workflowReadBytes)}.
        Par compte : {cfg.accountParallel} en parallèle, {fmt(cfg.accountQueued)} en file, {fmtBytes(cfg.sandboxRssBytes)} de mémoire, arrêt après {fmtDuration(cfg.sandboxIdleMs)} d'inactivité.
      </p>
    </>
  );
}

function Trend({ s, now }: { s: Snapshot; now: number }) {
  const slots = trendSlots(s.trend, s.now);
  const peak = Math.max(1, ...slots.map((b) => b?.attempts ?? 0), ...slots.map((b) => (b?.refused ?? 0)));
  const queuePeak = Math.max(1, ...slots.map((b) => b?.maxReady ?? 0));
  const holes = gaps(slots, s.now);
  const pct = (n: number, max: number) => `${(n / max) * 100}%`;
  const last = slots.at(-1);
  return (
    <>
      <h2>Dernières 24 heures</h2>
      <p className="muted">Par tranche de 5 min : exécutions terminées (bleu), échecs (rouge), refus pour file pleine (orange). Une colonne vide grisée = funrun ne tournait pas.
        {last && <> Tranche en cours : {last.attempts} exécutions, {last.failed} échecs, file max {last.maxReady}, {last.maxRunning} en cours au plus.</>}</p>
      <div className="chart" style={{ gap: 0 }} role="img" aria-label="Exécutions par tranche de 5 minutes">
        {slots.map((b, i) => (
          <div key={i} title={b ? `${fmtTime(b.t)} : ${b.attempts} exécutions, ${b.failed} échecs (dont ${b.serviceFailed} du service), ${b.refused} refus, file max ${b.maxReady}` : "aucun enregistrement"}
            style={b ? undefined : { background: "var(--line)", opacity: 0.4 }}>
            {b && <><span style={{ height: pct(b.ok + b.cancelled, peak) }} /><span className="rej" style={{ height: pct(b.failed, peak) }} />
              <span style={{ height: pct(b.refused, peak), background: "var(--warn)" }} /></>}
          </div>
        ))}
      </div>
      <p className="muted">File d'attente prête (maximum par tranche)</p>
      <div className="chart" style={{ height: 50, gap: 0 }} role="img" aria-label="File d'attente">
        {slots.map((b, i) => <div key={i}>{b && <span style={{ height: pct(b.maxReady, queuePeak), background: "var(--warn)" }} />}</div>)}
      </div>
      {holes.length > 0 && <p className="bad">Trous dans l'enregistrement : {holes.map((g) => `${fmtTime(g.from)} → ${g.to > now ? "maintenant" : fmtTime(g.to)} (${fmtDuration(g.to - g.from)})`).join(" · ")}</p>}
    </>
  );
}

function Restarts({ s }: { s: Snapshot }) {
  const downs = downtimes(s.starts);
  if (downs.length === 0) return null;
  return (
    <>
      <h2>Redémarrages</h2>
      <table>
        <thead><tr><th>Arrêt</th><th>Reprise</th><th className="num">Interruption</th><th>Type</th><th>Version</th></tr></thead>
        <tbody>
          {downs.map((d) => (
            <tr key={d.to}>
              <td>{fmtTime(d.from)}</td><td>{fmtTime(d.to)}</td><td className="num">{fmtDuration(d.to - d.from)}</td>
              <td className={d.clean ? "muted" : "bad"}>{d.clean ? "arrêt normal (déploiement, redémarrage)" : "arrêt brutal (crash, mémoire, machine)"}</td>
              <td><code>{d.previousVersion.slice(0, 8)}</code>{d.version !== d.previousVersion && <> → <code>{d.version.slice(0, 8)}</code></>}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

function Causes({ o }: { o: Outcomes }) {
  const parts = OUTCOMES.filter((k) => k !== "ok" && o[k]).map((k) => (
    <span key={k} className={`nowrap ${SERVICE_OUTCOMES.includes(k) ? "bad" : k === "refused" || k === "cancelled" ? "muted" : "warn"}`}>{OUTCOME_LABELS[k]} : {fmt(o[k])}</span>
  ));
  return parts.length ? <span style={{ display: "flex", flexDirection: "column", fontSize: "0.85em", lineHeight: 1.35 }}>{parts}</span> : <span className="muted">—</span>;
}

function UsageCells({ u }: { u: Usage }) {
  const f = failed(u.outcomes);
  return (
    <>
      <td className="num">{fmt(u.attempts)}</td>
      <td className="num good">{fmt(u.outcomes.ok)}</td>
      <td className={`num ${f ? "bad" : "muted"}`}>{fmt(f)}</td>
      <td><Causes o={u.outcomes} /></td>
      <td className="num nowrap">{fmtDuration(u.cpuMs)}</td>
      <td className="num nowrap">{fmtDuration(u.readMs)}<br /><span className="muted">{fmtBytes(u.readBytes)}</span></td>
      <td className="num nowrap">{fmtBytes(u.outputBytes)}</td>
    </>
  );
}

function Accounts({ s, name, period, setPeriod }: { s: Snapshot; name: (a?: string) => string; period: "today" | "month"; setPeriod: (p: "today" | "month") => void }) {
  const cap = s.config.sandboxRssBytes;
  const o = s.otherAccounts;
  return (
    <>
      <h2>Comptes</h2>
      <span className="row">
        <select value={period} onChange={(e) => setPeriod(e.target.value as "today" | "month")} aria-label="Période">
          <option value="today">aujourd'hui (UTC)</option><option value="month">30 derniers jours</option>
        </select>
        <span className="muted">{s.accountCount} compte(s) actifs ou mesurés ; les {s.accounts.length} plus occupés listés{o ? `, ${o.accounts} autres regroupés` : ""}.</span>
      </span>
      {s.accounts.length === 0 ? <p className="muted">Aucune activité.</p> : (
        <div style={{ overflowX: "auto" }}>
          <table>
            <thead><tr><th>Compte</th><th className="num">En cours</th><th className="num">File</th><th>Sandbox</th>
              <th className="num">Exécutions</th><th className="num">OK</th><th className="num">Échecs</th><th>Causes</th>
              <th className="num">CPU</th><th className="num">Lecture</th><th className="num">Sorties</th></tr></thead>
            <tbody>
              {s.accounts.map((a: Account) => (
                <tr key={a.account}>
                  <td>{name(a.account)}</td>
                  <td className="num">{a.running}{a.waiting ? <><br /><span className="muted nowrap">+{a.waiting} attendent</span></> : null}</td>
                  <td className="num">{fmt(a.queued)}</td>
                  <td className="nowrap">{a.sandbox ? <>{fmtBytes(a.sandbox.rssBytes)} / {fmtBytes(cap)}<Meter value={a.sandbox.rssBytes} max={cap} />
                    <span className="muted">{a.sandbox.active ? `${a.sandbox.active} actif(s)` : `inactif ${fmtDuration(a.sandbox.idleMs)}`}</span></> : <span className="muted">—</span>}</td>
                  <UsageCells u={a[period]} />
                </tr>
              ))}
              {o && (
                <tr className="muted">
                  <td>{o.accounts} autres comptes</td><td className="num">{o.running}</td><td className="num">{fmt(o.queued)}</td><td>{o.sandboxes} sandbox(es)</td>
                  <UsageCells u={o[period]} />
                </tr>
              )}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

function Sandboxes({ s, name }: { s: Snapshot; name: (a?: string) => string }) {
  if (s.sandboxes.length === 0) return null;
  return (
    <>
      <h2>Sandboxes vivantes</h2>
      <table>
        <thead><tr><th>Compte</th><th className="num">Mémoire</th><th className="num">Actives</th><th className="num">Inactive depuis</th><th className="num">Programmes chargés</th><th>Démarrée</th></tr></thead>
        <tbody>
          {s.sandboxes.map((b) => (
            <tr key={b.pid}>
              <td>{name(b.account)}</td>
              <td className={`num ${b.rssBytes > s.config.sandboxRssBytes * 0.8 ? "bad" : ""}`}>{fmtBytes(b.rssBytes)}</td>
              <td className="num">{b.active}</td><td className="num">{b.active ? "—" : fmtDuration(b.idleMs)}</td>
              <td className="num">{b.bundles}</td><td>{fmtTime(b.startedAt)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

/** Incident du service, ou échec dû au service (mémoire, sandbox, panne interne). */
const serviceSide = (e: Entry) => !(e.kind in OUTCOME_LABELS) || SERVICE_OUTCOMES.includes(e.kind as OutcomeName);

function Problems({ title, entries, name, empty }: { title: string; entries: Entry[]; name: (a?: string) => string; empty: string }) {
  return (
    <>
      <h2>{title}</h2>
      {entries.length === 0 ? <p className="muted">{empty}</p> : (
        <div style={{ overflowX: "auto" }}>
          <table>
            <thead><tr><th>Quand</th><th>Compte</th><th>Programme</th><th>Code</th><th className="num">Fois</th><th>Détail</th></tr></thead>
            <tbody>
              {entries.map((e) => (
                <tr key={e.id}>
                  <td className="nowrap">{fmtTime(e.updatedAt)}{e.count > 1 && <><br /><span className="muted">depuis {fmtTime(e.at)}</span></>}</td>
                  <td>{name(e.account)}</td>
                  <td>{e.program ?? "—"}</td>
                  <td className="nowrap"><code className={serviceSide(e) ? "bad" : ""}>{e.code}</code>
                    {e.kind !== e.code && <><br /><span className="muted">{OUTCOME_LABELS[e.kind as OutcomeName] ?? e.kind}</span></>}</td>
                  <td className="num">{e.count}</td>
                  <td>{e.execution && <code className="muted">{e.execution}</code>}{e.message && <> {e.message}</>}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

/** Stockage des comptes, webhooks, replays et exports (funrun récent seulement). */
function Features({ s, name }: { s: Snapshot; name: (a?: string) => string }) {
  const st = s.storage, w = s.webhooks, r = s.replays, e = s.exports;
  if (!st && !w && !r && !e) return null;
  const exportShare = e?.limits ? budgetShare(e.top[0]?.bytes ?? 0, e.limits.dailyBytes) : null;
  return (
    <>
      <h2>Stockage, webhooks, replays, exports</h2>
      <div className="stats">
        {st && (st.enabled
          ? <Stat label="Stockage des comptes" value={`${fmtBytes(st.committedBytes)} / ${fmtBytes(st.diskCapBytes)}`}
              meter={[st.committedBytes, st.diskCapBytes]} sub={`${fmt(st.accountCount)} compte(s)`} />
          : <Stat label="Stockage des comptes" value="désactivé" tone="warn" />)}
        {w && <Stat label="Webhooks en attente" value={fmt(w.pending)} tone={w.failed > 0 || w.slowAccounts > 0 ? "warn" : undefined}
          sub={`${fmt(w.configured)} configuré(s) · ${fmt(w.failed)} échoué(s) · ${fmt(w.dropped)} perdu(s)${w.oldestPendingAgeMs != null ? ` · plus ancien ${fmtDuration(w.oldestPendingAgeMs)}` : ""}`} />}
        {r && <Stat label="Replays en cours" value={`${fmt(r.active)} / ${r.limits.global}`} meter={[r.active, r.limits.global]}
          sub={`${fmt(r.startedToday)} lancé(s) aujourd'hui`} />}
        {e && <Stat label="Exports aujourd'hui" value={fmtBytes(e.bytes)} tone={exportShare != null && exportShare > 0.8 ? "warn" : undefined}
          sub={e.enabled && e.limits ? `${fmt(e.requests)} requête(s) · budget ${fmtBytes(e.limits.dailyBytes)} par compte` : "route d'export désactivée"} />}
      </div>
      {st?.enabled && st.accounts.length > 0 && (
        <table>
          <thead><tr><th>Compte</th><th className="num">Stockage</th><th className="num">Objets</th><th>Par espace</th></tr></thead>
          <tbody>
            {st.accounts.map((a) => (
              <tr key={a.account}>
                <td>{name(a.account)}</td>
                <td className="num">{fmtBytes(a.committedBytes)}</td>
                <td className="num">{fmt(a.objects)}</td>
                <td>{Object.entries(a.areas).map(([k, v]) => `${k} ${fmtBytes(v)}`).join(" · ")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {w && w.accounts.some((a) => a.pending > 0 || a.failed > 0) && (
        <table>
          <thead><tr><th>Compte (webhook)</th><th className="num">En attente</th><th className="num">Échoués</th><th className="num">Perdus</th><th>État</th></tr></thead>
          <tbody>
            {w.accounts.filter((a) => a.pending > 0 || a.failed > 0).map((a) => (
              <tr key={a.account}>
                <td>{name(a.account)}</td>
                <td className="num">{fmt(a.pending)}</td>
                <td className={`num ${a.failed > 0 ? "bad" : ""}`}>{fmt(a.failed)}</td>
                <td className="num">{fmt(a.dropped)}</td>
                <td>{!a.enabled ? "désactivé" : a.slow ? "lent" : "normal"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}

function Days({ s }: { s: Snapshot }) {
  if (s.days.length === 0) return null;
  const peak = Math.max(1, ...s.days.map((d) => d.attempts));
  return (
    <>
      <h2>30 derniers jours (tous comptes)</h2>
      <div className="chart" role="img" aria-label="Exécutions par jour">
        {s.days.map((d) => (
          <div key={d.day} title={`${d.day} : ${fmt(d.attempts)} exécutions, ${fmt(failed(d.outcomes))} échecs, CPU ${fmtDuration(d.cpuMs)}`}>
            <span style={{ height: `${(d.outcomes.ok / peak) * 100}%` }} />
            <span className="rej" style={{ height: `${(failed(d.outcomes) / peak) * 100}%` }} />
          </div>
        ))}
      </div>
    </>
  );
}
