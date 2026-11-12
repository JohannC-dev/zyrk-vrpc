"use client";
// État de funrun pour les administrateurs. Lu à la demande (action Convex ->
// gateway -> funrun) toutes les 15 s tant que l'onglet est visible ; rien
// n'est stocké dans Convex. Le contenu est dans components/funrun/view.tsx.
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useAction, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";
import { Loading } from "@/components/ui";
import { FunrunView } from "@/components/funrun/view";
import { REFRESH_MS, displayedAccounts, refreshBanner, type Refresh, type Snapshot } from "@/lib/funrun";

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

/** Horloge pour les durées relatives (« il y a 12 s ») ; 5 s suffisent. */
function useNow(every = 5000) {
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
  const key = useMemo(() => displayedAccounts(s).join(","), [s]);
  const ids = useMemo(() => (key ? key.split(",") : []), [key]);
  const emails = useQuery(api.admin.emails, isAdmin && ids.length ? { ids } : "skip");
  const now = useNow();
  if (me === undefined) return <Loading />;
  if (!isAdmin) return <main>Accès réservé aux administrateurs.</main>;
  const name = (account?: string) => (account ? emails?.[account] ?? account : "—");
  const banner = refreshBanner(refresh, now);
  return (
    <main className="fr-main">
      <Nav />
      <FunrunView s={s} now={now} name={name} onRefresh={() => void run()}
        refresh={{ ...banner, lastOk: refresh.lastOk, stale: banner.tone === "bad" && refresh.lastOk != null }} />
    </main>
  );
}
