"use client";
// État de funrun pour les administrateurs. Lu à la demande (action Convex ->
// gateway -> funrun) toutes les 15 s tant que l'onglet est visible ; rien
// n'est stocké dans Convex.
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useAction, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { useAuthActions } from "@convex-dev/auth/react";
import { UI } from "@/components/designs/current";
import { displayedAccounts, REFRESH_MS, type Refresh, type Snapshot } from "@/lib/funrun";
import { useNow } from "@/lib/use-now";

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

export default function Functions() {
  const me = useQuery(api.me.get);
  const { signOut } = useAuthActions();
  const isAdmin = me?.role === "admin";
  const { snapshot, refresh, run } = useFunrun(isAdmin);
  // Seulement les profils des comptes affichés (pas toute la table) ; mêmes
  // arguments tant que la liste ne change pas, donc un seul abonnement.
  const key = displayedAccounts(snapshot).join(",");
  const ids = useMemo(() => (key ? key.split(",") : []), [key]);
  const emails = useQuery(api.admin.emails, isAdmin && ids.length ? { ids } : "skip");
  const now = useNow();
  if (me === undefined) return <UI.Loading />;
  if (!isAdmin) return <UI.Message>Accès réservé aux administrateurs.</UI.Message>;
  return (
    <UI.AdminFunrun
      session={{ me, signOut: () => void signOut() }}
      snapshot={snapshot}
      refresh={refresh}
      now={now}
      onRefresh={() => void run()}
      name={(account) => (account ? emails?.[account] ?? account : "—")}
    />
  );
}
