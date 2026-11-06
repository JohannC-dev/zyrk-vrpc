"use client";
import { useState } from "react";
import { useMutation, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";
import { Loading, StatusText } from "@/components/ui";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import { fmtDate } from "@/lib/format";

type Limits = { rpm: number; daily: number; ws: number; subs: number };
const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];

export default function Admin() {
  const me = useQuery(api.me.get);
  const [filter, setFilter] = useState<AccountStatus | "">("pending");
  const all = useQuery(api.admin.users, me?.role === "admin" ? {} : "skip");
  const setStatus = useMutation(api.admin.setStatus);
  const setLimits = useMutation(api.admin.setLimits);
  const setFunctionsEnabled = useMutation(api.admin.setFunctionsEnabled);
  if (me === undefined) return <Loading />;
  if (me?.role !== "admin") return <main>Accès réservé aux administrateurs.</main>;
  const count = (s: AccountStatus) => all?.filter((u) => u.status === s).length ?? 0;
  const users = all?.filter((u) => !filter || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  return (
    <main>
      <Nav />
      <h1>Comptes</h1>
      <select value={filter} onChange={(e) => setFilter(e.target.value as AccountStatus | "")} aria-label="Filtrer par état">
        {FILTERS.map((s) => <option key={s} value={s}>{ACCOUNT_STATUS[s].label} ({count(s)})</option>)}
        <option value="">tous ({all?.length ?? 0})</option>
      </select>
      {users?.length === 0 ? <p className="muted">Aucun compte dans cette catégorie.</p> : (
        <table>
          <thead><tr><th>Compte</th><th>État</th><th>Limites (rpm / jour / ws / abonnements)</th><th>Actions</th></tr></thead>
          <tbody>
            {users?.map((u) => (
              <tr key={u.id}>
                <td>{u.email}{u.role === "admin" && " (admin)"}<br /><span className="muted">inscrit le {fmtDate(u.createdAt)}</span></td>
                <td className="nowrap"><StatusText status={u.status} /></td>
                <td><LimitsEditor value={u.limits} onSave={(l) => setLimits({ userId: u.id, limits: l })} /></td>
                <td><span className="row">
                  <label>
                    <input type="checkbox" checked={u.functionsEnabled}
                      onChange={(e) => void setFunctionsEnabled({ userId: u.id, enabled: e.target.checked })} />
                    {" "}Fonctions hébergées
                  </label>
                  {u.status !== "active" && <button onClick={() => void setStatus({ userId: u.id, status: "active" })}>{u.status === "pending" ? "Approuver" : "Réactiver"}</button>}
                  {u.status === "pending" && <button onClick={() => void setStatus({ userId: u.id, status: "refused" })}>Refuser</button>}
                  {u.status === "active" && u.role !== "admin" && <button onClick={() => void setStatus({ userId: u.id, status: "suspended" })}>Suspendre</button>}
                </span></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </main>
  );
}

function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => Promise<unknown> }) {
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  const field = (k: keyof Limits) => (
    <input type="number" min={0} value={l[k]} style={{ width: 84 }} aria-label={k}
      onChange={(e) => { setSaved(false); setL({ ...l, [k]: Number(e.target.value) }); }} />
  );
  return (
    <span className="row nowrap">
      {field("rpm")}{field("daily")}{field("ws")}{field("subs")}
      <button disabled={!dirty} onClick={() => void onSave(l).then(() => setSaved(true))}>Enregistrer</button>
      {saved && !dirty && <span className="good">✓</span>}
    </span>
  );
}
