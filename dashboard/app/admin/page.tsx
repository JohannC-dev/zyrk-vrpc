"use client";
import { useState } from "react";
import { useMutation, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";

type Status = "pending" | "active" | "refused" | "suspended";

export default function Admin() {
  const me = useQuery(api.me.get);
  const [filter, setFilter] = useState<Status | "">("pending");
  const users = useQuery(api.admin.users, me?.role === "admin" ? (filter ? { status: filter } : {}) : "skip");
  const setStatus = useMutation(api.admin.setStatus);
  const setLimits = useMutation(api.admin.setLimits);
  const setFunctionsEnabled = useMutation(api.admin.setFunctionsEnabled);
  if (me === undefined) return <main>Chargement…</main>;
  if (me?.role !== "admin") return <main>Accès réservé aux administrateurs.</main>;
  return (
    <main>
      <Nav />
      <h1>Comptes</h1>
      <select value={filter} onChange={(e) => setFilter(e.target.value as Status | "")}>
        <option value="pending">En attente</option>
        <option value="active">Actifs</option>
        <option value="suspended">Suspendus</option>
        <option value="refused">Refusés</option>
        <option value="">Tous</option>
      </select>
      <table>
        <thead><tr><th>E-mail</th><th>État</th><th>Limites (rpm / jour / ws / abonnements)</th><th>Actions</th></tr></thead>
        <tbody>
          {users?.map((u) => (
            <tr key={u.id}>
              <td>{u.email}{u.role === "admin" && " (admin)"}</td>
              <td>{u.status}</td>
              <td>
                <LimitsEditor
                  value={u.limits}
                  onSave={(l) => void setLimits({ userId: u.id, limits: l })}
                />
              </td>
              <td style={{ display: "flex", gap: 4, flexWrap: "wrap" }}>
                <label>
                  <input type="checkbox" checked={u.functionsEnabled}
                    onChange={(e) => void setFunctionsEnabled({ userId: u.id, enabled: e.target.checked })} />
                  Fonctions hébergées
                </label>
                {u.status !== "active" && <button onClick={() => void setStatus({ userId: u.id, status: "active" })}>Approuver</button>}
                {u.status === "pending" && <button onClick={() => void setStatus({ userId: u.id, status: "refused" })}>Refuser</button>}
                {u.status === "active" && <button onClick={() => void setStatus({ userId: u.id, status: "suspended" })}>Suspendre</button>}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </main>
  );
}

type Limits = { rpm: number; daily: number; ws: number; subs: number };

function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => void }) {
  const [l, setL] = useState(value);
  const field = (k: keyof Limits) => (
    <input type="number" min={0} value={l[k]} style={{ width: 90 }}
      onChange={(e) => setL({ ...l, [k]: Number(e.target.value) })} aria-label={k} />
  );
  return (
    <span style={{ display: "flex", gap: 4, flexWrap: "wrap" }}>
      {field("rpm")}{field("daily")}{field("ws")}{field("subs")}
      <button onClick={() => onSave(l)}>Enregistrer</button>
    </span>
  );
}
