"use client";
import { useState } from "react";
import { useAction, useMutation, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";

export default function Dashboard() {
  const me = useQuery(api.me.get);
  if (me === undefined) return <main>Chargement…</main>;
  if (me === null) return <main>Non connecté.</main>;
  return (
    <main>
      <Nav />
      {me.status !== "active" ? (
        <p>
          Compte <strong>{me.status === "pending" ? "en attente de validation" : me.status === "refused" ? "refusé" : "suspendu"}</strong>.
          Aucune clé ne peut être créée ni utilisée tant qu'il n'est pas actif.
        </p>
      ) : (
        <Active />
      )}
    </main>
  );
}

function Active() {
  const keys = useQuery(api.keys.mine);
  const usage = useQuery(api.usage.mine, { days: 30 });
  const create = useAction(api.keys.create);
  const revoke = useMutation(api.keys.revoke);
  const [label, setLabel] = useState("");
  const [fresh, setFresh] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const today = new Date().toISOString().slice(0, 10);
  const todayReq = usage?.rows.filter((r) => r.day === today).reduce((a, r) => a + r.requests, 0) ?? 0;
  return (
    <>
      <h2>Limites</h2>
      {usage && (
        <p>
          {usage.limits.rpm} requêtes/min · {usage.limits.daily} requêtes/jour (aujourd'hui : {todayReq}) ·{" "}
          {usage.limits.ws} connexions WS · {usage.limits.subs} abonnements/connexion
          <br />
          <span className="muted">Consommation agrégée, remontée environ chaque minute.</span>
        </p>
      )}
      <h2>Clés API</h2>
      <form
        onSubmit={(e) => {
          e.preventDefault();
          setError(null);
          create({ label: label || "clé" })
            .then((r) => { setFresh(r.key); setLabel(""); })
            .catch((err: Error) => setError(err.message));
        }}
        style={{ display: "flex", gap: 8, flexWrap: "wrap" }}
      >
        <input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="Nom de la clé" maxLength={64} />
        <button className="primary" type="submit">Créer une clé</button>
      </form>
      {error && <p className="bad">{error}</p>}
      {fresh && (
        <div role="status">
          <p><strong>Copiez cette clé maintenant : elle ne sera plus jamais affichée.</strong></p>
          <pre>{fresh}</pre>
          <button onClick={() => setFresh(null)}>J'ai copié la clé</button>
        </div>
      )}
      <table>
        <thead><tr><th>Nom</th><th>Identifiant</th><th>État</th><th>Créée</th><th /></tr></thead>
        <tbody>
          {keys?.map((k) => (
            <tr key={k.keyId}>
              <td>{k.label}</td>
              <td><code>{k.preview}</code></td>
              <td>{k.status === "active" ? "active" : "révoquée"}</td>
              <td>{new Date(k.createdAt).toLocaleString()}</td>
              <td>{k.status === "active" && <button onClick={() => void revoke({ keyId: k.keyId })}>Révoquer</button>}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="muted">Une révocation prend effet sur la passerelle en 15 secondes environ (synchronisation périodique).</p>
      <h2>Consommation (30 jours)</h2>
      <table>
        <thead><tr><th>Jour</th><th>Clé</th><th>Requêtes</th><th>Messages WS</th><th>Refus quota</th></tr></thead>
        <tbody>
          {usage?.rows.sort((a, b) => b.day.localeCompare(a.day)).map((r) => (
            <tr key={r.keyId + r.day}><td>{r.day}</td><td><code>{r.keyId}</code></td><td>{r.requests}</td><td>{r.wsMessages}</td><td>{r.rejected}</td></tr>
          ))}
        </tbody>
      </table>
    </>
  );
}
