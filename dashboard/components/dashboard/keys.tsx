"use client";
import { useState } from "react";
import { useAction, useMutation } from "convex/react";
import { api } from "@/convex/_generated/api";
import type { FunctionReturnType } from "convex/server";
import { fmt, fmtDate } from "@/lib/format";
import type { Counts } from "@/lib/usage";

type Key = FunctionReturnType<typeof api.keys.mine>[number];

export function KeysSection({ keys, perKey }: { keys: Key[]; perKey: Map<string, Counts> }) {
  const revoke = useMutation(api.keys.revoke);
  return (
    <>
      <h2>Clés API</h2>
      <CreateKey />
      {keys.length === 0 ? <p className="muted">Aucune clé pour l'instant.</p> : (
        <table>
          <thead><tr><th>Nom</th><th>Identifiant</th><th>État</th><th className="num">Requêtes 30 j</th><th>Créée</th><th /></tr></thead>
          <tbody>
            {keys.map((k) => (
              <tr key={k.keyId}>
                <td>{k.label}</td>
                <td><code>{k.preview}</code></td>
                <td className={k.status === "active" ? "good" : "muted"}>{k.status === "active" ? "active" : "révoquée"}</td>
                <td className="num">{fmt(perKey.get(k.keyId)?.requests ?? 0)}</td>
                <td>{fmtDate(k.createdAt)}</td>
                <td>{k.status === "active" && (
                  <button onClick={() => { if (confirm(`Révoquer « ${k.label} » ?`)) void revoke({ keyId: k.keyId }); }}>Révoquer</button>
                )}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <p className="muted">Une révocation prend effet sur la passerelle en 15 secondes environ.</p>
    </>
  );
}

function CreateKey() {
  const create = useAction(api.keys.create);
  const [label, setLabel] = useState("");
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  return (
    <>
      <form className="row" onSubmit={(e) => {
        e.preventDefault();
        setError(null);
        setBusy(true);
        create({ label: label.trim() || "clé" })
          .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
          .catch((err: Error) => setError(err.message))
          .finally(() => setBusy(false));
      }}>
        <input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="Nom de la clé" maxLength={64} aria-label="Nom de la clé" />
        <button className="primary" type="submit" disabled={busy}>Créer une clé</button>
      </form>
      {error && <p className="bad">{error}</p>}
      {fresh && (
        <div className="notice" role="status">
          <p><strong>Copiez cette clé maintenant : elle ne sera plus jamais affichée.</strong></p>
          <pre>{fresh}</pre>
          <div className="row">
            <button onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>{copied ? "Copiée ✓" : "Copier"}</button>
            <button onClick={() => setFresh(null)}>J'ai copié la clé</button>
          </div>
        </div>
      )}
    </>
  );
}
