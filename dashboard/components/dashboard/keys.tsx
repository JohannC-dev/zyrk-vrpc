"use client";
import { useState } from "react";
import { useAction, useMutation, useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import type { FunctionReturnType } from "convex/server";
import { fmt, fmtDate } from "@/lib/format";
import type { Counts } from "@/lib/usage";

type Key = FunctionReturnType<typeof api.keys.mine>[number];
type Fresh = FunctionReturnType<typeof api.keys.create>;

const ERRORS: Record<string, string> = {
  too_many_keys: "Nombre maximal de clés actives atteint.",
  not_found: "Clé introuvable ou déjà révoquée.",
  copy_unavailable: "La copie de cette clé n'est pas disponible.",
};

function message(err: unknown): string {
  const m = err instanceof Error ? err.message : String(err);
  return Object.entries(ERRORS).find(([code]) => m.includes(code))?.[1] ?? m;
}

export function KeysSection({ keys, perKey }: { keys: Key[]; perKey: Map<string, Counts> }) {
  const revoke = useMutation(api.keys.revoke);
  const regenerate = useAction(api.keys.regenerate);
  const reveal = useAction(api.keys.reveal);
  const copyEnabled = useQuery(api.keys.copyEnabled);
  const [fresh, setFresh] = useState<Fresh | null>(null);
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);

  const run = (keyId: string, p: Promise<unknown>) => {
    setError(null);
    setBusy(keyId);
    p.catch((err) => setError(message(err))).finally(() => setBusy(null));
  };

  return (
    <>
      <h2>Clés API</h2>
      <CreateKey onCreated={setFresh} />
      {copyEnabled === false && <p className="muted">La copie des clés après leur création n'est pas disponible pour l'instant.</p>}
      {error && <p className="bad">{error}</p>}
      {fresh && <FreshKey key={fresh.keyId} fresh={fresh} onDone={() => setFresh(null)} />}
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
                  <div className="row">
                    {k.copyable ? (
                      <button disabled={busy === k.keyId} onClick={() => run(k.keyId, reveal({ keyId: k.keyId })
                        .then((r) => navigator.clipboard.writeText(r.key))
                        .then(() => setCopiedId(k.keyId)))}>{copiedId === k.keyId ? "Copiée ✓" : "Copier"}</button>
                    ) : copyEnabled && <span className="muted">Clé trop ancienne pour être copiée : régénérez-la.</span>}
                    <button disabled={busy === k.keyId} onClick={() => {
                      if (!confirm(`Régénérer « ${k.label} » ? L'ancienne clé cessera de fonctionner.`)) return;
                      run(k.keyId, regenerate({ keyId: k.keyId }).then((r) => { setFresh(r); setCopiedId(null); }));
                    }}>Régénérer</button>
                    <button disabled={busy === k.keyId} onClick={() => { if (confirm(`Révoquer « ${k.label} » ?`)) run(k.keyId, revoke({ keyId: k.keyId })); }}>Révoquer</button>
                  </div>
                )}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <p className="muted">Une révocation ou une régénération prend effet sur la passerelle en 15 secondes environ.</p>
    </>
  );
}

function CreateKey({ onCreated }: { onCreated: (f: Fresh) => void }) {
  const create = useAction(api.keys.create);
  const [label, setLabel] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  return (
    <>
      <form className="row" onSubmit={(e) => {
        e.preventDefault();
        setError(null);
        setBusy(true);
        create({ label: label.trim() || "clé" })
          .then((r) => { onCreated(r); setLabel(""); })
          .catch((err) => setError(message(err)))
          .finally(() => setBusy(false));
      }}>
        <input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="Nom de la clé" maxLength={64} aria-label="Nom de la clé" />
        <button className="primary" type="submit" disabled={busy}>Créer une clé</button>
      </form>
      {error && <p className="bad">{error}</p>}
    </>
  );
}

function FreshKey({ fresh, onDone }: { fresh: Fresh; onDone: () => void }) {
  const [copied, setCopied] = useState(false);
  return (
    <div className="notice" role="status">
      <p><strong>{fresh.copyable
        ? "Votre nouvelle clé. Vous pourrez la recopier plus tard depuis cette page."
        : "Copiez cette clé maintenant : elle ne sera plus jamais affichée."}</strong></p>
      <pre>{fresh.key}</pre>
      <div className="row">
        <button onClick={() => void navigator.clipboard.writeText(fresh.key).then(() => setCopied(true))}>{copied ? "Copiée ✓" : "Copier"}</button>
        <button onClick={onDone}>{fresh.copyable ? "Fermer" : "J'ai copié la clé"}</button>
      </div>
    </div>
  );
}
