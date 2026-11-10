"use client";
// Pages /design : chaque version affichée avec les données d'exemple et des
// actions simulées (rien n'est envoyé à Convex).
import { useMemo, useState } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { summarizeUsage } from "@/lib/usage";
import type { AdminUser, ApiKey, Me } from "@/lib/views";
import type { Refresh } from "@/lib/funrun";
import { SAMPLE_ADMIN, SAMPLE_EMAILS, SAMPLE_KEYS, SAMPLE_LIMITS, SAMPLE_ME, SAMPLE_NOW, SAMPLE_USERS, sampleSnapshot, sampleUsageRows } from "@/lib/designs/sample";
import { DESIGN_IDS, DESIGN_PAGES, type DesignPage } from "./pages";
import { DESIGNS } from "./registry";

const demo = (what: string) => { toast(`Démo : ${what}`, { description: "Rien n'est envoyé, ces données sont des exemples." }); return Promise.resolve(); };
const signOut = () => void demo("déconnexion");

export function DesignPreview({ v, page }: { v: string; page: DesignPage }) {
  const D = DESIGNS[v];
  const [keys, setKeys] = useState<ApiKey[]>(SAMPLE_KEYS);
  const [users, setUsers] = useState<AdminUser[]>(SAMPLE_USERS);
  const summary = useMemo(() => summarizeUsage(sampleUsageRows(), SAMPLE_NOW), []);
  const snapshot = useMemo(() => sampleSnapshot(), []);
  const patchUser = (id: AdminUser["id"], p: Partial<AdminUser>) => { setUsers((us) => us.map((u) => (u.id === id ? { ...u, ...p } : u))); return demo("compte modifié"); };
  const hrefs = { dashboard: `/design/${v}/client`, admin: `/design/${v}/admin`, functions: `/design/${v}/funrun` };
  const admin = { me: SAMPLE_ADMIN, signOut, hrefs };
  const name = (a?: string) => (a ? SAMPLE_EMAILS[a] ?? a : "—");
  const up: Refresh = { lastOk: SAMPLE_NOW - 4_000, lastError: null };
  const down: Refresh = { lastOk: SAMPLE_NOW - 83_000, lastError: { at: SAMPLE_NOW - 2_000, error: "gateway_unreachable", detail: "connect ECONNREFUSED 10.0.3.7:4000" } };
  const pending: Me = { ...SAMPLE_ME, status: "pending" };
  const screen = (() => {
    switch (page) {
      case "home": return <D.Home />;
      case "signin": return <D.SignIn onGoogle={() => void demo("connexion Google")} error={false} />;
      case "pending": return <D.ClientDashboard session={{ me: pending, signOut, hrefs }} createKey={() => Promise.reject(new Error("compte en attente"))} revokeKey={() => demo("révocation")} />;
      case "client": return (
        <D.ClientDashboard session={{ me: SAMPLE_ME, signOut, hrefs }} apiBase="https://api.exemple.fr"
          data={{ keys, limits: SAMPLE_LIMITS, summary }}
          createKey={(label) => new Promise((ok) => setTimeout(() => {
            const keyId = Math.random().toString(16).slice(2, 18).padEnd(16, "0");
            setKeys((ks) => [{ keyId, label, status: "active", createdAt: Date.now(), revokedAt: undefined, preview: `thk_${keyId}_…` }, ...ks]);
            ok({ key: `thk_${keyId}_${"5e1f9a0c7b3d2e48".repeat(4)}` });
          }, 500))}
          revokeKey={(keyId) => { setKeys((ks) => ks.map((k) => (k.keyId === keyId ? { ...k, status: "revoked", revokedAt: Date.now() } : k))); return demo("clé révoquée"); }} />
      );
      case "admin": return (
        <D.AdminAccounts session={admin} users={users}
          setStatus={(id, status) => patchUser(id, { status })}
          setLimits={(id, limits) => patchUser(id, { limits })}
          setFunctionsEnabled={(id, functionsEnabled) => patchUser(id, { functionsEnabled })} />
      );
      case "funrun": return <D.AdminFunrun session={admin} snapshot={snapshot} refresh={up} now={SAMPLE_NOW} onRefresh={() => void demo("actualisation")} name={name} />;
      case "funrun-down": return <D.AdminFunrun session={admin} snapshot={snapshot} refresh={down} now={SAMPLE_NOW} onRefresh={() => void demo("actualisation")} name={name} />;
    }
  })();
  return (
    <>
      {screen}
      <DesignBar v={v} page={page} />
    </>
  );
}

/** Barre flottante pour passer d'une version ou d'un écran à l'autre (masquée sur les captures). */
function DesignBar({ v, page }: { v: string; page: DesignPage }) {
  const router = useRouter();
  return (
    <nav data-design-bar className="fixed bottom-3 left-1/2 z-[100] flex max-w-[calc(100vw-1.5rem)] -translate-x-1/2 items-center gap-1 overflow-x-auto rounded-full border bg-popover/95 p-1 text-xs text-popover-foreground shadow-lg backdrop-blur">
      <Link href="/design" className="rounded-full px-2 py-1 font-medium hover:bg-muted">Maquettes</Link>
      {DESIGN_IDS.map((id) => (
        <Link key={id} href={`/design/${id}/${page}`} className={`rounded-full px-2 py-1 ${id === v ? "bg-primary text-primary-foreground" : "hover:bg-muted"}`}>{id}</Link>
      ))}
      <span className="mx-1 h-4 w-px bg-border" />
      <select aria-label="Écran" value={page} className="rounded-full bg-transparent px-1 py-1"
        onChange={(e) => router.push(`/design/${v}/${e.target.value}`)}>
        {DESIGN_PAGES.map((p) => <option key={p.id} value={p.id}>{p.label}</option>)}
      </select>
    </nav>
  );
}

export function DesignIndex() {
  return (
    <main className="mx-auto max-w-5xl px-4 py-10">
      <h1 className="text-2xl font-semibold">Six versions de l'interface</h1>
      <p className="mt-1 text-muted-foreground">Mêmes pages, mêmes données d'exemple. Ouvrez une version puis changez d'écran avec la barre en bas.</p>
      <div className="mt-6 grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
        {DESIGN_IDS.map((id) => {
          const D = DESIGNS[id];
          return (
            <Card key={id} className="relative">
              <CardHeader>
                <Badge variant="secondary" className="w-fit">{id}</Badge>
                <CardTitle><Link href={`/design/${id}/client`} className="after:absolute after:inset-0">{D.name}</Link></CardTitle>
                <CardDescription>{D.pitch}</CardDescription>
              </CardHeader>
            </Card>
          );
        })}
      </div>
    </main>
  );
}
