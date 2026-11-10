"use client";
import { useState } from "react";
import { CheckIcon, CopyIcon, PlusIcon } from "lucide-react";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter,
  AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger,
} from "@/components/ui/alert-dialog";
import { Skeleton } from "@/components/ui/skeleton";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS } from "@/lib/status";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import type { Counts, UsageSummary } from "@/lib/usage";
import { cn } from "@/lib/utils";
import { Bars, Btn, Cell, GridTable, Kicker, Legend, Note, PageTitle, SectionHead, Shell, compact } from "./ui";

export function ClientDashboard({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps) {
  const s = ACCOUNT_STATUS[session.me.status];
  const active = session.me.status === "active";
  return (
    <Shell session={session} section="dashboard">
      <PageTitle kicker="01 / Clés API et consommation">Clés &amp;<br />conso.</PageTitle>
      {!active ? (
        <div className={cn("mt-10 border-2 border-foreground", s.tone === "bad" ? "bg-destructive text-white" : s.tone === "warn" ? "bg-accent text-accent-foreground" : "bg-muted")} role="status">
          <div className="grid gap-0 md:grid-cols-12">
            <div className="border-b-2 border-foreground p-4 md:col-span-5 md:border-r-2 md:border-b-0 sm:p-6">
              <Kicker>État du compte</Kicker>
              <p className="mt-2 font-heading text-5xl font-bold uppercase leading-none tracking-tight sm:text-7xl">{s.label}</p>
            </div>
            <p className="p-4 font-mono text-sm leading-relaxed md:col-span-7 sm:p-6 sm:text-base">Compte <strong>{s.label}</strong>. {s.message}</p>
          </div>
        </div>
      ) : !data ? <Loading /> : <Active data={data} apiBase={apiBase} createKey={createKey} revokeKey={revokeKey} />}
    </Shell>
  );
}

function Loading() {
  return (
    <div aria-busy="true" aria-label="Chargement">
      <div className="mt-10 grid grid-cols-2 gap-3 lg:grid-cols-4">
        {[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-36 rounded-none border-2 border-foreground/30" />)}
      </div>
      <Skeleton className="mt-12 h-72 rounded-none border-2 border-foreground/30" />
      <Skeleton className="mt-12 h-48 rounded-none border-2 border-foreground/30" />
    </div>
  );
}

function Active({ data, apiBase, createKey, revokeKey }: { data: NonNullable<ClientDashboardProps["data"]> } & Pick<ClientDashboardProps, "apiBase" | "createKey" | "revokeKey">) {
  const { keys, limits, summary } = data;
  const activeKeys = keys.filter((k) => k.status === "active").length;
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  return (
    <>
      <SectionHead n="§1" title="Limites" />
      <div className="grid grid-cols-2 gap-3 lg:grid-cols-12">
        <Cell className="col-span-2 lg:col-span-6" label="Requêtes aujourd'hui" value={fmt(summary.today.requests)} unit={`/ ${fmt(limits.daily)}`}
          gauge={[summary.today.requests, limits.daily]} />
        <Cell className="lg:col-span-2" size="md" label="Débit" value={fmt(limits.rpm)} unit="req/min" />
        <Cell className="lg:col-span-2" size="md" label="WebSocket" value={fmt(limits.ws)} unit="conn." sub={`${fmt(limits.subs)} abonnements chacune`} />
        <Cell className="col-span-2 lg:col-span-2" size="md" label="Clés actives" value={activeKeys} unit={`/ ${keys.length}`} />
      </div>
      {apiBase && (
        <div className="mt-3 flex flex-wrap items-center gap-x-4 gap-y-2 border-2 border-foreground bg-background px-3 py-2 font-mono text-xs">
          <Kicker>API</Kicker>
          <code className="min-w-0 break-all font-bold">{apiBase}</code>
          <a href={apiBase} className="ml-auto font-bold uppercase tracking-wider underline decoration-2 underline-offset-4 hover:bg-accent hover:text-accent-foreground">Documentation ↗</a>
        </div>
      )}

      <UsageChart summary={summary} />

      <SectionHead n="§3" title="Clés API" info="Une révocation prend effet sur la passerelle en 15 secondes environ." />
      <CreateKey createKey={createKey} />
      <KeysTable keys={keys} perKey={summary.perKey} revokeKey={revokeKey} />

      {summary.perKey.size > 0 && (
        <>
          <SectionHead n="§4" title="Conso. par clé" info="Sur les 30 derniers jours." />
          <KeyUsage perKey={summary.perKey} labels={labels} />
        </>
      )}
    </>
  );
}

function UsageChart({ summary }: { summary: UsageSummary }) {
  const days = summary.days;
  return (
    <>
      <SectionHead n="§2" title="30 jours" info="Requêtes par jour ; données remontées environ chaque minute."
        aside={<Legend items={[{ label: "Requêtes", className: "bg-foreground" }, { label: "Refusées (quota)", className: "bg-destructive" }]} />} />
      <div className="grid grid-cols-1 gap-3 lg:grid-cols-12">
        <div className="grid min-w-0 grid-cols-2 gap-3 lg:col-span-3 lg:grid-cols-1">
          <Cell size="md" label="Total requêtes" value={fmt(summary.total.requests)} />
          <Cell size="md" label="Refusées par quota" value={fmt(summary.total.rejected)} tone={summary.total.rejected ? "bad" : undefined} />
        </div>
        <Bars className="min-w-0 lg:col-span-9" label="Requêtes par jour" peak={summary.peak} fmtTick={compact}
          idle="Survolez une barre pour le détail du jour."
          bars={days.map(({ day, counts }, i) => ({
            key: day,
            title: `${fmtDate(day)} : ${fmt(counts.requests)} requêtes, ${fmt(counts.rejected)} refusées`,
            tick: i % 5 === 0 || i === days.length - 1 ? day.slice(8, 10) + "/" + day.slice(5, 7) : undefined,
            parts: [{ value: counts.requests, className: "bg-foreground" }, { value: counts.rejected, className: "bg-destructive" }],
          }))} />
      </div>
    </>
  );
}

function CreateKey({ createKey }: { createKey: ClientDashboardProps["createKey"] }) {
  const [label, setLabel] = useState("");
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  return (
    <div className="mb-4">
      <form className="flex flex-col gap-3 sm:flex-row" onSubmit={(e) => {
        e.preventDefault();
        setError(null);
        setBusy(true);
        createKey(label.trim() || "clé")
          .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
          .catch((err: Error) => setError(err.message))
          .finally(() => setBusy(false));
      }}>
        <label className="flex min-w-0 flex-1 items-stretch border-2 border-foreground bg-background focus-within:outline-3 focus-within:outline-accent">
          <span className="flex items-center border-r-2 border-foreground bg-foreground px-3 font-mono text-[0.68rem] font-bold uppercase tracking-widest text-background">Nom</span>
          <input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="ex. production" maxLength={64} aria-label="Nom de la clé"
            className="h-11 min-w-0 flex-1 bg-transparent px-3 font-mono text-sm outline-none placeholder:text-muted-foreground" />
          <span className="flex items-center px-3 font-mono text-[0.62rem] text-muted-foreground tabular-nums">{label.length}/64</span>
        </label>
        <Btn type="submit" tone="solid" disabled={busy} className="h-11 px-5"><PlusIcon />{busy ? "Création…" : "Créer une clé"}</Btn>
      </form>
      {error && <Note tone="bad" className="mt-3">ERREUR — {error}</Note>}
      {fresh && (
        <div className="mt-4 border-2 border-foreground bg-accent text-accent-foreground shadow-[6px_6px_0_var(--foreground)]" role="status">
          <p className="border-b-2 border-foreground px-4 py-3 font-heading text-lg font-bold uppercase leading-tight sm:text-xl">Copiez cette clé maintenant : elle ne sera plus jamais affichée.</p>
          <pre className="overflow-x-auto bg-black px-4 py-4 font-mono text-sm break-all whitespace-pre-wrap text-[oklch(0.91_0.19_103)]">{fresh}</pre>
          <div className="flex flex-wrap gap-3 border-t-2 border-foreground p-3">
            <Btn tone="solid" onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
              {copied ? <><CheckIcon />Copiée</> : <><CopyIcon />Copier</>}
            </Btn>
            <Btn onClick={() => setFresh(null)}>J&apos;ai copié la clé</Btn>
          </div>
        </div>
      )}
    </div>
  );
}

function KeysTable({ keys, perKey, revokeKey }: { keys: ApiKey[]; perKey: Map<string, Counts>; revokeKey: ClientDashboardProps["revokeKey"] }) {
  if (keys.length === 0) return <Note>Aucune clé pour l&apos;instant.</Note>;
  return (
    <GridTable label="Clés API">
      <thead><tr><th>Nom</th><th>Identifiant</th><th>État</th><th className="num">Requêtes 30 j</th><th>Créée le</th><th className="relative"><span className="sr-only">Actions</span></th></tr></thead>
      <tbody>
        {keys.map((k) => {
          const on = k.status === "active";
          return (
            <tr key={k.keyId} className={on ? undefined : "text-muted-foreground"}>
              <td className="font-bold">{k.label}</td>
              <td><code className="font-mono text-xs whitespace-nowrap">{k.preview}</code></td>
              <td><span className={cn("inline-block px-1.5 py-0.5 font-mono text-[0.65rem] font-bold uppercase tracking-widest whitespace-nowrap", on ? "bg-foreground text-background" : "border-2 border-current")}>{on ? "■ active" : "révoquée"}</span></td>
              <td className="num">{fmt(perKey.get(k.keyId)?.requests ?? 0)}</td>
              <td className="font-mono text-xs whitespace-nowrap">{fmtDate(k.createdAt)}</td>
              <td className="w-0">{on && (
                <AlertDialog>
                  <AlertDialogTrigger asChild><Btn tone="plain" className="h-8 hover:bg-destructive hover:text-white">Révoquer</Btn></AlertDialogTrigger>
                  <AlertDialogContent className="rounded-none border-2 border-foreground bg-background p-0 shadow-[8px_8px_0_var(--foreground)] ring-0 sm:max-w-md">
                    <AlertDialogHeader className="border-b-2 border-foreground bg-destructive p-4 text-white sm:place-items-start sm:text-left">
                      <AlertDialogTitle className="font-heading text-2xl font-bold uppercase leading-none">Révoquer « {k.label} » ?</AlertDialogTitle>
                    </AlertDialogHeader>
                    <AlertDialogDescription className="px-4 font-mono text-xs leading-relaxed text-foreground">
                      La clé <code className="font-bold">{k.preview}</code> sera refusée par la passerelle d&apos;ici 15 secondes environ. Cette action est définitive.
                    </AlertDialogDescription>
                    <AlertDialogFooter className="m-0 flex-row justify-end gap-3 rounded-none border-t-2 border-foreground bg-muted p-4">
                      <AlertDialogCancel asChild><Btn>Annuler</Btn></AlertDialogCancel>
                      <AlertDialogAction asChild><Btn tone="danger" onClick={() => void revokeKey(k.keyId)}>Révoquer</Btn></AlertDialogAction>
                    </AlertDialogFooter>
                  </AlertDialogContent>
                </AlertDialog>
              )}</td>
            </tr>
          );
        })}
      </tbody>
    </GridTable>
  );
}

function KeyUsage({ perKey, labels }: { perKey: Map<string, Counts>; labels: Map<string, string> }) {
  return (
    <GridTable label="Consommation par clé">
      <thead><tr><th>Clé</th><th className="num">Requêtes</th><th className="num">Messages WS</th><th className="num">Refus quota</th></tr></thead>
      <tbody>
        {[...perKey].map(([id, c]) => (
          <tr key={id}>
            <td className="font-bold">{labels.get(id) ?? <code className="font-mono text-xs">{id}</code>}</td>
            <td className="num">{fmt(c.requests)}</td>
            <td className="num">{fmt(c.ws)}</td>
            <td className={cn("num", c.rejected ? "font-bold text-destructive" : "text-muted-foreground")}>{fmt(c.rejected)}</td>
          </tr>
        ))}
      </tbody>
    </GridTable>
  );
}
