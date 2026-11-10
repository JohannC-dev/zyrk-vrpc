"use client";
import { useState } from "react";
import { Bar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import { toast } from "sonner";
import { CheckIcon, CopyIcon, ExternalLinkIcon, KeyRoundIcon, PlusIcon, TriangleAlertIcon } from "lucide-react";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS } from "@/lib/status";
import type { Counts, Limits, UsageSummary } from "@/lib/usage";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Dot, Page, Panel, Spark, StateTag, TableBox, Tile, toneText, type Tone } from "./ui";

export function ClientDashboard({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps) {
  const s = ACCOUNT_STATUS[session.me.status];
  const active = session.me.status === "active";
  return (
    <Page session={session} section="dashboard" title="clés & consommation"
      meta={<span className="flex items-center gap-1.5">compte <StateTag tone={s.tone}>{s.label}</StateTag></span>}>
      {!active ? <StatusNotice tone={s.tone} label={s.label} message={s.message} /> : !data ? <ClientSkeleton /> : (
        <Active data={data} apiBase={apiBase} createKey={createKey} revokeKey={revokeKey} />
      )}
    </Page>
  );
}

function StatusNotice({ tone, label, message }: { tone: Tone; label: string; message: string }) {
  return (
    <div role="status" className={cn("flex max-w-3xl gap-3 rounded-[4px] border border-l-2 bg-card p-3",
      tone === "warn" ? "border-l-warning" : tone === "bad" ? "border-l-destructive" : "border-l-muted-foreground")}>
      <TriangleAlertIcon className={cn("mt-0.5 size-4 shrink-0", toneText(tone))} />
      <div className="space-y-1">
        <p className="font-mono text-[12px]"><span className="text-muted-foreground">état=</span><span className={toneText(tone)}>{label}</span></p>
        <p>Compte <strong>{label}</strong>. {message}</p>
      </div>
    </div>
  );
}

function ClientSkeleton() {
  return (
    <div className="space-y-2" aria-busy="true" aria-label="Chargement">
      <div className="grid grid-cols-2 gap-2 md:grid-cols-3 xl:grid-cols-6">
        {Array.from({ length: 6 }, (_, i) => <Skeleton key={i} className="h-[86px] rounded-[4px]" />)}
      </div>
      <div className="grid gap-2 lg:grid-cols-3">
        <Skeleton className="h-64 rounded-[4px] lg:col-span-2" />
        <Skeleton className="h-64 rounded-[4px]" />
      </div>
      <Skeleton className="h-48 rounded-[4px]" />
    </div>
  );
}

function Active({ data, apiBase, createKey, revokeKey }: { data: NonNullable<ClientDashboardProps["data"]>; apiBase?: string } & Pick<ClientDashboardProps, "createKey" | "revokeKey">) {
  const { keys, limits, summary } = data;
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  const activeKeys = keys.filter((k) => k.status === "active").length;
  return (
    <div className="space-y-2">
      <LimitTiles limits={limits} summary={summary} activeKeys={activeKeys} totalKeys={keys.length} />
      {apiBase && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-[4px] border bg-card px-2.5 py-1.5 font-mono text-[12px]">
          <span className="v2-label">API</span>
          <code className="min-w-0 break-all text-primary">{apiBase}</code>
          <a href={apiBase} className="ml-auto inline-flex items-center gap-1 font-sans text-muted-foreground underline-offset-2 hover:text-foreground hover:underline">
            documentation <ExternalLinkIcon className="size-3" />
          </a>
        </div>
      )}
      <div className="grid gap-2 lg:grid-cols-3">
        <UsageChart summary={summary} className="lg:col-span-2" />
        <KeyUsage perKey={summary.perKey} labels={labels} total={summary.total} />
      </div>
      <Keys keys={keys} perKey={summary.perKey} createKey={createKey} revokeKey={revokeKey} />
    </div>
  );
}

function LimitTiles({ limits, summary, activeKeys, totalKeys }: { limits: Limits; summary: UsageSummary; activeKeys: number; totalKeys: number }) {
  const today = summary.today;
  const share = limits.daily > 0 ? today.requests / limits.daily : 0;
  return (
    <div className="grid grid-cols-2 gap-2 md:grid-cols-3 xl:grid-cols-6">
      <Tile label="Requêtes aujourd'hui" tone={share > 0.9 ? "bad" : share > 0.7 ? "warn" : undefined}
        value={fmt(today.requests)} unit={`/ ${fmt(limits.daily)}`} meter={[today.requests, limits.daily]} sub="quota journalier (UTC)" />
      <Tile label="Débit" value={fmt(limits.rpm)} unit="req/min" sub="limite par minute" />
      <Tile label="WebSocket" value={fmt(limits.ws)} unit="connexions" sub={`${fmt(limits.subs)} abonnements chacune`} />
      <Tile label="Clés actives" value={activeKeys} unit={`/ ${totalKeys}`} sub={`${totalKeys - activeKeys} révoquée(s)`} />
      <Tile label="Requêtes 30 j" value={fmt(summary.total.requests)} sub={`${fmt(summary.total.ws)} messages WS`}
        spark={<Spark data={summary.days.map((d) => d.counts.requests)} />} />
      <Tile label="Refus quota 30 j" tone={summary.total.rejected ? "bad" : "good"} value={fmt(summary.total.rejected)}
        sub={summary.total.requests ? `${((summary.total.rejected / Math.max(1, summary.total.requests + summary.total.rejected)) * 100).toFixed(2)} % des appels` : "aucun appel"}
        spark={<Spark kind="bar" color="var(--destructive)" data={summary.days.map((d) => d.counts.rejected)} />} />
    </div>
  );
}

const usageConfig: ChartConfig = {
  requests: { label: "Requêtes", color: "var(--chart-1)" },
  rejected: { label: "Refusées par quota", color: "var(--chart-2)" },
};
const shortDay = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", { day: "2-digit", month: "2-digit", timeZone: "UTC" });
const compact = (n: number) => n >= 1_000_000 ? `${(n / 1_000_000).toLocaleString("fr-FR", { maximumFractionDigits: 1 })}M` : n >= 1000 ? `${Math.round(n / 1000)}k` : `${n}`;

function UsageChart({ summary, className }: { summary: UsageSummary; className?: string }) {
  const rows = summary.days.map(({ day, counts }) => ({ day, requests: counts.requests, rejected: counts.rejected }));
  return (
    <Panel title="Consommation · 30 jours" className={className}
      info="Requêtes acceptées et refusées par quota, par jour (UTC). Remontée environ chaque minute."
      right={<>
        <span className="flex items-center gap-1"><span className="size-2 rounded-[1px] bg-chart-1" />requêtes <b className="font-mono font-medium text-foreground">{fmt(summary.total.requests)}</b></span>
        <span className="flex items-center gap-1"><span className="size-2 rounded-[1px] bg-chart-2" />refusées par quota <b className="font-mono font-medium text-destructive">{fmt(summary.total.rejected)}</b></span>
      </>}>
      <div className="px-1 pb-1 pt-2">
        <ChartContainer config={usageConfig} className="aspect-auto h-[220px] w-full" role="img" aria-label="Requêtes par jour sur 30 jours">
          <BarChart data={rows} margin={{ top: 4, right: 4, bottom: 0, left: 0 }} barCategoryGap={2}>
            <CartesianGrid vertical={false} stroke="var(--v2-grid)" />
            <XAxis dataKey="day" tickFormatter={shortDay} tickLine={false} axisLine={false} interval="preserveStartEnd" minTickGap={24} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} />
            <YAxis width={42} tickFormatter={compact} tickLine={false} axisLine={false} tick={{ fontSize: 10, fontFamily: "var(--font-mono)" }} />
            <ChartTooltip cursor={{ fill: "var(--muted)" }} content={<DayTip />} />
            <Bar dataKey="requests" stackId="a" fill="var(--color-requests)" isAnimationActive={false} />
            <Bar dataKey="rejected" stackId="a" fill="var(--color-rejected)" isAnimationActive={false} radius={[1, 1, 0, 0]} />
          </BarChart>
        </ChartContainer>
      </div>
      <p className="border-t px-2.5 py-1 text-[11.5px] text-muted-foreground">
        {fmt(summary.total.requests)} requêtes · <span className="text-destructive">{fmt(summary.total.rejected)} refusées par quota</span> · remontée environ chaque minute.
      </p>
    </Panel>
  );
}

type TipProps = { active?: boolean; payload?: { payload: { day: string; requests: number; rejected: number } }[] };
function DayTip({ active, payload }: TipProps) {
  const p = active && payload?.[0]?.payload;
  if (!p) return null;
  return (
    <div className="rounded-[4px] border bg-popover px-2 py-1.5 font-mono text-[11.5px] text-popover-foreground shadow-lg">
      <div className="mb-1 text-muted-foreground">{fmtDate(p.day)}</div>
      <div className="flex justify-between gap-4"><span><span className="mr-1.5 inline-block size-2 rounded-[1px] bg-chart-1" />requêtes</span><b className="font-medium">{fmt(p.requests)}</b></div>
      <div className="flex justify-between gap-4"><span><span className="mr-1.5 inline-block size-2 rounded-[1px] bg-chart-2" />refusées</span><b className="font-medium text-destructive">{fmt(p.rejected)}</b></div>
    </div>
  );
}

function KeyUsage({ perKey, labels, total }: { perKey: Map<string, Counts>; labels: Map<string, string>; total: Counts }) {
  return (
    <Panel title="Conso par clé · 30 j" info="Requêtes, messages WebSocket et refus pour quota dépassé, par clé.">
      {perKey.size === 0 ? <p className="p-3 text-muted-foreground">Aucune consommation sur 30 jours.</p> : (
        <TableBox>
          <table className="v2-table">
            <thead><tr><th>Clé</th><th className="n">Requêtes</th><th className="n">Messages WS</th><th className="n">Refus quota</th></tr></thead>
            <tbody>
              {[...perKey].map(([id, c]) => (
                <tr key={id}>
                  <td className="max-w-[14ch]">
                    <div className="truncate">{labels.get(id) ?? <code className="font-mono">{id}</code>}</div>
                    <div className="mt-0.5 h-0.5 w-full bg-muted"><div className="h-full bg-chart-1" style={{ width: `${(c.requests / Math.max(1, total.requests)) * 100}%` }} /></div>
                  </td>
                  <td className="n">{fmt(c.requests)}</td>
                  <td className="n">{fmt(c.ws)}</td>
                  <td className={cn("n", c.rejected ? "text-destructive" : "text-muted-foreground")}>{fmt(c.rejected)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </TableBox>
      )}
    </Panel>
  );
}

function Keys({ keys, perKey, createKey, revokeKey }: { keys: ApiKey[]; perKey: Map<string, Counts> } & Pick<ClientDashboardProps, "createKey" | "revokeKey">) {
  return (
    <Panel title={<><KeyRoundIcon className="size-3" /> Clés API</>} right={<span className="font-mono">{keys.length} clé(s)</span>}>
      <CreateKey createKey={createKey} />
      {keys.length === 0 ? <p className="p-3 text-muted-foreground">Aucune clé pour l&apos;instant.</p> : (
        <TableBox>
          <table className="v2-table min-w-[640px]">
            <thead><tr><th>Nom</th><th>Identifiant</th><th>État</th><th className="n">Requêtes 30 j</th><th>Créée le</th><th className="w-0"><span className="sr-only">Actions</span></th></tr></thead>
            <tbody>
              {keys.map((k) => (
                <tr key={k.keyId} className={k.status === "active" ? undefined : "text-muted-foreground"}>
                  <td className="whitespace-nowrap font-medium">{k.label}</td>
                  <td><code className="font-mono text-[11.5px]">{k.preview}</code></td>
                  <td>{k.status === "active" ? <span className="inline-flex items-center gap-1.5 font-mono text-[11.5px] text-success"><Dot tone="good" />active</span>
                    : <span className="inline-flex items-center gap-1.5 font-mono text-[11.5px]"><Dot tone="muted" />révoquée</span>}</td>
                  <td className="n">{fmt(perKey.get(k.keyId)?.requests ?? 0)}</td>
                  <td className="whitespace-nowrap font-mono text-[11.5px]">{fmtDate(k.createdAt)}</td>
                  <td className="text-right">{k.status === "active" && <Revoke k={k} revokeKey={revokeKey} />}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </TableBox>
      )}
      <p className="border-t px-2.5 py-1 text-[11.5px] text-muted-foreground">Une révocation prend effet sur la passerelle en 15 secondes environ.</p>
    </Panel>
  );
}

function Revoke({ k, revokeKey }: { k: ApiKey; revokeKey: ClientDashboardProps["revokeKey"] }) {
  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        <Button variant="ghost" size="xs" className="h-6 rounded-[3px] font-mono text-[11px] text-destructive hover:bg-destructive/10 hover:text-destructive">Révoquer</Button>
      </AlertDialogTrigger>
      <AlertDialogContent className="rounded-[4px] font-sans text-[13px]">
        <AlertDialogHeader>
          <AlertDialogTitle className="font-mono text-[14px]">Révoquer « {k.label} » ?</AlertDialogTitle>
          <AlertDialogDescription>
            La clé <code className="font-mono">{k.preview}</code> sera refusée par l&apos;API dans 15 secondes environ. Cette action est définitive.
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel className="rounded-[3px]">Annuler</AlertDialogCancel>
          <AlertDialogAction className="rounded-[3px] bg-destructive text-white hover:bg-destructive/90"
            onClick={() => void Promise.resolve(revokeKey(k.keyId)).catch((e: Error) => toast.error(e.message))}>
            Révoquer
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function CreateKey({ createKey }: Pick<ClientDashboardProps, "createKey">) {
  const [label, setLabel] = useState("");
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  return (
    <div className="border-b">
      <form className="flex flex-wrap items-center gap-2 px-2.5 py-2" onSubmit={(e) => {
        e.preventDefault();
        setError(null);
        setBusy(true);
        createKey(label.trim() || "clé")
          .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
          .catch((err: Error) => setError(err.message))
          .finally(() => setBusy(false));
      }}>
        <label className="flex min-w-0 flex-1 items-center gap-2 font-mono text-[12px] sm:max-w-md">
          <span className="text-primary">$</span><span className="shrink-0 text-muted-foreground">nouvelle-clé</span>
          <Input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="Nom de la clé" maxLength={64} aria-label="Nom de la clé"
            className="h-7 min-w-0 rounded-[3px] px-2 font-mono text-[12px] md:text-[12px]" />
        </label>
        <Button type="submit" size="sm" disabled={busy} className="h-7 rounded-[3px] text-[12px]">
          {busy ? <Spinner /> : <PlusIcon />} Créer une clé
        </Button>
        {error && <p role="alert" className="w-full font-mono text-[12px] text-destructive">✗ {error}</p>}
      </form>
      {fresh && (
        <div role="status" className="mx-2.5 mb-2 rounded-[4px] border border-warning/50 bg-warning/10 p-2.5">
          <p className="mb-1.5 flex items-center gap-1.5 font-medium text-warning"><TriangleAlertIcon className="size-3.5" />
            <strong>Copiez cette clé maintenant : elle ne sera plus jamais affichée.</strong></p>
          <pre className="overflow-x-auto whitespace-pre-wrap break-all rounded-[3px] border bg-background px-2 py-1.5 font-mono text-[12px] text-success">{fresh}</pre>
          <div className="mt-2 flex flex-wrap gap-2">
            <Button size="sm" variant="outline" className="h-7 rounded-[3px] text-[12px]"
              onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
              {copied ? <><CheckIcon className="text-success" /> Copiée</> : <><CopyIcon /> Copier</>}
            </Button>
            <Button size="sm" className="h-7 rounded-[3px] text-[12px]" onClick={() => setFresh(null)}>J&apos;ai copié la clé</Button>
          </div>
        </div>
      )}
    </div>
  );
}
