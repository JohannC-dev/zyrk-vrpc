"use client";
import { useState } from "react";
import { CheckIcon, CopyIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger,
} from "@/components/ui/alert-dialog";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS } from "@/lib/status";
import type { Counts, Limits, UsageSummary } from "@/lib/usage";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import { Columns, Swatch, type Col } from "./chart";
import { DataTable, Fact, Facts, Gauge, Headline, Mark, Note, Page, Section, TextButton } from "./ui";

const pct = (v: number, max: number) => (max > 0 ? Math.round((v / max) * 100) : 0);
const shortDay = (day: string) => new Date(`${day}T12:00:00Z`).toLocaleDateString("fr-FR", { day: "numeric", month: "short", timeZone: "UTC" });
const longDay = (day: string) => new Date(`${day}T12:00:00Z`).toLocaleDateString("fr-FR", { weekday: "long", day: "numeric", month: "long", timeZone: "UTC" });

export function ClientDashboard({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps) {
  const me = session.me;
  if (me.status !== "active") {
    const s = ACCOUNT_STATUS[me.status];
    return (
      <Page session={session} section="dashboard">
        <Headline kicker="Votre espace" title={<>Votre compte est <em className="text-primary">{s.label}</em>.</>} />
        <Note tone={s.tone} title={<>Compte {s.label}</>} role="status">{s.message}</Note>
        <p className="mt-10 max-w-[40rem] text-muted-foreground">
          Dès que votre compte sera actif, cette page présentera vos limites, votre consommation sur trente jours et vos clés API.
        </p>
      </Page>
    );
  }
  if (!data) return <Page session={session} section="dashboard"><LoadingArticle /></Page>;
  const { keys, limits, summary } = data;
  const share = pct(summary.today.requests, limits.daily);
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  const active = keys.filter((k) => k.status === "active").length;
  return (
    <Page session={session} section="dashboard">
      <Headline kicker="Votre espace · clés et consommation"
        title={<><span className="v3-num">{share}&nbsp;%</span> de votre quota du jour</>}
        lede={<>Aujourd'hui, <strong className="font-semibold text-foreground">{fmt(summary.today.requests)}</strong> requêtes sur les {fmt(limits.daily)} autorisées.
          Sur trente jours, vous en avez envoyé {fmt(summary.total.requests)}.</>} />
      <LimitsSection limits={limits} today={summary.today} active={active} total={keys.length} apiBase={apiBase} />
      <UsageSection summary={summary} />
      <KeysSection keys={keys} perKey={summary.perKey} createKey={createKey} revokeKey={revokeKey} />
      <PerKeySection perKey={summary.perKey} labels={labels} />
    </Page>
  );
}

function LimitsSection({ limits, today, active, total, apiBase }: { limits: Limits; today: Counts; active: number; total: number; apiBase?: string }) {
  return (
    <Section n={1} title="Vos limites" intro="Ce que votre compte peut consommer. Le compteur du jour repart à zéro à minuit (UTC).">
      <div className="pb-10">
        <p className="v3-caps text-[13px] text-muted-foreground">Requêtes aujourd'hui</p>
        <p className="v3-num mt-1 font-heading text-5xl leading-none font-medium sm:text-6xl">
          {fmt(today.requests)} <span className="text-2xl font-normal text-muted-foreground sm:text-3xl">/ {fmt(limits.daily)}</span>
        </p>
        <Gauge value={today.requests} max={limits.daily} className="mt-5 h-1" label="Quota du jour utilisé" />
        <p className="mt-2 flex justify-between text-sm text-muted-foreground"><span>{pct(today.requests, limits.daily)} % utilisé</span><span className="v3-num">reste {fmt(Math.max(0, limits.daily - today.requests))}</span></p>
      </div>
      <Facts cols={3}>
        <Fact label="Débit" value={<>{fmt(limits.rpm)} <span className="text-lg font-normal text-muted-foreground">req/min</span></>} sub="au maximum, par compte" />
        <Fact label="WebSocket" value={<>{limits.ws} <span className="text-lg font-normal text-muted-foreground">connexions</span></>} sub={`${limits.subs} abonnements chacune`} />
        <Fact label="Clés actives" value={<>{active} <span className="text-lg font-normal text-muted-foreground">/ {total}</span></>} sub={total - active > 0 ? `${total - active} révoquée(s)` : "aucune révoquée"} />
      </Facts>
      {apiBase && (
        <p className="mt-10 border-t border-border pt-4 text-[15px] text-muted-foreground">
          Adresse de l'API : <code className="font-mono text-sm break-all text-foreground">{apiBase}</code> · <a href={apiBase} className="text-primary underline decoration-current/35 underline-offset-4 hover:decoration-current">documentation</a>
        </p>
      )}
    </Section>
  );
}

function UsageSection({ summary }: { summary: UsageSummary }) {
  const days = summary.days;
  const peakI = days.reduce((best, d, i) => (d.counts.requests + d.counts.rejected > days[best].counts.requests + days[best].counts.rejected ? i : best), 0);
  const rejI = days.reduce((best, d, i) => (d.counts.rejected > days[best].counts.rejected ? i : best), 0);
  const cols: Col[] = days.map(({ day, counts }) => ({
    id: day,
    parts: [{ v: counts.requests, cls: "bg-chart-1" }, { v: counts.rejected, cls: "bg-chart-2" }],
    tip: `${longDay(day)} : ${fmt(counts.requests)} requêtes, ${fmt(counts.rejected)} refusées par quota.`,
  }));
  const last = days.length - 1;
  return (
    <Section n={2} title="Consommation sur 30 jours"
      intro={<>Remontée environ chaque minute. <Swatch cls="bg-chart-1" />requêtes servies, <Swatch cls="bg-chart-2" />refusées par quota.</>}>
      <div className="grid gap-x-10 gap-y-6 pb-8 sm:grid-cols-2">
        <Fact size="lg" label="Requêtes en 30 jours" value={fmt(summary.total.requests)} sub={`soit ${fmt(Math.round(summary.total.requests / Math.max(1, days.length)))} par jour en moyenne`} />
        <Fact size="lg" label="Refusées par quota" value={fmt(summary.total.rejected)} tone={summary.total.rejected ? "bad" : undefined}
          sub={summary.total.rejected ? `le plus de refus : ${longDay(days[rejI].day)} (${fmt(days[rejI].counts.rejected)})` : "aucune requête refusée"} />
      </div>
      <Columns cols={cols} max={summary.peak} label="Requêtes par jour sur 30 jours" idle="Survolez ou touchez une colonne pour lire le détail du jour."
        notes={[{ index: peakI, label: `pic · ${fmt(days[peakI].counts.requests)}` }]}
        axis={[{ index: 0, label: shortDay(days[0].day) }, { index: Math.floor(last / 2), label: shortDay(days[Math.floor(last / 2)].day) }, { index: last, label: "aujourd'hui", strong: true }]} />
    </Section>
  );
}

function KeysSection({ keys, perKey, createKey, revokeKey }: { keys: ApiKey[]; perKey: Map<string, Counts> } & Pick<ClientDashboardProps, "createKey" | "revokeKey">) {
  return (
    <Section n={3} title="Clés API" intro="Chaque clé identifie une application. Donnez-lui un nom qui vous parle : « production », « bot », « essais »…">
      <CreateKey createKey={createKey} />
      <div className="mt-10">
        {keys.length === 0 ? <p className="font-heading text-xl text-muted-foreground italic">Aucune clé pour l'instant.</p> : (
          <DataTable caption="Vos clés API" rows={keys} rowKey={(k) => k.keyId}
            rowClassName={(k) => (k.status === "active" ? undefined : "text-muted-foreground")}
            columns={[
              { head: "Nom", cell: (k) => <span className="font-medium break-words">{k.label}</span> },
              { head: "Identifiant", cell: (k) => <code className="font-mono text-[13px] break-all">{k.preview}</code> },
              { head: "État", cell: (k) => (k.status === "active" ? <Mark tone="good">active</Mark> : <Mark tone="muted">révoquée</Mark>) },
              { head: "Requêtes 30 j", num: true, cell: (k) => fmt(perKey.get(k.keyId)?.requests ?? 0) },
              { head: "Créée le", cell: (k) => <span className="whitespace-nowrap">{fmtDate(k.createdAt)}</span> },
              { head: <span className="sr-only">Action</span>, className: "text-right", cell: (k) => (k.status === "active" ? <Revoke k={k} revokeKey={revokeKey} /> : null) },
            ]} />
        )}
        <p className="mt-4 text-sm text-muted-foreground italic">Une révocation prend effet sur la passerelle en 15 secondes environ.</p>
      </div>
    </Section>
  );
}

function Revoke({ k, revokeKey }: { k: ApiKey; revokeKey: (keyId: string) => Promise<unknown> }) {
  return (
    <AlertDialog>
      <AlertDialogTrigger asChild><TextButton tone="bad" aria-label={`Révoquer la clé ${k.label}`}>Révoquer</TextButton></AlertDialogTrigger>
      <AlertDialogContent data-design="v3">
        <AlertDialogHeader>
          <AlertDialogTitle className="font-heading text-xl">Révoquer « {k.label} » ?</AlertDialogTitle>
          <AlertDialogDescription>
            Les appels signés avec <code className="font-mono text-xs break-all">{k.preview}</code> seront refusés d'ici 15 secondes environ. Cette action est définitive.
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Annuler</AlertDialogCancel>
          <AlertDialogAction variant="destructive" onClick={() => void revokeKey(k.keyId)}>Révoquer</AlertDialogAction>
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
    <div>
      <form className="flex flex-col gap-3 sm:flex-row sm:items-end" onSubmit={(e) => {
        e.preventDefault();
        setError(null);
        setBusy(true);
        createKey(label.trim() || "clé")
          .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
          .catch((err: Error) => setError(err.message))
          .finally(() => setBusy(false));
      }}>
        <label className="flex-1">
          <span className="v3-caps text-[13px] text-muted-foreground">Nouvelle clé</span>
          <Input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="Nom de la clé (facultatif)" maxLength={64} aria-label="Nom de la clé"
            className="mt-1 h-11 rounded-none border-0 border-b border-(--v3-rule) bg-transparent px-0 text-lg shadow-none focus-visible:ring-0 dark:bg-transparent" />
        </label>
        <Button type="submit" disabled={busy} className="h-11 px-5 text-[15px]">{busy ? "Création…" : "Créer une clé"}</Button>
      </form>
      {error && <p role="alert" className="mt-3 text-destructive">{error}</p>}
      {fresh && (
        <div role="status" className="mt-8 border-y-[3px] border-double border-(--v3-rule) py-6">
          <p className="font-heading text-xl font-medium">Copiez cette clé maintenant : elle ne sera plus jamais affichée.</p>
          <pre className="mt-4 overflow-x-auto bg-muted px-4 py-3 font-mono text-sm whitespace-pre-wrap break-all">{fresh}</pre>
          <div className="mt-4 flex flex-wrap gap-3">
            <Button variant="outline" onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
              {copied ? <><CheckIcon /> Copiée</> : <><CopyIcon /> Copier</>}
            </Button>
            <Button variant="ghost" onClick={() => setFresh(null)}>J'ai copié la clé</Button>
          </div>
        </div>
      )}
    </div>
  );
}

function PerKeySection({ perKey, labels }: { perKey: Map<string, Counts>; labels: Map<string, string> }) {
  if (perKey.size === 0) return null;
  const rows = [...perKey];
  const top = rows[0];
  const total = rows.reduce((s, [, c]) => s + c.requests, 0);
  return (
    <Section n={4} title="Consommation par clé"
      intro={top && total > 0 ? <>« {labels.get(top[0]) ?? top[0]} » porte {pct(top[1].requests, total)} % de vos requêtes sur trente jours.</> : undefined}>
      <DataTable caption="Consommation par clé sur 30 jours" rows={rows} rowKey={([id]) => id}
        columns={[
          { head: "Clé", cell: ([id]) => labels.get(id) ?? <code className="font-mono text-sm">{id}</code> },
          { head: "Requêtes", num: true, cell: ([, c]) => fmt(c.requests) },
          { head: "Messages WS", num: true, cell: ([, c]) => fmt(c.ws) },
          { head: "Refus quota", num: true, cell: ([, c]) => <span className={c.rejected ? "text-destructive" : "text-muted-foreground"}>{fmt(c.rejected)}</span> },
          { head: "Part", num: true, cell: ([, c]) => <span className="text-muted-foreground">{pct(c.requests, total)} %</span> },
        ]} />
    </Section>
  );
}

export function LoadingArticle() {
  return (
    <div aria-busy="true" aria-label="Chargement">
      <Skeleton className="h-4 w-40" />
      <Skeleton className="mt-5 h-14 w-4/5" />
      <Skeleton className="mt-4 h-6 w-3/5" />
      {[0, 1].map((i) => (
        <div key={i} className="mt-14 border-t border-border pt-6">
          <Skeleton className="h-8 w-56" />
          <Skeleton className="mt-8 h-16 w-1/2" />
          <Skeleton className="mt-6 h-1 w-full" />
          <div className="mt-8 grid gap-8 sm:grid-cols-3">{[0, 1, 2].map((j) => <Skeleton key={j} className="h-14" />)}</div>
        </div>
      ))}
    </div>
  );
}
