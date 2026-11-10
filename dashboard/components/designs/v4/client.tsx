"use client";
// Tableau de bord client v4 : bento de quotas, graphique 30 jours, clés.
import { useState } from "react";
import { Bar as RBar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import { toast } from "sonner";
import { Activity, BookOpen, Check, Copy, Gauge as GaugeIcon, Globe, KeyRound, Plus, Radio, ShieldAlert, Timer, Trash2 } from "lucide-react";
import { AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger } from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { ChartContainer, ChartTooltip, type ChartConfig } from "@/components/ui/chart";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldDescription, FieldError, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Item, ItemActions, ItemContent, ItemDescription, ItemGroup, ItemTitle } from "@/components/ui/item";
import { Skeleton } from "@/components/ui/skeleton";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { ACCOUNT_STATUS } from "@/lib/status";
import { fmt, fmtDate } from "@/lib/format";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import type { Counts, Limits, UsageSummary } from "@/lib/usage";
import { Chip, Gauge, Pill, SectionTitle, Sheet, Tile, TileHead, TONE_HUE } from "./kit";
import { PageHead, Shell } from "./shell";

const firstName = (email: string) => {
  const p = email.split("@")[0].split(/[._+-]/)[0];
  return p ? p.charAt(0).toUpperCase() + p.slice(1) : "";
};

export function ClientDashboard({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps) {
  const st = ACCOUNT_STATUS[session.me.status];
  const hi = firstName(session.me.email ?? "");
  return (
    <Shell session={session} current="dashboard">
      <PageHead kicker={hi ? `Bonjour ${hi}` : "Bonjour"} title="Clés et consommation" sub="Vos quotas du jour, votre trafic sur 30 jours et vos clés API." />
      {session.me.status !== "active" ? (
        <Tile hue={TONE_HUE[st.tone]} fill className="flex flex-col gap-4 sm:flex-row sm:items-center" role="status">
          <Chip icon={ShieldAlert} hue={TONE_HUE[st.tone]} className="size-14" />
          <div>
            <p className="font-heading text-2xl font-extrabold">Compte {st.label}</p>
            <p className="v4-soft mt-1">{st.message}</p>
          </div>
        </Tile>
      ) : !data ? <ClientSkeleton /> : (
        <Active data={data} apiBase={apiBase} createKey={createKey} revokeKey={revokeKey} />
      )}
    </Shell>
  );
}

function ClientSkeleton() {
  return (
    <div className="grid grid-cols-2 gap-4 md:grid-cols-4" aria-busy="true" aria-label="Chargement">
      <Skeleton className="col-span-2 h-60 rounded-[1.5rem] md:row-span-2 md:h-auto" />
      {[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-32 rounded-[1.5rem]" />)}
      <Skeleton className="col-span-2 h-72 rounded-[1.5rem] md:col-span-4" />
      <Skeleton className="col-span-2 h-56 rounded-[1.5rem] md:col-span-4" />
    </div>
  );
}

function Active({ data, apiBase, createKey, revokeKey }: { data: NonNullable<ClientDashboardProps["data"]>; apiBase?: string; createKey: ClientDashboardProps["createKey"]; revokeKey: ClientDashboardProps["revokeKey"] }) {
  const { keys, limits, summary } = data;
  const active = keys.filter((k) => k.status === "active").length;
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  return (
    <>
      <Quotas limits={limits} today={summary.today} active={active} total={keys.length} apiBase={apiBase} />
      <SectionTitle sub="Remontée environ chaque minute.">Consommation (30 jours)</SectionTitle>
      <UsageChart summary={summary} />
      <Keys keys={keys} perKey={summary.perKey} createKey={createKey} revokeKey={revokeKey} />
      <KeyUsage perKey={summary.perKey} labels={labels} />
    </>
  );
}

function Quotas({ limits, today, active, total, apiBase }: { limits: Limits; today: Counts; active: number; total: number; apiBase?: string }) {
  return (
    <div className="grid grid-cols-2 gap-3 sm:gap-4 md:grid-cols-4">
      <Tile hue="violet" fill className="col-span-2 flex items-center gap-5 md:row-span-2 md:flex-col md:items-start md:justify-between">
        <div className="min-w-0 flex-1 md:flex-none">
          <TileHead icon={Activity} hue="violet" title="Requêtes aujourd'hui" />
          <p className="mt-4 font-heading text-4xl font-extrabold tracking-tight tabular-nums sm:text-5xl">{fmt(today.requests)}</p>
          <p className="v4-soft mt-1 text-sm tabular-nums">sur {fmt(limits.daily)} par jour</p>
          <div className="mt-5 hidden flex-wrap gap-2 md:flex">
            <span className="rounded-full bg-current/10 px-3 py-1 text-sm font-semibold tabular-nums">{fmt(today.ws)} messages WS</span>
            <span className="rounded-full bg-current/10 px-3 py-1 text-sm font-semibold tabular-nums">{fmt(today.rejected)} refusées</span>
          </div>
        </div>
        <Gauge value={today.requests} max={limits.daily} size={148} thickness={18} sub="du quota" className="md:self-end" />
      </Tile>
      <Tile hue="lime" fill>
        <TileHead icon={GaugeIcon} hue="lime" title="Débit" />
        <p className="mt-4 font-heading text-3xl font-extrabold tabular-nums">{fmt(limits.rpm)}</p>
        <p className="v4-soft text-sm">req/min</p>
      </Tile>
      <Tile hue="sky" fill>
        <TileHead icon={Radio} hue="sky" title="WebSocket" />
        <p className="mt-4 font-heading text-3xl font-extrabold tabular-nums">{limits.ws}<span className="ml-1 text-base font-bold">connexions</span></p>
        <p className="v4-soft text-sm tabular-nums">{limits.subs} abonnements chacune</p>
      </Tile>
      <Tile hue="peach" fill className="flex items-center justify-between gap-3">
        <div>
          <TileHead icon={KeyRound} hue="peach" title="Clés actives" />
          <p className="mt-4 font-heading text-3xl font-extrabold tabular-nums">{active}<span className="v4-soft text-xl"> / {total}</span></p>
        </div>
        <Gauge value={active} max={Math.max(1, total)} size={64} thickness={8} label={`${active}`} className="hidden sm:block" />
      </Tile>
      {apiBase ? (
        <Tile className="col-span-2 flex flex-col justify-between gap-3 md:col-span-1">
          <TileHead icon={Globe} hue="violet" soft title="API" />
          <code className="block truncate rounded-xl bg-muted px-3 py-2 font-mono text-sm font-light" title={apiBase}>{apiBase}</code>
          <div className="flex gap-2">
            <Button size="sm" variant="outline" className="rounded-full" aria-label="Copier l'URL de l'API"
              onClick={() => void navigator.clipboard.writeText(apiBase).then(() => toast("URL copiée"))}><Copy /> Copier</Button>
            <Button size="sm" variant="ghost" asChild className="rounded-full"><a href={apiBase}><BookOpen /> documentation</a></Button>
          </div>
        </Tile>
      ) : (
        <Tile className="col-span-2 flex items-center gap-3 md:col-span-1">
          <Chip icon={Timer} hue="stone" soft />
          <p className="text-sm text-muted-foreground">Quota remis à zéro chaque jour.</p>
        </Tile>
      )}
    </div>
  );
}

const usageConfig = {
  requests: { label: "Requêtes", color: "var(--chart-1)" },
  rejected: { label: "Refusées par quota", color: "var(--chart-2)" },
} satisfies ChartConfig;

const dayLabel = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", { day: "numeric", month: "short", timeZone: "UTC" });

/** Infobulle en carte. */
export function TipCard({ title, rows }: { title: string; rows: { label: string; value: string; color?: string }[] }) {
  return (
    <div className="min-w-44 rounded-2xl border bg-popover p-3 text-popover-foreground shadow-xl">
      <p className="mb-2 font-heading text-sm font-bold">{title}</p>
      <ul className="space-y-1 text-xs">
        {rows.map((r) => (
          <li key={r.label} className="flex items-center gap-2">
            {r.color && <span className="size-2.5 rounded-full" style={{ background: r.color }} />}
            <span className="flex-1 text-muted-foreground">{r.label}</span>
            <span className="font-semibold tabular-nums">{r.value}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function UsageChart({ summary }: { summary: UsageSummary }) {
  const rows = summary.days.map(({ day, counts }) => ({ day, requests: counts.requests, rejected: counts.rejected }));
  return (
    <Tile className="pb-3">
      <div className="mb-4 flex flex-wrap gap-2">
        <span className="v4-violet v4-fill inline-flex items-baseline gap-1.5 rounded-full px-4 py-2 font-heading text-lg font-extrabold tabular-nums">{fmt(summary.total.requests)} <span className="text-sm font-semibold">requêtes</span></span>
        <span className="v4-peach v4-fill inline-flex items-baseline gap-1.5 rounded-full px-4 py-2 font-heading text-lg font-extrabold tabular-nums">{fmt(summary.total.rejected)} <span className="text-sm font-semibold">refusées par quota</span></span>
      </div>
      <ChartContainer config={usageConfig} className="aspect-auto h-64 w-full" aria-label="Requêtes par jour" role="img">
        <BarChart data={rows} barGap={2} margin={{ left: 0, right: 0, top: 8 }}>
          <CartesianGrid vertical={false} strokeDasharray="4 6" />
          <XAxis dataKey="day" tickLine={false} axisLine={false} tickFormatter={dayLabel} minTickGap={24} tickMargin={8} />
          <YAxis tickLine={false} axisLine={false} width={44} tickFormatter={(v: number) => (v >= 1000 ? `${Math.round(v / 1000)}k` : `${v}`)} />
          <ChartTooltip cursor={{ radius: 8 }} content={({ active, payload }) => {
            const p = active && payload?.[0]?.payload as (typeof rows)[number] | undefined;
            return p ? <TipCard title={dayLabel(p.day)} rows={[
              { label: "Requêtes", value: fmt(p.requests), color: "var(--chart-1)" },
              { label: "Refusées par quota", value: fmt(p.rejected), color: "var(--chart-2)" },
            ]} /> : null;
          }} />
          <RBar dataKey="requests" fill="var(--color-requests)" radius={[8, 8, 8, 8]} isAnimationActive={false} />
          <RBar dataKey="rejected" fill="var(--color-rejected)" radius={[8, 8, 8, 8]} isAnimationActive={false} />
        </BarChart>
      </ChartContainer>
    </Tile>
  );
}

function Keys({ keys, perKey, createKey, revokeKey }: { keys: ApiKey[]; perKey: Map<string, Counts>; createKey: ClientDashboardProps["createKey"]; revokeKey: ClientDashboardProps["revokeKey"] }) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <SectionTitle sub="Une révocation prend effet sur la passerelle en 15 secondes environ."
        action={<Button onClick={() => setOpen(true)} className="h-11 rounded-full px-5 font-bold"><Plus /> Créer une clé</Button>}>
        Clés API
      </SectionTitle>
      <CreateKey open={open} onOpenChange={setOpen} createKey={createKey} />
      {keys.length === 0 ? (
        <Tile>
          <Empty>
            <EmptyHeader>
              <EmptyMedia><Chip icon={KeyRound} hue="violet" soft className="size-14" /></EmptyMedia>
              <EmptyTitle className="font-heading text-lg font-bold">Aucune clé pour l'instant.</EmptyTitle>
              <EmptyDescription>Créez votre première clé pour appeler l'API.</EmptyDescription>
            </EmptyHeader>
          </Empty>
        </Tile>
      ) : (
        <>
          {/* Téléphone : cartes empilées. */}
          <ItemGroup className="gap-3 md:hidden">
            {keys.map((k) => (
              <Item key={k.keyId} role="listitem" className="flex-nowrap items-start rounded-[1.25rem] bg-card p-4 ring-1 ring-border">
                <Chip icon={KeyRound} hue={k.status === "active" ? "violet" : "stone"} soft />
                <ItemContent className="min-w-0">
                  <ItemTitle className="w-full flex-wrap"><span className="truncate font-heading text-base font-bold">{k.label}</span><KeyState k={k} /></ItemTitle>
                  <ItemDescription className="truncate font-mono text-xs font-light">{k.preview}</ItemDescription>
                  <p className="mt-1 text-xs text-muted-foreground tabular-nums">{fmt(perKey.get(k.keyId)?.requests ?? 0)} requêtes 30 j · créée le {fmtDate(k.createdAt)}</p>
                </ItemContent>
                {k.status === "active" && <ItemActions><Revoke k={k} revokeKey={revokeKey} icon /></ItemActions>}
              </Item>
            ))}
          </ItemGroup>
          {/* Bureau : tableau léger. */}
          <Tile className="hidden p-2 md:block sm:p-2">
            <Table>
              <TableHeader>
                <TableRow className="hover:bg-transparent">
                  <TableHead className="pl-4">Nom</TableHead><TableHead>Identifiant</TableHead><TableHead>État</TableHead>
                  <TableHead className="text-right">Requêtes 30 j</TableHead><TableHead>Créée le</TableHead><TableHead className="pr-4" />
                </TableRow>
              </TableHeader>
              <TableBody>
                {keys.map((k) => (
                  <TableRow key={k.keyId}>
                    <TableCell className="pl-4 font-semibold">{k.label}</TableCell>
                    <TableCell><code className="rounded-lg bg-muted px-2 py-1 font-mono text-xs font-light">{k.preview}</code></TableCell>
                    <TableCell><KeyState k={k} /></TableCell>
                    <TableCell className="text-right tabular-nums">{fmt(perKey.get(k.keyId)?.requests ?? 0)}</TableCell>
                    <TableCell className="text-muted-foreground">{fmtDate(k.createdAt)}</TableCell>
                    <TableCell className="pr-4 text-right">{k.status === "active" && <Revoke k={k} revokeKey={revokeKey} />}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </Tile>
        </>
      )}
    </>
  );
}

const KeyState = ({ k }: { k: ApiKey }) => k.status === "active" ? <Pill hue="lime">active</Pill> : <Pill hue="stone">révoquée</Pill>;

function Revoke({ k, revokeKey, icon }: { k: ApiKey; revokeKey: ClientDashboardProps["revokeKey"]; icon?: boolean }) {
  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>
        {icon
          ? <Button variant="outline" size="icon-lg" className="rounded-full text-destructive" aria-label={`Révoquer ${k.label}`}><Trash2 /></Button>
          : <Button variant="ghost" size="sm" className="rounded-full text-destructive hover:bg-destructive/10 hover:text-destructive"><Trash2 /> Révoquer</Button>}
      </AlertDialogTrigger>
      <AlertDialogContent className="rounded-[1.75rem]">
        <AlertDialogHeader>
          <AlertDialogTitle className="font-heading text-xl font-extrabold">Révoquer « {k.label} » ?</AlertDialogTitle>
          <AlertDialogDescription>Les appels avec cette clé seront refusés. Une révocation prend effet sur la passerelle en 15 secondes environ. C'est définitif.</AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel className="rounded-full">Annuler</AlertDialogCancel>
          <AlertDialogAction variant="destructive" className="rounded-full"
            onClick={() => void Promise.resolve(revokeKey(k.keyId)).catch((e: Error) => toast.error(e.message))}>Révoquer</AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}

function CreateKey({ open, onOpenChange, createKey }: { open: boolean; onOpenChange: (o: boolean) => void; createKey: ClientDashboardProps["createKey"] }) {
  const [label, setLabel] = useState("");
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const done = () => { setFresh(null); setCopied(false); onOpenChange(false); };
  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setBusy(true);
    createKey(label.trim() || "clé")
      .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
      .catch((err: Error) => setError(err.message))
      .finally(() => setBusy(false));
  };
  if (fresh) {
    return (
      <Sheet open={open} onOpenChange={onOpenChange} locked title="Votre nouvelle clé"
        footer={<>
          <Button variant="outline" size="lg" className="h-12 rounded-full" onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
            {copied ? <><Check /> Copiée</> : <><Copy /> Copier</>}
          </Button>
          <Button size="lg" className="h-12 rounded-full font-bold" onClick={done}>J'ai copié la clé</Button>
        </>}>
        <div role="status" className="space-y-3">
          <p className="v4-peach v4-fill rounded-2xl px-4 py-3 text-sm font-bold">Copiez cette clé maintenant : elle ne sera plus jamais affichée.</p>
          <pre className="rounded-2xl bg-muted p-4 font-mono text-sm font-light break-all whitespace-pre-wrap">{fresh}</pre>
        </div>
      </Sheet>
    );
  }
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title="Créer une clé" description="Donnez-lui un nom pour la reconnaître (facultatif).">
      <form id="v4-create-key" onSubmit={submit} className="pb-2">
        <Field data-invalid={!!error}>
          <FieldLabel htmlFor="v4-key-label">Nom de la clé</FieldLabel>
          <Input id="v4-key-label" value={label} onChange={(e) => setLabel(e.target.value)} placeholder="ex. production" maxLength={64}
            className="h-12 rounded-2xl px-4 text-base" aria-invalid={!!error} autoComplete="off" />
          <FieldDescription>64 caractères au plus.</FieldDescription>
          {error && <FieldError>{error}</FieldError>}
        </Field>
        <Button type="submit" size="lg" disabled={busy} className="mt-5 h-12 w-full rounded-full font-bold">
          <Plus /> {busy ? "Création…" : "Créer une clé"}
        </Button>
      </form>
    </Sheet>
  );
}

function KeyUsage({ perKey, labels }: { perKey: Map<string, Counts>; labels: Map<string, string> }) {
  if (perKey.size === 0) return null;
  const rows = [...perKey];
  const max = Math.max(1, ...rows.map(([, c]) => c.requests));
  return (
    <>
      <SectionTitle sub="Sur 30 jours.">Consommation par clé</SectionTitle>
      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {rows.map(([id, c], i) => {
          const hue = (["violet", "sky", "lime", "peach"] as const)[i % 4];
          return (
            <Tile key={id} hue={hue} fill className="p-5">
              <p className="truncate font-heading text-lg font-bold">{labels.get(id) ?? <code className="font-mono text-sm">{id}</code>}</p>
              <div className="mt-2 h-2 overflow-hidden rounded-full bg-current/10"><div className="v4-dot h-full rounded-full" style={{ width: `${(c.requests / max) * 100}%` }} /></div>
              <dl className="mt-4 grid grid-cols-3 gap-2 text-center">
                <div><dt className="v4-soft text-xs">Requêtes</dt><dd className="font-heading text-lg font-extrabold tabular-nums">{fmt(c.requests)}</dd></div>
                <div><dt className="v4-soft text-xs">Messages WS</dt><dd className="font-heading text-lg font-extrabold tabular-nums">{fmt(c.ws)}</dd></div>
                <div><dt className="v4-soft text-xs">Refus quota</dt><dd className={`font-heading text-lg font-extrabold tabular-nums ${c.rejected ? "text-destructive" : "v4-soft"}`}>{fmt(c.rejected)}</dd></div>
              </dl>
            </Tile>
          );
        })}
      </div>
    </>
  );
}
