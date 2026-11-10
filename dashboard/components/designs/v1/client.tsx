"use client";
// Tableau de bord client : limites, consommation 30 jours, clés API.
import { useState } from "react";
import { Bar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts";
import {
  BanIcon, CheckIcon, ClockIcon, CopyIcon, ExternalLinkIcon, GaugeIcon, GlobeIcon, KeyRoundIcon, MoreHorizontalIcon, PlusIcon,
  RadioTowerIcon, ShieldAlertIcon, ShieldXIcon, TriangleAlertIcon, ZapIcon,
} from "lucide-react";
import { toast } from "sonner";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { Card, CardAction, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "@/components/ui/card";
import { ChartContainer, ChartTooltip, ChartTooltipContent, type ChartConfig } from "@/components/ui/chart";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Empty, EmptyContent, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldDescription, FieldError, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS } from "@/lib/status";
import type { Counts, Limits, UsageSummary } from "@/lib/usage";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Kpi, ToneBadge, pct } from "./common";
import { AppShell } from "./shell";

const dayLabel = (day: string, long = false) =>
  new Date(`${day}T00:00:00Z`).toLocaleDateString("fr-FR", { timeZone: "UTC", day: "numeric", month: long ? "long" : "short", ...(long ? { weekday: "long" } : {}) });

export function ClientDashboard({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps) {
  const status = session.me.status;
  const active = status === "active";
  const [creating, setCreating] = useState(false);
  return (
    <AppShell session={session} section="dashboard" title="Clés et consommation"
      description="Vos clés d'accès à l'API, vos limites et votre consommation des 30 derniers jours."
      actions={active && data ? <Button onClick={() => setCreating(true)}><PlusIcon data-icon="inline-start" /> Nouvelle clé</Button> : undefined}>
      {!active ? <Inactive status={status} /> : !data ? <ClientSkeleton /> : (
        <>
          <LimitsRow limits={data.limits} today={data.summary.today} keys={data.keys} />
          {apiBase && <ApiBase url={apiBase} />}
          <UsageChart summary={data.summary} />
          <KeysCard keys={data.keys} perKey={data.summary.perKey} revokeKey={revokeKey} onCreate={() => setCreating(true)} />
          <KeyUsage summary={data.summary} keys={data.keys} />
          <CreateKeyDialog open={creating} onOpenChange={setCreating} createKey={createKey} />
        </>
      )}
    </AppShell>
  );
}

function Inactive({ status }: { status: ClientDashboardProps["session"]["me"]["status"] }) {
  const s = ACCOUNT_STATUS[status];
  const Icon = status === "pending" ? ClockIcon : status === "suspended" ? ShieldAlertIcon : ShieldXIcon;
  const color = s.tone === "warn" ? "text-warning bg-warning/12" : s.tone === "bad" ? "text-destructive bg-destructive/10" : "text-muted-foreground bg-muted";
  return (
    <Card className="py-0">
      <Empty className="py-16">
        <EmptyHeader>
          <EmptyMedia variant="icon" className={cn("size-12 rounded-full", color)}><Icon className="size-5" /></EmptyMedia>
          <EmptyTitle className="flex items-center gap-2 text-lg">Compte <ToneBadge tone={s.tone}>{s.label}</ToneBadge></EmptyTitle>
          <EmptyDescription className="text-pretty">{s.message}</EmptyDescription>
        </EmptyHeader>
        {status === "pending" && (
          <EmptyContent>
            <p className="text-xs text-muted-foreground">Cette page se mettra à jour d'elle-même dès l'activation.</p>
          </EmptyContent>
        )}
      </Empty>
    </Card>
  );
}

function ClientSkeleton() {
  return (
    <div className="flex flex-col gap-6" role="status" aria-label="Chargement de vos données">
      <div className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
        {[0, 1, 2, 3].map((i) => (
          <Card key={i} size="sm"><CardContent className="space-y-3 px-4 py-1"><Skeleton className="h-3.5 w-28" /><Skeleton className="h-7 w-24" /><Skeleton className="h-1.5 w-full" /></CardContent></Card>
        ))}
      </div>
      <Card>
        <CardHeader><Skeleton className="h-4 w-44" /><Skeleton className="h-3.5 w-72 max-w-full" /></CardHeader>
        <CardContent className="flex h-64 items-end gap-1.5">
          {Array.from({ length: 30 }, (_, i) => <Skeleton key={i} className="flex-1 rounded-sm" style={{ height: `${30 + ((i * 37) % 60)}%` }} />)}
        </CardContent>
      </Card>
      <Card>
        <CardHeader><Skeleton className="h-4 w-24" /></CardHeader>
        <CardContent className="space-y-3">{[0, 1, 2].map((i) => <Skeleton key={i} className="h-9 w-full" />)}</CardContent>
      </Card>
    </div>
  );
}

function LimitsRow({ limits, today, keys }: { limits: Limits; today: Counts; keys: ApiKey[] }) {
  const activeKeys = keys.filter((k) => k.status === "active").length;
  const share = limits.daily > 0 ? today.requests / limits.daily : 0;
  return (
    <section aria-label="Limites" className="grid grid-cols-2 gap-3 sm:gap-4 lg:grid-cols-4">
      <Kpi icon={<GaugeIcon />} label="Requêtes aujourd'hui" value={fmt(today.requests)} unit={`/ ${fmt(limits.daily)}`}
        meter={[today.requests, limits.daily]} tone={share > 0.9 ? "bad" : undefined}
        sub={<>{pct(today.requests, limits.daily)} du quota journalier</>}
        hint="Quota journalier de requêtes. Au-delà, les requêtes sont refusées (comptées comme « refusées par quota »)." />
      <Kpi icon={<ZapIcon />} label="Débit maximal" value={fmt(limits.rpm)} unit="req/min" sub="Requêtes par minute, toutes clés confondues" />
      <Kpi icon={<RadioTowerIcon />} label="WebSocket" value={fmt(limits.ws)} unit="connexions" sub={`${fmt(limits.subs)} abonnements chacune`} />
      <Kpi icon={<KeyRoundIcon />} label="Clés actives" value={fmt(activeKeys)} unit={`/ ${fmt(keys.length)}`}
        sub={keys.length - activeKeys > 0 ? `${fmt(keys.length - activeKeys)} révoquée(s)` : "Aucune clé révoquée"} />
    </section>
  );
}

function ApiBase({ url }: { url: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <Card size="sm" className="flex-row flex-wrap items-center gap-x-4 gap-y-2 px-4">
      <span className="flex size-8 items-center justify-center rounded-lg bg-primary/10 text-primary"><GlobeIcon className="size-4" /></span>
      <div className="min-w-0 flex-1 basis-40">
        <div className="text-xs text-muted-foreground">URL de l'API</div>
        <code className="block truncate font-mono text-sm">{url}</code>
      </div>
      <div className="flex gap-2">
        <Button variant="outline" size="sm" aria-label="Copier l'URL de l'API"
          onClick={() => void navigator.clipboard.writeText(url).then(() => { setCopied(true); toast.success("URL copiée"); })}>
          {copied ? <CheckIcon /> : <CopyIcon />} {copied ? "Copiée" : "Copier"}
        </Button>
        <Button variant="outline" size="sm" asChild><a href={url} target="_blank" rel="noreferrer">Documentation <ExternalLinkIcon /></a></Button>
      </div>
    </Card>
  );
}

const usageConfig = {
  requests: { label: "Requêtes", color: "var(--chart-1)" },
  rejected: { label: "Refusées par quota", color: "var(--chart-3)" },
} satisfies ChartConfig;

function UsageChart({ summary }: { summary: UsageSummary }) {
  const rows = summary.days.map(({ day, counts }) => ({ day, requests: counts.requests, rejected: counts.rejected }));
  const empty = summary.total.requests + summary.total.rejected === 0;
  return (
    <Card>
      <CardHeader className="sm:grid-cols-[1fr_auto]">
        <CardTitle>Consommation (30 jours)</CardTitle>
        <CardDescription>Requêtes par jour (UTC) · remontée environ chaque minute.</CardDescription>
        <div className="mt-2 flex gap-6 sm:col-start-2 sm:row-span-2 sm:row-start-1 sm:mt-0 sm:justify-self-end sm:text-right">
          <div><div className="text-xs text-muted-foreground">Requêtes</div><div className="font-heading text-lg font-semibold tabular-nums">{fmt(summary.total.requests)}</div></div>
          <div><div className="text-xs text-muted-foreground">Refusées par quota</div><div className={cn("font-heading text-lg font-semibold tabular-nums", summary.total.rejected ? "text-destructive" : "text-muted-foreground")}>{fmt(summary.total.rejected)}</div></div>
        </div>
      </CardHeader>
      <CardContent className="relative">
        <ChartContainer config={usageConfig} className="aspect-auto h-64 w-full" aria-label="Requêtes par jour">
          <BarChart data={rows} margin={{ left: 0, right: 0, top: 8 }} barCategoryGap="18%">
            <CartesianGrid vertical={false} />
            <XAxis dataKey="day" tickLine={false} axisLine={false} tickMargin={8} minTickGap={24} tickFormatter={(d: string) => dayLabel(d)} />
            <YAxis width={48} tickLine={false} axisLine={false} tickFormatter={(v: number) => (v >= 1000 ? `${fmt(Math.round(v / 1000))} k` : fmt(v))} />
            <ChartTooltip cursor={{ fillOpacity: 0.6 }}
              content={<ChartTooltipContent indicator="dot" labelFormatter={(_, p) => dayLabel(String(p?.[0]?.payload?.day ?? ""), true)}
                formatter={(v, name) => (
                  <div className="flex w-full items-center justify-between gap-4">
                    <span className="flex items-center gap-1.5 text-muted-foreground">
                      <span className="size-2 rounded-[2px]" style={{ background: `var(--color-${String(name)})` }} />
                      {usageConfig[name as keyof typeof usageConfig]?.label}
                    </span>
                    <span className="font-mono font-medium tabular-nums text-foreground">{fmt(Number(v))}</span>
                  </div>
                )} />} />
            <Bar dataKey="requests" stackId="a" fill="var(--color-requests)" radius={[0, 0, 2, 2]} isAnimationActive={false} />
            <Bar dataKey="rejected" stackId="a" fill="var(--color-rejected)" radius={[2, 2, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ChartContainer>
        {empty && (
          <div className="absolute inset-0 flex items-center justify-center">
            <p className="rounded-lg border bg-card px-3 py-1.5 text-sm text-muted-foreground shadow-sm">Aucune requête sur les 30 derniers jours.</p>
          </div>
        )}
      </CardContent>
      <CardFooter className="flex-wrap gap-4 text-xs text-muted-foreground">
        <span className="flex items-center gap-1.5"><span className="size-2 rounded-[2px] bg-chart-1" /> Requêtes</span>
        <span className="flex items-center gap-1.5"><span className="size-2 rounded-[2px] bg-chart-3" /> Refusées par quota</span>
        <span className="ml-auto">Pic : {fmt(summary.peak)} / jour</span>
      </CardFooter>
    </Card>
  );
}

function KeysCard({ keys, perKey, revokeKey, onCreate }: { keys: ApiKey[]; perKey: Map<string, Counts>; revokeKey: (id: string) => Promise<unknown>; onCreate: () => void }) {
  const [target, setTarget] = useState<ApiKey | null>(null);
  const [busy, setBusy] = useState(false);
  const confirm = () => {
    if (!target) return;
    setBusy(true);
    revokeKey(target.keyId)
      .then(() => toast.success(`Clé « ${target.label} » révoquée`, { description: "Effective sur la passerelle d'ici 15 secondes environ." }))
      .catch((e: Error) => toast.error("Révocation impossible", { description: e.message }))
      .finally(() => { setBusy(false); setTarget(null); });
  };
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle>Clés API</CardTitle>
        <CardDescription>Une révocation prend effet sur la passerelle en 15 secondes environ.</CardDescription>
        <CardAction><Button variant="outline" size="sm" onClick={onCreate}><PlusIcon /> Créer une clé</Button></CardAction>
      </CardHeader>
      {keys.length === 0 ? (
        <Empty className="py-12">
          <EmptyHeader>
            <EmptyMedia variant="icon"><KeyRoundIcon /></EmptyMedia>
            <EmptyTitle>Aucune clé pour l'instant.</EmptyTitle>
            <EmptyDescription>Créez une première clé pour appeler l'API.</EmptyDescription>
          </EmptyHeader>
          <EmptyContent><Button onClick={onCreate}><PlusIcon /> Créer une clé</Button></EmptyContent>
        </Empty>
      ) : (
        <Table className="min-w-[640px]">
          <TableHeader className="bg-muted/40">
            <TableRow className="text-xs hover:bg-transparent">
              <TableHead className="pl-4">Nom</TableHead><TableHead>Identifiant</TableHead><TableHead>État</TableHead>
              <TableHead className="text-right">Requêtes 30 j</TableHead><TableHead>Créée le</TableHead><TableHead className="w-12 pr-4"><span className="sr-only">Actions</span></TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {keys.map((k) => {
              const on = k.status === "active";
              return (
                <TableRow key={k.keyId} className={cn(!on && "text-muted-foreground")}>
                  <TableCell className="pl-4 font-medium">{k.label}</TableCell>
                  <TableCell><code className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs">{k.preview}</code></TableCell>
                  <TableCell>{on ? <ToneBadge tone="good">active</ToneBadge> : <ToneBadge tone="muted">révoquée</ToneBadge>}</TableCell>
                  <TableCell className="text-right tabular-nums">{fmt(perKey.get(k.keyId)?.requests ?? 0)}</TableCell>
                  <TableCell className="text-muted-foreground">{fmtDate(k.createdAt)}</TableCell>
                  <TableCell className="pr-4 text-right">
                    {on ? (
                      <DropdownMenu>
                        <DropdownMenuTrigger asChild>
                          <Button variant="ghost" size="icon-sm" aria-label={`Actions pour la clé ${k.label}`}><MoreHorizontalIcon /></Button>
                        </DropdownMenuTrigger>
                        <DropdownMenuContent align="end" className="w-48">
                          <DropdownMenuLabel className="truncate text-xs font-normal text-muted-foreground">{k.label}</DropdownMenuLabel>
                          <DropdownMenuItem onSelect={() => void navigator.clipboard.writeText(k.keyId).then(() => toast.success("Identifiant copié"))}><CopyIcon /> Copier l'identifiant</DropdownMenuItem>
                          <DropdownMenuSeparator />
                          <DropdownMenuItem variant="destructive" onSelect={() => setTarget(k)}><BanIcon /> Révoquer…</DropdownMenuItem>
                        </DropdownMenuContent>
                      </DropdownMenu>
                    ) : k.revokedAt ? <span className="text-xs whitespace-nowrap">le {fmtDate(k.revokedAt)}</span> : null}
                  </TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
      )}
      <AlertDialog open={target !== null} onOpenChange={(o) => { if (!o && !busy) setTarget(null); }}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Révoquer « {target?.label} » ?</AlertDialogTitle>
            <AlertDialogDescription>
              Les requêtes signées avec <code className="font-mono text-xs">{target?.preview}</code> seront refusées. Une révocation prend effet sur la passerelle en 15 secondes environ et ne peut pas être annulée.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={busy}>Annuler</AlertDialogCancel>
            <AlertDialogAction variant="destructive" disabled={busy} onClick={(e) => { e.preventDefault(); confirm(); }}>
              {busy && <Spinner />} Révoquer la clé
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </Card>
  );
}

function CreateKeyDialog({ open, onOpenChange, createKey }: { open: boolean; onOpenChange: (o: boolean) => void; createKey: (label: string) => Promise<{ key: string }> }) {
  const [label, setLabel] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const close = () => { onOpenChange(false); setFresh(null); setCopied(false); setError(null); };
  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setBusy(true);
    createKey(label)
      .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
      .catch((err: Error) => setError(err.message))
      .finally(() => setBusy(false));
  };
  return (
    <Dialog open={open} onOpenChange={(o) => { if (o) onOpenChange(true); else if (!fresh && !busy) close(); }}>
      <DialogContent showCloseButton={!fresh} className="sm:max-w-md"
        onInteractOutside={(e) => { if (fresh) e.preventDefault(); }} onEscapeKeyDown={(e) => { if (fresh) e.preventDefault(); }}>
        {!fresh ? (
          <form onSubmit={submit} className="grid gap-5">
            <DialogHeader>
              <DialogTitle>Nouvelle clé API</DialogTitle>
              <DialogDescription>La clé complète ne sera affichée qu'une seule fois, juste après sa création.</DialogDescription>
            </DialogHeader>
            <Field data-invalid={error ? true : undefined}>
              <FieldLabel htmlFor="v1-key-label">Nom de la clé</FieldLabel>
              <Input id="v1-key-label" value={label} onChange={(e) => setLabel(e.target.value)} placeholder="ex. production" maxLength={64} autoFocus aria-invalid={error ? true : undefined} />
              <FieldDescription>Optionnel, 64 caractères au plus. Sert seulement à la reconnaître.</FieldDescription>
              {error && <FieldError>{error}</FieldError>}
            </Field>
            <DialogFooter>
              <Button type="button" variant="outline" onClick={close} disabled={busy}>Annuler</Button>
              <Button type="submit" disabled={busy}>{busy && <Spinner />} Créer une clé</Button>
            </DialogFooter>
          </form>
        ) : (
          <div className="grid gap-5" role="status">
            <DialogHeader>
              <DialogTitle className="flex items-center gap-2"><span className="flex size-6 items-center justify-center rounded-full bg-success/15 text-success"><CheckIcon className="size-3.5" /></span> Clé créée</DialogTitle>
              <DialogDescription className="sr-only">Clé API complète</DialogDescription>
            </DialogHeader>
            <Alert className="border-warning/30 bg-warning/8">
              <TriangleAlertIcon className="text-warning!" />
              <AlertTitle>Copiez cette clé maintenant : elle ne sera plus jamais affichée.</AlertTitle>
              <AlertDescription>Conservez-la dans un gestionnaire de secrets.</AlertDescription>
            </Alert>
            <pre className="rounded-lg border bg-muted/60 p-3 font-mono text-xs leading-relaxed break-all whitespace-pre-wrap select-all">{fresh}</pre>
            <DialogFooter>
              <Button variant="outline" onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
                {copied ? <CheckIcon /> : <CopyIcon />} {copied ? "Copiée" : "Copier"}
              </Button>
              <Button onClick={close}>J'ai copié la clé</Button>
            </DialogFooter>
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}

function KeyUsage({ summary, keys }: { summary: UsageSummary; keys: ApiKey[] }) {
  if (summary.perKey.size === 0) return null;
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  const total = Math.max(1, summary.total.requests);
  return (
    <Card className="gap-0 pb-0">
      <CardHeader className="border-b">
        <CardTitle>Consommation par clé</CardTitle>
        <CardDescription>30 derniers jours, triée par nombre de requêtes.</CardDescription>
      </CardHeader>
      <Table className="min-w-[560px]">
        <TableHeader className="bg-muted/40">
          <TableRow className="text-xs hover:bg-transparent">
            <TableHead className="pl-4">Clé</TableHead><TableHead className="text-right">Requêtes</TableHead>
            <TableHead className="text-right">Messages WS</TableHead><TableHead className="pr-4 text-right">Refus quota</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {[...summary.perKey].map(([id, c]) => (
            <TableRow key={id}>
              <TableCell className="pl-4">
                <div className="flex min-w-40 flex-col gap-1.5">
                  {labels.has(id) ? <span className="font-medium">{labels.get(id)}</span> : <code className="font-mono text-xs">{id}</code>}
                  <span className="h-1 w-full max-w-48 overflow-hidden rounded-full bg-muted"><span className="block h-full rounded-full bg-chart-1" style={{ width: `${(c.requests / total) * 100}%` }} /></span>
                </div>
              </TableCell>
              <TableCell className="text-right tabular-nums">{fmt(c.requests)}<span className="block text-xs text-muted-foreground">{pct(c.requests, total)}</span></TableCell>
              <TableCell className="text-right tabular-nums">{fmt(c.ws)}</TableCell>
              <TableCell className={cn("pr-4 text-right tabular-nums", c.rejected ? "font-medium text-destructive" : "text-muted-foreground")}>{fmt(c.rejected)}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </Card>
  );
}
