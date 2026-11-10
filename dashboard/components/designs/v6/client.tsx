"use client";
// Client : liste des clés (maître) + détail de la clé sélectionnée, au-dessus des quotas globaux.
import { useCallback, useState } from "react";
import { BookOpenIcon, CheckIcon, CopyIcon, KeyRoundIcon, PlusIcon, ShieldAlertIcon, Trash2Icon, TriangleAlertIcon } from "lucide-react";
import { toast } from "sonner";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS } from "@/lib/status";
import type { Counts, Limits } from "@/lib/usage";
import type { ApiKey, ClientDashboardProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle, AlertDialogTrigger } from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Kbd } from "@/components/ui/kbd";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { AppShell, useHotkey, type Cmd } from "./shell";
import { Code, DetailSheet, Dot, Figure, FigureRow, MasterList, Panel, Pill, TableBox, useIsMobile, type Tone } from "./ui";
import { Legend, SmoothChart, TipBox, dayLabel } from "./charts";

const TITLE = "Clés et consommation";
const ZERO: Counts = { requests: 0, ws: 0, rejected: 0 };
const C_REQ = "var(--chart-1)";
const C_REJ = "var(--chart-5)";

export function ClientDashboard(props: ClientDashboardProps) {
  const { session, data } = props;
  const status = ACCOUNT_STATUS[session.me.status];
  if (session.me.status !== "active") {
    return (
      <AppShell session={session} section="dashboard" title={TITLE}>
        <div className="mx-auto mt-6 w-full max-w-xl lg:mt-16">
          <Panel>
            <div className="flex flex-col items-center gap-4 py-6 text-center">
              <span className={cn("flex size-12 items-center justify-center rounded-xl border bg-background/60", status.tone === "bad" ? "text-destructive" : status.tone === "warn" ? "text-warning" : "text-muted-foreground")}>
                <ShieldAlertIcon className="size-6" />
              </span>
              <div className="flex flex-col items-center gap-2">
                <Pill tone={status.tone}>Compte {status.label}</Pill>
                <p className="max-w-md text-sm text-pretty text-muted-foreground">{status.message}</p>
              </div>
              <p className="text-xs text-muted-foreground">Connecté en tant que <span className="font-medium text-foreground">{session.me.email}</span></p>
            </div>
          </Panel>
        </div>
      </AppShell>
    );
  }
  if (!data) {
    return (
      <AppShell session={session} section="dashboard" title={TITLE}>
        <div className="grid gap-4 lg:grid-cols-[minmax(280px,340px)_1fr]" aria-busy="true" aria-label="Chargement">
          <div className="v6-glass flex flex-col gap-2 rounded-xl p-4">{[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-12 w-full" />)}</div>
          <div className="flex flex-col gap-4">
            <div className="v6-glass flex flex-col gap-3 rounded-xl p-4"><Skeleton className="h-6 w-48" /><Skeleton className="h-12 w-full" /></div>
            <div className="v6-glass rounded-xl p-4"><Skeleton className="h-56 w-full" /></div>
          </div>
        </div>
      </AppShell>
    );
  }
  return <Active {...props} data={data} />;
}

function Active({ session, data, apiBase, createKey, revokeKey }: ClientDashboardProps & { data: NonNullable<ClientDashboardProps["data"]> }) {
  const { keys, limits, summary } = data;
  const [selected, setSelected] = useState<string | undefined>(keys.find((k) => k.status === "active")?.keyId);
  const [sheet, setSheet] = useState(false);
  const [creating, setCreating] = useState(false);
  const mobile = useIsMobile();
  const openCreate = useCallback(() => setCreating(true), []);
  useHotkey("n", openCreate);

  const sorted = [...keys].sort((a, b) => (a.status === b.status ? 0 : a.status === "active" ? -1 : 1));
  const key = sorted.find((k) => k.keyId === selected) ?? sorted[0];
  const active = keys.filter((k) => k.status === "active").length;
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));

  const commands: Cmd[] = [
    { id: "new-key", group: "Actions", label: "Créer une clé", icon: PlusIcon, shortcut: "N", keywords: ["nouvelle", "api"], run: openCreate },
    ...sorted.map((k): Cmd => ({ id: `key-${k.keyId}`, group: "Clés", label: k.label, hint: k.status === "active" ? k.preview : "révoquée", icon: KeyRoundIcon,
      run: () => { setSelected(k.keyId); if (mobile) setSheet(true); } })),
  ];

  const detail = key && <KeyDetail k={key} counts={summary.perKey.get(key.keyId) ?? ZERO} total={summary.total} perKey={summary.perKey} labels={labels} revokeKey={revokeKey} />;

  return (
    <AppShell session={session} section="dashboard" title={TITLE} commands={commands}
      actions={<Button size="sm" onClick={openCreate} className="hidden sm:inline-flex"><PlusIcon /> Nouvelle clé <Kbd className="bg-primary-foreground/20 text-primary-foreground">N</Kbd></Button>}>
      <div className="grid items-start gap-4 lg:grid-cols-[minmax(280px,340px)_1fr]">
        {/* Maître */}
        <Panel title="Clés API" icon={<KeyRoundIcon />} description={`${active} active(s) sur ${keys.length}`} className="lg:sticky lg:top-20"
          actions={<Button size="sm" variant="outline" onClick={openCreate} className="sm:hidden"><PlusIcon /> Nouvelle</Button>} bodyClassName="p-2">
          {keys.length === 0 ? (
            <Empty className="py-8">
              <EmptyHeader>
                <EmptyMedia variant="icon"><KeyRoundIcon /></EmptyMedia>
                <EmptyTitle>Aucune clé pour l'instant.</EmptyTitle>
                <EmptyDescription>Créez votre première clé pour appeler l'API.</EmptyDescription>
              </EmptyHeader>
              <Button size="sm" onClick={openCreate}><PlusIcon /> Créer une clé</Button>
            </Empty>
          ) : (
            <MasterList label="Clés API" items={sorted} getId={(k) => k.keyId} selected={key?.keyId} onSelect={setSelected}
              onOpen={() => { if (mobile) setSheet(true); }}
              render={(k) => {
                const c = summary.perKey.get(k.keyId) ?? ZERO;
                return (
                  <>
                    <Dot tone={k.status === "active" ? "good" : "muted"} />
                    <span className="min-w-0 flex-1">
                      <span className={cn("block truncate font-semibold", k.status !== "active" && "text-muted-foreground line-through decoration-1")}>{k.label}</span>
                      <span className="block truncate font-mono text-[11px] text-muted-foreground">{k.preview}</span>
                    </span>
                    <span className="text-right">
                      <span className="block font-mono text-xs font-medium tabular-nums">{fmt(c.requests)}</span>
                      <span className="block text-[10px] text-muted-foreground">{k.status === "active" ? "req. 30 j" : "révoquée"}</span>
                    </span>
                  </>
                );
              }} />
          )}
          <div className="hidden items-center justify-between gap-2 border-t lg:flex border-[var(--v6-glass-border)] px-2 pt-2 pb-1 text-[11px] text-muted-foreground">
            <span className="flex items-center gap-1"><Kbd>↑</Kbd><Kbd>↓</Kbd> parcourir</span>
            <span className="flex items-center gap-1"><Kbd>N</Kbd> nouvelle clé</span>
          </div>
        </Panel>

        {/* Détail */}
        <div className="flex min-w-0 flex-col gap-4">
          <div className="hidden lg:block">{detail}</div>
          <Quotas limits={limits} today={summary.today} active={active} total={keys.length} apiBase={apiBase} />
          <Panel title="Consommation (30 jours)" description="Toutes clés confondues · remontée environ chaque minute"
            actions={<Legend items={[{ label: "Requêtes", color: C_REQ }, { label: "Refusées par quota", color: C_REJ }]} />}>
            <FigureRow className="mb-4">
              <Figure label="Requêtes" value={fmt(summary.total.requests)} />
              <Figure label="Refusées par quota" value={fmt(summary.total.rejected)} tone={summary.total.rejected ? "bad" : undefined} />
              <Figure label="Messages WS" value={fmt(summary.total.ws)} />
              <Figure label="Pic journalier" value={fmt(summary.peak)} />
            </FigureRow>
            <SmoothChart id="usage" ariaLabel="Requêtes par jour sur 30 jours" x="day" height={240}
              data={summary.days.map(({ day, counts }) => ({ day, requests: counts.requests, rejected: counts.rejected, ws: counts.ws }))}
              series={[{ key: "requests", label: "Requêtes", color: C_REQ }, { key: "rejected", label: "Refusées par quota", color: C_REJ }]}
              tickFormatter={(v) => dayLabel(String(v))}
              tip={(r) => (
                <TipBox title={dayLabel(r.day, true)} rows={[
                  { label: "Requêtes", value: fmt(r.requests), color: C_REQ },
                  { label: "Refusées par quota", value: fmt(r.rejected), color: C_REJ, tone: r.rejected ? "text-destructive" : undefined },
                  { label: "Messages WS", value: fmt(r.ws) },
                ]} foot={r.requests + r.rejected > 0 ? `${((r.rejected / (r.requests + r.rejected)) * 100).toLocaleString("fr-FR", { maximumFractionDigits: 2 })} % refusées` : "aucun appel"} />
              )} />
          </Panel>
          <PerKey perKey={summary.perKey} labels={labels} selected={key?.keyId} onSelect={(id) => { setSelected(id); if (mobile) setSheet(true); }} />
        </div>
      </div>

      {key && (
        <DetailSheet open={sheet && mobile} onOpenChange={setSheet} title={key.label} description={key.preview}>{detail}</DetailSheet>
      )}
      <CreateKey open={creating} setOpen={setCreating} createKey={createKey} />
    </AppShell>
  );
}

function KeyDetail({ k, counts, total, perKey, labels, revokeKey }: {
  k: ApiKey; counts: Counts; total: Counts; perKey: Map<string, Counts>; labels: Map<string, string>; revokeKey: (id: string) => Promise<unknown>;
}) {
  const share = total.requests ? counts.requests / total.requests : 0;
  const rejRate = counts.requests + counts.rejected ? counts.rejected / (counts.requests + counts.rejected) : 0;
  const isActive = k.status === "active";
  const rows = [...perKey].filter(([, c]) => c.requests > 0);
  return (
    <Panel className="overflow-hidden" bodyClassName="p-0">
      <div className="flex flex-wrap items-start gap-3 border-b border-[var(--v6-glass-border)] bg-gradient-to-r from-primary/8 to-transparent px-4 py-4">
        <span className="flex size-10 items-center justify-center rounded-lg border border-primary/30 bg-primary/12 text-primary"><KeyRoundIcon className="size-5" /></span>
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="truncate font-heading text-lg font-bold">{k.label}</h2>
            <Pill tone={isActive ? "good" : "muted"}>{isActive ? "active" : "révoquée"}</Pill>
          </div>
          <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
            <Code>{k.preview}</Code>
            <span>créée le {fmtDate(k.createdAt)}</span>
            {k.revokedAt && <span>révoquée le {fmtDate(k.revokedAt)}</span>}
          </div>
        </div>
        {isActive && (
          <AlertDialog>
            <AlertDialogTrigger asChild>
              <Button variant="outline" size="sm" className="border-destructive/40 text-destructive hover:bg-destructive/10 hover:text-destructive"><Trash2Icon /> Révoquer</Button>
            </AlertDialogTrigger>
            <AlertDialogContent>
              <AlertDialogHeader>
                <AlertDialogTitle>Révoquer « {k.label} » ?</AlertDialogTitle>
                <AlertDialogDescription>
                  Les appels faits avec <span className="font-mono">{k.preview}</span> seront refusés. Une révocation prend effet sur la passerelle en 15 secondes environ. Cette action est définitive.
                </AlertDialogDescription>
              </AlertDialogHeader>
              <AlertDialogFooter>
                <AlertDialogCancel>Annuler</AlertDialogCancel>
                <AlertDialogAction variant="destructive" onClick={() => void revokeKey(k.keyId).then(() => toast.success(`Clé « ${k.label} » révoquée`), (e: Error) => toast.error(e.message))}>Révoquer</AlertDialogAction>
              </AlertDialogFooter>
            </AlertDialogContent>
          </AlertDialog>
        )}
      </div>
      <div className="flex flex-col gap-5 p-4">
        <FigureRow>
          <Figure label="Requêtes 30 j" value={fmt(counts.requests)} />
          <Figure label="Messages WS" value={fmt(counts.ws)} />
          <Figure label="Refus quota" value={fmt(counts.rejected)} tone={counts.rejected ? "bad" : undefined}
            sub={counts.rejected ? `${(rejRate * 100).toLocaleString("fr-FR", { maximumFractionDigits: 2 })} % des appels` : undefined} />
          <Figure label="Part du trafic" value={`${(share * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %`} />
        </FigureRow>
        {rows.length > 0 && (
          <div className="flex flex-col gap-2">
            <span className="text-[11px] font-semibold tracking-wide text-muted-foreground uppercase">Répartition des requêtes sur 30 jours</span>
            <div className="flex h-3 w-full overflow-hidden rounded-full bg-muted" role="img" aria-label="Part de chaque clé dans les requêtes">
              {rows.map(([id, c]) => (
                <div key={id} title={`${labels.get(id) ?? id} : ${fmt(c.requests)} requêtes`}
                  className={cn("h-full border-r border-background/60 transition-opacity", id === k.keyId ? "bg-primary shadow-[0_0_12px_var(--primary)]" : "bg-primary/25")}
                  style={{ width: `${(c.requests / Math.max(1, total.requests)) * 100}%` }} />
              ))}
            </div>
            <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
              {rows.map(([id, c]) => (
                <span key={id} className={cn("flex items-center gap-1.5 tabular-nums", id === k.keyId && "font-semibold text-foreground")}>
                  <span className={cn("size-2 rounded-full", id === k.keyId ? "bg-primary" : "bg-primary/30")} />
                  {labels.get(id) ?? id} {((c.requests / Math.max(1, total.requests)) * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} %
                </span>
              ))}
            </div>
          </div>
        )}
        <p className="text-xs text-muted-foreground">Une révocation prend effet sur la passerelle en 15 secondes environ.</p>
      </div>
    </Panel>
  );
}

function Quotas({ limits, today, active, total, apiBase }: { limits: Limits; today: Counts; active: number; total: number; apiBase?: string }) {
  const pct = limits.daily ? today.requests / limits.daily : 0;
  const tone: Tone | undefined = pct > 0.9 ? "bad" : pct > 0.7 ? "warn" : undefined;
  return (
    <Panel title="Quotas du compte" description="Limites appliquées à toutes vos clés">
      <FigureRow>
        <Figure className="sm:min-w-56" label="Requêtes aujourd'hui" value={<>{fmt(today.requests)} <span className="text-sm font-medium text-muted-foreground">/ {fmt(limits.daily)}</span></>}
          tone={tone} meter={[today.requests, limits.daily]} sub={`${(pct * 100).toLocaleString("fr-FR", { maximumFractionDigits: 1 })} % du quota journalier`} />
        <Figure label="Débit" value={<>{fmt(limits.rpm)} <span className="text-sm font-medium text-muted-foreground">req/min</span></>} />
        <Figure label="WebSocket" value={<>{fmt(limits.ws)} <span className="text-sm font-medium text-muted-foreground">connexions</span></>} sub={`${fmt(limits.subs)} abonnements chacune`} />
        <Figure label="Clés actives" value={<>{active} <span className="text-sm font-medium text-muted-foreground">/ {total}</span></>} />
      </FigureRow>
      {apiBase && (
        <div className="mt-4 flex flex-wrap items-center gap-2 rounded-lg border border-dashed px-3 py-2 text-sm">
          <span className="text-xs font-semibold tracking-wide text-muted-foreground uppercase">API</span>
          <Code>{apiBase}</Code>
          <a href={apiBase} className="ml-auto inline-flex items-center gap-1 text-sm font-medium text-primary hover:underline"><BookOpenIcon className="size-3.5" /> documentation</a>
        </div>
      )}
    </Panel>
  );
}

function PerKey({ perKey, labels, selected, onSelect }: { perKey: Map<string, Counts>; labels: Map<string, string>; selected?: string; onSelect: (id: string) => void }) {
  if (perKey.size === 0) return null;
  return (
    <Panel title="Consommation par clé" description="30 derniers jours">
      <TableBox>
        <Table>
          <TableHeader>
            <TableRow><TableHead>Clé</TableHead><TableHead className="text-right">Requêtes</TableHead><TableHead className="text-right">Messages WS</TableHead><TableHead className="text-right">Refus quota</TableHead></TableRow>
          </TableHeader>
          <TableBody>
            {[...perKey].map(([id, c]) => (
              <TableRow key={id} data-state={id === selected ? "selected" : undefined} className="cursor-pointer" onClick={() => onSelect(id)}>
                <TableCell className="font-medium">{labels.get(id) ?? <Code>{id}</Code>}</TableCell>
                <TableCell className="text-right tabular-nums">{fmt(c.requests)}</TableCell>
                <TableCell className="text-right tabular-nums">{fmt(c.ws)}</TableCell>
                <TableCell className={cn("text-right tabular-nums", c.rejected ? "text-destructive" : "text-muted-foreground")}>{fmt(c.rejected)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </TableBox>
    </Panel>
  );
}

function CreateKey({ open, setOpen, createKey }: { open: boolean; setOpen: (o: boolean) => void; createKey: (label: string) => Promise<{ key: string }> }) {
  const [label, setLabel] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [fresh, setFresh] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const close = () => { setOpen(false); setFresh(null); setCopied(false); setError(null); };
  return (
    <Dialog open={open} onOpenChange={(o) => { if (o) setOpen(true); else if (!fresh) close(); }}>
      <DialogContent className="v6-glass-strong sm:max-w-lg" showCloseButton={!fresh}
        onInteractOutside={(e) => { if (fresh) e.preventDefault(); }} onEscapeKeyDown={(e) => { if (fresh) e.preventDefault(); }}>
        {!fresh ? (
          <form className="flex flex-col gap-4" onSubmit={(e) => {
            e.preventDefault();
            setError(null);
            setBusy(true);
            createKey(label.trim() || "clé")
              .then((r) => { setFresh(r.key); setCopied(false); setLabel(""); })
              .catch((err: Error) => setError(err.message))
              .finally(() => setBusy(false));
          }}>
            <DialogHeader>
              <DialogTitle className="font-heading">Créer une clé</DialogTitle>
              <DialogDescription>La clé complète ne sera affichée qu'une seule fois, juste après sa création.</DialogDescription>
            </DialogHeader>
            <Field>
              <FieldLabel htmlFor="v6-key-label">Nom de la clé</FieldLabel>
              <Input id="v6-key-label" autoFocus value={label} onChange={(e) => setLabel(e.target.value)} placeholder="ex. production" maxLength={64} />
              <FieldDescription className="flex justify-between"><span>Facultatif, 64 caractères au plus.</span><span className="tabular-nums">{label.length}/64</span></FieldDescription>
            </Field>
            {error && (
              <Alert variant="destructive"><TriangleAlertIcon /><AlertTitle>Création impossible</AlertTitle><AlertDescription>{error}</AlertDescription></Alert>
            )}
            <DialogFooter>
              <Button type="button" variant="ghost" onClick={close}>Annuler</Button>
              <Button type="submit" disabled={busy}>{busy ? <Spinner /> : <PlusIcon />} Créer une clé</Button>
            </DialogFooter>
          </form>
        ) : (
          <div className="flex flex-col gap-4" role="status">
            <DialogHeader>
              <DialogTitle className="font-heading">Clé créée</DialogTitle>
              <DialogDescription className="font-semibold text-warning">Copiez cette clé maintenant : elle ne sera plus jamais affichée.</DialogDescription>
            </DialogHeader>
            <pre className="rounded-lg border border-primary/30 bg-background/70 p-3 font-mono text-[12px] leading-relaxed break-all whitespace-pre-wrap shadow-[inset_0_0_20px_-10px_var(--primary)]">{fresh}</pre>
            <DialogFooter>
              <Button variant="outline" onClick={() => void navigator.clipboard.writeText(fresh).then(() => setCopied(true))}>
                {copied ? <><CheckIcon className="text-success" /> Copiée</> : <><CopyIcon /> Copier</>}
              </Button>
              <Button onClick={close}>J'ai copié la clé</Button>
            </DialogFooter>
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}
