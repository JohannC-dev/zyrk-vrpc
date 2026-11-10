"use client";
// Administration des comptes : filtre par état, limites, fonctions hébergées, transitions.
import { useState } from "react";
import { CheckIcon, CopyIcon, MoreHorizontalIcon, SlidersHorizontalIcon, UsersIcon } from "lucide-react";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldDescription, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Switch } from "@/components/ui/switch";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS, type AccountStatus, type StatusAction } from "@/lib/status";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { cn } from "@/lib/utils";
import { StatusBadge, initials } from "./common";
import { AppShell } from "./shell";
import { Avatar, AvatarFallback } from "@/components/ui/avatar";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];
type Filter = AccountStatus | "all";
const TAB_LABELS: Record<AccountStatus, string> = { pending: "En attente", active: "Actifs", suspended: "Suspendus", refused: "Refusés" };
const TITLES: Record<Filter, string> = { pending: "Comptes en attente", active: "Comptes actifs", suspended: "Comptes suspendus", refused: "Comptes refusés", all: "Tous les comptes" };

const LIMIT_FIELDS: { k: keyof Limits; label: string; unit: string; help: string }[] = [
  { k: "rpm", label: "Débit", unit: "req/min", help: "Requêtes par minute" },
  { k: "daily", label: "Quota journalier", unit: "req/jour", help: "Requêtes par jour" },
  { k: "ws", label: "WebSocket", unit: "connexions", help: "Connexions simultanées" },
  { k: "subs", label: "Abonnements", unit: "par connexion", help: "Abonnements par connexion WS" },
];

export function AdminAccounts({ session, users, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<Filter>("pending");
  const [editing, setEditing] = useState<AdminUser | null>(null);
  const count = (s: AccountStatus) => users?.filter((u) => u.status === s).length ?? 0;
  const shown = users?.filter((u) => filter === "all" || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  const current = editing && users?.find((u) => u.id === editing.id);
  return (
    <AppShell session={session} section="admin" title="Comptes"
      description="Validez les inscriptions, ajustez les limites de chaque compte et l'accès aux fonctions hébergées.">
      <Tabs value={filter} onValueChange={(v) => setFilter(v as Filter)} className="gap-4">
        <div className="-mx-4 overflow-x-auto px-4 md:mx-0 md:px-0">
          <TabsList aria-label="Filtrer par état" className="w-max">
            {FILTERS.map((s) => (
              <TabsTrigger key={s} value={s} className="gap-1.5 px-3">
                {TAB_LABELS[s]}
                <CountBadge n={count(s)} loading={!users} strong={s === "pending" && count(s) > 0} />
              </TabsTrigger>
            ))}
            <TabsTrigger value="all" className="gap-1.5 px-3">Tous <CountBadge n={users?.length ?? 0} loading={!users} /></TabsTrigger>
          </TabsList>
        </div>
        <Card className="gap-0 pb-0">
          <CardHeader className="border-b">
            <CardTitle>{TITLES[filter]}</CardTitle>
            <CardDescription>Du plus récent au plus ancien.{filter === "pending" ? " Approuvez un compte pour qu'il puisse créer des clés." : ""}</CardDescription>
          </CardHeader>
          {!shown ? <TableSkeleton /> : shown.length === 0 ? (
            <Empty className="py-14">
              <EmptyHeader>
                <EmptyMedia variant="icon"><UsersIcon /></EmptyMedia>
                <EmptyTitle>Aucun compte dans cette catégorie.</EmptyTitle>
                <EmptyDescription>{filter === "pending" ? "Toutes les inscriptions ont été traitées." : "Changez de filtre pour voir d'autres comptes."}</EmptyDescription>
              </EmptyHeader>
            </Empty>
          ) : (
            <Table className="min-w-[860px]">
              <TableHeader className="bg-muted/40">
                <TableRow className="text-xs hover:bg-transparent">
                  <TableHead className="pl-4">Compte</TableHead><TableHead>Inscrit le</TableHead><TableHead>État</TableHead>
                  <TableHead>Limites <span className="font-normal text-muted-foreground">(rpm / jour / ws / abonnements)</span></TableHead>
                  <TableHead className="w-24 leading-tight whitespace-normal">Fonctions hébergées</TableHead><TableHead className="pr-4 text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {shown.map((u) => (
                  <UserRow key={u.id} u={u} onEdit={() => setEditing(u)} setStatus={setStatus} setFunctionsEnabled={setFunctionsEnabled} />
                ))}
              </TableBody>
            </Table>
          )}
        </Card>
      </Tabs>
      {current && <LimitsDialog key={current.id} user={current} onClose={() => setEditing(null)} onSave={(l) => setLimits(current.id, l)} />}
    </AppShell>
  );
}

function CountBadge({ n, loading, strong }: { n: number; loading: boolean; strong?: boolean }) {
  if (loading) return <Skeleton className="h-4 w-5 rounded-full" />;
  return <Badge variant={strong ? "default" : "secondary"} className={cn("h-4.5 min-w-5 px-1.5 tabular-nums", !strong && "bg-foreground/8 text-muted-foreground")}>{n}</Badge>;
}

function TableSkeleton() {
  return (
    <div className="divide-y" role="status" aria-label="Chargement des comptes">
      {[0, 1, 2, 3].map((i) => (
        <div key={i} className="flex items-center gap-4 px-4 py-3.5">
          <Skeleton className="size-8 rounded-full" />
          <div className="flex-1 space-y-1.5"><Skeleton className="h-3.5 w-56 max-w-full" /><Skeleton className="h-3 w-32" /></div>
          <Skeleton className="hidden h-5 w-16 rounded-full sm:block" /><Skeleton className="hidden h-7 w-40 md:block" /><Skeleton className="h-7 w-20" />
        </div>
      ))}
    </div>
  );
}

function UserRow({ u, onEdit, setStatus, setFunctionsEnabled }: {
  u: AdminUser; onEdit: () => void;
  setStatus: AdminAccountsProps["setStatus"]; setFunctionsEnabled: AdminAccountsProps["setFunctionsEnabled"];
}) {
  const [busy, setBusy] = useState<AccountStatus | null>(null);
  const [fnBusy, setFnBusy] = useState(false);
  const actions = ACCOUNT_STATUS[u.status].actions.filter((a) => !(a.notForAdmin && u.role === "admin"));
  const run = (a: StatusAction) => {
    setBusy(a.to);
    setStatus(u.id, a.to)
      .then(() => toast.success(`${u.email} : ${ACCOUNT_STATUS[a.to].label}`))
      .catch((e: Error) => toast.error(`${a.label} impossible`, { description: e.message }))
      .finally(() => setBusy(null));
  };
  const toggleFn = (on: boolean) => {
    setFnBusy(true);
    setFunctionsEnabled(u.id, on)
      .then(() => toast.success(on ? "Fonctions hébergées activées" : "Fonctions hébergées désactivées", { description: u.email }))
      .catch((e: Error) => toast.error("Modification impossible", { description: e.message }))
      .finally(() => setFnBusy(false));
  };
  const l = u.limits;
  return (
    <TableRow>
      <TableCell className="pl-4">
        <div className="flex min-w-0 items-center gap-3">
          <Avatar className="size-8"><AvatarFallback className="bg-muted text-[11px] font-medium text-muted-foreground">{initials(u.email)}</AvatarFallback></Avatar>
          <div className="min-w-0 max-w-60">
            <div className="flex items-center gap-1.5">
              <span className="truncate font-medium" title={u.email}>{u.email}</span>
              {u.role === "admin" && <Badge variant="outline" className="h-4.5 border-primary/30 px-1.5 text-[10px] text-primary">admin</Badge>}
            </div>
            {u.name && <div className="truncate text-xs text-muted-foreground">{u.name}</div>}
          </div>
        </div>
      </TableCell>
      <TableCell className="whitespace-nowrap text-muted-foreground">{fmtDate(u.createdAt)}</TableCell>
      <TableCell><StatusBadge status={u.status} /></TableCell>
      <TableCell>
        <button type="button" onClick={onEdit} className="group/limits flex items-center gap-2 rounded-md px-1.5 py-1 -ml-1.5 font-mono text-xs tabular-nums hover:bg-muted" aria-label={`Modifier les limites de ${u.email}`}>
          <span>{fmt(l.rpm)}</span><span className="text-muted-foreground/60">/</span><span>{fmt(l.daily)}</span>
          <span className="text-muted-foreground/60">/</span><span>{l.ws}</span><span className="text-muted-foreground/60">/</span><span>{l.subs}</span>
          <SlidersHorizontalIcon className="size-3.5 text-muted-foreground opacity-60 group-hover/limits:opacity-100" />
        </button>
      </TableCell>
      <TableCell>
        <Switch checked={u.functionsEnabled} disabled={fnBusy} onCheckedChange={toggleFn} aria-label={`Fonctions hébergées pour ${u.email}`}
          title={u.functionsEnabled ? "Fonctions hébergées activées" : "Fonctions hébergées désactivées"} />
      </TableCell>
      <TableCell className="pr-4">
        <div className="flex items-center justify-end gap-1.5">
          {actions.map((a) => (
            <Button key={a.to} size="sm" disabled={busy !== null}
              variant={a.to === "active" ? (u.status === "pending" ? "default" : "outline") : "outline"}
              className={cn(a.to !== "active" && "text-destructive hover:text-destructive")}
              onClick={() => run(a)}>
              {busy === a.to && <Spinner />} {a.label}
            </Button>
          ))}
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="ghost" size="icon-sm" aria-label={`Plus d'actions pour ${u.email}`}><MoreHorizontalIcon /></Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-56">
              <DropdownMenuLabel className="truncate text-xs font-normal text-muted-foreground">{u.email}</DropdownMenuLabel>
              <DropdownMenuItem onSelect={onEdit}><SlidersHorizontalIcon /> Modifier les limites…</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => void navigator.clipboard.writeText(u.email).then(() => toast.success("E-mail copié"))}><CopyIcon /> Copier l'e-mail</DropdownMenuItem>
              {actions.length > 0 && <DropdownMenuSeparator />}
              {actions.map((a) => (
                <DropdownMenuItem key={a.to} variant={a.to === "active" ? "default" : "destructive"} disabled={busy !== null} onSelect={() => run(a)}>{a.label}</DropdownMenuItem>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </TableCell>
    </TableRow>
  );
}

function LimitsDialog({ user, onClose, onSave }: { user: AdminUser; onClose: () => void; onSave: (l: Limits) => Promise<unknown> }) {
  const value = user.limits;
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const [busy, setBusy] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  const save = () => {
    setBusy(true);
    onSave(l)
      .then(() => { setSaved(true); toast.success("Limites enregistrées", { description: user.email }); })
      .catch((e: Error) => toast.error("Enregistrement impossible", { description: e.message }))
      .finally(() => setBusy(false));
  };
  return (
    <Dialog open onOpenChange={(o) => { if (!o) onClose(); }}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>Limites du compte</DialogTitle>
          <DialogDescription className="truncate">{user.email}</DialogDescription>
        </DialogHeader>
        <form className="grid grid-cols-1 gap-4 sm:grid-cols-2" onSubmit={(e) => { e.preventDefault(); if (dirty && !busy) save(); }}>
          {LIMIT_FIELDS.map((f) => (
            <Field key={f.k}>
              <FieldLabel htmlFor={`v1-limit-${f.k}`}>{f.label} <span className="font-mono text-xs font-normal text-muted-foreground">{f.k}</span></FieldLabel>
              <div className="relative">
                <Input id={`v1-limit-${f.k}`} type="number" min={0} inputMode="numeric" value={l[f.k]} className={cn("pr-24 font-mono tabular-nums", l[f.k] !== value[f.k] && "border-primary/60")}
                  onChange={(e) => { setSaved(false); setL({ ...l, [f.k]: Number(e.target.value) }); }} />
                <span className="pointer-events-none absolute inset-y-0 right-3 flex items-center text-xs text-muted-foreground">{f.unit}</span>
              </div>
              <FieldDescription className="text-xs">{f.help} · actuel {fmt(value[f.k])}</FieldDescription>
            </Field>
          ))}
          <DialogFooter className="items-center sm:col-span-2">
            {saved && !dirty && <span className="mr-auto flex items-center gap-1.5 text-sm text-success" role="status"><CheckIcon className="size-4" /> Enregistré</span>}
            <Button type="button" variant="outline" onClick={onClose}>Fermer</Button>
            <Button type="submit" disabled={!dirty || busy}>{busy && <Spinner />} Enregistrer</Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
