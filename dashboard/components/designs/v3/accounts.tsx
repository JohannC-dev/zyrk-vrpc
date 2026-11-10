"use client";
import { useState } from "react";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Switch } from "@/components/ui/switch";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { Headline, LinkTabs, Mark, Page, TextButton } from "./ui";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];
const PLURAL: Record<AccountStatus, string> = { pending: "En attente", active: "Actifs", suspended: "Suspendus", refused: "Refusés" };
const FIELDS: { k: keyof Limits; label: string; unit: string }[] = [
  { k: "rpm", label: "Débit", unit: "requêtes par minute" },
  { k: "daily", label: "Quota du jour", unit: "requêtes par jour" },
  { k: "ws", label: "WebSocket", unit: "connexions simultanées" },
  { k: "subs", label: "Abonnements", unit: "par connexion WebSocket" },
];

export function AdminAccounts({ session, users: all, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<AccountStatus | "all">("pending");
  const count = (s: AccountStatus) => all?.filter((u) => u.status === s).length ?? 0;
  const users = all?.filter((u) => filter === "all" || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  const waiting = count("pending");
  return (
    <Page session={session} section="admin">
      <Headline kicker="Administration · comptes"
        title={all === undefined ? "Comptes" : waiting ? <><span className="v3-num">{waiting}</span> {waiting > 1 ? "demandes attendent" : "demande attend"} votre décision</> : "Aucune demande en attente"}
        lede={all && <>{fmt(all.length)} comptes au total, dont {fmt(count("active"))} actifs. Les nouveaux comptes restent en attente jusqu'à votre approbation.</>} />
      <div className="border-y-[3px] border-double border-(--v3-rule) py-3">
        <LinkTabs label="Filtrer par état" value={filter} onChange={setFilter}
          items={[...FILTERS.map((s) => ({ id: s, label: <>{PLURAL[s]} <span className="v3-num text-muted-foreground">({count(s)})</span></> })),
            { id: "all" as const, label: <>Tous <span className="v3-num text-muted-foreground">({all?.length ?? 0})</span></> }]} />
      </div>
      {users === undefined ? (
        <div className="divide-y divide-border">{[0, 1, 2].map((i) => <div key={i} className="py-8"><Skeleton className="h-7 w-2/3" /><Skeleton className="mt-3 h-4 w-1/3" /><Skeleton className="mt-6 h-4 w-full" /></div>)}</div>
      ) : users.length === 0 ? (
        <p className="py-16 text-center font-heading text-2xl text-muted-foreground italic">Aucun compte dans cette catégorie.</p>
      ) : (
        <ol className="divide-y divide-border">
          {users.map((u) => <AccountCard key={u.id} u={u} setStatus={setStatus} setLimits={setLimits} setFunctionsEnabled={setFunctionsEnabled} />)}
        </ol>
      )}
    </Page>
  );
}

function AccountCard({ u, setStatus, setLimits, setFunctionsEnabled }: { u: AdminUser } & Pick<AdminAccountsProps, "setStatus" | "setLimits" | "setFunctionsEnabled">) {
  const s = ACCOUNT_STATUS[u.status];
  const actions = s.actions.filter((a) => !(a.notForAdmin && u.role === "admin"));
  const switchId = `fn-${u.id}`;
  return (
    <li className="grid gap-x-10 gap-y-5 py-8 md:grid-cols-[1fr_15rem]">
      <div className="min-w-0">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <Mark tone={s.tone}>{s.label}</Mark>
          {u.role === "admin" && <span className="v3-caps text-[13px] text-primary">admin</span>}
        </div>
        <p className="mt-1.5 font-heading text-2xl leading-snug font-medium break-all sm:text-[1.7rem]">{u.email}</p>
        <p className="mt-1 text-[15px] text-muted-foreground">{u.name && <>{u.name} · </>}inscrit le {fmtDate(u.createdAt)}</p>
        <p className="v3-num mt-4 text-[15px]">
          {fmt(u.limits.rpm)} req/min · {fmt(u.limits.daily)} par jour · {u.limits.ws} WebSocket · {u.limits.subs} abonnements
          <LimitsDialog u={u} onSave={(l) => setLimits(u.id, l)} />
        </p>
      </div>
      <div className="flex flex-col gap-4 md:border-l md:border-border md:pl-6">
        <label htmlFor={switchId} className="flex items-center justify-between gap-3 text-[15px]">
          Fonctions hébergées
          <Switch id={switchId} checked={u.functionsEnabled} onCheckedChange={(v) => void setFunctionsEnabled(u.id, v)} />
        </label>
        {actions.length > 0 && (
          <div className="flex flex-wrap gap-x-5 gap-y-2">
            {actions.map((a) => (
              <TextButton key={a.to} tone={a.to === "active" ? undefined : "bad"} onClick={() => void setStatus(u.id, a.to)}>{a.label}</TextButton>
            ))}
          </div>
        )}
      </div>
    </li>
  );
}

function LimitsDialog({ u, onSave }: { u: AdminUser; onSave: (l: Limits) => Promise<unknown> }) {
  return (
    <Dialog>
      <DialogTrigger asChild><TextButton className="ml-3 whitespace-nowrap" aria-label={`Modifier les limites de ${u.email}`}>Modifier</TextButton></DialogTrigger>
      <DialogContent data-design="v3" className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle className="font-heading text-2xl font-medium">Limites du compte</DialogTitle>
          <DialogDescription className="break-all">{u.email}</DialogDescription>
        </DialogHeader>
        <LimitsEditor value={u.limits} onSave={onSave} />
      </DialogContent>
    </Dialog>
  );
}

/** Monté à chaque ouverture : repart des valeurs enregistrées. */
function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => Promise<unknown> }) {
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  return (
    <form onSubmit={(e) => { e.preventDefault(); void onSave(l).then(() => setSaved(true)); }}>
      <div className="divide-y divide-border border-y border-border">
        {FIELDS.map((f) => (
          <label key={f.k} className="flex items-center justify-between gap-4 py-3">
            <span><span className="block text-[15px] font-medium">{f.label}</span><span className="block text-sm text-muted-foreground">{f.unit}</span></span>
            <Input type="number" min={0} value={l[f.k]} aria-label={f.label} className="v3-num h-9 w-32 text-right text-base"
              onChange={(e) => { setSaved(false); setL({ ...l, [f.k]: Number(e.target.value) }); }} />
          </label>
        ))}
      </div>
      <DialogFooter className="mt-4 items-center sm:justify-between">
        <span aria-live="polite" className="text-sm text-success">{saved && !dirty && "✓ Enregistré"}</span>
        <Button type="submit" disabled={!dirty}>Enregistrer</Button>
      </DialogFooter>
    </form>
  );
}
