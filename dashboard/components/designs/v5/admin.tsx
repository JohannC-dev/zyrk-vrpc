"use client";
import { useState } from "react";
import { CheckIcon } from "lucide-react";
import { Skeleton } from "@/components/ui/skeleton";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Btn, Kicker, Note, PageTitle, Shell } from "./ui";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];

export function StatusTag({ status }: { status: AccountStatus }) {
  const s = ACCOUNT_STATUS[status];
  return (
    <span className={cn(
      "inline-block px-1.5 py-0.5 font-mono text-[0.65rem] font-bold uppercase tracking-widest whitespace-nowrap",
      s.tone === "good" && "bg-foreground text-background",
      s.tone === "warn" && "bg-accent text-accent-foreground outline-2 outline-foreground",
      s.tone === "bad" && "bg-destructive text-white",
      s.tone === "muted" && "border-2 border-muted-foreground text-muted-foreground",
    )}>{s.label}</span>
  );
}

export function AdminAccounts({ session, users: all, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<AccountStatus | "">("pending");
  // Filtrage côté vue : tous les comptes sont chargés pour afficher les compteurs par état.
  const count = (s: AccountStatus) => all?.filter((u) => u.status === s).length ?? 0;
  const users = all?.filter((u) => !filter || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  const segs: { id: AccountStatus | ""; label: string; n: number }[] = [
    ...FILTERS.map((s) => ({ id: s, label: ACCOUNT_STATUS[s].label, n: count(s) })),
    { id: "", label: "tous", n: all?.length ?? 0 },
  ];
  return (
    <Shell session={session} section="admin">
      <PageTitle kicker="02 / Administration">Comptes</PageTitle>

      <div role="radiogroup" aria-label="Filtrer par état" className="mt-10 grid grid-cols-2 border-2 border-foreground bg-background sm:grid-cols-5">
        {segs.map((s, i) => {
          const on = filter === s.id;
          return (
            <button key={s.id || "all"} type="button" role="radio" aria-checked={on} onClick={() => setFilter(s.id)}
              className={cn(
                "flex items-baseline justify-between gap-2 border-foreground px-3 py-3 text-left sm:flex-col sm:items-start sm:px-4",
                "border-b-2 sm:border-b-0", i % 2 === 1 && "border-l-2 sm:border-l-0", i > 0 && "sm:border-l-2",
                i === segs.length - 1 && "col-span-2 border-b-0 sm:col-span-1",
                on ? "bg-foreground text-background" : "hover:bg-accent hover:text-accent-foreground",
              )}>
              <Kicker className={on ? "bg-accent px-1 text-accent-foreground" : undefined}>{s.label}</Kicker>
              <span className="font-mono text-3xl font-extrabold leading-none tabular-nums sm:text-5xl">{all ? fmt(s.n) : "—"}</span>
            </button>
          );
        })}
      </div>

      <div className="mt-8">
        {!users ? (
          <div className="grid gap-3" aria-busy="true" aria-label="Chargement">{[0, 1, 2].map((i) => <Skeleton key={i} className="h-24 rounded-none border-2 border-foreground/30" />)}</div>
        ) : users.length === 0 ? (
          <Note className="py-10 text-center text-sm">Aucun compte dans cette catégorie.</Note>
        ) : (
          <div className="border-2 border-foreground bg-background">
            <div className="hidden grid-cols-12 bg-foreground font-mono text-[0.68rem] font-bold uppercase tracking-[0.12em] text-background lg:grid" aria-hidden>
              <span className="col-span-3 px-3 py-2">Compte</span>
              <span className="col-span-1 border-l-2 border-background px-3 py-2">État</span>
              <span className="col-span-5 border-l-2 border-background px-3 py-2">Limites (rpm / jour / ws / abonnements)</span>
              <span className="col-span-1 border-l-2 border-background px-3 py-2">Fonctions</span>
              <span className="col-span-2 border-l-2 border-background px-3 py-2">Actions</span>
            </div>
            {users.map((u, i) => (
              <Row key={u.id} u={u} first={i === 0} setStatus={setStatus} setLimits={setLimits} setFunctionsEnabled={setFunctionsEnabled} />
            ))}
          </div>
        )}
      </div>
    </Shell>
  );
}

function Row({ u, first, setStatus, setLimits, setFunctionsEnabled }: { u: AdminUser; first: boolean } & Pick<AdminAccountsProps, "setStatus" | "setLimits" | "setFunctionsEnabled">) {
  const actions = ACCOUNT_STATUS[u.status].actions.filter((a) => !(a.notForAdmin && u.role === "admin"));
  const cell = "border-foreground px-3 py-3 lg:border-l-2";
  return (
    <div className={cn("grid grid-cols-1 lg:grid-cols-12", !first && "border-t-2 border-foreground", "hover:bg-accent/15")}>
      <div className={cn("col-span-1 min-w-0 px-3 py-3 lg:col-span-3")}>
        <div className="flex flex-wrap items-center gap-2">
          <span className="min-w-0 font-bold [overflow-wrap:anywhere]">{u.email}</span>
          {u.role === "admin" && <span className="bg-foreground px-1.5 py-0.5 font-mono text-[0.6rem] font-bold uppercase tracking-widest text-background">admin</span>}
          <span className="lg:hidden"><StatusTag status={u.status} /></span>
        </div>
        {u.name && <div className="text-sm text-muted-foreground">{u.name}</div>}
        <div className="mt-1 font-mono text-[0.7rem] text-muted-foreground">inscrit le {fmtDate(u.createdAt)}</div>
      </div>
      <div className={cn(cell, "hidden lg:col-span-1 lg:block")}><StatusTag status={u.status} /></div>
      <div className={cn(cell, "border-t-2 border-dashed lg:col-span-5 lg:border-t-0 lg:border-solid")}>
        <Kicker className="mb-2 block text-muted-foreground lg:hidden">Limites</Kicker>
        <LimitsEditor value={u.limits} onSave={(l) => setLimits(u.id, l)} />
      </div>
      <div className={cn(cell, "relative flex items-center justify-between gap-3 border-t-2 border-dashed lg:col-span-1 lg:border-t-0 lg:border-solid lg:justify-start")}>
        <span className="font-mono text-[0.68rem] font-bold uppercase tracking-wider lg:sr-only" id={`fn-${u.id}`}>Fonctions hébergées</span>
        <Toggle checked={u.functionsEnabled} labelledBy={`fn-${u.id}`} onChange={(v) => void setFunctionsEnabled(u.id, v)} />
      </div>
      <div className={cn(cell, "flex flex-wrap content-start gap-3 border-t-2 border-dashed lg:col-span-2 lg:border-t-0 lg:border-solid")}>
        {actions.length === 0 ? <span className="font-mono text-xs text-muted-foreground">—</span> : actions.map((a) => (
          <Btn key={a.to} tone={a.to === "active" ? "signal" : "plain"}
            className={cn("h-8", (a.to === "suspended" || a.to === "refused") && "hover:bg-destructive hover:text-white")}
            onClick={() => void setStatus(u.id, a.to)}>{a.label}</Btn>
        ))}
      </div>
    </div>
  );
}

/** Interrupteur carré OUI / NON. */
function Toggle({ checked, onChange, labelledBy }: { checked: boolean; onChange: (v: boolean) => void; labelledBy: string }) {
  return (
    <button type="button" role="switch" aria-checked={checked} aria-labelledby={labelledBy} onClick={() => onChange(!checked)}
      title="Fonctions hébergées"
      className="v5-press grid h-8 w-[4.5rem] shrink-0 grid-cols-2 bg-background p-0 font-mono text-[0.62rem] font-bold">
      <span className={cn("flex items-center justify-center", !checked && "bg-foreground text-background")}>NON</span>
      <span className={cn("flex items-center justify-center", checked && "bg-accent text-accent-foreground")}>OUI</span>
    </button>
  );
}

const FIELDS: { k: keyof Limits; label: string; title: string }[] = [
  { k: "rpm", label: "rpm", title: "Requêtes par minute" },
  { k: "daily", label: "jour", title: "Requêtes par jour" },
  { k: "ws", label: "ws", title: "Connexions WebSocket" },
  { k: "subs", label: "abo.", title: "Abonnements par connexion" },
];

function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => Promise<unknown> }) {
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  return (
    <div className="flex flex-wrap items-end gap-2">
      <div className="grid flex-1 basis-full grid-cols-4 border-2 border-foreground sm:basis-auto">
        {FIELDS.map((f, i) => (
          <label key={f.k} title={f.title} className={cn("flex min-w-0 flex-col", i > 0 && "border-l-2 border-foreground", l[f.k] !== value[f.k] && "bg-accent/40")}>
            <span className="border-b-2 border-foreground bg-muted px-1.5 py-0.5 font-mono text-[0.6rem] font-bold uppercase tracking-widest">{f.label}</span>
            <input type="number" min={0} value={l[f.k]} aria-label={f.title}
              onChange={(e) => { setSaved(false); setL({ ...l, [f.k]: Number(e.target.value) }); }}
              className="h-8 w-full min-w-0 bg-transparent px-1.5 text-right font-mono text-sm tabular-nums outline-none focus:bg-accent focus:text-accent-foreground [appearance:textfield] [&::-webkit-inner-spin-button]:appearance-none" />
          </label>
        ))}
      </div>
      <Btn tone="solid" disabled={!dirty} className="h-10 flex-1 sm:h-[3.35rem] sm:flex-none" onClick={() => void onSave(l).then(() => setSaved(true))}>Enregistrer</Btn>
      {saved && !dirty && <span className="flex h-10 items-center sm:h-[3.35rem] bg-foreground px-2 text-background" aria-label="Enregistré"><CheckIcon className="size-5" /></span>}
    </div>
  );
}
