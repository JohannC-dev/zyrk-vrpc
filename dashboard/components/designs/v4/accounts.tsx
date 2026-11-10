"use client";
// Admin v4 : comptes en cartes, filtre en pilules, éditeur de limites dans une fenêtre.
import { useState } from "react";
import { toast } from "sonner";
import { Check, Cpu, SlidersHorizontal, Users } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Switch } from "@/components/ui/switch";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import { fmt, fmtDate } from "@/lib/format";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Chip, Initial, Pill, Sheet, Tile, TONE_HUE } from "./kit";
import { PageHead, Shell } from "./shell";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];
const LIMIT_FIELDS: { k: keyof Limits; label: string; unit: string }[] = [
  { k: "rpm", label: "Débit", unit: "req/min" },
  { k: "daily", label: "Par jour", unit: "requêtes" },
  { k: "ws", label: "WebSocket", unit: "connexions" },
  { k: "subs", label: "Abonnements", unit: "par connexion" },
];

export function AdminAccounts({ session, users: all, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<AccountStatus | "all">("pending");
  const count = (s: AccountStatus) => all?.filter((u) => u.status === s).length ?? 0;
  const users = all?.filter((u) => filter === "all" || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  return (
    <Shell session={session} current="admin">
      <PageHead kicker="Administration" title="Comptes" sub="Validez les inscriptions, ajustez les limites et ouvrez les fonctions hébergées." />
      <div className="v4-scroll -mx-4 mb-5 overflow-x-auto px-4">
        <ToggleGroup type="single" value={filter} onValueChange={(v) => v && setFilter(v as AccountStatus | "all")} spacing={2} aria-label="Filtrer par état" className="w-max">
          {[...FILTERS.map((s) => ({ v: s, l: ACCOUNT_STATUS[s].label, n: count(s), hue: TONE_HUE[ACCOUNT_STATUS[s].tone] })), { v: "all" as const, l: "tous", n: all?.length ?? 0, hue: "violet" as const }].map(({ v, l, n, hue }) => (
            <ToggleGroupItem key={v} value={v}
              className={cn(`v4-${hue}`, "h-10 rounded-full border bg-card px-4 font-semibold data-[state=on]:border-transparent data-[state=on]:bg-foreground data-[state=on]:text-background")}>
              <span className="v4-dot size-2 rounded-full" aria-hidden />
              {l}
              <span className="rounded-full bg-current/10 px-2 py-0.5 text-xs tabular-nums">{n}</span>
            </ToggleGroupItem>
          ))}
        </ToggleGroup>
      </div>
      {!users ? (
        <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3" aria-busy="true" aria-label="Chargement">
          {[0, 1, 2].map((i) => <Skeleton key={i} className="h-64 rounded-[1.5rem]" />)}
        </div>
      ) : users.length === 0 ? (
        <Tile hue="violet" fill>
          <Empty>
            <EmptyHeader>
              <EmptyMedia><Chip icon={Users} hue="violet" className="size-14" /></EmptyMedia>
              <EmptyTitle className="font-heading text-lg font-bold">Aucun compte dans cette catégorie.</EmptyTitle>
              <EmptyDescription className="v4-soft">Changez de filtre pour voir les autres comptes.</EmptyDescription>
            </EmptyHeader>
          </Empty>
        </Tile>
      ) : (
        <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
          {users.map((u) => (
            <AccountCard key={u.id} u={u}
              setStatus={(s) => setStatus(u.id, s)} setLimits={(l) => setLimits(u.id, l)} setFunctions={(e) => setFunctionsEnabled(u.id, e)} />
          ))}
        </div>
      )}
    </Shell>
  );
}

function AccountCard({ u, setStatus, setLimits, setFunctions }: { u: AdminUser; setStatus: (s: AccountStatus) => Promise<unknown>; setLimits: (l: Limits) => Promise<unknown>; setFunctions: (e: boolean) => Promise<unknown> }) {
  const st = ACCOUNT_STATUS[u.status];
  const [editing, setEditing] = useState(false);
  const actions = st.actions.filter((a) => !(a.notForAdmin && u.role === "admin"));
  const fail = (e: Error) => toast.error(e.message);
  return (
    <Tile className="flex flex-col gap-4">
      <div className="flex items-start gap-3">
        <Initial text={u.email} />
        <div className="min-w-0 flex-1">
          <p className="font-heading text-base leading-tight font-bold [overflow-wrap:anywhere]">{u.name ?? u.email}</p>
          {u.name && <p className="text-sm [overflow-wrap:anywhere] text-muted-foreground">{u.email}</p>}
          <p className="mt-1 text-xs text-muted-foreground">inscrit le {fmtDate(u.createdAt)}</p>
        </div>
        <div className="flex shrink-0 flex-col items-end gap-1">
          <Pill hue={TONE_HUE[st.tone]}>{st.label}</Pill>
          {u.role === "admin" && <Pill hue="violet">admin</Pill>}
        </div>
      </div>

      <button onClick={() => setEditing(true)} className="v4-sky v4-fill group grid grid-cols-2 gap-x-3 gap-y-2 rounded-2xl p-3 text-left transition-transform active:scale-[0.99]" aria-label={`Modifier les limites de ${u.email}`}>
        {LIMIT_FIELDS.map(({ k, label }) => (
          <span key={k} className="min-w-0">
            <span className="v4-soft block truncate text-[0.68rem] font-medium">{label}</span>
            <span className="block font-heading text-base font-extrabold tabular-nums">{fmt(u.limits[k])}</span>
          </span>
        ))}
        <span className="col-span-2 mt-1 inline-flex items-center gap-1.5 text-xs font-semibold"><SlidersHorizontal className="size-3.5" /> Modifier les limites</span>
      </button>

      <label className="flex items-center gap-3 rounded-2xl bg-muted px-3 py-2.5">
        <Chip icon={Cpu} hue={u.functionsEnabled ? "lime" : "stone"} soft className="size-8" />
        <span className="flex-1 text-sm font-medium">Fonctions hébergées</span>
        <Switch checked={u.functionsEnabled} onCheckedChange={(v) => void setFunctions(v).catch(fail)} aria-label="Fonctions hébergées" />
      </label>

      {actions.length > 0 && (
        <div className="mt-auto flex flex-wrap gap-2">
          {actions.map((a) => (
            <Button key={a.to} onClick={() => void setStatus(a.to).catch(fail)}
              variant={a.to === "active" ? "default" : "outline"}
              className={cn("h-10 flex-1 rounded-full font-semibold", (a.to === "refused" || a.to === "suspended") && "text-destructive hover:text-destructive")}>
              {a.label}
            </Button>
          ))}
        </div>
      )}

      <Sheet open={editing} onOpenChange={setEditing} title="Limites" description={u.email}>
        {editing && <LimitsEditor value={u.limits} onSave={setLimits} />}
      </Sheet>
    </Tile>
  );
}

function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => Promise<unknown> }) {
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const [busy, setBusy] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  return (
    <form className="pb-4" onSubmit={(e) => {
      e.preventDefault();
      setBusy(true);
      onSave(l).then(() => setSaved(true)).catch((err: Error) => toast.error(err.message)).finally(() => setBusy(false));
    }}>
      <div className="grid grid-cols-2 gap-3">
        {LIMIT_FIELDS.map(({ k, label, unit }) => (
          <Field key={k}>
            <FieldLabel htmlFor={`v4-lim-${k}`}>{label} <span className="font-normal text-muted-foreground">({k})</span></FieldLabel>
            <Input id={`v4-lim-${k}`} type="number" min={0} inputMode="numeric" value={l[k]} className="h-12 rounded-2xl px-4 text-base tabular-nums"
              onChange={(e) => { setSaved(false); setL({ ...l, [k]: Number(e.target.value) }); }} />
            <span className="text-xs text-muted-foreground">{unit}</span>
          </Field>
        ))}
      </div>
      <div className="mt-5 flex items-center gap-3">
        <Button type="submit" size="lg" disabled={!dirty || busy} className="h-12 flex-1 rounded-full font-bold">Enregistrer</Button>
        {saved && !dirty && <span className="v4-lime v4-fill inline-flex h-12 items-center gap-1.5 rounded-full px-4 text-sm font-bold" role="status"><Check className="size-4" /> Enregistré</span>}
      </div>
    </form>
  );
}
