"use client";
import { useState } from "react";
import { toast } from "sonner";
import { CheckIcon, UsersIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Switch } from "@/components/ui/switch";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Page, Panel, StateTag, TableBox } from "./ui";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];
const LIMIT_FIELDS: { k: keyof Limits; label: string }[] = [
  { k: "rpm", label: "rpm" }, { k: "daily", label: "jour" }, { k: "ws", label: "ws" }, { k: "subs", label: "abonnements" },
];
const fail = (e: unknown) => toast.error(e instanceof Error ? e.message : String(e));

export function AdminAccounts({ session, users: all, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<AccountStatus | "all">("pending");
  // Filtrage côté client : tous les comptes sont chargés pour afficher les compteurs par état.
  const count = (s: AccountStatus) => all?.filter((u) => u.status === s).length ?? 0;
  const users = all?.filter((u) => filter === "all" || u.status === filter).sort((a, b) => b.createdAt - a.createdAt);
  return (
    <Page session={session} section="admin" title="comptes"
      meta={all && <span className="font-mono">{all.length} au total · {count("pending")} en attente de validation</span>}>
      <Panel title={<><UsersIcon className="size-3" /> Grille des comptes</>}
        info="Tri par date d'inscription, du plus récent au plus ancien. Limites : requêtes par minute / par jour / connexions WebSocket / abonnements par connexion."
        right={users && <span className="font-mono">{users.length} ligne(s)</span>}>
        <div className="overflow-x-auto border-b px-2 py-1.5">
          <ToggleGroup type="single" value={filter} onValueChange={(v) => v && setFilter(v as AccountStatus | "all")}
            variant="outline" size="sm" spacing={0} aria-label="Filtrer par état" className="rounded-[3px]">
            {[...FILTERS, "all" as const].map((s) => (
              <ToggleGroupItem key={s} value={s}
                className="h-7 gap-1.5 rounded-none px-2.5 font-mono text-[11.5px] first:rounded-l-[3px] last:rounded-r-[3px] data-[state=on]:bg-primary data-[state=on]:text-primary-foreground">
                {s === "all" ? "tous" : ACCOUNT_STATUS[s].label}
                <span className="rounded-[2px] bg-foreground/10 px-1 text-[10.5px] tabular-nums">{s === "all" ? all?.length ?? 0 : count(s)}</span>
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        </div>
        {!users ? (
          <div className="space-y-1 p-2" aria-busy="true">{Array.from({ length: 5 }, (_, i) => <Skeleton key={i} className="h-8 rounded-[3px]" />)}</div>
        ) : users.length === 0 ? (
          <p className="px-3 py-6 text-center font-mono text-[12px] text-muted-foreground">— Aucun compte dans cette catégorie. —</p>
        ) : (
          <>
          <ul className="divide-y md:hidden">
            {users.map((u) => <Card key={u.id} u={u} setStatus={setStatus} setLimits={setLimits} setFunctionsEnabled={setFunctionsEnabled} />)}
          </ul>
          <TableBox className="hidden max-h-[calc(100svh-180px)] md:block">
            <table className="v2-table min-w-[1080px]">
              <thead>
                <tr>
                  <th>Compte</th><th>Inscrit le</th><th>État</th>
                  {LIMIT_FIELDS.map((f) => <th key={f.k} className="n">{f.label}</th>)}
                  <th><span className="sr-only">Enregistrer les limites</span></th>
                  <th>Fonctions hébergées</th><th>Actions</th>
                </tr>
              </thead>
              <tbody>
                {users.map((u) => <Row key={u.id} u={u} setStatus={setStatus} setLimits={setLimits} setFunctionsEnabled={setFunctionsEnabled} />)}
              </tbody>
            </table>
          </TableBox>
          </>
        )}
      </Panel>
    </Page>
  );
}

type RowProps = { u: AdminUser } & Pick<AdminAccountsProps, "setStatus" | "setLimits" | "setFunctionsEnabled">;

/** État de l'éditeur de limites d'une ligne (brouillon, modifié, enregistré). */
function useRow({ u, setStatus, setLimits, setFunctionsEnabled }: RowProps) {
  const [l, setL] = useState(u.limits);
  const [saved, setSaved] = useState(false);
  const dirty = LIMIT_FIELDS.some(({ k }) => l[k] !== u.limits[k]);
  const s = ACCOUNT_STATUS[u.status];
  const limitInput = (k: keyof Limits, label: string, className?: string) => (
    <Input type="number" min={0} value={l[k]} aria-label={`${label} pour ${u.email}`}
      onChange={(e) => { setSaved(false); setL({ ...l, [k]: Number(e.target.value) }); }}
      className={cn("h-6 rounded-[3px] px-1.5 text-right font-mono text-[12px] md:text-[12px]", l[k] !== u.limits[k] && "border-warning bg-warning/10", className)} />
  );
  const save = (
    <span className="inline-flex items-center gap-1.5">
      <Button size="xs" variant={dirty ? "default" : "outline"} disabled={!dirty} className="h-6 rounded-[3px] text-[11.5px]"
        onClick={() => void setLimits(u.id, l).then(() => setSaved(true), fail)}>Enregistrer</Button>
      {saved && !dirty && <CheckIcon className="size-3.5 text-success" aria-label="Enregistré" />}
    </span>
  );
  const functions = (
    <label className="inline-flex items-center gap-2 whitespace-nowrap text-[12px]">
      <Switch size="sm" checked={u.functionsEnabled} onCheckedChange={(v) => void Promise.resolve(setFunctionsEnabled(u.id, v)).catch(fail)}
        aria-label={`Fonctions hébergées pour ${u.email}`} />
      <span className={cn("font-mono text-[11px]", u.functionsEnabled ? "text-success" : "text-muted-foreground")}>{u.functionsEnabled ? "on" : "off"}</span>
    </label>
  );
  const actions = (
    <span className="flex gap-1">
      {s.actions.filter((a) => !(a.notForAdmin && u.role === "admin")).map((a) => (
        <Button key={a.to} size="xs" variant={a.to === "active" ? "secondary" : "ghost"}
          className={cn("h-6 rounded-[3px] text-[11.5px]", a.to === "active" ? "text-success" : "text-destructive hover:text-destructive")}
          onClick={() => void Promise.resolve(setStatus(u.id, a.to)).catch(fail)}>{a.label}</Button>
      ))}
    </span>
  );
  const who = (
    <>
      <div className="flex min-w-0 items-center gap-1.5">
        <span className="truncate font-mono text-[12px]" title={u.email}>{u.email}</span>
        {u.role === "admin" && <span className="shrink-0 rounded-[2px] bg-primary/15 px-1 font-mono text-[10px] uppercase tracking-wider text-primary">admin</span>}
      </div>
      {u.name && <div className="truncate text-[11.5px] text-muted-foreground">{u.name}</div>}
    </>
  );
  return { s, limitInput, save, functions, actions, who };
}

function Row(props: RowProps) {
  const { u } = props;
  const { s, limitInput, save, functions, actions, who } = useRow(props);
  return (
    <tr>
      <td className="max-w-[300px]">{who}</td>
      <td className="whitespace-nowrap font-mono text-[11.5px] text-muted-foreground">{fmtDate(u.createdAt)}</td>
      <td><StateTag tone={s.tone}>{s.label}</StateTag></td>
      {LIMIT_FIELDS.map(({ k, label }) => <td key={k} className="n">{limitInput(k, label, "ml-auto w-[88px]")}</td>)}
      <td className="whitespace-nowrap">{save}</td>
      <td>{functions}</td>
      <td>{actions}</td>
    </tr>
  );
}

/** Même ligne en carte compacte (mobile). */
function Card(props: RowProps) {
  const { u } = props;
  const { s, limitInput, save, functions, actions, who } = useRow(props);
  return (
    <li className="space-y-2 px-2.5 py-2 even:bg-[var(--v2-zebra)]">
      <div className="flex items-start gap-2">
        <div className="min-w-0 flex-1">{who}</div>
        <StateTag tone={s.tone}>{s.label}</StateTag>
      </div>
      <div className="font-mono text-[11px] text-muted-foreground">inscrit le {fmtDate(u.createdAt)}</div>
      <div className="grid grid-cols-4 gap-1.5">
        {LIMIT_FIELDS.map(({ k, label }) => (
          <label key={k} className="min-w-0 space-y-0.5"><span className="v2-label block truncate">{label}</span>{limitInput(k, label, "w-full")}</label>
        ))}
      </div>
      <div className="flex flex-wrap items-center justify-between gap-2">{save}{functions}</div>
      {actions}
    </li>
  );
}
