"use client";
// Admin comptes : liste filtrable (texte + état avec compteurs) à gauche, fiche du compte à droite.
import { useCallback, useRef, useState } from "react";
import { FilterIcon, RotateCcwIcon, SaveIcon, SearchIcon, ShieldCheckIcon, UserIcon, UsersIcon, ZapIcon } from "lucide-react";
import { toast } from "sonner";
import { fmt, fmtDate } from "@/lib/format";
import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";
import type { Limits } from "@/lib/usage";
import type { AdminAccountsProps, AdminUser } from "@/lib/views";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "@/components/ui/empty";
import { Field, FieldLabel } from "@/components/ui/field";
import { InputGroup, InputGroupAddon, InputGroupInput } from "@/components/ui/input-group";
import { Input } from "@/components/ui/input";
import { Kbd } from "@/components/ui/kbd";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Switch } from "@/components/ui/switch";
import { AppShell, useHotkey, type Cmd } from "./shell";
import { DetailSheet, Dot, Figure, FigureRow, MasterList, Panel, Pill, useIsMobile } from "./ui";

const FILTERS: AccountStatus[] = ["pending", "active", "suspended", "refused"];
type Filter = AccountStatus | "all";
const LIMIT_FIELDS: { k: keyof Limits; label: string; unit: string }[] = [
  { k: "rpm", label: "Débit", unit: "req/min" },
  { k: "daily", label: "Quota journalier", unit: "requêtes/jour" },
  { k: "ws", label: "WebSocket", unit: "connexions" },
  { k: "subs", label: "Abonnements", unit: "par connexion" },
];

export function AdminAccounts({ session, users, setStatus, setLimits, setFunctionsEnabled }: AdminAccountsProps) {
  const [filter, setFilter] = useState<Filter>("pending");
  const [query, setQuery] = useState("");
  const [selected, setSelected] = useState<string | undefined>();
  const [sheet, setSheet] = useState(false);
  const mobile = useIsMobile();
  const search = useRef<HTMLInputElement>(null);
  const focusSearch = useCallback(() => search.current?.focus(), []);
  useHotkey("/", focusSearch);

  const count = (s: Filter) => (s === "all" ? users?.length ?? 0 : users?.filter((u) => u.status === s).length ?? 0);
  const q = query.trim().toLowerCase();
  const list = (users ?? [])
    .filter((u) => filter === "all" || u.status === filter)
    .filter((u) => !q || u.email.toLowerCase().includes(q) || (u.name ?? "").toLowerCase().includes(q))
    .sort((a, b) => b.createdAt - a.createdAt);
  const user = list.find((u) => u.id === selected) ?? list[0];

  const open = (u: AdminUser) => {
    if (!list.some((x) => x.id === u.id)) { setFilter("all"); setQuery(""); }
    setSelected(u.id);
    if (mobile) setSheet(true);
  };
  const commands: Cmd[] = [
    { id: "search", group: "Comptes", label: "Rechercher un compte", icon: SearchIcon, shortcut: "/", run: () => setTimeout(focusSearch, 50) },
    ...[...FILTERS, "all" as const].map((f): Cmd => ({ id: `filter-${f}`, group: "Filtrer les comptes", icon: FilterIcon,
      label: `${f === "all" ? "Tous" : ACCOUNT_STATUS[f].label} (${count(f)})`, keywords: ["filtre", "état"], run: () => setFilter(f) })),
    ...[...(users ?? [])].sort((a, b) => b.createdAt - a.createdAt).map((u): Cmd => ({
      id: `user-${u.id}`, group: "Ouvrir un compte", label: u.email, hint: ACCOUNT_STATUS[u.status].label, icon: UserIcon, keywords: u.name ? [u.name] : undefined, run: () => open(u),
    })),
  ];

  const detail = user && (
    <AccountDetail key={user.id} u={user} setStatus={setStatus} setLimits={setLimits} setFunctionsEnabled={setFunctionsEnabled} />
  );

  return (
    <AppShell session={session} section="admin" title="Comptes" commands={commands}>
      <div className="grid items-start gap-4 lg:grid-cols-[minmax(320px,400px)_1fr]">
        <Panel className="lg:sticky lg:top-20" bodyClassName="flex flex-col gap-3 p-3"
          title="Comptes" icon={<UsersIcon />} description={users ? `${fmt(users.length)} au total · plus récents d'abord` : "Chargement…"}>
          <InputGroup>
            <InputGroupAddon><SearchIcon /></InputGroupAddon>
            <InputGroupInput ref={search} value={query} onChange={(e) => setQuery(e.target.value)} placeholder="E-mail ou nom…" aria-label="Rechercher un compte"
              onKeyDown={(e) => { if (e.key === "Escape") { setQuery(""); e.currentTarget.blur(); } }} />
            <InputGroupAddon align="inline-end" className="hidden lg:flex"><Kbd>/</Kbd></InputGroupAddon>
          </InputGroup>
          <div role="radiogroup" aria-label="Filtrer par état" className="flex flex-wrap gap-1.5">
            {[...FILTERS, "all" as const].map((f) => {
              const on = filter === f;
              return (
                <button key={f} type="button" role="radio" aria-checked={on} onClick={() => setFilter(f)}
                  className={cn("inline-flex h-7 items-center gap-1.5 rounded-full border px-2.5 text-xs font-semibold transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring",
                    on ? "border-primary/50 bg-primary/12 text-primary shadow-[0_0_12px_-4px_var(--primary)]" : "border-border bg-background/40 text-muted-foreground hover:text-foreground")}>
                  {f !== "all" && <Dot tone={ACCOUNT_STATUS[f].tone} className="size-1.5" />}
                  {f === "all" ? "tous" : ACCOUNT_STATUS[f].label}
                  <span className="font-mono tabular-nums opacity-80">{count(f)}</span>
                </button>
              );
            })}
          </div>
          {!users ? (
            <div className="flex flex-col gap-2">{[0, 1, 2, 3, 4].map((i) => <Skeleton key={i} className="h-14 w-full" />)}</div>
          ) : list.length === 0 ? (
            <Empty className="border border-dashed py-8">
              <EmptyHeader>
                <EmptyMedia variant="icon"><UsersIcon /></EmptyMedia>
                <EmptyTitle>Aucun compte dans cette catégorie.</EmptyTitle>
                {q && <EmptyDescription>Aucun résultat pour « {query} ».</EmptyDescription>}
              </EmptyHeader>
            </Empty>
          ) : (
            <MasterList label="Comptes" items={list} getId={(u) => u.id} selected={user?.id} onSelect={setSelected} onOpen={() => { if (mobile) setSheet(true); }}
              render={(u) => {
                const st = ACCOUNT_STATUS[u.status];
                return (
                  <>
                    <Dot tone={st.tone} />
                    <span className="min-w-0 flex-1">
                      <span className="block truncate font-semibold">{u.email}</span>
                      <span className="flex items-center gap-1.5 truncate text-xs text-muted-foreground">
                        {u.name && <span className="truncate">{u.name}</span>}
                        {u.role === "admin" && <span className="rounded bg-primary/15 px-1 text-[10px] font-bold text-primary uppercase">admin</span>}
                        {!u.name && u.role !== "admin" && <span>sans nom</span>}
                      </span>
                    </span>
                    <span className="shrink-0 text-right">
                      <span className={cn("block text-[11px] font-semibold", st.tone === "good" ? "text-success" : st.tone === "warn" ? "text-warning" : st.tone === "bad" ? "text-destructive" : "text-muted-foreground")}>{st.label}</span>
                      <span className="block text-[11px] text-muted-foreground tabular-nums">{fmtDate(u.createdAt)}</span>
                    </span>
                  </>
                );
              }} />
          )}
          <div className="hidden items-center justify-between border-t border-[var(--v6-glass-border)] px-1 pt-2 text-[11px] text-muted-foreground lg:flex">
            <span className="flex items-center gap-1"><Kbd>↑</Kbd><Kbd>↓</Kbd> parcourir</span>
            <span className="flex items-center gap-1"><Kbd>/</Kbd> rechercher</span>
          </div>
        </Panel>

        <div className="hidden min-w-0 lg:block">
          {detail ?? (
            <div className="v6-glass flex min-h-80 items-center justify-center rounded-xl text-sm text-muted-foreground">
              {users ? "Aucun compte sélectionné." : <Spinner />}
            </div>
          )}
        </div>
      </div>
      {user && <DetailSheet open={sheet && mobile} onOpenChange={setSheet} title={user.email} description={ACCOUNT_STATUS[user.status].label}>{detail}</DetailSheet>}
    </AppShell>
  );
}

function AccountDetail({ u, setStatus, setLimits, setFunctionsEnabled }: { u: AdminUser } & Pick<AdminAccountsProps, "setStatus" | "setLimits" | "setFunctionsEnabled">) {
  const st = ACCOUNT_STATUS[u.status];
  const actions = st.actions.filter((a) => !(a.notForAdmin && u.role === "admin"));
  const [busy, setBusy] = useState<AccountStatus | null>(null);
  return (
    <div className="flex flex-col gap-4">
      <Panel bodyClassName="p-0" className="overflow-hidden">
        <div className="flex flex-wrap items-start gap-3 border-b border-[var(--v6-glass-border)] bg-gradient-to-r from-primary/8 to-transparent px-4 py-4">
          <span className="flex size-11 shrink-0 items-center justify-center rounded-xl border border-primary/30 bg-primary/12 font-heading text-lg font-extrabold text-primary">
            {u.email.slice(0, 1).toUpperCase()}
          </span>
          <div className="min-w-0 flex-1">
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="min-w-0 font-heading text-lg font-bold [overflow-wrap:anywhere]">{u.email}</h2>
              <Pill tone={st.tone}>{st.label}</Pill>
              {u.role === "admin" && <Pill tone="info">admin</Pill>}
            </div>
            <p className="mt-0.5 text-sm text-muted-foreground">{u.name ?? "Nom non renseigné"}</p>
          </div>
          <div className="flex basis-full flex-wrap gap-2 sm:basis-auto">
            {actions.map((a) => {
              const danger = a.to === "suspended" || a.to === "refused";
              return (
                <Button key={a.to} size="sm" variant={danger ? "outline" : "default"} disabled={busy !== null}
                  className={cn(danger && "border-destructive/40 text-destructive hover:bg-destructive/10 hover:text-destructive")}
                  onClick={() => {
                    setBusy(a.to);
                    void setStatus(u.id, a.to).then(() => toast.success(`${u.email} : ${ACCOUNT_STATUS[a.to].label}`), (e: Error) => toast.error(e.message)).finally(() => setBusy(null));
                  }}>
                  {busy === a.to && <Spinner />}{a.label}
                </Button>
              );
            })}
          </div>
        </div>
        <div className="p-4">
          <FigureRow>
            <Figure label="Inscrit le" value={fmtDate(u.createdAt)} />
            <Figure label="État" value={st.label} tone={st.tone} sub={u.reviewedAt ? `revu le ${fmtDate(u.reviewedAt)}` : "jamais revu"} />
            <Figure label="Débit" value={<>{fmt(u.limits.rpm)} <span className="text-sm font-medium text-muted-foreground">req/min</span></>} />
            <Figure label="Quota" value={<>{fmt(u.limits.daily)} <span className="text-sm font-medium text-muted-foreground">/ jour</span></>} />
          </FigureRow>
          {st.message && <p className="mt-4 rounded-lg border border-dashed px-3 py-2 text-xs text-muted-foreground">Message affiché au compte : {st.message}</p>}
        </div>
      </Panel>
      <LimitsEditor value={u.limits} onSave={(l) => setLimits(u.id, l)} />
      <Panel title="Fonctions hébergées" icon={<ZapIcon />} description="Autorise ce compte à déployer et exécuter des programmes sur funrun.">
        <label className="flex cursor-pointer items-center gap-3 rounded-lg border bg-background/40 px-3 py-3">
          <ShieldCheckIcon className={cn("size-5", u.functionsEnabled ? "text-success" : "text-muted-foreground")} />
          <span className="flex-1">
            <span className="block text-sm font-semibold">Fonctions hébergées</span>
            <span className="block text-xs text-muted-foreground">{u.functionsEnabled ? "Activées pour ce compte" : "Désactivées pour ce compte"}</span>
          </span>
          <Switch checked={u.functionsEnabled} aria-label="Fonctions hébergées"
            onCheckedChange={(v) => void setFunctionsEnabled(u.id, v).catch((e: Error) => toast.error(e.message))} />
        </label>
      </Panel>
    </div>
  );
}

function LimitsEditor({ value, onSave }: { value: Limits; onSave: (l: Limits) => Promise<unknown> }) {
  const [l, setL] = useState(value);
  const [saved, setSaved] = useState(false);
  const [busy, setBusy] = useState(false);
  const dirty = (Object.keys(l) as (keyof Limits)[]).some((k) => l[k] !== value[k]);
  return (
    <Panel title="Limites" description="rpm / jour / ws / abonnements"
      actions={
        <div className="flex items-center gap-2">
          {saved && !dirty && <span className="flex items-center gap-1 text-xs font-semibold text-success" role="status">✓ Enregistré</span>}
          {dirty && <Button size="sm" variant="ghost" onClick={() => setL(value)}><RotateCcwIcon /> Annuler</Button>}
          <Button size="sm" disabled={!dirty || busy} onClick={() => {
            setBusy(true);
            void onSave(l).then(() => setSaved(true), (e: Error) => toast.error(e.message)).finally(() => setBusy(false));
          }}>{busy ? <Spinner /> : <SaveIcon />} Enregistrer</Button>
        </div>
      }>
      <div className="grid grid-cols-2 gap-3 xl:grid-cols-4">
        {LIMIT_FIELDS.map(({ k, label, unit }) => {
          const changed = l[k] !== value[k];
          return (
            <Field key={k}>
              <FieldLabel htmlFor={`v6-limit-${k}`} className="text-xs">{label} <span className="font-normal text-muted-foreground">({k})</span></FieldLabel>
              <Input id={`v6-limit-${k}`} type="number" min={0} value={l[k]} inputMode="numeric"
                className={cn("font-mono tabular-nums", changed && "border-primary/60 ring-2 ring-primary/20")}
                onChange={(e) => { setSaved(false); setL({ ...l, [k]: Number(e.target.value) }); }} />
              <span className="text-[11px] text-muted-foreground">{unit}{changed && <> · avant {fmt(value[k])}</>}</span>
            </Field>
          );
        })}
      </div>
    </Panel>
  );
}
