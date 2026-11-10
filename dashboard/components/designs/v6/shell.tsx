"use client";
// Coque v6 : rail d'icônes à gauche, en-tête avec « Rechercher ou aller à… »,
// palette de commandes (⌘K / Ctrl+K). Sur mobile : barre en haut + bouton palette.
import { useEffect, useState, useSyncExternalStore, type ReactNode } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import { useTheme } from "next-themes";
import { ActivityIcon, KeyRoundIcon, LogOutIcon, MonitorIcon, MoonIcon, SearchIcon, SunIcon, UsersIcon, type LucideIcon } from "lucide-react";
import { cn } from "@/lib/utils";
import { hrefFor, type Section, type Session } from "@/lib/views";
import { DesignScope } from "@/components/designs/scope";
import { ThemeToggle } from "@/components/theme-toggle";
import { Button } from "@/components/ui/button";
import { Command, CommandDialog, CommandEmpty, CommandGroup, CommandInput, CommandItem, CommandList, CommandSeparator, CommandShortcut } from "@/components/ui/command";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Kbd, KbdGroup } from "@/components/ui/kbd";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { heading, mono, sans } from "./fonts";
import "./theme.css";

export function Scope({ children }: { children: ReactNode }) {
  return <DesignScope id="v6" sans={sans} mono={mono} heading={heading}>{children}</DesignScope>;
}

export function Logo({ className }: { className?: string }) {
  return (
    <span aria-hidden className={cn("relative inline-flex size-8 items-center justify-center rounded-lg bg-gradient-to-br from-primary to-chart-2 font-heading text-sm font-extrabold text-primary-foreground shadow-[0_0_18px_-2px_var(--primary)]", className)}>
      Z
    </span>
  );
}

const subscribeMac = () => () => {};
/** ⌘ sur Mac, Ctrl ailleurs (connu seulement côté navigateur). */
export const useModKey = () => useSyncExternalStore(subscribeMac, () => (/Mac|iPhone|iPad/.test(navigator.platform) ? "⌘" : "Ctrl"), () => "⌘");

/** Raccourci clavier simple, ignoré pendant la saisie. */
export function useHotkey(key: string, fn: () => void, enabled = true) {
  useEffect(() => {
    if (!enabled) return;
    const on = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement | null;
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      if (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName))) return;
      if (document.querySelector("[role=dialog]")) return;
      if (e.key.toLowerCase() === key) { e.preventDefault(); fn(); }
    };
    window.addEventListener("keydown", on);
    return () => window.removeEventListener("keydown", on);
  }, [key, fn, enabled]);
}

export type Cmd = { id: string; group: string; label: string; icon?: LucideIcon; shortcut?: string; keywords?: string[]; hint?: string; run: () => void };

const SECTIONS: { id: Section; label: string; short: string; icon: LucideIcon; admin: boolean }[] = [
  { id: "dashboard", label: "Clés et consommation", short: "Clés", icon: KeyRoundIcon, admin: false },
  { id: "admin", label: "Comptes", short: "Comptes", icon: UsersIcon, admin: true },
  { id: "functions", label: "Fonctions hébergées", short: "Fonctions", icon: ActivityIcon, admin: true },
];

function Palette({ open, setOpen, commands }: { open: boolean; setOpen: (o: boolean) => void; commands: Cmd[] }) {
  const groups = [...new Set(commands.map((c) => c.group))];
  return (
    <CommandDialog open={open} onOpenChange={setOpen} title="Palette de commandes" description="Rechercher une rubrique, un compte ou une action"
      className="v6-glass-strong top-[18%] max-w-[calc(100%-2rem)] sm:max-w-xl">
      <Command className="bg-transparent">
      <CommandInput placeholder="Rechercher ou aller à…" />
      <CommandList className="max-h-[min(60vh,420px)]">
        <CommandEmpty>Aucun résultat.</CommandEmpty>
        {groups.map((g, i) => (
          <div key={g}>
            {i > 0 && <CommandSeparator />}
            <CommandGroup heading={g}>
              {commands.filter((c) => c.group === g).map((c) => (
                <CommandItem key={c.id} value={`${c.group} ${c.label} ${c.id}`} keywords={c.keywords} onSelect={() => { setOpen(false); c.run(); }}>
                  {c.icon && <c.icon />}
                  <span className="truncate">{c.label}</span>
                  {c.hint && <span className="truncate text-xs text-muted-foreground">{c.hint}</span>}
                  {c.shortcut && <CommandShortcut><Kbd>{c.shortcut}</Kbd></CommandShortcut>}
                </CommandItem>
              ))}
            </CommandGroup>
          </div>
        ))}
      </CommandList>
      <div className="flex items-center gap-3 border-t px-3 py-2 text-[11px] text-muted-foreground">
        <span className="flex items-center gap-1"><Kbd>↑</Kbd><Kbd>↓</Kbd> naviguer</span>
        <span className="flex items-center gap-1"><Kbd>↵</Kbd> ouvrir</span>
        <span className="flex items-center gap-1"><Kbd>Échap</Kbd> fermer</span>
      </div>
      </Command>
    </CommandDialog>
  );
}

function RailLink({ href, label, icon: Icon, active }: { href: string; label: string; icon: LucideIcon; active: boolean }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Link href={href} aria-label={label} aria-current={active ? "page" : undefined}
          className={cn("relative flex size-10 items-center justify-center rounded-lg text-sidebar-foreground/70 transition-colors hover:bg-sidebar-accent hover:text-sidebar-accent-foreground",
            active && "bg-sidebar-accent text-sidebar-accent-foreground before:absolute before:-left-2 before:h-5 before:w-1 before:rounded-r-full before:bg-primary before:shadow-[0_0_10px_var(--primary)]")}>
          <Icon className="size-[18px]" />
        </Link>
      </TooltipTrigger>
      <TooltipContent side="right">{label}</TooltipContent>
    </Tooltip>
  );
}

function AccountMenu({ session, className }: { session: Session; className?: string }) {
  const initial = session.me.email.slice(0, 1).toUpperCase();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button type="button" aria-label="Compte" className={cn("flex size-8 items-center justify-center rounded-full border border-primary/30 bg-primary/15 text-xs font-bold text-primary outline-none hover:bg-primary/25 focus-visible:ring-2 focus-visible:ring-ring", className)}>
          {initial}
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" side="bottom" className="min-w-56">
        <DropdownMenuLabel className="flex flex-col gap-0.5">
          <span className="truncate text-sm font-semibold">{session.me.email}</span>
          <span className="text-xs font-normal text-muted-foreground">{session.me.role === "admin" ? "administrateur" : "compte développeur"}</span>
        </DropdownMenuLabel>
        <DropdownMenuSeparator />
        <DropdownMenuItem onSelect={() => session.signOut()}><LogOutIcon /> Déconnexion</DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

export function AppShell({ session, section, title, subtitle, commands = [], actions, children }: {
  session: Session; section: Section; title: ReactNode; subtitle?: ReactNode; commands?: Cmd[]; actions?: ReactNode; children: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const router = useRouter();
  const { setTheme } = useTheme();
  const mod = useModKey();
  const isAdmin = session.me.role === "admin";
  const sections = SECTIONS.filter((s) => !s.admin || isAdmin);

  const hrefs = sections.map((s) => hrefFor(session, s.id)).join("|");
  useEffect(() => {
    // ⌘K / Ctrl+K : palette ; « G » puis un chiffre : aller à la rubrique.
    let g = 0;
    const on = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); setOpen((o) => !o); return; }
      const t = e.target as HTMLElement | null;
      if (e.metaKey || e.ctrlKey || e.altKey || (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName)))) return;
      if (document.querySelector("[role=dialog]")) return;
      if (e.key.toLowerCase() === "g") { g = e.timeStamp; return; }
      const n = Number(e.key);
      const list = hrefs.split("|");
      if (g && e.timeStamp - g < 1200 && n >= 1 && n <= list.length) { e.preventDefault(); router.push(list[n - 1]); }
      g = 0;
    };
    window.addEventListener("keydown", on);
    return () => window.removeEventListener("keydown", on);
  }, [hrefs, router]);

  const all: Cmd[] = [
    ...commands,
    ...sections.map((s, i): Cmd => ({ id: `go-${s.id}`, group: "Aller à", label: s.label, icon: s.icon, shortcut: `G ${i + 1}`, run: () => router.push(hrefFor(session, s.id)) })),
    { id: "theme-light", group: "Thème", label: "Thème clair", icon: SunIcon, keywords: ["apparence", "light"], run: () => setTheme("light") },
    { id: "theme-dark", group: "Thème", label: "Thème sombre", icon: MoonIcon, keywords: ["apparence", "dark", "nuit"], run: () => setTheme("dark") },
    { id: "theme-system", group: "Thème", label: "Thème du système", icon: MonitorIcon, keywords: ["apparence", "auto"], run: () => setTheme("system") },
    { id: "signout", group: "Compte", label: "Se déconnecter", icon: LogOutIcon, hint: session.me.email, keywords: ["déconnexion", "quitter"], run: () => session.signOut() },
  ];

  const current = SECTIONS.find((s) => s.id === section)!;

  return (
    <Scope>
      <div className="v6-bg flex min-h-dvh text-foreground">
        {/* Rail d'icônes (bureau) */}
        <div className="hidden w-14 shrink-0 border-r border-sidebar-border bg-sidebar/80 backdrop-blur-xl lg:block">
        <aside className="sticky top-0 flex h-dvh flex-col items-center gap-2 py-3">
          <Tooltip>
            <TooltipTrigger asChild><Link href={hrefFor(session, "dashboard")} aria-label="Zyrk — accueil"><Logo /></Link></TooltipTrigger>
            <TooltipContent side="right">Zyrk</TooltipContent>
          </Tooltip>
          <div className="my-1 h-px w-6 bg-sidebar-border" />
          <nav aria-label="Rubriques" className="flex flex-col items-center gap-1">
            {sections.map((s) => <RailLink key={s.id} href={hrefFor(session, s.id)} label={s.label} icon={s.icon} active={s.id === section} />)}
          </nav>
          <div className="mt-auto flex flex-col items-center gap-1">
            <Tooltip>
              <TooltipTrigger asChild>
                <Button variant="ghost" size="icon" aria-label="Palette de commandes" onClick={() => setOpen(true)} className="text-sidebar-foreground/70"><SearchIcon /></Button>
              </TooltipTrigger>
              <TooltipContent side="right" className="flex items-center gap-2">Palette <KbdGroup><Kbd>{mod}</Kbd><Kbd>K</Kbd></KbdGroup></TooltipContent>
            </Tooltip>
            <ThemeToggle className="text-sidebar-foreground/70" />
            <Tooltip>
              <TooltipTrigger asChild>
                <Button variant="ghost" size="icon" aria-label="Déconnexion" onClick={() => session.signOut()} className="text-sidebar-foreground/70"><LogOutIcon /></Button>
              </TooltipTrigger>
              <TooltipContent side="right">Déconnexion</TooltipContent>
            </Tooltip>
          </div>
        </aside>
        </div>

        <div className="flex min-w-0 flex-1 flex-col">
          {/* En-tête */}
          <header className="v6-glass-strong sticky top-0 z-30 rounded-none border-x-0 border-t-0">
            <div className="flex h-14 items-center gap-3 px-3 lg:px-6">
              <Link href={hrefFor(session, "dashboard")} aria-label="Zyrk — accueil" className="lg:hidden"><Logo className="size-7" /></Link>
              <div className="min-w-0 flex-1 lg:flex-none">
                <div className="hidden items-center gap-2 text-[11px] font-semibold tracking-wide text-muted-foreground uppercase lg:flex">
                  <current.icon className="size-3.5" />{current.label}
                </div>
                <h1 className="truncate font-heading text-[15px] leading-tight font-bold">{title}</h1>
              </div>
              <button type="button" onClick={() => setOpen(true)}
                className="mx-auto hidden h-9 w-full max-w-md items-center gap-2 rounded-lg border border-input bg-background/60 px-3 text-sm text-muted-foreground shadow-xs transition-colors hover:border-primary/40 hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none lg:flex">
                <SearchIcon className="size-4" />
                <span className="flex-1 text-left">Rechercher ou aller à…</span>
                <KbdGroup><Kbd>{mod}</Kbd><Kbd>K</Kbd></KbdGroup>
              </button>
              <div className="flex items-center gap-2">
                {actions}
                <span className="hidden max-w-56 truncate text-sm text-muted-foreground xl:inline">{session.me.email}</span>
                <Button variant="outline" size="icon" aria-label="Palette de commandes" onClick={() => setOpen(true)} className="lg:hidden"><SearchIcon /></Button>
                <ThemeToggle className="lg:hidden" />
                <AccountMenu session={session} />
              </div>
            </div>
            {sections.length > 1 && (
              <nav aria-label="Rubriques" className="flex gap-1 border-t border-[var(--v6-glass-border)] px-2 py-1.5 lg:hidden">
                {sections.map((s) => (
                  <Link key={s.id} href={hrefFor(session, s.id)} aria-current={s.id === section ? "page" : undefined}
                    className={cn("flex flex-1 items-center justify-center gap-1.5 rounded-md px-2 py-1.5 text-xs font-semibold text-muted-foreground",
                      s.id === section && "bg-primary/12 text-primary")}>
                    <s.icon className="size-3.5" />{s.short}
                  </Link>
                ))}
              </nav>
            )}
          </header>
          {subtitle && <div className="px-3 pt-3 lg:px-6">{subtitle}</div>}
          <main className="flex min-w-0 flex-1 flex-col gap-4 p-3 pb-20 lg:p-6">{children}</main>
        </div>
        <Palette open={open} setOpen={setOpen} commands={all} />
      </div>
    </Scope>
  );
}
