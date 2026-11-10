"use client";
// Cadre des pages connectées : barre latérale (repliable en icônes, Sheet sur
// mobile), en-tête avec fil d'Ariane, titre de page.
import type { ReactNode } from "react";
import Link from "next/link";
import { useTheme } from "next-themes";
import { ActivityIcon, ChevronsUpDownIcon, KeyRoundIcon, LogOutIcon, MonitorIcon, MoonIcon, SunIcon, UsersIcon } from "lucide-react";
import { Avatar, AvatarFallback } from "@/components/ui/avatar";
import { Breadcrumb, BreadcrumbItem, BreadcrumbList, BreadcrumbPage, BreadcrumbSeparator } from "@/components/ui/breadcrumb";
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuRadioGroup, DropdownMenuRadioItem,
  DropdownMenuSeparator, DropdownMenuSub, DropdownMenuSubContent, DropdownMenuSubTrigger, DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import {
  Sidebar, SidebarContent, SidebarFooter, SidebarGroup, SidebarGroupContent, SidebarGroupLabel, SidebarHeader, SidebarInset,
  SidebarMenu, SidebarMenuButton, SidebarMenuItem, SidebarProvider, SidebarRail, SidebarTrigger, useSidebar,
} from "@/components/ui/sidebar";
import { ThemeToggle } from "@/components/theme-toggle";
import { DesignScope } from "@/components/designs/scope";
import { hrefFor, type Section, type Session } from "@/lib/views";
import { Logo, initials } from "./common";
import { mono, sans } from "./fonts";

/** Enveloppe de chaque écran de la v1 (thème + polices). */
export function Scope({ children }: { children: ReactNode }) {
  return <DesignScope id="v1" sans={sans} mono={mono} heading={sans}>{children}</DesignScope>;
}

const NAV: { section: Section; label: string; icon: typeof KeyRoundIcon; admin: boolean }[] = [
  { section: "dashboard", label: "Clés et consommation", icon: KeyRoundIcon, admin: false },
  { section: "admin", label: "Comptes", icon: UsersIcon, admin: true },
  { section: "functions", label: "Fonctions (funrun)", icon: ActivityIcon, admin: true },
];
const GROUP: Record<Section, string> = { dashboard: "Espace développeur", admin: "Administration", functions: "Administration" };

export function AppShell({ session, section, title, description, actions, children }: {
  session: Session; section: Section; title: string; description?: ReactNode; actions?: ReactNode; children: ReactNode;
}) {
  return (
    <Scope>
      <SidebarProvider>
        <AppSidebar session={session} section={section} />
        <SidebarInset className="min-w-0">
          <header className="sticky top-0 z-20 flex h-14 shrink-0 items-center gap-2 border-b bg-background/85 px-4 backdrop-blur md:rounded-t-xl">
            <SidebarTrigger className="-ml-1" aria-label="Afficher ou masquer la navigation" />
            <span aria-hidden className="mr-1 h-4 w-px shrink-0 bg-border" />
            <Breadcrumb className="min-w-0">
              <BreadcrumbList className="flex-nowrap">
                <BreadcrumbItem className="hidden sm:inline-flex">{GROUP[section]}</BreadcrumbItem>
                <BreadcrumbSeparator className="hidden sm:inline-flex" />
                <BreadcrumbItem className="min-w-0"><BreadcrumbPage className="truncate">{title}</BreadcrumbPage></BreadcrumbItem>
              </BreadcrumbList>
            </Breadcrumb>
            <div className="ml-auto flex items-center gap-1">
              <span className="hidden max-w-56 truncate text-xs text-muted-foreground lg:inline">{session.me.email}</span>
              <ThemeToggle />
            </div>
          </header>
          <div className="mx-auto flex w-full max-w-6xl min-w-0 flex-col gap-6 px-4 py-6 md:px-8 md:py-8">
            <div className="flex flex-wrap items-end justify-between gap-4">
              <div className="min-w-0 space-y-1">
                <h1 className="font-heading text-2xl font-semibold tracking-tight">{title}</h1>
                {description && <p className="max-w-2xl text-sm text-muted-foreground">{description}</p>}
              </div>
              {actions && <div className="flex flex-wrap items-center gap-2">{actions}</div>}
            </div>
            {children}
          </div>
        </SidebarInset>
      </SidebarProvider>
    </Scope>
  );
}

function AppSidebar({ session, section }: { session: Session; section: Section }) {
  const isAdmin = session.me.role === "admin";
  const items = NAV.filter((n) => !n.admin || isAdmin);
  return (
    <Sidebar collapsible="icon" variant="inset">
      <SidebarHeader>
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarMenuButton size="lg" asChild tooltip="Zyrk">
              <Link href={hrefFor(session, "dashboard")}>
                <Logo />
                <span className="grid min-w-0 leading-tight">
                  <span className="font-heading text-sm font-semibold tracking-tight">Zyrk</span>
                  <span className="truncate text-xs text-muted-foreground">Espace développeur</span>
                </span>
              </Link>
            </SidebarMenuButton>
          </SidebarMenuItem>
        </SidebarMenu>
      </SidebarHeader>
      <SidebarContent>
        <NavGroup label="Espace" items={items.filter((n) => !n.admin)} session={session} section={section} />
        {isAdmin && <NavGroup label="Administration" items={items.filter((n) => n.admin)} session={session} section={section} />}
      </SidebarContent>
      <SidebarFooter>
        <AccountMenu session={session} />
      </SidebarFooter>
      <SidebarRail />
    </Sidebar>
  );
}

function NavGroup({ label, items, session, section }: { label: string; items: typeof NAV; session: Session; section: Section }) {
  const { setOpenMobile } = useSidebar();
  return (
    <SidebarGroup>
      <SidebarGroupLabel>{label}</SidebarGroupLabel>
      <SidebarGroupContent>
        <SidebarMenu>
          {items.map((n) => (
            <SidebarMenuItem key={n.section}>
              <SidebarMenuButton asChild isActive={n.section === section} tooltip={n.label}>
                <Link href={hrefFor(session, n.section)} onClick={() => setOpenMobile(false)} aria-current={n.section === section ? "page" : undefined}>
                  <n.icon />
                  <span>{n.label}</span>
                </Link>
              </SidebarMenuButton>
            </SidebarMenuItem>
          ))}
        </SidebarMenu>
      </SidebarGroupContent>
    </SidebarGroup>
  );
}

function AccountMenu({ session }: { session: Session }) {
  const { theme, setTheme } = useTheme();
  const { isMobile } = useSidebar();
  const { email, role } = session.me;
  return (
    <SidebarMenu>
      <SidebarMenuItem>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <SidebarMenuButton size="lg" tooltip={email} className="data-[state=open]:bg-sidebar-accent" aria-label="Menu du compte">
              <Avatar className="size-8 rounded-lg">
                <AvatarFallback className="rounded-lg bg-primary/12 text-xs font-semibold text-primary">{initials(email)}</AvatarFallback>
              </Avatar>
              <span className="grid min-w-0 flex-1 text-left leading-tight">
                <span className="truncate text-sm font-medium">{email}</span>
                <span className="truncate text-xs text-muted-foreground">{role === "admin" ? "Administrateur" : "Développeur"}</span>
              </span>
              <ChevronsUpDownIcon className="ml-auto size-4 text-muted-foreground" />
            </SidebarMenuButton>
          </DropdownMenuTrigger>
          <DropdownMenuContent side={isMobile ? "top" : "right"} align="end" sideOffset={8} className="w-60">
            <DropdownMenuLabel className="font-normal">
              <span className="block text-xs text-muted-foreground">Connecté en tant que</span>
              <span className="block truncate text-sm font-medium text-foreground">{email}</span>
            </DropdownMenuLabel>
            <DropdownMenuSeparator />
            <DropdownMenuSub>
              <DropdownMenuSubTrigger><SunIcon /> Thème</DropdownMenuSubTrigger>
              <DropdownMenuSubContent>
                <DropdownMenuRadioGroup value={theme} onValueChange={setTheme}>
                  <DropdownMenuRadioItem value="light"><SunIcon /> Clair</DropdownMenuRadioItem>
                  <DropdownMenuRadioItem value="dark"><MoonIcon /> Sombre</DropdownMenuRadioItem>
                  <DropdownMenuRadioItem value="system"><MonitorIcon /> Système</DropdownMenuRadioItem>
                </DropdownMenuRadioGroup>
              </DropdownMenuSubContent>
            </DropdownMenuSub>
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onSelect={() => session.signOut()}><LogOutIcon /> Déconnexion</DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </SidebarMenuItem>
    </SidebarMenu>
  );
}

