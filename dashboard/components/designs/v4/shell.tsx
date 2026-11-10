"use client";
// Cadre des pages v4 : barre flottante en pilule (bureau), barre d'onglets fixe
// en bas (téléphone), avatar coloré avec menu ; plus les écrans simples.
import { useState, useSyncExternalStore, type ReactNode } from "react";
import Link from "next/link";
import { useTheme } from "next-themes";
import { ArrowRight, BarChart3, Cpu, KeyRound, LogOut, Monitor, Moon, ShieldCheck, Sparkles, Sun, UserRound, Users, Zap } from "lucide-react";
import { Button } from "@/components/ui/button";
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuSeparator, DropdownMenuTrigger } from "@/components/ui/dropdown-menu";
import { Skeleton } from "@/components/ui/skeleton";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { ThemeToggle } from "@/components/theme-toggle";
import { DesignScope } from "@/components/designs/scope";
import { hrefFor, type Section, type Session, type SignInProps } from "@/lib/views";
import { cn } from "@/lib/utils";
import { heading, mono, sans } from "./fonts";
import { Initial, Sheet, Tile } from "./kit";

export function Scope({ children }: { children: ReactNode }) {
  return (
    <DesignScope id="v4" sans={sans} mono={mono} heading={heading}>
      <div className="v4-root min-h-dvh bg-background font-sans text-foreground antialiased">{children}</div>
    </DesignScope>
  );
}

const subscribe = () => () => {};
const useMounted = () => useSyncExternalStore(subscribe, () => true, () => false);

const NAV: { section: Section; label: string; icon: typeof KeyRound; admin?: boolean }[] = [
  { section: "dashboard", label: "Mes clés", icon: KeyRound },
  { section: "admin", label: "Comptes", icon: Users, admin: true },
  { section: "functions", label: "Fonctions", icon: Cpu, admin: true },
];

function Logo({ href }: { href: string }) {
  return (
    <Link href={href} className="flex items-center gap-2 rounded-full pr-2 font-heading text-base font-extrabold tracking-tight">
      <span className="inline-flex size-9 items-center justify-center rounded-full bg-primary text-primary-foreground"><Zap className="size-5" /></span>
      <span>Espace dev</span>
    </Link>
  );
}

function ThemeChoice() {
  const { theme, setTheme } = useTheme();
  const mounted = useMounted();
  return (
    <ToggleGroup type="single" value={mounted ? theme : undefined} onValueChange={(v) => v && setTheme(v)} spacing={1} className="w-full rounded-full bg-muted p-1" aria-label="Thème">
      {[{ v: "light", l: "Clair", I: Sun }, { v: "dark", l: "Sombre", I: Moon }, { v: "system", l: "Système", I: Monitor }].map(({ v, l, I }) => (
        <ToggleGroupItem key={v} value={v} className="h-10 flex-1 rounded-full data-[state=on]:bg-background data-[state=on]:shadow-sm"><I /> {l}</ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

/** Page connectée : navigation + contenu. */
export function Shell({ session, current, children }: { session: Session; current: Section; children: ReactNode }) {
  const { theme, setTheme } = useTheme();
  const mounted = useMounted();
  const [me, setMe] = useState(false);
  const items = NAV.filter((n) => !n.admin || session.me.role === "admin");
  const email = session.me.email ?? "";
  return (
    <Scope>
      {/* Bureau : pilule flottante. */}
      <header className="sticky top-0 z-40 hidden px-4 pt-4 md:block">
        <nav className="mx-auto flex max-w-6xl items-center gap-2 rounded-full border bg-card/85 p-1.5 pl-2 shadow-[0_8px_30px_-12px_oklch(0.4_0.15_295/0.25)] backdrop-blur-xl" aria-label="Navigation principale">
          <Logo href={hrefFor(session, "dashboard")} />
          <div className="mx-auto flex items-center gap-1">
            {items.map(({ section, label, icon: Icon }) => (
              <Link key={section} href={hrefFor(session, section)} aria-current={current === section ? "page" : undefined}
                className={cn("flex items-center gap-2 rounded-full px-4 py-2 text-sm font-semibold transition-colors",
                  current === section ? "bg-primary text-primary-foreground" : "text-muted-foreground hover:bg-muted hover:text-foreground")}>
                <Icon className="size-4" />{label}
              </Link>
            ))}
          </div>
          <ThemeToggle className="rounded-full" />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button className="flex items-center gap-2 rounded-full py-0.5 pr-3 pl-0.5 text-sm font-medium hover:bg-muted" aria-label="Menu du compte">
                <Initial text={email} />
                <span className="max-w-48 truncate">{email}</span>
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-64 rounded-2xl p-2">
              <DropdownMenuLabel className="font-normal">
                <span className="block text-xs text-muted-foreground">Connecté en tant que</span>
                <span className="block truncate font-semibold">{email}</span>
                {session.me.role === "admin" && <span className="mt-1 inline-flex items-center gap-1 text-xs text-primary"><ShieldCheck className="size-3" /> administrateur</span>}
              </DropdownMenuLabel>
              <DropdownMenuSeparator />
              <DropdownMenuRadioGroup value={mounted ? theme : undefined} onValueChange={setTheme}>
                <DropdownMenuRadioItem value="light" className="rounded-xl"><Sun /> Clair</DropdownMenuRadioItem>
                <DropdownMenuRadioItem value="dark" className="rounded-xl"><Moon /> Sombre</DropdownMenuRadioItem>
                <DropdownMenuRadioItem value="system" className="rounded-xl"><Monitor /> Système</DropdownMenuRadioItem>
              </DropdownMenuRadioGroup>
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={() => session.signOut()} className="rounded-xl"><LogOut /> Déconnexion</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </nav>
      </header>

      {/* Téléphone : en-tête simple. */}
      <header className="flex items-center gap-2 px-4 pt-4 md:hidden">
        <Logo href={hrefFor(session, "dashboard")} />
        <span className="flex-1" />
        <ThemeToggle className="rounded-full" variant="outline" />
        <button onClick={() => setMe(true)} aria-label="Menu du compte" className="rounded-full"><Initial text={email} /></button>
      </header>

      <main className="v4-page-bottom mx-auto w-full max-w-6xl px-4 pt-6 md:pt-10">{children}</main>

      {/* Téléphone : onglets fixes en bas. */}
      <nav className="v4-safe-bottom fixed inset-x-0 bottom-0 z-40 border-t bg-card/90 px-3 pt-2 backdrop-blur-xl md:hidden" aria-label="Navigation principale">
        <ul className="mx-auto flex max-w-md items-stretch justify-around gap-1">
          {items.map(({ section, label, icon: Icon }) => {
            const on = current === section;
            return (
              <li key={section} className="flex-1">
                <Link href={hrefFor(session, section)} aria-current={on ? "page" : undefined}
                  className={cn("flex flex-col items-center gap-1 rounded-2xl py-1.5 text-[0.7rem] font-semibold", on ? "text-primary" : "text-muted-foreground")}>
                  <span className={cn("flex h-8 w-14 items-center justify-center rounded-full transition-colors", on && "bg-primary text-primary-foreground")}><Icon className="size-5" /></span>
                  {label}
                </Link>
              </li>
            );
          })}
          <li className="flex-1">
            <button onClick={() => setMe(true)} className="flex w-full flex-col items-center gap-1 rounded-2xl py-1.5 text-[0.7rem] font-semibold text-muted-foreground">
              <span className="flex h-8 w-14 items-center justify-center rounded-full"><UserRound className="size-5" /></span>
              Moi
            </button>
          </li>
        </ul>
      </nav>

      <Sheet open={me} onOpenChange={setMe} title="Mon compte" description={email}
        footer={<Button size="lg" variant="outline" className="h-12 rounded-full" onClick={() => { setMe(false); session.signOut(); }}><LogOut /> Déconnexion</Button>}>
        <div className="space-y-3 pb-2">
          {session.me.role === "admin" && <p className="inline-flex items-center gap-1.5 text-sm font-medium text-primary"><ShieldCheck className="size-4" /> administrateur</p>}
          <p className="text-sm font-medium">Thème</p>
          <ThemeChoice />
        </div>
      </Sheet>
    </Scope>
  );
}

/** En-tête de page : titre + sous-titre. */
export function PageHead({ kicker, title, sub, action }: { kicker?: ReactNode; title: ReactNode; sub?: ReactNode; action?: ReactNode }) {
  return (
    <div className="mb-6 flex flex-wrap items-end gap-4">
      <div className="min-w-0 flex-1">
        {kicker && <p className="mb-1 text-sm font-semibold text-primary">{kicker}</p>}
        <h1 className="font-heading text-3xl font-extrabold tracking-tight text-balance sm:text-4xl">{title}</h1>
        {sub && <p className="mt-2 max-w-2xl text-muted-foreground">{sub}</p>}
      </div>
      {action}
    </div>
  );
}

function Blobs() {
  return (
    <div aria-hidden className="pointer-events-none absolute inset-0 overflow-hidden">
      <div className="v4-violet v4-fill absolute -top-24 -left-20 size-72 rounded-full opacity-80 blur-2xl" />
      <div className="v4-lime v4-fill absolute top-10 -right-16 size-64 rounded-full opacity-80 blur-2xl" />
      <div className="v4-peach v4-fill absolute -bottom-28 left-1/3 size-80 rounded-full opacity-70 blur-2xl" />
    </div>
  );
}

export function Home() {
  return (
    <Scope>
      <div className="mx-auto flex min-h-dvh max-w-6xl flex-col px-4 py-5">
        <header className="flex items-center gap-2">
          <Logo href="/" />
          <span className="flex-1" />
          <ThemeToggle className="rounded-full" variant="outline" />
          <Button asChild className="rounded-full"><Link href="/signin">Se connecter</Link></Button>
        </header>
        <div className="mt-6 grid gap-4 md:mt-10 md:min-h-[34rem] md:grid-cols-6">
          <section className="relative overflow-hidden rounded-[2rem] bg-primary p-7 text-primary-foreground sm:p-10 md:col-span-4 md:row-span-2">
            <div aria-hidden className="absolute -right-16 -bottom-16 size-72 rounded-full bg-primary-foreground/10" />
            <div aria-hidden className="absolute top-8 right-10 size-24 rounded-full bg-primary-foreground/10" />
            <p className="relative inline-flex items-center gap-2 rounded-full bg-primary-foreground/15 px-3 py-1 text-sm font-semibold"><Sparkles className="size-4" /> Espace développeur</p>
            <h1 className="relative mt-6 max-w-xl font-heading text-4xl leading-[1.05] font-extrabold tracking-tight text-balance sm:text-6xl">Vos clés API, votre conso, vos quotas.</h1>
            <p className="relative mt-4 max-w-lg text-lg opacity-90">Gérez vos clés API, suivez votre consommation et vos quotas, depuis votre ordinateur ou votre téléphone.</p>
            <div className="relative mt-8 flex flex-wrap items-center gap-3">
              <Button asChild size="lg" variant="secondary" className="h-14 rounded-full px-6 text-base font-bold">
                <Link href="/signin"><GoogleMark /> Se connecter avec Google <ArrowRight /></Link>
              </Button>
            </div>
            <p className="relative mt-4 text-sm opacity-85">Les comptes sont activés après validation par un administrateur.</p>
          </section>
          <Tile hue="lime" fill className="flex flex-col justify-between gap-6 md:col-span-2">
            <span className="v4-chip inline-flex size-11 items-center justify-center rounded-full"><KeyRound className="size-5" /></span>
            <div><p className="font-heading text-2xl font-extrabold">Clés en un geste</p>
            <p className="v4-soft mt-1 text-sm">Créez, copiez, révoquez. Une révocation s'applique en 15 secondes environ.</p></div>
          </Tile>
          <Tile hue="sky" fill className="flex flex-col justify-between gap-6 md:col-span-2">
            <span className="v4-chip inline-flex size-11 items-center justify-center rounded-full"><BarChart3 className="size-5" /></span>
            <div><p className="font-heading text-2xl font-extrabold">Conso sur 30 jours</p>
            <p className="v4-soft mt-1 text-sm">Requêtes, refus de quota et limites, d'un coup d'œil.</p></div>
          </Tile>
        </div>
      </div>
    </Scope>
  );
}

function GoogleMark() {
  return (
    <svg viewBox="0 0 24 24" className="size-5" aria-hidden>
      <path fill="#4285F4" d="M23.5 12.3c0-.8-.1-1.6-.2-2.3H12v4.5h6.5a5.6 5.6 0 0 1-2.4 3.6v3h3.9c2.3-2.1 3.5-5.2 3.5-8.8Z" />
      <path fill="#34A853" d="M12 24c3.2 0 6-1.1 8-2.9l-3.9-3c-1.1.7-2.5 1.2-4.1 1.2-3.1 0-5.8-2.1-6.7-5H1.3v3.1A12 12 0 0 0 12 24Z" />
      <path fill="#FBBC05" d="M5.3 14.3a7.2 7.2 0 0 1 0-4.6V6.6h-4a12 12 0 0 0 0 10.8l4-3.1Z" />
      <path fill="#EA4335" d="M12 4.8c1.8 0 3.3.6 4.6 1.8l3.4-3.4A12 12 0 0 0 1.3 6.6l4 3.1c.9-2.9 3.6-4.9 6.7-4.9Z" />
    </svg>
  );
}

export function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <Scope>
      <div className="relative flex min-h-dvh items-center justify-center overflow-hidden px-4 py-10">
        <Blobs />
        <div className="absolute top-4 right-4"><ThemeToggle className="rounded-full" variant="outline" /></div>
        <div className="relative w-full max-w-md rounded-[2rem] bg-card/90 p-7 shadow-[0_30px_80px_-30px_oklch(0.4_0.2_295/0.45)] ring-1 ring-border backdrop-blur-xl sm:p-9">
          <span className="inline-flex size-14 items-center justify-center rounded-2xl bg-primary text-primary-foreground"><Zap className="size-7" /></span>
          <h1 className="mt-5 font-heading text-3xl font-extrabold tracking-tight">Connexion</h1>
          <p className="mt-2 text-muted-foreground">Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu'à validation par un administrateur.</p>
          <Button size="lg" onClick={onGoogle} className="mt-7 h-14 w-full rounded-full text-base font-bold">
            <span className="inline-flex size-8 items-center justify-center rounded-full bg-white"><GoogleMark /></span>
            Continuer avec Google
          </Button>
          {error && <p role="alert" className="v4-rose v4-fill mt-4 rounded-2xl px-4 py-3 text-sm font-semibold">Échec de la connexion Google. Réessayez.</p>}
          <p className="mt-6 text-center text-sm text-muted-foreground"><Link href="/" className="underline-offset-4 hover:underline">Retour à l'accueil</Link></p>
        </div>
      </div>
    </Scope>
  );
}

export function Loading() {
  return (
    <Scope>
      <div className="mx-auto max-w-6xl px-4 py-6 md:pt-24" aria-busy="true" aria-label="Chargement">
        <Skeleton className="h-10 w-56 rounded-full" />
        <div className="mt-6 grid grid-cols-2 gap-4 md:grid-cols-4">
          <Skeleton className="col-span-2 h-56 rounded-[1.5rem] md:row-span-2 md:h-auto" />
          <Skeleton className="h-28 rounded-[1.5rem]" />
          <Skeleton className="h-28 rounded-[1.5rem]" />
          <Skeleton className="h-28 rounded-[1.5rem]" />
          <Skeleton className="h-28 rounded-[1.5rem]" />
          <Skeleton className="col-span-2 h-64 rounded-[1.5rem] md:col-span-4" />
        </div>
      </div>
    </Scope>
  );
}

export function Message({ children }: { children: ReactNode }) {
  return (
    <Scope>
      <div className="relative flex min-h-dvh items-center justify-center overflow-hidden px-4">
        <Blobs />
        <div className="relative flex max-w-md flex-col items-center gap-4 rounded-[2rem] bg-card/90 p-8 text-center ring-1 ring-border backdrop-blur-xl">
          <span className="inline-flex size-14 items-center justify-center rounded-2xl bg-primary text-primary-foreground"><Zap className="size-7" /></span>
          <p className="font-heading text-xl font-bold">{children}</p>
          <Button asChild variant="outline" className="rounded-full"><Link href="/">Accueil</Link></Button>
        </div>
      </div>
    </Scope>
  );
}
