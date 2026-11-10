"use client";
// Accueil, connexion, chargement et message : écran sombre, panneau « verre » central.
import type { ReactNode } from "react";
import Link from "next/link";
import { ActivityIcon, ArrowRightIcon, CommandIcon, KeyRoundIcon, TriangleAlertIcon, UsersIcon } from "lucide-react";
import type { SignInProps } from "@/lib/views";
import { Button } from "@/components/ui/button";
import { Kbd, KbdGroup } from "@/components/ui/kbd";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { Logo, Scope, useModKey } from "./shell";

/** Fond toujours sombre (forcé localement par la classe .dark) avec grille et halos. */
function Stage({ children }: { children: ReactNode }) {
  return (
    <Scope>
      <div className="dark v6-dark v6-bg relative flex min-h-dvh flex-col overflow-hidden bg-[oklch(0.15_0.035_272)] text-foreground" style={{ colorScheme: "dark" }}>
        <div aria-hidden className="v6-grid-lines pointer-events-none absolute inset-0" />
        <div aria-hidden className="pointer-events-none absolute top-[-20%] left-1/2 h-[36rem] w-[36rem] -translate-x-1/2 rounded-full bg-primary/25 blur-[120px]" />
        <header className="relative z-10 flex items-center gap-2 px-4 py-4 sm:px-8">
          <Logo />
          <span className="font-heading text-sm font-bold tracking-tight">Zyrk</span>
          <span className="text-sm text-muted-foreground">· Espace développeur</span>
        </header>
        <div className="relative z-10 flex flex-1 items-center justify-center px-4 pb-16">{children}</div>
      </div>
    </Scope>
  );
}

function Glass({ children, className = "" }: { children: ReactNode; className?: string }) {
  return <div className={`v6-glass-strong w-full rounded-2xl ${className}`}>{children}</div>;
}

function PaletteHint() {
  const mod = useModKey();
  return (
    <div className="flex items-center justify-center gap-2 text-xs text-muted-foreground">
      <CommandIcon className="size-3.5" />
      Une fois connecté, tout est à portée de <KbdGroup><Kbd>{mod}</Kbd><Kbd>K</Kbd></KbdGroup>
    </div>
  );
}

export function Home() {
  const rows = [
    { icon: KeyRoundIcon, label: "Clés API", hint: "créer, suivre, révoquer" },
    { icon: ActivityIcon, label: "Consommation", hint: "30 jours, quotas en direct" },
    { icon: UsersIcon, label: "Validation", hint: "comptes activés par un administrateur" },
  ];
  return (
    <Stage>
      <div className="flex w-full max-w-xl flex-col gap-6">
        <div className="text-center">
          <h1 className="font-heading text-3xl font-extrabold tracking-tight text-balance sm:text-4xl">Espace développeur</h1>
          <p className="mt-2 text-muted-foreground">Gérez vos clés API, suivez votre consommation et vos quotas.</p>
        </div>
        <Glass className="overflow-hidden">
          <div className="flex items-center gap-2 border-b border-[var(--v6-glass-border)] px-4 py-3 text-sm text-muted-foreground">
            <CommandIcon className="size-4" /> Aller à…
          </div>
          <ul className="p-2">
            {rows.map((r) => (
              <li key={r.label} className="flex items-center gap-3 rounded-lg px-3 py-2.5">
                <r.icon className="size-4 text-primary" />
                <span className="font-medium">{r.label}</span>
                <span className="ml-auto truncate text-xs text-muted-foreground">{r.hint}</span>
              </li>
            ))}
          </ul>
          <div className="border-t border-[var(--v6-glass-border)] p-3">
            <Button asChild size="lg" className="w-full shadow-[0_0_24px_-6px_var(--primary)]">
              <Link href="/signin">Se connecter avec Google <ArrowRightIcon /></Link>
            </Button>
          </div>
        </Glass>
        <p className="text-center text-sm text-muted-foreground">Les comptes sont activés après validation par un administrateur.</p>
        <PaletteHint />
      </div>
    </Stage>
  );
}

function GoogleIcon() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden className="size-4">
      <path fill="#EA4335" d="M12 10.2v3.9h5.4c-.2 1.3-1.6 3.8-5.4 3.8-3.2 0-5.9-2.7-5.9-6s2.7-6 5.9-6c1.8 0 3.1.8 3.8 1.5l2.6-2.5C16.8 3.4 14.6 2.4 12 2.4 6.7 2.4 2.4 6.7 2.4 12s4.3 9.6 9.6 9.6c5.5 0 9.2-3.9 9.2-9.4 0-.6-.1-1.1-.2-1.6H12z" />
    </svg>
  );
}

export function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <Stage>
      <Glass className="flex max-w-sm flex-col gap-5 p-6">
        <div className="flex flex-col items-center gap-3 text-center">
          <Logo className="size-11 text-lg" />
          <h1 className="font-heading text-2xl font-extrabold tracking-tight">Connexion</h1>
          <p className="text-sm text-pretty text-muted-foreground">Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu'à validation par un administrateur.</p>
        </div>
        <Button size="lg" onClick={onGoogle} className="w-full shadow-[0_0_24px_-6px_var(--primary)]"><GoogleIcon /> Continuer avec Google</Button>
        {error && (
          <p role="alert" className="flex items-center gap-2 rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
            <TriangleAlertIcon className="size-4" /> Échec de la connexion Google. Réessayez.
          </p>
        )}
        <div className="border-t border-[var(--v6-glass-border)] pt-4"><PaletteHint /></div>
      </Glass>
    </Stage>
  );
}

export function Loading() {
  return (
    <Stage>
      <Glass className="flex max-w-sm flex-col gap-4 p-6" >
        <div className="flex items-center gap-3 text-sm text-muted-foreground" role="status"><Spinner /> Chargement…</div>
        <Skeleton className="h-4 w-3/4" />
        <Skeleton className="h-4 w-1/2" />
      </Glass>
    </Stage>
  );
}

export function Message({ children }: { children: ReactNode }) {
  return (
    <Stage>
      <Glass className="flex max-w-md flex-col items-center gap-4 p-6 text-center">
        <p className="font-medium">{children}</p>
        <Button asChild variant="outline"><Link href="/">Retour à l'accueil</Link></Button>
      </Glass>
    </Stage>
  );
}
