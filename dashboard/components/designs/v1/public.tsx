"use client";
// Écrans hors cadre : accueil, connexion, chargement, message.
import type { ReactNode } from "react";
import Link from "next/link";
import { ArrowRightIcon, BarChart3Icon, GaugeIcon, KeyRoundIcon, LockIcon, ShieldAlertIcon, TriangleAlertIcon } from "lucide-react";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardFooter, CardHeader, CardTitle } from "@/components/ui/card";
import { Separator } from "@/components/ui/separator";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { ThemeToggle } from "@/components/theme-toggle";
import type { SignInProps } from "@/lib/views";
import { Logo } from "./common";
import { Scope } from "./shell";

function PublicFrame({ children }: { children: ReactNode }) {
  return (
    <Scope>
      <div className="v1-grid flex min-h-svh flex-col bg-background">
        <header className="mx-auto flex w-full max-w-5xl items-center justify-between px-4 py-4 md:px-6">
          <Link href="/" className="flex items-center gap-2.5 rounded-md">
            <Logo />
            <span className="font-heading text-[15px] font-semibold tracking-tight">Zyrk</span>
          </Link>
          <ThemeToggle />
        </header>
        <main className="flex flex-1 items-center justify-center px-4 pt-4 pb-16">{children}</main>
        <footer className="pb-6 text-center text-xs text-muted-foreground">Zyrk · espace développeur</footer>
      </div>
    </Scope>
  );
}

const FEATURES = [
  { icon: KeyRoundIcon, title: "Clés API", text: "Créez et révoquez vos clés en quelques secondes." },
  { icon: BarChart3Icon, title: "Consommation", text: "Requêtes, messages WebSocket et refus sur 30 jours." },
  { icon: GaugeIcon, title: "Quotas", text: "Vos limites de débit et de volume, toujours visibles." },
];

export function Home() {
  return (
    <PublicFrame>
      <Card className="w-full max-w-md gap-6 py-8">
        <CardHeader className="gap-3 px-8">
          <span className="w-fit rounded-full border bg-muted/60 px-2.5 py-0.5 text-xs font-medium text-muted-foreground">Espace développeur</span>
          <CardTitle className="text-2xl font-semibold tracking-tight">Vos clés API, votre consommation, vos quotas.</CardTitle>
          <CardDescription className="text-[15px] leading-relaxed">Gérez vos clés API, suivez votre consommation et vos quotas.</CardDescription>
        </CardHeader>
        <CardContent className="px-8">
          <ul className="grid gap-4">
            {FEATURES.map((f) => (
              <li key={f.title} className="flex gap-3">
                <span className="flex size-8 shrink-0 items-center justify-center rounded-lg border bg-muted/50 text-primary"><f.icon className="size-4" /></span>
                <span className="text-sm leading-snug"><span className="font-medium">{f.title}</span><span className="block text-muted-foreground">{f.text}</span></span>
              </li>
            ))}
          </ul>
        </CardContent>
        <CardContent className="grid gap-3 px-8">
          <Button asChild size="lg" className="h-10 w-full text-sm">
            <Link href="/signin">Se connecter avec Google <ArrowRightIcon data-icon="inline-end" /></Link>
          </Button>
          <p className="text-center text-xs leading-relaxed text-muted-foreground">Les comptes sont activés après validation par un administrateur.</p>
        </CardContent>
      </Card>
    </PublicFrame>
  );
}

function GoogleIcon() {
  return (
    <svg viewBox="0 0 24 24" className="size-4" aria-hidden>
      <path fill="#4285F4" d="M22.56 12.25c0-.78-.07-1.53-.2-2.25H12v4.26h5.92a5.06 5.06 0 0 1-2.2 3.32v2.77h3.57c2.08-1.92 3.27-4.74 3.27-8.1z" />
      <path fill="#34A853" d="M12 23c2.97 0 5.46-.98 7.28-2.66l-3.57-2.77c-.98.66-2.23 1.06-3.71 1.06-2.86 0-5.29-1.93-6.16-4.53H2.18v2.84A11 11 0 0 0 12 23z" />
      <path fill="#FBBC05" d="M5.84 14.1A6.6 6.6 0 0 1 5.5 12c0-.73.13-1.44.34-2.1V7.06H2.18A11 11 0 0 0 1 12c0 1.78.43 3.45 1.18 4.94l3.66-2.84z" />
      <path fill="#EA4335" d="M12 5.38c1.62 0 3.06.56 4.21 1.64l3.15-3.15C17.45 2.09 14.97 1 12 1A11 11 0 0 0 2.18 7.06l3.66 2.84C6.71 7.31 9.14 5.38 12 5.38z" />
    </svg>
  );
}

export function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <PublicFrame>
      <Card className="w-full max-w-sm gap-6 py-8">
        <CardHeader className="justify-items-center gap-2 px-8 text-center">
          <Logo className="mb-2 size-10 rounded-xl" />
          <CardTitle className="text-xl font-semibold tracking-tight">Connexion</CardTitle>
          <CardDescription className="leading-relaxed">
            Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu'à validation par un administrateur.
          </CardDescription>
        </CardHeader>
        <CardContent className="grid gap-4 px-8">
          <Button variant="outline" size="lg" className="h-10 w-full gap-2.5 text-sm" onClick={onGoogle}>
            <GoogleIcon /> Continuer avec Google
          </Button>
          {error && (
            <Alert variant="destructive" className="border-destructive/30 bg-destructive/5">
              <TriangleAlertIcon />
              <AlertTitle>Échec de la connexion Google</AlertTitle>
              <AlertDescription>Réessayez.</AlertDescription>
            </Alert>
          )}
        </CardContent>
        <CardFooter className="justify-center gap-1.5 border-t bg-muted/30 px-8 py-4 text-xs text-muted-foreground">
          <LockIcon className="size-3" /> Connexion sécurisée par Google.
        </CardFooter>
      </Card>
    </PublicFrame>
  );
}

/** Page entière en attente : silhouette du cadre (barre latérale + chiffres). */
export function Loading() {
  return (
    <Scope>
      <div className="flex min-h-svh bg-sidebar" role="status" aria-label="Chargement">
        <aside className="hidden w-64 shrink-0 flex-col gap-6 p-4 md:flex">
          <div className="flex items-center gap-2.5"><Logo /><Skeleton className="h-4 w-20" /></div>
          <div className="space-y-2">{[0, 1, 2].map((i) => <Skeleton key={i} className="h-8 w-full" />)}</div>
          <Skeleton className="mt-auto h-12 w-full" />
        </aside>
        <div className="flex min-w-0 flex-1 flex-col bg-background md:m-2 md:ml-0 md:rounded-xl md:shadow-sm">
          <div className="flex h-14 items-center gap-3 border-b px-4"><Skeleton className="size-7" /><Skeleton className="h-4 w-40" /></div>
          <div className="mx-auto w-full max-w-6xl space-y-6 px-4 py-8 md:px-8">
            <Skeleton className="h-8 w-64" />
            <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">{[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-28 rounded-xl" />)}</div>
            <Skeleton className="h-72 rounded-xl" />
            <div className="flex items-center justify-center gap-2 text-sm text-muted-foreground"><Spinner /> Chargement…</div>
          </div>
        </div>
      </div>
    </Scope>
  );
}

export function Message({ children }: { children: ReactNode }) {
  return (
    <PublicFrame>
      <Card className="w-full max-w-sm gap-5 py-8 text-center">
        <CardHeader className="justify-items-center gap-3 px-8">
          <span className="flex size-11 items-center justify-center rounded-full border bg-muted/60 text-muted-foreground"><ShieldAlertIcon className="size-5" /></span>
          <CardTitle className="text-base font-medium leading-relaxed">{children}</CardTitle>
        </CardHeader>
        <Separator />
        <CardContent className="flex justify-center gap-2 px-8">
          <Button variant="outline" asChild><Link href="/">Accueil</Link></Button>
          <Button asChild><Link href="/signin">Se connecter</Link></Button>
        </CardContent>
      </Card>
    </PublicFrame>
  );
}
