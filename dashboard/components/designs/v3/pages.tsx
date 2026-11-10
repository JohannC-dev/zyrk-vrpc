"use client";
import type { ReactNode } from "react";
import Link from "next/link";
import { ArrowRightIcon } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { ThemeToggle } from "@/components/theme-toggle";
import type { SignInProps } from "@/lib/views";
import { Logotype, Scope } from "./ui";

/** En-tête réduit des pages publiques. */
function PublicMasthead() {
  return (
    <header className="px-4 sm:px-6">
      <div className="mx-auto flex max-w-[1100px] items-center justify-between border-b-[3px] border-double border-(--v3-rule) py-4">
        <Link href="/"><Logotype className="text-3xl" /></Link>
        <span className="flex items-center gap-4 text-[15px]">
          <Link href="/signin" className="v3-link">Connexion</Link>
          <ThemeToggle />
        </span>
      </div>
    </header>
  );
}

const STEPS = [
  { t: "Connectez-vous", d: "Avec votre compte Google, sans mot de passe à retenir." },
  { t: "Validation", d: "Un administrateur examine votre demande et active votre compte." },
  { t: "Créez vos clés", d: "Puis suivez votre consommation et vos quotas, jour après jour." },
];

export function Home() {
  return (
    <Scope>
      <PublicMasthead />
      <main className="mx-auto max-w-[904px] px-4 sm:px-6">
        <section className="pt-16 pb-16 text-center sm:pt-28 sm:pb-24">
          <p className="v3-caps text-sm text-primary">Espace développeur</p>
          <h1 className="v3-display mx-auto mt-5 max-w-[16ch] font-heading text-[2.9rem] leading-[1.04] font-medium text-balance sm:text-[5rem]">
            Vos clés API, <em className="font-normal text-primary">en toute clarté.</em>
          </h1>
          <p className="mx-auto mt-7 max-w-[34rem] text-lg text-muted-foreground sm:text-xl">
            Gérez vos clés API, suivez votre consommation et vos quotas.
          </p>
          <div className="mt-10 flex flex-col items-center gap-4">
            <Button asChild className="h-12 px-6 text-base">
              <Link href="/signin">Se connecter avec Google <ArrowRightIcon /></Link>
            </Button>
            <p className="max-w-[26rem] text-[15px] text-muted-foreground italic">Les comptes sont activés après validation par un administrateur.</p>
          </div>
        </section>
        <ol className="grid gap-x-10 gap-y-8 border-t border-(--v3-rule) pt-8 sm:grid-cols-3">
          {STEPS.map((s, i) => (
            <li key={s.t}>
              <span className="v3-num font-heading text-4xl font-normal text-primary italic">{i + 1}.</span>
              <p className="mt-2 font-heading text-xl font-medium">{s.t}</p>
              <p className="mt-1 text-muted-foreground">{s.d}</p>
            </li>
          ))}
        </ol>
      </main>
      <Footer />
    </Scope>
  );
}

function Footer() {
  return (
    <footer className="mx-auto mt-24 max-w-[1100px] px-4 pb-14 text-center text-sm text-muted-foreground sm:px-6">
      <div className="border-t border-border pt-6">Zyrk · espace développeur</div>
    </footer>
  );
}

export function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <Scope>
      <PublicMasthead />
      <main className="mx-auto max-w-[560px] px-4 pt-16 pb-10 text-center sm:px-6 sm:pt-24">
        <p className="v3-caps text-sm text-primary">Connexion</p>
        <h1 className="v3-display mt-4 font-heading text-[2.6rem] leading-[1.08] font-medium sm:text-6xl">Bon retour parmi nous.</h1>
        <p className="mt-6 text-lg text-muted-foreground">
          Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu'à validation par un administrateur.
        </p>
        <Button onClick={onGoogle} className="mt-10 h-12 w-full px-6 text-base sm:w-auto">
          <GoogleMark /> Continuer avec Google
        </Button>
        {error && <p role="alert" className="mt-6 border-t border-destructive pt-4 text-destructive">Échec de la connexion Google. Réessayez.</p>}
        <p className="mt-12 text-[15px]"><Link href="/" className="v3-link text-muted-foreground hover:text-foreground">← Retour à l'accueil</Link></p>
      </main>
    </Scope>
  );
}

function GoogleMark() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden className="size-4">
      <path fill="currentColor" d="M21.35 11.1H12v2.98h5.35c-.23 1.4-1.66 4.1-5.35 4.1a5.95 5.95 0 0 1 0-11.9c1.84 0 3.07.78 3.78 1.46l2.58-2.49A9.4 9.4 0 0 0 12 2.6a9.4 9.4 0 1 0 0 18.8c5.43 0 9.03-3.82 9.03-9.2 0-.62-.07-1.09-.15-1.56Z" />
    </svg>
  );
}

export function Loading() {
  return (
    <Scope>
      <main aria-busy="true" aria-label="Chargement" className="mx-auto flex min-h-svh max-w-[560px] flex-col items-center justify-center px-4 text-center">
        <Logotype className="text-5xl" />
        <p className="mt-3 font-heading text-lg text-muted-foreground italic">Chargement de votre espace…</p>
        <div className="mt-10 w-full space-y-3"><Skeleton className="h-3 w-full" /><Skeleton className="mx-auto h-3 w-4/5" /><Skeleton className="mx-auto h-3 w-3/5" /></div>
      </main>
    </Scope>
  );
}

export function Message({ children }: { children: ReactNode }) {
  return (
    <Scope>
      <main className="mx-auto flex min-h-svh max-w-[640px] flex-col items-center justify-center px-4 text-center">
        <Logotype className="text-4xl" />
        <div className="mt-8 w-full border-y-[3px] border-double border-(--v3-rule) py-8 font-heading text-2xl leading-snug sm:text-3xl">{children}</div>
        <p className="mt-8 flex gap-6 text-[15px]">
          <Link href="/" className="v3-link text-muted-foreground hover:text-foreground">Accueil</Link>
          <Link href="/signin" className="v3-link text-muted-foreground hover:text-foreground">Connexion</Link>
        </p>
      </main>
    </Scope>
  );
}
