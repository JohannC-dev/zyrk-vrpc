"use client";
import type { ReactNode } from "react";
import Link from "next/link";
import { ArrowRightIcon } from "lucide-react";
import { Skeleton } from "@/components/ui/skeleton";
import { ThemeToggle } from "@/components/theme-toggle";
import type { SignInProps } from "@/lib/views";
import { Brand, Btn, Kicker, Note, Scope } from "./ui";

function Poster({ children, right }: { children: ReactNode; right?: ReactNode }) {
  return (
    <Scope>
      <div className="flex min-h-dvh flex-col bg-background text-foreground">
        <header className="border-b-2 border-foreground">
          <div className="mx-auto flex max-w-[1320px] items-center gap-4 px-4 py-3 sm:px-6">
            <Link href="/" aria-label="Accueil"><Brand /></Link>
            <div className="ml-auto flex items-center gap-3">
              {right}
              <ThemeToggle variant="outline" className="v5-press size-9 rounded-none bg-background hover:bg-accent hover:text-accent-foreground dark:bg-background dark:hover:bg-accent" />
            </div>
          </div>
        </header>
        <main className="v5-grid flex-1">
          <div className="mx-auto max-w-[1320px] px-4 py-10 sm:px-6 sm:py-16">{children}</div>
        </main>
        <footer className="border-t-2 border-foreground">
          <div className="mx-auto flex max-w-[1320px] flex-wrap justify-between gap-2 px-4 py-3 sm:px-6">
            <Kicker className="text-muted-foreground">Zyrk / passerelle API</Kicker>
            <Kicker className="text-muted-foreground">Clés · Quotas · Fonctions</Kicker>
          </div>
        </footer>
      </div>
    </Scope>
  );
}

const linkBtn = "v5-press inline-flex h-12 items-center justify-center gap-3 px-5 font-mono text-sm font-bold uppercase tracking-[0.1em]";

export function Home() {
  return (
    <Poster right={<Link href="/signin" className={`${linkBtn} hidden h-9 bg-background px-3 text-xs sm:inline-flex`}>Connexion</Link>}>
      <Kicker className="text-muted-foreground">Nº 00 — Espace développeur</Kicker>
      <h1 className="mt-4 font-heading font-bold uppercase leading-[0.86] tracking-[-0.05em] text-[clamp(3.6rem,15vw,13.5rem)]">
        Espace<br />dévelop&shy;<span className="inline-block bg-accent px-[0.04em] leading-[0.8] text-accent-foreground">peur</span>
      </h1>
      <div className="mt-12 grid gap-0 border-2 border-foreground bg-background md:grid-cols-12">
        <p className="border-b-2 border-foreground p-5 font-heading text-2xl font-bold uppercase leading-tight tracking-tight sm:text-3xl md:col-span-7 md:border-r-2 md:border-b-0">
          Gérez vos clés API, suivez votre consommation et vos quotas.
        </p>
        <div className="flex flex-col justify-between gap-5 p-5 md:col-span-5">
          <Link href="/signin" className={`${linkBtn} bg-foreground text-background`}>Se connecter avec Google <ArrowRightIcon className="size-4" /></Link>
          <p className="font-mono text-xs leading-relaxed text-muted-foreground">Les comptes sont activés après validation par un administrateur.</p>
        </div>
      </div>
      <ol className="mt-3 grid gap-3 sm:grid-cols-3">
        {[["01", "Clés API", "création, révocation, identifiants"], ["02", "Consommation", "30 jours, requêtes et refus"], ["03", "Quotas", "débit, jour, WebSocket"]].map(([n, t, d]) => (
          <li key={n} className="border-2 border-foreground bg-background p-4">
            <span className="font-mono text-sm font-bold text-muted-foreground">{n}</span>
            <p className="mt-6 font-heading text-2xl font-bold uppercase leading-none">{t}</p>
            <Kicker className="mt-2 block text-muted-foreground">{d}</Kicker>
          </li>
        ))}
      </ol>
    </Poster>
  );
}

export function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <Poster>
      <div className="grid gap-8 lg:grid-cols-12">
        <div className="lg:col-span-7">
          <Kicker className="text-muted-foreground">Nº 01 — Accès</Kicker>
          <h1 className="mt-4 font-heading font-bold uppercase leading-[0.82] tracking-[-0.05em] text-[clamp(3.4rem,8vw,7.5rem)] break-words">Conne&shy;xion</h1>
        </div>
        <div className="flex flex-col gap-4 self-end lg:col-span-5">
          <div className="border-2 border-foreground bg-background shadow-[8px_8px_0_var(--foreground)]">
            <p className="border-b-2 border-foreground p-5 font-mono text-sm leading-relaxed">
              Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu&apos;à validation par un administrateur.
            </p>
            <div className="p-5">
              <Btn tone="signal" onClick={onGoogle} className="h-14 w-full text-sm">
                <GoogleMark />Continuer avec Google
              </Btn>
            </div>
          </div>
          {error && <Note tone="bad" className="font-bold" >Échec de la connexion Google. Réessayez.</Note>}
        </div>
      </div>
    </Poster>
  );
}

function GoogleMark() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden className="size-5">
      <path fill="currentColor" d="M12 10.2v3.9h5.5c-.2 1.3-1.6 3.9-5.5 3.9-3.3 0-6-2.7-6-6.1S8.7 5.8 12 5.8c1.9 0 3.1.8 3.8 1.5l2.6-2.5C16.8 3.3 14.6 2.3 12 2.3 6.6 2.3 2.3 6.6 2.3 12s4.3 9.7 9.7 9.7c5.6 0 9.3-3.9 9.3-9.5 0-.6-.1-1.1-.2-1.6H12Z" />
    </svg>
  );
}

export function Loading() {
  return (
    <Poster>
      <div aria-busy="true" aria-label="Chargement">
        <Kicker className="text-muted-foreground">Chargement…</Kicker>
        <div className="mt-4 grid grid-cols-10 gap-1 sm:max-w-xl" aria-hidden>
          {Array.from({ length: 10 }, (_, i) => (
            <span key={i} className="h-6 animate-pulse border-2 border-foreground bg-foreground" style={{ animationDelay: `${i * 90}ms` }} />
          ))}
        </div>
        <Skeleton className="mt-10 h-24 max-w-3xl rounded-none border-2 border-foreground/30" />
        <div className="mt-6 grid grid-cols-2 gap-3 lg:grid-cols-4">
          {[0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-32 rounded-none border-2 border-foreground/30" />)}
        </div>
      </div>
    </Poster>
  );
}

export function Message({ children }: { children: ReactNode }) {
  return (
    <Poster>
      <Kicker className="text-muted-foreground">Avis</Kicker>
      <p className="mt-4 max-w-5xl font-heading text-4xl font-bold uppercase leading-[0.9] tracking-tight sm:text-7xl">{children}</p>
      <Link href="/" className={`${linkBtn} mt-10 bg-background`}>Retour à l&apos;accueil</Link>
    </Poster>
  );
}
