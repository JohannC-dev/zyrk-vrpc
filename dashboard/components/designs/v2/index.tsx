"use client";
import type { ReactNode } from "react";
import Link from "next/link";
import { ArrowRightIcon } from "lucide-react";
import { ThemeToggle } from "@/components/theme-toggle";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import type { DesignVersion, SignInProps } from "@/lib/views";
import { AdminAccounts } from "./admin";
import { ClientDashboard } from "./client";
import { AdminFunrun } from "./funrun";
import { Scope } from "./ui";
import "./theme.css";

/** Écran « invite de terminal » : fenêtre sombre dans les deux thèmes, fond quadrillé. */
function Terminal({ title, children }: { title: string; children: ReactNode }) {
  return (
    <Scope className="v2-grid-bg flex flex-col">
      <header className="flex h-11 items-center gap-2 border-b bg-card/80 px-3 backdrop-blur">
        <Link href="/" className="font-mono text-[13px] font-bold tracking-tight"><span className="text-primary">▌</span>zyrk<span className="font-normal text-muted-foreground">/console</span></Link>
        <ThemeToggle className="ml-auto size-7" />
      </header>
      <main className="flex flex-1 items-center justify-center p-4">
        <div className="w-full max-w-[640px] overflow-hidden rounded-[6px] border border-[oklch(0.3_0.014_255)] bg-[oklch(0.17_0.013_255)] font-mono text-[13px] text-[oklch(0.88_0.01_240)] shadow-2xl shadow-black/30">
          <div className="flex items-center gap-1.5 border-b border-[oklch(0.28_0.014_255)] bg-[oklch(0.2_0.014_255)] px-3 py-2">
            <span className="size-2.5 rounded-full bg-[oklch(0.68_0.19_25)]" /><span className="size-2.5 rounded-full bg-[oklch(0.8_0.14_75)]" /><span className="size-2.5 rounded-full bg-[oklch(0.78_0.16_150)]" />
            <span className="ml-2 truncate text-[11.5px] text-[oklch(0.66_0.015_250)]">{title}</span>
          </div>
          <div className="space-y-3 p-4 sm:p-6">{children}</div>
        </div>
      </main>
    </Scope>
  );
}

const Prompt = ({ children }: { children: ReactNode }) => (
  <p className="break-words"><span className="text-[oklch(0.78_0.16_150)]">zyrk@console</span><span className="text-[oklch(0.66_0.015_250)]">:~$ </span><span>{children}</span></p>
);
const Comment = ({ children }: { children: ReactNode }) => <p className="text-[oklch(0.66_0.015_250)]"># {children}</p>;
const termButton = "h-8 rounded-[3px] bg-[oklch(0.8_0.12_200)] px-3 font-mono text-[12.5px] text-[oklch(0.17_0.02_240)] hover:bg-[oklch(0.86_0.11_200)]";

function Home() {
  return (
    <Terminal title="zyrk — accueil">
      <Prompt>whoami</Prompt>
      <div>
        <h1 className="font-sans text-[22px] font-semibold tracking-tight text-white">Espace développeur</h1>
        <p className="mt-1 font-sans text-[14px] text-[oklch(0.78_0.012_240)]">Gérez vos clés API, suivez votre consommation et vos quotas.</p>
      </div>
      <Prompt>login --google</Prompt>
      <Button asChild className={termButton}>
        <Link href="/signin">Se connecter avec Google <ArrowRightIcon /></Link>
      </Button>
      <Comment>Les comptes sont activés après validation par un administrateur.</Comment>
      <p><span className="text-[oklch(0.66_0.015_250)]">$ </span><span className="v2-caret" aria-hidden /></p>
    </Terminal>
  );
}

function SignIn({ onGoogle, error }: SignInProps) {
  return (
    <Terminal title="zyrk — connexion">
      <Prompt>auth --provider=google</Prompt>
      <div>
        <h1 className="font-sans text-[22px] font-semibold tracking-tight text-white">Connexion</h1>
        <p className="mt-1 font-sans text-[14px] text-[oklch(0.78_0.012_240)]">
          Connexion par compte Google uniquement. Un nouveau compte reste en attente jusqu&apos;à validation par un administrateur.
        </p>
      </div>
      <Button className={termButton} onClick={onGoogle}>Continuer avec Google <ArrowRightIcon /></Button>
      {error ? (
        <p role="alert" className="text-[oklch(0.72_0.18_25)]"><span className="mr-2 rounded-[2px] bg-[oklch(0.68_0.19_25/0.2)] px-1 font-bold">ERREUR</span>Échec de la connexion Google. Réessayez.</p>
      ) : <p><span className="text-[oklch(0.66_0.015_250)]">$ </span><span className="v2-caret" aria-hidden /></p>}
    </Terminal>
  );
}

function Loading() {
  return (
    <Scope className="flex flex-col">
      <div className="h-11 border-b bg-card" />
      <main className="flex flex-1 items-center justify-center gap-2 font-mono text-[12px] text-muted-foreground" aria-busy="true">
        <Spinner className="size-3.5 text-primary" /> chargement de la console…
      </main>
    </Scope>
  );
}

function Message({ children }: { children: ReactNode }) {
  return (
    <Terminal title="zyrk — message">
      <Prompt>status</Prompt>
      <p className="font-sans text-[15px] text-white">{children}</p>
      <p><Link href="/" className="text-[oklch(0.8_0.12_200)] underline-offset-2 hover:underline">← retour à l&apos;accueil</Link></p>
    </Terminal>
  );
}

export const v2: DesignVersion = {
  id: "v2",
  name: "Console dense",
  pitch: "Console d'exploitation façon Grafana : barre fine, tuiles serrées, chiffres monospaces, sparklines et journaux colorés, sombre d'abord.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
