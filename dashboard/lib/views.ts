// Contrat entre les pages (qui lisent Convex et appellent les actions) et
// l'interface (components/designs/vN). Une vue ne lit jamais Convex : elle reçoit
// les données et des fonctions à appeler, ce qui permet de l'afficher avec des
// données d'exemple sur /design/vN.
import type { ComponentType, ReactNode } from "react";
import type { FunctionReturnType } from "convex/server";
import type { api } from "@/convex/_generated/api";
import type { AccountStatus } from "@/lib/status";
import type { Limits, UsageSummary } from "@/lib/usage";
import type { Refresh, Snapshot } from "@/lib/funrun";

export type Me = NonNullable<FunctionReturnType<typeof api.me.get>>;
export type ApiKey = FunctionReturnType<typeof api.keys.mine>[number];
export type AdminUser = FunctionReturnType<typeof api.admin.users>[number];
export type UserId = AdminUser["id"];

/** Rubrique courante, pour surligner la navigation. */
export type Section = "dashboard" | "admin" | "functions";

/** Compte connecté, pour l'en-tête / la navigation. `hrefs` remplace les liens (pages /design). */
export type Session = { me: Me; signOut: () => void; hrefs?: Partial<Record<Section, string>> };

const HREFS: Record<Section, string> = { dashboard: "/dashboard", admin: "/admin", functions: "/admin/functions" };
/** Lien d'une rubrique ; les rubriques admin ne sont à montrer que si `session.me.role === "admin"`. */
export const hrefFor = (session: Session, section: Section) => session.hrefs?.[section] ?? HREFS[section];

export type ClientDashboardProps = {
  session: Session;
  /** Compte actif et données chargées ; `undefined` pendant le chargement (compte actif seulement). */
  data?: { keys: ApiKey[]; limits: Limits; summary: UsageSummary };
  /** URL publique de l'API (NEXT_PUBLIC_API_BASE_URL), si connue. */
  apiBase?: string;
  /** Crée une clé ; renvoie la clé complète, affichée une seule fois. Rejette avec un message d'erreur. */
  createKey: (label: string) => Promise<{ key: string }>;
  revokeKey: (keyId: string) => Promise<unknown>;
};

export type AdminAccountsProps = {
  session: Session;
  /** Tous les comptes ; `undefined` pendant le chargement. Le filtre par état est fait par la vue. */
  users?: AdminUser[];
  setStatus: (userId: UserId, status: AccountStatus) => Promise<unknown>;
  setLimits: (userId: UserId, limits: Limits) => Promise<unknown>;
  setFunctionsEnabled: (userId: UserId, enabled: boolean) => Promise<unknown>;
};

export type AdminFunrunProps = {
  session: Session;
  /** Dernier instantané reçu ; `null` tant qu'aucune réponse. */
  snapshot: Snapshot | null;
  refresh: Refresh;
  /** Horloge (rafraîchie chaque seconde) pour « il y a … ». */
  now: number;
  onRefresh: () => void;
  /** Identifiant de compte -> e-mail (ou l'identifiant s'il est inconnu). */
  name: (account?: string) => string;
};

export type SignInProps = { onGoogle: () => void; error: boolean };

/** Une version complète de l'interface. */
export type DesignVersion = {
  id: string;
  /** Nom court et idée, affichés sur /design. */
  name: string;
  pitch: string;
  Home: ComponentType;
  SignIn: ComponentType<SignInProps>;
  ClientDashboard: ComponentType<ClientDashboardProps>;
  AdminAccounts: ComponentType<AdminAccountsProps>;
  AdminFunrun: ComponentType<AdminFunrunProps>;
  /** Page entière en attente de données (avant que le compte soit connu). */
  Loading: ComponentType;
  /** Page entière avec un simple message (non connecté, accès réservé). */
  Message: ComponentType<{ children: ReactNode }>;
};
