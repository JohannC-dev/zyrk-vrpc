import type { Doc } from "@/convex/_generated/dataModel";

export type AccountStatus = Doc<"users">["status"];

/** Transition proposée à l'admin ; `notForAdmin` la masque pour les comptes admin. */
export type StatusAction = { label: string; to: AccountStatus; notForAdmin?: boolean };

export const ACCOUNT_STATUS: Record<AccountStatus, { label: string; tone: "good" | "warn" | "bad" | "muted"; message: string; actions: StatusAction[] }> = {
  active: { label: "actif", tone: "good", message: "", actions: [{ label: "Suspendre", to: "suspended", notForAdmin: true }] },
  pending: {
    label: "en attente", tone: "warn",
    message: "Votre compte attend la validation d'un administrateur. Aucune clé ne peut être créée avant son activation.",
    actions: [{ label: "Approuver", to: "active" }, { label: "Refuser", to: "refused" }],
  },
  suspended: { label: "suspendu", tone: "bad", message: "Votre compte est suspendu. Les clés existantes sont refusées par l'API.", actions: [{ label: "Réactiver", to: "active" }] },
  refused: { label: "refusé", tone: "muted", message: "Votre demande d'accès a été refusée.", actions: [{ label: "Réactiver", to: "active" }] },
};
