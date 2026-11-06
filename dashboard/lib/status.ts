import type { Doc } from "@/convex/_generated/dataModel";

export type AccountStatus = Doc<"users">["status"];

export const ACCOUNT_STATUS: Record<AccountStatus, { label: string; tone: "good" | "warn" | "bad" | "muted"; message: string }> = {
  active: { label: "actif", tone: "good", message: "" },
  pending: { label: "en attente", tone: "warn", message: "Votre compte attend la validation d'un administrateur. Aucune clé ne peut être créée avant son activation." },
  suspended: { label: "suspendu", tone: "bad", message: "Votre compte est suspendu. Les clés existantes sont refusées par l'API." },
  refused: { label: "refusé", tone: "muted", message: "Votre demande d'accès a été refusée." },
};
