/** Écrans montrés pour chaque version sur /design/vN/<écran>. */
export const DESIGN_PAGES = [
  { id: "client", label: "Client" },
  { id: "pending", label: "Client en attente" },
  { id: "admin", label: "Admin · comptes" },
  { id: "funrun", label: "Admin · funrun" },
  { id: "funrun-down", label: "Admin · funrun injoignable" },
  { id: "signin", label: "Connexion" },
  { id: "home", label: "Accueil" },
] as const;
export type DesignPage = (typeof DESIGN_PAGES)[number]["id"];
export const DESIGN_IDS = ["v1", "v2", "v3", "v4", "v5", "v6"] as const;
