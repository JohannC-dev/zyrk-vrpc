"use client";
import type { DesignVersion } from "@/lib/views";
import { ClientDashboard } from "./client";
import { AdminAccounts } from "./accounts";
import { AdminFunrun } from "./funrun";
import { Home, Loading, Message, SignIn } from "./pages";
import "./theme.css";

export const v6: DesignVersion = {
  id: "v6",
  name: "Centre de commande",
  pitch: "Maître-détail au clavier : rail d'icônes, palette ⌘K, listes navigables ↑/↓ et fiches détaillées, pour qui gère beaucoup de comptes.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
