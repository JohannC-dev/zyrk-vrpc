"use client";
import type { DesignVersion } from "@/lib/views";
import { AdminAccounts } from "./admin";
import { ClientDashboard } from "./client";
import { AdminFunrun } from "./funrun";
import { Home, Loading, Message, SignIn } from "./pages";
import "./theme.css";

export const v5: DesignVersion = {
  id: "v5",
  name: "Grille suisse",
  pitch: "Néo-brutalisme technique : grille à 12 colonnes visible, noir et blanc, un jaune signal, chiffres mono énormes et jauges en blocs.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
