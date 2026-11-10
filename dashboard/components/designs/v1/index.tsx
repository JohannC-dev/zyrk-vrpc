"use client";
// v1 « SaaS clair et posé » : barre latérale, cartes sobres, un seul accent indigo.
import type { DesignVersion } from "@/lib/views";
import { AdminAccounts } from "./accounts";
import { ClientDashboard } from "./client";
import { AdminFunrun } from "./funrun";
import { Home, Loading, Message, SignIn } from "./public";
import "./theme.css";

export const v1: DesignVersion = {
  id: "v1",
  name: "SaaS clair et posé",
  pitch: "Barre latérale, cartes aérées et un seul accent indigo : le tableau de bord sobre et familier, façon Vercel ou Linear.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
