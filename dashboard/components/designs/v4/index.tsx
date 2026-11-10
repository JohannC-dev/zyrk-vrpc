"use client";
import "./theme.css";
import type { DesignVersion } from "@/lib/views";
import { AdminAccounts } from "./accounts";
import { ClientDashboard } from "./client";
import { AdminFunrun } from "./funrun";
import { Home, Loading, Message, SignIn } from "./shell";

export const v4: DesignVersion = {
  id: "v4",
  name: "Bento coloré",
  pitch: "Cartes pastel de tailles variées, jauges rondes et onglets en bas d'écran, pensé d'abord pour le téléphone.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
