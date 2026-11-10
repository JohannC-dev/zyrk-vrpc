"use client";
import type { DesignVersion } from "@/lib/views";
import "./theme.css";
import { AdminAccounts } from "./accounts";
import { ClientDashboard } from "./client";
import { AdminFunrun } from "./funrun";
import { Home, Loading, Message, SignIn } from "./pages";

export const v3: DesignVersion = {
  id: "v3",
  name: "Le rapport",
  pitch: "Une lecture éditoriale, façon magazine : grandes phrases chiffrées, serif expressive et sections numérotées, pour comprendre d'un coup d'œil.",
  Home, SignIn, ClientDashboard, AdminAccounts, AdminFunrun, Loading, Message,
};
