"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v3 : à faire</main>;

export const v3: DesignVersion = {
  id: "v3", name: "Version 3", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
