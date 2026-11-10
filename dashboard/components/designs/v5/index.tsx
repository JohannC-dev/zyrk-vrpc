"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v5 : à faire</main>;

export const v5: DesignVersion = {
  id: "v5", name: "Version 5", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
