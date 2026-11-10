"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v6 : à faire</main>;

export const v6: DesignVersion = {
  id: "v6", name: "Version 6", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
