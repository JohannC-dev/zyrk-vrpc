"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v2 : à faire</main>;

export const v2: DesignVersion = {
  id: "v2", name: "Version 2", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
