"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v4 : à faire</main>;

export const v4: DesignVersion = {
  id: "v4", name: "Version 4", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
