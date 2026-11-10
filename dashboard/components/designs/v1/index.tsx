"use client";
import type { DesignVersion } from "@/lib/views";

const Todo = () => <main className="p-8">v1 : à faire</main>;

export const v1: DesignVersion = {
  id: "v1", name: "Version 1", pitch: "À faire",
  Home: Todo, SignIn: Todo, ClientDashboard: Todo, AdminAccounts: Todo, AdminFunrun: Todo, Loading: Todo, Message: Todo,
};
