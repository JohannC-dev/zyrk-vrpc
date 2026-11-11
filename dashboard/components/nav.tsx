"use client";
import Link from "next/link";
import { useAuthActions } from "@convex-dev/auth/react";
import { useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";

export function Nav() {
  const { signOut } = useAuthActions();
  const me = useQuery(api.me.get);
  return (
    <nav>
      <Link href="/dashboard">Clés et consommation</Link>
      {me?.role === "admin" && <Link href="/admin">Administration</Link>}
      {me?.role === "admin" && <Link href="/admin/functions">Fonctions</Link>}
      <span className="muted">{me?.email}</span>
      <button onClick={() => void signOut()}>Déconnexion</button>
    </nav>
  );
}
