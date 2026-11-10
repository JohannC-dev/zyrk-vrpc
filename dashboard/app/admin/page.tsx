"use client";
import { useMutation, useQuery } from "convex/react";
import { useAuthActions } from "@convex-dev/auth/react";
import { api } from "@/convex/_generated/api";
import { UI } from "@/components/designs/current";

export default function Admin() {
  const me = useQuery(api.me.get);
  const { signOut } = useAuthActions();
  // Tous les comptes chargés une fois : la vue filtre côté client et affiche les compteurs par état.
  const all = useQuery(api.admin.users, me?.role === "admin" ? {} : "skip");
  const setStatus = useMutation(api.admin.setStatus);
  const setLimits = useMutation(api.admin.setLimits);
  const setFunctionsEnabled = useMutation(api.admin.setFunctionsEnabled);
  if (me === undefined) return <UI.Loading />;
  if (me?.role !== "admin") return <UI.Message>Accès réservé aux administrateurs.</UI.Message>;
  return (
    <UI.AdminAccounts
      session={{ me, signOut: () => void signOut() }}
      users={all}
      setStatus={(userId, status) => setStatus({ userId, status })}
      setLimits={(userId, limits) => setLimits({ userId, limits })}
      setFunctionsEnabled={(userId, enabled) => setFunctionsEnabled({ userId, enabled })}
    />
  );
}
