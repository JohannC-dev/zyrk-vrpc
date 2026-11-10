"use client";
import { useAction, useMutation, useQuery } from "convex/react";
import { useAuthActions } from "@convex-dev/auth/react";
import { api } from "@/convex/_generated/api";
import { UI } from "@/components/designs/current";
import { summarizeUsage } from "@/lib/usage";
import { useNow } from "@/lib/use-now";
import type { ClientDashboardProps } from "@/lib/views";

const API_BASE = process.env.NEXT_PUBLIC_API_BASE_URL;

export default function Dashboard() {
  const me = useQuery(api.me.get);
  const { signOut } = useAuthActions();
  const create = useAction(api.keys.create);
  const revoke = useMutation(api.keys.revoke);
  if (me === undefined) return <UI.Loading />;
  if (me === null) return <UI.Message>Non connecté.</UI.Message>;
  const props: ClientDashboardProps = {
    session: { me, signOut: () => void signOut() },
    apiBase: API_BASE,
    createKey: (label) => create({ label: label.trim() || "clé" }),
    revokeKey: (keyId) => revoke({ keyId }),
  };
  // Clés et consommation ne sont lues que pour un compte actif.
  return me.status === "active" ? <Active {...props} /> : <UI.ClientDashboard {...props} />;
}

function Active(props: ClientDashboardProps) {
  const keys = useQuery(api.keys.mine);
  const usage = useQuery(api.usage.mine, { days: 30 });
  const now = useNow(60_000);
  const data = keys && usage ? { keys, limits: usage.limits, summary: summarizeUsage(usage.rows, now) } : undefined;
  return <UI.ClientDashboard {...props} data={data} />;
}
