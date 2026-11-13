"use client";
import { useQuery } from "convex/react";
import { api } from "@/convex/_generated/api";
import { Nav } from "@/components/nav";
import { Loading } from "@/components/ui";
import { ACCOUNT_STATUS } from "@/lib/status";
import { summarizeUsage } from "@/lib/usage";
import { LimitsPanel, UsageChart, KeyUsageTable } from "@/components/dashboard/usage";
import { KeysSection } from "@/components/dashboard/keys";

export default function Dashboard() {
  const me = useQuery(api.me.get);
  if (me === undefined) return <Loading />;
  if (me === null) return <main>Non connecté.</main>;
  const s = ACCOUNT_STATUS[me.status];
  return (
    <main>
      <Nav />
      {me.status === "active" ? <Active /> : (
        <p className={`notice ${s.tone}`}>Compte <strong>{s.label}</strong>. {s.message}</p>
      )}
    </main>
  );
}

function Active() {
  const keys = useQuery(api.keys.mine);
  const usage = useQuery(api.usage.mine, { days: 30 });
  if (!keys || !usage) return <Loading />;
  const summary = summarizeUsage(usage.rows, Date.now());
  const labels = new Map(keys.map((k) => [k.keyId, k.label]));
  return (
    <>
      <LimitsPanel limits={usage.limits} ratePerSecond={usage.ratePerSecond} today={summary.today} activeKeys={keys.filter((k) => k.status === "active").length} totalKeys={keys.length} />
      <UsageChart summary={summary} />
      <KeysSection keys={keys} perKey={summary.perKey} />
      <KeyUsageTable perKey={summary.perKey} labels={labels} />
    </>
  );
}
