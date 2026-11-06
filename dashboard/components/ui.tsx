import { ACCOUNT_STATUS, type AccountStatus } from "@/lib/status";

export function Loading() {
  return <main className="muted">Chargement…</main>;
}

export function StatusText({ status }: { status: AccountStatus }) {
  const s = ACCOUNT_STATUS[status];
  return <span className={s.tone}>{s.label}</span>;
}
