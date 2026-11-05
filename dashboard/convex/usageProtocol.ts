// Reports are accepted through 30 UTC days after their usage day. Daily aggregates
// are retained independently; session deduplication rows may be pruned afterwards.
export const REPORT_WINDOW_DAYS = 30;
export function oldestAcceptedDay(now: number): string {
  return new Date(now - REPORT_WINDOW_DAYS * 86_400_000).toISOString().slice(0, 10);
}
export function isValidUsageDay(day: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(day) && !Number.isNaN(Date.parse(day)) && new Date(day).toISOString().slice(0, 10) === day;
}
export function isUsageBatch(value: unknown, now = Date.now()): value is { sessionId: string; reports: Array<{ keyId: string; day: string; kind: "requests" | "ws_messages" | "rejected"; count: number }> } {
  if (typeof value !== "object" || value === null || !("sessionId" in value) || !("reports" in value)) return false;
  if (Object.keys(value).some((key) => key !== "sessionId" && key !== "reports")) return false;
  if (typeof value.sessionId !== "string" || !/^[A-Za-z0-9_-]{22}$/.test(value.sessionId) || !Array.isArray(value.reports) || value.reports.length > 100) return false;
  return value.reports.every((r: unknown) => {
    if (typeof r !== "object" || r === null || !("keyId" in r) || !("day" in r) || !("kind" in r) || !("count" in r)) return false;
    if (Object.keys(r).some((key) => !["keyId", "day", "kind", "count"].includes(key))) return false;
    return typeof r.keyId === "string" && typeof r.day === "string" && isValidUsageDay(r.day) && r.day <= new Date(now).toISOString().slice(0, 10) &&
      (r.kind === "requests" || r.kind === "ws_messages" || r.kind === "rejected") &&
      typeof r.count === "number" && Number.isSafeInteger(r.count) && r.count >= 0;
  });
}
