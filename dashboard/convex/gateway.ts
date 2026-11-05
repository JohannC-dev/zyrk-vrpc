// Interface Phoenix <-> Convex : instantané des autorisations (lu toutes les
// ~15 s) et remontée des compteurs cumulatifs (~1/min). Jamais par requête.
import { v } from "convex/values";
import { internalMutation, internalQuery } from "./_generated/server";
import { isValidUsageDay, oldestAcceptedDay } from "./usageProtocol";
import { DEFAULT_LIMITS } from "./lib";

export const snapshot = internalQuery({
  args: { sessionId: v.string() },
  handler: async (ctx, { sessionId }) => {
    const day = new Date().toISOString().slice(0, 10);
    const keys = await ctx.db.query("apiKeys").withIndex("status", (q) => q.eq("status", "active")).collect();
    const out = [];
    for (const k of keys) {
      const u = await ctx.db.get(k.userId);
      if (!u || u.status !== "active") continue;
      const usage = await ctx.db.query("usageDaily").withIndex("key_day", (q) => q.eq("keyId", k.keyId).eq("day", day)).unique();
      const own = await ctx.db.query("usageSessions").withIndex("session_key_day_kind", (q) => q.eq("sessionId", sessionId).eq("keyId", k.keyId).eq("day", day).eq("kind", "requests")).unique();
      out.push({
        keyId: k.keyId,
        hash: k.hash,
        status: k.status,
        accountStatus: u.status,
        limits: u.limits ?? DEFAULT_LIMITS,
        usageDay: day,
        usageToday: usage?.requests ?? 0,
        usageSessionToday: own?.count ?? 0,
      });
    }
    const version = (await ctx.db.query("authVersion").first())?.version ?? 0;
    return { version, keys: out };
  },
});

export const usageKind = v.union(v.literal("requests"), v.literal("ws_messages"), v.literal("rejected"));
const report = v.object({ keyId: v.string(), day: v.string(), kind: usageKind, count: v.number() });
const fields = { requests: "requests", ws_messages: "wsMessages", rejected: "rejected" } as const;

export const applyUsage = internalMutation({
  args: { sessionId: v.string(), reports: v.array(report) },
  handler: async (ctx, { sessionId, reports }) => {
    if (reports.length > 100 || !/^[A-Za-z0-9_-]{22}$/.test(sessionId)) throw new Error("invalid batch");
    const today = new Date().toISOString().slice(0, 10);
    const oldest = oldestAcceptedDay(Date.now());
    for (const r of reports) {
      if (!isValidUsageDay(r.day) || r.day > today || !Number.isSafeInteger(r.count) || r.count < 0) throw new Error("invalid report");
    }
    const expiredDays = [...new Set(reports.filter((r) => r.day < oldest).map((r) => r.day))];
    if (expiredDays.length) return { expiredDays };
    for (const r of reports) {
      const k = await ctx.db.query("apiKeys").withIndex("keyId", (q) => q.eq("keyId", r.keyId)).unique();
      if (!k) throw new Error(`unknown usage key: ${r.keyId}`);
      const previous = await ctx.db.query("usageSessions").withIndex("session_key_day_kind", (q) => q.eq("sessionId", sessionId).eq("keyId", r.keyId).eq("day", r.day).eq("kind", r.kind)).unique();
      const delta = Math.max(0, r.count - (previous?.count ?? 0));
      if (!delta) continue;
      if (previous) await ctx.db.patch(previous._id, { count: r.count });
      else await ctx.db.insert("usageSessions", { sessionId, ...r });
      const row = await ctx.db.query("usageDaily").withIndex("key_day", (q) => q.eq("keyId", r.keyId).eq("day", r.day)).unique();
      const field = fields[r.kind];
      if (row) await ctx.db.patch(row._id, { [field]: row[field] + delta });
      else await ctx.db.insert("usageDaily", { keyId: r.keyId, userId: k.userId, day: r.day, requests: 0, wsMessages: 0, rejected: 0, [field]: delta });
    }
    return { expiredDays: [] };
  },
});

// Each run deletes at most 500 old deduplication records. Aggregates are never deleted.
export const pruneUsageSessions = internalMutation({
  args: {},
  handler: async (ctx) => {
    const oldest = oldestAcceptedDay(Date.now());
    const rows = await ctx.db.query("usageSessions").withIndex("day", (q) => q.lt("day", oldest)).take(500);
    for (const row of rows) await ctx.db.delete(row._id);
  },
});
