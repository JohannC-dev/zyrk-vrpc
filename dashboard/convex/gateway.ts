// Interface Phoenix <-> Convex : instantané des autorisations (lu toutes les
// ~15 s) et remontée agrégée de consommation (deltas ~1/min). Jamais par requête.
import { v } from "convex/values";
import { internalMutation, internalQuery } from "./_generated/server";
import { DEFAULT_LIMITS } from "./lib";

export const snapshot = internalQuery({
  args: {},
  handler: async (ctx) => {
    const day = new Date().toISOString().slice(0, 10);
    const keys = await ctx.db.query("apiKeys").withIndex("status", (q) => q.eq("status", "active")).collect();
    const out = [];
    for (const k of keys) {
      const u = await ctx.db.get(k.userId);
      if (!u) continue;
      const usage = await ctx.db.query("usageDaily").withIndex("key_day", (q) => q.eq("keyId", k.keyId).eq("day", day)).unique();
      out.push({
        keyId: k.keyId,
        hash: k.hash,
        status: k.status,
        accountStatus: u.status ?? "pending",
        limits: u.limits ?? DEFAULT_LIMITS,
        usageDay: day,
        usageToday: usage?.requests ?? 0,
      });
    }
    const version = (await ctx.db.query("authVersion").first())?.version ?? 0;
    return { version, keys: out };
  },
});

const report = v.object({ keyId: v.string(), day: v.string(), kind: v.string(), count: v.number() });

export const applyUsage = internalMutation({
  args: { reports: v.array(report) },
  handler: async (ctx, { reports }) => {
    for (const r of reports) {
      if (!/^\d{4}-\d{2}-\d{2}$/.test(r.day) || !Number.isInteger(r.count) || r.count < 0) continue;
      const k = await ctx.db.query("apiKeys").withIndex("keyId", (q) => q.eq("keyId", r.keyId)).unique();
      if (!k) continue;
      const row = await ctx.db.query("usageDaily").withIndex("key_day", (q) => q.eq("keyId", r.keyId).eq("day", r.day)).unique();
      const field = r.kind === "requests" ? "requests" : r.kind === "ws_messages" ? "wsMessages" : r.kind === "rejected" ? "rejected" : null;
      if (!field) continue;
      if (row) await ctx.db.patch(row._id, { [field]: row[field] + r.count });
      else
        await ctx.db.insert("usageDaily", {
          keyId: r.keyId, userId: k.userId, day: r.day, requests: 0, wsMessages: 0, rejected: 0, [field]: r.count,
        });
    }
  },
});
