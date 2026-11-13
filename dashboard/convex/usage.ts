import { v } from "convex/values";
import { query } from "./_generated/server";
import { RATE_LIMIT_PER_SECOND, accountLimits, requireActive, requireAdmin } from "./lib";

export const mine = query({
  args: { days: v.optional(v.number()) },
  handler: async (ctx, { days }) => {
    const u = await requireActive(ctx);
    const since = new Date(Date.now() - (days ?? 30) * 86_400_000).toISOString().slice(0, 10);
    const rows = await ctx.db
      .query("usageDaily")
      .withIndex("user_day", (q) => q.eq("userId", u._id).gte("day", since))
      .collect();
    return { limits: accountLimits(u), ratePerSecond: RATE_LIMIT_PER_SECOND, rows: rows.map(({ keyId, day, requests, wsMessages, rejected }) => ({ keyId, day, requests, wsMessages, rejected })) };
  },
});

export const byUser = query({
  args: { userId: v.id("users") },
  handler: async (ctx, { userId }) => {
    await requireAdmin(ctx);
    const since = new Date(Date.now() - 30 * 86_400_000).toISOString().slice(0, 10);
    return await ctx.db.query("usageDaily").withIndex("user_day", (q) => q.eq("userId", userId).gte("day", since)).collect();
  },
});
