import { v } from "convex/values";
import { mutation, query } from "./_generated/server";
import { accountStatus } from "./schema";
import { accountLimits, bumpAuthVersion, requireAdmin } from "./lib";

export const users = query({
  args: {},
  handler: async (ctx) => {
    await requireAdmin(ctx);
    const rows = await ctx.db.query("users").collect();
    return rows.map((u) => ({
      id: u._id,
      email: u.email,
      name: u.name,
      role: u.role,
      status: u.status,
      limits: accountLimits(u),
      functionsEnabled: u.functionsEnabled ?? false,
      createdAt: u._creationTime,
      reviewedAt: u.reviewedAt,
    }));
  },
});

/** Approuver (active), refuser, suspendre ou réactiver un compte. */
export const setStatus = mutation({
  args: { userId: v.id("users"), status: accountStatus },
  handler: async (ctx, { userId, status }) => {
    const admin = await requireAdmin(ctx);
    if (admin._id === userId && status !== "active") throw new Error("cannot_change_own_status");
    await ctx.db.patch(userId, { status, reviewedBy: admin._id, reviewedAt: Date.now() });
    await bumpAuthVersion(ctx);
  },
});

// WebSocket limits only: the HTTP rate limit is the same for every account
// (RATE_LIMIT_PER_SECOND) and there is no daily quota. Saving drops the old
// `rpm`/`daily` of the document.
export const setLimits = mutation({
  // `rpm`/`daily` still accepted (and ignored) from an admin page older than
  // this Convex, for the minutes the two are not deployed together.
  args: {
    userId: v.id("users"),
    limits: v.object({ ws: v.number(), subs: v.number(), rpm: v.optional(v.number()), daily: v.optional(v.number()) }),
  },
  handler: async (ctx, { userId, limits: l }) => {
    await requireAdmin(ctx);
    for (const n of [l.ws, l.subs]) {
      if (!Number.isInteger(n) || n < 0 || n > 10_000_000) throw new Error("invalid_limit");
    }
    await ctx.db.patch(userId, { limits: { ws: l.ws, subs: l.subs } });
    await bumpAuthVersion(ctx);
  },
});

export const setFunctionsEnabled = mutation({
  args: { userId: v.id("users"), enabled: v.boolean() },
  handler: async (ctx, { userId, enabled }) => {
    await requireAdmin(ctx);
    await ctx.db.patch(userId, { functionsEnabled: enabled });
    await bumpAuthVersion(ctx);
  },
});

/** Au plus autant d'identifiants par appel (page « Fonctions » : comptes listés, sandboxes, échecs, incidents). */
export const MAX_EMAIL_IDS = 300;

/**
 * E-mails des comptes affichés sur la page « Fonctions » : ne lit (et ne
 * s'abonne qu') aux profils demandés, pas à toute la table. Un identifiant
 * inconnu ou invalide est ignoré.
 */
export const emails = query({
  args: { ids: v.array(v.string()) },
  handler: async (ctx, { ids }) => {
    await requireAdmin(ctx);
    if (ids.length > MAX_EMAIL_IDS) throw new Error("too_many_ids");
    const out: Record<string, string> = {};
    for (const raw of new Set(ids)) {
      const id = ctx.db.normalizeId("users", raw);
      const user = id ? await ctx.db.get(id) : null;
      if (user) out[raw] = user.email;
    }
    return out;
  },
});
