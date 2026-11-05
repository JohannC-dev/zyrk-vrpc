import { v } from "convex/values";
import { action, internalMutation, mutation, query } from "./_generated/server";
import { internal } from "./_generated/api";
import { bumpAuthVersion, requireActive } from "./lib";
import { generateKey, keyPreview } from "./keyformat";

const MAX_ACTIVE_KEYS = 5;

export const mine = query({
  args: {},
  handler: async (ctx) => {
    const u = await requireActive(ctx);
    const keys = await ctx.db.query("apiKeys").withIndex("userId", (q) => q.eq("userId", u._id)).collect();
    // Jamais le hash ni la clé : identifiant public et métadonnées seulement.
    return keys.map((k) => ({
      keyId: k.keyId,
      label: k.label,
      status: k.status,
      createdAt: k.createdAt,
      revokedAt: k.revokedAt,
      preview: keyPreview(k.keyId),
    }));
  },
});

/** Crée une clé : la valeur brute est renvoyée une seule fois, seul son hash est stocké. */
export const create = action({
  args: { label: v.string() },
  handler: async (ctx, { label }): Promise<{ key: string; keyId: string }> => {
    const g = await generateKey();
    await ctx.runMutation(internal.keys.insert, { label: label.slice(0, 64), keyId: g.keyId, hash: g.hash });
    return { key: g.key, keyId: g.keyId };
  },
});

export const insert = internalMutation({
  args: { label: v.string(), keyId: v.string(), hash: v.string() },
  handler: async (ctx, a) => {
    const u = await requireActive(ctx);
    const active = (await ctx.db.query("apiKeys").withIndex("userId", (q) => q.eq("userId", u._id)).collect()).filter(
      (k) => k.status === "active",
    );
    if (active.length >= MAX_ACTIVE_KEYS) throw new Error("too_many_keys");
    await ctx.db.insert("apiKeys", { userId: u._id, keyId: a.keyId, hash: a.hash, label: a.label, status: "active", createdAt: Date.now() });
    await bumpAuthVersion(ctx);
  },
});

export const revoke = mutation({
  args: { keyId: v.string() },
  handler: async (ctx, { keyId }) => {
    const u = await requireActive(ctx);
    const k = await ctx.db.query("apiKeys").withIndex("keyId", (q) => q.eq("keyId", keyId)).unique();
    if (!k || k.userId !== u._id) throw new Error("not_found");
    if (k.status === "revoked") return;
    await ctx.db.patch(k._id, { status: "revoked", revokedAt: Date.now() });
    await bumpAuthVersion(ctx);
  },
});
