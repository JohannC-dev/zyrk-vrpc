import { v } from "convex/values";
import { action, internalMutation, internalQuery, mutation, query } from "./_generated/server";
import type { MutationCtx, QueryCtx } from "./_generated/server";
import type { Doc } from "./_generated/dataModel";
import { internal } from "./_generated/api";
import { bumpAuthVersion, currentUser, requireActive } from "./lib";
import { generateKey, keyPreview } from "./keyformat";
import { decryptKey, encryptedKey, encryptionConfigured, encryptionSecret, maybeEncrypt } from "./keycrypto";

const MAX_ACTIVE_KEYS = 5;

type Fresh = { key: string; keyId: string; copyable: boolean };

export const mine = query({
  args: {},
  handler: async (ctx) => {
    const u = await requireActive(ctx);
    const keys = await ctx.db.query("apiKeys").withIndex("userId", (q) => q.eq("userId", u._id)).collect();
    // Jamais le hash, le chiffré ni la clé : identifiant public et métadonnées seulement.
    return keys.map((k) => ({
      keyId: k.keyId,
      label: k.label,
      status: k.status,
      createdAt: k.createdAt,
      revokedAt: k.revokedAt,
      preview: keyPreview(k.keyId),
      copyable: k.encrypted !== undefined,
    }));
  },
});

/** Vrai si API_KEY_ENCRYPTION_KEY est posée et valide (sinon : pas de copie ultérieure). */
export const copyEnabled = query({
  args: {},
  handler: async (ctx) => {
    const u = await currentUser(ctx);
    if (!u || u.status !== "active") return false;
    return encryptionConfigured();
  },
});

/** Crée une clé : renvoyée en clair une fois ; stockée en hash, plus une copie chiffrée si possible. */
export const create = action({
  args: { label: v.string() },
  handler: async (ctx, { label }): Promise<Fresh> => {
    const g = await generateKey();
    const encrypted = await maybeEncrypt(g.keyId, g.key);
    await ctx.runMutation(internal.keys.insert, { label: label.slice(0, 64), keyId: g.keyId, hash: g.hash, encrypted });
    return { key: g.key, keyId: g.keyId, copyable: encrypted !== undefined };
  },
});

export const insert = internalMutation({
  args: { label: v.string(), keyId: v.string(), hash: v.string(), encrypted: v.optional(encryptedKey) },
  handler: async (ctx, a) => {
    const u = await requireActive(ctx);
    const active = (await ctx.db.query("apiKeys").withIndex("userId", (q) => q.eq("userId", u._id)).collect()).filter(
      (k) => k.status === "active",
    );
    if (active.length >= MAX_ACTIVE_KEYS) throw new Error("too_many_keys");
    await ctx.db.insert("apiKeys", { userId: u._id, keyId: a.keyId, hash: a.hash, encrypted: a.encrypted, label: a.label, status: "active", createdAt: Date.now() });
    await bumpAuthVersion(ctx);
  },
});

/** Clé active du compte connecté (actif), sinon not_found : jamais celle d'un autre compte, admin compris. */
async function ownActiveKey(ctx: QueryCtx | MutationCtx, keyId: string): Promise<Doc<"apiKeys">> {
  const u = await requireActive(ctx);
  const k = await ctx.db.query("apiKeys").withIndex("keyId", (q) => q.eq("keyId", keyId)).unique();
  if (!k || k.userId !== u._id || k.status !== "active") throw new Error("not_found");
  return k;
}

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

/** Renvoie la clé en clair à son propriétaire, si elle est active et a une copie chiffrée. */
export const reveal = action({
  args: { keyId: v.string() },
  handler: async (ctx, { keyId }): Promise<{ key: string }> => {
    const encrypted = await ctx.runQuery(internal.keys.encryptedOf, { keyId });
    if (!encrypted) throw new Error("copy_unavailable");
    const secret = await encryptionSecret(encrypted.v);
    const key = secret && (await decryptKey(secret, keyId, encrypted));
    if (!key) throw new Error("copy_unavailable");
    return { key };
  },
});

export const encryptedOf = internalQuery({
  args: { keyId: v.string() },
  handler: async (ctx, { keyId }) => (await ownActiveKey(ctx, keyId)).encrypted ?? null,
});

/** Remplace une clé active par une nouvelle sous le même nom ; l'ancienne est révoquée. */
export const regenerate = action({
  args: { keyId: v.string() },
  handler: async (ctx, { keyId }): Promise<Fresh> => {
    const g = await generateKey();
    const encrypted = await maybeEncrypt(g.keyId, g.key);
    await ctx.runMutation(internal.keys.replace, { oldKeyId: keyId, keyId: g.keyId, hash: g.hash, encrypted });
    return { key: g.key, keyId: g.keyId, copyable: encrypted !== undefined };
  },
});

export const replace = internalMutation({
  args: { oldKeyId: v.string(), keyId: v.string(), hash: v.string(), encrypted: v.optional(encryptedKey) },
  handler: async (ctx, a) => {
    const old = await ownActiveKey(ctx, a.oldKeyId);
    const now = Date.now();
    await ctx.db.patch(old._id, { status: "revoked", revokedAt: now });
    await ctx.db.insert("apiKeys", { userId: old.userId, keyId: a.keyId, hash: a.hash, encrypted: a.encrypted, label: old.label, status: "active", createdAt: now });
    await bumpAuthVersion(ctx);
  },
});
