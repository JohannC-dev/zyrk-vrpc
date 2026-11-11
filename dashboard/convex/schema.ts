// Convex : comptes, clés (hash + copie chiffrée), limites et consommation agrégée.
// AUCUNE donnée de marché (transaction, token, trade, événement) ici.
import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";
import { encryptedKey } from "./keycrypto";

export const accountStatus = v.union(
  v.literal("pending"),
  v.literal("active"),
  v.literal("refused"),
  v.literal("suspended"),
);

// Per account (`users.limits`): `daily` is the account's quota over all its
// keys, revoked ones included (convex/gateway.ts, accountUsageToday); `rpm`
// is per key.
export const limits = v.object({
  rpm: v.number(),
  daily: v.number(),
  ws: v.number(),
  subs: v.number(),
});

export default defineSchema({
  // Comptes et sessions d'auth vivent dans les composants Convex Auth v2 ;
  // cette table est le profil applicatif (rôle, statut, limites).
  users: defineTable({
    googleId: v.string(),
    email: v.string(),
    name: v.optional(v.string()),
    image: v.optional(v.string()),
    role: v.union(v.literal("user"), v.literal("admin")),
    status: accountStatus,
    lastSignInAt: v.optional(v.number()),
    limits: v.optional(limits),
    functionsEnabled: v.optional(v.boolean()),
    reviewedBy: v.optional(v.id("users")),
    reviewedAt: v.optional(v.number()),
  })
    .index("email", ["email"])
    .index("status", ["status"]),
  apiKeys: defineTable({
    userId: v.id("users"),
    keyId: v.string(),
    // sha256 hex de la clé complète ; la clé brute n'est jamais stockée en clair.
    hash: v.string(),
    // Copie chiffrée (keycrypto.ts), absente pour les clés d'avant la copie ou
    // si API_KEY_ENCRYPTION_KEY manquait. Ni elle ni le hash ne sortent vers le client.
    encrypted: v.optional(encryptedKey),
    label: v.string(),
    status: v.union(v.literal("active"), v.literal("revoked")),
    createdAt: v.number(),
    revokedAt: v.optional(v.number()),
  })
    .index("userId", ["userId"])
    .index("keyId", ["keyId"])
    .index("status", ["status"]),
  usageDaily: defineTable({
    keyId: v.string(),
    userId: v.id("users"),
    day: v.string(),
    requests: v.number(),
    wsMessages: v.number(),
    rejected: v.number(),
  })
    .index("key_day", ["keyId", "day"])
    .index("user_day", ["userId", "day"])
    .index("day", ["day"]),
  usageSessions: defineTable({
    sessionId: v.string(), keyId: v.string(), day: v.string(),
    kind: v.union(v.literal("requests"), v.literal("ws_messages"), v.literal("rejected")),
    count: v.number(),
  }).index("session_key_day_kind", ["sessionId", "keyId", "day", "kind"])
    .index("day", ["day"]),
  // Version du jeu de clés : incrémentée à chaque changement d'autorisation.
  authVersion: defineTable({ version: v.number() }),
});
