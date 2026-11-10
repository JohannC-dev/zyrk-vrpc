// Interface Phoenix <-> Convex : instantané des autorisations (abonnement
// réactif via WebSocket, ou lecture HTTP en mode secours) et remontée des
// compteurs cumulatifs (~1/h). Jamais par requête client.
import { v } from "convex/values";
import { internalMutation, internalQuery, query, QueryCtx } from "./_generated/server";
import type { Id } from "./_generated/dataModel";
import { isValidUsageDay, oldestAcceptedDay } from "./usageProtocol";
import { DEFAULT_LIMITS } from "./lib";
import { GATEWAY_JWT_ISSUER, GATEWAY_JWT_SUBJECT } from "./gatewayAuth";

const SESSION_ID = /^[A-Za-z0-9_-]{22}$/;

export const snapshot = internalQuery({
  args: { sessionId: v.string() },
  handler: (ctx, { sessionId }) => buildSnapshot(ctx, sessionId, new Date().toISOString().slice(0, 10)),
});

// Abonnement de la gateway. Public au sens Convex (le protocole de synchro
// n'accepte que des fonctions publiques, même en admin), mais réservé à
// l'identité JWT signée par la gateway : toute autre identité est refusée.
export const subscription = query({
  args: { sessionId: v.string(), day: v.string() },
  handler: async (ctx, { sessionId, day }) => {
    const identity = await ctx.auth.getUserIdentity();
    if (identity?.tokenIdentifier !== `${GATEWAY_JWT_ISSUER}|${GATEWAY_JWT_SUBJECT}`) throw new Error("unauthorized");
    if (!SESSION_ID.test(sessionId)) throw new Error("invalid session");
    if (!isValidUsageDay(day)) throw new Error("invalid day");
    return buildSnapshot(ctx, sessionId, day);
  },
});

// The daily quota is the account's: `accountUsageToday` sums the day's
// requests of all its keys, revoked ones included (revoking or regenerating
// a key never resets it); `accountUsageSessionToday` is the share this
// gateway session reported, which the gateway counts locally instead.
async function accountUsage(ctx: QueryCtx, userId: Id<"users">, sessionId: string, day: string) {
  const rows = await ctx.db.query("usageDaily").withIndex("user_day", (q) => q.eq("userId", userId).eq("day", day)).collect();
  const keys = await ctx.db.query("apiKeys").withIndex("userId", (q) => q.eq("userId", userId)).collect();
  let session = 0;
  for (const k of keys) {
    const own = await ctx.db.query("usageSessions").withIndex("session_key_day_kind", (q) => q.eq("sessionId", sessionId).eq("keyId", k.keyId).eq("day", day).eq("kind", "requests")).unique();
    session += own?.count ?? 0;
  }
  return { today: rows.reduce((n, r) => n + r.requests, 0), session };
}

async function buildSnapshot(ctx: QueryCtx, sessionId: string, day: string) {
  const keys = await ctx.db.query("apiKeys").withIndex("status", (q) => q.eq("status", "active")).collect();
  const out = [];
  const accounts = new Map<Id<"users">, { today: number; session: number }>();
  for (const k of keys) {
    const u = await ctx.db.get(k.userId);
    if (!u || u.status !== "active") continue;
    let account = accounts.get(u._id);
    if (!account) {
      account = await accountUsage(ctx, u._id, sessionId, day);
      accounts.set(u._id, account);
    }
    const usage = await ctx.db.query("usageDaily").withIndex("key_day", (q) => q.eq("keyId", k.keyId).eq("day", day)).unique();
    const own = await ctx.db.query("usageSessions").withIndex("session_key_day_kind", (q) => q.eq("sessionId", sessionId).eq("keyId", k.keyId).eq("day", day).eq("kind", "requests")).unique();
    out.push({
      keyId: k.keyId,
      accountId: u._id,
      functionsEnabled: u.functionsEnabled ?? false,
      hash: k.hash,
      status: k.status,
      accountStatus: u.status,
      limits: u.limits ?? DEFAULT_LIMITS,
      usageDay: day,
      usageToday: usage?.requests ?? 0,
      usageSessionToday: own?.count ?? 0,
      accountUsageToday: account.today,
      accountUsageSessionToday: account.session,
    });
  }
  const version = (await ctx.db.query("authVersion").first())?.version ?? 0;
  return { version, keys: out };
}

export const usageKind = v.union(v.literal("requests"), v.literal("ws_messages"), v.literal("rejected"));
const report = v.object({ keyId: v.string(), day: v.string(), kind: usageKind, count: v.number() });
const fields = { requests: "requests", ws_messages: "wsMessages", rejected: "rejected" } as const;

export const applyUsage = internalMutation({
  args: { sessionId: v.string(), reports: v.array(report) },
  handler: async (ctx, { sessionId, reports }) => {
    if (reports.length > 100 || !SESSION_ID.test(sessionId)) throw new Error("invalid batch");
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
