import { getAuthUserId } from "@convex-dev/auth/server";
import type { QueryCtx, MutationCtx } from "./_generated/server";
import type { Doc } from "./_generated/dataModel";

export const DEFAULT_LIMITS = { ws: 2, subs: 50 };

// The HTTP API's one rate limit: requests per second per account (all its
// keys), with a burst of one second. Applied by the gateway
// (gateway/lib/gateway/rate_limit.ex, which checks this value in its tests).
// No daily quota.
export const RATE_LIMIT_PER_SECOND = 30;

/** An account's limits as shown and edited: the old `rpm`/`daily` left out. */
export function accountLimits(u: Doc<"users">): { ws: number; subs: number } {
  return { ws: u.limits?.ws ?? DEFAULT_LIMITS.ws, subs: u.limits?.subs ?? DEFAULT_LIMITS.subs };
}

export async function currentUser(ctx: QueryCtx | MutationCtx): Promise<Doc<"users"> | null> {
  const id = await getAuthUserId(ctx);
  return id ? await ctx.db.get(id) : null;
}

export async function requireActive(ctx: QueryCtx | MutationCtx): Promise<Doc<"users">> {
  const u = await currentUser(ctx);
  if (!u) throw new Error("unauthenticated");
  if (u.status !== "active") throw new Error("account_not_active");
  return u;
}

export async function requireAdmin(ctx: QueryCtx | MutationCtx): Promise<Doc<"users">> {
  const u = await requireActive(ctx);
  if (u.role !== "admin") throw new Error("forbidden");
  return u;
}

export async function bumpAuthVersion(ctx: MutationCtx) {
  const row = await ctx.db.query("authVersion").first();
  if (row) await ctx.db.patch(row._id, { version: row.version + 1 });
  else await ctx.db.insert("authVersion", { version: 1 });
}

export function adminEmails(): Set<string> {
  return new Set(
    (process.env.ADMIN_EMAILS ?? "")
      .split(",")
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean),
  );
}
