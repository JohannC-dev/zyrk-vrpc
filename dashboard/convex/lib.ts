import { getAuthUserId } from "@convex-dev/auth/server";
import type { QueryCtx, MutationCtx } from "./_generated/server";
import type { Doc } from "./_generated/dataModel";

export const DEFAULT_LIMITS = { rpm: 60, daily: 10_000, ws: 2, subs: 50 };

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
