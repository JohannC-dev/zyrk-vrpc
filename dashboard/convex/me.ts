import { query } from "./_generated/server";
import { DEFAULT_LIMITS, currentUser } from "./lib";

export const get = query({
  args: {},
  handler: async (ctx) => {
    const u = await currentUser(ctx);
    if (!u) return null;
    return { email: u.email, role: u.role, status: u.status, limits: u.limits ?? DEFAULT_LIMITS };
  },
});
