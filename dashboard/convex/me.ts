import { query } from "./_generated/server";
import { RATE_LIMIT_PER_SECOND, accountLimits, currentUser } from "./lib";

export const get = query({
  args: {},
  handler: async (ctx) => {
    const u = await currentUser(ctx);
    if (!u) return null;
    return { email: u.email, role: u.role, status: u.status, limits: accountLimits(u), ratePerSecond: RATE_LIMIT_PER_SECOND };
  },
});
