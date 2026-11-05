import { httpRouter } from "convex/server";
import { httpAction } from "./_generated/server";
import { internal } from "./_generated/api";

const http = httpRouter();
// Routes d'auth servies par les composants (/auth, /oauth/google).

function authorized(req: Request): boolean {
  const secret = process.env.GATEWAY_SYNC_SECRET ?? "";
  const got = req.headers.get("authorization") ?? "";
  const want = `Bearer ${secret}`;
  if (secret.length < 32 || got.length !== want.length) return false;
  let d = 0;
  for (let i = 0; i < want.length; i++) d |= got.charCodeAt(i) ^ want.charCodeAt(i);
  return d === 0;
}

http.route({
  path: "/gateway/keys",
  method: "GET",
  handler: httpAction(async (ctx, req) => {
    if (!authorized(req)) return new Response("unauthorized", { status: 401 });
    return Response.json(await ctx.runQuery(internal.gateway.snapshot, {}));
  }),
});

http.route({
  path: "/gateway/usage",
  method: "POST",
  handler: httpAction(async (ctx, req) => {
    if (!authorized(req)) return new Response("unauthorized", { status: 401 });
    const body = (await req.json()) as { reports?: unknown };
    if (!Array.isArray(body.reports) || body.reports.length > 50_000) return new Response("bad request", { status: 400 });
    await ctx.runMutation(internal.gateway.applyUsage, { reports: body.reports as never });
    return Response.json({ ok: true });
  }),
});

export default http;
