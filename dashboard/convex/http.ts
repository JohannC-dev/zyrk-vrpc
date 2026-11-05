import { isUsageBatch } from "./usageProtocol";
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
    const sessionId = new URL(req.url).searchParams.get("sessionId") ?? "";
    if (!/^[A-Za-z0-9_-]{22}$/.test(sessionId)) return new Response("bad request", { status: 400 });
    return Response.json(await ctx.runQuery(internal.gateway.snapshot, { sessionId }));
  }),
});

http.route({
  path: "/gateway/usage",
  method: "POST",
  handler: httpAction(async (ctx, req) => {
    if (!authorized(req)) return new Response("unauthorized", { status: 401 });
    const maxBodyBytes = 32 * 1024;
    const reader = req.body?.getReader();
    const chunks: Uint8Array[] = [];
    let size = 0;
    if (reader) {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > maxBodyBytes) {
          await reader.cancel();
          return new Response("payload too large", { status: 413 });
        }
        chunks.push(value);
      }
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      bytes.set(chunk, offset);
      offset += chunk.byteLength;
    }
    let body: unknown;
    try { body = JSON.parse(new TextDecoder().decode(bytes)); } catch { return new Response("bad request", { status: 400 }); }
    if (!isUsageBatch(body)) return new Response("bad request", { status: 400 });
    const result = await ctx.runMutation(internal.gateway.applyUsage, body);
    if (result.expiredDays.length) return Response.json(result, { status: 410 });
    return Response.json({ ok: true });
  }),
});

export default http;
