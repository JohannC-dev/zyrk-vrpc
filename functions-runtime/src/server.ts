import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { Engine } from "./engine.js";
import { json, name } from "@johannc-dev/zyrk/contracts";
import { ExecutionError, fault, launch, limits } from "./protocol.js";
import type { Job } from "./store.js";

function summary(job: Job) {
  return {
    id: job.id,
    program: job.program,
    version: job.version,
    function: job.function,
    status: job.status,
    attempt: job.attempt,
    createdAt: job.createdAt,
    usage: job.usage,
  };
}
async function body(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    size += buffer.length;
    if (size > limits.bundleBytes * 2) {
      request.resume();
      throw fault("limit", "request_too_large");
    }
    chunks.push(buffer);
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}
export function createApi(engine: Engine, token: string) {
  if (Buffer.byteLength(token) < 32)
    throw new Error("FUNCTIONS_TOKEN must contain at least 32 bytes");
  const expected = Buffer.from(`Bearer ${token}`);
  const server = createServer(async (request, response) => {
    response.setHeader("content-type", "application/json");
    response.setHeader("cache-control", "no-store");
    const reply = (status: number, value: unknown) => {
      if (!response.writableEnded) {
        response.writeHead(status);
        response.end(JSON.stringify(value));
      }
    };
    try {
      const url = new URL(request.url ?? "/", "http://runtime");
      if (url.pathname === "/health/live")
        return reply(200, { status: "alive" });
      const supplied = Buffer.from(request.headers.authorization ?? "");
      if (
        supplied.length !== expected.length ||
        !timingSafeEqual(supplied, expected)
      )
        return reply(401, { error: "unauthorized" });
      const account = z
        .string()
        .regex(/^[A-Za-z0-9_-]{1,128}$/)
        .parse(request.headers["x-functions-account"]);
      await engine.authorize(account);
      const path = url.pathname.split("/").filter(Boolean);
      if (path[0] !== "v1") return reply(404, { error: "not_found" });
      const method = request.method;
      if (path[1] === "events" && method === "GET" && path.length === 2) {
        const cursor = url.searchParams.has("after_seq")
          ? z.coerce
              .number()
              .int()
              .nonnegative()
              .safe()
              .parse(url.searchParams.get("after_seq"))
          : undefined;
        return reply(200, engine.store.stream(account, cursor));
      }
      if (path[1] === "measurements" && method === "GET" && path.length === 2)
        return reply(200, engine.store.measurements(account));
      if (path[1] === "programs") {
        if (path.length === 2 && method === "GET")
          return reply(
            200,
            engine.store.programs(account).map((p) => ({
              name: p.name,
              version: p.version,
              stateVersion: p.stateVersion,
              paused: p.paused,
            })),
          );
        const program = name.parse(path[2]);
        if (path.length === 3 && method === "PUT") {
          const payload = z
            .object({ code: z.string(), force: z.boolean().default(false) })
            .strict()
            .parse(await body(request));
          return reply(
            200,
            await engine.deploy(account, program, payload.code, payload.force),
          );
        }
        const stored = engine.store.program(account, program);
        if (!stored) return reply(404, { error: "program_not_found" });
        if (path.length === 3 && method === "GET")
          return reply(200, {
            name: stored.name,
            version: stored.version,
            stateVersion: stored.stateVersion,
            paused: stored.paused,
            manifest: engine.store.version(account, program, stored.version)
              .manifest,
            subscriptions: engine.store.subscriptions(account, program),
          });
        if (path[3] === "invoke" && path.length === 4 && method === "POST") {
          const payload = launch
            .extend({ requestId: z.string().min(1).max(128) })
            .strict()
            .parse(await body(request));
          const { requestId, ...invocation } = payload;
          return reply(
            202,
            summary(engine.launch(account, program, invocation, requestId)),
          );
        }
        if (path[3] === "executions" && path.length === 4 && method === "GET")
          return reply(200, engine.store.jobs(account, program).map(summary));
        if (path[3] === "pause" && path.length === 4 && method === "POST") {
          const payload = z
            .object({ paused: z.boolean() })
            .strict()
            .parse(await body(request));
          if (engine.deploying.has(engine.key(account, program)))
            throw fault("program", "deployment_in_progress");
          engine.store.putProgram({ ...stored, paused: payload.paused });
          return reply(200, { paused: payload.paused });
        }
      }
      if (path[1] === "executions" && path[2]) {
        const id = z
          .string()
          .regex(/^[A-Za-z0-9:-]{1,100}$/)
          .parse(path[2]);
        engine.store.expire();
        const job = engine.store.job(account, id);
        if (!job) return reply(404, { error: "execution_not_found" });
        if (path.length === 3 && method === "GET")
          return reply(200, json.parse(job));
        if (path.length === 4 && path[3] === "cancel" && method === "POST") {
          engine.cancel(account, id);
          return reply(200, { ok: true });
        }
        if (path.length === 4 && path[3] === "ack" && method === "POST") {
          engine.acknowledge(account, id);
          return reply(200, { ok: true });
        }
      }
      reply(404, { error: "not_found" });
    } catch (error) {
      sendError(response, error);
    }
  });
  server.requestTimeout = 15000;
  server.maxConnections = 64;
  server.headersTimeout = 10000;
  return server;
}
function sendError(response: ServerResponse, error: unknown): void {
  if (response.writableEnded) return;
  let status = 500;
  let payload: unknown = { error: "internal_error" };
  if (error instanceof ExecutionError) {
    status =
      error.detail.kind === "permission"
        ? 403
        : error.detail.kind === "limit"
          ? 429
          : error.detail.kind === "infrastructure"
            ? 503
            : 400;
    payload = { error: error.detail };
  } else if (error instanceof z.ZodError || error instanceof SyntaxError) {
    status = 400;
    payload = { error: "invalid_request" };
  } else
    process.stderr.write(
      JSON.stringify({ event: "api_error", message: String(error) }) + "\n",
    );
  response.writeHead(status);
  response.end(JSON.stringify(payload));
}
