/** The HTTP client against a fake gateway that speaks the v1 routes. */
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import {
  ApiError,
  ExecutionEnded,
  ExecutionFailed,
  FunctionsClient,
  WaitTimeout,
} from "../dist/client.js";

interface Seen {
  method: string;
  path: string;
  auth: string | undefined;
  body: unknown;
}
const seen: Seen[] = [];
/** Execution records by id; `polls` counts GETs to make states advance. */
const jobs = new Map<string, (polls: number) => unknown>();
const polls = new Map<string, number>();
let server: Server;
let client: FunctionsClient;

const base = (id: string, extra: object) => ({
  id,
  program: "p",
  version: "v",
  workflow: "wf",
  function: "f",
  createdAt: 1,
  attempt: 1,
  usage: { cpuMs: 1, wallMs: 2, readBytes: 3, hostOps: 4, peakHeapBytes: 5 },
  ...extra,
});

const read = async (req: IncomingMessage) => {
  let text = "";
  for await (const chunk of req) text += chunk;
  return text ? JSON.parse(text) : undefined;
};

before(async () => {
  server = createServer(async (req, res) => {
    const url = new URL(req.url!, "http://x");
    const body = await read(req);
    seen.push({
      method: req.method!,
      path: url.pathname + url.search,
      auth: req.headers.authorization,
      body,
    });
    const send = (status: number, value: unknown) => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify(value));
    };
    const path = url.pathname.replace(/^\/v1\/functions\//, "");
    const exec = /^executions\/([^/]+)$/.exec(path);
    if (exec) {
      const id = decodeURIComponent(exec[1]!);
      const make = jobs.get(id);
      if (!make) return send(404, { error: "execution_not_found" });
      const n = (polls.get(id) ?? 0) + 1;
      polls.set(id, n);
      return send(200, make(n));
    }
    if (req.method === "PUT" && path === "programs/p")
      return send(200, { version: "abc" });
    if (req.method === "PUT" && path === "programs/old")
      return send(400, {
        error: {
          kind: "program",
          code: "sdk_version_unsupported",
          message: "Rebuild with SDK 0.2",
        },
      });
    if (req.method === "POST" && path === "programs/p/invoke")
      return send(202, { id: "e1", status: "queued" });
    if (req.method === "GET" && path === "programs")
      return send(200, [
        { name: "p", version: "v", stateVersion: 0, paused: false },
      ]);
    if (req.method === "DELETE" && path === "programs/p")
      return send(200, {
        deleted: true,
        program: "p",
        removed: {
          versions: 2,
          stateKeys: 3,
          subscriptions: 1,
          executions: 4,
          cancelledExecutions: 1,
          replays: 0,
          cancelledReplays: 0,
          streamEvents: 9,
        },
      });
    if (req.method === "DELETE" && path === "programs/gone")
      return send(404, { error: "program_not_found" });
    if (req.method === "GET" && path === "events")
      return send(200, { items: [] });
    if (req.method === "GET" && path === "measurements")
      return send(200, { days: [] });
    if (req.method === "POST" && path === "executions/e1/ack")
      return send(200, { ok: true });
    if (path === "limited")
      return send(429, {
        error: { kind: "limit", code: "service_capacity", message: "full" },
      });
    if (path === "plain") return send(403, { error: "functions_disabled" });
    return send(404, { error: "not_found" });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as AddressInfo;
  client = new FunctionsClient({
    url: `http://127.0.0.1:${port}/`,
    apiKey: "thk_test",
  });
});
after(() => server.close());

test("deploy sends the bundle with the key, under /v1/functions", async () => {
  assert.deepEqual(await client.deploy("p", "var __app;"), { version: "abc" });
  const last = seen.at(-1)!;
  assert.equal(last.method, "PUT");
  assert.equal(last.path, "/v1/functions/programs/p");
  assert.equal(last.auth, "Bearer thk_test");
  assert.deepEqual(last.body, { code: "var __app;", force: false });
});

test("a refused deploy surfaces the stable code", async () => {
  await assert.rejects(
    client.deploy("old", "x", { force: true }),
    (e: unknown) => {
      assert.ok(e instanceof ApiError);
      assert.equal(e.status, 400);
      assert.equal(e.code, "sdk_version_unsupported");
      assert.equal(e.failure?.kind, "program");
      return true;
    },
  );
});

test("start sends a requestId and returns the id", async () => {
  assert.equal(
    await client.start("p", { function: "f", args: { a: 1 } }),
    "e1",
  );
  const body = seen.at(-1)!.body as Record<string, unknown>;
  assert.equal(body.function, "f");
  assert.deepEqual(body.args, { a: 1 });
  assert.equal(typeof body.requestId, "string");
  await client.start("p", { function: "f", args: null, requestId: "fixed" });
  assert.equal(
    (seen.at(-1)!.body as Record<string, unknown>).requestId,
    "fixed",
  );
});

test("wait polls, follows continuations and returns the result", async () => {
  jobs.set("w1", (n) =>
    n < 2
      ? base("w1", { status: "running" })
      : base("w1", { status: "continued", nextExecutionId: "w2" }),
  );
  jobs.set("w2", (n) =>
    n < 2
      ? base("w2", { status: "queued" })
      : base("w2", { status: "succeeded", result: { pnl: 1 } }),
  );
  assert.deepEqual(await client.wait("w1", { pollMs: 5 }), { pnl: 1 });
});

test("wait fails with ExecutionFailed, ExecutionEnded or WaitTimeout", async () => {
  jobs.set("f1", () =>
    base("f1", {
      status: "failed",
      error: { kind: "limit", code: "cpu_limit", message: "10 s" },
    }),
  );
  await assert.rejects(
    client.wait("f1"),
    (e: unknown) =>
      e instanceof ExecutionFailed && e.failure.code === "cpu_limit",
  );
  jobs.set("c1", () => base("c1", { status: "cancelled" }));
  await assert.rejects(
    client.wait("c1"),
    (e: unknown) => e instanceof ExecutionEnded && e.status === "cancelled",
  );
  jobs.set("slow", () => base("slow", { status: "running" }));
  await assert.rejects(
    client.wait("slow", { pollMs: 5, timeoutMs: 30 }),
    (e: unknown) => e instanceof WaitTimeout,
  );
});

test("execution returns usage, history read time included", async () => {
  jobs.set("u1", () =>
    base("u1", {
      status: "succeeded",
      result: 1,
      usage: { cpuMs: 150, readMs: 4200, readBytes: 3 },
    }),
  );
  const job = await client.execution("u1");
  assert.deepEqual(job.usage, { cpuMs: 150, readMs: 4200, readBytes: 3 });
});

test("result reports the end of the chain under the asked id", async () => {
  jobs.set("r1", () =>
    base("r1", { status: "continued", nextExecutionId: "r2" }),
  );
  jobs.set("r2", () =>
    base("r2", {
      status: "failed",
      error: { kind: "program", code: "uncaught", message: "boom" },
    }),
  );
  assert.deepEqual(await client.result("r1"), {
    id: "r1",
    status: "failed",
    error: { kind: "program", code: "uncaught", message: "boom" },
  });
});

test("waitAll returns every result in order, partial at timeout", async () => {
  jobs.set("g1", () => base("g1", { status: "succeeded", result: 1 }));
  jobs.set("g2", (n) =>
    n < 3
      ? base("g2", { status: "running" })
      : base("g2", {
          status: "failed",
          error: { kind: "program", code: "x", message: "" },
        }),
  );
  jobs.set("g3", () => base("g3", { status: "running" }));
  const done = await client.waitAll(["g2", "g1"], { pollMs: 5 });
  assert.deepEqual(
    done.map((r) => r.status),
    ["failed", "succeeded"],
  );
  const partial = await client.waitAll(["g1", "g3"], {
    pollMs: 5,
    timeoutMs: 30,
  });
  assert.deepEqual(partial, [
    { id: "g1", status: "succeeded", result: 1 },
    { id: "g3", status: "running" },
  ]);
});

test("other routes: programs, events, measurements, ack", async () => {
  assert.deepEqual(await client.programs(), [
    { name: "p", version: "v", stateVersion: 0, paused: false },
  ]);
  await client.events(42);
  assert.equal(seen.at(-1)!.path, "/v1/functions/events?after_seq=42");
  assert.deepEqual(await client.measurements(), { days: [] });
  assert.deepEqual(await client.acknowledge("e1"), { ok: true });
});

test("error bodies map to ApiError codes", async () => {
  await assert.rejects(
    client.request("GET", "limited"),
    (e: unknown) =>
      e instanceof ApiError &&
      e.status === 429 &&
      e.code === "service_capacity",
  );
  await assert.rejects(
    client.request("GET", "plain"),
    (e: unknown) => e instanceof ApiError && e.code === "functions_disabled",
  );
  await assert.rejects(
    client.execution("missing"),
    (e: unknown) => e instanceof ApiError && e.code === "execution_not_found",
  );
});

test("an aborted call rejects with the abort reason", async () => {
  jobs.set("never", () => base("never", { status: "running" }));
  const controller = new AbortController();
  const pending = client.wait("never", {
    pollMs: 5,
    signal: controller.signal,
  });
  setTimeout(() => controller.abort(new Error("stop")), 20);
  await assert.rejects(pending, /stop/);
});

test("delete removes a program and reports what went", async () => {
  const removed = await client.delete("p");
  assert.equal(removed.program, "p");
  assert.equal(removed.removed.executions, 4);
  assert.equal(removed.removed.cancelledExecutions, 1);
  const last = seen.at(-1)!;
  assert.equal(last.method, "DELETE");
  assert.equal(last.path, "/v1/functions/programs/p");
  assert.equal(last.body, undefined);
  await assert.rejects(client.delete("gone"), (e: unknown) => {
    assert.ok(e instanceof ApiError);
    assert.equal(e.status, 404);
    assert.equal(e.code, "program_not_found");
    return true;
  });
});
