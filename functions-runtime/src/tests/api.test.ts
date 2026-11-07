import { test } from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { createApi } from "../server.js";
import { Store } from "../store.js";
import { Engine } from "../engine.js";
import { buildProgram } from "@johannc-dev/zyrk/build";
import { Schema } from "effect";
import { mkdtemp, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { request as httpRequest } from "node:http";
import { drain, fixture, fromPromises, perform } from "./helpers.js";
import { ExecutionFailure } from "../protocol.js";

test("HTTP deploy, run, collect and acknowledge enforce authorization and ownership", async () => {
  const store = new Store(":memory:");
  const engine = new Engine(
    store,
    fromPromises({
      allowed: async (account) => account !== "disabled",
      query: async () => null,
      events: async () => ({ headSeq: 0, oldestSeq: 1, items: [] }),
      renewPriceLeases: async () => [],
      releasePriceLeases: async () => {},
      priceEvents: async () => ({
        instance: "test",
        headSeq: 0,
        oldestSeq: 1,
        gap: false,
        items: [],
        rules: [],
      }),
    }),
  );
  const token = "test-token-".repeat(4),
    server = createApi(engine, token);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}`;
  const request = (
    path: string,
    method = "GET",
    body?: unknown,
    account = "alice",
  ) =>
    fetch(url + path, {
      method,
      headers: {
        authorization: `Bearer ${token}`,
        "x-functions-account": account,
        "content-type": "application/json",
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
  try {
    assert.equal((await fetch(url + "/v1/programs")).status, 401);
    const oversized = await request("/v1/programs/demo", "PUT", {
      code: "x".repeat(2 * 1024 * 1024),
    });
    assert.equal(oversized.status, 429);
    assert.equal((await oversized.json()).error.code, "request_too_large");
    assert.equal(
      (await request("/v1/programs", "GET", undefined, "disabled")).status,
      403,
    );
    const code =
      "var __app={default:{functions:{main:async(ctx,args)=>({answer:args})}}}";
    assert.equal(
      (await request("/v1/programs/demo", "PUT", { code })).status,
      200,
    );
    const launched = await request("/v1/programs/demo/invoke", "POST", {
      function: "main",
      args: 42,
      requestId: "one",
    });
    assert.equal(launched.status, 202);
    const { id } = Schema.decodeUnknownSync(
      Schema.Struct({ id: Schema.String }),
    )(await launched.json());
    await perform(engine.tick());
    await drain(engine);
    const collected = Schema.decodeUnknownSync(
      Schema.Struct({
        status: Schema.Literal("succeeded"),
        result: Schema.Struct({ answer: Schema.Number }),
      }),
    )(await (await request(`/v1/executions/${id}`)).json());
    assert.equal(collected.result.answer, 42);
    assert.equal(
      (await request(`/v1/executions/${id}`, "GET", undefined, "bob")).status,
      404,
    );
    const list = await (await request("/v1/programs/demo/executions")).text();
    assert.ok(!list.includes("answer"));
    assert.equal(
      (await request(`/v1/executions/${id}/ack`, "POST", {})).status,
      200,
    );
    assert.ok(
      !(await (await request(`/v1/executions/${id}`)).text()).includes(
        "answer",
      ),
    );
  } finally {
    await perform(engine.stop());
    await new Promise<void>((resolve) => server.close(() => resolve()));
    store.close();
  }
});
test("pause patches only `paused` and does not clobber a program update made while its body is in flight", async () => {
  const store = new Store(":memory:");
  const engine = new Engine(
    store,
    fromPromises({
      allowed: async () => true,
      query: async () => null,
      events: async () => ({ headSeq: 0, oldestSeq: 1, items: [] }),
      renewPriceLeases: async () => [],
      releasePriceLeases: async () => {},
      priceEvents: async () => ({
        instance: "test",
        headSeq: 0,
        oldestSeq: 1,
        gap: false,
        items: [],
        rules: [],
      }),
    }),
  );
  const token = "test-token-".repeat(4),
    server = createApi(engine, token);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const headers = {
    authorization: `Bearer ${token}`,
    "x-functions-account": "alice",
    "content-type": "application/json",
  };
  try {
    const code =
      "var __app={default:{functions:{main:async(ctx,args)=>({answer:args})}}}";
    assert.equal(
      (
        await fetch(`http://127.0.0.1:${address.port}/v1/programs/demo`, {
          method: "PUT",
          headers,
          body: JSON.stringify({ code }),
        })
      ).status,
      200,
    );
    const before = store.program("alice", "demo");
    assert.ok(before);
    // Send the pause headers, hold the body back, and let the handler read
    // the program before we write a newer one underneath it.
    const body = JSON.stringify({ paused: true });
    const response = new Promise<number>((resolve, reject) => {
      const req = httpRequest(
        {
          host: "127.0.0.1",
          port: address.port,
          path: "/v1/programs/demo/pause",
          method: "POST",
          headers: { ...headers, "content-length": Buffer.byteLength(body) },
        },
        (res) => {
          res.resume();
          res.on("end", () => resolve(res.statusCode ?? 0));
        },
      );
      req.on("error", reject);
      req.flushHeaders();
      setTimeout(async () => {
        try {
          await perform(
            store.atomically(() => {
              store.putProgram({
                ...before,
                version: "concurrent-version",
                stateVersion: before.stateVersion + 7,
              });
            }),
          );
          req.end(body);
        } catch (error) {
          reject(error);
        }
      }, 100);
    });
    assert.equal(await response, 200);
    const after = store.program("alice", "demo");
    assert.equal(after?.paused, true);
    assert.equal(after?.version, "concurrent-version");
    assert.equal(after?.stateVersion, before.stateVersion + 7);
  } finally {
    await perform(engine.stop());
    await new Promise<void>((resolve) => server.close(() => resolve()));
    store.close();
  }
});

test("the example bundles npm code and validates in the actual guest runtime", async () => {
  const code = await buildProgram("examples/wallet-analysis.ts");
  assert.ok(code.includes("analyzeWallet"));
  assert.ok(Buffer.byteLength(code) < 1024 * 1024);
  const f = fixture();
  try {
    await perform(f.engine.deploy("alice", "wallet-analysis", code));
    assert.ok(f.store.program("alice", "wallet-analysis"));
  } finally {
    await f.close();
  }
});

test("the client only compiles; the server rejects invalid initialization before activation", async () => {
  const directory = await mkdtemp(join(tmpdir(), "zyrk-invalid-program-"));
  const f = fixture();
  try {
    const entry = join(directory, "program.mts");
    await writeFile(
      entry,
      `
import { defineProgram } from "@johannc-dev/zyrk";
throw new Error("invalid initialization");
export default defineProgram({ functions: { main: () => null } });
`,
    );
    const code = await buildProgram(entry);
    await assert.rejects(
      perform(f.engine.deploy("alice", "invalid", code)),
      (error: unknown) =>
        error instanceof ExecutionFailure && error.detail.kind === "program",
    );
    assert.equal(f.store.program("alice", "invalid"), undefined);
  } finally {
    await f.close();
    await rm(directory, { recursive: true, force: true });
  }
});
