import { test } from "node:test";
import assert from "node:assert/strict";
import { ExecutionFailure } from "../protocol.js";
import { sandbox } from "./helpers.js";

const execution = { id: "test", version: "v1", attempt: 1 };
function run(body: string, cpuMs = 1000) {
  return sandbox(
    {
      code: `var __app = {default:{functions:{main: async (ctx, args) => {${body}}}}}`,
      mode: "run",
      function: "main",
      args: null,
      execution,
      cpuMs,
    },
    async () => 42,
  );
}
test("executes asynchronous SDK calls and returns JSON", async () => {
  assert.equal((await run('return await ctx.state.get("counter")')).value, 42);
});
test("has no Node, network, file, timer or module capabilities", async () => {
  const result = await run(
    "return [typeof process, typeof require, typeof fetch, typeof WebSocket, typeof setTimeout, typeof __filename]",
  );
  assert.deepEqual(result.value, Array(6).fill("undefined"));
});
test("interrupts a busy loop, including a promise microtask loop", async () => {
  await assert.rejects(
    run("while(true){}", 30),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
  await assert.rejects(
    run("while(true){await Promise.resolve()}", 30),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
});
test("rejects module initialization loops before activation", async () => {
  await assert.rejects(
    sandbox(
      {
        code: "while(true){}",
        mode: "validate",
        function: "",
        args: null,
        execution,
        cpuMs: 30,
      },
      async () => null,
    ),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
});
test("rejects oversized results", async () => {
  await assert.rejects(
    run('return "a".repeat(70000)'),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
});

test("allocation pressure is a memory limit failure, not a retryable infrastructure error", async () => {
  await assert.rejects(
    sandbox(
      {
        code: "var __app={default:{functions:{main:()=>{const retained=[];for(;;)retained.push(new Uint8Array(1024*1024));}}}}",
        mode: "run",
        function: "main",
        args: null,
        execution,
        memoryBytes: 8 * 1024 * 1024,
      },
      async () => null,
    ),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
});

test("the page iterator releases each page and pins the original historical window", async () => {
  const queries: unknown[] = [];
  const result = await sandbox(
    {
      code: "var __app={default:{functions:{main:async(ctx)=>{let count=0;for await(const page of ctx.data.pages({kind:'tokenOperations',mint:'So11111111111111111111111111111111111111112',params:{}})){count+=page.items.length;}return count;}}}}",
      mode: "run",
      function: "main",
      args: null,
      execution,
    },
    async (request) => {
      assert.equal(request.op, "data");
      if (request.op !== "data") throw new Error("Unexpected request");
      queries.push(request.query);
      return {
        items: [1, 2],
        nextCursor: queries.length === 1 ? "next" : null,
        window: { sinceMs: 100, untilMs: 200 },
        coverage: { complete: true },
      };
    },
  );
  assert.equal(result.value, 4);
  assert.deepEqual(queries[1], {
    kind: "tokenOperations",
    mint: "So11111111111111111111111111111111111111112",
    params: { since_ms: 100, until_ms: 200, cursor: "next" },
  });
  assert.ok(result.peakMemoryBytes > 0);
});

test("an SDK response that exhausts guest memory is not retried as an infrastructure failure", async () => {
  await assert.rejects(
    sandbox(
      {
        code: "var __app={default:{functions:{main:async(ctx)=>{const page=await ctx.data.query({kind:'volumeSearch',params:{}});return page.items.length}}}}",
        mode: "run",
        function: "main",
        args: null,
        execution,
        memoryBytes: 1024 * 1024,
      },
      async () => ({ items: ["x".repeat(2 * 1024 * 1024)] }),
    ),
    (error) =>
      error instanceof ExecutionFailure && error.detail.kind === "limit",
  );
});

test("volume pagination preserves its second-based historical bounds", async () => {
  let reads = 0;
  const result = await sandbox(
    {
      code: "var __app={default:{functions:{main:async(ctx)=>{let count=0;for await(const page of ctx.data.pages({kind:'volumeSearch',params:{}}))count+=page.items.length;return count;}}}}",
      mode: "run",
      function: "main",
      args: null,
      execution,
    },
    async (request) => {
      assert.equal(request.op, "data");
      if (request.op !== "data") throw new Error("Unexpected request");
      reads++;
      if (reads === 2)
        assert.deepEqual(request.query.params, {
          since: 100,
          until: 200,
          cursor: "next",
        });
      return {
        items: [1],
        nextCursor: reads === 1 ? "next" : null,
        window: { since: 100, until: 200 },
      };
    },
  );
  assert.equal(result.value, 2);
});
