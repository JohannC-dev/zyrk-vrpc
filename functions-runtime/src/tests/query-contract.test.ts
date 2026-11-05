import { test } from "node:test";
import { strict as assert } from "node:assert";
import { dataQuery } from "@johannc-dev/zyrk/contracts";
import { sandbox } from "../sandbox.js";

const address = "11111111111111111111111111111111";
test("query parameters follow the request kind", () => {
  assert.equal(
    dataQuery.safeParse({ kind: "volumeSearch", params: {} }).success,
    true,
  );
  assert.equal(
    dataQuery.safeParse({
      kind: "volumeSearch",
      params: {
        since: 60,
        until: "120",
        min: "0.1",
        max: "2",
        currency: "USD",
        quote: address,
        limit: 10,
        cursor: "abc",
        allow_partial: true,
      },
    }).success,
    true,
  );
  assert.equal(
    dataQuery.safeParse({
      kind: "tokenOperations",
      mint: address,
      params: {
        since_ms: 1,
        until_ms: 2,
        limit: 10,
        cursor: "x",
        allow_partial: true,
      },
    }).success,
    true,
  );
  assert.equal(
    dataQuery.safeParse({
      kind: "tokenTotals",
      mint: address,
      params: { quote: address },
    }).success,
    true,
  );
  assert.equal(
    dataQuery.safeParse({
      kind: "tokenTotals",
      mint: address,
      params: { cursor: "x" },
    }).success,
    false,
  );
  assert.equal(
    dataQuery.safeParse({ kind: "volumeSearch", params: { since_ms: 1 } })
      .success,
    false,
  );
  assert.equal(
    dataQuery.safeParse({
      kind: "walletBuys",
      wallet: address,
      params: { min: 1 },
    }).success,
    false,
  );
});
test("guest pagination carries the returned window and cursor", async () => {
  const queries: unknown[] = [];
  const result = await sandbox(
    {
      code: "var __app={default:{functions:{main:async(ctx)=>{let n=0;for await(const page of ctx.data.pages({kind:'volumeSearch',params:{}})) n+=page.items.length;return n}}}}",
      mode: "run",
      function: "main",
      args: null,
      execution: { id: "x", version: "x", attempt: 1 },
    },
    async (request) => {
      if (request.op !== "data") throw new Error("unexpected request");
      queries.push(request.query);
      return {
        items: [1],
        coverage: null,
        nextCursor: queries.length === 1 ? "next" : null,
        window: { since: 60, until: 120 },
      };
    },
  );
  assert.equal(result.value, 2);
  assert.deepEqual(queries[1], {
    kind: "volumeSearch",
    params: { since: 60, until: 120, cursor: "next" },
  });
});

test("guest captures JSON before user code and exposes no network or Node APIs", async () => {
  const result = await sandbox(
    {
      code: "JSON.stringify=()=>{throw Error('tampered')}; JSON.parse=()=>{throw Error('tampered')}; var __app={default:{functions:{main:async(ctx)=>{await ctx.log('ok');return [typeof fetch,typeof process,typeof require]}}}}",
      mode: "run",
      function: "main",
      args: null,
      execution: { id: "x", version: "x", attempt: 1 },
    },
    async () => null,
  );
  assert.deepEqual(result.value, ["undefined", "undefined", "undefined"]);
});
