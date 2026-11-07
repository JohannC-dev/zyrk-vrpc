import { test } from "node:test";
import { strict as assert } from "node:assert";
import { Exit, Schema } from "effect";
import { DataQuery } from "@johannc-dev/zyrk/contracts";
import { perform, sandbox } from "./helpers.js";
import { upstream } from "../upstream.js";
import { createServer } from "node:http";
import { once } from "node:events";

const accepts = (value: unknown) =>
  Exit.isSuccess(
    Schema.decodeUnknownExit(DataQuery)(value, { onExcessProperty: "error" }),
  );
const address = "11111111111111111111111111111111";
test("upstream sends each query to its canonical endpoint", async () => {
  const urls: string[] = [];
  const server = createServer((request, response) => {
    urls.push(request.url ?? "");
    response.end("null");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const serverAddress = server.address();
  assert.ok(serverAddress && typeof serverAddress !== "string");
  const url = `http://127.0.0.1:${serverAddress.port}`;
  const client = upstream({
    rustUrl: url,
    rustToken: "token",
    gatewayUrl: url,
    serviceToken: "token",
  });
  try {
    await perform(
      client.query({
        kind: "tokenOperations",
        mint: address,
        params: { since_ms: 1, allow_partial: true },
      }),
    );
    await perform(
      client.query({
        kind: "walletOperations",
        wallet: address,
        params: {},
      }),
    );
    await perform(
      client.query({ kind: "walletBuys", wallet: address, params: {} }),
    );
    await perform(
      client.query({
        kind: "tokenTotals",
        mint: address,
        params: { quote: address },
      }),
    );
    await perform(
      client.query({
        kind: "volumeSearch",
        params: { since: 60, cursor: "a+b" },
      }),
    );
    assert.deepEqual(urls, [
      `/internal/v1/tokens/${address}/operations?allow_partial=true&since_ms=1`,
      `/internal/v1/wallets/${address}/operations`,
      `/internal/v1/wallets/${address}/buys`,
      `/internal/v1/tokens/${address}/totals?quote=${address}`,
      "/internal/v1/volume/search?cursor=a%2Bb&since=60",
    ]);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});
test("query parameters follow the request kind", () => {
  assert.equal(accepts({ kind: "volumeSearch", params: {} }), true);
  assert.equal(
    accepts({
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
    }),
    true,
  );
  assert.equal(
    accepts({
      kind: "tokenOperations",
      mint: address,
      params: {
        since_ms: 1,
        until_ms: 2,
        limit: 10,
        cursor: "x",
        allow_partial: true,
      },
    }),
    true,
  );
  assert.equal(
    accepts({
      kind: "tokenTotals",
      mint: address,
      params: { quote: address },
    }),
    true,
  );
  assert.equal(
    accepts({
      kind: "tokenTotals",
      mint: address,
      params: { cursor: "x" },
    }),
    false,
  );
  assert.equal(
    accepts({ kind: "volumeSearch", params: { since_ms: 1 } }),
    false,
  );
  assert.equal(
    accepts({
      kind: "walletBuys",
      wallet: address,
      params: { min: 1 },
    }),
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

const operationQueries: DataQuery[] = [
  { kind: "tokenOperations", mint: address, params: {} },
  { kind: "walletOperations", wallet: address, params: {} },
  { kind: "walletBuys", wallet: address, params: {} },
];
for (const query of operationQueries) {
  test(`${query.kind} pagination preserves THP2 order, nullable signatures and millisecond window`, async () => {
    const queries: DataQuery[] = [];
    const items = [
      {
        signature: null,
        order: { ord: "500000:1:0", basis: "provider_hour_line_operation" },
      },
      {
        signature: null,
        order: { ord: "500000:2:0", basis: "provider_hour_line_operation" },
      },
    ];
    const result = await sandbox(
      {
        code: "var __app={default:{functions:{main:async(ctx,q)=>{const items=[];for await(const page of ctx.data.pages(q)) items.push(...page.items);return items}}}}",
        mode: "run",
        function: "main",
        args: query,
        execution: { id: "x", version: "x", attempt: 1 },
      },
      async (request) => {
        if (request.op !== "data") throw new Error("unexpected request");
        queries.push(request.query);
        assert.ok(queries.length <= 2);
        const item = items[queries.length - 1];
        assert.ok(item);
        return {
          items: [item],
          coverage: { complete: true, independentlyVerified: false },
          nextCursor: queries.length === 1 ? "thp2-cursor" : null,
          window: { sinceMs: 1800000000000, untilMs: 1800003600000 },
        };
      },
    );
    assert.deepEqual(result.value, items);
    assert.deepEqual(queries, [
      query,
      {
        ...query,
        params: {
          since_ms: 1800000000000,
          until_ms: 1800003600000,
          cursor: "thp2-cursor",
        },
      },
    ]);
  });
}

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

test("guest code can catch history_work_limit and still succeed", async () => {
  const server = createServer((_request, response) => {
    response.statusCode = 429;
    response.end('{"error":"work_limit"}');
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const serverAddress = server.address();
  assert.ok(serverAddress && typeof serverAddress !== "string");
  const url = `http://127.0.0.1:${serverAddress.port}`;
  const client = upstream({
    rustUrl: url,
    rustToken: "token",
    gatewayUrl: url,
    serviceToken: "token",
  });
  try {
    const result = await sandbox(
      {
        code: "var __app={default:{functions:{main:async(ctx)=>{try{for await(const page of ctx.data.pages({kind:'volumeSearch',params:{}})){}return 'read'}catch(e){return e.message}}}}}",
        mode: "run",
        function: "main",
        args: null,
        execution: { id: "x", version: "x", attempt: 1 },
      },
      async (request) => {
        if (request.op !== "data") throw new Error("unexpected request");
        return perform(client.query(request.query));
      },
    );
    assert.equal(result.value, "history_work_limit");
  } finally {
    server.close();
  }
});
