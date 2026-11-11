/** `FunctionsClient#storage` against a fake gateway speaking `/v1/functions/storage/*`. */
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { ApiError, FunctionsClient, storageKeyPath } from "../dist/client.js";

const objects = new Map<
  string,
  { body: Buffer; type: string; meta: Record<string, string> }
>();
const paths: string[] = [];
let server: Server;
/** `x-expires-at` the fake sends (none for a durable object). */
let durableExpiry: string | null = "2026-11-11T00:00:00.000Z";
let client: FunctionsClient;

before(async () => {
  server = createServer(async (req, res) => {
    const url = new URL(req.url!, "http://x");
    paths.push(req.method + " " + url.pathname + url.search);
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    if (req.headers.authorization !== "Bearer key") {
      res.writeHead(401).end();
      return;
    }
    const rest = url.pathname.replace(/^\/v1\/functions\/storage\//, "");
    const json = (status: number, value: unknown) => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify(value));
    };
    if (rest === "usage")
      return json(200, { short: { usedBytes: 1 }, long: { usedBytes: 0 } });
    if (rest === "short")
      return json(200, {
        objects: [...objects.keys()].map((key) => ({ key })),
        cursor: null,
      });
    const key = rest.split("/").slice(1).map(decodeURIComponent).join("/");
    const object = objects.get(key);
    const match = req.headers["if-match"];
    if (match !== undefined && (!object || match !== '"e1"'))
      return json(412, {
        error: {
          kind: "program",
          code: "precondition_failed",
          message: "changed",
        },
      });
    if (req.method === "PUT") {
      if (req.headers["if-none-match"] === "*" && object)
        return json(409, {
          error: { kind: "program", code: "already_exists", message: "exists" },
        });
      const meta: Record<string, string> = {};
      for (const [name, value] of Object.entries(req.headers))
        if (name.startsWith("x-meta-")) meta[name.slice(7)] = String(value);
      objects.set(key, {
        body: Buffer.concat(chunks),
        type: String(req.headers["content-type"]),
        meta,
      });
      return json(201, { key, size: Buffer.concat(chunks).length });
    }
    if (req.method === "DELETE") {
      objects.delete(key);
      res.writeHead(204).end();
      return;
    }
    if (!object)
      return json(404, {
        error: { kind: "program", code: "not_found", message: "none" },
      });
    const headers: Record<string, string> = {
      "content-type": object.type,
      etag: '"e1"',
      ...(durableExpiry ? { "x-expires-at": durableExpiry } : {}),
      "last-modified": "Tue, 10 Nov 2026 00:00:00 GMT",
    };
    for (const [name, value] of Object.entries(object.meta))
      headers[`x-meta-${name}`] = value;
    const range = /^bytes=(\d+)-(\d*)$/.exec(String(req.headers.range ?? ""));
    if (range) {
      const start = Number(range[1]);
      const end = range[2] ? Number(range[2]) + 1 : object.body.length;
      headers["content-range"] =
        `bytes ${start}-${end - 1}/${object.body.length}`;
      res.writeHead(206, headers);
      res.end(
        req.method === "HEAD" ? undefined : object.body.subarray(start, end),
      );
      return;
    }
    headers["content-length"] = String(object.body.length);
    res.writeHead(200, headers);
    res.end(req.method === "HEAD" ? undefined : object.body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  client = new FunctionsClient({
    url: `http://127.0.0.1:${port}/`,
    apiKey: "key",
  });
});

after(() => server.close());

test("storage over HTTP: put, get, ranges, head, list, usage, delete", async () => {
  const area = client.storage("short");
  await area.put("in/data set.csv", "a,b\n1,2\n", {
    contentType: "text/csv",
    metadata: { source: "me" },
  });
  assert.ok(
    paths.includes("PUT /v1/functions/storage/short/in/data%20set.csv"),
  );
  const object = await area.get("in/data set.csv");
  assert.equal(new TextDecoder().decode(object!.body), "a,b\n1,2\n");
  assert.deepEqual(
    {
      type: object!.contentType,
      meta: object!.metadata,
      size: object!.size,
      etag: object!.etag,
    },
    { type: "text/csv", meta: { source: "me" }, size: 8, etag: "e1" },
  );
  // Zero bytes: nothing is downloaded (a HEAD, never a whole-object GET).
  paths.length = 0;
  const none = await area.get("in/data set.csv", { offset: 4, length: 0 });
  assert.equal(none!.body.length, 0);
  assert.equal(none!.size, 8);
  assert.deepEqual(paths, [
    "HEAD /v1/functions/storage/short/in/data%20set.csv",
  ]);
  assert.equal(await area.get("nope", { length: 0 }), null);
  const part = await area.get("in/data set.csv", { offset: 4, length: 3 });
  assert.equal(new TextDecoder().decode(part!.body), "1,2");
  assert.equal(part!.size, 8);
  assert.equal(
    (await area.head("in/data set.csv"))!.expiresAt,
    "2026-11-11T00:00:00.000Z",
  );
  assert.equal(await area.get("nope"), null);
  await assert.rejects(
    area.put("in/data set.csv", "x", { ifAbsent: true }),
    (e: unknown) => {
      assert.ok(e instanceof ApiError);
      assert.equal(e.code, "already_exists");
      assert.equal(e.status, 409);
      return true;
    },
  );
  assert.deepEqual((await area.list("in/")).objects, [
    { key: "in/data set.csv" },
  ]);
  assert.ok(paths.includes("GET /v1/functions/storage/short?prefix=in%2F"));
  assert.equal(
    ((await area.usage()) as { short: { usedBytes: number } }).short.usedBytes,
    1,
  );
  await assert.rejects(
    area.put("in/data set.csv", "x", { ifMatch: "old" }),
    (e: unknown) => {
      assert.ok(e instanceof ApiError);
      assert.equal(e.status, 412);
      assert.equal(e.code, "precondition_failed");
      return true;
    },
  );
  await area.put("in/data set.csv", "a,b\n1,2\n", { ifMatch: "e1" });
  await assert.rejects(area.delete("in/data set.csv", { ifMatch: "old" }));
  await area.delete("in/data set.csv", { ifMatch: "e1" });
  assert.equal(await area.head("in/data set.csv"), null);
});

test("keys that cannot travel in a URL are refused before sending", () => {
  assert.equal(storageKeyPath("a/b c/é"), "a/b%20c/%C3%A9");
  for (const key of ["", "a//b", "/a", "a/", "./a", "a/../b"])
    assert.throws(
      () => storageKeyPath(key),
      (e: unknown) => e instanceof ApiError && e.code === "invalid_request",
    );
});
