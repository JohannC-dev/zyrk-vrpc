import { test } from "node:test";
import assert from "node:assert/strict";
import { defineTestApp } from "convex-test";
import schema from "../convex/schema.ts";
import * as gateway from "../convex/gateway.ts";
import http from "../convex/http.ts";
import { isUsageBatch } from "../convex/usageProtocol.ts";

const sessionId = "abcdefghijklmnopqrstuv";
const report = { keyId: "key", day: new Date().toISOString().slice(0, 10), kind: "requests", count: 1 };

test("usage reports require a bounded batch of valid counters", () => {
  assert.equal(isUsageBatch({ sessionId, reports: [report] }), true);
  assert.equal(isUsageBatch({ sessionId, reports: Array(101).fill(report) }), false);
  for (const changes of [{ kind: "other" }, { count: -1 }, { count: 1.5 }, { day: "2026-02-30" }, { day: "9999-01-01" }]) {
    assert.equal(isUsageBatch({ sessionId, reports: [{ ...report, ...changes }] }), false);
  }
  assert.equal(isUsageBatch(null), false);
  assert.equal(isUsageBatch({ sessionId, reports: [report], extra: true }), false);
  assert.equal(isUsageBatch({ sessionId, reports: [{ ...report, extra: true }] }), false);
});

test("HTTP rejects invalid and future dates and oversized bodies", async () => {
  const t = defineTestApp({ schema }).defineModules({ gateway, http: { default: http } }).createTest();
  const previous = process.env.GATEWAY_SYNC_SECRET;
  process.env.GATEWAY_SYNC_SECRET = "x".repeat(32);
  try {
    const post = (body: string) => t.fetch("/gateway/usage", { method: "POST", headers: { authorization: `Bearer ${"x".repeat(32)}` }, body });
    for (const day of ["2026-02-30", "9999-01-01"]) {
      assert.equal((await post(JSON.stringify({ sessionId, reports: [{ ...report, day }] }))).status, 400);
    }
    assert.equal((await post(" ".repeat(32 * 1024 + 1))).status, 413);
    assert.equal((await post(JSON.stringify({ sessionId, reports: [{ ...report, extra: true }] }))).status, 400);
  } finally {
    if (previous === undefined) delete process.env.GATEWAY_SYNC_SECRET;
    else process.env.GATEWAY_SYNC_SECRET = previous;
  }
});
