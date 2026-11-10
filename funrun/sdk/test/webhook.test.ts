/** `verifyWebhook` and the webhook routes of the client. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { verifyWebhook, WebhookVerificationError } from "../dist/webhook.js";
import { FunctionsClient } from "../dist/client.js";

const body = JSON.stringify({
  id: "wh_1",
  seq: 1,
  type: "send",
  createdAt: 1,
  data: { buy: "m" },
});
const sign = (secret: string, t: number, text = body) =>
  createHmac("sha256", secret).update(`${t}.${text}`).digest("hex");
const now = 1_800_000_000_000;
const t = now / 1000;

const code = (f: () => unknown) => {
  try {
    f();
  } catch (e) {
    assert.ok(e instanceof WebhookVerificationError);
    return e.code;
  }
  return "ok";
};

test("verifyWebhook accepts a valid signature and returns the message", () => {
  const headers = { "X-Zyrk-Signature": `t=${t},v1=${sign("s1", t)}` };
  const message = verifyWebhook("s1", headers, body, { now });
  assert.equal(message.id, "wh_1");
  assert.equal(message.seq, 1);
  // Headers objects and byte bodies work too.
  const h = new Headers({ "x-zyrk-signature": `t=${t},v1=${sign("s1", t)}` });
  assert.equal(
    verifyWebhook("s1", h, new TextEncoder().encode(body), { now }).id,
    "wh_1",
  );
});

test("verifyWebhook refuses wrong secrets, altered bodies, old timestamps", () => {
  const headers = { "x-zyrk-signature": `t=${t},v1=${sign("s1", t)}` };
  assert.equal(
    code(() => verifyWebhook("other", headers, body, { now })),
    "invalid_signature",
  );
  assert.equal(
    code(() => verifyWebhook("s1", headers, body + " ", { now })),
    "invalid_signature",
  );
  assert.equal(
    code(() => verifyWebhook("s1", headers, body, { now: now + 301_000 })),
    "timestamp_out_of_tolerance",
  );
  assert.equal(
    code(() =>
      verifyWebhook("s1", headers, body, {
        now: now + 301_000,
        toleranceSec: 600,
      }),
    ),
    "ok",
  );
  assert.equal(
    code(() => verifyWebhook("s1", {}, body, { now })),
    "missing_signature",
  );
  assert.equal(
    code(() =>
      verifyWebhook("s1", { "x-zyrk-signature": "v1=zz" }, body, { now }),
    ),
    "malformed_signature",
  );
});

test("during a rotation either secret passes", () => {
  const headers = {
    "x-zyrk-signature": `t=${t},v1=${sign("new", t)},v1=${sign("old", t)}`,
  };
  assert.equal(
    code(() => verifyWebhook("new", headers, body, { now })),
    "ok",
  );
  assert.equal(
    code(() => verifyWebhook("old", headers, body, { now })),
    "ok",
  );
  assert.equal(
    code(() => verifyWebhook(["x", "old"], headers, body, { now })),
    "ok",
  );
  assert.equal(
    code(() => verifyWebhook("x", headers, body, { now })),
    "invalid_signature",
  );
});

test("the client calls the webhook routes", async () => {
  const seen: string[] = [];
  const server = createServer(async (req, res) => {
    let text = "";
    for await (const chunk of req) text += chunk;
    seen.push(`${req.method} ${req.url} ${text}`);
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as AddressInfo;
  const client = new FunctionsClient({
    url: `http://127.0.0.1:${port}`,
    apiKey: "k",
  });
  await client.setWebhook({ url: "https://bot.example/h", events: ["failed"] });
  await client.webhook();
  await client.rotateWebhookSecret({ force: true });
  await client.testWebhook();
  await client.webhookDeliveries(10);
  await client.deleteWebhook();
  server.close();
  assert.deepEqual(seen, [
    'PUT /v1/functions/webhook {"url":"https://bot.example/h","events":["failed"]}',
    "GET /v1/functions/webhook ",
    'POST /v1/functions/webhook/rotate {"force":true}',
    "POST /v1/functions/webhook/test {}",
    "GET /v1/functions/webhook/deliveries?limit=10 ",
    "DELETE /v1/functions/webhook ",
  ]);
});
