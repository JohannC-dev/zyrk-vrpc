import { test } from "node:test";
import assert from "node:assert/strict";
import config, { contentSecurityPolicy } from "../next.config.ts";

test("every page: no framing, HSTS, a CSP that lets Convex in", async () => {
  const rules = await config.headers!();
  assert.equal(rules.length, 1);
  assert.equal(rules[0].source, "/:path*");
  const h = Object.fromEntries(rules[0].headers.map((x) => [x.key, x.value]));
  assert.equal(h["X-Frame-Options"], "DENY");
  assert.match(h["Strict-Transport-Security"], /max-age=\d{8}/);
  const csp = contentSecurityPolicy(false);
  assert.match(csp, /frame-ancestors 'none'/);
  assert.match(csp, /connect-src[^;]*wss:\/\/\*\.convex\.cloud/);
  assert.match(csp, /connect-src[^;]*https:\/\/\*\.convex\.cloud/);
  assert.doesNotMatch(csp, /unsafe-eval/, "no eval in production");
  assert.match(contentSecurityPolicy(true), /unsafe-eval/);
});
