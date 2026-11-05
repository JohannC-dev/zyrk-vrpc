#!/usr/bin/env node
// Équivalent de `mix gateway.jwks` sans Elixir : affiche la valeur GATEWAY_JWKS
// (data URI) à déclarer dans Convex, à partir de la clé privée PEM de la gateway.
// Doit rester identique à Gateway.ConvexAuth.jwks_data_uri/1 (kid RFC 7638 tronqué à 16).
//   node scripts/gateway-jwks.mjs gateway_jwt.pem
import { createHash, createPrivateKey, createPublicKey } from "node:crypto";
import { readFileSync } from "node:fs";

const path = process.argv[2];
const pem = path ? readFileSync(path, "utf8") : process.env.GATEWAY_JWT_PRIVATE_KEY;
if (!pem) {
  console.error("usage: node scripts/gateway-jwks.mjs <clé.pem>  (ou GATEWAY_JWT_PRIVATE_KEY)");
  process.exit(1);
}

const { n, e, kty } = createPublicKey(createPrivateKey(pem.replace(/\\n/g, "\n"))).export({ format: "jwk" });
if (kty !== "RSA") throw new Error(`clé ${kty}, RSA attendue`);
const kid = createHash("sha256")
  .update(`{"e":"${e}","kty":"${kty}","n":"${n}"}`)
  .digest("base64url")
  .slice(0, 16);

const jwks = { keys: [{ kty, n, e, kid, alg: "RS256", use: "sig" }] };
console.log("data:text/plain;charset=utf-8;base64," + Buffer.from(JSON.stringify(jwks)).toString("base64"));
