/** `zyrk build`: what it produces and what it refuses. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import {
  buildProgram,
  findNetworkGlobals,
  findV1Usage,
  BuildError,
} from "../dist/build.js";
import { loadBundle, project } from "./helpers.ts";

const PROGRAM = `import { defineProgram } from "@johannc-dev/zyrk";
export default defineProgram({ functions: { hello: async () => ({ ok: true }) } });
`;

const buildIn = (
  files: Record<string, string>,
  entry = "entry.ts",
  typecheck = true,
) => {
  const dir = project(files);
  return buildProgram(join(dir, entry), { typecheck });
};
const refused = async (
  files: Record<string, string>,
  stage: string,
  pattern: RegExp,
  entry = "entry.ts",
) => {
  await assert.rejects(
    buildIn(files, entry, entry.endsWith(".ts")),
    (error: unknown) => {
      assert.ok(error instanceof BuildError, String(error));
      assert.equal(error.stage, stage, error.message);
      assert.match(error.message, pattern);
      return true;
    },
  );
};

test("builds an IIFE whose default export is the marked program", async () => {
  const { code, bytes, warnings } = await buildIn({ "entry.ts": PROGRAM });
  assert.equal(bytes, Buffer.byteLength(code));
  assert.deepEqual(warnings, []);
  assert.match(code, /^("use strict";\n)?var __app = /);
  const program = loadBundle(code);
  assert.deepEqual(Object.keys(program.functions), ["hello"]);
  assert.equal(program.__zyrkSdk, "0.2");
  assert.deepEqual(
    JSON.parse(
      JSON.stringify(await program.functions.hello!({} as never, null)),
    ),
    { ok: true },
  );
});

test("bundles npm dependencies and @johannc-dev/zyrk/limits", async () => {
  const { code } = await buildIn(
    {
      "entry.js": `import { defineProgram } from "@johannc-dev/zyrk";
        import { execLimits } from "@johannc-dev/zyrk/limits";
        import double from "tiny-lib";
        export default defineProgram({ functions: { f: () => double(execLimits.cpuMs) } });`,
      "node_modules/tiny-lib/package.json": `{"name":"tiny-lib","main":"index.js"}`,
      "node_modules/tiny-lib/index.js": `module.exports = (x) => x * 2;`,
    },
    "entry.js",
    false,
  );
  assert.equal(await loadBundle(code).functions.f!({} as never, null), 20_000);
});

test("refuses Node modules in the program", async () => {
  await refused(
    {
      "entry.ts": `import { readFileSync } from "fs";\nvoid readFileSync;\n${PROGRAM}`,
    },
    "forbidden_import",
    /"fs" is a Node module/,
  );
  await refused(
    { "entry.ts": `import net from "node:net";\nvoid net;\n${PROGRAM}` },
    "forbidden_import",
    /"node:net"/,
  );
  await refused(
    {
      "entry.ts": `import { readFile } from "fs/promises";\nvoid readFile;\n${PROGRAM}`,
    },
    "forbidden_import",
    /fs\/promises/,
  );
});

test("refuses Node modules required by a dependency, with its location", async () => {
  await refused(
    {
      "entry.js": `import x from "uses-net";\nexport default { functions: { f: () => x } };`,
      "node_modules/uses-net/package.json": `{"name":"uses-net","main":"index.js"}`,
      "node_modules/uses-net/index.js": `const net = require("net");\nmodule.exports = net.connect;`,
    },
    "forbidden_import",
    /uses-net\/index\.js:1:.*"net" is a Node module/,
    "entry.js",
  );
});

test("an npm package named like a Node module (polyfill) is allowed", async () => {
  await buildIn(
    {
      "entry.js": `import { Buffer } from "buffer";\nexport default { functions: { f: () => Buffer.from("a").length } };`,
      "node_modules/buffer/package.json": `{"name":"buffer","main":"index.js"}`,
      "node_modules/buffer/index.js": `exports.Buffer = { from: (s) => ({ length: s.length }) };`,
    },
    "entry.js",
    false,
  );
});

test("refuses client-side SDK modules inside a program", async () => {
  await refused(
    {
      "entry.js": `import { FunctionsClient } from "@johannc-dev/zyrk/client";\nexport default { functions: { f: () => String(FunctionsClient) } };`,
    },
    "forbidden_import",
    /runs on your machine/,
    "entry.js",
  );
});

test("refuses fetch and network APIs in the program's code", async () => {
  await refused(
    {
      "entry.js": `export default { functions: { f: async () => (await fetch("https://x")).status } };`,
    },
    "forbidden_global",
    /entry\.js:1:\d+ {2}fetch[\s\S]*no network access/,
    "entry.js",
  );
  await refused(
    {
      "entry.js": `const f = globalThis.fetch;\nexport default { functions: { f } };`,
    },
    "forbidden_global",
    /entry\.js:1:\d+ {2}fetch/,
    "entry.js",
  );
  await refused(
    {
      "entry.js": `export default { functions: { f: () => new WebSocket("wss://x") } };`,
    },
    "forbidden_global",
    /WebSocket/,
    "entry.js",
  );
});

test("a dependency mentioning fetch only warns", async () => {
  const { warnings } = await buildIn(
    {
      "entry.js": `import get from "maybe-http";\nexport default { functions: { f: () => typeof get } };`,
      "node_modules/maybe-http/package.json": `{"name":"maybe-http","main":"index.js"}`,
      "node_modules/maybe-http/index.js": `module.exports = (u) => fetch(u);`,
    },
    "entry.js",
    false,
  );
  assert.equal(warnings.length, 1);
  assert.match(warnings[0]!, /dependency "maybe-http" refers to fetch/);
});

test("network scan ignores what is not the global", () => {
  const clean = `
    // fetch("in a comment")
    const s = "fetch";
    cache.fetch(1);
    const o = { fetch: 1, WebSocket() {} };
    if (typeof fetch === "function") {}
    function local(fetch) { return fetch(); }
  `;
  assert.deepEqual(findNetworkGlobals("a.js", clean), []);
  assert.deepEqual(
    findNetworkGlobals("b.js", `function fetch() {}\nfetch();`),
    [],
  );
  const dirty = findNetworkGlobals(
    "c.ts",
    `self["fetch"]("x");\nconst { a } = { fetch };`,
  );
  assert.deepEqual(
    dirty.map((f) => [f.line, f.text]),
    [
      [1, "fetch"],
      [2, "fetch"],
    ],
  );
});

test("refuses the 0.1 API with a migration guide", async () => {
  await refused(
    {
      "entry.ts": `import { defineProgram } from "@johannc-dev/zyrk";
export default defineProgram({ functions: { async f(ctx: any) {
  for await (const page of ctx.data.pages({ kind: "walletBuys", wallet: "w", params: {} })) void page;
} } });`,
    },
    "v1_api",
    /entry\.ts:3:\d+ {2}ctx\.data\.pages[\s\S]*walletTrades\(wallet, \{ sinceMs, untilMs, side: "buy" \}\)[\s\S]*Migration depuis 0\.1/,
  );
});

test("v1 scan finds queries, old types and old query objects", () => {
  const found = findV1Usage(
    "v1.ts",
    `import { defineProgram, type DataQuery } from "@johannc-dev/zyrk";
     const q = { kind: "tokenOperations", mint: "m", params: { limit: 1000 } };
     await ctx.data.query(q);`,
  );
  assert.deepEqual(
    found.map((f) => f.text),
    [
      "import DataQuery",
      `{ kind: "tokenOperations", params }`,
      "ctx.data.query(…)",
    ],
  );
  // 0.2 names that look alike are fine.
  assert.deepEqual(
    findV1Usage(
      "ok.ts",
      `ctx.data.volumeSearch({ since: 0, until: 60 }); db.query(1);`,
    ),
    [],
  );
});

test("type errors are reported with stage typecheck", async () => {
  await refused(
    {
      "entry.ts": `import { defineProgram } from "@johannc-dev/zyrk";\nexport default defineProgram({ functions: { f: (ctx) => ctx.nope } });`,
    },
    "typecheck",
    /Property 'nope' does not exist/,
  );
});

test("refuses bundles over 1 MiB", async () => {
  const big = "x".repeat(1024 * 1024 + 1);
  await refused(
    {
      "entry.js": `export default { functions: { f: () => ${JSON.stringify(big)}.length } };`,
    },
    "size",
    /bundle_too_large: \d+ bytes \(max 1048576\)/,
    "entry.js",
  );
});
