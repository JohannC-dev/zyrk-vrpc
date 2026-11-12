/** The `zyrk` command end to end: build, deploy to a fake gateway, run. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { project } from "./helpers.ts";

const CLI = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const EXAMPLE = fileURLToPath(
  new URL("../examples/wallet-history.ts", import.meta.url),
);

const zyrk = (args: string[], cwd: string, env: Record<string, string> = {}) =>
  new Promise<{ code: number; stdout: string; stderr: string }>((resolve) => {
    execFile(
      process.execPath,
      [CLI, ...args],
      { cwd, env: { ...process.env, ...env } },
      (error, stdout, stderr) =>
        resolve({ code: error ? Number(error.code ?? 1) : 0, stdout, stderr }),
    );
  });

test("build writes .functions/program.js", async () => {
  const cwd = project({});
  const out = await zyrk(["build", EXAMPLE], cwd);
  assert.equal(out.code, 0, out.stderr);
  assert.match(out.stdout, /\.functions\/program\.js \(\d+ bytes\)/);
  assert.match(
    readFileSync(join(cwd, ".functions/program.js"), "utf8"),
    /^("use strict";\n)?var __app = /,
  );
});

test("build refuses the 0.1 API with exit code 1", async () => {
  const cwd = project({
    "old.js": `export default { functions: { f: (ctx) => ctx.data.pages({ kind: "walletOperations", wallet: "w", params: {} }) } };`,
  });
  const out = await zyrk(["build", "old.js"], cwd);
  assert.equal(out.code, 1);
  assert.match(out.stderr, /^error\[BuildError v1_api\]:/);
  assert.match(out.stderr, /old\.js:1:\d+ {2}ctx\.data\.pages/);
});

test("deploy and run talk to the gateway with the API key", async () => {
  const requests: { method: string; url: string; body: string }[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    requests.push({ method: req.method!, url: req.url!, body });
    res.setHeader("content-type", "application/json");
    if (req.method === "PUT")
      return res.end(JSON.stringify({ version: "sha" }));
    if (req.method === "POST")
      return res.writeHead(202).end(JSON.stringify({ id: "e1" }));
    res.end(
      JSON.stringify({
        id: "e1",
        program: "w",
        version: "sha",
        workflow: "e1",
        function: "summarize",
        createdAt: 1,
        attempt: 1,
        status: "succeeded",
        result: { trades: 0 },
      }),
    );
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const env = {
    TH_API_URL: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    TH_API_KEY: "thk_cli",
  };
  try {
    const cwd = project({});
    const deployed = await zyrk(["deploy", "w", EXAMPLE], cwd, env);
    assert.equal(deployed.code, 0, deployed.stderr);
    assert.deepEqual(JSON.parse(deployed.stdout), { version: "sha" });
    assert.equal(requests[0]!.url, "/v1/functions/programs/w");
    assert.match(
      JSON.parse(requests[0]!.body).code,
      /^("use strict";\n)?var __app = /,
    );

    const ran = await zyrk(
      ["run", "w", "summarize", '{"wallet":"x"}'],
      cwd,
      env,
    );
    assert.equal(ran.code, 0, ran.stderr);
    assert.deepEqual(JSON.parse(ran.stdout), { trades: 0 });
    assert.match(ran.stderr, /"executionId":"e1"/);
  } finally {
    server.close();
  }
});

test("missing configuration is a ConfigError", async () => {
  const out = await zyrk(["programs"], project({}), {
    TH_API_URL: "",
    TH_API_KEY: "",
  });
  assert.equal(out.code, 1);
  assert.match(out.stderr, /error\[ConfigError\]/);
});

test("delete asks first: refused without a terminal, sent with --yes", async () => {
  const requests: { method: string; url: string }[] = [];
  const server = createServer((req, res) => {
    requests.push({ method: req.method!, url: req.url! });
    res.setHeader("content-type", "application/json");
    res.end(
      JSON.stringify({
        deleted: true,
        program: "w",
        removed: {
          versions: 1,
          stateKeys: 0,
          subscriptions: 0,
          executions: 0,
          cancelledExecutions: 0,
          replays: 0,
          cancelledReplays: 0,
          streamEvents: 0,
        },
      }),
    );
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const env = {
    TH_API_URL: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    TH_API_KEY: "thk_cli",
  };
  try {
    const cwd = project({});
    const refused = await zyrk(["delete", "w"], cwd, env);
    assert.equal(refused.code, 1);
    assert.match(refused.stderr, /error\[NotConfirmed\].*--yes/);
    assert.equal(requests.length, 0, "nothing sent");
    const missing = await zyrk(["delete", "--yes"], cwd, env);
    assert.equal(missing.code, 1);
    assert.equal(requests.length, 0);
    const deleted = await zyrk(["delete", "w", "--yes"], cwd, env);
    assert.equal(deleted.code, 0, deleted.stderr);
    assert.equal(JSON.parse(deleted.stdout).program, "w");
    assert.deepEqual(requests, [
      { method: "DELETE", url: "/v1/functions/programs/w" },
    ]);
  } finally {
    server.close();
  }
});
