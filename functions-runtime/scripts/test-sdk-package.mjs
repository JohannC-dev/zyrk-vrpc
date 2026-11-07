import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { createServer } from "node:http";
import { once } from "node:events";
import { Effect } from "effect";
import { sandbox } from "../dist/sandbox.js";
import { Manifest, decodeInput } from "../dist/protocol.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const project = mkdtempSync(join(tmpdir(), "zyrk-sdk-package-"));
try {
  const runtime = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  assert.equal(runtime.private, true);
  const forbidden = spawnSync("npm", ["pack", "--pack-destination", project], {
    cwd: root,
    encoding: "utf8",
  });
  assert.notEqual(
    forbidden.status,
    0,
    "The private server must refuse npm pack",
  );
  assert.match(forbidden.stderr, /Private server runtime/);
  const [packed] = JSON.parse(
    execFileSync(
      "npm",
      ["pack", "--workspace", "sdk", "--json", "--pack-destination", project],
      { cwd: root, encoding: "utf8" },
    ),
  );
  const expected = ["package.json", "README.md"];
  for (const name of [
    "sdk",
    "contracts",
    "errors",
    "client",
    "stream",
    "build",
    "cli",
  ])
    for (const extension of ["js", "d.ts"])
      expected.push(`dist/${name}.${extension}`);
  assert.deepEqual(
    packed.files.map((file) => file.path).sort(),
    expected.sort(),
    "The SDK archive must contain only the reviewed client modules",
  );
  // Offline installs cannot resolve registry ranges, so pack the workspace's
  // installed copies: effect (SDK dependency) and zod (used by the example).
  const packLocal = (name) =>
    join(
      project,
      JSON.parse(
        execFileSync(
          "npm",
          [
            "pack",
            join(root, "node_modules", name),
            "--json",
            "--pack-destination",
            project,
          ],
          { cwd: project, encoding: "utf8" },
        ),
      )[0].filename,
    );
  writeFileSync(
    join(project, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  execFileSync(
    "npm",
    [
      "install",
      "--offline",
      "--no-audit",
      "--no-fund",
      join(project, packed.filename),
      packLocal("effect"),
      packLocal("zod"),
    ],
    {
      cwd: project,
      stdio: "inherit",
    },
  );
  const installed = join(project, "node_modules/@johannc-dev/zyrk");
  const metadata = JSON.parse(
    readFileSync(join(installed, "package.json"), "utf8"),
  );
  assert.deepEqual(Object.keys(metadata.dependencies).sort(), [
    "effect",
    "esbuild",
    "phoenix",
    "typescript",
  ]);
  copyFileSync(
    join(root, "examples/wallet-analysis.ts"),
    join(project, "example.ts"),
  );
  writeFileSync(
    join(project, "imports.ts"),
    `
import { defineProgram } from "@johannc-dev/zyrk";
import { FunctionsClient, ZyrkClient } from "@johannc-dev/zyrk/client";
import { executionEvents, subscribeFunctions } from "@johannc-dev/zyrk/stream";
import { ApiError } from "@johannc-dev/zyrk/errors";
void [defineProgram, FunctionsClient, ZyrkClient, executionEvents, subscribeFunctions, ApiError];
`,
  );
  const run = (command, args) =>
    execFileSync(command, args, { cwd: project, stdio: "inherit" });
  run(join(project, "node_modules/.bin/tsc"), [
    "--noEmit",
    "--strict",
    "--target",
    "es2022",
    "--module",
    "nodenext",
    "--moduleResolution",
    "nodenext",
    "imports.ts",
  ]);
  run(process.execPath, [
    "--input-type=module",
    "-e",
    `
import assert from "node:assert/strict";
for (const path of ["@johannc-dev/zyrk", "@johannc-dev/zyrk/client", "@johannc-dev/zyrk/stream", "@johannc-dev/zyrk/errors"])
  await import(path);
for (const path of ["@johannc-dev/zyrk/engine", "@johannc-dev/zyrk/sandbox", "quickjs-emscripten"])
  await assert.rejects(import(path));
`,
  ]);
  run(join(project, "node_modules/.bin/zyrk"), ["--help"]);
  run(join(project, "node_modules/.bin/zyrk"), ["build", "example.ts"]);
  const code = readFileSync(join(project, ".functions/program.js"), "utf8");
  assert.doesNotMatch(
    code,
    /~effect\//,
    "The guest bundle must not include the Effect runtime",
  );
  const checked = await Effect.runPromise(
    sandbox(
      {
        code,
        mode: "validate",
        function: "",
        args: null,
        execution: { id: "package-test", version: "test", attempt: 1 },
      },
      () => Effect.succeed(null),
    ),
  );
  assert.ok(
    decodeInput(
      Manifest,
      "manifest",
    )(checked.value).functions.includes("analyzeWallet"),
  );

  const requests = [];
  let pendingRequest;
  const pendingReceived = new Promise((resolve) => {
    pendingRequest = resolve;
  });
  const server = createServer(async (request, response) => {
    if (request.url === "/v1/functions/executions/pending") {
      pendingRequest();
      return;
    }
    let body = "";
    for await (const chunk of request) body += chunk;
    requests.push({
      method: request.method,
      url: request.url,
      authorization: request.headers.authorization,
      body: JSON.parse(body),
    });
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify({ deployed: true }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    const child = spawn(
      join(project, "node_modules/.bin/zyrk"),
      ["deploy", "example", "example.ts"],
      {
        cwd: project,
        stdio: "inherit",
        timeout: 30000,
        env: {
          ...process.env,
          TH_API_URL: `http://127.0.0.1:${server.address().port}`,
          TH_API_KEY: "test-api-key",
        },
      },
    );
    const [exitCode] = await once(child, "exit");
    assert.equal(exitCode, 0);
    assert.deepEqual(requests, [
      {
        method: "PUT",
        url: "/v1/functions/programs/example",
        authorization: "Bearer test-api-key",
        body: { code, force: false },
      },
    ]);
    const { FunctionsClient } = await import(
      pathToFileURL(join(installed, "dist/client.js"))
    );
    const client = new FunctionsClient({
      url: `http://127.0.0.1:${server.address().port}`,
      apiKey: "test-api-key",
    });
    const controller = new AbortController();
    const pending = client.wait("pending", { signal: controller.signal });
    await pendingReceived;
    controller.abort();
    await assert.rejects(pending, { name: "AbortError" });
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
  console.log(
    "SDK archive, isolated installation, types, authenticated deploy and server validation passed",
  );
} finally {
  rmSync(project, { recursive: true, force: true });
}
