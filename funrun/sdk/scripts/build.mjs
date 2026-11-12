import { copyFileSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { stripComments } from "./strip.mjs";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
rmSync(new URL("../dist", import.meta.url), { recursive: true, force: true });
execFileSync(
  process.execPath,
  [fileURLToPath(import.meta.resolve("typescript/bin/tsc"))],
  { cwd: root, stdio: "inherit" },
);
// Ambient declarations of the sandbox globals: copied, not compiled (they
// would clash with @types/node in this package's own build).
copyFileSync(
  new URL("../types/globals.d.ts", import.meta.url),
  new URL("../dist/globals.d.ts", import.meta.url),
);
// The sandbox bootstrap, run by `zyrk dev` / `runLocal` exactly as the
// sandbox runs it (test/local.test.ts checks the copy).
copyFileSync(
  new URL("../../../crates/funrun-sandbox/src/bootstrap.js", import.meta.url),
  new URL("../dist/sandbox-bootstrap.js", import.meta.url),
);
// No comments in the published JavaScript (the .d.ts keep their docs): the
// modules are compiled again without them, the bootstrap is stripped.
execFileSync(
  process.execPath,
  [
    fileURLToPath(import.meta.resolve("typescript/bin/tsc")),
    "--removeComments",
    "--declaration",
    "false",
  ],
  { cwd: root, stdio: "inherit" },
);
const bootstrap = new URL("../dist/sandbox-bootstrap.js", import.meta.url);
writeFileSync(bootstrap, stripComments(readFileSync(bootstrap, "utf8")));
