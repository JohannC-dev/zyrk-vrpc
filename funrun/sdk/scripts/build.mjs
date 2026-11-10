import { copyFileSync, rmSync } from "node:fs";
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
// sandbox runs it (test/local.test.ts checks the copy), and the guest side
// of ctx.storage until the user-storage branch brings it into the bootstrap.
copyFileSync(
  new URL("../../../crates/funrun-sandbox/src/bootstrap.js", import.meta.url),
  new URL("../dist/sandbox-bootstrap.js", import.meta.url),
);
copyFileSync(
  new URL("../src/local-storage-guest.js", import.meta.url),
  new URL("../dist/local-storage-guest.js", import.meta.url),
);
