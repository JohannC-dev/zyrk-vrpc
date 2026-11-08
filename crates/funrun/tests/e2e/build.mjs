// Builds the end-to-end bundles with the real SDK 0.2 build:
//   node build.mjs <sdk dir> <out dir>
// Writes <out>/<name>.js for the SDK examples and the programs of this
// directory, and prints their names. The SDK must be built (`npm run build`).
import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { pathToFileURL, fileURLToPath } from "node:url";

const [sdk, out] = process.argv.slice(2).map((p) => resolve(p));
const { buildProgram } = await import(pathToFileURL(join(sdk, "dist/build.js")).href);
const here = fileURLToPath(new URL(".", import.meta.url));
const entries = {
  "wallet-history": join(sdk, "examples/wallet-history.ts"),
  "backtest-grid": join(sdk, "examples/backtest-grid.ts"),
  "volume-subscription": join(sdk, "examples/volume-subscription.ts"),
  e2e: join(here, "e2e.ts"),
};
await mkdir(out, { recursive: true });
for (const [name, entry] of Object.entries(entries)) {
  const { code, warnings } = await buildProgram(entry, { typecheck: false });
  if (warnings.length) throw new Error(`${name}: ${warnings.join("; ")}`);
  await writeFile(join(out, `${name}.js`), code);
  console.log(name);
}
