// Bundles of examples/fresh_isolates_bench.rs, with the real SDK build:
//   node crates/funrun-sandbox/bench/build-fresh.mjs <out dir>
// (build the SDK first: cd funrun/sdk && npm ci && npm run build).
// Writes fresh.js (bench/fresh-isolates.ts), fresh-effect-small.js and
// fresh-effect-big.js (the same program plus a part or all of `effect`, the
// SDK's own dependency, as a stand-in for customers' libraries), and the SDK
// examples and e2e program.
import { cp, mkdir, rm, writeFile, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const repo = resolve(here, "../../..");
const sdk = join(repo, "funrun/sdk");
const out = resolve(process.argv[2]);
const { buildProgram } = await import(pathToFileURL(join(sdk, "dist/build.js")).href);
// Inside the SDK directory, so that `effect` resolves from its node_modules.
const tmp = join(sdk, ".bench-fresh");
await rm(tmp, { recursive: true, force: true });
await mkdir(tmp, { recursive: true });
const source = await readFile(join(here, "fresh-isolates.ts"), "utf8");
const variants = {
  fresh: "",
  "fresh-effect-small":
    'import { Effect, pipe } from "effect";\n(globalThis as any).__lib = Effect.runSync(pipe(Effect.succeed(20), Effect.map((n) => n + 1)));\n',
  "fresh-effect-big":
    'import * as E from "effect";\n(globalThis as any).__lib = Object.keys(E).length + E.Effect.runSync(E.Effect.succeed(1));\n',
};
const entries = {};
for (const [name, prefix] of Object.entries(variants)) {
  const file = join(tmp, `${name}.ts`);
  await writeFile(file, prefix + source);
  entries[name] = file;
}
entries["wallet-history"] = join(sdk, "examples/wallet-history.ts");
entries["backtest-grid"] = join(sdk, "examples/backtest-grid.ts");
entries["volume-subscription"] = join(sdk, "examples/volume-subscription.ts");
entries.e2e = join(repo, "crates/funrun/tests/e2e/e2e.ts");
await mkdir(out, { recursive: true });
try {
  for (const [name, entry] of Object.entries(entries)) {
    for (const minify of [false, true]) {
      let built;
      try {
        built = await buildProgram(entry, { typecheck: false, minify });
      } catch (e) {
        // Over the 1 MiB bundle limit unminified: only the minified one.
        console.error(`${name}${minify ? ".min" : ""}: ${e.message}`);
        continue;
      }
      const { code, warnings } = built;
      if (warnings.length) console.error(`${name}: ${warnings.join("; ")}`);
      const file = `${name}${minify ? ".min" : ""}.js`;
      await writeFile(join(out, file), code);
      console.log(file, code.length);
    }
  }
} finally {
  await rm(tmp, { recursive: true, force: true });
}
