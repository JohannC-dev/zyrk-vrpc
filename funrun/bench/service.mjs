// The walletBacktest workload through the real funrun service (orchestrator
// + V8 sandbox process, HTTP API), on the captured pages of `capture.mjs`.
//
//   cargo build --release -p funrun-sandbox --bins --examples
//   cargo build --release -p funrun --examples
//   (cd ../sdk && npm ci && npm run build)
//   node service.mjs [runs]
//
// Builds `entry.ts` with the SDK 0.2 build, turns `data/pages.json` into the
// sandbox's column fixture, then runs `target/release/examples/bench_service`.
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const root = join(here, "../..");
const release = join(root, "target/release/examples");
const runs = process.argv[2] ?? "5";
const pages = process.env.BENCH_PAGES ?? join(here, "data/pages.json");

const { buildProgram } = await import(join(root, "funrun/sdk/dist/build.js"));
const tmp = mkdtempSync(join(tmpdir(), "funrun-bench-"));
const { code, bytes } = await buildProgram(join(here, "entry.ts"), {
  typecheck: false,
  minify: true,
});
const bundle = join(tmp, "bundle.js");
writeFileSync(bundle, code);

const fixture = join(tmp, "fixture.json");
const data = JSON.parse(
  execFileSync(
    join(release, "zyrk_bench"),
    [pages, "--write-fixture", fixture],
    {
      encoding: "utf8",
    },
  ),
);
const out = execFileSync(
  join(release, "bench_service"),
  [
    fixture,
    bundle,
    data.wallet,
    String(data.sinceMs),
    String(data.untilMs),
    runs,
  ],
  { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] },
);
const report = JSON.parse(out.trim().split("\n").at(-1));
console.log(
  JSON.stringify({
    bundleKb: Math.round(bytes / 1024),
    rows: data.rows,
    ...report,
  }),
);
