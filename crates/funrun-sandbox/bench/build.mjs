// node bench/build.mjs <zyrk checkout> <out.js>
// Bundles zyrk-program.mts like the SDK build (IIFE, globalName "__app").
import { pathToFileURL } from "node:url";
const [zyrk, out] = process.argv.slice(2);
const { build } = await import(pathToFileURL(`${zyrk}/node_modules/esbuild/lib/main.js`).href);
await build({
  entryPoints: [new URL("./zyrk-program.mts", import.meta.url).pathname],
  bundle: true, format: "iife", globalName: "__app", platform: "browser", target: "es2022",
  minify: true, outfile: out, alias: { zyrk: zyrk }, nodePaths: [`${zyrk}/node_modules`], logLevel: "warning",
});
