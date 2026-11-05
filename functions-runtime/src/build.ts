import { build } from "esbuild";
import ts from "typescript";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { writeFile, mkdir } from "node:fs/promises";
import { sandbox } from "./sandbox.js";
import { fault, limits, manifest } from "./protocol.js";

export async function buildProgram(entry: string): Promise<string> {
  const source = resolve(entry);
  const sdk = fileURLToPath(new URL("./sdk.d.ts", import.meta.url));
  const program = ts.createProgram([source], {
    strict: true,
    noEmit: true,
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    lib: ["lib.es2022.d.ts"],
    types: [],
    skipLibCheck: true,
    paths: { "@johannc-dev/zyrk": [sdk] },
  });
  const errors = ts.getPreEmitDiagnostics(program);
  if (errors.length)
    throw new Error(
      ts.formatDiagnosticsWithColorAndContext(errors, {
        getCanonicalFileName: (f) => f,
        getCurrentDirectory: () => process.cwd(),
        getNewLine: () => "\n",
      }),
    );
  const built = await build({
    entryPoints: [source],
    bundle: true,
    format: "iife",
    globalName: "__app",
    platform: "browser",
    target: "es2022",
    write: false,
    sourcemap: false,
    logLevel: "silent",
    plugins: [
      {
        name: "functions-sdk",
        setup(builder) {
          builder.onResolve({ filter: /^@johannc-dev\/zyrk$/ }, () => ({
            path: fileURLToPath(new URL("./sdk.js", import.meta.url)),
          }));
        },
      },
    ],
  });
  const code = built.outputFiles[0]?.text;
  if (!code) throw new Error("Empty bundle");
  if (Buffer.byteLength(code) > limits.bundleBytes)
    throw fault("limit", "bundle_too_large");
  const checked = await sandbox(
    {
      code,
      mode: "validate",
      function: "",
      args: null,
      execution: { id: "local-validation", version: "local", attempt: 1 },
    },
    async () => null,
  );
  manifest.parse(checked.value);
  return code;
}
export async function writeBundle(entry: string): Promise<string> {
  const code = await buildProgram(entry);
  await mkdir(".functions", { recursive: true });
  await writeFile(".functions/program.js", code);
  return code;
}
