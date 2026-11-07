import { build } from "esbuild";
import ts from "typescript";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { writeFile, mkdir } from "node:fs/promises";
import { Effect } from "effect";
import { MAX_BUNDLE_BYTES } from "./contracts.js";
import { BuildError } from "./errors.js";

export { BuildError } from "./errors.js";

export const BUNDLE_PATH = ".functions/program.js";

const message = (cause: unknown) =>
  cause instanceof Error ? cause.message : String(cause);

/** Type-checks the entry against the SDK types; fails with formatted diagnostics. */
export const typecheck = (entry: string): Effect.Effect<void, BuildError> =>
  Effect.suspend(() => {
    const sdk = fileURLToPath(new URL("./sdk.d.ts", import.meta.url));
    const program = ts.createProgram([resolve(entry)], {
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
    const diagnostics = ts.getPreEmitDiagnostics(program);
    if (diagnostics.length === 0) return Effect.void;
    return Effect.fail(
      new BuildError({
        stage: "typecheck",
        message: ts.formatDiagnosticsWithColorAndContext(diagnostics, {
          getCanonicalFileName: (f) => f,
          getCurrentDirectory: () => process.cwd(),
          getNewLine: () => "\n",
        }),
      }),
    );
  });

/** Bundles the entry into a single IIFE for the QuickJS guest. */
export const bundle = Effect.fnUntraced(function* (
  entry: string,
): Effect.fn.Return<string, BuildError> {
  const built = yield* Effect.tryPromise({
    try: () =>
      build({
        entryPoints: [resolve(entry)],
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
      }),
    catch: (cause) =>
      new BuildError({ stage: "bundle", message: message(cause) }),
  });
  const code = built.outputFiles[0]?.text;
  if (!code)
    return yield* new BuildError({ stage: "bundle", message: "Empty bundle" });
  const bytes = Buffer.byteLength(code);
  if (bytes > MAX_BUNDLE_BYTES)
    return yield* new BuildError({
      stage: "size",
      message: `bundle_too_large: ${bytes} bytes (max ${MAX_BUNDLE_BYTES})`,
    });
  return code;
});

/** Type-checks then bundles the entry. */
export const buildProgramEffect = (entry: string) =>
  typecheck(entry).pipe(Effect.andThen(bundle(entry)));

/** Builds and writes the bundle to `.functions/program.js`. */
export const writeBundleEffect = (entry: string) =>
  buildProgramEffect(entry).pipe(
    Effect.tap((code) =>
      Effect.tryPromise({
        try: async () => {
          await mkdir(".functions", { recursive: true });
          await writeFile(BUNDLE_PATH, code);
        },
        catch: (cause) =>
          new BuildError({ stage: "write", message: message(cause) }),
      }),
    ),
  );

const run = <A>(effect: Effect.Effect<A, BuildError>) =>
  Effect.runPromise(effect);

/** Promise API: rejects with a `BuildError`. */
export function buildProgram(entry: string): Promise<string> {
  return run(buildProgramEffect(entry));
}
/** Promise API: rejects with a `BuildError`. */
export function writeBundle(entry: string): Promise<string> {
  return run(writeBundleEffect(entry));
}
