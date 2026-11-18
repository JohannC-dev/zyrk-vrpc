import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";

// What `npm publish` ships (dist/, built by `npm test` first, README.md,
// package.json) names nothing internal: no repository path, no component,
// no internal file format, no Rust path. Word boundaries keep ordinary
// words ("trusted", "history") legal.
const FORBIDDEN: readonly [string, RegExp][] = [
  ["a repository path", /crates\/|docs\/|feat\/|zyrk-vrpc/],
  ["a component name", /\b(funrun|token-api|thp2|history2)\b/i],
  ["a component name", /\bhistory[-_]columns\b/i],
  ["an internal file format", /\.t2\b/],
  ["a Rust path", /\b[A-Za-z_][A-Za-z0-9_]*::[A-Za-z_]/],
  ["an external product", /\blakebed\b/i],
];

const published = (): [string, string][] => {
  const dist = new URL("../dist/", import.meta.url);
  const files = readdirSync(dist).map((name): [string, string] => [
    `dist/${name}`,
    readFileSync(new URL(name, dist), "utf8"),
  ]);
  for (const name of ["README.md", "package.json"])
    files.push([
      name,
      readFileSync(new URL(`../${name}`, import.meta.url), "utf8"),
    ]);
  return files;
};

test("the published files name nothing internal", () => {
  const files = published();
  assert.ok(
    files.some(([name]) => name === "dist/sdk.d.ts"),
    "build first",
  );
  for (const [name, text] of files)
    for (const [what, pattern] of FORBIDDEN) {
      const found = pattern.exec(text);
      assert.equal(found, null, `${name} contains ${what}: ${found?.[0]}`);
    }
});

test("the forbidden names do not flag ordinary words", () => {
  const ordinary =
    "trusted history of hosted functions, history columns, at 12:30, IPv6 ::1, " +
    "the docs of the SDK, a .tsx file, @johannc-dev/zyrk";
  for (const [what, pattern] of FORBIDDEN)
    assert.equal(pattern.exec(ordinary), null, what);
  for (const bad of [
    "crates/funrun/src/x.rs",
    "funrun v2",
    "Funrun",
    "tokens.t2",
    "history_columns::export",
    "funrun_sandbox::natives::batch_bytes",
    "Lakebed's storage",
    "the thp2 directory",
  ])
    assert.ok(
      FORBIDDEN.some(([, pattern]) => pattern.test(bad)),
      `${bad} should be refused`,
    );
});
