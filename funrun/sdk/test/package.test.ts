import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";

// What `npm publish` ships (dist/, built by `npm test` first) names nothing
// of the private server repository.
test("the published files name no internal path", () => {
  const dist = new URL("../dist/", import.meta.url);
  const files: [string, string][] = readdirSync(dist).map(
    (name): [string, string] => [
      name,
      readFileSync(new URL(name, dist), "utf8"),
    ],
  );
  files.push([
    "README.md",
    readFileSync(new URL("../README.md", import.meta.url), "utf8"),
  ]);
  files.push([
    "package.json",
    readFileSync(new URL("../package.json", import.meta.url), "utf8"),
  ]);
  for (const [name, text] of files) {
    for (const needle of ["crates/", "zyrk-vrpc", "docs/", "feat/"])
      assert.ok(!text.includes(needle), `${name} contains ${needle}`);
    if (name.endsWith(".js"))
      assert.ok(!/\/\*\*|^\s*\/\/ /m.test(text), `${name} has comments`);
  }
});
