// Local side of crates/funrun-sandbox/tests/local_parity.rs (not a node:test
// file). Usage: node parity-driver.mjs <work dir>
//
// <work>/cases.json: { bundle, cases: [{ name, read, responses, runs: [{ fn, args }] }] }
// For each case: `exportHistory` writes <work>/data from the recorded answers
// of the export route (one JSON per line, served in order, as the real route
// would answer the same `after_hour` sequence), then `runLocal` runs the
// bundle on it. Prints [{ case, fn, resultText | error }] on stdout.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { exportHistory } from "../dist/export.js";
import { runLocal } from "../dist/local.js";

const work = process.argv[2];
const spec = JSON.parse(readFileSync(join(work, "cases.json"), "utf8"));
const code = readFileSync(join(work, spec.bundle), "utf8");
const data = join(work, "data");
const out = [];
for (const c of spec.cases) {
  const answers = readFileSync(join(work, c.responses), "utf8")
    .split("\n")
    .filter(Boolean);
  let next = 0;
  let last = null;
  const fetch = async (url) => {
    const after = url.searchParams.get("after_hour");
    if (String(last) !== String(after))
      throw new Error(`${c.name}: asked after_hour=${after}, expected ${last}`);
    const body = answers[next++];
    if (body === undefined) throw new Error(`${c.name}: no more answers`);
    const batch = JSON.parse(body).batch;
    if (batch) last = batch.hour;
    return new Response(body, {
      headers: { "content-type": "application/json" },
    });
  };
  await exportHistory(
    { url: "http://parity.local", apiKey: "parity", fetch },
    data,
    c.read,
  );
  if (next !== answers.length)
    throw new Error(`${c.name}: ${answers.length - next} answers unused`);
  for (const r of c.runs) {
    const run = await runLocal({ code }, r.fn, r.args, { data });
    out.push({
      case: c.name,
      fn: r.fn,
      args: r.args,
      ...(run.status === "succeeded"
        ? { resultText: run.resultText }
        : { error: run.error }),
      warnings: run.warnings,
    });
  }
}
process.stdout.write(JSON.stringify(out));
