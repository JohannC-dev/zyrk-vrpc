// Local side of crates/funrun-sandbox/tests/local_parity.rs (not a node:test
// file). Usage: node parity-driver.mjs <work dir>
//
// <work>/cases.json: { bundle, cases: [{ name, read, responses, runs: [{ fn, args }] }],
//                      replays: [{ subscription, sinceMs, untilMs }] }
// For each case: `exportHistory` writes <work>/data from the recorded answers
// of the export route (u32 LE length + frame, served in order, as the real
// route answers the same `after_hour` sequence), then `runLocal` runs the
// bundle on it. Then each replay runs on the whole data directory.
// Prints { runs: [{ case, fn, resultText | error }], replays: [{ subscription,
// progress, deliveries: [{ args, resultText }] }] } on stdout.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { exportHistory } from "../dist/export.js";
import { LocalRunner, runLocal } from "../dist/local.js";

const work = process.argv[2];
const spec = JSON.parse(readFileSync(join(work, "cases.json"), "utf8"));
const code = readFileSync(join(work, spec.bundle), "utf8");
const data = join(work, "data");

function frames(file) {
  const bytes = readFileSync(join(work, file));
  const out = [];
  for (let at = 0; at < bytes.length; ) {
    const n = bytes.readUInt32LE(at);
    out.push(bytes.subarray(at + 4, at + 4 + n));
    at += 4 + n;
  }
  return out;
}

const runs = [];
for (const c of spec.cases) {
  const answers = frames(c.responses);
  let next = 0;
  const fetch = async () => {
    const body = answers[next++];
    if (body === undefined) throw new Error(`${c.name}: no more answers`);
    return new Response(body, {
      headers: { "content-type": "application/vnd.zyrk.hour" },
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
    runs.push({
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

const replays = [];
const runner = await LocalRunner.load({ code }, { data });
for (const r of spec.replays ?? []) {
  const replay = await runner.replay(r);
  if (replay.status !== "succeeded")
    throw new Error(
      `replay ${r.subscription}: ${JSON.stringify(replay.error)}`,
    );
  replays.push({
    subscription: r.subscription,
    progress: replay.progress,
    deliveries: replay.runs.map((run) => ({
      args: run.executions[0].args,
      resultText: run.resultText,
    })),
  });
}
process.stdout.write(JSON.stringify({ runs, replays }));
