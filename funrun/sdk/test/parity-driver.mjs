// Local side of crates/funrun-sandbox/tests/local_parity.rs (not a node:test
// file). Usage: node parity-driver.mjs <work dir>
//
// <work>/cases.json: { bundle, cases: [{ name, read, responses, runs: [{ fn, args }] }],
//                      replays: [{ subscription, sinceMs, untilMs }],
//                      data: { answers: [{ path, query, status, body }], mint, quote,
//                              search, bad, args } }
// For each case: `exportHistory` writes <work>/data from the recorded answers
// of the export route (u32 LE length + frame, served in order, as the real
// route answers the same `after_hour` sequence), then `runLocal` runs the
// bundle on it. Then each replay runs on the whole data directory.
// Prints { runs: [{ case, fn, resultText | error }], replays: [{ subscription,
// progress, deliveries: [{ args, resultText }] }] } on stdout.
import { readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import {
  exportHistory,
  exportTotals,
  exportVolumeSearch,
} from "../dist/export.js";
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
// ctx.data: `exportTotals` and `exportVolumeSearch` write <work>/data from
// the recorded answers of the JSON routes (any other request fails; refused
// searches are saved as their errors), then the `data` function runs on it,
// and `dataUncaught`; then `data` again without the info file, as an older
// export left it.
let dataRun = null;
if (spec.data) {
  const d = spec.data;
  const key = (path, query) =>
    `${path}?${query
      .map(([k, v]) => `${k}=${v}`)
      .sort()
      .join("&")}`;
  const answers = new Map(d.answers.map((a) => [key(a.path, a.query), a]));
  const fetch = async (url) => {
    const u = new URL(url);
    const a = answers.get(key(u.pathname, [...u.searchParams]));
    if (a === undefined) throw new Error(`unexpected request ${u}`);
    return new Response(a.body, {
      status: a.status,
      headers: { "content-type": "application/json" },
    });
  };
  const warnings = [];
  const connection = {
    url: "http://parity.local",
    apiKey: "parity",
    fetch,
    onWarning: (m) => warnings.push(m),
  };
  await exportTotals(connection, data, d.mint);
  await exportTotals(connection, data, d.mint, d.quote);
  await exportVolumeSearch(connection, data, d.search);
  for (const bad of d.bad) await exportVolumeSearch(connection, data, bad);
  if (warnings.length !== d.bad.length)
    throw new Error(`warnings: ${JSON.stringify(warnings)}`);
  const run = await runLocal({ code }, "data", d.args, { data });
  if (run.status !== "succeeded")
    throw new Error(`data: ${JSON.stringify(run.error)}`);
  const uncaught = await runLocal({ code }, "dataUncaught", d.args, { data });
  rmSync(join(data, "info"), { recursive: true });
  const older = await runLocal({ code }, "data", d.args, { data });
  dataRun = {
    resultText: run.resultText,
    uncaught: uncaught.error,
    olderInfo: JSON.parse(older.resultText).info,
  };
}
process.stdout.write(JSON.stringify({ runs, replays, data: dataRun }));
