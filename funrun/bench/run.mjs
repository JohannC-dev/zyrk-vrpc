// Runs the walletBacktest workload of ./entry.ts on captured data:
//   - V8 + columns: the SDK 0.2 program, fed hour batches (funrun v2);
//   - V8 + JSON: the 0.1 path (JSON pages + zod) on V8;
//   - QuickJS + JSON: the 0.1 path on QuickJS, like functions-runtime today
//     (only if the optional dependency quickjs-emscripten is installed).
//
//   node run.mjs [runs=3] [data/pages.json]
//
// Hour batches are built once, outside the timed part: they stand in for the
// Rust reader (crates/history-columns), whose cost is measured separately.
import { readFileSync } from "node:fs";
import vm from "node:vm";
import { build } from "esbuild";

const here = new URL(".", import.meta.url);
const runs = Number(process.argv[2] ?? 3);
const dataPath = process.argv[3] ?? new URL("data/pages.json", here);
let data;
try {
  data = JSON.parse(readFileSync(dataPath, "utf8"));
} catch {
  console.error(
    `No dataset at ${dataPath}: run capture.mjs first (see README.md).`,
  );
  process.exit(1);
}
const { wallet, sinceMs, untilMs, walletPages, marketPages } = data;

const bundle = (
  await build({
    entryPoints: [new URL("entry.ts", here).pathname],
    bundle: true,
    format: "iife",
    globalName: "bench",
    platform: "neutral",
    mainFields: ["module", "main"],
    target: "es2023",
    write: false,
    minify: true,
  })
).outputFiles[0].text;

// ------------------------------------------------ JSON pages -> hour batches

const num = (v) =>
  v === null || v === undefined || v === "" ? NaN : Number(v);
function toBatches(items) {
  const byHour = new Map();
  for (const o of items) {
    const [hour, line, op] = o.order
      ? o.order.ord.split(":").map(Number)
      : [Math.floor(o.time.ms / 3600000), 0, 0];
    if (!byHour.has(hour)) byHour.set(hour, []);
    byHour.get(hour).push({ o, line, op });
  }
  return [...byHour.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([hour, rows]) => {
      rows.sort((a, b) => a.line - b.line || a.op - b.op);
      const n = rows.length,
        addresses = [],
        index = new Map();
      const id = (s) => {
        let i = index.get(s);
        if (i === undefined) {
          i = addresses.length;
          addresses.push(s);
          index.set(s, i);
        }
        return i;
      };
      const b = {
        hour,
        source: "sealed",
        complete: true,
        skipped: 0,
        length: n,
        addresses,
        line: new Uint32Array(n),
        op: new Uint16Array(n),
        slot: new Float64Array(n),
        timeMs: new Float64Array(n),
        receivedMs: new Float64Array(n),
        side: new Uint8Array(n),
        protocol: new Uint8Array(n),
        mint: new Uint32Array(n),
        pool: new Int32Array(n),
        trader: new Int32Array(n),
        quoteMint: new Uint32Array(n),
        tokenRaw: new BigUint64Array(n),
        tokenDecimals: new Uint8Array(n),
        quoteRaw: new BigUint64Array(n),
        quoteDecimals: new Uint8Array(n),
        tokenAmount: new Float64Array(n),
        quoteAmount: new Float64Array(n),
        priceSol: new Float64Array(n),
        priceUsd: new Float64Array(n),
        quotePriceUsd: new Float64Array(n),
        usdValue: new Float64Array(n),
      };
      rows.forEach(({ o, line, op }, i) => {
        b.line[i] = line;
        b.op[i] = op;
        b.slot[i] = num(o.order?.slot);
        b.timeMs[i] = o.time.ms;
        b.receivedMs[i] = num(o.time.receivedMs);
        b.side[i] = o.side === "sell" ? 1 : 0;
        b.protocol[i] = o.protocol === "pumpswap" ? 1 : 0;
        b.mint[i] = id(o.mint);
        b.pool[i] = o.pool ? id(o.pool) : -1;
        b.trader[i] = o.trader ? id(o.trader) : -1;
        b.quoteMint[i] = id(o.quote.mint);
        b.tokenRaw[i] = BigInt(o.token.raw);
        b.tokenDecimals[i] = o.token.decimals;
        b.quoteRaw[i] = BigInt(o.quote.raw);
        b.quoteDecimals[i] = o.quote.decimals;
        b.tokenAmount[i] = Number(o.token.amount);
        b.quoteAmount[i] = Number(o.quote.amount);
        b.priceSol[i] = num(o.prices?.priceSol?.value);
        b.priceUsd[i] = num(o.prices?.priceUsd?.value);
        b.quotePriceUsd[i] = num(o.prices?.quotePriceUsd?.value);
        b.usdValue[i] = num(o.usdValue);
      });
      return b;
    });
}
const walletBatches = toBatches(
  walletPages.flatMap((t) => JSON.parse(t).items),
);
const tokenBatches = new Map();
for (const text of marketPages) {
  const items = JSON.parse(text).items;
  if (items.length) tokenBatches.set(items[0].mint, toBatches(items));
}
const allBatches = [...walletBatches, ...[...tokenBatches.values()].flat()];
const columnBytes = allBatches.reduce(
  (a, b) =>
    a +
    Object.values(b).reduce(
      (s, v) => s + (ArrayBuffer.isView(v) ? v.byteLength : 0),
      0,
    ) +
    b.addresses.reduce((s, x) => s + x.length, 0),
  0,
);
const jsonBytes = [...walletPages, ...marketPages].reduce(
  (a, t) => a + t.length,
  0,
);

// A ctx with only what walletBacktest reads, serving the prebuilt batches.
const iterate = (batches) =>
  (async function* () {
    yield* batches;
  })();
const ctx = {
  execution: {
    id: "bench",
    workflow: "bench",
    program: "bench",
    version: "bench",
    attempt: 1,
  },
  data: {
    walletTrades: (w) => iterate(w === wallet ? walletBatches : []),
    tokenTrades: (mint) => iterate(tokenBatches.get(mint) ?? []),
  },
};

// ------------------------------------------------------------- variants --

async function v8Columns() {
  const context = vm.createContext({});
  const t0 = performance.now();
  vm.runInContext(bundle, context);
  const loadMs = performance.now() - t0;
  context.ctx = ctx;
  context.args = { wallet, sinceMs, untilMs };
  const out = await vm.runInContext(
    "bench.default.functions.walletBacktest(ctx, args)",
    context,
  );
  return {
    variant: "V8 + columns (0.2)",
    loadMs,
    wallMs: performance.now() - t0,
    ...JSON.parse(JSON.stringify(out)),
  };
}

function v8Json() {
  const context = vm.createContext({});
  const t0 = performance.now();
  vm.runInContext(bundle, context);
  const loadMs = performance.now() - t0;
  context.args = [wallet, untilMs, walletPages, marketPages];
  const out = vm.runInContext("bench.fromJson(...args)", context);
  return {
    variant: "V8 + JSON (0.1 API)",
    loadMs,
    wallMs: performance.now() - t0,
    ...JSON.parse(JSON.stringify(out)),
  };
}

let getQuickJS = null;
try {
  ({ getQuickJS } = await import("quickjs-emscripten"));
} catch {}
async function quickjsJson() {
  const QuickJS = await getQuickJS();
  const runtime = QuickJS.newRuntime();
  runtime.setMemoryLimit(1024 * 1024 * 1024);
  const vmq = runtime.newContext();
  const t0 = performance.now();
  vmq.unwrapResult(vmq.evalCode(bundle)).dispose();
  const loadMs = performance.now() - t0;
  const args = [vmq.newString(wallet), vmq.newNumber(untilMs)];
  for (const list of [walletPages, marketPages]) {
    const array = vmq.newArray();
    list.forEach((t, i) => {
      const s = vmq.newString(t);
      vmq.setProp(array, i, s);
      s.dispose();
    });
    args.push(array);
  }
  const benchObj = vmq.getProp(vmq.global, "bench");
  const fn = vmq.getProp(benchObj, "fromJson");
  const res = vmq.unwrapResult(vmq.callFunction(fn, vmq.undefined, ...args));
  const out = vmq.dump(res);
  [res, fn, benchObj, ...args].forEach((h) => h.dispose());
  const wallMs = performance.now() - t0;
  vmq.dispose();
  runtime.dispose();
  return { variant: "QuickJS + JSON (v1 today)", loadMs, wallMs, ...out };
}

// ---------------------------------------------------------------- report --

console.log(
  JSON.stringify({
    bundleKb: Math.round(bundle.length / 1024),
    jsonMb: +(jsonBytes / 1e6).toFixed(1),
    columnsMb: +(columnBytes / 1e6).toFixed(1),
    walletTrades: walletBatches.reduce((a, b) => a + b.length, 0),
    marketTrades: [...tokenBatches.values()]
      .flat()
      .reduce((a, b) => a + b.length, 0),
    hourBatches: allBatches.length,
  }),
);
const variants = [v8Columns, v8Json, ...(getQuickJS ? [quickjsJson] : [])];
if (!getQuickJS)
  console.log("(quickjs-emscripten not installed: QuickJS variant skipped)");
const samples = new Map();
for (let r = 0; r < runs; r++)
  for (const variant of variants) {
    const s = await variant();
    if (!samples.has(s.variant)) samples.set(s.variant, []);
    samples.get(s.variant).push(s);
  }

const medianOf = (xs) =>
  [...xs].sort((a, b) => a - b)[Math.floor((xs.length - 1) / 2)];
const rows = [...samples].map(([variant, list]) => ({
  variant,
  decodeMs: medianOf(list.map((s) => s.timings.decodeMs)),
  computeMs: medianOf(list.map((s) => s.timings.totalMs - s.timings.decodeMs)),
  totalMs: medianOf(list.map((s) => s.timings.totalMs)),
  loadMs: Math.round(medianOf(list.map((s) => s.loadMs))),
  result: JSON.stringify(list[0].result),
}));
console.log(
  `\nMedian of ${runs} run(s), in ms (guest-side timings, Date.now resolution):`,
);
console.table(rows.map(({ result, ...r }) => r));
const results = new Set(rows.map((r) => r.result));
console.log(
  results.size === 1
    ? `Same result in every variant: ${rows[0].result}`
    : "RESULTS DIFFER:",
  ...(results.size === 1 ? [] : rows.map((r) => `${r.variant}: ${r.result}`)),
);
console.log(`
Reference (docs/FUNRUN_V2.md, 2026-11-08, zyrk's real engine, same data):
  QuickJS + JSON (v1 today)  decode ~950  compute ~1700  total ~2900
  V8 + JSON                  decode ~150  compute  ~180  total  ~350
  V8 + columns               decode  ~20  compute  ~170  total  ~190
Compute differs here: ./engine.ts is a minimal stand-in, not zyrk's engine.
Decode is the comparable part (same data, same parsing).`);
if (results.size !== 1) process.exitCode = 1;
