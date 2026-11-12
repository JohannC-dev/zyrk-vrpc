// Order probe of the batched history reads (`FUNRUN_BATCH_READS`), on the
// real bootstrap: `node research/auto-batch/batch-order.mjs`.
// Runs each scenario with the switch off and on, with fake natives (each
// read returns the next hour of its scope; three hours per scope), and
// prints what the guest saw. "DIFFERS" lines are the changes user code can
// observe; the reads made (log `R`) are the same in both in these scenarios
// (across tasks their global order may differ: docs/READ_PATH.md section 4).
import { readFileSync } from "node:fs";
import vm from "node:vm";

const bootstrap = readFileSync(new URL("../../crates/funrun-sandbox/src/bootstrap.js", import.meta.url), "utf8");

function run(batch, body) {
  const context = vm.createContext({});
  const seen = [];
  const reads = [];
  const hints = [];
  let hinted = [];
  const N = {
    maxDepth: 4,
    batchReads: batch,
    fail: (code, message) => Object.assign(new Error(message), { code }),
    op: (text, awaited) => {
      const op = JSON.parse(text);
      const name = Object.keys(op)[0];
      reads.push("op:" + name + (op.Log ? "=" + op.Log.value : ""));
      return awaited ? context.Promise.resolve(null) : undefined;
    },
    read: (kind, key, since, until, side, ap, sigs, after) => {
      if (key === "bad") throw N.fail("history_unavailable", "boom " + key);
      const hour = after === null ? 1 : after + 1;
      reads.push(key + "@" + hour);
      return hour > 3 ? null : { hour, key };
    },
    hint: (...args) => {
      if (args.length === 0) {
        hints.push(hinted.join("+"));
        hinted = [];
      } else hinted.push(args[1] + "@" + (args[7] === null ? 1 : args[7] + 1));
    },
    totals: (mint) => {
      reads.push("totals:" + mint);
      return { mint };
    },
    info: (mint) => {
      reads.push("info:" + mint);
      return { mint };
    },
    volume: () => {
      reads.push("volume");
      return { nextCursor: null };
    },
    encode: () => new Uint8Array(0),
    decode: () => "",
    random: () => {},
    b64encode: () => "",
    b64decodeInto: () => 0,
  };
  const api = vm.runInContext(bootstrap, context)(N);
  context.__app = {
    default: {
      functions: {
        f: new vm.Script("(" + body + ")").runInContext(context),
      },
    },
  };
  context.log = (x) => seen.push(x);
  context.readsSoFar = () => reads.filter((r) => !r.startsWith("op:")).length;
  return api
    .start("f", "null", JSON.stringify({ id: "e" }))
    .then(
      (r) => ({ seen: seen.join(","), result: r, reads: reads.join(" "), hints: hints.join(" | ") }),
      (e) => ({ seen: seen.join(","), result: "ERR " + e.message, reads: reads.join(" "), hints: hints.join(" | ") }),
    );
}

const W = "{ sinceMs: 0, untilMs: 1 }";
const it = (k) => `ctx.data.tokenTrades(${JSON.stringify(k)}, ${W})[Symbol.asyncIterator]()`;
const scenarios = {
  "Promise.all, one hour each": `async (ctx) => { const hs = await Promise.all(["a","b","c"].map(async (k) => (await ${it("K")}.next()).value.hour)); log(hs.join("")); }`.replaceAll('"K"', "k"),
  "for await in 3 tasks": `async (ctx) => { await Promise.all(["a","b","c"].map(async (k) => { for await (const b of ctx.data.tokenTrades(k, ${W})) log(k + b.hour); })); }`,
  "sequential loop": `async (ctx) => { for (const k of ["a","b"]) for await (const b of ctx.data.tokenTrades(k, ${W})) log(k + b.hour); }`,
  "then vs other microtask": `async (ctx) => { ${it("a")}.next(); const p = ${it("b")}.next(); p.then(() => log("read")); Promise.resolve().then(() => log("other")); await p; }`,
  "race(read, resolved)": `async (ctx) => { ${it("a")}.next(); const w = await Promise.race([${it("b")}.next(), Promise.resolve("resolved")]); log(typeof w === "string" ? w : "read"); }`,
  "race, first read of the turn": `async (ctx) => { const w = await Promise.race([${it("b")}.next(), Promise.resolve("resolved")]); log(typeof w === "string" ? w : "read"); }`,
  "push order, mixed tasks": `async (ctx) => { const out = []; const cached = async (k) => k; await Promise.all([(async () => out.push((await ${it("a")}.next()).value.key))(), (async () => out.push((await ${it("b")}.next()).value.key))(), (async () => out.push(await cached("cached")))()]); log(out.join("+")); }`,
  "sync code after next": `async (ctx) => { const i = ${it("a")}; const j = ${it("b")}; i.next(); const p = j.next(); log("reads " + readsSoFar()); await p; log("reads " + readsSoFar()); }`,
  "state / storage op in batch": `async (ctx) => { ${it("a")}.next(); const p = ${it("b")}.next(); const s = ctx.state.get("k"); const g = ctx.storage.short.head("x"); await Promise.all([p, s, g]); }`,
  "op answered before read": `async (ctx) => { ${it("a")}.next(); const order = []; const p = ${it("b")}.next().then(() => order.push("read")); const s = ctx.state.get("k").then(() => order.push("state")); await Promise.all([p, s]); log(order.join(",")); }`,
  "two next() on one iterator": `async (ctx) => { ${it("z")}.next(); const i = ${it("a")}; const [x, y] = await Promise.all([i.next(), i.next()]); log(x.value.hour + "," + y.value.hour); }`,
  "next() past the end": `async (ctx) => { ${it("z")}.next(); const i = ${it("a")}; const r = await Promise.all([i.next(), i.next(), i.next(), i.next(), i.next()]); log(r.map((x) => x.done ? "end" : x.value.hour).join("")); }`,
  "return() between next() calls": `async (ctx) => { ${it("z")}.next(); const i = ${it("a")}; const order = []; const ps = [i.next().then((r) => order.push("n" + r.value?.hour)), i.return(7).then((r) => order.push("r" + r.value)), i.next().then((r) => order.push(r.done ? "end" : "n"))]; await Promise.all(ps); log(order.join(",")); }`,
  "tokenTotals after next": `async (ctx) => { ${it("a")}.next(); const p = ${it("b")}.next(); const t = ctx.data.tokenTotals("m"); await p; await t; }`,
  "tokenInfo / volumeSearch in batch": `async (ctx) => { ${it("a")}.next(); const p = ${it("b")}.next(); const i = ctx.data.tokenInfo("m"); const v = ctx.data.volumeSearch({ q: 1 })[Symbol.asyncIterator]().next(); await Promise.all([p, i, v]); }`,
  "ctx.log and console in batch": `async (ctx) => { ${it("a")}.next(); const p = ${it("b")}.next(); console.log("x"); await p; console.log("y"); }`,
  "error on its own promise": `async (ctx) => { const ps = ["a","bad","c"].map((k) => ${it("K")}.next().then((r) => "ok" + r.value.hour, (e) => e.message)); log((await Promise.all(ps)).join(",")); }`.replaceAll('"K"', "k"),
  "error order vs sibling settle": `async (ctx) => { const order = []; const ps = ["a","bad","c"].map((k) => ${it("K")}.next().then(() => order.push(k), () => order.push("E" + k))); await Promise.all(ps); log(order.join(",")); }`.replaceAll('"K"', "k"),
  "argument error at the call": `async (ctx) => { ${it("a")}.next(); try { ctx.data.tokenTrades(1, ${W}); } catch (e) { log("threw " + e.code); } const t = ctx.data.tokenTotals(5).catch((e) => log("rejected " + e.code)); log("sync"); await t; }`,
  "await of a resolved value": `async (ctx) => { const i = ${it("a")}; const j = ${it("b")}; const order = []; const t1 = (async () => { await i.next(); order.push("i"); })(); const t2 = (async () => { await j.next(); order.push("j"); })(); const t3 = (async () => { await 1; order.push("one"); })(); await Promise.all([t1, t2, t3]); log(order.join(",")); }`,
};
for (const [name, body] of Object.entries(scenarios)) {
  const off = await run(false, body);
  const on = await run(true, body);
  const same = off.seen === on.seen && off.result === on.result;
  const strip = (x) => x.split(" ").filter((r) => !r.startsWith("op:")).join(" ");
  const readsSame = strip(off.reads) === strip(on.reads);
  console.log(
    (same ? "same   " : "DIFFERS") + (readsSame ? "" : " READS-DIFFER") + "  " + name.padEnd(32) +
      " off=[" + off.seen + "] on=[" + on.seen + "]" + (on.hints ? " hints=[" + on.hints + "]" : ""),
  );
  if (off.reads.includes("op:") && off.reads !== on.reads) console.log("   (host ops vs reads) off: " + off.reads + "\n                       on:  " + on.reads);
  else if (!readsSame) console.log("   reads off: " + off.reads + "\n   reads on:  " + on.reads);
}
