/** The examples build, and do what they claim on in-memory history. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { buildProgram } from "../dist/build.js";
import {
  loadBundle,
  runFunction,
  type FakeWorld,
  type Row,
} from "./helpers.ts";

const example = (name: string) =>
  fileURLToPath(new URL(`../examples/${name}.ts`, import.meta.url));
const load = async (name: string) => {
  const { code, warnings } = await buildProgram(example(name));
  assert.deepEqual(warnings, []);
  return loadBundle(code);
};

const MINT = "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump";
const OTHER = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin";
const WALLET = "HpKUzxQetUfbEMRRt96HfGZ5w1MjqYaQkhZaLyxDooDW";
const H = 3_600_000;
const T0 = 498192 * H;

const trades: Row[] = [
  {
    line: 1,
    timeMs: T0 + 10,
    side: "buy",
    mint: MINT,
    trader: WALLET,
    tokenAmount: 1000,
    quoteAmount: 1,
  },
  {
    line: 2,
    timeMs: T0 + 20,
    side: "buy",
    mint: MINT,
    trader: "buyer2xxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    tokenAmount: 1000,
    quoteAmount: 1.05,
  },
  {
    line: 3,
    timeMs: T0 + H + 5,
    side: "sell",
    mint: MINT,
    trader: WALLET,
    tokenAmount: 1000,
    quoteAmount: 1.3,
  },
  {
    line: 4,
    timeMs: T0 + 2 * H,
    side: "buy",
    mint: OTHER,
    trader: WALLET,
    tokenAmount: 10,
    quoteAmount: 0.5,
  },
];

test("wallet-history summarizes the wallet per token", async () => {
  const program = await load("wallet-history");
  assert.equal(program.__zyrkSdk, "0.2");
  const out = (await runFunction(
    program,
    "summarize",
    { wallet: WALLET, days: 1, untilMs: T0 + 3 * H },
    { trades },
  )) as { hours: number; trades: number; tokens: Record<string, unknown>[] };
  assert.equal(out.hours, 3);
  assert.equal(out.trades, 3);
  assert.deepEqual(out.tokens[0], {
    mint: MINT,
    buys: 1,
    sells: 1,
    quoteBought: 1,
    quoteSold: 1.3,
    firstTradeId: "498192:1:0",
    lastTradeId: "498193:3:0",
  });
});

test("backtest-grid runs one job per cell and gathers them in order", async () => {
  const program = await load("backtest-grid");
  const out = (await runFunction(
    program,
    "grid",
    { mint: MINT, sinceMs: T0, untilMs: T0 + 3 * H },
    { trades },
  )) as {
    takeProfit: number;
    stopLoss: number;
    status: string;
    outcome?: { exit: string };
  }[];
  assert.equal(out.length, 9);
  assert.ok(out.every((c) => c.status === "succeeded"));
  // +30 %: reaches the 10 % and 20 % take-profits, not 50 %.
  assert.deepEqual(
    out
      .map((c) => `${c.takeProfit}/${c.stopLoss}:${c.outcome?.exit}`)
      .slice(0, 3),
    ["0.1/0.05:takeProfit", "0.1/0.1:takeProfit", "0.1/0.2:takeProfit"],
  );
  assert.equal(out[8]!.outcome?.exit, "end");
});

test("volume-subscription reads the last hour and emits a summary", async () => {
  const program = await load("volume-subscription");
  assert.equal(program.subscriptions?.crossings?.trigger.kind, "volume");
  const world: FakeWorld = { trades, emitted: [] };
  const out = await runFunction(
    program,
    "onVolume",
    {
      kind: "events",
      subscription: "crossings",
      events: [
        { kind: "gap", reason: "retention" },
        { kind: "volume", operation: { mint: MINT, time: { ms: T0 + 30 } } },
      ],
    },
    world,
  );
  assert.deepEqual(out, { handled: 1 });
  assert.deepEqual(world.emitted, [
    {
      kind: "volumeCrossed",
      mint: MINT,
      atMs: T0 + 30,
      lastHourBuys: 2,
      lastHourBuyers: 2,
    },
  ]);
});
