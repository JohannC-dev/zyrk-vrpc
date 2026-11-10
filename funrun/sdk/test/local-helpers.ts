/** Shared by the local-run tests: a synthetic export and small bundles. */
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compressHour } from "../dist/hourfile.js";
import { READ_FORMAT, readId, sha256, spec } from "../dist/local-data.js";
import type { HourBatch } from "../dist/sdk.js";
import { makeBatch, type Row } from "./helpers.ts";

export const MINT = "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump";
export const WALLET = "HpKUzxQetUfbEMRRt96HfGZ5w1MjqYaQkhZaLyxDooDW";
export const OTHER = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin";
export const H = 3_600_000;
export const H0 = 498_348;
export const T0 = H0 * H;
export const DAY = 24 * H;

/** A bundle shaped like `zyrk build` output (IIFE, `__app`), as the Rust tests write them. */
export const bundle = (functions: string, extra = "") => ({
  code: `var __app = (() => { const functions = { ${functions} }; return { default: { __zyrkSdk: "0.2", functions${extra ? ", " + extra : ""} } }; })();`,
});

export const row = (
  line: number,
  t: number,
  side: "buy" | "sell",
  quote = 1,
  trader = WALLET,
): Row => ({
  line,
  timeMs: t,
  side,
  mint: MINT,
  trader,
  tokenAmount: 1000,
  quoteAmount: quote,
});

export const coverage = (
  since: number,
  until: number,
  gaps: { fromMs: number; toMs: number }[] = [],
) => ({
  complete: gaps.length === 0,
  preparing: false,
  retentionHorizonMs: since - 10 * DAY,
  sealedUntilMs: until + 10 * DAY,
  liveUntilMs: null,
  gaps,
});

/** Writes an export of `batches` as `zyrk export` would. */
export function dataset(
  batches: HourBatch[],
  options: {
    since?: number;
    until?: number;
    gaps?: { fromMs: number; toMs: number }[];
    dir?: string;
    spec?: Parameters<typeof spec>[0];
    sealedUntilMs?: number;
  } = {},
) {
  const dir = options.dir ?? mkdtempSync(join(tmpdir(), "zyrk-local-"));
  const since = options.since ?? T0;
  const until = options.until ?? T0 + 3 * H;
  const s = spec(options.spec ?? { scope: "token", key: MINT });
  const id = readId(s, since, until);
  mkdirSync(join(dir, "reads", id), { recursive: true });
  const hashes: Record<string, string> = {};
  for (const b of batches) {
    const file = compressHour(b);
    hashes[String(b.hour)] = sha256(file);
    writeFileSync(join(dir, "reads", id, `${b.hour}.zhb`), file);
  }
  writeFileSync(
    join(dir, "reads", id, "read.json"),
    JSON.stringify({
      format: READ_FORMAT,
      ...s,
      sinceMs: since,
      untilMs: until,
      coverage: {
        ...coverage(since, until, options.gaps),
        ...(options.sealedUntilMs !== undefined
          ? { sealedUntilMs: options.sealedUntilMs }
          : {}),
      },
      afterHour: batches.at(-1)?.hour ?? null,
      done: true,
      hours: batches.map((b) => b.hour),
      hashes,
      updatedAt: new Date(0).toISOString(),
    }),
  );
  return dir;
}

export const threeHours = () => [
  makeBatch(H0, [row(1, T0 + 10, "buy", 1), row(2, T0 + 20, "sell", 2)]),
  makeBatch(H0 + 2, [row(3, T0 + 2 * H + 5, "buy", 4, OTHER)]),
];

export const SUM = `
  sum: async (ctx, a) => {
    const hours = [];
    let quote = 0;
    for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, allowPartial: a.partial })) {
      hours.push([b.hour, b.length, b.complete, b.addresses.length, b.line instanceof Uint32Array, b.tokenRaw instanceof BigUint64Array]);
      for (let i = 0; i < b.length; i++) quote += b.quoteAmount[i];
    }
    return { hours, quote };
  },
  fails: async (ctx, a) => {
    try {
      for await (const b of ctx.data.tokenTrades(a.mint, { sinceMs: a.since, untilMs: a.until, allowPartial: a.partial })) {}
      return "ok";
    } catch (e) { return [e.code, e instanceof Error]; }
  },`;
