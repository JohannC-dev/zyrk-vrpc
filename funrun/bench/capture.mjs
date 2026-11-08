// Captures the walletBacktest dataset from the PUBLIC history API: the
// wallet's buys (3 pages of 1000 at most) and the first page of operations of
// its first 60 tokens, as an SDK 0.1 program received them. Read-only.
//
//   TH_API_URL=https://… TH_API_KEY=thk_… node capture.mjs [wallet] [untilMs]
//
// Output (not committed): data/pages.json and data/capture-timings.json.
import { mkdirSync, writeFileSync } from "node:fs";

const base = process.env.TH_API_URL;
const key = process.env.TH_API_KEY;
if (!base || !key) {
  console.error(
    "Set TH_API_URL and TH_API_KEY (an API key of the public history API).",
  );
  process.exit(1);
}
// Defaults: the run measured in docs/FUNRUN_V2.md.
const wallet = process.argv[2] ?? "haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq";
const untilMs = Number(process.argv[3] ?? 1794067200000);
const sinceMs = untilMs - 7 * 86400000;
const timings = [];

async function get(path, params) {
  const url = new URL(path, base);
  for (const [k, v] of Object.entries(params))
    if (v != null) url.searchParams.set(k, String(v));
  for (;;) {
    const t0 = performance.now();
    const r = await fetch(url, { headers: { authorization: `Bearer ${key}` } });
    const text = await r.text();
    const ms = Math.round(performance.now() - t0);
    if (r.status === 429 && text.includes("rate")) {
      await new Promise((s) => setTimeout(s, 5000));
      continue;
    }
    const body = JSON.parse(text);
    timings.push({
      path: path.split("/").slice(2, 4).join("/"),
      status: r.status,
      ms,
      bytes: text.length,
      items: body.items?.length ?? 0,
      error: body.error ?? null,
    });
    return { status: r.status, text, body };
  }
}

const walletPages = [];
let cursor = null;
for (let p = 0; p < 3; p++) {
  const r = await get(`/v1/wallets/${wallet}/buys`, {
    since_ms: sinceMs,
    until_ms: untilMs,
    limit: 1000,
    allow_partial: true,
    cursor,
  });
  if (r.status !== 200) break;
  walletPages.push(r.text);
  cursor = r.body.nextCursor;
  if (!cursor) break;
}
const mints = [
  ...new Set(
    walletPages.flatMap((t) => JSON.parse(t).items.map((i) => i.mint)),
  ),
].slice(0, 60);
const marketPages = [];
for (const m of mints) {
  const r = await get(`/v1/tokens/${m}/operations`, {
    since_ms: sinceMs,
    until_ms: untilMs,
    limit: 1000,
    allow_partial: true,
  });
  if (r.status === 200) marketPages.push(r.text);
}

const dir = new URL("./data/", import.meta.url);
mkdirSync(dir, { recursive: true });
writeFileSync(
  new URL("pages.json", dir),
  JSON.stringify({ wallet, sinceMs, untilMs, walletPages, marketPages }),
);
writeFileSync(
  new URL("capture-timings.json", dir),
  JSON.stringify(timings, null, 1),
);
console.log(
  JSON.stringify({
    walletPages: walletPages.length,
    tokens: marketPages.length,
    marketTrades: marketPages.reduce(
      (n, t) => n + JSON.parse(t).items.length,
      0,
    ),
    mb: Math.round(timings.reduce((a, t) => a + t.bytes, 0) / 1e5) / 10,
  }),
);
