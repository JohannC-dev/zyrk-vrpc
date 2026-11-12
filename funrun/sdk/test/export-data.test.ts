/**
 * `zyrk export --totals` / `--volume-search` end to end against a fake
 * gateway, the files they write, the local runs that read them, and what
 * happens against a server without the routes. Also: every request path
 * built by the SDK is a functions route.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createServer, type IncomingMessage } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import ts from "typescript";
import { runLocal } from "../dist/local.js";
import { volumeName } from "../dist/local-data.js";

const CLI = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const SRC = fileURLToPath(new URL("../src/", import.meta.url));
const MINT = "3pc8Smp5Cg6xbAPe4NfBhQgE6dJe77DTFBJEJPiRpump";
const QUOTE = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

const zyrk = (args: string[], cwd: string, env: Record<string, string>) =>
  new Promise<{ code: number; stdout: string; stderr: string }>((resolve) => {
    execFile(
      process.execPath,
      [CLI, ...args],
      { cwd, env: { ...process.env, ...env } },
      (error, stdout, stderr) =>
        resolve({ code: error ? Number(error.code ?? 1) : 0, stdout, stderr }),
    );
  });

/** Answers in the service's format (the reader's JSON). */
const TOTALS = {
  mint: MINT,
  quoteMint: "So11111111111111111111111111111111111111112",
  cumulativeRaw: "1500",
  buyRaw: "1000",
  sellRaw: "500",
  buys: 2,
  sells: 1,
  known: true,
  asOfMs: 1_794_060_000_000,
  coverage: { complete: true, preparing: false, gaps: [] },
  partial: false,
  sinceCreation: { complete: true, createdMs: 1_794_056_660_363, reason: null },
  creation: {
    timeMs: 1_794_056_660_363,
    slot: 380_000_000,
    signature: "sig",
    name: "Token",
    symbol: "TOK",
  },
  metadata: { name: "Token", symbol: "TOK", uri: "https://x" },
};
const TOTALS_QUOTED = { ...TOTALS, quoteMint: QUOTE, cumulativeRaw: "7" };
const INFO = {
  mint: MINT,
  known: true,
  createdMs: 1_794_056_660_363,
  creation: TOTALS.creation,
  metadata: TOTALS.metadata,
};
const PAGE1 = {
  items: [{ mint: MINT, volume: "2.5", buys: 2, sells: 1 }],
  nextCursor: "c+1/=",
  window: { since: 60, until: 3660 },
  partial: false,
};
const PAGE2 = { ...PAGE1, items: [], nextCursor: null };

interface Seen {
  readonly path: string;
  readonly query: Record<string, string>;
  readonly auth: string | undefined;
}

async function gateway(answer: (s: Seen) => [number, unknown]) {
  const seen: Seen[] = [];
  const server = createServer((req: IncomingMessage, res) => {
    const url = new URL(req.url!, "http://x");
    const s: Seen = {
      path: url.pathname,
      query: Object.fromEntries(url.searchParams),
      auth: req.headers.authorization,
    };
    seen.push(s);
    const [status, body] = answer(s);
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(body));
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const env = {
    TH_API_URL: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    TH_API_KEY: "thk_export",
  };
  return { seen, env, close: () => server.close() };
}

const BUNDLE = `var __app = (() => ({ default: { __zyrkSdk: "0.2", functions: {
  data: async (ctx, a) => {
    const pages = [];
    for await (const p of ctx.data.volumeSearch(a.search)) pages.push(p);
    return {
      totals: await ctx.data.tokenTotals(a.mint),
      quoted: await ctx.data.tokenTotals(a.mint, { quote: a.quote }),
      info: await ctx.data.tokenInfo(a.mint),
      pages,
    };
  },
  info: async (ctx, a) => ctx.data.tokenInfo(a.mint),
} } }))();`;

test("export --totals and --volume-search use the functions routes and write the same files", async () => {
  const g = await gateway((s) => {
    if (s.path === `/v1/functions/totals/${MINT}`)
      return [200, s.query.quote === QUOTE ? TOTALS_QUOTED : TOTALS];
    if (s.path === `/v1/functions/info/${MINT}`) return [200, INFO];
    if (s.path === "/v1/functions/volume/search")
      return [200, s.query.cursor === PAGE1.nextCursor ? PAGE2 : PAGE1];
    return [500, { error: "unexpected" }];
  });
  try {
    const cwd = mkdtempSync(join(tmpdir(), "zyrk-export-"));
    const search = { since: 60, until: 3660, limit: 1 };
    const first = await zyrk(
      ["export", "--totals", MINT, "--volume-search", JSON.stringify(search)],
      cwd,
      g.env,
    );
    assert.equal(first.code, 0, first.stderr);
    assert.match(first.stderr, /volumeSearch: 2 page\(s\)/);
    const quoted = await zyrk(
      ["export", "--totals", MINT, "--quote", QUOTE],
      cwd,
      g.env,
    );
    assert.equal(quoted.code, 0, quoted.stderr);
    // Only functions routes, with the key.
    assert.deepEqual(
      g.seen.map((s) => s.path),
      [
        `/v1/functions/totals/${MINT}`,
        `/v1/functions/info/${MINT}`,
        "/v1/functions/volume/search",
        "/v1/functions/volume/search",
        `/v1/functions/totals/${MINT}`,
        `/v1/functions/info/${MINT}`,
      ],
    );
    assert.ok(g.seen.every((s) => s.auth === "Bearer thk_export"));
    assert.deepEqual(g.seen[2]!.query, {
      since: "60",
      until: "3660",
      limit: "1",
    });
    assert.deepEqual(g.seen[3]!.query, {
      since: "60",
      until: "3660",
      limit: "1",
      cursor: "c+1/=",
    });
    assert.deepEqual(g.seen[4]!.query, { quote: QUOTE });

    // The files the local runner read before, unchanged: the totals as
    // answered, each page with its parameters; plus the info.
    const data = join(cwd, "data");
    const file = (...p: string[]) => readFileSync(join(data, ...p), "utf8");
    assert.equal(file("totals", `${MINT}.json`), JSON.stringify(TOTALS));
    assert.equal(
      file("totals", `${MINT}~${QUOTE}.json`),
      JSON.stringify(TOTALS_QUOTED),
    );
    assert.equal(file("info", `${MINT}.json`), JSON.stringify(INFO));
    const p1: [string, string][] = [
      ["since", "60"],
      ["until", "3660"],
      ["limit", "1"],
    ];
    const p2: [string, string][] = [...p1, ["cursor", "c+1/="]];
    assert.equal(
      file("volume", `${volumeName(p1)}.json`),
      JSON.stringify({ params: p1, page: PAGE1 }),
    );
    assert.equal(
      file("volume", `${volumeName(p2)}.json`),
      JSON.stringify({ params: p2, page: PAGE2 }),
    );
    assert.equal(readdirSync(join(data, "volume")).length, 2);

    // A local run returns what the server answered.
    const run = await runLocal(
      { code: BUNDLE },
      "data",
      { mint: MINT, quote: QUOTE, search },
      { data },
    );
    assert.equal(run.status, "succeeded", JSON.stringify(run.error));
    assert.deepEqual(JSON.parse(run.resultText!), {
      totals: TOTALS,
      quoted: TOTALS_QUOTED,
      info: INFO,
      pages: [PAGE1, PAGE2],
    });
  } finally {
    g.close();
  }
});

test("against a server without the routes: a clear error, no other route tried", async () => {
  const g = await gateway(() => [404, { error: "not_found" }]);
  try {
    const cwd = mkdtempSync(join(tmpdir(), "zyrk-export-"));
    const totals = await zyrk(["export", "--totals", MINT], cwd, g.env);
    assert.equal(totals.code, 1);
    assert.match(
      totals.stderr,
      /This server does not export totals \(--totals\) yet \(it answered 404\): it must be upgraded first/,
    );
    const volume = await zyrk(
      ["export", "--volume-search", '{"since":60,"until":3660}'],
      cwd,
      g.env,
    );
    assert.equal(volume.code, 1);
    assert.match(
      volume.stderr,
      /does not export volume searches \(--volume-search\) yet/,
    );
    assert.deepEqual(
      g.seen.map((s) => s.path),
      [`/v1/functions/totals/${MINT}`, "/v1/functions/volume/search"],
    );
    assert.equal(
      existsSync(join(cwd, "data", "totals", `${MINT}.json`)),
      false,
    );
  } finally {
    g.close();
  }
});

test("tokenInfo of an older export (totals only) has the service's fields", async () => {
  const data = mkdtempSync(join(tmpdir(), "zyrk-data-"));
  mkdirSync(join(data, "totals"));
  writeFileSync(join(data, "totals", `${MINT}.json`), JSON.stringify(TOTALS));
  const run = await runLocal(
    { code: BUNDLE },
    "info",
    { mint: MINT },
    { data },
  );
  assert.equal(run.status, "succeeded", JSON.stringify(run.error));
  assert.deepEqual(JSON.parse(run.resultText!), INFO);
});

test("every request path built by the SDK is a functions route", () => {
  // String and template literals of the sources (comments excluded): a
  // path under /v1/ is /v1/functions/..., or the WebSocket of execution
  // events (its `functions` channel).
  const found: { file: string; text: string; routes: string[] }[] = [];
  for (const file of readdirSync(SRC).filter((f) => f.endsWith(".ts"))) {
    const text = readFileSync(join(SRC, file), "utf8");
    const source = ts.createSourceFile(file, text, ts.ScriptTarget.Latest);
    const visit = (node: ts.Node) => {
      if (
        ts.isStringLiteral(node) ||
        ts.isNoSubstitutionTemplateLiteral(node) ||
        ts.isTemplateHead(node) ||
        ts.isTemplateMiddle(node) ||
        ts.isTemplateTail(node)
      ) {
        const routes = node.text.match(/\/v\d+(\/[^/?#\s]*)?/g);
        if (routes) found.push({ file, text: node.text, routes });
      }
      ts.forEachChild(node, visit);
    };
    visit(source);
  }
  const outside = found.filter(
    (f) =>
      !f.routes.every(
        (r) =>
          r === "/v1/functions" ||
          (f.file === "stream.ts" && r === "/v1/stream"),
      ),
  );
  assert.deepEqual(outside, [], "non-functions routes");
  assert.ok(found.length >= 4);
  assert.ok(
    found.some(
      (f) => f.file === "export.ts" && f.text === "/v1/functions/volume/search",
    ),
  );
  assert.match(
    readFileSync(join(SRC, "stream.ts"), "utf8"),
    /socket\.channel\(\s*"functions"/,
  );
});
