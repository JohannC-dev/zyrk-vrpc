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
import { exportTotals, exportVolumeSearch } from "../dist/export.js";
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
  coverage: {
    complete: true,
    preparing: false,
    gaps: [],
    unsealed: false,
    liveUntilMs: null,
  },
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
/**
 * Not what the totals would give (`known`, `createdMs`, `creation` differ):
 * a local run that answered from the totals would show it.
 */
const INFO = {
  mint: MINT,
  known: false,
  createdMs: 1_794_000_000_123,
  creation: null,
  metadata: { name: "Info", symbol: "INF", uri: "https://y" },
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
  totals: async (ctx, a) => ctx.data.tokenTotals(a.mint),
  search: async (ctx, a) => {
    const pages = [];
    for await (const p of ctx.data.volumeSearch(a.search)) pages.push(p);
    return pages;
  },
  // What a program sees of the errors of ctx.data calls.
  caught: async (ctx, a) => {
    const out = {};
    const take = async (k, f) => {
      try { out[k] = { ok: await f() }; } catch (e) {
        out[k] = { error: e instanceof Error, name: e.name, code: e.code, message: e.message,
          retryAfterMs: e.retryAfterMs ?? null, own: Object.keys(e).sort() };
      }
    };
    await take("totals", () => ctx.data.tokenTotals(a.mint));
    await take("info", () => ctx.data.tokenInfo(a.mint));
    await take("search", async () => { const pages = []; for await (const p of ctx.data.volumeSearch(a.search)) pages.push(p); return pages; });
    return out;
  },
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

test("tokenInfo of an older export (totals only) fails: never derived from the totals", async () => {
  const data = mkdtempSync(join(tmpdir(), "zyrk-data-"));
  mkdirSync(join(data, "totals"));
  writeFileSync(join(data, "totals", `${MINT}.json`), JSON.stringify(TOTALS));
  const run = await runLocal(
    { code: BUNDLE },
    "info",
    { mint: MINT },
    { data },
  );
  assert.equal(run.status, "failed");
  assert.deepEqual(run.error, {
    kind: "program",
    code: "local_data_missing",
    message: `No exported info for ${MINT} (exports by older versions saved only its totals): zyrk export --totals ${MINT}`,
  });
  // tokenTotals of the same folder: as before.
  const totals = await runLocal(
    { code: BUNDLE },
    "totals",
    { mint: MINT },
    { data },
  );
  assert.equal(totals.status, "succeeded", JSON.stringify(totals.error));
  assert.deepEqual(JSON.parse(totals.resultText!), TOTALS);
});

/** A data route's answer to arguments the reader refuses (funrun's JSON). */
const refused = (kind: string, code: string, message: string) => ({
  error: { kind, code, message },
  retryAfterMs: null,
});

test("errors the reader answers for the arguments are saved and thrown locally as hosted", async () => {
  const work = refused(
    "limit",
    "query_work_limit",
    'query_work_limit {"hint":"narrow the window"}',
  );
  const cursor = refused("program", "invalid_cursor", "invalid_cursor {}");
  let failTotals = true;
  const g = await gateway((s) => {
    if (s.path === `/v1/functions/totals/${MINT}`)
      return failTotals ? [400, work] : [200, TOTALS];
    if (s.path === `/v1/functions/info/${MINT}`) return [200, INFO];
    if (s.path === "/v1/functions/volume/search")
      return s.query.cursor === PAGE1.nextCursor ? [400, cursor] : [200, PAGE1];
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
    // Saved: the export did its job (exit code 0), and says so.
    assert.equal(first.code, 0, first.stderr);
    assert.match(
      first.stderr,
      /warning: tokenTotals answered query_work_limit: saved as its answer; the same call in a local run throws this error/,
    );
    assert.match(
      first.stderr,
      /warning: volumeSearch \(page 2\) answered invalid_cursor: saved as its answer/,
    );
    assert.match(first.stderr, /volumeSearch: 2 page\(s\)/);
    // One request per call: an error of the arguments is not retried.
    assert.equal(g.seen.length, 4);
    const data = join(cwd, "data");
    const file = (...p: string[]) => readFileSync(join(data, ...p), "utf8");
    // Where an older SDK never looks: to it these calls were not exported.
    assert.equal(existsSync(join(data, "totals", `${MINT}.json`)), false);
    assert.deepEqual(JSON.parse(file("errors", "totals", `${MINT}.json`)), {
      error: work.error,
    });
    assert.equal(file("info", `${MINT}.json`), JSON.stringify(INFO));
    const p2: [string, string][] = [
      ["since", "60"],
      ["until", "3660"],
      ["limit", "1"],
      ["cursor", "c+1/="],
    ];
    assert.deepEqual(
      JSON.parse(file("errors", "volume", `${volumeName(p2)}.json`)),
      { params: p2, error: cursor.error },
    );

    // Thrown by the same calls: same code, message, kind; an Error with
    // `code` (and no `retryAfterMs` when the reader gives none).
    const caught = await runLocal(
      { code: BUNDLE },
      "caught",
      { mint: MINT, search },
      { data },
    );
    assert.equal(caught.status, "succeeded", JSON.stringify(caught.error));
    const thrown = (c: { error: { code: string; message: string } }) => ({
      error: true,
      name: "Error",
      code: c.error.code,
      message: c.error.message,
      retryAfterMs: null,
      own: ["code"],
    });
    assert.deepEqual(JSON.parse(caught.resultText!), {
      totals: thrown(work),
      info: { ok: INFO },
      search: thrown(cursor),
    });
    // Uncaught: the execution fails with it, kind included.
    const totals = await runLocal(
      { code: BUNDLE },
      "totals",
      { mint: MINT },
      { data },
    );
    assert.equal(totals.status, "failed");
    assert.deepEqual(totals.error, {
      kind: "limit",
      code: "query_work_limit",
      message: work.error.message,
    });

    // Exported again once the call succeeds: the answer replaces the error.
    failTotals = false;
    const again = await zyrk(["export", "--totals", MINT], cwd, g.env);
    assert.equal(again.code, 0, again.stderr);
    assert.doesNotMatch(again.stderr, /warning/);
    assert.equal(
      existsSync(join(data, "errors", "totals", `${MINT}.json`)),
      false,
    );
    assert.equal(file("totals", `${MINT}.json`), JSON.stringify(TOTALS));
    const fixed = await runLocal(
      { code: BUNDLE },
      "totals",
      { mint: MINT },
      { data },
    );
    assert.deepEqual(JSON.parse(fixed.resultText!), TOTALS);
  } finally {
    g.close();
  }
});

test("a retryAfterMs of a saved error is thrown with it", async () => {
  const g = await gateway((s) =>
    s.path.startsWith("/v1/functions/info/")
      ? [200, INFO]
      : [
          400,
          {
            error: { kind: "program", code: "partial_coverage", message: "m" },
            retryAfterMs: 1234,
          },
        ],
  );
  try {
    const data = mkdtempSync(join(tmpdir(), "zyrk-data-"));
    await exportTotals({ url: g.env.TH_API_URL, apiKey: "k" }, data, MINT);
    const run = await runLocal(
      { code: BUNDLE },
      "caught",
      { mint: MINT, search: {} },
      { data },
    );
    const out = JSON.parse(run.resultText!);
    assert.deepEqual(out.totals, {
      error: true,
      name: "Error",
      code: "partial_coverage",
      message: "m",
      retryAfterMs: 1234,
      own: ["code", "retryAfterMs"],
    });
  } finally {
    g.close();
  }
});

test("other errors are not saved: outages are retried, refusals stop the export", async () => {
  let calls = 0;
  const g = await gateway(() => {
    calls++;
    return calls === 1
      ? [503, refused("infrastructure", "storage_busy", "busy")]
      : [
          400,
          refused("program", "invalid_argument", "Expected URL-encoded UTF-8"),
        ];
  });
  try {
    const cwd = mkdtempSync(join(tmpdir(), "zyrk-export-"));
    const r = await zyrk(["export", "--totals", MINT], cwd, g.env);
    assert.equal(r.code, 1);
    assert.match(r.stderr, /400 invalid_argument: Expected URL-encoded UTF-8/);
    assert.equal(calls, 2, "the 503 retried, the 400 not");
    assert.equal(existsSync(join(cwd, "data", "errors")), false);
    assert.equal(existsSync(join(cwd, "data", "totals")), false);
  } finally {
    g.close();
  }
});

test("429s in a row stop after a bounded wait; a 500 is retried once", async () => {
  let busy = 0;
  const g = await gateway((s) => {
    if (s.path.startsWith("/v1/functions/totals/")) {
      // An older client keeps asking: answered after a few attempts.
      return ++busy > 4
        ? [200, TOTALS]
        : [
            429,
            {
              error: {
                kind: "limit",
                code: "export_busy",
                message: "One export read at a time",
              },
              retryAfterMs: 1,
            },
          ];
    }
    if (s.path === "/v1/functions/volume/search")
      return g.seen.filter((x) => x.path === s.path).length > 3
        ? [200, PAGE2]
        : [500, { errors: { detail: "Internal Server Error" } }];
    return [200, INFO];
  });
  try {
    const data = mkdtempSync(join(tmpdir(), "zyrk-data-"));
    const c = { url: g.env.TH_API_URL, apiKey: "k", maxWaitMs: 2_500 };
    await assert.rejects(
      exportTotals(c, data, MINT),
      (e: Error & { code?: string }) => {
        assert.equal(e.code, "export_busy");
        assert.match(e.message, /answered 429 2 times in a row/);
        return true;
      },
    );
    assert.equal(busy, 2);
    await assert.rejects(
      exportVolumeSearch(c, data, { since: 60, until: 3660 }),
      /^ExportError: 500 http_500/,
    );
    assert.equal(
      g.seen.filter((x) => x.path === "/v1/functions/volume/search").length,
      2,
    );
  } finally {
    g.close();
  }
});

test("totals exported while an hour was open warn in local runs", async () => {
  const data = mkdtempSync(join(tmpdir(), "zyrk-data-"));
  mkdirSync(join(data, "totals"));
  mkdirSync(join(data, "volume"));
  const open = { ...TOTALS, coverage: { ...TOTALS.coverage, unsealed: true } };
  writeFileSync(join(data, "totals", `${MINT}.json`), JSON.stringify(open));
  const run = await runLocal(
    { code: BUNDLE },
    "totals",
    { mint: MINT },
    { data },
  );
  assert.equal(run.status, "succeeded", JSON.stringify(run.error));
  assert.ok(
    run.warnings.some((w) => /exported while an hour was still open/.test(w)),
    JSON.stringify(run.warnings),
  );
  // A page indexed up to an open hour (`liveUntilMs`), and a sealed one.
  const p: [string, string][] = [
    ["since", "60"],
    ["until", "3660"],
  ];
  const page = (liveUntilMs: number | null) =>
    JSON.stringify({
      params: p,
      page: { ...PAGE2, coverage: { unsealed: false, liveUntilMs } },
    });
  writeFileSync(join(data, "volume", `${volumeName(p)}.json`), page(1_000));
  const search = { since: 60, until: 3660 };
  const live = await runLocal({ code: BUNDLE }, "search", { search }, { data });
  assert.ok(live.warnings.some((w) => /still open/.test(w)));
  writeFileSync(join(data, "volume", `${volumeName(p)}.json`), page(null));
  const sealed = await runLocal(
    { code: BUNDLE },
    "search",
    { search },
    { data },
  );
  assert.equal(sealed.status, "succeeded", JSON.stringify(sealed.error));
  assert.ok(!sealed.warnings.some((w) => /still open/.test(w)));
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
