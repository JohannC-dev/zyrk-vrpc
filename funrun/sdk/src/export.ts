/**
 * `zyrk export`: downloads history with the API key into a data
 * directory that `zyrk dev` / `runLocal` read (layout in local-data.ts).
 *
 * Hours come from `GET /v1/functions/history/{token|wallet}/{key}`, one per
 * request, read on the server by the same column reader as the sandbox and
 * sent as the exported file itself: what is written is what a hosted
 * program receives. Windows longer than 31 days are cut into parts that end
 * on UTC day boundaries. Totals, token info and volume search pages come
 * from `GET /v1/functions/totals/{mint}`, `/v1/functions/info/{mint}` and
 * `/v1/functions/volume/search`: the JSON a hosted program's call returns.
 * An error these calls throw for their arguments (an invalid window, a
 * search too large for one call...) is saved too, in `errors/`: the same
 * call in a local run throws it. Every hour is written before the progress
 * file, so an interrupted export resumes where it stopped. 429 (the
 * gateway's rate limit, 30 requests a second per account, or `export_busy`)
 * and 503 are retried after `Retry-After`, for a few minutes at most. There
 * is no daily quota nor daily export budget; a 429 asking for a longer wait
 * than `maxWaitMs` (an older server's daily quota, `daily_quota` or
 * `export_budget_exhausted`) stops the export, to be resumed later.
 */
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { decompressHour } from "./hourfile.js";
import {
  HOUR_MS,
  READ_FORMAT,
  infoName,
  sha256,
  readId,
  spec as readSpec,
  totalsName,
  volumeName,
  computeName,
  type ReadMeta,
  type ReadSpec,
} from "./local-data.js";
import { MAX_WINDOW_MS } from "./limits.js";
import type { Json, VolumeSearchParams } from "./sdk.js";

const DAY_MS = 86_400_000;
/** Longest part of an export: 30 days, so that a part ending on a day boundary stays under 31. */
const PART_MS = 30 * DAY_MS;

export interface ExportConnection {
  /** Gateway URL (`TH_API_URL`). */
  readonly url: string;
  /** API key (`TH_API_KEY`) of an account with hosted functions. */
  readonly apiKey: string;
  /** At most this many requests per minute (default: as fast as the server allows, 30 a second per account). Optional pacing only. */
  readonly rpm?: number;
  /** Network failures, 502, 503 and 504 tolerated in a row before giving up (default 8); another 5xx is retried once. */
  readonly maxRetries?: number;
  /** Longest wait accepted on 429s in a row before stopping (default 5 minutes): a longer one (an older server's daily quota) stops the export. */
  readonly maxWaitMs?: number;
  readonly fetch?: typeof fetch;
  readonly signal?: AbortSignal;
  readonly onProgress?: (progress: ExportProgress) => void;
  /**
   * Hours that may still change (open, not sealed), files downloaded again,
   * errors saved as the answer of a call.
   */
  readonly onWarning?: (message: string) => void;
}

export interface ExportProgress {
  readonly read: string;
  readonly hour: number | null;
  readonly hours: number;
  readonly done: boolean;
  readonly bytes: number;
}

export interface ExportRead {
  readonly scope: "token" | "wallet";
  readonly key: string;
  readonly sinceMs: number;
  readonly untilMs: number;
  readonly side?: "any" | "buy" | "sell";
  readonly withSignatures?: boolean;
  readonly withMarket?: boolean;
  readonly withEvents?: boolean;
  readonly withOrder?: boolean;
  readonly withTx?: boolean;
  /**
   * Only these columns of each batch (names of `HourBatch` columns, e.g.
   * `timeMs`, `market.flags`): smaller files, and reads of pre-decoded
   * columns only are served faster. A local read with `columns` uses an
   * export of these columns or more, or one without `columns`.
   */
  readonly columns?: readonly string[];
  /** Download every hour again, even those of a finished export. */
  readonly refresh?: boolean;
}

export class ExportError extends Error {
  override readonly name = "ExportError";
  constructor(
    message: string,
    readonly code: string,
    readonly status?: number,
  ) {
    super(message);
  }
}

export interface ExportSummary {
  readonly reads: readonly ReadMeta[];
  readonly requests: number;
  /** Compressed bytes written. */
  readonly bytes: number;
}

/** `[since, until)` in parts of at most 30 days, ending on UTC day boundaries. */
export function parts(sinceMs: number, untilMs: number): [number, number][] {
  if (!(untilMs > sinceMs) || sinceMs < 0)
    throw new ExportError("--until must be after --since", "invalid_window");
  const out: [number, number][] = [];
  for (let a = sinceMs; a < untilMs; ) {
    const b = Math.min(untilMs, Math.floor(a / DAY_MS) * DAY_MS + PART_MS);
    out.push([a, b]);
    a = b;
  }
  return out;
}

const sleep = (ms: number, signal?: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const t = setTimeout(resolve, ms);
    signal?.addEventListener(
      "abort",
      () => {
        clearTimeout(t);
        reject(signal.reason);
      },
      { once: true },
    );
  });

const writeAtomic = (file: string, data: string | Uint8Array) => {
  const tmp = `${file}.tmp-${process.pid}`;
  writeFileSync(tmp, data);
  renameSync(tmp, file);
};

interface Answer {
  readonly status: number;
  readonly contentType: string;
  readonly bytes: Uint8Array;
}

/** 429s in a row on one request: at most this many attempts (each one is a request). */
const MAX_BUSY_ATTEMPTS = 12;
/** 500s (an error of the server, not an outage) in a row: retried once only. */
const MAX_SERVER_ERRORS = 1;

/**
 * GETs with the API key. 429 waits `Retry-After` (or `retryAfterMs`), longer
 * at each 429 in a row, and tries again, unless the wait asked is longer than
 * `maxWaitMs` (an older server's daily quota or daily export budget) or
 * the 429s in a row went over `maxWaitMs` or {@link MAX_BUSY_ATTEMPTS}; 502,
 * 503, 504 and network failures are retried with backoff, except
 * `history_timeout`: the server already spent a whole request on one hour,
 * trying again at once would only repeat it. Another 5xx is retried once.
 * `keep(status, body)`: an answer that is not an error of the request.
 */
class Http {
  requests = 0;
  #last = 0;
  constructor(readonly c: ExportConnection) {}

  async raw(
    path: string,
    query: Record<string, string>,
    keep?: (status: number, body: Json) => boolean,
    /** A JSON body: the request is a POST. */
    post?: string,
  ): Promise<Answer> {
    const f = this.c.fetch ?? fetch;
    const url = new URL(this.c.url.replace(/\/+$/, "") + path);
    for (const [k, v] of Object.entries(query)) url.searchParams.set(k, v);
    let failures = 0;
    let serverErrors = 0;
    let busy = 0;
    let waited = 0;
    for (;;) {
      if (this.c.rpm) {
        const gap = 60_000 / this.c.rpm - (Date.now() - this.#last);
        if (gap > 0) await sleep(gap, this.c.signal);
      }
      this.#last = Date.now();
      this.requests++;
      let response: Response;
      let bytes: Uint8Array;
      try {
        response = await f(url, {
          headers: {
            authorization: `Bearer ${this.c.apiKey}`,
            ...(post !== undefined
              ? { "content-type": "application/json" }
              : {}),
          },
          ...(post !== undefined ? { method: "POST", body: post } : {}),
          ...(this.c.signal ? { signal: this.c.signal } : {}),
        });
        bytes = new Uint8Array(await response.arrayBuffer());
      } catch (error) {
        if (this.c.signal?.aborted) throw error;
        if (++failures > (this.c.maxRetries ?? 8))
          throw new ExportError(
            `Network error on ${url.pathname}: ${String(error)}`,
            "network",
          );
        await sleep(Math.min(30_000, 500 * 2 ** failures), this.c.signal);
        continue;
      }
      const contentType = response.headers.get("content-type") ?? "";
      if (response.ok) return { status: response.status, contentType, bytes };
      let body: Json = null;
      try {
        body = JSON.parse(new TextDecoder().decode(bytes)) as Json;
      } catch {
        body = null;
      }
      if (keep?.(response.status, body))
        return { status: response.status, contentType, bytes };
      const err = (body as { error?: unknown } | null)?.error;
      const code =
        typeof err === "string"
          ? err
          : typeof (err as { code?: unknown } | undefined)?.code === "string"
            ? (err as { code: string }).code
            : `http_${response.status}`;
      const message =
        (err as { message?: string } | undefined)?.message ?? code;
      const after = response.headers.get("retry-after");
      const header = after === null ? Number.NaN : Number(after);
      const bodyRetry = (body as { retryAfterMs?: unknown } | null)
        ?.retryAfterMs;
      const retryMs =
        typeof bodyRetry === "number"
          ? bodyRetry
          : Number.isFinite(header) && header >= 0
            ? header * 1000
            : undefined;
      if (response.status === 429) {
        const maxWait = this.c.maxWaitMs ?? 300_000;
        const asked = retryMs ?? 60_000;
        if (asked > maxWait)
          throw new ExportError(
            `${code}: ${message} Retry after ${Math.round(asked / 1000)} s: run the same command again then, the export resumes where it stopped.`,
            code,
            429,
          );
        // Longer at each 429 in a row: a busy server is asked less often.
        const wait = Math.max(asked, Math.min(30_000, 1000 * 2 ** busy));
        if (++busy >= MAX_BUSY_ATTEMPTS || waited + wait > maxWait)
          throw new ExportError(
            `${code}: ${message} The server answered 429 ${busy} times in a row (${Math.round(waited / 1000)} s): run the same command again later, the export resumes where it stopped.`,
            code,
            429,
          );
        waited += wait;
        await sleep(wait, this.c.signal);
        continue;
      }
      if (
        response.status >= 500 &&
        response.status !== 502 &&
        response.status !== 503 &&
        response.status !== 504
      ) {
        // An error of the server for this request: asking again rarely helps.
        if (++serverErrors > MAX_SERVER_ERRORS)
          throw new ExportError(
            `${response.status} ${code}: ${message}`,
            code,
            response.status,
          );
        await sleep(Math.min(30_000, 500 * 2 ** serverErrors), this.c.signal);
        continue;
      }
      if (response.status >= 500 && code !== "history_timeout") {
        if (++failures > (this.c.maxRetries ?? 8))
          throw new ExportError(
            `${response.status} ${code}: ${message}`,
            code,
            response.status,
          );
        await sleep(
          retryMs ?? Math.min(30_000, 500 * 2 ** failures),
          this.c.signal,
        );
        continue;
      }
      throw new ExportError(
        `${response.status} ${code}: ${message}`,
        code,
        response.status,
      );
    }
  }

  /** The JSON of an answer: 2xx, or one that `keep` accepts. */
  async get(
    path: string,
    query: Record<string, string>,
    keep?: (status: number, body: Json) => boolean,
    post?: string,
  ): Promise<{ status: number; body: Json }> {
    const answer = await this.raw(path, query, keep, post);
    const text = new TextDecoder().decode(answer.bytes);
    try {
      return {
        status: answer.status,
        body: text ? (JSON.parse(text) as Json) : null,
      };
    } catch {
      throw new ExportError(`${path}: the answer is not JSON`, "decode");
    }
  }
}

/** Meta of an export answer. */
interface HourMeta {
  readonly format?: string;
  readonly coverage?: ReadMeta["coverage"];
  readonly batch?: { hour: number; zstdBytes: number } | null;
  readonly resumeAfterHour?: number | null;
  readonly done?: boolean;
}

/** `"ZXH1" | u32 LE meta length | meta JSON | exported hour`. */
export function parseFrame(bytes: Uint8Array): {
  meta: HourMeta;
  file: Uint8Array;
} {
  const magic = String.fromCharCode(...bytes.subarray(0, 4));
  if (bytes.length < 8 || magic !== "ZXH1")
    throw new ExportError(
      "Unexpected answer from the history route (not an export frame)",
      "decode",
    );
  const n = new DataView(bytes.buffer, bytes.byteOffset).getUint32(4, true);
  if (8 + n > bytes.length)
    throw new ExportError("Truncated answer of the history route", "decode");
  const meta = JSON.parse(
    new TextDecoder().decode(bytes.subarray(8, 8 + n)),
  ) as HourMeta;
  if (meta.format !== "zyrk-hour/2")
    throw new ExportError(
      `Unexpected answer from the history route (format ${String(meta.format)}): update the SDK`,
      "decode",
    );
  const file = bytes.subarray(8 + n);
  if (meta.batch && file.length !== meta.batch.zstdBytes)
    throw new ExportError("Truncated answer of the history route", "decode");
  return { meta, file };
}

function loadMeta(file: string): ReadMeta | undefined {
  if (!existsSync(file)) return undefined;
  try {
    return JSON.parse(readFileSync(file, "utf8")) as ReadMeta;
  } catch {
    // A progress file cut by a crash: start this part again.
    return undefined;
  }
}

/** Removes temporary files left by an interrupted run (any process). */
function cleanTemporaries(dir: string) {
  for (const name of readdirSync(dir))
    if (/\.tmp-\d+$/.test(name)) rmSync(join(dir, name), { force: true });
}

/**
 * The first hour to download again in a finished export: an hour that was
 * open (`live`) or not sealed yet when it was exported may have changed.
 * `null`: nothing to refresh.
 */
export function staleFrom(meta: ReadMeta, dir: string): number | null {
  const sealed = meta.coverage?.sealedUntilMs ?? 0;
  let from: number | null =
    sealed < meta.untilMs || meta.coverage?.preparing
      ? Math.floor(Math.max(sealed, meta.sinceMs) / HOUR_MS) - 1
      : null;
  for (const hour of meta.hours) {
    if (from !== null && hour >= from) break;
    let live = false;
    try {
      const { header } = decompressHour(readFileSync(join(dir, `${hour}.zhb`)));
      // Written before the one-side virtual reserve bits: a pool with one
      // virtual side has none in it.
      live =
        header.source === "live" || (header.market && !header.virtualSides);
    } catch {
      live = true; // unreadable: download it again
    }
    if (live) {
      from = hour;
      break;
    }
  }
  return from;
}

async function exportPart(
  http: Http,
  out: string,
  s: ReadSpec,
  sinceMs: number,
  untilMs: number,
  progress: { bytes: number },
  refresh: boolean,
  onProgress?: (p: ExportProgress) => void,
  onWarning?: (message: string) => void,
): Promise<ReadMeta> {
  const id = readId(s, sinceMs, untilMs);
  const dir = join(out, "reads", id);
  mkdirSync(dir, { recursive: true });
  cleanTemporaries(dir);
  const file = join(dir, "read.json");
  const fresh: ReadMeta = {
    format: READ_FORMAT,
    ...s,
    sinceMs,
    untilMs,
    coverage: null,
    afterHour: null,
    done: false,
    hours: [],
    hashes: {},
    updatedAt: new Date().toISOString(),
  };
  let meta: ReadMeta = refresh ? fresh : (loadMeta(file) ?? fresh);
  if (meta.done) {
    const from = staleFrom(meta, dir);
    if (from !== null) {
      onWarning?.(
        `${id}: hours from ${new Date(from * HOUR_MS).toISOString()} were open or not sealed when exported, or exported by an older version; downloading them again`,
      );
      const hours = meta.hours.filter((h) => h < from);
      meta = {
        ...meta,
        done: false,
        afterHour: hours.length ? from - 1 : null,
        hours,
        hashes: Object.fromEntries(
          Object.entries(meta.hashes ?? {}).filter(([h]) => Number(h) < from),
        ),
      };
    }
  }
  const save = () => writeAtomic(file, JSON.stringify(meta, null, 1));
  save();
  while (!meta.done) {
    const query: Record<string, string> = {
      since_ms: String(sinceMs),
      until_ms: String(untilMs),
      side: s.side,
      allow_partial: "true",
      with_signatures: String(s.withSignatures),
      with_market: String(s.withMarket),
      with_events: String(s.withEvents),
      with_order: String(s.withOrder),
      with_tx: String(!!s.withTx),
    };
    if (s.columns) query.columns = s.columns.join(",");
    if (meta.afterHour !== null) query.after_hour = String(meta.afterHour);
    const answer = await http.raw(
      `/v1/functions/history/${s.scope}/${encodeURIComponent(s.key)}`,
      query,
    );
    const { meta: m, file: bytes } = parseFrame(answer.bytes);
    const coverage = m.coverage ?? meta.coverage;
    if (!m.batch) {
      if (typeof m.resumeAfterHour === "number") {
        // The server scanned its share of empty hours: carry on after them.
        meta = { ...meta, coverage, afterHour: m.resumeAfterHour };
        save();
        continue;
      }
      const sealed = coverage?.sealedUntilMs ?? 0;
      meta = {
        ...meta,
        coverage,
        done: true,
        updatedAt: new Date().toISOString(),
      };
      save();
      if (sealed < untilMs)
        onWarning?.(
          `${id}: history after ${new Date(sealed).toISOString()} was not sealed yet; run zyrk export again later to get its final hours`,
        );
      onProgress?.({
        read: id,
        hour: null,
        hours: meta.hours.length,
        done: true,
        bytes: progress.bytes,
      });
      break;
    }
    const { hour } = m.batch;
    // Checked before it is kept: a truncated or altered answer never becomes
    // a file (zstd checks its frame checksum).
    let header;
    try {
      header = decompressHour(bytes).header;
    } catch (e) {
      throw new ExportError(`Hour ${hour}: ${(e as Error).message}`, "decode");
    }
    if (header.hour !== hour)
      throw new ExportError(`Hour ${hour}: inconsistent file`, "decode");
    if (meta.afterHour !== null && hour <= meta.afterHour)
      throw new ExportError(`Hour ${hour} came twice`, "decode");
    writeAtomic(join(dir, `${hour}.zhb`), bytes);
    progress.bytes += bytes.length;
    meta = {
      ...meta,
      coverage,
      afterHour: hour,
      hours: [...meta.hours, hour],
      hashes: { ...meta.hashes, [String(hour)]: sha256(bytes) },
      updatedAt: new Date().toISOString(),
    };
    save();
    onProgress?.({
      read: id,
      hour,
      hours: meta.hours.length,
      done: false,
      bytes: progress.bytes,
    });
  }
  return meta;
}

/** Exports one read (cut into parts of at most 30 days). Resumes an interrupted export. */
export async function exportHistory(
  connection: ExportConnection,
  out: string,
  read: ExportRead,
): Promise<ExportSummary> {
  const http = new Http(connection);
  const s = readSpec(read);
  const progress = { bytes: 0 };
  const reads: ReadMeta[] = [];
  for (const [a, b] of parts(read.sinceMs, read.untilMs)) {
    if (b - a > MAX_WINDOW_MS) throw new ExportError("part too long", "bug");
    reads.push(
      await exportPart(
        http,
        out,
        s,
        a,
        b,
        progress,
        !!read.refresh,
        connection.onProgress,
        connection.onWarning,
      ),
    );
  }
  return { reads, requests: http.requests, bytes: progress.bytes };
}

/**
 * Errors the service's reader answers for the arguments of a call, whatever
 * the moment (answered 400 by the data routes): saved
 * as the answer, a local run throws them as a hosted call does. Outages
 * (503: `history_preparing`, `storage_busy`, `history_unavailable`,
 * `history_timeout`), limits of the export (429) and refusals (401, 403,
 * 404) are never saved: retried or reported, as for hours.
 * `query_work_limit` depends on the size of the call (a window, a busy
 * token) and, near its limit, on the load of the server: saved too, as the
 * error a hosted call made at that moment throws.
 */
const RECORDED = new Set([
  "invalid_window",
  "invalid_parameter",
  "invalid_limit",
  "invalid_amount",
  "invalid_cursor",
  "usd_volume_unavailable",
  "invalid_quote",
  "partial_coverage",
  "query_work_limit",
]);

/** `{ error: { kind, code, message }, retryAfterMs }` of a data route. */
type Answered =
  | { readonly ok: Json }
  | { readonly error: Json; readonly code: string };

const recordable = (status: number, body: Json) => {
  const e = (body as { error?: Record<string, unknown> } | null)?.error;
  return (
    status === 400 &&
    typeof e === "object" &&
    e !== null &&
    typeof e.kind === "string" &&
    typeof e.code === "string" &&
    typeof e.message === "string" &&
    RECORDED.has(e.code)
  );
};

/**
 * GET on a route added for local runs: an older server answers 404 there.
 * Stops with a clear error then (no other route serves this data).
 */
async function getNew(
  http: Http,
  path: string,
  query: Record<string, string>,
  what: string,
): Promise<Answered> {
  try {
    const { status, body } = await http.get(path, query, recordable);
    if (status !== 400) return { ok: body };
    const e = (
      body as { error: { kind: string; code: string; message: string } }
    ).error;
    const retry = (body as { retryAfterMs?: unknown }).retryAfterMs;
    return {
      code: e.code,
      error: {
        error: { kind: e.kind, code: e.code, message: e.message },
        ...(typeof retry === "number" ? { retryAfterMs: retry } : {}),
      },
    };
  } catch (error) {
    if (error instanceof ExportError && error.status === 404)
      throw new ExportError(
        `This server does not export ${what} yet (it answered 404): it must be upgraded first. Trades (--token, --wallet) export as before.`,
        "unsupported_server",
        404,
      );
    throw error;
  }
}

/**
 * Writes the answer of one call: `<dir>/<name>` when it succeeded, else
 * `errors/<dir>/<name>` (older versions of the SDK never read it: to them
 * the call was not exported). The other one is removed, so that the folder
 * holds only the latest answer.
 */
function save(
  connection: ExportConnection,
  out: string,
  [dir, name]: [string, string],
  answer: Answered,
  content: Json,
  call: string,
) {
  const ok = join(out, dir, name);
  const failed = join(out, "errors", dir, name);
  const [file, other] = "ok" in answer ? [ok, failed] : [failed, ok];
  mkdirSync(dirname(file), { recursive: true });
  writeAtomic(file, JSON.stringify(content));
  rmSync(other, { force: true });
  if (!("ok" in answer))
    connection.onWarning?.(
      `${call} answered ${answer.code}: saved as its answer; the same call in a local run throws this error, as a hosted call does now`,
    );
}

/**
 * Saves the totals of a mint for `ctx.data.tokenTotals`, and its info for
 * `ctx.data.tokenInfo`, as hosted programs receive them. Returns the totals,
 * or the error answer saved for them (`{ error: { kind, code, message } }`).
 */
export async function exportTotals(
  connection: ExportConnection,
  out: string,
  mint: string,
  quote: string | null = null,
): Promise<Json> {
  const http = new Http(connection);
  const key = encodeURIComponent(mint);
  const body = await getNew(
    http,
    `/v1/functions/totals/${key}`,
    quote ? { quote } : {},
    "totals (--totals)",
  );
  const info = await getNew(
    http,
    `/v1/functions/info/${key}`,
    {},
    "totals (--totals)",
  );
  const content = (a: Answered) => ("ok" in a ? a.ok : a.error);
  const totals = content(body);
  save(
    connection,
    out,
    ["totals", totalsName(mint, quote)],
    body,
    totals,
    "tokenTotals",
  );
  save(
    connection,
    out,
    ["info", infoName(mint)],
    info,
    content(info),
    "tokenInfo",
  );
  return totals;
}

/**
 * Saves the answer of `ctx.compute(plan)` (a plan or an array of plans), as
 * the service computes it for a function (`POST /v1/functions/compute`, the
 * same engine), so that the same call in a local run finds it. Relative
 * windows (`last`, an `until` left out) are resolved now, at export. An
 * error answer (an invalid plan, a limit) is saved as that error.
 */
export async function exportCompute(
  connection: ExportConnection,
  out: string,
  plan: Json,
): Promise<{ rows: number | null }> {
  const http = new Http(connection);
  mkdirSync(join(out, "compute"), { recursive: true });
  let answer: Answered;
  try {
    const { status, body } = await http.get(
      "/v1/functions/compute",
      {},
      recordable,
      JSON.stringify({ plan }),
    );
    if (status === 200) answer = { ok: body };
    else {
      const e = (
        body as { error: { kind: string; code: string; message: string } }
      ).error;
      const retry = (body as { retryAfterMs?: unknown }).retryAfterMs;
      answer = {
        code: e.code,
        error: {
          error: { kind: e.kind, code: e.code, message: e.message },
          ...(typeof retry === "number" ? { retryAfterMs: retry } : {}),
        },
      };
    }
  } catch (error) {
    if (error instanceof ExportError && error.status === 404)
      throw new ExportError(
        "This server does not run ctx.compute for local runs yet (it answered 404): it must be upgraded first.",
        "unsupported_server",
        404,
      );
    throw error;
  }
  save(
    connection,
    out,
    ["compute", `${computeName(plan)}.json`],
    answer,
    "ok" in answer
      ? { plan, result: answer.ok }
      : { plan, ...(answer.error as Record<string, Json>) },
    "compute",
  );
  const ok =
    "ok" in answer ? (answer.ok as { length?: unknown } | Json[]) : null;
  return {
    rows:
      ok === null
        ? null
        : Array.isArray(ok)
          ? ok.length
          : typeof ok.length === "number"
            ? ok.length
            : null,
  };
}

/**
 * Saves the answer of `ctx.data.tokenSnapshots(query)` (or of
 * `creatorHistory(wallet, options)`: the query `{ creator: wallet,
 * ...options }`), as the service gives it to a function (`POST
 * /v1/functions/snapshots`, the same reader), so that the same call in a
 * local run finds it. An error answer is saved as that error.
 */
export async function exportSnapshots(
  connection: ExportConnection,
  out: string,
  query: Json,
): Promise<{ rows: number | null }> {
  const http = new Http(connection);
  mkdirSync(join(out, "snapshots"), { recursive: true });
  let answer: Answered;
  try {
    const { status, body } = await http.get(
      "/v1/functions/snapshots",
      {},
      recordable,
      JSON.stringify({ query }),
    );
    if (status === 200) answer = { ok: body };
    else {
      const e = (
        body as { error: { kind: string; code: string; message: string } }
      ).error;
      const retry = (body as { retryAfterMs?: unknown }).retryAfterMs;
      answer = {
        code: e.code,
        error: {
          error: { kind: e.kind, code: e.code, message: e.message },
          ...(typeof retry === "number" ? { retryAfterMs: retry } : {}),
        },
      };
    }
  } catch (error) {
    if (error instanceof ExportError && error.status === 404)
      throw new ExportError(
        "This server does not answer token snapshots for local runs yet (it answered 404): it must be upgraded first.",
        "unsupported_server",
        404,
      );
    throw error;
  }
  save(
    connection,
    out,
    ["snapshots", `${computeName(query)}.json`],
    answer,
    "ok" in answer
      ? { query, result: answer.ok }
      : { query, ...(answer.error as Record<string, Json>) },
    "snapshots",
  );
  const ok = "ok" in answer ? (answer.ok as { length?: unknown }) : null;
  return {
    rows: ok !== null && typeof ok.length === "number" ? ok.length : null,
  };
}

/**
 * Saves every page of a volume search for `params`, following the
 * cursor exactly as `ctx.data.volumeSearch` does, so that the same call in
 * a local run finds each page. A page answered by an error (an invalid
 * parameter...) is saved as that error, and ends the search, as it does in a
 * hosted call.
 */
export async function exportVolumeSearch(
  connection: ExportConnection,
  out: string,
  params: VolumeSearchParams,
): Promise<number> {
  const http = new Http(connection);
  mkdirSync(join(out, "volume"), { recursive: true });
  let p: Record<string, unknown> = { ...params };
  for (let pages = 1; ; pages++) {
    const flat: [string, string][] = Object.entries(p)
      .filter(([, v]) => v !== undefined && v !== null)
      .map(([k, v]) => [k, String(v)]);
    const answer = await getNew(
      http,
      "/v1/functions/volume/search",
      Object.fromEntries(flat),
      "volume searches (--volume-search)",
    );
    save(
      connection,
      out,
      ["volume", `${volumeName(flat)}.json`],
      answer,
      "ok" in answer
        ? { params: flat, page: answer.ok }
        : { params: flat, ...(answer.error as Record<string, Json>) },
      `volumeSearch (page ${pages})`,
    );
    if (!("ok" in answer)) return pages;
    const page = answer.ok;
    const next = (page as { nextCursor?: unknown } | null)?.nextCursor;
    if (next === null || next === undefined) return pages;
    if (typeof next !== "string" || next === p.cursor)
      throw new ExportError("Invalid next cursor", "decode");
    const w = (page as { window?: { since?: unknown; until?: unknown } })
      .window;
    if (w && typeof w === "object" && "since" in w)
      p = { ...p, since: w.since, until: w.until };
    p = { ...p, cursor: next };
  }
}
