/**
 * `zyrk export`: downloads history through the public HTTP API into a data
 * directory that `zyrk dev` / `runLocal` read (layout in local-data.ts).
 *
 * Hours come from `GET /v1/functions/history/{token|wallet}/{key}`, one per
 * request, read on the server by the same column reader as the sandbox and
 * sent as the exported file itself: what is written is what a hosted
 * program receives. Windows longer than 31 days are cut into parts that end
 * on UTC day boundaries. Every hour is written before the progress file, so
 * an interrupted export resumes where it stopped. 429 (rate limit) and 503
 * are retried after `Retry-After`; a daily quota stops the export, to be
 * resumed the next day.
 */
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { decompressHour } from "./hourfile.js";
import {
  READ_FORMAT,
  readId,
  spec as readSpec,
  totalsName,
  volumeName,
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
  /** At most this many requests per minute (default: as fast as the server allows). */
  readonly rpm?: number;
  /** Network or 5xx failures tolerated in a row before giving up (default 8). */
  readonly maxRetries?: number;
  /** Longest wait accepted on a 429 before stopping (default 5 minutes): a daily quota stops the export. */
  readonly maxWaitMs?: number;
  readonly fetch?: typeof fetch;
  readonly signal?: AbortSignal;
  readonly onProgress?: (progress: ExportProgress) => void;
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

/** GETs JSON with the API key, retrying 429/5xx/network failures as documented above. */
class Http {
  requests = 0;
  #last = 0;
  constructor(readonly c: ExportConnection) {}

  async get(path: string, query: Record<string, string>): Promise<Json> {
    const f = this.c.fetch ?? fetch;
    const url = new URL(this.c.url.replace(/\/+$/, "") + path);
    for (const [k, v] of Object.entries(query)) url.searchParams.set(k, v);
    let failures = 0;
    for (;;) {
      if (this.c.rpm) {
        const gap = 60_000 / this.c.rpm - (Date.now() - this.#last);
        if (gap > 0) await sleep(gap, this.c.signal);
      }
      this.#last = Date.now();
      this.requests++;
      let response: Response;
      try {
        response = await f(url, {
          headers: { authorization: `Bearer ${this.c.apiKey}` },
          ...(this.c.signal ? { signal: this.c.signal } : {}),
        });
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
      const text = await response.text();
      let body: Json = null;
      try {
        body = text ? (JSON.parse(text) as Json) : null;
      } catch {
        body = null;
      }
      if (response.ok) return body;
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
        const wait = retryMs ?? 60_000;
        if (wait > (this.c.maxWaitMs ?? 300_000))
          throw new ExportError(
            `${code}: quota reached, retry after ${Math.round(wait / 1000)} s. Run the same command again then: the export resumes where it stopped.`,
            code,
            429,
          );
        await sleep(wait, this.c.signal);
        continue;
      }
      if (response.status >= 500) {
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
}

function loadMeta(file: string): ReadMeta | undefined {
  return existsSync(file)
    ? (JSON.parse(readFileSync(file, "utf8")) as ReadMeta)
    : undefined;
}

async function exportPart(
  http: Http,
  out: string,
  s: ReadSpec,
  sinceMs: number,
  untilMs: number,
  progress: { bytes: number },
  onProgress?: (p: ExportProgress) => void,
): Promise<ReadMeta> {
  const id = readId(s, sinceMs, untilMs);
  const dir = join(out, "reads", id);
  mkdirSync(dir, { recursive: true });
  const file = join(dir, "read.json");
  let meta: ReadMeta = loadMeta(file) ?? {
    format: READ_FORMAT,
    ...s,
    sinceMs,
    untilMs,
    coverage: null,
    afterHour: null,
    done: false,
    hours: [],
    updatedAt: new Date().toISOString(),
  };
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
    };
    if (meta.afterHour !== null) query.after_hour = String(meta.afterHour);
    const body = (await http.get(
      `/v1/functions/history/${s.scope}/${encodeURIComponent(s.key)}`,
      query,
    )) as {
      format?: string;
      coverage?: ReadMeta["coverage"];
      batch?: { hour: number; zstd: string } | null;
    } | null;
    if (body?.format !== "zyrk-hour/1")
      throw new ExportError(
        `Unexpected answer from the history route (format ${String(body?.format)})`,
        "decode",
      );
    const coverage = body.coverage ?? meta.coverage;
    if (!body.batch) {
      meta = {
        ...meta,
        coverage,
        done: true,
        updatedAt: new Date().toISOString(),
      };
      save();
      onProgress?.({
        read: id,
        hour: null,
        hours: meta.hours.length,
        done: true,
        bytes: progress.bytes,
      });
      break;
    }
    const { hour } = body.batch;
    const bytes = Buffer.from(body.batch.zstd, "base64");
    // Checked before it is kept: a truncated answer never becomes a file.
    if (decompressHour(bytes).header.hour !== hour)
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
      await exportPart(http, out, s, a, b, progress, connection.onProgress),
    );
  }
  return { reads, requests: http.requests, bytes: progress.bytes };
}

/** Saves `/v1/tokens/{mint}/totals` for `ctx.data.tokenTotals`. */
export async function exportTotals(
  connection: ExportConnection,
  out: string,
  mint: string,
  quote: string | null = null,
): Promise<Json> {
  const http = new Http(connection);
  const body = await http.get(
    `/v1/tokens/${encodeURIComponent(mint)}/totals`,
    quote ? { quote } : {},
  );
  mkdirSync(join(out, "totals"), { recursive: true });
  writeAtomic(
    join(out, "totals", totalsName(mint, quote)),
    JSON.stringify(body),
  );
  return body;
}

/**
 * Saves every page of `/v1/volume/search` for `params`, following the
 * cursor exactly as `ctx.data.volumeSearch` does, so that the same call in
 * a local run finds each page.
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
    const page = await http.get("/v1/volume/search", Object.fromEntries(flat));
    writeAtomic(
      join(out, "volume", `${volumeName(flat)}.json`),
      JSON.stringify({ params: flat, page }),
    );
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
