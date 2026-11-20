/**
 * Test doubles: in-memory hour batches and a fake sandbox that runs a built
 * bundle in a fresh `node:vm` context with a scripted `ctx`. They stand in
 * for the executor and orchestrator threads.
 */
import vm from "node:vm";
import { mkdtempSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type {
  Context,
  HourBatch,
  Json,
  JobResult,
  Program,
  StorageArea,
  StorageBody,
  StorageObjectHead,
  StoragePutOptions,
} from "../dist/sdk.js";
import { storageLimits } from "../dist/limits.js";

export interface Row {
  line: number;
  op?: number;
  timeMs: number;
  side: "buy" | "sell";
  mint: string;
  trader: string | null;
  quoteMint?: string;
  tokenAmount: number;
  quoteAmount: number;
}

export const SOL = "So11111111111111111111111111111111111111112";

/** One hour of rows as columns, with a dictionary like the sandbox builds. */
export function makeBatch(hour: number, rows: readonly Row[]): HourBatch {
  const n = rows.length;
  const addresses: string[] = [];
  const index = new Map<string, number>();
  const id = (a: string) => {
    let i = index.get(a);
    if (i === undefined) {
      i = addresses.length;
      addresses.push(a);
      index.set(a, i);
    }
    return i;
  };
  const f64 = () => new Float64Array(n).fill(Number.NaN);
  const batch = {
    hour,
    source: "sealed" as const,
    complete: true,
    skipped: 0,
    length: n,
    addresses,
    line: new Uint32Array(n),
    op: new Uint16Array(n),
    slot: new Float64Array(n),
    timeMs: new Float64Array(n),
    receivedMs: f64(),
    side: new Uint8Array(n),
    protocol: new Uint8Array(n),
    mint: new Uint32Array(n),
    pool: new Int32Array(n).fill(-1),
    trader: new Int32Array(n),
    quoteMint: new Uint32Array(n),
    tokenRaw: new BigUint64Array(n),
    tokenDecimals: new Uint8Array(n).fill(6),
    quoteRaw: new BigUint64Array(n),
    quoteDecimals: new Uint8Array(n).fill(9),
    tokenAmount: new Float64Array(n),
    quoteAmount: new Float64Array(n),
    price: f64(),
    priceSol: f64(),
    priceUsd: f64(),
    quotePriceUsd: f64(),
    usdValue: f64(),
  };
  rows.forEach((r, i) => {
    batch.line[i] = r.line;
    batch.op[i] = r.op ?? 0;
    batch.slot[i] = 1000 + r.line;
    batch.timeMs[i] = r.timeMs;
    batch.side[i] = r.side === "sell" ? 1 : 0;
    batch.mint[i] = id(r.mint);
    batch.trader[i] = r.trader === null ? -1 : id(r.trader);
    batch.quoteMint[i] = id(r.quoteMint ?? SOL);
    batch.tokenAmount[i] = r.tokenAmount;
    batch.quoteAmount[i] = r.quoteAmount;
    batch.tokenRaw[i] = BigInt(Math.round(r.tokenAmount * 1e6));
    batch.quoteRaw[i] = BigInt(Math.round(r.quoteAmount * 1e9));
    batch.price[i] = r.quoteAmount / r.tokenAmount;
    batch.priceSol[i] = r.quoteAmount / r.tokenAmount;
  });
  return batch;
}

/** Groups rows by hour into batches, in provider order. */
export function batchesOf(rows: readonly Row[]): HourBatch[] {
  const byHour = new Map<number, Row[]>();
  for (const r of rows) {
    const hour = Math.floor(r.timeMs / 3_600_000);
    byHour.set(hour, [...(byHour.get(hour) ?? []), r]);
  }
  return [...byHour]
    .sort((a, b) => a[0] - b[0])
    .map(([hour, rs]) =>
      makeBatch(
        hour,
        rs.sort((a, b) => a.line - b.line || (a.op ?? 0) - (b.op ?? 0)),
      ),
    );
}

/** Loads a bundle in a fresh V8 context, as the sandbox does at deploy. */
export function loadBundle(code: string): Program & Record<string, unknown> {
  const context = vm.createContext({});
  vm.runInContext(code, context);
  return (context as { __app: { default: Program & Record<string, unknown> } })
    .__app.default;
}

export interface FakeWorld {
  trades: Row[];
  state?: Map<string, Json>;
  emitted?: Json[];
  webhooks?: Json[];
  storage?: Context["storage"];
}

const toBytes = (v: StorageBody): Uint8Array =>
  typeof v === "string"
    ? new TextEncoder().encode(v)
    : v instanceof ArrayBuffer
      ? new Uint8Array(v)
      : new Uint8Array(v.buffer, v.byteOffset, v.byteLength).slice();

/** An in-memory `ctx.storage` area, Lakebed's `MemoryStorageProvider` with our shape (no quota, no expiry). */
export function memoryStorageArea(
  area: "short" | "long" | "durable",
  objects = new Map<string, { body: Uint8Array; head: StorageObjectHead }>(),
): StorageArea {
  let etag = 0;
  const store = (
    key: string,
    body: Uint8Array,
    o: StoragePutOptions = {},
    fallback = "application/octet-stream",
  ): StorageObjectHead => {
    if (o.ifAbsent && objects.has(key))
      throw Object.assign(new Error("exists"), { code: "already_exists" });
    const current = objects.get(key)?.head.etag;
    if (
      o.ifMatch !== undefined &&
      (current === undefined || (o.ifMatch !== "*" && o.ifMatch !== current))
    )
      throw Object.assign(new Error("changed"), {
        code: "precondition_failed",
      });
    const head = {
      key,
      size: body.length,
      contentType: o.contentType ?? fallback,
      metadata: { ...o.metadata },
      lastModified: new Date(0).toISOString(),
      writtenAt: 0,
      expiresAt: area === "durable" ? null : 1,
      etag: String(++etag),
    };
    objects.set(key, { body, head });
    return head;
  };
  const self: StorageArea = {
    put: async (key, body, o) =>
      store(
        key,
        toBytes(body),
        o,
        typeof body === "string" ? "text/plain; charset=utf-8" : undefined,
      ),
    get: async (key, range) => {
      const object = objects.get(key);
      if (!object) return null;
      const offset = range?.offset ?? 0;
      return {
        ...object.head,
        body: object.body.slice(offset, offset + (range?.length ?? Infinity)),
      };
    },
    head: async (key) => objects.get(key)?.head ?? null,
    delete: async (key, o) => {
      const current = objects.get(key)?.head.etag;
      if (
        o?.ifMatch !== undefined &&
        (current === undefined || (o.ifMatch !== "*" && o.ifMatch !== current))
      )
        throw Object.assign(new Error("changed"), {
          code: "precondition_failed",
        });
      objects.delete(key);
    },
    list: async (prefix = "", o) => {
      const all = [...objects.values()]
        .map((x) => x.head)
        .filter(
          (h) =>
            h.key.startsWith(prefix) &&
            (o?.after === undefined || h.key > o.after),
        )
        .sort((a, b) => (a.key < b.key ? -1 : 1));
      const max = o?.maxObjects ?? storageLimits.maxList;
      const page = all
        .slice(0, max)
        .map(({ key, size, contentType, lastModified, expiresAt }) => ({
          key,
          size,
          contentType,
          lastModified,
          expiresAt,
        }));
      const truncated = all.length > max;
      return Object.assign(page, {
        cursor: truncated ? page[page.length - 1]!.key : null,
        truncated,
      });
    },
    usage: async () => {
      const bytes = [...objects.values()].reduce((n, x) => n + x.head.size, 0);
      return {
        area,
        initialized: true,
        usedBytes: bytes,
        reservedBytes: 0,
        uncertainBytes: 0,
        committedBytes: bytes,
        deletingBytes: 0,
        objects: objects.size,
        reservations: [],
        quotaBytes:
          storageLimits[
            area === "short"
              ? "shortQuotaBytes"
              : area === "long"
                ? "longQuotaBytes"
                : "durableQuotaBytes"
          ],
        ttlMs:
          area === "durable"
            ? null
            : storageLimits[area === "short" ? "shortTtlMs" : "longTtlMs"],
        maxObjectBytes: storageLimits.maxObjectBytes,
      };
    },
    getText: async (key) => {
      const object = await self.get(key);
      return object && new TextDecoder().decode(object.body);
    },
    getJSON: async (key) => {
      const text = await self.getText(key);
      return text === null ? null : (JSON.parse(text) as Json);
    },
    putJSON: async (key, value, o) =>
      store(key, toBytes(JSON.stringify(value)), {
        ...o,
        contentType: "application/json",
      }),
    writer: async (key, o) => {
      const parts: Uint8Array[] = [];
      return {
        write: async (chunk) => void parts.push(toBytes(chunk)),
        close: async () => {
          const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
          let at = 0;
          for (const p of parts) (out.set(p, at), (at += p.length));
          return store(key, out, o);
        },
        abort: async () => void (parts.length = 0),
      };
    },
  };
  return self;
}

/**
 * Runs `fn` of a loaded program with a scripted `ctx`: history from
 * `world.trades`, jobs run in-process (as if each had its own worker).
 */
export async function runFunction(
  program: Program,
  fn: string,
  args: Json,
  world: FakeWorld,
): Promise<unknown> {
  const state = (world.state ??= new Map());
  const emitted = (world.emitted ??= []);
  const jobs = new Map<string, Promise<JobResult>>();
  let next = 0;
  const select = (
    filter: (r: Row) => boolean,
    q: { sinceMs: number; untilMs: number; side?: "buy" | "sell" },
  ) =>
    (async function* () {
      for (const b of batchesOf(
        world.trades.filter(
          (r) =>
            filter(r) &&
            r.timeMs >= q.sinceMs &&
            r.timeMs < q.untilMs &&
            (!q.side || r.side === q.side),
        ),
      ))
        yield b;
    })();
  const json = (v: unknown) => JSON.parse(JSON.stringify(v ?? null)) as Json;
  const ctx: Context = {
    execution: {
      id: "exec-1",
      workflow: "wf-1",
      program: "test",
      version: "v",
      attempt: 1,
    },
    data: {
      walletTrades: (wallet, q) => select((r) => r.trader === wallet, q),
      tokenTrades: (mint, q) => select((r) => r.mint === mint, q),
      tokenTotals: async () => ({}),
      tokenInfo: async (mint) => ({
        mint,
        known: false,
        createdMs: null,
        creation: null,
        metadata: null,
      }),
      volumeSearch: async function* () {},
      tokenSnapshots: async () => {
        throw new Error("no snapshots in this mock");
      },
      creatorHistory: async () => {
        throw new Error("no snapshots in this mock");
      },
      tokenTradesMany: () => {
        throw new Error("no tokenTradesMany in this mock");
      },
    },
    state: {
      get: async (key) => state.get(key) ?? null,
      set: async (key, value) => void state.set(key, json(value)),
      delete: async (key) => void state.delete(key),
    },
    jobs: {
      start: async ({ function: name, args: a }) => {
        const id = `job-${++next}`;
        jobs.set(
          id,
          runFunction(program, name, json(a), world).then(
            (result): JobResult => ({
              id,
              status: "succeeded",
              result: json(result),
            }),
            (e: Error): JobResult => ({
              id,
              status: "failed",
              error: { kind: "program", code: "uncaught", message: e.message },
            }),
          ),
        );
        return id;
      },
      wait: async (ids) =>
        Promise.all(
          (typeof ids === "string" ? [ids] : ids).map((id) => jobs.get(id)!),
        ),
      result: async (id) => jobs.get(id) ?? { id, status: "expired" },
      continue: async () => "next",
    },
    storage: (world.storage ??= {
      short: memoryStorageArea("short"),
      long: memoryStorageArea("long"),
      durable: memoryStorageArea("durable"),
    }),
    subscriptions: {
      set: async () => {},
      remove: async () => {},
      replay: async () => {
        throw new Error("no replay in the in-memory runner");
      },
    },
    // Plans run in the service (or from `zyrk export --compute`): this
    // in-memory context has none.
    compute: (async () => {
      throw Object.assign(new Error("ctx.compute is not simulated here"), {
        code: "local_data_missing",
      });
    }) as Context["compute"],
    invoke: async (name, a) =>
      json(await program.functions[name]!(ctx, json(a))),
    log: async () => {},
    emit: async (value) => void emitted.push(json(value)),
    webhook: {
      send: async (payload) => {
        const webhooks = (world.webhooks ??= []);
        webhooks.push(json(payload));
        return {
          id: `wh_${webhooks.length}`,
          seq: webhooks.length,
          dropped: false as const,
        };
      },
    },
  };
  return json(await program.functions[fn]!(ctx, args));
}

/** A throwaway project directory with the given files. */
export function project(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "zyrk-sdk-"));
  for (const [path, text] of Object.entries(files)) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), text);
  }
  return root;
}
