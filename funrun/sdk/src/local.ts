/**
 * Local runs of a hosted program (`zyrk dev`, {@link runLocal}): the same
 * `ctx` as the service, on exported history (`zyrk export`).
 *
 * Each execution gets a fresh V8 context (`node:vm`) in which the sandbox's
 * own bootstrap (`crates/funrun-sandbox/src/bootstrap.js`, copied into the
 * package at build) builds `ctx`, `console`, `TextEncoder`... before the
 * bundle runs: the guest code paths are the production ones. This module
 * answers what the sandbox's natives and the orchestrator answer there:
 * history reads from the exported hours, state, jobs, subscriptions, logs,
 * emits and user storage, with the same limits and error codes. What it
 * cannot do as the service does (CPU time and memory are measured roughly,
 * nothing is preempted) is reported in `warnings`.
 */
import { randomFillSync } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { getHeapStatistics } from "node:v8";
import vm from "node:vm";
import { buildProgram } from "./build.js";
import { batchOf, decompressHour, type Realm } from "./hourfile.js";
import {
  HOUR_MS,
  LocalData,
  ReadFailed,
  readId,
  spec as readSpec,
  type ReadMeta,
} from "./local-data.js";
import {
  LocalStorage,
  StorageOpError,
  type AreaConfig,
} from "./local-storage.js";
import { accountLimits, execLimits, subscriptionLimits } from "./limits.js";
import {
  MarketEvent,
  compareChainOrder,
  type HourBatch,
  type JobFailure,
  type JobResult,
  type JobStatus,
  type Json,
  type Program,
  type Subscription,
  type SubscriptionEvent,
} from "./sdk.js";

const here = dirname(fileURLToPath(import.meta.url));
let bootstrapText: string | undefined;
let storageGuestText: string | undefined;
/** The sandbox bootstrap shipped with the package (see scripts/build.mjs). */
export function sandboxBootstrap(): string {
  return (bootstrapText ??= readFileSync(
    join(here, "sandbox-bootstrap.js"),
    "utf8",
  ));
}

/**
 * Until the user-storage branch is merged the bootstrap has no
 * `ctx.storage`: it is added from local-storage-guest.js (the same guest
 * code), at the place the storage branch puts it. A bootstrap that already
 * has it is used as is.
 */
export function withStorage(bootstrap: string): {
  code: string;
  shim: boolean;
} {
  if (bootstrap.includes("StorageGet")) return { code: bootstrap, shim: false };
  const anchor = "      subscriptions: freeze({";
  if (!bootstrap.includes(anchor))
    throw new Error("sandbox bootstrap changed: cannot add ctx.storage");
  return {
    code: bootstrap.replace(anchor, "      storage: N.storage,\n" + anchor),
    shim: true,
  };
}

// ------------------------------------------------------------------ types --

export type ProgramSource =
  /** Entry point (`.ts`/`.js`), built as `zyrk deploy` builds it. */
  | string
  /** A built bundle (`.functions/program.js`). */
  | { readonly code: string }
  /** A program object imported in your test (runs with Node's globals). */
  | Program;

type Numbers<T> = { readonly [K in keyof T]: number };
export interface LocalLimits {
  readonly exec: Numbers<typeof execLimits>;
  readonly account: Numbers<typeof accountLimits>;
}

export interface LocalOptions {
  /** Directory written by `zyrk export`, or a {@link LocalData}. */
  readonly data?: string | LocalData;
  /**
   * Program state: a folder (kept in `<folder>/<program>.json` between
   * runs), or initial values in memory. Default: empty, in memory.
   */
  readonly state?: string | Readonly<Record<string, Json>>;
  /** User storage: a folder, or `"memory"` (default). */
  readonly storage?: string | LocalStorage;
  /** Storage areas and their quotas (default: `short` and `long` as documented). */
  readonly storageAreas?: Readonly<Record<string, AreaConfig>>;
  /** Print logs and emits as they happen (`zyrk dev`), or receive them. */
  readonly console?: boolean | ((line: ConsoleLine) => void);
  /** Program name in `ctx.execution.program` (default `local`). */
  readonly program?: string;
  /** Override limits (default: the service's, `@johannc-dev/zyrk/limits`). */
  readonly limits?: {
    readonly exec?: Partial<Numbers<typeof execLimits>>;
    readonly account?: Partial<Numbers<typeof accountLimits>>;
  };
  /** `zyrk build` type-checking of an entry point (default true). */
  readonly typecheck?: boolean;
  readonly now?: () => number;
}

export interface ConsoleLine {
  readonly kind: "log" | "emit";
  readonly execution: string;
  readonly function: string;
  readonly value: Json;
}

export interface LocalUsage {
  /** Rough: process CPU while the execution ran, reads excluded (parallel jobs overlap). */
  cpuMs: number;
  readMs: number;
  wallMs: number;
  readBytes: number;
  readCalls: number;
  hostOps: number;
  outputBytes: number;
  /** Rough: growth of Node's heap while the execution ran. */
  peakHeapBytes: number;
}

/** One execution, as `GET /executions/{id}` would show it. */
export interface LocalExecution {
  readonly id: string;
  readonly function: string;
  readonly args: Json;
  readonly status: JobStatus;
  readonly result?: Json;
  readonly error?: JobFailure;
  readonly logs: readonly Json[];
  readonly emits: readonly Json[];
  readonly usage: LocalUsage;
  readonly children: readonly string[];
  /** Id of the continuation (`ctx.jobs.continue`), if any. */
  readonly next?: string;
}

/** What {@link LocalRunner.run} answers: the last execution of the chain, and the chain. */
export interface LocalRun {
  readonly id: string;
  readonly status: "succeeded" | "failed" | "cancelled";
  readonly result?: Json;
  /** The result as the sandbox serializes it (the bytes the service stores). */
  readonly resultText?: string;
  readonly error?: JobFailure;
  /** Logs and emits of the whole chain (continuations included). */
  readonly logs: readonly Json[];
  readonly emits: readonly Json[];
  readonly executions: readonly LocalExecution[];
  /** Where this run may differ from the service. */
  readonly warnings: readonly string[];
}

// ----------------------------------------------------------------- errors --

type Kind = JobFailure["kind"];
class HostError extends Error {
  constructor(
    readonly kind: Kind,
    readonly code: string,
    message: string,
    readonly retryAfterMs?: number,
  ) {
    super(message);
  }
}
const program = (code: string, message: string) =>
  new HostError("program", code, message);
const limit = (code: string, message: string) =>
  new HostError("limit", code, message);

const LIMIT_CODES = new Set([
  "read_limit",
  "read_time_limit",
  "op_limit",
  "memory_limit",
  "cpu_limit",
  "wall_limit",
  "output_limit",
  "input_limit",
  "stack_limit",
  "query_work_limit",
]);
const INFRA_CODES = new Set([
  "history_preparing",
  "storage_busy",
  "history_unavailable",
]);
/** `funrun_sandbox::codes::kind_of_sdk_code`. */
const kindOfSdkCode = (code: string): Kind =>
  LIMIT_CODES.has(code)
    ? "limit"
    : INFRA_CODES.has(code)
      ? "infrastructure"
      : code === "cancelled"
        ? "permission"
        : "program";

const NAME = /^[A-Za-z][A-Za-z0-9_-]{0,63}$/;
/** `natives::MAX_OP_BYTES`: 2 MiB here, 6 MiB with user storage (4 MiB chunks in base64). */
const MAX_OP_BYTES = 2 * 1024 * 1024 + 4096;
const MAX_STORAGE_OP_BYTES = 6 * 1024 * 1024 + 4096;
const EMIT_OVERHEAD_BYTES = 768;
const MAX_MESSAGE_BYTES = 2048;
const jsonBytes = (v: unknown) =>
  Buffer.byteLength(JSON.stringify(v) ?? "null");
const truncate = (m: string) =>
  Buffer.byteLength(m) <= MAX_MESSAGE_BYTES
    ? m
    : Buffer.from(m).subarray(0, MAX_MESSAGE_BYTES).toString("utf8");

// ------------------------------------------------------------- executions --

interface Exec {
  readonly id: string;
  /** The id the caller holds (first execution of a continuation chain). */
  readonly chain: string;
  readonly workflow: string;
  readonly function: string;
  readonly args: Json;
  readonly depth: number;
  readonly onComplete: string | null;
  status: JobStatus;
  result?: Json;
  resultText?: string;
  error?: JobFailure;
  logs: Json[];
  emits: Json[];
  usage: LocalUsage;
  children: string[];
  next?: Exec;
  continuation?: { args: Json; id: string };
  state: Map<string, Json | undefined>;
  subs: Map<string, Subscription | null>;
  fatal?: HostError;
  readOver: boolean;
  pending: number;
  io: { bytes: number };
  startedAt: number;
  done: Promise<void>;
  finish: () => void;
}

interface Workflow {
  readBytes: number;
  executions: number;
}

const final = (e: Exec): Exec => (e.next ? final(e.next) : e);

const jobResult = (e: Exec): JobResult => {
  const f = final(e);
  const id = e.chain;
  switch (f.status) {
    case "succeeded":
      return { id, status: "succeeded", result: f.result ?? null };
    case "failed":
      return { id, status: "failed", error: f.error! };
    case "queued":
    case "running":
      return { id, status: f.status };
    default:
      return { id, status: f.status };
  }
};

/**
 * A local account with one program: executions, their jobs, the program's
 * state and subscriptions, and user storage. Keep one runner across calls
 * to keep state between executions, as the service does.
 */
export class LocalRunner {
  readonly data: LocalData | undefined;
  readonly storage: LocalStorage;
  readonly limits: LocalLimits;
  /** Committed program state. */
  readonly state = new Map<string, Json>();
  /** Active subscriptions (declared, then changed by `ctx.subscriptions`). */
  readonly subscriptions = new Map<string, Subscription>();
  readonly warnings: string[] = [];
  readonly #code: string;
  readonly #object: Program | undefined;
  readonly #functions: Set<string>;
  readonly #options: LocalOptions;
  readonly #name: string;
  readonly #version: string;
  readonly #jobs = new Map<string, Exec>();
  readonly #queue: Exec[] = [];
  readonly #workflows = new Map<string, Workflow>();
  readonly #errors = new WeakMap<object, HostError>();
  #running = 0;
  #waiting = 0;
  #runs = 0;
  #idle: (() => void)[] = [];
  readonly #warned = new Set<string>();

  private constructor(
    code: string,
    object: Program | undefined,
    functions: string[],
    subscriptions: Record<string, Subscription>,
    options: LocalOptions,
  ) {
    this.#code = code;
    this.#object = object;
    this.#functions = new Set(functions);
    this.#options = options;
    this.#name = options.program ?? "local";
    this.#version = object ? "local-object" : `local-${fnv(code)}`;
    this.limits = {
      exec: { ...execLimits, ...options.limits?.exec },
      account: { ...accountLimits, ...options.limits?.account },
    };
    this.data =
      typeof options.data === "string"
        ? new LocalData(options.data)
        : options.data;
    this.storage =
      options.storage instanceof LocalStorage
        ? options.storage
        : new LocalStorage(
            options.storage && options.storage !== "memory"
              ? options.storage
              : undefined,
            options.storageAreas,
            options.now,
          );
    for (const [name, s] of Object.entries(subscriptions))
      this.subscriptions.set(name, s);
    if (typeof options.state === "string") {
      const file = this.#stateFile();
      if (file && existsSync(file))
        for (const [k, v] of Object.entries(
          JSON.parse(readFileSync(file, "utf8")) as Record<string, Json>,
        ))
          this.state.set(k, v);
    } else if (options.state)
      for (const [k, v] of Object.entries(options.state)) this.state.set(k, v);
    if (object)
      this.#warn(
        "A program object runs with Node's globals (fetch, timers, process): only a built bundle (an entry path) runs with the sandbox's globals.",
      );
  }

  /** Builds (entry path) or takes a bundle, and reads its description as the service does at deploy. */
  static async load(
    source: ProgramSource,
    options: LocalOptions = {},
  ): Promise<LocalRunner> {
    let code = "";
    let object: Program | undefined;
    if (typeof source === "string") {
      code = (
        await buildProgram(source, { typecheck: options.typecheck ?? true })
      ).code;
    } else if ("code" in source && typeof source.code === "string") {
      code = source.code;
    } else {
      object = source as Program;
    }
    const probe = loadContext(code, object, () => ({ maxDepth: 16 }));
    const description = JSON.parse(probe.describe()) as {
      sdk: string;
      functions: string[];
      subscriptions: Record<string, Subscription>;
    };
    if (description.sdk !== "0.2")
      throw new Error(
        "sdk_version_unsupported: build the program with defineProgram of @johannc-dev/zyrk 0.2",
      );
    return new LocalRunner(
      code,
      object,
      description.functions,
      description.subscriptions,
      options,
    );
  }

  #stateFile() {
    const dir = this.#options.state;
    return typeof dir === "string"
      ? join(dir, `${this.#name}.json`)
      : undefined;
  }
  #saveState() {
    const file = this.#stateFile();
    if (!file) return;
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(
      `${file}.tmp`,
      JSON.stringify(Object.fromEntries(this.state)),
    );
    renameSync(`${file}.tmp`, file);
  }
  #warn(message: string) {
    if (this.#warned.has(message)) return;
    this.#warned.add(message);
    this.warnings.push(message);
  }

  // --------------------------------------------------------- scheduling --

  #create(
    id: string,
    chain: string,
    workflow: string,
    fn: string,
    args: Json,
    depth: number,
    onComplete: string | null,
  ): Exec {
    let finish = () => {};
    const done = new Promise<void>((r) => (finish = r));
    const e: Exec = {
      id,
      chain,
      workflow,
      function: fn,
      args,
      depth,
      onComplete,
      status: "queued",
      logs: [],
      emits: [],
      usage: {
        cpuMs: 0,
        readMs: 0,
        wallMs: 0,
        readBytes: 0,
        readCalls: 0,
        hostOps: 0,
        outputBytes: 0,
        peakHeapBytes: 0,
      },
      children: [],
      state: new Map(),
      subs: new Map(),
      readOver: false,
      pending: 0,
      io: { bytes: 0 },
      startedAt: 0,
      done,
      finish,
    };
    if (!this.#workflows.has(workflow))
      this.#workflows.set(workflow, { readBytes: 0, executions: 0 });
    return e;
  }

  #schedule(e: Exec) {
    if (e.id === e.chain) this.#jobs.set(e.id, e);
    this.#queue.push(e);
    this.#pump();
  }

  #pump() {
    while (
      this.#running < this.limits.account.parallelExecutions &&
      this.#queue.length > 0
    ) {
      const e = this.#queue.shift()!;
      this.#running++;
      void this.#execute(e).finally(() => {
        this.#running--;
        this.#pump();
        if (this.#running === 0 && this.#queue.length === 0) {
          const waiting = this.#idle;
          this.#idle = [];
          for (const w of waiting) w();
        }
      });
    }
  }

  /** Resolves when no execution runs or waits any more (jobs, completions). */
  idle(): Promise<void> {
    if (this.#running === 0 && this.#queue.length === 0)
      return Promise.resolve();
    return new Promise((r) => this.#idle.push(r));
  }

  /** Every job of the account, as `ctx.jobs.result` sees it. */
  jobs(): JobResult[] {
    return [...this.#jobs.values()].map(jobResult);
  }

  /** Every execution, in start order. */
  executions(): LocalExecution[] {
    const out: LocalExecution[] = [];
    for (const e of this.#jobs.values())
      for (let x: Exec | undefined = e; x; x = x.next) out.push(view(x));
    return out;
  }

  /**
   * Runs `fn(args)` as `zyrk run` does, follows its continuations, and
   * answers the last execution of the chain. Jobs it started may still run:
   * `await runner.idle()` to wait for them.
   */
  async run(fn: string, args: Json = null): Promise<LocalRun> {
    const id = `local-${++this.#runs}`;
    const e = this.#create(id, id, id, fn, args, 0, null);
    this.#schedule(e);
    return this.#settled(e);
  }

  async #settled(e: Exec): Promise<LocalRun> {
    await chainDone(e);
    const chain: Exec[] = [];
    for (let x: Exec | undefined = e; x; x = x.next) chain.push(x);
    const f = chain[chain.length - 1]!;
    return {
      id: e.chain,
      status:
        f.status === "succeeded"
          ? "succeeded"
          : f.status === "cancelled"
            ? "cancelled"
            : "failed",
      ...(f.status === "succeeded"
        ? { result: f.result ?? null, resultText: f.resultText ?? "null" }
        : {}),
      ...(f.error ? { error: f.error } : {}),
      logs: chain.flatMap((x) => x.logs),
      emits: chain.flatMap((x) => x.emits),
      executions: chain.map(view),
      warnings: [...this.warnings],
    };
  }

  // ---------------------------------------------------------- execution --

  async #execute(e: Exec) {
    e.status = "running";
    e.startedAt = performance.now();
    const cpu0 = process.cpuUsage();
    const heap0 = getHeapStatistics().used_heap_size;
    const wf = this.#workflows.get(e.workflow)!;
    wf.executions++;
    const sample = () => {
      const used = getHeapStatistics().used_heap_size - heap0;
      if (used > e.usage.peakHeapBytes) e.usage.peakHeapBytes = used;
    };
    try {
      if (wf.executions > this.limits.account.workflowAttempts)
        throw limit("workflow_budget_exhausted", "Workflow budget exhausted");
      const argsText = JSON.stringify(e.args) ?? "null";
      if (Buffer.byteLength(argsText) > this.limits.exec.inputBytes)
        throw limit(
          "input_limit",
          `The arguments are larger than ${this.limits.exec.inputBytes} bytes`,
        );
      const guest = loadContext(this.#code, this.#object, (realm, mode) =>
        this.#natives(e, realm, mode, sample),
      );
      const text: unknown = await guest.start(
        e.function,
        argsText,
        JSON.stringify({
          id: e.id,
          workflow: e.workflow,
          program: this.#name,
          version: this.#version,
          attempt: 1,
        }),
      );
      if (e.fatal) throw e.fatal;
      if (e.pending > 0)
        throw program(
          "unawaited_operation",
          "The function returned while a ctx call was still pending: await every ctx call",
        );
      const resultText = String(text);
      const size = Buffer.byteLength(resultText);
      if (e.usage.outputBytes + size > this.limits.exec.outputBytes)
        throw limit(
          "output_limit",
          `Result, logs and emits went over ${this.limits.exec.outputBytes} bytes`,
        );
      e.usage.outputBytes += size;
      // Effects are committed with the result, as by the orchestrator.
      for (const [k, v] of e.state)
        if (v === undefined) this.state.delete(k);
        else this.state.set(k, v);
      for (const [k, s] of e.subs)
        if (s === null) this.subscriptions.delete(k);
        else this.subscriptions.set(k, s);
      if (e.state.size > 0) this.#saveState();
      e.result = JSON.parse(resultText) as Json;
      e.resultText = resultText;
      e.status = "succeeded";
    } catch (error) {
      const failure =
        e.fatal ??
        (error instanceof HostError
          ? error
          : (this.#errors.get(error as object) ??
            new HostError(
              "program",
              "program_error",
              String(
                (error as { stack?: unknown })?.stack ??
                  (error as { message?: unknown })?.message ??
                  error,
              ),
            )));
      e.status = "failed";
      e.error = {
        kind: failure.kind,
        code: failure.code,
        message: truncate(failure.message),
      };
    } finally {
      this.storage.endExecution(e.id);
      sample();
      const cpu = process.cpuUsage(cpu0);
      e.usage.wallMs = performance.now() - e.startedAt;
      e.usage.cpuMs = Math.max(
        0,
        (cpu.user + cpu.system) / 1000 - e.usage.readMs,
      );
    }
    if (e.status === "succeeded" && e.usage.wallMs > this.limits.exec.wallMs) {
      e.status = "failed";
      e.error = {
        kind: "limit",
        code: "wall_limit",
        message: `The execution ran over ${this.limits.exec.wallMs} ms (measured locally, not preempted)`,
      };
    }
    if (e.usage.cpuMs > this.limits.exec.cpuMs)
      this.#warn(
        `${e.function}: about ${Math.round(e.usage.cpuMs)} ms of CPU, over the service's ${this.limits.exec.cpuMs} ms (cpu_limit). Measured roughly here: check with zyrk run.`,
      );
    if (e.usage.peakHeapBytes > this.limits.exec.heapBytes)
      this.#warn(
        `${e.function}: about ${Math.round(e.usage.peakHeapBytes / 2 ** 20)} MiB of heap, over the service's ${this.limits.exec.heapBytes / 2 ** 20} MiB (memory_limit). Measured roughly here.`,
      );
    if (e.status === "succeeded" && e.continuation) {
      const next = this.#create(
        e.continuation.id,
        e.chain,
        e.workflow,
        e.function,
        e.continuation.args,
        e.depth,
        e.onComplete,
      );
      e.next = next;
      e.finish();
      this.#queue.push(next);
      return;
    }
    e.finish();
    const head = this.#jobs.get(e.chain);
    if (head?.onComplete) {
      const status = final(head).status;
      const id = `${e.chain}:complete`;
      this.#schedule(
        this.#create(
          id,
          id,
          e.workflow,
          head.onComplete,
          { kind: "completion", executionId: e.chain, status },
          head.depth,
          null,
        ),
      );
    }
  }

  // ------------------------------------------------------------- natives --

  #natives(
    e: Exec,
    realm: GuestRealm,
    mode: () => "load" | "run",
    sample: () => void,
  ): Record<string, unknown> {
    const sdkError = (err: HostError) => {
      const error = new realm.Error(err.message) as Error & {
        code?: string;
        retryAfterMs?: number;
      };
      error.code = err.code;
      if (err.retryAfterMs !== undefined) error.retryAfterMs = err.retryAfterMs;
      this.#errors.set(error, err);
      return error;
    };
    const fromRead = (f: {
      code: string;
      message: string;
      retryAfterMs?: number;
    }) =>
      new HostError(kindOfSdkCode(f.code), f.code, f.message, f.retryAfterMs);
    const guestJson = (v: unknown) =>
      realm.JSON.parse(JSON.stringify(v) ?? "null") as unknown;
    const ms = (v: unknown) =>
      typeof v === "number" && Number.isFinite(v) && Math.abs(v) < 9e15
        ? Math.trunc(v)
        : undefined;
    const readLimit = () => {
      e.readOver = true;
      return sdkError(
        limit(
          "read_limit",
          `History reads went over ${this.limits.exec.readBytes} bytes`,
        ),
      );
    };
    const readAllowed = () => {
      if (mode() === "load")
        throw sdkError(
          program("invalid_program", "History reads are not available at load"),
        );
      if (e.readOver || e.usage.readBytes >= this.limits.exec.readBytes)
        throw readLimit();
      if (e.usage.readMs > this.limits.exec.readMs) {
        e.fatal = limit(
          "read_time_limit",
          `History reads took over ${this.limits.exec.readMs} ms`,
        );
        throw sdkError(e.fatal);
      }
      this.#checkWall(e);
    };
    const charge = (bytes: number) => {
      e.usage.readBytes += bytes;
      const wf = this.#workflows.get(e.workflow)!;
      wf.readBytes += bytes;
      if (
        e.usage.readBytes > this.limits.exec.readBytes ||
        wf.readBytes > this.limits.account.workflowReadBytes
      )
        throw readLimit();
    };
    const data = () => {
      if (!this.data)
        throw sdkError(
          program(
            "local_data_missing",
            "No data directory: export history with zyrk export, then pass --data (or { data }).",
          ),
        );
      return this.data;
    };
    return {
      maxDepth: this.limits.account.maxDepth,
      fail: (code: unknown, message: unknown) =>
        sdkError(
          new HostError(
            kindOfSdkCode(String(code)),
            String(code),
            String(message),
          ),
        ),
      op: (text: unknown, awaited: unknown) =>
        this.#op(e, text, !!awaited, realm, mode, sdkError, guestJson, sample),
      read: (
        kind: unknown,
        key: unknown,
        since: unknown,
        until: unknown,
        side: unknown,
        allowPartial: unknown,
        withSignatures: unknown,
        after: unknown,
        withMarket: unknown,
        withEvents: unknown,
        withOrder: unknown,
      ) => {
        if (typeof key !== "string")
          throw sdkError(
            program("invalid_argument", "Expected an address string"),
          );
        if (kind !== "wallet" && kind !== "token")
          throw sdkError(program("invalid_argument", "Unknown history scope"));
        const sinceMs = ms(since);
        const untilMs = ms(until);
        if (sinceMs === undefined || untilMs === undefined)
          throw sdkError(
            program(
              "invalid_window",
              "sinceMs and untilMs must be finite numbers",
            ),
          );
        if (side !== "any" && side !== "buy" && side !== "sell")
          throw sdkError(
            program("invalid_argument", 'side must be "buy" or "sell"'),
          );
        const afterHour =
          after === null || after === undefined ? null : ms(after);
        if (afterHour === undefined)
          throw sdkError(program("invalid_argument", "Invalid read cursor"));
        readAllowed();
        e.usage.readCalls++;
        const t0 = performance.now();
        let hour;
        try {
          hour = data().readHour(
            readSpec({
              scope: kind,
              key,
              side,
              withSignatures: withSignatures === true,
              withMarket: withMarket === true,
              withEvents: withEvents === true,
              withOrder: withOrder === true,
            }),
            sinceMs,
            untilMs,
            allowPartial === true,
            afterHour,
            realm,
          );
        } catch (error) {
          if (error instanceof ReadFailed)
            throw sdkError(fromRead(error.failure));
          throw error;
        } finally {
          e.usage.readMs += performance.now() - t0;
          sample();
        }
        if (hour === null) return null;
        if (hour.recut)
          this.#warn(
            "A read used a narrower window than its export: its edge hours were cut locally. Values are the service's; the address indexes and market.flags (chainBreak, chainUnchecked) of a cut hour may differ. Export the exact window for byte-identical batches.",
          );
        charge(hour.bytes);
        return hour.batch;
      },
      totals: (mint: unknown, quote: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        if (
          typeof mint !== "string" ||
          (quote !== null && typeof quote !== "string")
        )
          throw sdkError(
            program("invalid_argument", "Expected a mint address"),
          );
        const value = data().totals(mint, quote);
        if (value === undefined)
          throw sdkError(
            program(
              "local_data_missing",
              `No exported totals for ${mint}: zyrk export --totals ${mint}${quote ? ` --quote ${quote}` : ""}`,
            ),
          );
        charge(jsonBytes(value));
        return guestJson(value);
      },
      volume: (text: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        const params = JSON.parse(String(text)) as [string, string][];
        const page = data().volumePage(params);
        if (page === undefined)
          throw sdkError(
            program(
              "local_data_missing",
              `No exported volume page for these parameters: zyrk export --volume-search '${JSON.stringify(Object.fromEntries(params.filter(([k]) => k !== "cursor")))}'`,
            ),
          );
        charge(jsonBytes(page));
        return guestJson(page);
      },
      encode: (text: unknown) => {
        const bytes = Buffer.from(String(text), "utf8");
        const out = new realm.Uint8Array(bytes.length);
        out.set(bytes);
        return out;
      },
      decode: (view: Uint8Array, fatal: unknown, ignoreBOM: unknown) =>
        new TextDecoder("utf-8", {
          fatal: !!fatal,
          ignoreBOM: !!ignoreBOM,
        }).decode(
          new Uint8Array(view.buffer, view.byteOffset, view.byteLength),
        ),
      random: (array: ArrayBufferView) => {
        randomFillSync(
          new Uint8Array(array.buffer, array.byteOffset, array.byteLength),
        );
      },
      b64encode: (view: ArrayBufferView) => {
        if (view.byteLength > 4 * 1024 * 1024)
          throw new realm.Error("b64encode is limited to 4 MiB");
        return Buffer.from(
          view.buffer,
          view.byteOffset,
          view.byteLength,
        ).toString("base64");
      },
      b64decodeInto: (text: unknown, out: Uint8Array, offset: number) => {
        if (typeof text !== "string") return -1;
        const bytes = Buffer.from(text, "base64");
        if (offset + bytes.length > out.length) return -1;
        new Uint8Array(out.buffer, out.byteOffset, out.byteLength).set(
          bytes,
          offset,
        );
        return bytes.length;
      },
    };
  }

  #checkWall(e: Exec) {
    if (performance.now() - e.startedAt > this.limits.exec.wallMs) {
      e.fatal ??= limit(
        "wall_limit",
        `The execution ran over ${this.limits.exec.wallMs} ms`,
      );
      throw e.fatal;
    }
  }

  #op(
    e: Exec,
    text: unknown,
    awaited: boolean,
    realm: GuestRealm,
    mode: () => "load" | "run",
    sdkError: (err: HostError) => Error,
    guestJson: (v: unknown) => unknown,
    sample: () => void,
  ): unknown {
    const reject = (err: HostError) =>
      awaited ? realm.Promise.reject(sdkError(err)) : undefined;
    if (mode() === "load")
      return reject(
        program(
          "invalid_program",
          "Context operations are not available at load",
        ),
      );
    if (e.usage.hostOps >= this.limits.exec.hostOps)
      return reject(
        limit(
          "op_limit",
          `More than ${this.limits.exec.hostOps} context operations`,
        ),
      );
    const cap = /^\{"Storage/.test(String(text))
      ? MAX_STORAGE_OP_BYTES
      : MAX_OP_BYTES;
    if (typeof text !== "string" || text.length > cap)
      return reject(
        program("invalid_argument", "Context operation payload is too large"),
      );
    let name: string;
    let payload: Record<string, unknown>;
    try {
      const op = JSON.parse(text) as Record<string, Record<string, unknown>>;
      name = Object.keys(op)[0]!;
      payload = op[name]!;
      if (typeof payload !== "object" || payload === null) throw new Error();
    } catch {
      return reject(program("invalid_argument", "Invalid context operation"));
    }
    e.usage.hostOps++;
    if (awaited) e.pending++;
    const answer = new realm.Promise<unknown>((resolve, rejectGuest) => {
      this.#hostOp(e, name, payload).then(
        (value) => {
          if (awaited) e.pending--;
          sample();
          resolve(guestJson(value));
        },
        (error: unknown) => {
          if (awaited) e.pending--;
          const err =
            error instanceof HostError
              ? error
              : error instanceof StorageOpError
                ? new HostError(error.kind, error.code, error.message)
                : new HostError(
                    "infrastructure",
                    "runtime_failure",
                    String(error),
                  );
          rejectGuest(sdkError(err));
        },
      );
    });
    if (awaited) return answer;
    answer.catch(() => {});
    return undefined;
  }

  async #hostOp(
    e: Exec,
    name: string,
    a: Record<string, unknown>,
  ): Promise<unknown> {
    this.#checkWall(e);
    const account = this.limits.account;
    const output = (size: number) => {
      e.usage.outputBytes += size;
      if (e.usage.outputBytes > this.limits.exec.outputBytes)
        throw limit(
          "output_limit",
          `Result, logs and emits went over ${this.limits.exec.outputBytes} bytes`,
        );
    };
    const key = (k: unknown) => {
      if (typeof k !== "string" || !NAME.test(k))
        throw program(
          "invalid_sdk_request",
          "key: expected ^[A-Za-z][A-Za-z0-9_-]{0,63}$",
        );
      return k;
    };
    const print = (kind: "log" | "emit", value: Json) => {
      const c = this.#options.console;
      if (typeof c === "function")
        c({ kind, execution: e.id, function: e.function, value });
      else if (c)
        process.stderr.write(
          `[${kind} ${e.function} ${e.id}] ${typeof value === "string" ? value : JSON.stringify(value)}\n`,
        );
    };
    switch (name) {
      case "StateGet": {
        const k = key(a.key);
        if (e.state.has(k)) return e.state.get(k) ?? null;
        return this.state.get(k) ?? null;
      }
      case "StateSet": {
        const k = key(a.key);
        const value = (a.value ?? null) as Json;
        if (jsonBytes(value) > account.stateValueBytes)
          throw limit(
            "state_value_too_large",
            "A state value is limited to 1 MiB",
          );
        e.state.set(k, value);
        const merged = new Map(this.state);
        for (const [x, v] of e.state)
          if (v === undefined) merged.delete(x);
          else merged.set(x, v);
        let total = 0;
        for (const [x, v] of merged) total += jsonBytes(v) + x.length;
        if (total > account.stateBytesPerProgram)
          throw limit(
            "state_too_large",
            "The state of a program is limited to 32 MiB",
          );
        return null;
      }
      case "StateDelete":
        e.state.set(key(a.key), undefined);
        return null;
      case "Log": {
        const value = (a.value ?? null) as Json;
        output(jsonBytes(value) + 1);
        e.logs.push(value);
        print("log", value);
        return null;
      }
      case "Emit": {
        const value = (a.value ?? null) as Json;
        output(jsonBytes(value) + EMIT_OVERHEAD_BYTES);
        e.emits.push(value);
        print("emit", value);
        return null;
      }
      case "Continue": {
        if (e.continuation)
          throw program(
            "continuation_already_requested",
            "ctx.jobs.continue was already called in this execution",
          );
        const args = (a.args ?? null) as Json;
        if (jsonBytes(args) > this.limits.exec.inputBytes)
          throw limit(
            "continuation_state_too_large",
            "Continuation arguments over 32 KiB",
          );
        const id = `${e.id}~continue`;
        e.continuation = { args, id };
        return id;
      }
      case "JobStart": {
        const fn = a.function;
        if (typeof fn !== "string" || !this.#functions.has(fn))
          throw program("unknown_function", `Unknown function: ${String(fn)}`);
        const onComplete = (a.on_complete ?? null) as string | null;
        if (onComplete !== null && !this.#functions.has(onComplete))
          throw program("unknown_function", `Unknown function: ${onComplete}`);
        if (
          e.children.length >= account.maxChildren ||
          e.depth + 1 > account.maxDepth
        )
          throw limit(
            "child_execution_limit",
            `At most ${account.maxChildren} jobs per execution, depth ${account.maxDepth}`,
          );
        const args = (a.args ?? null) as Json;
        if (jsonBytes(args) > this.limits.exec.inputBytes)
          throw limit("input_limit", "Job arguments over 32 KiB");
        const id = `${e.chain}.${e.children.length}`;
        e.children.push(id);
        this.#schedule(
          this.#create(id, id, e.workflow, fn, args, e.depth + 1, onComplete),
        );
        return id;
      }
      case "JobWait": {
        const ids = (Array.isArray(a.ids) ? a.ids : []) as unknown[];
        const jobs = ids.map((id) => {
          const j = typeof id === "string" ? this.#jobs.get(id) : undefined;
          if (!j)
            throw program(
              "execution_not_found",
              `Unknown execution: ${String(id)}`,
            );
          return j;
        });
        if (this.#waiting >= account.parallelExecutions - 1)
          throw limit(
            "job_wait_limit",
            `At most ${account.parallelExecutions - 1} executions wait at once`,
          );
        const left =
          this.limits.exec.wallMs - (performance.now() - e.startedAt);
        const timeout = Math.max(
          0,
          Math.min(
            typeof a.timeout_ms === "number" ? a.timeout_ms : left,
            left,
          ),
        );
        this.#waiting++;
        let timer: NodeJS.Timeout | undefined;
        try {
          await Promise.race([
            Promise.all(jobs.map((j) => chainDone(j))),
            new Promise((r) => (timer = setTimeout(r, timeout))),
          ]);
        } finally {
          clearTimeout(timer);
          this.#waiting--;
        }
        return jobs.map(jobResult);
      }
      case "JobResult": {
        const j = typeof a.id === "string" ? this.#jobs.get(a.id) : undefined;
        if (!j)
          throw program(
            "execution_not_found",
            `Unknown execution: ${String(a.id)}`,
          );
        return jobResult(j);
      }
      case "Subscribe": {
        const n = a.name;
        if (typeof n !== "string" || !NAME.test(n))
          throw program("invalid_sdk_request", "invalid subscription name");
        const s = a.subscription as Subscription;
        if (!s || typeof s !== "object" || !this.#functions.has(s.function))
          throw program("invalid_sdk_request", "invalid subscription");
        const kinds = [
          "trade",
          "volume",
          "priceVariation",
          "interval",
          "poolEvent",
        ];
        if (!s.trigger || !kinds.includes(s.trigger.kind))
          throw program("invalid_sdk_request", "invalid subscription trigger");
        const after = new Map<string, Subscription | null>(this.subscriptions);
        for (const [k, v] of e.subs) after.set(k, v);
        after.set(n, s);
        const active = [...after.values()].filter(
          (v): v is Subscription => v !== null,
        );
        if (active.length > account.maxSubscriptions)
          throw limit("subscription_limit", "At most 64 subscriptions");
        if (
          active.filter((v) => v.trigger.kind === "priceVariation").length >
          account.maxPriceSubscriptions
        )
          throw limit(
            "price_subscription_limit",
            "At most 8 price subscriptions",
          );
        e.subs.set(n, s);
        return null;
      }
      case "Unsubscribe": {
        const n = a.name;
        if (typeof n !== "string" || !NAME.test(n))
          throw program("invalid_sdk_request", "invalid subscription name");
        e.subs.set(n, null);
        return null;
      }
      default:
        if (name.startsWith("Storage"))
          return this.storage.op(name, a, e.id, e.io);
        throw program("invalid_argument", `Invalid context operation: ${name}`);
    }
  }

  // -------------------------------------------------------------- replay --

  /**
   * Feeds a subscription the events it would have received over
   * `[sinceMs, untilMs)`, built from exported history in chain order (export
   * with `--with-order`) or provider order, and runs its function on each
   * delivery, one at a time and in order, as the service does. Stops at the
   * first failed delivery (the service pauses the subscription).
   */
  async replay(options: ReplayOptions): Promise<LocalRun[]> {
    const s = this.subscriptions.get(options.subscription);
    if (!s)
      throw new Error(
        `Unknown subscription ${options.subscription}: declare it in subscriptions or set it with ctx.subscriptions.set`,
      );
    const events = this.replayEvents(s, options);
    const per = Math.min(
      Math.max(1, options.eventsPerDelivery ?? 1),
      subscriptionLimits.eventsPerDelivery,
    );
    const runs: LocalRun[] = [];
    for (let i = 0; i < events.length; i += per) {
      if (
        options.maxDeliveries !== undefined &&
        runs.length >= options.maxDeliveries
      )
        break;
      const run = await this.run(s.function, {
        kind: "events",
        subscription: options.subscription,
        events: events.slice(i, i + per) as unknown as Json[],
      });
      await this.idle();
      runs.push(run);
      if (run.status !== "succeeded") break;
    }
    return runs;
  }

  /** The events {@link replay} delivers, without running anything. */
  replayEvents(s: Subscription, o: ReplayOptions): SubscriptionEvent[] {
    const t = s.trigger;
    if (t.kind === "interval") {
      const out: SubscriptionEvent[] = [];
      for (let at = o.sinceMs; at < o.untilMs; at += t.everyMs)
        out.push({ kind: "interval", scheduledAt: at });
      return out;
    }
    if (t.kind === "priceVariation")
      throw new Error(
        "priceVariation signals come from the live price service: they cannot be replayed from exported trades",
      );
    if (!this.data) throw new Error("replay needs exported history (data)");
    const wallet = t.kind === "trade" ? t.wallet : undefined;
    const scope: "token" | "wallet" | undefined = t.mint
      ? "token"
      : wallet
        ? "wallet"
        : undefined;
    const key = t.mint ?? wallet;
    if (!scope || !key)
      throw new Error(
        "Replay needs a trigger with a mint (or a wallet for trade): market-wide triggers cannot be exported",
      );
    const events = t.kind === "poolEvent";
    const meta = this.data
      .reads()
      .filter(
        (r) =>
          r.scope === scope &&
          r.key === key &&
          r.side === "any" &&
          r.sinceMs <= o.sinceMs &&
          o.untilMs <= r.untilMs &&
          r.done &&
          (!events || r.withEvents),
      )
      .sort((a, b) => Number(b.withOrder) - Number(a.withOrder))[0];
    if (!meta)
      throw new Error(
        `No export covers this replay: zyrk export --${scope} ${key} --since ${new Date(o.sinceMs).toISOString()} --until ${new Date(o.untilMs).toISOString()} --with-order${events ? " --with-events" : ""}`,
      );
    const rows = replayRows(this.data, meta, o.sinceMs, o.untilMs);
    const out: SubscriptionEvent[] = [];
    if (t.kind === "trade") {
      for (const [b, i] of rows)
        if (
          b.side[i] !== 2 &&
          (!t.mint || mintAt(b, i) === t.mint) &&
          (!t.wallet || traderAt(b, i) === t.wallet)
        )
          out.push({ kind: "trade", operation: operation(b, i) as never });
      return out;
    }
    if (t.kind === "poolEvent") {
      const names = new Map<number, string>(
        Object.entries(MarketEvent).map(([k, v]) => [v as number, k]),
      );
      for (const [b, i] of rows) {
        if (b.side[i] !== 2) continue;
        const code = b.market!.event[i]!;
        const kind = names.get(code);
        // Fee distributions are history only (never published live).
        if (!kind || code < 1 || code > 5) continue;
        if (t.events && !(t.events as readonly string[]).includes(kind))
          continue;
        out.push({
          kind: "poolEvent",
          event: poolEvent(b, i, kind) as never,
        });
      }
      return out;
    }
    // volume (events.rs `matches` / `windowed_volume`)
    const threshold = BigInt(t.thresholdRaw);
    const cumulative = new Map<string, bigint>();
    const windows = new Map<string, { t: number; raw: bigint }[]>();
    const sums = new Map<string, bigint>();
    const warm = o.warmup ? o.sinceMs + (t.windowMs ?? 0) + 30_000 : -Infinity;
    for (const [b, i] of rows) {
      if (b.side[i] === 2) continue;
      const mint = mintAt(b, i);
      const quote = b.addresses[b.quoteMint[i]!]!;
      if (t.mint && mint !== t.mint) continue;
      if (t.quote && quote !== t.quote) continue;
      const raw = b.quoteRaw[i]!;
      const op = operation(b, i);
      if (t.windowMs === undefined) {
        const before =
          cumulative.get(mint) ?? BigInt(o.cumulativeQuoteRaw ?? 0);
        const after = before + raw;
        cumulative.set(mint, after);
        op.cumulativeQuoteRawAfter = after.toString();
        if (before < threshold && threshold <= after)
          out.push({ kind: "volume", operation: op as never });
      } else {
        const k = `${mint}/${quote}`;
        const now = b.timeMs[i]!;
        const list = windows.get(k) ?? [];
        let sum = sums.get(k) ?? 0n;
        while (list.length && list[0]!.t <= now - t.windowMs)
          sum -= list.shift()!.raw;
        const before = sum;
        sum += raw;
        list.push({ t: now, raw });
        windows.set(k, list);
        sums.set(k, sum);
        if (now >= warm && before < threshold && threshold <= sum)
          out.push({
            kind: "volume",
            operation: op as never,
            windowMs: t.windowMs,
            windowQuoteRaw: sum.toString(),
          });
      }
    }
    return out;
  }
}

export interface ReplayOptions {
  /** Name of an active subscription of the program. */
  readonly subscription: string;
  readonly sinceMs: number;
  readonly untilMs: number;
  /** Events per delivery, 1 (default) to 32. */
  readonly eventsPerDelivery?: number;
  /** Stop after this many deliveries. */
  readonly maxDeliveries?: number;
  /** `volume` without `windowMs`: the token's volume since creation at `sinceMs` (default 0). */
  readonly cumulativeQuoteRaw?: string | bigint;
  /** `volume` with `windowMs`: fire only after a whole window plus 30 s was seen, as after a restart of the service. */
  readonly warmup?: boolean;
}

const chainDone = async (e: Exec) => {
  for (let x: Exec | undefined = e; x; x = x.next) await x.done;
};

function view(e: Exec): LocalExecution {
  return {
    id: e.id,
    function: e.function,
    args: e.args,
    status: e.status,
    ...(e.result !== undefined ? { result: e.result } : {}),
    ...(e.error ? { error: e.error } : {}),
    logs: e.logs,
    emits: e.emits,
    usage: { ...e.usage },
    children: [...e.children],
    ...(e.next ? { next: e.next.id } : {}),
  };
}

// ---------------------------------------------------------- guest context --

type GuestRealm = Realm & {
  readonly Error: ErrorConstructor;
  readonly Promise: PromiseConstructor;
  readonly JSON: JSON;
};

interface Guest {
  start(fn: string, args: string, execution: string): Promise<string>;
  describe(): string;
}

/**
 * A fresh context: the bootstrap first (with the natives of `natives`), then
 * the bundle, as the sandbox does for every execution.
 */
function loadContext(
  code: string,
  object: Program | undefined,
  natives: (
    realm: GuestRealm,
    mode: () => "load" | "run",
  ) => Record<string, unknown>,
): Guest {
  const context = vm.createContext({});
  const realm = vm.runInContext(
    "({ Uint8Array, Uint16Array, Uint32Array, Int32Array, BigUint64Array, Float64Array, Array, Object, Error, Promise, JSON })",
    context,
  ) as GuestRealm;
  let mode: "load" | "run" = "load";
  const N = natives(realm, () => mode);
  const { code: bootstrap, shim } = withStorage(sandboxBootstrap());
  const factory = vm.runInContext(bootstrap, context, {
    filename: "bootstrap.js",
  }) as (n: unknown) => Guest;
  // The bootstrap defines the globals (TextDecoder...) the storage code
  // uses; `ctx`, and so `N.storage`, is only read at `start`.
  const guest = factory(N);
  if (shim) {
    storageGuestText ??= readFileSync(
      join(here, "local-storage-guest.js"),
      "utf8",
    );
    const storage = vm.runInContext(storageGuestText, context, {
      filename: "local-storage-guest.js",
    }) as (n: unknown) => unknown;
    N.storage = storage(N);
  }
  if (object) (context as Record<string, unknown>).__app = { default: object };
  else
    vm.runInContext(code, context, {
      filename: "program.js",
      timeout: execLimits.cpuMs,
    });
  return {
    describe: () => guest.describe(),
    start: (fn, args, execution) => {
      mode = "run";
      return guest.start(fn, args, execution);
    },
  };
}

/** FNV-1a 64 of the bundle: the local version only tells bundles apart. */
function fnv(text: string): string {
  let h = 0xcbf29ce484222325n;
  for (let i = 0; i < text.length; i++) {
    h ^= BigInt(text.charCodeAt(i));
    h = (h * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return h.toString(16).padStart(16, "0");
}

// ----------------------------------------------------------- replay rows --

const mintAt = (b: HourBatch, i: number) => b.addresses[b.mint[i]!] ?? "";
const addressAt = (b: HourBatch, index: number | undefined) =>
  index === undefined || index < 0 ? null : (b.addresses[index] ?? null);
const traderAt = (b: HourBatch, i: number) => addressAt(b, b.trader[i]);

/** Rows of an export in `[since, until)`, in chain order when it has the order. */
function replayRows(
  data: LocalData,
  meta: ReadMeta,
  since: number,
  until: number,
): [HourBatch, number][] {
  const rows: [HourBatch, number][] = [];
  const id = readId(meta, meta.sinceMs, meta.untilMs);
  for (const hour of meta.hours) {
    if (
      hour < Math.floor(since / HOUR_MS) - 1 ||
      hour > Math.floor((until - 1) / HOUR_MS) + 1
    )
      continue;
    const b = batchOf(
      decompressHour(readFileSync(join(data.dir, "reads", id, `${hour}.zhb`))),
    );
    for (let i = 0; i < b.length; i++) {
      const t = b.timeMs[i]!;
      if (t >= since && t < until) rows.push([b, i]);
    }
  }
  if (meta.withOrder)
    rows.sort(([a, i], [b, j]) => compareChainOrder(a, i, b, j));
  return rows;
}

/** Decimal string of a raw amount. */
export function formatRaw(raw: bigint, decimals: number): string {
  if (decimals === 0) return raw.toString();
  const s = raw.toString().padStart(decimals + 1, "0");
  const whole = s.slice(0, -decimals);
  const frac = s.slice(-decimals).replace(/0+$/, "");
  return frac ? `${whole}.${frac}` : whole;
}

const orNull = (v: number | undefined) =>
  v === undefined || Number.isNaN(v) ? null : v;

/** A trade in the shape of the live feed (`MarketOperation`), from its row. */
function operation(b: HourBatch, i: number): Record<string, unknown> {
  const id = `${b.hour}:${b.line[i]}:${b.op[i]}`;
  return {
    id,
    mint: mintAt(b, i),
    trader: traderAt(b, i),
    pool: addressAt(b, b.pool[i]),
    side: b.side[i] === 1 ? "sell" : "buy",
    protocol: b.protocol[i] === 1 ? "pumpswap" : "pumpfun",
    token: {
      raw: b.tokenRaw[i]!.toString(),
      amount: formatRaw(b.tokenRaw[i]!, b.tokenDecimals[i]!),
      decimals: b.tokenDecimals[i]!,
    },
    quote: {
      mint: b.addresses[b.quoteMint[i]!]!,
      raw: b.quoteRaw[i]!.toString(),
      amount: formatRaw(b.quoteRaw[i]!, b.quoteDecimals[i]!),
      decimals: b.quoteDecimals[i]!,
    },
    time: { ms: b.timeMs[i]!, receivedMs: orNull(b.receivedMs[i]) },
    order: { ord: id, slot: b.slot[i]! },
    signature: b.signatures?.[i] ?? null,
    publishSeq: null,
    cumulativeQuoteRawAfter: null,
  };
}

function poolEvent(
  b: HourBatch,
  i: number,
  kind: string,
): Record<string, unknown> {
  const m = b.market!;
  const flags = m.flags[i]!;
  const reserves = (flags & 1) !== 0;
  const virtual = (flags & 2) !== 0;
  const op = operation(b, i);
  return {
    type: "poolEvent",
    kind,
    code: m.event[i]!,
    id: op.id,
    mint: op.mint,
    pool: op.pool,
    protocol: op.protocol,
    trader: kind === "add" || kind === "remove" ? op.trader : null,
    signature: op.signature,
    token: op.token,
    quote: op.quote,
    time: op.time,
    order: op.order,
    publishSeq: null,
    market: {
      tokenReserveRaw: reserves ? m.tokenReserve[i]!.toString() : null,
      quoteReserveRaw: reserves ? m.quoteReserve[i]!.toString() : null,
      virtualTokenReserveRaw: virtual
        ? m.virtualTokenReserve[i]!.toString()
        : null,
      virtualQuoteReserveRaw: virtual
        ? m.virtualQuoteReserve[i]!.toString()
        : null,
      signer: addressAt(b, m.signer[i]),
      creatorFeeRecipient: addressAt(b, m.creatorFeeRecipient[i]),
      poolFeeBps: orNull(m.poolFeeBps[i]),
    },
  };
}

/**
 * Runs one function locally, as `zyrk run` does in the service, and waits
 * for the jobs it started. For several runs sharing state, use
 * {@link LocalRunner}.
 */
export async function runLocal(
  source: ProgramSource,
  fn: string,
  args: Json = null,
  options: LocalOptions = {},
): Promise<LocalRun> {
  const runner = await LocalRunner.load(source, options);
  const run = await runner.run(fn, args);
  await runner.idle();
  return { ...run, warnings: [...runner.warnings] };
}
