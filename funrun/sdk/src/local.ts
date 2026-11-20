/**
 * Local runs of a hosted program (`zyrk dev`, {@link runLocal}): the same
 * `ctx` as the service, on exported history (`zyrk export`).
 *
 * Each execution gets a fresh V8 context (`node:vm`) in which the sandbox's
 * own bootstrap (shipped in the package) builds `ctx`, `console`, `TextEncoder`... before the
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
import type { Realm } from "./hourfile.js";
import {
  DELIVERY_BATCH,
  REPLAY_MAX_BATCH,
  MISSING_OPERATION_FIELDS,
  intervalEvents,
  replayEvents,
  type PendingEvent,
  type ReplayProgress,
} from "./local-replay.js";
import {
  LocalData,
  canonical,
  ReadFailed,
  spec as readSpec,
  type ReadFailure,
} from "./local-data.js";
import {
  LocalStorage,
  StorageOpError,
  type AreaConfig,
} from "./local-storage.js";
import { accountLimits, execLimits, subscriptionLimits } from "./limits.js";
import {
  type JobFailure,
  type JobResult,
  type JobStatus,
  type Json,
  type Program,
  type Subscription,
} from "./sdk.js";

const here = dirname(fileURLToPath(import.meta.url));
let batchReadsSaid = false;
/**
 * Batched history reads (`FUNRUN_BATCH_READS`, docs/READ_PATH.md section 5),
 * one rule for both sides: the hosted sandboxes follow the variable of the
 * funrun service, this runner the variable of its own process, read the same
 * way (`on`, `1` or `true`: on; unset or anything else: off, the default of
 * both). Set it the same way on both sides; when it is set here, the state
 * used is said once per process on stderr.
 */
function batchReadsFromEnv(): boolean {
  const raw = process.env.FUNRUN_BATCH_READS;
  const v = (raw ?? "").trim();
  const on = v === "on" || v === "1" || v === "true";
  if (raw !== undefined && !batchReadsSaid) {
    batchReadsSaid = true;
    process.stderr.write(
      `zyrk local runner: FUNRUN_BATCH_READS=${JSON.stringify(raw)}: batched history reads ${on ? "on" : "off"} (hosted functions batch only when the service has the same setting; off there by default)\n`,
    );
  }
  return on;
}

/** A saved `ctx.compute` answer (`ComputeResult::to_json`). */
interface SavedCompute {
  length: number;
  keys: string[];
  measures: string[];
  columns: Record<
    string,
    { type: "text" | "f64" | "int"; values: (string | number | null)[] }
  >;
  coverage: Json;
  complete: boolean;
  skipped: number;
  stats: Json;
}

/** Bytes of JSON lines a result written to storage may have (hosted:
 * `funrun_proto::compute::MAX_OUTPUT_BYTES`, one storage object). */
const COMPUTE_OUTPUT_BYTES = 64 * 2 ** 20;

/** One row of a result as a JSON line, as the sandbox writes it. */
const computeLine = (r: SavedCompute, row: number): string => {
  const parts = [...r.keys, ...r.measures].map((n) => {
    const c = r.columns[n]!;
    const v = c.values[row];
    const value =
      c.type === "f64"
        ? typeof v === "number" && Number.isFinite(v)
          ? v
          : null
        : v;
    return `${JSON.stringify(n)}:${JSON.stringify(value)}`;
  });
  return `{${parts.join(",")}}\n`;
};

/** The natives handed to the bootstrap (`N`); `read` called by `readManyNext`. */
type Natives = Record<string, unknown> & {
  read: (...a: unknown[]) => unknown;
};

let bootstrapText: string | undefined;
/** The sandbox bootstrap shipped with the package (see scripts/build.mjs). */
export function sandboxBootstrap(): string {
  return (bootstrapText ??= readFileSync(
    join(here, "sandbox-bootstrap.js"),
    "utf8",
  ));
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
  /**
   * The account's webhook, as `PUT /v1/functions/webhook` would set it.
   * Default: none, so `ctx.webhook.send` rejects with
   * `webhook_not_configured`, as on the service. Messages are never sent
   * locally: they stay queued (`queueLimit`, default 1000, then
   * `webhook_queue_full` or `dropped: true` with `onFull: "drop"`).
   */
  readonly webhook?: LocalWebhook;
}

/** {@link LocalOptions.webhook}. */
export interface LocalWebhook {
  /** A webhook is set (default false). */
  readonly configured?: boolean;
  /** Not paused (default true). */
  readonly enabled?: boolean;
  /** Messages waiting before the queue is full (default 1000, the service's). */
  readonly queueLimit?: number;
}

export interface ConsoleLine {
  readonly kind: "log" | "emit" | "webhook";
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
  /** `ctx.webhook.send` payloads of the chain (never sent locally). */
  readonly webhooks: readonly Json[];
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
/** The kind of an execution ending on an uncaught SDK error, as the service decides it. */
const kindOfSdkCode = (code: string): Kind =>
  LIMIT_CODES.has(code)
    ? "limit"
    : INFRA_CODES.has(code)
      ? "infrastructure"
      : code === "cancelled"
        ? "permission"
        : "program";

const NAME = /^[A-Za-z][A-Za-z0-9_-]{0,63}$/;
/** Largest host operation: 2 MiB, 6 MiB with user storage (4 MiB chunks in base64). */
const MAX_OP_BYTES = 2 * 1024 * 1024 + 4096;
const MAX_STORAGE_OP_BYTES = 6 * 1024 * 1024 + 4096;
const EMIT_OVERHEAD_BYTES = 768;
/** Webhook defaults of the service: per-execution sends, payload and output charge. */
const WEBHOOK_MAX_PER_EXECUTION = 32;
const WEBHOOK_PAYLOAD_BYTES = 16 * 1024;
const WEBHOOK_OVERHEAD_BYTES = 256;
/** Messages waiting per account in the service's webhook queue. */
const WEBHOOK_QUEUE_LIMIT = 1000;
const MAX_MESSAGE_BYTES = 2048;
/**
 * A saved answer whose coverage still had an open hour (`unsealed`, or open
 * hours indexed up to `liveUntilMs`): the service may now answer otherwise.
 */
const openWhenExported = (v: Json) => {
  const c = (v as { coverage?: Record<string, unknown> } | null)?.coverage;
  return (
    typeof c === "object" &&
    c !== null &&
    (c.unsealed === true ||
      (c.liveUntilMs !== null && c.liveUntilMs !== undefined))
  );
};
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
  /** `ctx.webhook.send` payloads queued (never sent anywhere locally). */
  webhooks: Json[];
  /** `ctx.webhook.send` calls, refused ones included (the per-execution limit). */
  webhookCalls: number;
  /**
   * A replay delivery `batchSize` larger than live's, and its
   * continuations: event argument, output and op limits are this many
   * times the limits (children keep 1, as on the service).
   */
  readonly scale: number;
  usage: LocalUsage;
  children: string[];
  next?: Exec;
  continuation?: { args: Json; id: string };
  state: Map<string, Json | undefined>;
  subs: Map<string, Subscription | null>;
  fatal?: HostError;
  /** Its parent failed for good: nothing it does is committed. */
  cancelled?: boolean;
  readOver: boolean;
  pending: number;
  io: { bytes: number };
  startedAt: number;
  /**
   * Wall time spent in history reads (hours, totals, info, volume search),
   * each call counted up to `readCallWaitMs`: given back to `wallMs`.
   */
  readWaitMs: number;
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
  /** A replay's copy: subscriptions cannot change (`replay_isolated`). */
  #isolated = false;
  /** `seq` of the local webhook messages (per runner, like per account). */
  #webhookSeq = 0;
  /** Messages queued locally (never delivered: they only fill the queue). */
  #webhookPending = 0;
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
    scale = 1,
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
      webhooks: [],
      webhookCalls: 0,
      scale,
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
      readWaitMs: 0,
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

  #cancelChildren(e: Exec) {
    for (const id of e.children) {
      const child = this.#jobs.get(id);
      if (!child) continue;
      for (let x: Exec | undefined = child; x; x = x.next) {
        if (x.status === "queued") {
          const at = this.#queue.indexOf(x);
          if (at >= 0) this.#queue.splice(at, 1);
          x.status = "cancelled";
          x.error = {
            kind: "permission",
            code: "cancelled",
            message: "Its parent failed: the job was cancelled",
          };
          x.finish();
          this.#cancelChildren(x);
        } else if (x.status === "running") x.cancelled = true;
      }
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
    return this.#run(fn, args, 1);
  }

  /** {@link run} of a replay delivery whose limits are `scale` times larger. */
  async #run(fn: string, args: Json, scale: number): Promise<LocalRun> {
    const id = `local-${++this.#runs}`;
    const e = this.#create(id, id, id, fn, args, 0, null, scale);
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
      webhooks: chain.flatMap((x) => x.webhooks),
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
      // Only a delivery's events grow with its batch (as the service).
      const inputBytes =
        (e.args as { kind?: unknown } | null)?.kind === "events"
          ? this.limits.exec.eventInputBytes * e.scale
          : this.limits.exec.inputBytes;
      if (Buffer.byteLength(argsText) > inputBytes)
        throw limit(
          "input_limit",
          `The arguments are larger than ${inputBytes} bytes`,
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
      if (e.usage.outputBytes + size > this.limits.exec.outputBytes * e.scale)
        throw limit(
          "output_limit",
          `Result, logs and emits went over ${this.limits.exec.outputBytes * e.scale} bytes`,
        );
      e.usage.outputBytes += size;
      // Checked before anything is committed, as the service ends an
      // execution at 60 s (here it is only measured: nothing is preempted).
      if (this.#wallUsed(e) > this.limits.exec.wallMs)
        throw limit(
          "wall_limit",
          `The execution ran over ${this.limits.exec.wallMs} ms (measured locally, not preempted)`,
        );
      if (e.cancelled)
        throw new HostError(
          "permission",
          "cancelled",
          "Its parent failed: the job was cancelled",
        );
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
    if (e.error?.code === "cancelled") e.status = "cancelled";
    // As the service: a parent that fails for good (there are no
    // retries locally) cancels the jobs it started that are not over.
    if (e.status === "failed" || e.status === "cancelled")
      this.#cancelChildren(e);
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
        e.scale,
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
    // ctx.compute: answers saved by `zyrk export --compute`
    // (`ComputeResult::to_json` of the service), as the sandbox hands them
    // to the guest: text columns as arrays, numbers as Float64Array, exact
    // integers as bigint (or null).
    const computeOutputs = new Map<
      number,
      { result: SavedCompute; row: number }
    >();
    let computeNext = 0;
    const computeSummary = (r: SavedCompute) => ({
      length: r.length,
      keys: r.keys,
      measures: r.measures,
      coverage: r.coverage,
      complete: r.complete,
      skipped: r.skipped,
      stats: r.stats,
    });
    const computeObject = (r: SavedCompute) => {
      const o = guestJson(computeSummary(r)) as Record<string, unknown>;
      const columns = new realm.Object() as Record<string, unknown>;
      for (const n of [...r.keys, ...r.measures]) {
        const c = r.columns[n]!;
        columns[n] =
          c.type === "f64"
            ? realm.Float64Array.from(
                c.values.map((v) =>
                  v === "NaN"
                    ? NaN
                    : v === "Infinity"
                      ? Infinity
                      : v === "-Infinity"
                        ? -Infinity
                        : Number(v),
                ),
              )
            : c.type === "int"
              ? realm.Array.from(
                  c.values.map((v) => (v === null ? null : BigInt(String(v)))),
                )
              : realm.Array.from(c.values);
      }
      o.columns = columns;
      return o;
    };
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
    // The wall time of one read, given back to `wallMs` as the service does.
    const waited = (t0: number) => {
      e.readWaitMs += Math.min(
        performance.now() - t0,
        this.limits.exec.readCallWaitMs,
      );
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
    // A `ctx.data` call answered from the export: the answer saved, or the
    // error saved instead (thrown as the sandbox throws the reader's), or
    // `local_data_missing`.
    const saved = (
      answer: () => Json | undefined,
      failure: () => ReadFailure | undefined,
      missing: string,
    ) => {
      let value: Json | undefined;
      let failed: ReadFailure | undefined;
      const t0 = performance.now();
      try {
        value = answer();
        failed = value === undefined ? failure() : undefined;
      } catch (error) {
        if (error instanceof ReadFailed)
          throw sdkError(fromRead(error.failure));
        throw error;
      } finally {
        waited(t0);
      }
      if (failed) throw sdkError(fromRead(failed));
      if (value === undefined)
        throw sdkError(program("local_data_missing", missing));
      if (openWhenExported(value))
        this.#warn(
          "Totals or volume search pages were exported while an hour was still open: the service may now answer otherwise. Run zyrk export again (--totals, --volume-search) to download them again.",
        );
      charge(jsonBytes(value));
      return guestJson(value);
    };
    // tokenTradesMany's reads ahead (`readManyNext`): their bytes counted
    // when delivered, as the service counts them.
    let readingAhead = false;
    const aheadBytes = new WeakMap<object, number>();
    const N: Natives = {
      maxDepth: this.limits.account.maxDepth,
      // Batched history reads, as the sandbox's switch (`FUNRUN_BATCH_READS`,
      // off by default): same order of calls and settlements as there; the
      // hint has nothing to do here (no cold disk).
      batchReads: batchReadsFromEnv(),
      hint: () => undefined,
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
        withTx: unknown,
        columns: unknown,
        marketColumnsListed: unknown,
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
              withTx: withTx === true,
              columns:
                typeof columns === "string"
                  ? columns === ""
                    ? []
                    : columns.split(",")
                  : null,
              marketColumns:
                marketColumnsListed === true ? "listed" : undefined,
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
          waited(t0);
          sample();
        }
        if (hour === null) return null;
        if (hour.stale)
          this.#warn(
            "Some hours were open or not sealed when they were exported, or were exported by an older version: the service may now answer otherwise. Run zyrk export again to download them again.",
          );
        if (hour.recut)
          this.#warn(
            "A read used a narrower window than its export: its edge hours were cut locally. Values are the service's; the address indexes and market.flags (chainBreak, chainUnchecked) of a cut hour may differ. Export the exact window for byte-identical batches.",
          );
        if (readingAhead) aheadBytes.set(hour.batch as object, hour.bytes);
        else charge(hour.bytes);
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
        return saved(
          () => data().totals(mint, quote),
          () => data().totalsFailure(mint, quote),
          `No exported totals for ${mint}: zyrk export --totals ${mint}${quote ? ` --quote ${quote}` : ""}`,
        );
      },
      info: (mint: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        if (typeof mint !== "string")
          throw sdkError(
            program("invalid_argument", "Expected a mint address"),
          );
        // Only as the service answered it: an older export saved the totals
        // alone, and the service's info is not derived from them (`known`,
        // `createdMs` and `creation` differ).
        return saved(
          () => data().info(mint),
          () => data().infoFailure(mint),
          `No exported info for ${mint} (exports by older versions saved only its totals): zyrk export --totals ${mint}`,
        );
      },
      // ctx.data.tokenSnapshots / creatorHistory: answers saved by
      // `zyrk export --snapshots` (the query as the bootstrap sends it).
      snapshots: (text: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        let query: unknown;
        try {
          query = JSON.parse(String(text));
        } catch {
          throw sdkError(program("invalid_argument", "The query is not JSON"));
        }
        const answer = saved(
          () => data().snapshotsResult(query),
          () => data().snapshotsFailure(query),
          `No exported snapshots for this query: zyrk export --snapshots '${canonical(query)}'`,
        );
        return computeObject(answer as SavedCompute);
      },
      // The service reserves the execution's share of the daily budget at
      // the first ctx.compute; local runs have no daily budget.
      computeAsk: () => realm.Promise.resolve(),
      compute: (text: unknown, toStorage: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        let plan: unknown;
        try {
          plan = JSON.parse(String(text));
        } catch {
          throw sdkError(program("invalid_plan", "The plan is not JSON"));
        }
        // The answer the service gave at export (same engine): local runs
        // and hosted ones see the same result.
        const answer = saved(
          () => data().computeResult(plan),
          () => data().computeFailure(plan),
          `No exported result for this plan: zyrk export --compute '${canonical(plan)}'`,
        );
        if (toStorage === true) {
          // The bootstrap writes one output at a time, as hosted.
          if (computeOutputs.size > 0)
            throw sdkError(
              program(
                "invalid_argument",
                "One ctx.compute output at a time per execution: await the one being written first",
              ),
            );
          if (Array.isArray(answer))
            throw sdkError(
              program("invalid_plan", "output writes the result of one plan"),
            );
          // One storage object holds it all, as hosted: refused before any
          // write.
          const result = answer as SavedCompute;
          let bytes = 0;
          for (let row = 0; row < result.length; row++)
            bytes += Buffer.byteLength(computeLine(result, row), "utf8");
          if (bytes > COMPUTE_OUTPUT_BYTES)
            throw sdkError(
              limit(
                "compute_result_limit",
                `the result is ${Math.ceil(bytes / 2 ** 20)} MiB of JSON lines (${result.length} rows), more than the ${COMPUTE_OUTPUT_BYTES / 2 ** 20} MiB of one storage object: add a limit, a top or a having, group less finely, or split the range into several calls`,
              ),
            );
          const handle = computeNext++;
          computeOutputs.set(handle, {
            result: answer as SavedCompute,
            row: 0,
          });
          return guestJson({
            handle,
            summary: computeSummary(answer as SavedCompute),
          });
        }
        return Array.isArray(answer)
          ? realm.Array.from(
              answer.map((a) => computeObject(a as SavedCompute)),
            )
          : computeObject(answer as SavedCompute);
      },
      computeChunk: (handle: unknown) => {
        const o = computeOutputs.get(Number(handle));
        if (!o)
          throw sdkError(program("invalid_argument", "Unknown compute output"));
        const r = o.result;
        if (o.row >= r.length) return null;
        let text = "";
        while (o.row < r.length && text.length < 4 * 1024 * 1024 - 64 * 1024) {
          text += computeLine(r, o.row);
          o.row++;
        }
        const bytes = Buffer.from(text, "utf8");
        const out = new realm.Uint8Array(bytes.length);
        out.set(bytes);
        return out;
      },
      computeDrop: (handle: unknown) => {
        computeOutputs.delete(Number(handle));
      },
      volume: (text: unknown) => {
        readAllowed();
        e.usage.readCalls++;
        const params = JSON.parse(String(text)) as [string, string][];
        return saved(
          () => data().volumePage(params),
          () => data().volumeFailure(params),
          `No exported volume page for these parameters: zyrk export --volume-search '${JSON.stringify(Object.fromEntries(params.filter(([k]) => k !== "cursor")))}'`,
        );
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
    // ctx.data.tokenTradesMany, as the service's default reader: each
    // token read with N.read, its next batch read ahead, the lowest hour
    // (then the first token) delivered. Handles as the sandbox's (8 open).
    type Many = {
      mints: string[];
      windows: Float64Array;
      /** side, allowPartial, withSignatures */
      args: unknown[];
      /** withMarket, withEvents, withOrder, withTx, columns */
      rest: unknown[];
      after: (unknown | null)[];
      done: boolean[];
      pending: ({ hour: number } | null)[];
    };
    const many = new Map<number, Many>();
    let nextMany = 0;
    N.readMany = (
      mints: unknown,
      windows: unknown,
      side: unknown,
      allowPartial: unknown,
      withSignatures: unknown,
      withMarket: unknown,
      withEvents: unknown,
      withOrder: unknown,
      withTx: unknown,
      columns: unknown,
    ) => {
      if (typeof mints !== "string" || !(windows instanceof realm.Float64Array))
        throw sdkError(program("invalid_argument", "Invalid token windows"));
      const w = windows as Float64Array;
      const n = w.length / 2;
      const list = n === 0 ? [] : mints.split("\n");
      if (!Number.isInteger(n) || list.length !== n)
        throw sdkError(program("invalid_argument", "Invalid token windows"));
      if (n < 1 || n > 5000)
        throw sdkError(
          program("invalid_argument", "tokenTradesMany reads 1 to 5000 tokens"),
        );
      readAllowed();
      if (many.size >= 8)
        throw sdkError(
          program(
            "invalid_argument",
            "At most 8 tokenTradesMany reads are open at once: finish one (or break out of its loop) first",
          ),
        );
      const handle = nextMany++;
      many.set(handle, {
        mints: list,
        windows: w,
        args: [side, allowPartial, withSignatures],
        rest: [withMarket, withEvents, withOrder, withTx, columns],
        after: list.map(() => null),
        done: list.map(() => false),
        pending: list.map(() => null),
      });
      return handle;
    };
    N.readManyNext = (handle: unknown) => {
      const m = many.get(handle as number);
      if (m === undefined) return null;
      let best = -1;
      try {
        for (let i = 0; i < m.mints.length; i++) {
          if (m.pending[i] === null && !m.done[i]) {
            readingAhead = true;
            let b;
            try {
              b = N.read(
                "token",
                m.mints[i],
                m.windows[2 * i],
                m.windows[2 * i + 1],
                m.args[0],
                m.args[1],
                m.args[2],
                m.after[i],
                ...m.rest,
              ) as { hour: number } | null;
            } finally {
              readingAhead = false;
            }
            if (b === null) m.done[i] = true;
            else {
              m.after[i] = b.hour;
              m.pending[i] = b;
            }
          }
          const p = m.pending[i];
          if (p && (best < 0 || p.hour < m.pending[best]!.hour)) best = i;
        }
      } catch (error) {
        many.delete(handle as number);
        throw error;
      }
      if (best < 0) {
        many.delete(handle as number);
        return null;
      }
      const b = m.pending[best] as Record<string, unknown>;
      m.pending[best] = null;
      const bytes = aheadBytes.get(b);
      if (bytes !== undefined) {
        aheadBytes.delete(b);
        try {
          charge(bytes);
        } catch (error) {
          many.delete(handle as number);
          throw error;
        }
      }
      b.token = m.mints[best];
      b.tokenIndex = best;
      return b;
    };
    N.readManyDrop = (handle: unknown) => {
      many.delete(handle as number);
    };
    return N;
  }

  /** Wall time counted against `wallMs`: history reads left out, as hosted. */
  #wallUsed(e: Exec): number {
    return (
      performance.now() -
      e.startedAt -
      Math.min(e.readWaitMs, this.limits.exec.readWaitMs)
    );
  }

  #checkWall(e: Exec) {
    if (this.#wallUsed(e) > this.limits.exec.wallMs) {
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
    if (e.usage.hostOps >= this.limits.exec.hostOps * e.scale)
      return reject(
        limit(
          "op_limit",
          `More than ${this.limits.exec.hostOps * e.scale} context operations`,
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
      if (e.usage.outputBytes > this.limits.exec.outputBytes * e.scale)
        throw limit(
          "output_limit",
          `Result, logs and emits went over ${this.limits.exec.outputBytes * e.scale} bytes`,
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
    const print = (kind: "log" | "emit" | "webhook", value: Json) => {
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
      case "WebhookSend": {
        // Same checks, order and output charge as the service; nothing is sent.
        if (e.webhookCalls >= WEBHOOK_MAX_PER_EXECUTION)
          throw limit(
            "webhook_limit",
            `At most ${WEBHOOK_MAX_PER_EXECUTION} ctx.webhook.send calls per execution`,
          );
        const payload = (a.payload ?? null) as Json;
        const size = jsonBytes(payload);
        if (size > WEBHOOK_PAYLOAD_BYTES)
          throw limit(
            "webhook_payload_too_large",
            `A webhook payload is limited to ${WEBHOOK_PAYLOAD_BYTES} bytes`,
          );
        output(size + WEBHOOK_OVERHEAD_BYTES);
        const index = e.webhookCalls++;
        // A replay never reaches the bot (as the service answers it).
        if (this.#isolated) {
          e.webhooks.push(payload);
          print("webhook", payload);
          return { id: null, seq: null, dropped: true, replayed: true };
        }
        const hook = this.#options.webhook;
        if (!hook?.configured || hook.enabled === false)
          throw program(
            "webhook_not_configured",
            "No enabled webhook for this account: PUT /v1/functions/webhook first",
          );
        const queueLimit = hook.queueLimit ?? WEBHOOK_QUEUE_LIMIT;
        if (this.#webhookPending >= queueLimit) {
          if (a.drop_if_full === true)
            return { id: null, seq: null, dropped: true };
          throw limit(
            "webhook_queue_full",
            `${this.#webhookPending} webhook messages are waiting for delivery (the limit): ` +
              "check the receiver and GET /v1/functions/webhook/deliveries",
          );
        }
        this.#webhookPending++;
        this.#webhookSeq++;
        e.webhooks.push(payload);
        print("webhook", payload);
        return {
          id: `${e.id}~webhook-${index}`,
          seq: this.#webhookSeq,
          dropped: false,
        };
      }
      case "Replay":
        if (this.#isolated)
          throw program(
            "replay_isolated",
            "A replay never changes live subscriptions nor starts another replay",
          );
        throw program(
          "local_unsupported",
          "ctx.subscriptions.replay is not run locally: use runner.replay(...) or zyrk dev --replay",
        );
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
          throw limit("input_too_large", "Job arguments over 32 KiB");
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
        const left = this.limits.exec.wallMs - this.#wallUsed(e);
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
      case "Subscribe":
      case "Unsubscribe":
        if (this.#isolated)
          throw program(
            "replay_isolated",
            "A replay cannot change subscriptions",
          );
    }
    switch (name) {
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
   * Replays a subscription over `[sinceMs, untilMs)` from exported history,
   * as the service's replays do (local-replay.ts): the same deliveries, at
   * most 32 events each, one at a time (the next waits for the previous one
   * and its jobs), with `replay: { id, delivery, clockMs, sinceMs, untilMs,
   * simulated: true }`. The deliveries run in an isolated copy of the
   * program: its state starts empty and is not this runner's, and
   * `ctx.subscriptions` fails there (`replay_isolated`). Stops at the first
   * delivery that fails (`delivery_failed`).
   */
  async replay(options: ReplayOptions): Promise<LocalReplay> {
    const s = this.subscriptions.get(options.subscription);
    if (!s)
      throw new Error(
        `Unknown subscription ${options.subscription}: declare it in subscriptions or set it with ctx.subscriptions.set`,
      );
    const progress: ReplayProgress = {
      eventsRead: 0,
      eventsDelivered: 0,
      deliveries: 0,
      gaps: 0,
      orderFallbacks: 0,
    };
    const warnings: string[] = [];
    const pending = this.#replayEvents(s, options, progress, warnings);
    if (
      options.batchSize !== undefined &&
      (!Number.isInteger(options.batchSize) ||
        options.batchSize < 1 ||
        options.batchSize > REPLAY_MAX_BATCH)
    )
      throw new Error(`batchSize: 1 to ${REPLAY_MAX_BATCH} events`);
    if (options.batchSize !== undefined && s.trigger.kind === "interval")
      throw new Error(
        "batchSize: an interval replay delivers one tick at a time",
      );
    // `interval`: one tick per delivery, as the service.
    const per =
      s.trigger.kind === "interval"
        ? 1
        : (options.batchSize ??
          Math.min(
            Math.max(1, options.eventsPerDelivery ?? DELIVERY_BATCH),
            subscriptionLimits.eventsPerDelivery,
          ));
    // Larger batches than live's: the delivery's event argument, output
    // and op limits in proportion, as the service (CPU, wall and memory
    // stay; its children keep live's).
    const scale = Math.ceil(per / DELIVERY_BATCH);
    const keep = options.keepStorage && checkKeep(options.keepStorage);
    // The replay's own storage space: empty, every area in the short quota
    // left to the account, dropped at the end (or kept, `keepStorage`).
    const short = this.storage.areas.short;
    const scratch = new LocalStorage(
      undefined,
      this.storage.areas,
      this.storage.now,
      short
        ? {
            quotaBytes: short.quotaBytes,
            outside: () => this.storage.usedBytes("short"),
          }
        : undefined,
    );
    const isolated = new LocalRunner(
      this.#code,
      this.#object,
      [...this.#functions],
      {},
      {
        ...this.#options,
        state: {},
        storage: scratch,
        data: this.data ?? "",
        limits: this.limits,
      },
    );
    isolated.#isolated = true;
    const id = `replay-${++this.#runs}`;
    const runs: LocalRun[] = [];
    const emits: Json[] = [];
    // What would wait to be read on the service: delivered at once to
    // `onFeed` (then not kept), else kept here up to `feedBytes`.
    const feedLimit = options.feedBytes ?? REPLAY_FEED_BYTES;
    let feedBytes = 0;
    let feedSeq = 0;
    const send = (item: Record<string, Json>) => {
      const sent = { ...item, seq: ++feedSeq };
      if (options.onFeed) return options.onFeed(sent);
      feedBytes += jsonBytes(sent);
      if (feedBytes > feedLimit)
        throw new HostError(
          "limit",
          "replay_feed_full",
          `The emits and results of this replay went over ${feedLimit} bytes without a reader: pass onFeed to receive them as they come`,
        );
    };
    const deadline =
      performance.now() + (options.maxDurationMs ?? REPLAY_MAX_DURATION_MS);
    let error: JobFailure | undefined;
    for (let i = 0; i < pending.length; i += per) {
      if (
        options.maxDeliveries !== undefined &&
        progress.deliveries >= options.maxDeliveries
      )
        break;
      if (performance.now() >= deadline) {
        error = {
          kind: "limit",
          code: "replay_duration_limit",
          message: `A replay runs at most ${(options.maxDurationMs ?? REPLAY_MAX_DURATION_MS) / 60_000} minutes: split the window`,
        };
        break;
      }
      const chunk = pending.slice(i, i + per);
      const clock = chunk[chunk.length - 1]!.time;
      progress.eventsDelivered += chunk.filter((p) => !p.gap).length;
      progress.deliveries++;
      const run = await isolated.#run(
        s.function,
        {
          kind: "events",
          subscription: options.subscription,
          events: chunk.map((p) => p.event) as Json[],
          replay: {
            id,
            delivery: progress.deliveries,
            clockMs: clock,
            sinceMs: options.sinceMs,
            untilMs: options.untilMs,
            simulated: true,
          },
        },
        scale,
      );
      await isolated.idle();
      try {
        for (const value of run.emits) send({ kind: "emitted", data: value });
        send({
          kind: "execution",
          execution: {
            id: run.id,
            status: run.status,
            ...(run.result !== undefined ? { result: run.result } : {}),
            ...(run.error ? { error: run.error as unknown as Json } : {}),
            logs: run.logs as Json[],
          },
        });
      } catch (e) {
        if (!(e instanceof HostError)) throw e;
        error = { kind: e.kind, code: e.code, message: e.message };
        break;
      }
      if (!options.onFeed) {
        runs.push(run);
        emits.push(...run.emits);
      }
      if (run.status !== "succeeded") {
        error = {
          kind: run.error?.kind ?? "program",
          code: "delivery_failed",
          message: `Delivery ${progress.deliveries} failed: ${run.error?.code ?? run.status}`,
        };
        break;
      }
    }
    for (const w of isolated.warnings)
      if (!warnings.includes(w)) warnings.push(w);
    let keptStorage: LocalReplay["keptStorage"];
    if (keep && !error) {
      try {
        const copied = this.storage.copyFrom(
          scratch,
          keep.from ?? keep.to,
          keep.to,
          keep.keys,
        );
        keptStorage = { copied: true, ...copied };
      } catch (e) {
        const f = e as { code?: string; message?: string; kind?: string };
        keptStorage = {
          copied: false,
          error: {
            kind: (f.kind ?? "limit") as JobFailure["kind"],
            code: f.code ?? "quota_exceeded",
            message: f.message ?? String(e),
          },
        };
      }
    }
    return {
      id,
      status: error ? "failed" : "succeeded",
      ...(error ? { error } : {}),
      runs,
      state: new Map(isolated.state),
      emits,
      progress,
      warnings,
      ...(keptStorage ? { keptStorage } : {}),
    };
  }

  /** The events {@link replay} delivers, without running anything. */
  replayEvents(s: Subscription, o: ReplayOptions): PendingEvent[] {
    return this.#replayEvents(
      s,
      o,
      {
        eventsRead: 0,
        eventsDelivered: 0,
        deliveries: 0,
        gaps: 0,
        orderFallbacks: 0,
      },
      [],
    );
  }

  #replayEvents(
    s: Subscription,
    o: ReplayOptions,
    progress: ReplayProgress,
    warnings: string[],
  ): PendingEvent[] {
    const t = s.trigger;
    if (t.kind === "interval")
      return intervalEvents(t.everyMs, o.sinceMs, o.untilMs);
    if (t.kind === "priceVariation")
      throw new Error(
        "priceVariation signals come from the service's price engine: replay them with client.replay (they cannot be rebuilt from exported trades)",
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
        "A local replay needs a trigger with a mint (or a wallet for trade): market-wide triggers cannot be exported",
      );
    const events = t.kind === "poolEvent";
    const sinceCreation = t.kind === "volume" && t.windowMs === undefined;
    let reads;
    try {
      reads = this.data.reads();
    } catch (e) {
      throw new Error(e instanceof Error ? e.message : String(e));
    }
    const meta = reads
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
      .sort(
        (a, b) =>
          Number(b.withOrder) - Number(a.withOrder) ||
          Number(!!b.withTx) - Number(!!a.withTx) ||
          Number(b.withMarket) - Number(a.withMarket),
      )[0];
    const command = `zyrk export --${scope} ${key} --since ${new Date(o.sinceMs).toISOString()} --until ${new Date(o.untilMs).toISOString()} --with-order --with-tx${events ? " --with-events" : sinceCreation ? " --with-market" : ""}`;
    if (!meta) throw new Error(`No export covers this replay: ${command}`);
    if (!meta.withOrder)
      warnings.push(
        `The export has no on-chain order: events come in provider order, each with orderFallback: true. For the service's order: ${command}`,
      );
    if (!meta.withTx)
      warnings.push(
        `The export has no transaction ids: every operation.tx is unknown. For the service's: ${command}`,
      );
    if (sinceCreation && !meta.withMarket)
      warnings.push(
        `volume since creation needs the creations (market flags): without them no token has a complete total and nothing fires. Export with: ${command}`,
      );
    warnings.push(
      `Replayed operations lack fields of the live JSON: ${MISSING_OPERATION_FIELDS.join(", ")}.`,
    );
    return replayEvents(this.data, meta, s, o.sinceMs, o.untilMs, progress);
  }
}

export interface ReplayOptions {
  /** Name of an active subscription of the program. */
  readonly subscription: string;
  readonly sinceMs: number;
  readonly untilMs: number;
  /** Events per delivery, 1 to 32 (default 32, as the service). */
  readonly eventsPerDelivery?: number;
  /**
   * Events per delivery, 1 to 1,000: the service's `batchSize` (larger
   * batches than live, opt-in). Wins over `eventsPerDelivery`.
   */
  readonly batchSize?: number;
  /** Stop after this many deliveries. */
  readonly maxDeliveries?: number;
  /**
   * Receives the replay's emits and execution records as they come, as the
   * service sends them (`GET /replays/{id}/emits`): `{kind: "emitted",
   * data, seq}` then `{kind: "execution", execution, seq}` per delivery.
   * With it, `runs` and `emits` of the answer stay empty (nothing is kept).
   */
  readonly onFeed?: (item: Record<string, Json>) => void;
  /**
   * Without `onFeed`: bytes of emits and records kept before the replay
   * fails with `replay_feed_full` (the service's bound, 16 MiB).
   */
  readonly feedBytes?: number;
  /** Longest wall-clock time (default 30 min, the service's). */
  readonly maxDurationMs?: number;
  /**
   * Copies what the replay wrote in its own storage space to the runner's
   * storage when it succeeds (otherwise that space is dropped): the
   * objects of area `from` (default `to`), or only `keys`, into `to`,
   * within that area's quota (refused as a whole).
   */
  readonly keepStorage?: KeepStorage;
}

/** {@link ReplayOptions.keepStorage}. */
export interface KeepStorage {
  readonly to: "long" | "durable";
  readonly from?: "short" | "long" | "durable";
  readonly keys?: readonly string[];
}

/** Longest replay of the service (30 min). */
export const REPLAY_MAX_DURATION_MS = 30 * 60_000;
/** Unread feed of one replay on the service (16 MiB). */
export const REPLAY_FEED_BYTES = 16 * 1024 * 1024;

const checkKeep = (k: KeepStorage): KeepStorage => {
  if (k.to !== "long" && k.to !== "durable")
    throw new Error("keepStorage.to: expected long or durable");
  if (k.from !== undefined && !["short", "long", "durable"].includes(k.from))
    throw new Error("keepStorage.from: expected short, long or durable");
  if (k.keys !== undefined && (k.keys.length < 1 || k.keys.length > 1000))
    throw new Error("keepStorage.keys: 1 to 1000 keys");
  return k;
};

/** What {@link LocalRunner.replay} answers (the service's replay record, locally). */
export interface LocalReplay {
  readonly id: string;
  readonly status: "succeeded" | "failed";
  /** `delivery_failed` when a delivery failed for good. */
  readonly error?: JobFailure;
  /** One run per delivery, in order. */
  readonly runs: readonly LocalRun[];
  /** The isolated state at the end (the runner's own state is untouched). */
  readonly state: ReadonlyMap<string, Json>;
  readonly emits: readonly Json[];
  readonly progress: Readonly<ReplayProgress>;
  readonly warnings: readonly string[];
  /** What `keepStorage` copied (or why nothing was). */
  readonly keptStorage?:
    | {
        readonly copied: true;
        readonly objects: number;
        readonly bytes: number;
      }
    | { readonly copied: false; readonly error: JobFailure };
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
    "({ Uint8Array, Uint16Array, Uint32Array, Int32Array, BigUint64Array, BigInt64Array, Float64Array, Array, Object, Error, Promise, JSON })",
    context,
  ) as GuestRealm;
  let mode: "load" | "run" = "load";
  const N = natives(realm, () => mode);
  const factory = vm.runInContext(sandboxBootstrap(), context, {
    filename: "bootstrap.js",
  }) as (n: unknown) => Guest;
  const guest = factory(N);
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
