import { Cause, Effect, Option } from "effect";
import { Json, type Failure } from "@johannc-dev/zyrk/contracts";
import {
  checkFunction,
  checkQueue,
  derivedId,
  failJob,
  initialSubscription,
  queueCompletion,
} from "./jobs.js";
import { toJson } from "./json.js";
import { writeError } from "./log.js";
import { meteredRead, type ReadContext } from "./metering.js";
import { ExecutionFailure, bytes, fault, type Rpc } from "./protocol.js";
import type { SandboxResult } from "./sandbox.js";
import {
  queuedJob,
  type Job,
  type Refusal,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";

/** What an attempt needs from the engine. */
export interface AttemptHost extends ReadContext {
  authorize(account: string): Effect.Effect<void, ExecutionFailure>;
}

/** An attempt's running usage tally. */
type Usage = { -readonly [K in keyof Job["usage"]]: Job["usage"][K] };

type PendingSubscription = Omit<StoredSubscription, "revision"> | null;

/**
 * One execution attempt: its mutable state (workflow state, children,
 * continuation, subscriptions, logs, usage and CPU budget), one method per RPC
 * op, and the transaction that records its outcome.
 */
export class Attempt {
  private readonly started = Date.now();
  private readonly usage: Usage;
  /** CPU reserved against the workflow budget, and what the attempt reported using. */
  private cpuReserved = 0;
  private cpuReported: number | undefined;
  private program!: StoredProgram;
  private state: Record<string, Json> = {};
  private readonly children: Job[] = [];
  private continuation: Job | undefined;
  private readsInFlight = 0;
  private readonly subs = new Map<string, PendingSubscription>();
  private readonly logs: Json[] = [];
  private code = "";

  constructor(
    private readonly host: AttemptHost,
    readonly job: Job,
    private readonly isAborted: () => boolean,
  ) {
    this.usage = {
      cpuMs: 0,
      wallMs: 0,
      readBytes: 0,
      outputBytes: job.usage.outputBytes,
      rpcCalls: 0,
      peakMemoryBytes: 0,
      querySteps: 0,
    };
  }

  /** The CPU budget reserved by {@link begin}. */
  get cpuMs(): number {
    return this.cpuReserved;
  }

  /** The guest code of the attempt's version; valid after {@link begin}. */
  get source(): string {
    return this.code;
  }

  /** Checks the workflow budget, reserves CPU and loads the program. */
  readonly begin = Effect.fnUntraced(function* (this: Attempt) {
    const { store, options } = this.host;
    const { job } = this;
    const loaded = yield* store.atomically(() => {
      const prior = store.workflowUsage(job.workflow);
      if (
        prior.attempts >= options.maxWorkflowAttempts ||
        prior.reads >= options.maxWorkflowReadBytes ||
        prior.querySteps >= options.maxWorkflowQuerySteps ||
        prior.cpu >= options.maxWorkflowCpuMs
      )
        throw fault("limit", "workflow_budget_exhausted");
      this.cpuReserved = Math.min(
        options.cpuMs,
        options.maxWorkflowCpuMs - prior.cpu,
      );
      store.chargeWorkflow(job, { attempts: 1, cpu: this.cpuReserved });
      // A missing program keeps the attempt charge, so it is reported outside.
      const program = store.program(job.account, job.program);
      if (!program) return undefined;
      return {
        program,
        code: store.version(job.account, job.program, job.version).code,
      };
    });
    if (!loaded) return yield* fault("program", "program_not_found");
    this.program = loaded.program;
    this.state = structuredClone(loaded.program.state);
    this.code = loaded.code;
  });

  /** Answers one guest RPC. */
  readonly handle = Effect.fnUntraced(function* (
    this: Attempt,
    request: Rpc,
  ): Effect.fn.Return<Json, Refusal> {
    if (this.isAborted()) return yield* fault("permission", "cancelled");
    this.usage.rpcCalls++;
    switch (request.op) {
      case "data":
        return yield* this.data(request.query);
      case "stateGet":
        return this.stateGet(request.key);
      case "stateSet":
        return yield* this.stateSet(request.key, request.value);
      case "stateDelete":
        delete this.state[request.key];
        return null;
      case "log":
        return yield* this.log(request.value);
      case "emit":
        return yield* this.emit(request.value);
      case "continue":
        return yield* this.continueWith(request.args);
      case "start":
        return yield* this.start(request);
      case "result":
        return yield* this.result(request.id);
      case "subscribe":
        return yield* this.subscribe(request);
      case "unsubscribe":
        this.subs.set(request.name, null);
        return null;
    }
  });

  private readonly data = Effect.fnUntraced(function* (
    this: Attempt,
    query: Extract<Rpc, { op: "data" }>["query"],
  ) {
    const { store, options } = this.host;
    if (this.readsInFlight >= options.maxParallelReads)
      return yield* fault("limit", "concurrent_read_limit");
    yield* store.atomically(() => {
      if (
        store.workflowUsage(this.job.workflow).reads >=
        options.maxWorkflowReadBytes
      )
        throw fault("limit", "workflow_read_limit");
    });
    this.readsInFlight++;
    return yield* meteredRead(this.host, this.job, this.usage, query).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          this.readsInFlight--;
        }),
      ),
    );
  });

  private stateGet(key: string): Json {
    return Object.hasOwn(this.state, key) ? (this.state[key] ?? null) : null;
  }

  private readonly stateSet = Effect.fnUntraced(function* (
    this: Attempt,
    key: string,
    value: Json,
  ) {
    this.state[key] = value;
    if (bytes(this.state) > this.host.options.stateBytes)
      return yield* fault("limit", "state_too_large");
    return null;
  });

  private readonly chargeOutput = Effect.fnUntraced(function* (
    this: Attempt,
    size: number,
  ) {
    const { store, options } = this.host;
    // The charge stays recorded when it goes over the limit.
    const exceeded = yield* store.atomically(() => {
      this.usage.outputBytes += size;
      store.chargeWorkflow(this.job, { outputs: size });
      return (
        this.usage.outputBytes > options.outputBytes ||
        store.workflowUsage(this.job.workflow).outputs > options.outputBytes
      );
    });
    if (exceeded) return yield* fault("limit", "output_limit");
  });

  private readonly log = Effect.fnUntraced(function* (
    this: Attempt,
    value: Json,
  ) {
    yield* this.chargeOutput(bytes(value) + 1);
    this.logs.push(value);
    return null;
  });

  private readonly emit = Effect.fnUntraced(function* (
    this: Attempt,
    value: Json,
  ) {
    yield* this.chargeOutput(
      bytes(value) + this.host.options.emitOverheadBytes,
    );
    const { store } = this.host;
    yield* store.atomically(() => {
      store.putJob({ ...this.job, usage: { ...this.usage } });
      store.emit(this.job, "emitted", value);
    });
    return null;
  });

  private readonly continueWith = Effect.fnUntraced(function* (
    this: Attempt,
    args: Json,
  ) {
    const { job } = this;
    if (this.continuation)
      return yield* fault("program", "continuation_already_requested");
    if (bytes(args) > this.host.options.inputBytes)
      return yield* fault("limit", "continuation_state_too_large");
    const id = derivedId(job.id, "continue");
    this.continuation = queuedJob({
      id,
      account: job.account,
      program: job.program,
      version: job.version,
      workflow: job.workflow,
      function: job.function,
      args,
      depth: job.depth,
      onComplete: job.onComplete,
      parent: job.id,
      subscription: job.subscription,
    });
    return id;
  });

  /** The program as pinned to this attempt's version, for manifest checks. */
  private get pinned(): StoredProgram {
    return { ...this.program, version: this.job.version };
  }

  private readonly start = Effect.fnUntraced(function* (
    this: Attempt,
    request: Extract<Rpc, { op: "start" }>,
  ) {
    const { job } = this;
    const { options } = this.host;
    if (
      this.children.length >= options.maxChildren ||
      job.depth >= options.maxDepth
    )
      return yield* fault("limit", "child_execution_limit");
    yield* this.host.store.atomically(() =>
      checkFunction(
        this.host,
        this.pinned,
        request.function,
        request.onComplete,
      ),
    );
    if (bytes(request.args) > options.inputBytes)
      return yield* fault("limit", "input_too_large");
    const id = derivedId(job.id, `child:${this.children.length}`);
    this.children.push(
      queuedJob({
        id,
        account: job.account,
        program: job.program,
        version: job.version,
        workflow: job.workflow,
        function: request.function,
        args: request.args,
        onComplete: request.onComplete,
        parent: job.id,
        depth: job.depth + 1,
      }),
    );
    return id;
  });

  private readonly result = Effect.fnUntraced(function* (
    this: Attempt,
    id: string,
  ) {
    const child = yield* this.host.store.atomically(() =>
      this.host.store.job(this.job.account, id),
    );
    if (!child) return yield* fault("program", "execution_not_found");
    return toJson(child);
  });

  private readonly subscribe = Effect.fnUntraced(function* (
    this: Attempt,
    request: Extract<Rpc, { op: "subscribe" }>,
  ) {
    const { job } = this;
    const { store } = this.host;
    const old = yield* store.atomically(() => {
      checkFunction(this.host, this.pinned, request.subscription.function);
      return store
        .subscriptions(job.account, job.program)
        .find((s) => s.name === request.name);
    });
    // Only a market subscription without a reusable cursor needs the head.
    const needsHead =
      request.subscription.trigger.kind !== "priceVariation" &&
      (!old || old.trigger.kind === "priceVariation");
    const head = needsHead
      ? (yield* this.host.upstream.events(0, 1)).headSeq
      : 0;
    this.subs.set(
      request.name,
      initialSubscription(
        old,
        request.name,
        request.subscription,
        head,
        Date.now(),
      ),
    );
    return null;
  });

  /** Records a finished sandbox run; does nothing if the job is no longer running. */
  readonly commit = Effect.fnUntraced(function* (
    this: Attempt,
    result: SandboxResult,
  ) {
    const { store, options } = this.host;
    const { job, program, state, children, subs, logs, usage } = this;
    usage.cpuMs = result.cpuMs;
    usage.peakMemoryBytes = result.peakMemoryBytes;
    this.cpuReported = result.cpuMs;
    yield* this.chargeOutput(bytes(result.value));
    yield* this.host.authorize(job.account);
    const continuation = this.continuation;
    // Every check and every write is one transaction: nothing can slip between.
    yield* store.atomically(() => {
      if (
        this.isAborted() ||
        store.job(job.account, job.id)?.status !== "running"
      )
        return;
      const current = store.program(job.account, job.program);
      if (!current || current.stateVersion !== program.stateVersion)
        throw fault("program", "state_version_changed");
      if (subs.size && current.version !== job.version)
        throw fault("program", "subscription_version_changed");
      const resultingSubs = new Map<
        string,
        Omit<StoredSubscription, "revision">
      >(store.subscriptions(job.account, job.program).map((s) => [s.name, s]));
      for (const [key, sub] of subs) {
        if (sub) resultingSubs.set(key, sub);
        else resultingSubs.delete(key);
      }
      if (resultingSubs.size > options.maxSubscriptions)
        throw fault("limit", "subscription_limit");
      checkQueue(this.host, children.length + (continuation ? 1 : 0));
      const endedAt = Date.now();
      usage.wallMs = endedAt - this.started;
      const finished = {
        ...job,
        args: null,
        logs,
        usage,
        endedAt,
        expiresAt: endedAt + options.resultTtlMs,
      };
      const completed: Job = continuation
        ? { ...finished, status: "continued", nextExecutionId: continuation.id }
        : { ...finished, status: "succeeded", result: result.value };
      store.putProgram({ ...current, state });
      for (const [key, sub] of subs) {
        if (sub) store.putSubscription(job.account, job.program, sub);
        else store.removeSubscription(job.account, job.program, key);
      }
      for (const child of children) store.putJob(child);
      if (continuation) store.putJob(continuation);
      store.putJob(completed);
      this.measure(completed);
      if (!continuation) queueCompletion(this.host, completed);
    });
  });

  /** Records the usage this attempt added on top of what the job already carried. */
  private measure(settled: Job): void {
    const { usage, job } = this;
    this.host.store.measure({
      ...settled,
      usage: {
        ...usage,
        outputBytes: usage.outputBytes - job.usage.outputBytes,
      },
    });
  }

  /** Records a failed attempt's usage and outcome in one transaction. */
  readonly fail = Effect.fnUntraced(function* (
    this: Attempt,
    cause: Cause.Cause<unknown>,
  ) {
    const { store } = this.host;
    const { job, usage } = this;
    usage.wallMs = Date.now() - this.started;
    const error = Option.getOrUndefined(Cause.findErrorOption(cause));
    if (error instanceof ExecutionFailure) {
      usage.peakMemoryBytes = Math.max(
        usage.peakMemoryBytes,
        error.peakMemoryBytes,
      );
      if (error.cpuMs > 0) {
        usage.cpuMs = Math.max(usage.cpuMs, error.cpuMs);
        this.cpuReported = usage.cpuMs;
      }
    }
    const detail: Failure =
      error instanceof ExecutionFailure
        ? error.detail
        : {
            kind: "infrastructure",
            code: "runtime_failure",
            message: "Runtime failure; see operator logs",
          };
    yield* store.atomically(() => {
      if (store.job(job.account, job.id)?.status !== "running") return;
      if (!(error instanceof ExecutionFailure))
        writeError("runtime_failure", cause, { execution: job.id });
      this.measure(job);
      failJob(this.host, { ...job, usage }, detail);
    });
  });

  /** Refunds the reserved CPU the attempt did not use (or charges the overrun). */
  readonly settleCpu = Effect.fnUntraced(function* (this: Attempt) {
    if (this.cpuReserved && this.cpuReported !== undefined) {
      const { store } = this.host;
      yield* store.atomically(() => {
        store.chargeWorkflow(this.job, {
          cpu: this.cpuReported! - this.cpuReserved,
        });
      });
    }
  });
}
