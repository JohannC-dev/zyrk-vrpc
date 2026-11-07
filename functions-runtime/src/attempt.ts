import { Cause, Deferred, Effect, Option, type Scope } from "effect";
import { Json, type Failure } from "@johannc-dev/zyrk/contracts";
import {
  checkFunction,
  checkQueue,
  derivedId,
  derivedJob,
  failJob,
  queueCompletion,
} from "./jobs.js";
import { toJson } from "./json.js";
import { writeError } from "./log.js";
import { WorkflowBudget, meteredRead } from "./metering.js";
import {
  ExecutionFailure,
  bytes,
  fault,
  type Limits,
  type Rpc,
} from "./protocol.js";
import { sandbox, type SandboxResult } from "./sandbox.js";
import {
  type Job,
  type Refusal,
  type Store,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";
import { planSubscription, type NewSubscription } from "./subscriptions.js";
import type { Upstream } from "./upstream.js";

/** What an attempt needs from the engine. */
export interface AttemptHost {
  readonly store: Store;
  readonly upstream: Upstream;
  readonly options: Limits;
  authorize(account: string): Effect.Effect<void, ExecutionFailure>;
}

/** An attempt's running usage tally. */
type Usage = { -readonly [K in keyof Job["usage"]]: Job["usage"][K] };

type PendingSubscription = NewSubscription | null;

const freshUsage = (job: Job): Usage => ({
  cpuMs: 0,
  wallMs: 0,
  readBytes: 0,
  outputBytes: job.usage.outputBytes,
  rpcCalls: 0,
  peakMemoryBytes: 0,
  querySteps: 0,
});

/**
 * One execution attempt: its mutable state (workflow state, children,
 * continuation, subscriptions, logs, usage and CPU budget), one method per RPC
 * op, and the transaction that records its outcome.
 */
export class Attempt {
  private readonly started = Date.now();
  private readonly usage: Usage;
  private readonly budget: WorkflowBudget;
  /**
   * CPU the sandbox reported that no transaction has settled against the
   * reservation yet. The commit and failure transactions settle it atomically
   * with the outcome; this only survives to scope release when neither ran.
   */
  private unsettledCpu: number | undefined;
  private readonly children: Job[] = [];
  private continuation: Job | undefined;
  private readsInFlight = 0;
  private readonly subs = new Map<string, PendingSubscription>();
  private readonly logs: Json[] = [];

  private constructor(
    private readonly host: AttemptHost,
    readonly job: Job,
    private readonly isAborted: () => boolean,
    private readonly program: StoredProgram,
    private readonly code: string,
    private readonly state: Record<string, Json>,
    /** CPU reserved against the workflow budget for the sandbox run. */
    private readonly cpuReserved: number,
  ) {
    this.usage = freshUsage(job);
    this.budget = new WorkflowBudget(host.store, host.options, job);
  }

  /**
   * Admits the attempt against the workflow budget, reserves its CPU and loads
   * its program. The reservation is the scoped resource: closing the scope
   * refunds the CPU the attempt did not use (or charges the overrun). A
   * missing program keeps the attempt charge, with nothing to refund.
   */
  static readonly start = (
    host: AttemptHost,
    job: Job,
    isAborted: () => boolean,
  ): Effect.Effect<Attempt, Refusal, Scope.Scope> =>
    Effect.acquireRelease(
      Effect.gen(function* () {
        const { store } = host;
        const loaded = yield* store.atomically(() => {
          const cpuReserved = WorkflowBudget.admit(store, host.options, job);
          const program = store.program(job.account, job.program);
          if (!program) return undefined;
          const { code } = store.version(job.account, job.program, job.version);
          return { cpuReserved, program, code };
        });
        if (!loaded) return yield* fault("program", "program_not_found");
        return new Attempt(
          host,
          job,
          isAborted,
          loaded.program,
          loaded.code,
          structuredClone(loaded.program.state),
          loaded.cpuReserved,
        );
      }),
      (attempt) =>
        attempt.host.store
          .atomically(() => attempt.settleCpu())
          .pipe(Effect.ignore),
    );

  /** Runs one attempt to its recorded outcome: sandbox, commit, or failure. */
  static readonly run = (
    host: AttemptHost,
    job: Job,
    aborted: Deferred.Deferred<never, ExecutionFailure>,
  ): Effect.Effect<void, Refusal> => {
    const isAborted = () => Deferred.isDoneUnsafe(aborted);
    const started = Date.now();
    return Effect.scoped(
      Attempt.start(host, job, isAborted).pipe(
        Effect.matchCauseEffect({
          onFailure: (cause) =>
            recordFailure(host, job, freshUsage(job), started, cause, () => {}),
          onSuccess: (attempt) =>
            attempt
              .execute(aborted)
              .pipe(
                Effect.catchCause((cause) =>
                  recordFailure(
                    host,
                    job,
                    attempt.usage,
                    attempt.started,
                    cause,
                    (reported) => attempt.settleCpu(reported),
                  ),
                ),
              ),
        }),
      ),
    );
  };

  private readonly execute = Effect.fnUntraced(function* (
    this: Attempt,
    aborted: Deferred.Deferred<never, ExecutionFailure>,
  ) {
    const { job } = this;
    const { options } = this.host;
    // Cancellation before the worker starts is always a plain cancellation.
    if (this.isAborted()) return yield* fault("permission", "cancelled");
    const result = yield* Effect.raceFirst(
      sandbox(
        {
          code: this.code,
          mode: "run",
          function: job.function,
          args: job.args,
          execution: {
            id: job.id,
            version: job.version,
            attempt: job.attempt,
          },
          wallMs: options.wallMs,
          cpuMs: this.cpuReserved,
          memoryBytes: options.memoryBytes,
        },
        (request) => this.handle(request),
      ),
      Deferred.await(aborted),
    );
    yield* this.commit(result);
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
        return yield* this.startChild(request);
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
    const { upstream, options } = this.host;
    if (this.readsInFlight >= options.maxParallelReads)
      return yield* fault("limit", "concurrent_read_limit");
    this.readsInFlight++;
    return yield* meteredRead(this.budget, upstream, this.usage, query).pipe(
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
      const workflowExceeded = this.budget.chargeOutput(size);
      return this.usage.outputBytes > options.outputBytes || workflowExceeded;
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
    this.continuation = derivedJob(job, {
      id,
      function: job.function,
      args,
      depth: job.depth,
      onComplete: job.onComplete,
      subscription: job.subscription,
    });
    return id;
  });

  private readonly startChild = Effect.fnUntraced(function* (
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
      checkFunction(this.host, job, request.function, request.onComplete),
    );
    if (bytes(request.args) > options.inputBytes)
      return yield* fault("limit", "input_too_large");
    const id = derivedId(job.id, `child:${this.children.length}`);
    this.children.push(
      derivedJob(job, {
        id,
        function: request.function,
        args: request.args,
        onComplete: request.onComplete,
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
      checkFunction(this.host, job, request.subscription.function);
      return store
        .subscriptions(job.account, job.program)
        .find((s) => s.name === request.name);
    });
    const plan = planSubscription(
      old,
      request.name,
      request.subscription,
      Date.now(),
    );
    const head = plan.needsHead
      ? (yield* this.host.upstream.events(0, 1)).headSeq
      : 0;
    this.subs.set(request.name, plan.build(head));
    return null;
  });

  /** Records a finished sandbox run; does nothing if the job is no longer running. */
  readonly commit = Effect.fnUntraced(function* (
    this: Attempt,
    result: SandboxResult,
  ) {
    const { job, usage } = this;
    usage.cpuMs = result.cpuMs;
    usage.peakMemoryBytes = result.peakMemoryBytes;
    this.unsettledCpu = result.cpuMs;
    yield* this.chargeOutput(bytes(result.value));
    yield* this.host.authorize(job.account);
    // Every check and every write, CPU settlement included, is one transaction:
    // nothing can slip between, and a refusal rolls all of it back.
    yield* this.host.store.atomically(() => {
      this.record(result);
      this.settleCpu();
    });
  });

  /** The commit's checks and writes; runs inside the commit transaction. */
  private record(result: SandboxResult): void {
    const { store, options } = this.host;
    const { job, program, state, children, subs, logs, usage } = this;
    const continuation = this.continuation;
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
    const resultingSubs = new Map<string, Omit<StoredSubscription, "revision">>(
      store.subscriptions(job.account, job.program).map((s) => [s.name, s]),
    );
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
    measureAttempt(store, completed, job, usage);
    if (!continuation) queueCompletion(this.host, completed);
  }

  /**
   * Refunds the reserved CPU the attempt did not use (or charges the overrun),
   * for `reported` or else what the sandbox reported. Runs inside the
   * transaction that records the outcome, so the two are atomic; scope release
   * calls it only when no outcome transaction settled (e.g. interruption).
   */
  private settleCpu(reported = this.unsettledCpu): void {
    if (!this.cpuReserved || reported === undefined) return;
    this.budget.settleCpu(this.cpuReserved, reported);
    this.unsettledCpu = undefined;
  }
}

/** Records the usage an attempt added on top of what the job already carried. */
function measureAttempt(
  store: Store,
  settled: Job,
  job: Job,
  usage: Usage,
): void {
  store.measure({
    ...settled,
    usage: { ...usage, outputBytes: usage.outputBytes - job.usage.outputBytes },
  });
}

/**
 * Records a failed attempt's usage and outcome in one transaction. `settleCpu`
 * runs inside it with the CPU the failure reported, if any.
 */
const recordFailure = Effect.fnUntraced(function* (
  host: AttemptHost,
  job: Job,
  usage: Usage,
  started: number,
  cause: Cause.Cause<unknown>,
  settleCpu: (reported?: number) => void,
) {
  const { store } = host;
  usage.wallMs = Date.now() - started;
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  let reported: number | undefined;
  if (error instanceof ExecutionFailure) {
    usage.peakMemoryBytes = Math.max(
      usage.peakMemoryBytes,
      error.peakMemoryBytes,
    );
    if (error.cpuMs > 0) {
      usage.cpuMs = Math.max(usage.cpuMs, error.cpuMs);
      reported = usage.cpuMs;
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
    settleCpu(reported);
    if (store.job(job.account, job.id)?.status !== "running") return;
    if (!(error instanceof ExecutionFailure))
      writeError("runtime_failure", cause, { execution: job.id });
    measureAttempt(store, job, job, usage);
    failJob(host, { ...job, usage }, detail);
  });
});
