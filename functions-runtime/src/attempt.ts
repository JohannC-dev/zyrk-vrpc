import { Cause, Deferred, Effect, Option, type Scope } from "effect";
import { Json, type Failure } from "@johannc-dev/zyrk/contracts";
import { derivedId, derivedJob, type JobPolicy } from "./jobs.js";
import { toJson } from "./json.js";
import { writeError } from "./log.js";
import { WorkflowBudget, meteredRead } from "./metering.js";
import { ExecutionFailure, bytes, fault, type Rpc } from "./protocol.js";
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
export interface AttemptServices {
  readonly policy: JobPolicy;
  readonly upstream: Upstream;
  authorize(account: string): Effect.Effect<void, ExecutionFailure>;
}

/** Everything one attempt is built from, once its program is loaded. */
interface AttemptInit extends AttemptServices {
  readonly job: Job;
  readonly isAborted: () => boolean;
  readonly program: StoredProgram;
  readonly code: string;
  /** CPU reserved against the workflow budget for the sandbox run. */
  readonly cpuReserved: number;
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
  querySteps: 0, // deprecated, removed after SDK 0.2 (0.1.x clients require it)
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

  readonly job: Job;
  private readonly host: AttemptServices;
  private readonly store: Store;
  private readonly isAborted: () => boolean;
  private readonly program: StoredProgram;
  private readonly code: string;
  private readonly state: Record<string, Json>;
  private readonly cpuReserved: number;

  private constructor(init: AttemptInit) {
    this.host = init;
    this.store = init.policy.store;
    this.job = init.job;
    this.isAborted = init.isAborted;
    this.program = init.program;
    this.code = init.code;
    this.state = structuredClone(init.program.state);
    this.cpuReserved = init.cpuReserved;
    this.usage = freshUsage(init.job);
    this.budget = new WorkflowBudget(this.store, init.policy.options, init.job);
  }

  private get options() {
    return this.host.policy.options;
  }

  /**
   * Admits the attempt against the workflow budget, reserves its CPU and loads
   * its program. The reservation is the scoped resource: closing the scope
   * refunds the CPU the attempt did not use (or charges the overrun). A
   * missing program keeps the attempt charge, with nothing to refund.
   */
  private static readonly start = (
    services: AttemptServices,
    job: Job,
    isAborted: () => boolean,
  ): Effect.Effect<Attempt, Refusal, Scope.Scope> =>
    Effect.acquireRelease(
      Effect.gen(function* () {
        const { store, options } = services.policy;
        const loaded = yield* store.atomically(() => {
          const cpuReserved = WorkflowBudget.admit(store, options, job);
          const program = store.program(job.account, job.program);
          if (!program) return undefined;
          const { code } = store.version(job.account, job.program, job.version);
          return { cpuReserved, program, code };
        });
        if (!loaded) return yield* fault("program", "program_not_found");
        return new Attempt({ ...services, job, isAborted, ...loaded });
      }),
      (attempt) =>
        attempt.store.atomically(() => attempt.settleCpu()).pipe(Effect.ignore),
    );

  /** Runs one attempt to its recorded outcome: sandbox, commit, or failure. */
  static readonly run = ({
    job,
    aborted,
    ...services
  }: AttemptServices & {
    job: Job;
    aborted: Deferred.Deferred<never, ExecutionFailure>;
  }): Effect.Effect<void, Refusal> => {
    const isAborted = () => Deferred.isDoneUnsafe(aborted);
    const started = Date.now();
    return Effect.scoped(
      Attempt.start(services, job, isAborted).pipe(
        Effect.matchCauseEffect({
          onFailure: (cause) =>
            recordStartFailure(services.policy, job, started, cause),
          onSuccess: (attempt) =>
            attempt
              .execute(aborted)
              .pipe(Effect.catchCause((cause) => attempt.fail(cause))),
        }),
      ),
    );
  };

  private readonly execute = Effect.fnUntraced(function* (
    this: Attempt,
    aborted: Deferred.Deferred<never, ExecutionFailure>,
  ) {
    const { job } = this;
    const { options } = this;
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
    const { upstream } = this.host;
    if (this.readsInFlight >= this.options.maxParallelReads)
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
    if (bytes(this.state) > this.options.stateBytes)
      return yield* fault("limit", "state_too_large");
    return null;
  });

  private readonly chargeOutput = Effect.fnUntraced(function* (
    this: Attempt,
    size: number,
  ) {
    const { store, options } = this;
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
    yield* this.chargeOutput(bytes(value) + this.options.emitOverheadBytes);
    const { store } = this;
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
    if (bytes(args) > this.options.inputBytes)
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
    const { options } = this;
    if (
      this.children.length >= options.maxChildren ||
      job.depth >= options.maxDepth
    )
      return yield* fault("limit", "child_execution_limit");
    yield* this.store.atomically(() =>
      this.host.policy.checkFunction(job, request.function, request.onComplete),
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
    const child = yield* this.store.atomically(() =>
      this.store.job(this.job.account, id),
    );
    if (!child) return yield* fault("program", "execution_not_found");
    return toJson(child);
  });

  private readonly subscribe = Effect.fnUntraced(function* (
    this: Attempt,
    request: Extract<Rpc, { op: "subscribe" }>,
  ) {
    const { job } = this;
    const { store } = this;
    const old = yield* store.atomically(() => {
      this.host.policy.checkFunction(job, request.subscription.function);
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
    yield* this.store.atomically(() => {
      this.record(result);
      this.settleCpu();
    });
  });

  /** The commit's checks and writes; runs inside the commit transaction. */
  private record(result: SandboxResult): void {
    const { store, options } = this;
    const { policy } = this.host;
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
    policy.checkQueue(children.length + (continuation ? 1 : 0));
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
    if (!continuation) policy.queueCompletion(completed);
  }

  /**
   * Records the failed execution: its usage, the CPU the failure reported
   * (settled against the reservation) and its outcome, in one transaction.
   */
  readonly fail = (cause: Cause.Cause<unknown>): Effect.Effect<void, Refusal> =>
    Effect.suspend(() => {
      const failure = failureDetail(cause);
      if (absorbUsage(this.usage, this.started, failure.error))
        this.unsettledCpu = this.usage.cpuMs;
      return this.store.atomically(() => {
        this.settleCpu();
        failRunning(this.host.policy, this.job, this.usage, cause, failure);
      });
    });

  /**
   * Refunds the reserved CPU the attempt did not use (or charges the overrun)
   * for what the sandbox or its failure reported. Runs inside the transaction
   * that records the outcome, so the two are atomic; scope release calls it
   * only when no outcome transaction settled (e.g. interruption).
   */
  private settleCpu(): void {
    if (!this.cpuReserved || this.unsettledCpu === undefined) return;
    this.budget.settleCpu(this.cpuReserved, this.unsettledCpu);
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

interface FailureDetail {
  /** The typed failure, if the cause carried one. */
  readonly error: ExecutionFailure | undefined;
  readonly detail: Failure;
}

/** The recorded failure for `cause`; anything untyped is an opaque runtime failure. */
function failureDetail(cause: Cause.Cause<unknown>): FailureDetail {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  return error instanceof ExecutionFailure
    ? { error, detail: error.detail }
    : {
        error: undefined,
        detail: {
          kind: "infrastructure",
          code: "runtime_failure",
          message: "Runtime failure; see operator logs",
        },
      };
}

/** Folds what a failure reported into `usage`; yields whether it reported CPU. */
function absorbUsage(
  usage: Usage,
  started: number,
  error: ExecutionFailure | undefined,
): boolean {
  usage.wallMs = Date.now() - started;
  if (!error) return false;
  usage.peakMemoryBytes = Math.max(
    usage.peakMemoryBytes,
    error.peakMemoryBytes,
  );
  if (error.cpuMs <= 0) return false;
  usage.cpuMs = Math.max(usage.cpuMs, error.cpuMs);
  return true;
}

/** Transaction body: records the failure unless the job is no longer running. */
function failRunning(
  policy: JobPolicy,
  job: Job,
  usage: Usage,
  cause: Cause.Cause<unknown>,
  { error, detail }: FailureDetail,
): void {
  const { store } = policy;
  if (store.job(job.account, job.id)?.status !== "running") return;
  if (!error) writeError("runtime_failure", cause, { execution: job.id });
  measureAttempt(store, job, job, usage);
  policy.failJob({ ...job, usage }, detail);
}

/** Records an attempt that failed before it started (admission or program load). */
function recordStartFailure(
  policy: JobPolicy,
  job: Job,
  started: number,
  cause: Cause.Cause<unknown>,
): Effect.Effect<void, Refusal> {
  return Effect.suspend(() => {
    const failure = failureDetail(cause);
    const usage = freshUsage(job);
    absorbUsage(usage, started, failure.error);
    return policy.store.atomically(() =>
      failRunning(policy, job, usage, cause, failure),
    );
  });
}
