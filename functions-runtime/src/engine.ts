import { createHash, randomUUID } from "node:crypto";
import {
  Cause,
  Context,
  Deferred,
  Effect,
  Layer,
  Option,
  Schema,
} from "effect";
import { sandbox } from "./sandbox.js";
import {
  Store,
  StoreService,
  queuedJob,
  step,
  type Job,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";
import { Json, Name, type Failure } from "@johannc-dev/zyrk/contracts";
import { toJson } from "./json.js";
import { logError, writeError } from "./log.js";
import {
  ExecutionFailure,
  Launch,
  Manifest,
  bytes,
  decodeInput,
  decodeInputEffect,
  fault,
  limits,
  type Limits,
  type Rpc,
} from "./protocol.js";
import { UpstreamService, type Upstream } from "./upstream.js";
import {
  checkFunction,
  checkManifest,
  checkQueue,
  derivedId,
  failJob,
  perAccount,
  queueCompletion,
  startCursor,
} from "./jobs.js";
import { meteredRead } from "./metering.js";

const decodeName = decodeInputEffect(Name, "program name");
const decodeManifest = decodeInputEffect(Manifest, "manifest");
const decodeMigrated = decodeInputEffect(
  Schema.Record(Name, Json),
  "migrated state",
);
const sameState = Schema.toEquivalence(Schema.Record(Name, Json));
const decodeLaunch = decodeInput(Launch, "launch");

/** Runs a synchronous check that throws a typed refusal, as an Effect failure. */
const refuse = (check: () => void): Effect.Effect<void, ExecutionFailure> =>
  Effect.try({
    try: check,
    catch: (error) => {
      if (error instanceof ExecutionFailure) return error;
      throw error;
    },
  });

/** Usage an attempt added on top of what the job already carried. */
const measureUsage = (
  store: Store,
  job: Job,
  usage: Usage,
  settled: Job = job,
): void => {
  store.measure({
    ...settled,
    usage: {
      ...usage,
      outputBytes: usage.outputBytes - job.usage.outputBytes,
    },
  });
};

/** A running attempt; `abort` fails it with `reason` (default: cancelled). */
export interface ActiveExecution {
  job: Job;
  abort(reason?: ExecutionFailure): void;
  /** Completes once the attempt has been recorded. */
  done: Deferred.Deferred<void>;
}

/** An attempt's running usage tally. */
type Usage = { -readonly [K in keyof Job["usage"]]: Job["usage"][K] };

/** CPU reserved against a workflow budget, and what the attempt reported using. */
interface CpuBudget {
  reserved: number;
  reported: number | undefined;
}

/** Everything the deployment transaction writes, decided before it begins. */
interface Deployment {
  account: string;
  name: string;
  code: string;
  force: boolean;
  version: string;
  description: Manifest;
  previous: StoredProgram | undefined;
  current: StoredProgram | undefined;
  migrated: Record<string, Json> | undefined;
  head: number;
}

/**
 * Owns scheduling and execution. Database mutations stay synchronous (one
 * SQLite transaction never spans an await); everything that waits — guest
 * processes, upstream calls — is an Effect.
 */
export class Engine {
  readonly active = new Map<string, ActiveExecution>();
  private readonly deploying = new Set<string>();
  private stopping = false;
  private lastAccount = "";
  constructor(
    readonly store: Store,
    readonly upstream: Upstream,
    readonly options: Limits = { ...limits },
  ) {}
  /** Fails or retries attempts a previous process left running. */
  private recover(): void {
    for (const job of this.store.activeJobs())
      if (job.status === "running")
        this.store.transaction(() => {
          failJob(this, job, {
            kind: "infrastructure",
            code: "service_restarted",
            message: "Execution process was interrupted",
          });
        });
  }
  private key(account: string, program: string): string {
    return JSON.stringify([account, program]);
  }
  /**
   * The Effect facade over the synchronous core, and the one place the
   * sync/Effect boundary is drawn. Each entry is a single synchronous step, so
   * a SQLite transaction inside it never spans an await. Typed refusals
   * (ExecutionFailure, StoreError, InvalidRequest) land in the error channel;
   * anything else is a defect. Effect code calls these instead of the sync
   * methods, so a refusal cannot silently become a defect.
   */
  readonly fx = {
    program: step((account: string, name: string) =>
      this.store.program(account, name),
    ),
    programs: step((account: string) => this.store.programs(account)),
    /** The manifest and subscriptions of `program`'s current version, read together. */
    describe: step((program: StoredProgram) => ({
      manifest: this.store.version(
        program.account,
        program.name,
        program.version,
      ).manifest,
      subscriptions: this.store.subscriptions(program.account, program.name),
    })),
    setPaused: step((program: StoredProgram, paused: boolean) => {
      this.store.putProgram({ ...program, paused });
    }),
    jobs: step((account: string, program: string) =>
      this.store.jobs(account, program),
    ),
    /** An execution, after expiring whatever is past its TTL. */
    execution: step((account: string, id: string) => {
      this.store.expire();
      return this.store.job(account, id);
    }),
    stream: step((account: string, after?: number) =>
      this.store.stream(account, after),
    ),
    measurements: step((account: string) => this.store.measurements(account)),
    launch: step(
      (account: string, program: string, input: unknown, token: string) =>
        this.launch(account, program, input, token),
    ),
    cancel: step((account: string, id: string) => {
      this.cancel(account, id);
    }),
    acknowledge: step((account: string, id: string) => {
      this.acknowledge(account, id);
    }),
    commitEvents: step(
      (
        program: StoredProgram,
        sub: StoredSubscription,
        progress: Pick<StoredSubscription, "cursor" | "nextAt" | "instance">,
        events: Json[],
      ) => {
        this.commitEvents(program, sub, progress, events);
      },
    ),
    expire: step(() => {
      this.store.expire();
    }),
    /** Every unfinished execution of one program. */
    programJobs: step((account: string, program: string) =>
      this.store.programActiveJobs(account, program),
    ),
    /** Queued executions whose start time has come. */
    dueJobs: step(() => this.store.dueJobs()),
    claimJob: step((account: string, id: string) =>
      this.store.claimJob(account, id),
    ),
    checkQueue: step((extra: number) => {
      checkQueue(this, extra);
    }),
    install: step((deployment: Deployment) => {
      this.install(deployment);
    }),
    recordFailure: step(
      (
        job: Job,
        cause: Cause.Cause<unknown>,
        started: number,
        usage: Usage,
        cpu: CpuBudget,
      ) => {
        this.recordFailure(job, cause, started, usage, cpu);
      },
    ),
    settleCpu: step((job: Job, cpu: CpuBudget) => {
      if (cpu.reserved && cpu.reported !== undefined)
        this.store.chargeWorkflow(job, { cpu: cpu.reported - cpu.reserved });
    }),
  };
  /** Builds an engine, recovering interrupted executions; refusals are typed. */
  static readonly make = step((store: Store, upstream: Upstream) => {
    const engine = new Engine(store, upstream);
    engine.recover();
    return engine;
  });
  /**
   * Whether a deployment of the program is running. Deploying programs accept
   * no launches, pauses or event deliveries: this is the one place that rule is read.
   */
  isDeploying(account: string, program: string): boolean {
    return this.deploying.has(this.key(account, program));
  }
  /** Whether another execution or deployment fits under the concurrency limit. */
  private hasCapacity(): boolean {
    return this.active.size + this.deploying.size < this.options.concurrency;
  }
  /** Whether the program has no running attempt and no deployment in flight. */
  private isIdle(account: string, program: string): boolean {
    return (
      !this.active.has(this.key(account, program)) &&
      !this.isDeploying(account, program)
    );
  }
  /** Whether a job of this program may start right now. */
  private canStart(account: string, program: string): boolean {
    return (
      !this.stopping && this.isIdle(account, program) && this.hasCapacity()
    );
  }
  readonly authorize = Effect.fnUntraced(function* (
    this: Engine,
    account: string,
  ) {
    if (!(yield* this.upstream.allowed(account)))
      return yield* fault("permission", "functions_disabled");
  });
  readonly deploy = Effect.fnUntraced(function* (
    this: Engine,
    account: string,
    programName: string,
    code: string,
    force = false,
  ) {
    yield* decodeName(programName);
    if (Buffer.byteLength(code) > this.options.bundleBytes)
      return yield* fault("limit", "bundle_too_large");
    yield* this.authorize(account);
    const key = this.key(account, programName);
    if (this.deploying.has(key))
      return yield* fault("program", "deployment_in_progress");
    if (!this.hasCapacity()) return yield* fault("limit", "service_capacity");
    this.deploying.add(key);
    return yield* this.activate(account, programName, code, force).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          this.deploying.delete(key);
        }),
      ),
    );
  });
  private activate = Effect.fnUntraced(function* (
    this: Engine,
    account: string,
    programName: string,
    code: string,
    force: boolean,
  ) {
    const key = this.key(account, programName);
    const version = createHash("sha256").update(code).digest("hex");
    const checked = yield* sandbox(
      {
        code,
        mode: "validate",
        function: "",
        args: null,
        execution: { id: "validation", version, attempt: 1 },
      },
      () => Effect.succeed(null),
    );
    const description = yield* decodeManifest(checked.value);
    const previous = yield* this.fx.program(account, programName);
    const incompatible =
      previous && previous.stateVersion !== description.stateVersion;
    if (incompatible && !description.migration)
      return yield* fault("program", "migration_required");
    const oldJobs = yield* this.fx.programJobs(account, programName);
    if (incompatible && oldJobs.length && !force)
      return yield* fault(
        "program",
        "migration_requires_idle_program",
        "Wait for existing executions or force this deployment",
      );
    // Validate the migration against a snapshot before cancelling old jobs.
    let migrated: Record<string, Json> | undefined;
    if (incompatible && description.migration) {
      const result = yield* sandbox(
        {
          code,
          mode: "run",
          function: description.migration,
          args: {
            from: previous.stateVersion,
            to: description.stateVersion,
            state: previous.state,
          },
          execution: { id: "migration", version, attempt: 1 },
          wallMs: this.options.validationMs,
        },
        () => Effect.fail(fault("program", "migration_must_be_pure")),
      );
      migrated = yield* decodeMigrated(result.value);
      if (bytes(migrated) > this.options.stateBytes)
        return yield* fault("limit", "state_too_large");
    }
    yield* this.authorize(account);
    const head = (yield* this.upstream.events(0, 1)).headSeq;
    // A migration is rejected if the snapshot changed while it was being checked.
    const current = yield* this.fx.program(account, programName);
    if (
      migrated &&
      !(current && previous
        ? sameState(current.state, previous.state)
        : current === previous)
    )
      return yield* fault("program", "state_changed_during_migration");
    yield* this.fx.install({
      account,
      name: programName,
      code,
      force,
      version,
      description,
      previous,
      current,
      migrated,
      head,
    });
    if (force) {
      const running = this.active.get(key);
      if (running) {
        running.abort();
        yield* Deferred.await(running.done);
      }
    }
    return { version, manifest: toJson(description) };
  });
  /** The deployment transaction: all of it commits, or none of it does. */
  private install(deployment: Deployment): void {
    const { account, code, force, version, description } = deployment;
    const { previous, current, migrated, head } = deployment;
    const programName = deployment.name;
    this.store.transaction(() => {
      if (
        !current &&
        this.store.programs(account).length >= this.options.maxPrograms
      )
        throw fault("limit", "program_count_limit");
      this.store.pruneVersions(account, programName);
      if (
        this.store.codeBytes(account) + Buffer.byteLength(code) >
        this.options.maxStoredCodeBytes
      )
        throw fault("limit", "stored_code_limit");
      if (force)
        for (const job of this.store.programActiveJobs(account, programName))
          this.store.cancelJob(account, job.id);
      this.store.putVersion(account, programName, version, code, description);
      this.store.putProgram({
        account,
        name: programName,
        version,
        stateVersion: description.stateVersion,
        state: migrated ?? current?.state ?? {},
        paused: false,
      });
      const existing = this.store.subscriptions(account, programName);
      const priorStatic = previous
        ? this.store.version(account, programName, previous.version).manifest
            .subscriptions
        : {};
      for (const oldName of Object.keys(priorStatic))
        if (!Object.hasOwn(description.subscriptions, oldName))
          this.store.removeSubscription(account, programName, oldName);
      for (const old of existing)
        if (!description.functions.includes(old.function))
          this.store.putSubscription(account, programName, {
            ...old,
            paused: true,
          });
      for (const [subName, sub] of Object.entries(description.subscriptions)) {
        const old = existing.find((s) => s.name === subName);
        this.store.putSubscription(account, programName, {
          ...sub,
          ...(startCursor(old, sub.trigger) ?? {
            cursor: head,
            instance: null,
          }),
          name: subName,
          nextAt: old?.nextAt ?? Date.now(),
          paused: false,
        });
      }
    });
  }
  launch(
    account: string,
    programName: string,
    input: unknown,
    token: string,
  ): Job {
    const request = decodeLaunch(input);
    if (bytes(request) > this.options.inputBytes)
      throw fault("limit", "input_too_large");
    if (this.isDeploying(account, programName))
      throw fault("program", "deployment_in_progress");
    const previous = this.store.request(account, programName, token);
    if (previous) {
      const job = this.store.job(account, previous);
      if (job) return job;
      throw fault("program", "request_expired");
    }
    const program = this.store.program(account, programName);
    if (!program) throw fault("program", "program_not_found");
    checkFunction(this, program, request.function, request.onComplete);
    checkQueue(this, 1);
    const job = queuedJob({
      account,
      program: programName,
      version: program.version,
      ...request,
    });
    this.store.transaction(() => {
      this.store.putJob(job);
      this.store.remember(account, programName, token, job.id);
    });
    return job;
  }
  cancel(account: string, id: string): void {
    const job = this.store.cancelJob(account, id);
    if (!job) return;
    const active = this.active.get(this.key(account, job.program));
    if (active?.job.id === job.id) active.abort();
  }
  acknowledge(account: string, id: string): void {
    const job = this.store.job(account, id);
    if (!job) throw fault("program", "execution_not_found");
    if (job.status === "continued")
      this.acknowledge(account, job.nextExecutionId);
    else if (job.status === "acknowledged" || job.status === "expired") return;
    else if (job.status !== "succeeded" && job.status !== "failed")
      throw fault("program", "execution_not_finished");
    this.store.putJob({
      ...job,
      status: "acknowledged",
      args: null,
      logs: [],
      endedAt: job.endedAt,
    });
  }
  /** One scheduling round: expiry, revocation, then fair round-robin starts. */
  readonly tick = Effect.fnUntraced(function* (this: Engine) {
    if (this.stopping) return;
    yield* this.fx.expire();
    const authorizedOnce = perAccount((account) => this.authorize(account));
    for (const [key, entry] of this.active) {
      const authorized = yield* Effect.exit(authorizedOnce(entry.job.account));
      if (authorized._tag === "Failure") {
        const error = Option.getOrUndefined(
          Cause.findErrorOption(authorized.cause),
        );
        entry.abort(error instanceof ExecutionFailure ? error : undefined);
      }
      if (this.stopping) return;
      const program = yield* this.fx.program(
        entry.job.account,
        entry.job.program,
      );
      if (!program) this.active.get(key)?.abort();
    }
    // Lookup failures count as "not allowed" here, unlike revocation above.
    const allowed = perAccount((account) =>
      this.upstream
        .allowed(account)
        .pipe(Effect.catchCause(() => Effect.succeed(false))),
    );
    const queues = new Map<string, Job[]>();
    for (const job of yield* this.fx.dueJobs()) {
      const queue = queues.get(job.account);
      if (queue) queue.push(job);
      else queues.set(job.account, [job]);
    }
    const owners = [...queues.keys()].sort();
    while (owners.length && this.hasCapacity() && !this.stopping) {
      // Next account after the last served, wrapping around.
      const next = owners.findIndex((account) => account > this.lastAccount);
      const at = next === -1 ? 0 : next;
      const owner = owners[at]!;
      const queue = queues.get(owner)!;
      // Starting a job only ever makes its program's other jobs ineligible.
      const index = queue.findIndex((job) =>
        this.isIdle(job.account, job.program),
      );
      if (index === -1) {
        owners.splice(at, 1);
        continue;
      }
      this.lastAccount = owner;
      const [job] = queue.splice(index, 1);
      if (!queue.length) owners.splice(at, 1);
      if (!(yield* allowed(owner))) continue;
      yield* this.startJob(owner, job!.id, job!.program);
    }
  });
  private startJob = Effect.fnUntraced(function* (
    this: Engine,
    account: string,
    id: string,
    program: string,
  ) {
    const key = this.key(account, program);
    // Re-checked: the permission lookup above may have yielded.
    if (!this.canStart(account, program)) return;
    const running = yield* this.fx.claimJob(account, id);
    if (!running) return;
    const aborted = Deferred.makeUnsafe<never, ExecutionFailure>();
    const done = Deferred.makeUnsafe<void>();
    this.active.set(key, {
      job: running,
      abort: (reason) =>
        Deferred.doneUnsafe(
          aborted,
          Effect.fail(reason ?? fault("permission", "cancelled")),
        ),
      done,
    });
    yield* Effect.forkDetach(
      this.execute(running, aborted).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            this.active.delete(key);
            Deferred.doneUnsafe(done, Effect.void);
          }),
        ),
      ),
    );
  });
  /** Runs one attempt and records its outcome; never fails. */
  private execute = Effect.fnUntraced(function* (
    this: Engine,
    job: Job,
    aborted: Deferred.Deferred<never, ExecutionFailure>,
  ) {
    const started = Date.now();
    const cpu: CpuBudget = { reserved: 0, reported: undefined };
    const usage = {
      cpuMs: 0,
      wallMs: 0,
      readBytes: 0,
      outputBytes: job.usage.outputBytes,
      rpcCalls: 0,
      peakMemoryBytes: 0,
      querySteps: 0,
    };
    const isAborted = () => Deferred.isDoneUnsafe(aborted);
    const run = Effect.gen({ self: this }, function* () {
      const prior = this.store.workflowUsage(job.workflow);
      if (
        prior.attempts >= this.options.maxWorkflowAttempts ||
        prior.reads >= this.options.maxWorkflowReadBytes ||
        prior.querySteps >= this.options.maxWorkflowQuerySteps ||
        prior.cpu >= this.options.maxWorkflowCpuMs
      )
        return yield* fault("limit", "workflow_budget_exhausted");
      cpu.reserved = Math.min(
        this.options.cpuMs,
        this.options.maxWorkflowCpuMs - prior.cpu,
      );
      this.store.chargeWorkflow(job, { attempts: 1, cpu: cpu.reserved });
      const program = this.store.program(job.account, job.program);
      if (!program) return yield* fault("program", "program_not_found");
      const state: Record<string, Json> = structuredClone(program.state);
      const children: Job[] = [];
      let continuation: Job | undefined;
      let readsInFlight = 0;
      const subs = new Map<
        string,
        Omit<StoredSubscription, "revision"> | null
      >();
      const logs: Json[] = [];
      const version = this.store.version(job.account, job.program, job.version);
      const chargeOutput = (size: number) =>
        Effect.suspend(() => {
          usage.outputBytes += size;
          this.store.chargeWorkflow(job, { outputs: size });
          return usage.outputBytes > this.options.outputBytes ||
            this.store.workflowUsage(job.workflow).outputs >
              this.options.outputBytes
            ? Effect.fail(fault("limit", "output_limit"))
            : Effect.void;
        });
      const handle = Effect.fnUntraced(function* (
        this: Engine,
        request: Rpc,
      ): Effect.fn.Return<Json, ExecutionFailure> {
        if (isAborted()) return yield* fault("permission", "cancelled");
        usage.rpcCalls++;
        switch (request.op) {
          case "data": {
            if (readsInFlight >= this.options.maxParallelReads)
              return yield* fault("limit", "concurrent_read_limit");
            if (
              this.store.workflowUsage(job.workflow).reads >=
              this.options.maxWorkflowReadBytes
            )
              return yield* fault("limit", "workflow_read_limit");
            readsInFlight++;
            return yield* meteredRead(this, job, usage, request.query).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  readsInFlight--;
                }),
              ),
            );
          }
          case "stateGet":
            return Object.hasOwn(state, request.key)
              ? (state[request.key] ?? null)
              : null;
          case "stateSet":
            state[request.key] = request.value;
            if (bytes(state) > this.options.stateBytes)
              return yield* fault("limit", "state_too_large");
            return null;
          case "stateDelete":
            delete state[request.key];
            return null;
          case "log":
            yield* chargeOutput(bytes(request.value) + 1);
            logs.push(request.value);
            return null;
          case "emit":
            yield* chargeOutput(
              bytes(request.value) + this.options.emitOverheadBytes,
            );
            this.store.transaction(() => {
              this.store.putJob({ ...job, usage: { ...usage } });
              this.store.emit(job, "emitted", request.value);
            });
            return null;
          case "continue": {
            if (continuation)
              return yield* fault("program", "continuation_already_requested");
            if (bytes(request.args) > this.options.inputBytes)
              return yield* fault("limit", "continuation_state_too_large");
            const id = derivedId(job.id, "continue");
            continuation = queuedJob({
              id,
              account: job.account,
              program: job.program,
              version: job.version,
              workflow: job.workflow,
              function: job.function,
              args: request.args,
              depth: job.depth,
              onComplete: job.onComplete,
              parent: job.id,
              subscription: job.subscription,
            });
            return id;
          }
          case "start": {
            if (
              children.length >= this.options.maxChildren ||
              job.depth >= this.options.maxDepth
            )
              return yield* fault("limit", "child_execution_limit");
            yield* refuse(() =>
              checkManifest(
                version.manifest,
                request.function,
                request.onComplete,
              ),
            );
            if (bytes(request.args) > this.options.inputBytes)
              return yield* fault("limit", "input_too_large");
            const id = derivedId(job.id, `child:${children.length}`);
            children.push(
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
          }
          case "result": {
            const child = this.store.job(job.account, request.id);
            if (!child) return yield* fault("program", "execution_not_found");
            return toJson(child);
          }
          case "subscribe": {
            yield* refuse(() =>
              checkManifest(version.manifest, request.subscription.function),
            );
            const old = this.store
              .subscriptions(job.account, job.program)
              .find((s) => s.name === request.name);
            const trigger = request.subscription.trigger;
            const start = startCursor(old, trigger) ?? {
              cursor: (yield* this.upstream.events(0, 1)).headSeq,
              instance: null,
            };
            subs.set(request.name, {
              ...request.subscription,
              ...start,
              name: request.name,
              nextAt: Date.now(),
              paused: false,
            });
            return null;
          }
          case "unsubscribe":
            subs.set(request.name, null);
            return null;
        }
      });
      // Cancellation before the worker starts is always a plain cancellation.
      if (isAborted()) return yield* fault("permission", "cancelled");
      const result = yield* Effect.raceFirst(
        sandbox(
          {
            code: version.code,
            mode: "run",
            function: job.function,
            args: job.args,
            execution: {
              id: job.id,
              version: job.version,
              attempt: job.attempt,
            },
            wallMs: this.options.wallMs,
            cpuMs: cpu.reserved,
            memoryBytes: this.options.memoryBytes,
          },
          (request) => handle.call(this, request),
        ),
        Deferred.await(aborted),
      );
      usage.cpuMs = result.cpuMs;
      usage.peakMemoryBytes = result.peakMemoryBytes;
      cpu.reported = result.cpuMs;
      yield* chargeOutput(bytes(result.value));
      yield* this.authorize(job.account);
      if (
        isAborted() ||
        this.store.job(job.account, job.id)?.status !== "running"
      )
        return;
      const current = this.store.program(job.account, job.program);
      if (!current || current.stateVersion !== program.stateVersion)
        return yield* fault("program", "state_version_changed");
      if (subs.size && current.version !== job.version)
        return yield* fault("program", "subscription_version_changed");
      const resultingSubs = new Map<
        string,
        Omit<StoredSubscription, "revision">
      >(
        this.store
          .subscriptions(job.account, job.program)
          .map((s) => [s.name, s]),
      );
      for (const [key, sub] of subs) {
        if (sub) resultingSubs.set(key, sub);
        else resultingSubs.delete(key);
      }
      if (resultingSubs.size > this.options.maxSubscriptions)
        return yield* fault("limit", "subscription_limit");
      yield* this.fx.checkQueue(children.length + (continuation ? 1 : 0));
      usage.wallMs = Date.now() - started;
      const completed: Job = continuation
        ? {
            ...job,
            status: "continued",
            args: null,
            logs,
            usage,
            endedAt: Date.now(),
            expiresAt: Date.now() + this.options.resultTtlMs,
            nextExecutionId: continuation.id,
          }
        : {
            ...job,
            status: "succeeded",
            args: null,
            result: result.value,
            logs,
            usage,
            endedAt: Date.now(),
            expiresAt: Date.now() + this.options.resultTtlMs,
          };
      this.store.transaction(() => {
        this.store.putProgram({ ...current, state });
        for (const [key, sub] of subs) {
          if (sub) this.store.putSubscription(job.account, job.program, sub);
          else this.store.removeSubscription(job.account, job.program, key);
        }
        for (const child of children) this.store.putJob(child);
        if (continuation) this.store.putJob(continuation);
        this.store.putJob(completed);
        measureUsage(this.store, job, usage, completed);
        if (!continuation) queueCompletion(this, completed);
      });
    });
    const record = (cause: Cause.Cause<unknown>) =>
      this.fx.recordFailure(job, cause, started, usage, cpu);
    yield* run.pipe(
      Effect.catchCause(record),
      Effect.ensuring(this.fx.settleCpu(job, cpu).pipe(Effect.ignore)),
      Effect.catchCause((cause) =>
        logError("execution_record_error", cause, { execution: job.id }),
      ),
    );
  });
  /** Records a failed attempt's usage and outcome in one transaction. */
  private recordFailure(
    job: Job,
    cause: Cause.Cause<unknown>,
    started: number,
    usage: Usage,
    cpu: CpuBudget,
  ): void {
    usage.wallMs = Date.now() - started;
    const error = Option.getOrUndefined(Cause.findErrorOption(cause));
    if (error instanceof ExecutionFailure) {
      usage.peakMemoryBytes = Math.max(
        usage.peakMemoryBytes,
        error.peakMemoryBytes,
      );
      if (error.cpuMs > 0) {
        usage.cpuMs = Math.max(usage.cpuMs, error.cpuMs);
        cpu.reported = usage.cpuMs;
      }
    }
    if (this.store.job(job.account, job.id)?.status !== "running") return;
    const detail: Failure =
      error instanceof ExecutionFailure
        ? error.detail
        : {
            kind: "infrastructure",
            code: "runtime_failure",
            message: "Runtime failure; see operator logs",
          };
    if (!(error instanceof ExecutionFailure))
      writeError("runtime_failure", cause, { execution: job.id });
    this.store.transaction(() => {
      measureUsage(this.store, job, usage);
      failJob(this, { ...job, usage }, detail);
    });
  }
  commitEvents(
    program: StoredProgram,
    sub: StoredSubscription,
    progress: Pick<StoredSubscription, "cursor" | "nextAt" | "instance">,
    events: Json[],
  ): void {
    // A deployment may have started while the caller was polling.
    if (this.isDeploying(program.account, program.name)) return;
    this.store.transaction(() => {
      const current = this.store.program(program.account, program.name);
      if (!current || current.paused || current.version !== program.version)
        return;
      if (
        !this.store.advanceSubscription(
          program.account,
          program.name,
          sub,
          progress,
        )
      )
        return;
      if (!events.length) return;
      checkQueue(this, 1);
      this.store.putJob(
        queuedJob({
          id: randomUUID(),
          account: program.account,
          program: program.name,
          version: program.version,
          function: sub.function,
          args: { kind: "events", subscription: sub.name, events },
          subscription: sub.name,
        }),
      );
    });
  }
  /** Stops scheduling and waits for every running attempt to be recorded. */
  readonly stop = Effect.fnUntraced(function* (this: Engine) {
    this.stopping = true;
    const running = [...this.active.values()];
    for (const entry of running)
      entry.abort(fault("infrastructure", "service_stopping"));
    yield* Effect.all(
      running.map((e) => Deferred.await(e.done)),
      { discard: true },
    );
  });
}

export class EngineService extends Context.Service<EngineService, Engine>()(
  "functions-runtime/Engine",
) {
  /** Recovers interrupted attempts on startup; stops gracefully on release. */
  static readonly layer = Layer.effect(
    EngineService,
    Effect.gen(function* () {
      const store = yield* StoreService;
      const upstream = yield* UpstreamService;
      return yield* Effect.acquireRelease(
        Engine.make(store, upstream),
        (engine) => engine.stop(),
      );
    }),
  );
}
