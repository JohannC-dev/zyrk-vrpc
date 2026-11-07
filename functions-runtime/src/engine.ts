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
import { Json, Name } from "@johannc-dev/zyrk/contracts";
import { toJson } from "./json.js";
import { logError } from "./log.js";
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
} from "./protocol.js";
import { UpstreamService, type Upstream } from "./upstream.js";
import { checkFunction, checkQueue, failJob, startCursor } from "./jobs.js";
import { Attempt } from "./attempt.js";

const decodeName = decodeInputEffect(Name, "program name");
const decodeManifest = decodeInputEffect(Manifest, "manifest");
const decodeMigrated = decodeInputEffect(
  Schema.Record(Name, Json),
  "migrated state",
);
const decodeLaunch = decodeInput(Launch, "launch");

/** A running attempt; `abort` fails it with `reason` (default: cancelled). */
export interface ActiveExecution {
  job: Job;
  abort(reason?: ExecutionFailure): void;
  /** Settles once the attempt has been recorded. */
  done: Promise<void>;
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
  ) {
    for (const job of store.activeJobs())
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
      this.store
        .activeJobs()
        .filter((j) => j.account === account && j.program === program),
    ),
    /** Queued executions whose start time has come. */
    dueJobs: step(() =>
      this.store
        .activeJobs()
        .filter(
          (job) => job.status === "queued" && job.availableAt <= Date.now(),
        ),
    ),
    claimJob: step((account: string, id: string) =>
      this.store.claimJob(account, id),
    ),
    checkQueue: step((extra: number) => {
      checkQueue(this, extra);
    }),
    install: step((deployment: Deployment) => {
      this.install(deployment);
    }),
  };
  /** Builds an engine, recovering interrupted executions; refusals are typed. */
  static readonly make = step(
    (store: Store, upstream: Upstream) => new Engine(store, upstream),
  );
  /**
   * Whether a deployment of the program is running. Deploying programs accept
   * no launches, pauses or event deliveries: this is the one place that rule is read.
   */
  isDeploying(account: string, program: string): boolean {
    return this.deploying.has(this.key(account, program));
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
    if (this.deploying.size + this.active.size >= this.options.concurrency)
      return yield* fault("limit", "service_capacity");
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
      JSON.stringify(current?.state) !== JSON.stringify(previous?.state)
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
        yield* Effect.promise(() => running.done);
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
      if (!current && this.store.programs(account).length >= 32)
        throw fault("limit", "program_count_limit");
      this.store.pruneVersions(account, programName);
      if (
        this.store.codeBytes(account) + Buffer.byteLength(code) >
        32 * 1024 * 1024
      )
        throw fault("limit", "stored_code_limit");
      if (force)
        for (const job of this.store.activeJobs())
          if (job.account === account && job.program === programName)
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
    if (job.status === "continued") {
      this.acknowledge(account, job.nextExecutionId);
      this.store.putJob({
        ...job,
        status: "acknowledged",
        args: null,
        logs: [],
        endedAt: job.endedAt,
      });
      return;
    }
    if (job.status === "acknowledged" || job.status === "expired") return;
    if (job.status !== "succeeded" && job.status !== "failed")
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
    for (const [key, entry] of this.active) {
      const authorized = yield* Effect.exit(this.authorize(entry.job.account));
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
    const accounts = new Map<string, boolean>();
    let waiting = yield* this.fx.dueJobs();
    while (
      waiting.length &&
      this.active.size + this.deploying.size < this.options.concurrency &&
      !this.stopping
    ) {
      const eligible = waiting.filter(
        (job) =>
          !this.active.has(this.key(job.account, job.program)) &&
          !this.isDeploying(job.account, job.program),
      );
      const owners = [...new Set(eligible.map((j) => j.account))].sort();
      const owner =
        owners.find((account) => account > this.lastAccount) ?? owners[0];
      if (owner === undefined) break;
      this.lastAccount = owner;
      const job = eligible.find((j) => j.account === owner);
      if (!job) break;
      waiting = waiting.filter((j) => j.id !== job.id);
      if (!accounts.has(job.account))
        accounts.set(
          job.account,
          yield* this.upstream
            .allowed(job.account)
            .pipe(Effect.catchCause(() => Effect.succeed(false))),
        );
      if (!accounts.get(job.account)) continue;
      yield* this.startJob(job.account, job.id, job.program);
    }
  });
  private startJob = Effect.fnUntraced(function* (
    this: Engine,
    account: string,
    id: string,
    program: string,
  ) {
    const key = this.key(account, program);
    if (
      this.stopping ||
      this.active.has(key) ||
      this.isDeploying(account, program) ||
      this.active.size + this.deploying.size >= this.options.concurrency
    )
      return;
    const running = yield* this.fx.claimJob(account, id);
    if (!running) return;
    const aborted = Deferred.makeUnsafe<never, ExecutionFailure>();
    let settle = () => {};
    const done = new Promise<void>((resolve) => {
      settle = resolve;
    });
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
            settle();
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
    const isAborted = () => Deferred.isDoneUnsafe(aborted);
    const attempt = new Attempt(this, job, isAborted);
    const run = Effect.gen({ self: this }, function* () {
      yield* attempt.begin();
      // Cancellation before the worker starts is always a plain cancellation.
      if (isAborted()) return yield* fault("permission", "cancelled");
      const result = yield* Effect.raceFirst(
        sandbox(
          {
            code: attempt.source,
            mode: "run",
            function: job.function,
            args: job.args,
            execution: {
              id: job.id,
              version: job.version,
              attempt: job.attempt,
            },
            wallMs: this.options.wallMs,
            cpuMs: attempt.cpuMs,
            memoryBytes: this.options.memoryBytes,
          },
          (request) => attempt.handle(request),
        ),
        Deferred.await(aborted),
      );
      yield* attempt.commit(result);
    });
    yield* run.pipe(
      Effect.catchCause(attempt.fail),
      Effect.ensuring(attempt.settleCpu().pipe(Effect.ignore)),
      Effect.catchCause((cause) =>
        logError("execution_record_error", cause, { execution: job.id }),
      ),
    );
  });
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
    yield* Effect.promise(() => Promise.all(running.map((e) => e.done)));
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
