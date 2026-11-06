import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { sandbox } from "./sandbox.js";
import {
  Store,
  queuedJob,
  type Job,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";
import {
  json,
  name,
  type Json,
  type Failure,
} from "@johannc-dev/zyrk/contracts";
import {
  ExecutionError,
  bytes,
  fault,
  launch,
  limits,
  manifest,
  type Rpc,
} from "./protocol.js";
import type { Upstream } from "./upstream.js";

export class Engine {
  readonly active = new Map<
    string,
    { job: Job; abort: AbortController; done: Promise<void> }
  >();
  readonly deploying = new Set<string>();
  private stopping = false;
  private lastAccount = "";
  constructor(
    readonly store: Store,
    readonly upstream: Upstream,
    readonly options = { ...limits },
  ) {
    for (const job of store.activeJobs())
      if (job.status === "running")
        this.store.transaction(() => {
          this.failed(job, {
            kind: "infrastructure",
            code: "service_restarted",
            message: "Execution process was interrupted",
          });
        });
  }
  key(account: string, program: string): string {
    return JSON.stringify([account, program]);
  }
  async authorize(account: string): Promise<void> {
    if (!(await this.upstream.allowed(account)))
      throw fault("permission", "functions_disabled");
  }
  async deploy(
    account: string,
    programName: string,
    code: string,
    force = false,
  ): Promise<Json> {
    name.parse(programName);
    if (Buffer.byteLength(code) > this.options.bundleBytes)
      throw fault("limit", "bundle_too_large");
    await this.authorize(account);
    const key = this.key(account, programName);
    if (this.deploying.has(key))
      throw fault("program", "deployment_in_progress");
    if (this.deploying.size + this.active.size >= this.options.concurrency)
      throw fault("limit", "service_capacity");
    this.deploying.add(key);
    try {
      const version = createHash("sha256").update(code).digest("hex");
      const checked = await sandbox(
        {
          code,
          mode: "validate",
          function: "",
          args: null,
          execution: { id: "validation", version, attempt: 1 },
        },
        async () => null,
      );
      const description = manifest.parse(checked.value);
      const previous = this.store.program(account, programName);
      const incompatible =
        previous && previous.stateVersion !== description.stateVersion;
      if (incompatible && !description.migration)
        throw fault("program", "migration_required");
      const oldJobs = this.store
        .activeJobs()
        .filter((j) => j.account === account && j.program === programName);
      if (incompatible && oldJobs.length && !force)
        throw fault(
          "program",
          "migration_requires_idle_program",
          "Wait for existing executions or force this deployment",
        );
      // Validate the migration against a snapshot before cancelling old jobs.
      let migrated: Record<string, Json> | undefined;
      if (incompatible && description.migration) {
        const result = await sandbox(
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
          async () => {
            throw fault("program", "migration_must_be_pure");
          },
        );
        migrated = z.record(name, json).parse(result.value);
        if (bytes(migrated) > this.options.stateBytes)
          throw fault("limit", "state_too_large");
      }
      await this.authorize(account);
      const head = (await this.upstream.events(0, 1)).headSeq;
      // A migration is rejected if the snapshot changed while it was being checked.
      const current = this.store.program(account, programName);
      if (
        migrated &&
        JSON.stringify(current?.state) !== JSON.stringify(previous?.state)
      )
        throw fault("program", "state_changed_during_migration");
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
        for (const [subName, sub] of Object.entries(
          description.subscriptions,
        )) {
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
      if (force) {
        const running = this.active.get(key);
        if (running) {
          running.abort.abort();
          await running.done;
        }
      }
      return { version, manifest: json.parse(description) };
    } finally {
      this.deploying.delete(key);
    }
  }
  launch(
    account: string,
    programName: string,
    input: unknown,
    token: string,
  ): Job {
    const request = launch.parse(input);
    if (bytes(request) > this.options.inputBytes)
      throw fault("limit", "input_too_large");
    if (this.deploying.has(this.key(account, programName)))
      throw fault("program", "deployment_in_progress");
    const previous = this.store.request(account, programName, token);
    if (previous) {
      const job = this.store.job(account, previous);
      if (job) return job;
      throw fault("program", "request_expired");
    }
    const program = this.store.program(account, programName);
    if (!program) throw fault("program", "program_not_found");
    this.checkFunction(program, request.function, request.onComplete);
    this.checkQueue();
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
  checkQueue(extra = 1): void {
    if (this.store.activeJobs().length + extra > this.options.maxQueue)
      throw fault("limit", "service_capacity");
  }
  checkFunction(program: StoredProgram, fn: string, completion?: string): void {
    const description = this.store.version(
      program.account,
      program.name,
      program.version,
    ).manifest;
    if (
      !description.functions.includes(fn) ||
      (completion && !description.functions.includes(completion))
    )
      throw fault("program", "unknown_function");
  }
  cancel(account: string, id: string): void {
    const job = this.store.cancelJob(account, id);
    if (!job) return;
    const active = this.active.get(this.key(account, job.program));
    if (active?.job.id === job.id) active.abort.abort();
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
  async tick(): Promise<void> {
    if (this.stopping) return;
    this.store.expire();
    for (const [key, entry] of this.active) {
      try {
        await this.authorize(entry.job.account);
      } catch (error) {
        entry.abort.abort(error);
      }
      if (this.stopping) return;
      if (!this.store.program(entry.job.account, entry.job.program))
        this.active.get(key)?.abort.abort();
    }
    const accounts = new Map<string, boolean>();
    let waiting = this.store
      .activeJobs()
      .filter(
        (job) => job.status === "queued" && job.availableAt <= Date.now(),
      );
    while (
      waiting.length &&
      this.active.size + this.deploying.size < this.options.concurrency &&
      !this.stopping
    ) {
      const eligible = waiting.filter(
        (job) =>
          !this.active.has(this.key(job.account, job.program)) &&
          !this.deploying.has(this.key(job.account, job.program)),
      );
      const owners = [...new Set(eligible.map((j) => j.account))].sort();
      const owner =
        owners.find((account) => account > this.lastAccount) ?? owners[0];
      if (owner === undefined) break;
      this.lastAccount = owner;
      const job = eligible.find((j) => j.account === owner);
      if (!job) break;
      waiting = waiting.filter((j) => j.id !== job.id);
      if (!accounts.has(job.account)) {
        try {
          accounts.set(job.account, await this.upstream.allowed(job.account));
        } catch {
          accounts.set(job.account, false);
        }
      }
      if (!accounts.get(job.account)) continue;
      this.startJob(job.account, job.id, job.program);
    }
  }
  private startJob(account: string, id: string, program: string): void {
    const key = this.key(account, program);
    if (
      this.stopping ||
      this.active.has(key) ||
      this.deploying.has(key) ||
      this.active.size + this.deploying.size >= this.options.concurrency
    )
      return;
    const running = this.store.claimJob(account, id);
    if (!running) return;
    const abort = new AbortController();
    const done = this.execute(running, abort.signal).finally(() =>
      this.active.delete(key),
    );
    this.active.set(key, { job: running, abort, done });
  }
  private async execute(job: Job, signal: AbortSignal): Promise<void> {
    const started = Date.now();
    let reservedCpu = 0;
    let reportedCpu: number | undefined;
    const usage = {
      cpuMs: 0,
      wallMs: 0,
      readBytes: 0,
      outputBytes: job.usage.outputBytes,
      rpcCalls: 0,
      peakMemoryBytes: 0,
      querySteps: 0,
    };
    try {
      const prior = this.store.workflowUsage(job.workflow);
      if (
        prior.attempts >= this.options.maxWorkflowAttempts ||
        prior.reads >= this.options.maxWorkflowReadBytes ||
        prior.querySteps >= this.options.maxWorkflowQuerySteps ||
        prior.cpu >= this.options.maxWorkflowCpuMs
      )
        throw fault("limit", "workflow_budget_exhausted");
      reservedCpu = Math.min(
        this.options.cpuMs,
        this.options.maxWorkflowCpuMs - prior.cpu,
      );
      this.store.chargeWorkflow(job, { attempts: 1, cpu: reservedCpu });
      const program = this.store.program(job.account, job.program);
      if (!program) throw fault("program", "program_not_found");
      const state = structuredClone(program.state);
      const children: Job[] = [];
      let continuation: Job | undefined;
      let readsInFlight = 0;
      const subs = new Map<
        string,
        Omit<StoredSubscription, "revision"> | null
      >();
      const logs: Json[] = [];
      const version = this.store.version(job.account, job.program, job.version);
      const chargeOutput = (size: number) => {
        usage.outputBytes += size;
        this.store.chargeWorkflow(job, { outputs: size });
        if (
          usage.outputBytes > this.options.outputBytes ||
          this.store.workflowUsage(job.workflow).outputs >
            this.options.outputBytes
        )
          throw fault("limit", "output_limit");
      };
      const handle = async (
        request: Rpc,
        bridgeSignal: AbortSignal,
      ): Promise<Json> => {
        if (signal.aborted) throw fault("permission", "cancelled");
        usage.rpcCalls++;
        switch (request.op) {
          case "data": {
            if (readsInFlight >= this.options.maxParallelReads)
              throw fault("limit", "concurrent_read_limit");
            if (
              this.store.workflowUsage(job.workflow).reads >=
              this.options.maxWorkflowReadBytes
            )
              throw fault("limit", "workflow_read_limit");
            readsInFlight++;
            try {
              const reservedSteps = 5_000_000;
              if (
                this.store.workflowUsage(job.workflow).querySteps +
                  reservedSteps >
                this.options.maxWorkflowQuerySteps
              )
                throw fault("limit", "workflow_query_work_limit");
              this.store.chargeWorkflow(job, { querySteps: reservedSteps });
              usage.querySteps += reservedSteps;
              const result = await this.upstream.query(
                request.query,
                bridgeSignal,
              );
              const cost = z
                .object({
                  queryCost: z.object({
                    sqliteSteps: z.number().int().nonnegative(),
                  }),
                })
                .safeParse(result);
              if (cost.success) {
                this.store.chargeWorkflow(job, {
                  querySteps: cost.data.queryCost.sqliteSteps - reservedSteps,
                });
                usage.querySteps +=
                  cost.data.queryCost.sqliteSteps - reservedSteps;
              }
              const size = bytes(result);
              usage.readBytes += size;
              this.store.chargeWorkflow(job, { reads: size });
              if (size > this.options.maxPageBytes)
                throw fault(
                  "limit",
                  "page_memory_limit",
                  "Reduce the page limit and stream the history instead of collecting it",
                );
              if (
                usage.readBytes > this.options.maxReadBytes ||
                this.store.workflowUsage(job.workflow).reads >
                  this.options.maxWorkflowReadBytes
              )
                throw fault("limit", "read_limit");
              return result;
            } finally {
              readsInFlight--;
            }
          }
          case "stateGet":
            return Object.hasOwn(state, request.key)
              ? (state[request.key] ?? null)
              : null;
          case "stateSet":
            state[request.key] = request.value;
            if (bytes(state) > this.options.stateBytes)
              throw fault("limit", "state_too_large");
            return null;
          case "stateDelete":
            delete state[request.key];
            return null;
          case "log":
            chargeOutput(bytes(request.value) + 1);
            logs.push(request.value);
            return null;
          case "emit":
            chargeOutput(bytes(request.value) + 768);
            this.store.transaction(() => {
              this.store.putJob({ ...job, usage: { ...usage } });
              this.store.emit(job, "emitted", request.value);
            });
            return null;
          case "continue": {
            if (continuation)
              throw fault("program", "continuation_already_requested");
            if (bytes(request.args) > this.options.inputBytes)
              throw fault("limit", "continuation_state_too_large");
            const id = createHash("sha256")
              .update(`${job.id}:continue`)
              .digest("hex");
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
              throw fault("limit", "child_execution_limit");
            if (
              !version.manifest.functions.includes(request.function) ||
              (request.onComplete &&
                !version.manifest.functions.includes(request.onComplete))
            )
              throw fault("program", "unknown_function");
            if (bytes(request.args) > this.options.inputBytes)
              throw fault("limit", "input_too_large");
            const id = createHash("sha256")
              .update(`${job.id}:child:${children.length}`)
              .digest("hex");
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
            if (!child) throw fault("program", "execution_not_found");
            return json.parse(child);
          }
          case "subscribe": {
            if (
              !version.manifest.functions.includes(
                request.subscription.function,
              )
            )
              throw fault("program", "unknown_function");
            const old = this.store
              .subscriptions(job.account, job.program)
              .find((s) => s.name === request.name);
            const trigger = request.subscription.trigger;
            const start = startCursor(old, trigger) ?? {
              cursor: (await this.upstream.events(0, 1)).headSeq,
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
      };
      const result = await sandbox(
        {
          code: version.code,
          mode: "run",
          function: job.function,
          args: job.args,
          execution: { id: job.id, version: job.version, attempt: job.attempt },
          signal,
          wallMs: this.options.wallMs,
          cpuMs: reservedCpu,
          memoryBytes: this.options.memoryBytes,
        },
        handle,
      );
      usage.cpuMs = result.cpuMs;
      usage.peakMemoryBytes = result.peakMemoryBytes;
      reportedCpu = result.cpuMs;
      chargeOutput(bytes(result.value));
      await this.authorize(job.account);
      if (
        signal.aborted ||
        this.store.job(job.account, job.id)?.status !== "running"
      )
        return;
      const current = this.store.program(job.account, job.program);
      if (!current || current.stateVersion !== program.stateVersion)
        throw fault("program", "state_version_changed");
      if (subs.size && current.version !== job.version)
        throw fault("program", "subscription_version_changed");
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
      if (resultingSubs.size > 64) throw fault("limit", "subscription_limit");
      this.checkQueue(children.length + (continuation ? 1 : 0));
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
        this.store.measure({
          ...completed,
          usage: {
            ...usage,
            outputBytes: usage.outputBytes - job.usage.outputBytes,
          },
        });
        if (!continuation) this.completion(completed);
      });
    } catch (error) {
      usage.wallMs = Date.now() - started;
      if (error instanceof ExecutionError)
        usage.peakMemoryBytes = Math.max(
          usage.peakMemoryBytes,
          error.peakMemoryBytes,
        );
      if (error instanceof ExecutionError && error.cpuMs > 0) {
        usage.cpuMs = Math.max(usage.cpuMs, error.cpuMs);
        reportedCpu = usage.cpuMs;
      }
      if (this.store.job(job.account, job.id)?.status !== "running") return;
      const detail =
        error instanceof ExecutionError
          ? error.detail
          : ({
              kind: "infrastructure",
              code: "runtime_failure",
              message: "Runtime failure; see operator logs",
            } satisfies Failure);
      if (!(error instanceof ExecutionError))
        process.stderr.write(
          JSON.stringify({
            event: "runtime_failure",
            execution: job.id,
            message: String(error),
          }) + "\n",
        );
      this.store.transaction(() => {
        this.store.measure({
          ...job,
          usage: {
            ...usage,
            outputBytes: usage.outputBytes - job.usage.outputBytes,
          },
        });
        this.failed({ ...job, usage }, detail);
      });
    } finally {
      if (reservedCpu && reportedCpu !== undefined)
        this.store.chargeWorkflow(job, { cpu: reportedCpu - reservedCpu });
    }
  }
  private failed(job: Job, error: Failure): void {
    if (error.kind === "infrastructure" && job.attempt < 3) {
      this.store.putJob({
        ...job,
        status: "queued",
        availableAt: Date.now() + 250 * 2 ** job.attempt,
      });
      return;
    }
    const failed: Job = {
      ...job,
      status: "failed",
      args: null,
      logs: [],
      error,
      endedAt: Date.now(),
      expiresAt: Date.now() + this.options.resultTtlMs,
    };
    this.store.putJob(failed);
    if (job.subscription && error.kind !== "infrastructure") {
      const sub = this.store
        .subscriptions(job.account, job.program)
        .find((s) => s.name === job.subscription);
      if (sub)
        this.store.putSubscription(job.account, job.program, {
          ...sub,
          paused: true,
        });
    }
    this.completion(failed);
  }
  private completion(job: Job): void {
    if (!job.onComplete || job.depth >= this.options.maxDepth) return;
    const id = `${job.id}:completion`;
    if (this.store.job(job.account, id)) return;
    // Completion work replaces its terminal parent, so it does not expand the active queue.
    this.store.putJob(
      queuedJob({
        id,
        account: job.account,
        program: job.program,
        version: job.version,
        workflow: job.workflow,
        function: job.onComplete,
        args: { kind: "completion", executionId: job.id, status: job.status },
        parent: job.id,
        depth: job.depth + 1,
      }),
    );
  }
  commitEvents(
    program: StoredProgram,
    sub: StoredSubscription,
    progress: Pick<StoredSubscription, "cursor" | "nextAt" | "instance">,
    events: Json[],
  ): void {
    if (this.deploying.has(this.key(program.account, program.name))) return;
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
      this.checkQueue();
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
  async stop(): Promise<void> {
    this.stopping = true;
    for (const entry of this.active.values())
      entry.abort.abort(fault("infrastructure", "service_stopping"));
    await Promise.all([...this.active.values()].map((e) => e.done));
  }
}
/**
 * Cursors are only reusable within the same source: market publications or price signals.
 * Undefined means "start at the current market head", which the caller fetches.
 */
function startCursor(
  old: StoredSubscription | undefined,
  trigger: StoredSubscription["trigger"],
): Pick<StoredSubscription, "cursor" | "instance"> | undefined {
  const price = trigger.kind === "priceVariation";
  if (old && (old.trigger.kind === "priceVariation") === price)
    return { cursor: old.cursor, instance: old.instance };
  return price ? { cursor: 0, instance: null } : undefined;
}
