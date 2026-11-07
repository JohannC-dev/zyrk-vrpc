import type { Failure } from "@johannc-dev/zyrk/contracts";
import { fault, type Limits } from "./protocol.js";
import {
  queuedJob,
  type Job,
  type Store,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";

/** What the job policies need from the engine. */
export interface JobContext {
  readonly store: Store;
  readonly options: Limits;
}

/** Throws `service_capacity` when `extra` more jobs would overflow the queue. */
export function checkQueue(engine: JobContext, extra = 1): void {
  if (engine.store.activeJobs().length + extra > engine.options.maxQueue)
    throw fault("limit", "service_capacity");
}

/** Throws `unknown_function` unless the program's manifest declares both names. */
export function checkFunction(
  engine: JobContext,
  program: StoredProgram,
  fn: string,
  completion?: string,
): void {
  const description = engine.store.version(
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

/** Retries infrastructure failures with backoff; otherwise records the failure. */
export function failJob(engine: JobContext, job: Job, error: Failure): void {
  if (
    error.kind === "infrastructure" &&
    job.attempt < engine.options.maxRetryAttempts
  ) {
    engine.store.putJob({
      ...job,
      status: "queued",
      availableAt:
        Date.now() + engine.options.retryBackoffMs * 2 ** job.attempt,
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
    expiresAt: Date.now() + engine.options.resultTtlMs,
  };
  engine.store.putJob(failed);
  if (job.subscription && error.kind !== "infrastructure") {
    const sub = engine.store
      .subscriptions(job.account, job.program)
      .find((s) => s.name === job.subscription);
    if (sub)
      engine.store.putSubscription(job.account, job.program, {
        ...sub,
        paused: true,
      });
  }
  queueCompletion(engine, failed);
}

export function queueCompletion(engine: JobContext, job: Job): void {
  if (!job.onComplete || job.depth >= engine.options.maxDepth) return;
  const id = `${job.id}:completion`;
  if (engine.store.job(job.account, id)) return;
  // Completion work replaces its terminal parent, so it does not expand the active queue.
  engine.store.putJob(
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

/**
 * Cursors are only reusable within the same source: market publications or price signals.
 * Undefined means "start at the current market head", which the caller fetches.
 */
export function startCursor(
  old: StoredSubscription | undefined,
  trigger: StoredSubscription["trigger"],
): Pick<StoredSubscription, "cursor" | "instance"> | undefined {
  const price = trigger.kind === "priceVariation";
  if (old && (old.trigger.kind === "priceVariation") === price)
    return { cursor: old.cursor, instance: old.instance };
  return price ? { cursor: 0, instance: null } : undefined;
}
