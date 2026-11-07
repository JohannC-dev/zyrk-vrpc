import { createHash } from "node:crypto";
import type { Failure } from "@johannc-dev/zyrk/contracts";
import { fault, type Limits } from "./protocol.js";
import { queuedJob, type Job, type NewJob, type Store } from "./store.js";

/** A program version to check against; a `Job` satisfies it. */
export interface VersionRef {
  readonly account: string;
  readonly program: string;
  readonly version: string;
}

/**
 * Deterministic id for work derived from `parent` (`continue`, `child:<n>`).
 * Ids are persisted: keep the scheme stable.
 */
export function derivedId(parent: string, suffix: string): string {
  return createHash("sha256").update(`${parent}:${suffix}`).digest("hex");
}

/** Id of the completion work queued for `parent`. Persisted: keep the scheme stable. */
export function completionId(parent: string): string {
  return `${parent}:completion`;
}

/** Work derived from `parent`: same account, program, version and workflow, linked back to it. */
export function derivedJob(
  parent: Job,
  overrides: Omit<
    NewJob,
    "account" | "program" | "version" | "workflow" | "parent"
  >,
): Job {
  return queuedJob({
    ...overrides,
    account: parent.account,
    program: parent.program,
    version: parent.version,
    workflow: parent.workflow,
    parent: parent.id,
  });
}

/**
 * The job policies shared by the engine, attempts and event delivery. Every
 * method is a transaction body: call it inside `store.atomically`.
 */
export class JobPolicy {
  constructor(
    readonly store: Store,
    readonly options: Limits,
  ) {}

  /** Throws `service_capacity` when `extra` more jobs would overflow the queue. */
  checkQueue(extra = 1): void {
    if (this.store.activeJobs().length + extra > this.options.maxQueue)
      throw fault("limit", "service_capacity");
  }

  /** Throws `unknown_function` unless the version's manifest declares both names. */
  checkFunction(ref: VersionRef, fn: string, completion?: string): void {
    const { functions } = this.store.version(
      ref.account,
      ref.program,
      ref.version,
    ).manifest;
    if (
      !functions.includes(fn) ||
      (completion && !functions.includes(completion))
    )
      throw fault("program", "unknown_function");
  }

  /** Retries infrastructure failures with backoff; otherwise records the failure. */
  failJob(job: Job, error: Failure): void {
    const { store, options } = this;
    if (
      error.kind === "infrastructure" &&
      job.attempt < options.maxRetryAttempts
    ) {
      store.putJob({
        ...job,
        status: "queued",
        availableAt: Date.now() + options.retryBackoffMs * 2 ** job.attempt,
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
      expiresAt: Date.now() + options.resultTtlMs,
    };
    store.putJob(failed);
    if (job.subscription && error.kind !== "infrastructure") {
      const sub = store
        .subscriptions(job.account, job.program)
        .find((s) => s.name === job.subscription);
      if (sub)
        store.putSubscription(job.account, job.program, {
          ...sub,
          paused: true,
        });
    }
    this.queueCompletion(failed);
  }

  /** Queues the `onComplete` work of a terminal job, once. */
  queueCompletion(job: Job): void {
    if (!job.onComplete || job.depth >= this.options.maxDepth) return;
    const id = completionId(job.id);
    if (this.store.job(job.account, id)) return;
    // Completion work replaces its terminal parent, so it does not expand the active queue.
    this.store.putJob(
      derivedJob(job, {
        id,
        function: job.onComplete,
        args: { kind: "completion", executionId: job.id, status: job.status },
        depth: job.depth + 1,
      }),
    );
  }
}
