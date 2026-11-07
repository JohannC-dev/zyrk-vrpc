import { createHash } from "node:crypto";
import { Effect, Exit } from "effect";
import type { Failure } from "@johannc-dev/zyrk/contracts";
import { fault, type Limits } from "./protocol.js";
import { queuedJob, type Job, type NewJob, type Store } from "./store.js";

/** What the job policies need from the ctx. */
export interface JobContext {
  readonly store: Store;
  readonly options: Limits;
}

/** Transaction-body policy: throws `service_capacity` when `extra` more jobs would overflow the queue. */
export function checkQueue(ctx: JobContext, extra = 1): void {
  if (ctx.store.activeJobs().length + extra > ctx.options.maxQueue)
    throw fault("limit", "service_capacity");
}

/**
 * A per-round snapshot of account verdicts: each account is checked once and
 * its outcome, failure included, is kept. The lookup itself never fails, so
 * each call site states what a failed check means. Create one per round.
 */
export function perAccount<A, E>(
  check: (account: string) => Effect.Effect<A, E>,
): (account: string) => Effect.Effect<Exit.Exit<A, E>> {
  const seen = new Map<string, Exit.Exit<A, E>>();
  return (account) =>
    Effect.suspend(() => {
      const cached = seen.get(account);
      if (cached) return Effect.succeed(cached);
      return check(account).pipe(
        Effect.exit,
        Effect.tap((exit) =>
          Effect.sync(() => {
            seen.set(account, exit);
          }),
        ),
      );
    });
}

/** A program version to check against; a `Job` satisfies it. */
export interface VersionRef {
  readonly account: string;
  readonly program: string;
  readonly version: string;
}

/** Transaction-body policy: throws `unknown_function` unless the version's manifest declares both names. */
export function checkFunction(
  ctx: JobContext,
  ref: VersionRef,
  fn: string,
  completion?: string,
): void {
  const { functions } = ctx.store.version(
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
export function failJob(ctx: JobContext, job: Job, error: Failure): void {
  if (
    error.kind === "infrastructure" &&
    job.attempt < ctx.options.maxRetryAttempts
  ) {
    ctx.store.putJob({
      ...job,
      status: "queued",
      availableAt: Date.now() + ctx.options.retryBackoffMs * 2 ** job.attempt,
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
    expiresAt: Date.now() + ctx.options.resultTtlMs,
  };
  ctx.store.putJob(failed);
  if (job.subscription && error.kind !== "infrastructure") {
    const sub = ctx.store
      .subscriptions(job.account, job.program)
      .find((s) => s.name === job.subscription);
    if (sub)
      ctx.store.putSubscription(job.account, job.program, {
        ...sub,
        paused: true,
      });
  }
  queueCompletion(ctx, failed);
}

/**
 * Deterministic id for work derived from `parent` (`continue`, `child:<n>`).
 * Ids are persisted: keep the scheme stable. Completion ids deliberately use
 * the plain `${id}:completion` form in `queueCompletion`, not this hash.
 */
export function derivedId(parent: string, suffix: string): string {
  return createHash("sha256").update(`${parent}:${suffix}`).digest("hex");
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

export function queueCompletion(ctx: JobContext, job: Job): void {
  if (!job.onComplete || job.depth >= ctx.options.maxDepth) return;
  const id = `${job.id}:completion`;
  if (ctx.store.job(job.account, id)) return;
  // Completion work replaces its terminal parent, so it does not expand the active queue.
  ctx.store.putJob(
    derivedJob(job, {
      id,
      function: job.onComplete,
      args: { kind: "completion", executionId: job.id, status: job.status },
      depth: job.depth + 1,
    }),
  );
}
