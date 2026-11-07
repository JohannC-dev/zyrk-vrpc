import { createHash } from "node:crypto";
import { Effect } from "effect";
import type { Failure, Subscription } from "@johannc-dev/zyrk/contracts";
import { fault, type Limits } from "./protocol.js";
import {
  queuedJob,
  type Job,
  type NewJob,
  type Store,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";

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
 * Memoises an effect per account for one scheduling round, caching its outcome
 * (success or failure) so a repeated account neither re-asks nor changes verdict.
 * Create one per round; callers pick the error semantics by wrapping `check`.
 */
export function perAccount<A, E>(
  check: (account: string) => Effect.Effect<A, E>,
): (account: string) => Effect.Effect<A, E> {
  const seen = new Map<string, Effect.Effect<A, E>>();
  return (account) =>
    Effect.suspend(() => {
      const cached = seen.get(account);
      if (cached) return cached;
      return check(account).pipe(
        Effect.exit,
        Effect.tap((exit) =>
          Effect.sync(() => {
            seen.set(account, exit);
          }),
        ),
        Effect.flatten,
      );
    });
}

/** Transaction-body policy: throws `unknown_function` unless the program's manifest declares both names. */
export function checkFunction(
  ctx: JobContext,
  program: StoredProgram,
  fn: string,
  completion?: string,
): void {
  checkManifest(
    ctx.store.version(program.account, program.name, program.version).manifest,
    fn,
    completion,
  );
}

/** `checkFunction` for a manifest already in hand. */
function checkManifest(
  description: { readonly functions: readonly string[] },
  fn: string,
  completion?: string,
): void {
  if (
    !description.functions.includes(fn) ||
    (completion && !description.functions.includes(completion))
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

/**
 * The subscription a (re)declaration produces. Cursors are only reusable
 * within the same source (market publications or price signals); otherwise
 * it starts at `head`, the current market head.
 */
export function initialSubscription(
  old: StoredSubscription | undefined,
  name: string,
  spec: Subscription,
  head: number,
  now: number,
): Omit<StoredSubscription, "revision"> {
  const price = spec.trigger.kind === "priceVariation";
  const reuse = old && (old.trigger.kind === "priceVariation") === price;
  return {
    ...spec,
    name,
    cursor: reuse ? old.cursor : price ? 0 : head,
    instance: reuse ? old.instance : null,
    nextAt: now,
    paused: false,
  };
}
