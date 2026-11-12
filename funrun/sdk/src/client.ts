import {
  Cause,
  Config,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Redacted,
  Schema,
} from "effect";
import {
  decode,
  Job,
  Json,
  ProgramSummary,
  Started,
  toJobResult,
  type JobResult,
} from "./contracts.js";
import {
  ApiError,
  ConfigError,
  DecodeError,
  ExecutionEnded,
  ExecutionFailed,
  Failure,
  messageOf,
  NetworkError,
  WaitTimeout,
} from "./errors.js";

export * from "./errors.js";
export type { Job, JobResult, ProgramSummary } from "./contracts.js";
import type { ReplayFeedItem, ReplayRecord, ReplayRequest } from "./sdk.js";
export type { ReplayFeedItem, ReplayRecord, ReplayRequest } from "./sdk.js";

export interface ClientConfig {
  /** Gateway URL, e.g. `https://api.example.com`. */
  readonly url: string;
  readonly apiKey: string;
}
export interface StartInput {
  readonly function: string;
  readonly args: Json;
  readonly onComplete?: string;
  /** Retry key: the same id within 24 h returns the same execution. Default: random. */
  readonly requestId?: string;
}
export interface WaitOptions {
  /**
   * Delay between two status checks, in milliseconds. Without it, each check
   * is held by the service until the execution ends (at most 10 s), and a
   * service that cannot hold is checked once a second.
   */
  readonly pollMs?: number;
  /** Give up after this many milliseconds (default: never). The execution keeps running. */
  readonly timeoutMs?: number;
}
export interface DeployOptions {
  /** Deploy even if incompatible with executions in flight (they are cancelled). */
  readonly force?: boolean;
}
/** Input of {@link ZyrkClientService.run}: a start without `onComplete`. */
export type RunInput = Omit<StartInput, "onComplete">;
export interface AbortOptions {
  readonly signal?: AbortSignal;
}

/** Errors of a single HTTP call to the service. */
export type RequestError = NetworkError | ApiError | DecodeError;
/** Errors of waiting for one execution result. */
export type WaitError =
  | RequestError
  | ExecutionFailed
  | ExecutionEnded
  | WaitTimeout;

export interface ZyrkClientService {
  request(
    method: string,
    path: string,
    body?: unknown,
  ): Effect.Effect<Json, RequestError>;
  deploy(
    program: string,
    code: string,
    options?: DeployOptions,
  ): Effect.Effect<Json, RequestError>;
  programs(): Effect.Effect<readonly ProgramSummary[], RequestError>;
  inspect(program: string): Effect.Effect<Json, RequestError>;
  pause(program: string, paused?: boolean): Effect.Effect<Json, RequestError>;
  /** Recent executions of a program (summaries). */
  executions(program: string): Effect.Effect<Json, RequestError>;
  /** Starts an execution and returns its id. */
  start(
    program: string,
    input: StartInput,
  ): Effect.Effect<string, RequestError>;
  /** The raw execution record (continuations not followed). */
  execution(id: string): Effect.Effect<Job, RequestError>;
  /** Where the job stands now, continuations followed (same shape as `ctx.jobs.result`). */
  result(id: string): Effect.Effect<JobResult, RequestError>;
  /** Polls until the job succeeds and returns its result; fails otherwise. */
  wait(id: string, options?: WaitOptions): Effect.Effect<Json, WaitError>;
  /**
   * Polls until every job is final or `timeoutMs` elapses (same contract as
   * `ctx.jobs.wait`): never fails because a job failed.
   */
  waitAll(
    ids: readonly string[],
    options?: WaitOptions,
  ): Effect.Effect<JobResult[], RequestError>;
  run(
    program: string,
    input: RunInput,
    options?: WaitOptions,
  ): Effect.Effect<Json, WaitError>;
  acknowledge(id: string): Effect.Effect<Json, RequestError>;
  cancel(id: string): Effect.Effect<Json, RequestError>;
  /** Buffered account events after `afterSeq` (the WebSocket stream is in `./stream`). */
  events(afterSeq?: number): Effect.Effect<Json, RequestError>;
  /** Daily usage of the account. */
  measurements(): Effect.Effect<Json, RequestError>;
  /** The webhook configuration (secrets masked) and its queue counts. */
  webhook(): Effect.Effect<Json, RequestError>;
  /** Sets the webhook; the first call returns the secret in clear (keep it). */
  setWebhook(config: WebhookConfig): Effect.Effect<Json, RequestError>;
  deleteWebhook(): Effect.Effect<Json, RequestError>;
  /** New secret (returned in clear); the previous one also signs for 24 h. */
  /** Refused (`rotation_in_progress`) while the previous secret is valid, unless `force`. */
  rotateWebhookSecret(
    options?: RotateOptions,
  ): Effect.Effect<Json, RequestError>;
  /** Queues a `test` message. */
  testWebhook(): Effect.Effect<Json, RequestError>;
  /** Last delivery attempts, pending count, failed messages. */
  webhookDeliveries(limit?: number): Effect.Effect<Json, RequestError>;
}

export interface RotateOptions {
  /** How long the previous secret keeps signing (default and maximum 24 h). */
  keepPreviousMs?: number;
  /** Rotate even though the previous secret is still valid (it ends now). */
  force?: boolean;
}

export interface WebhookConfig {
  /** `https://` only. */
  url: string;
  /** Automatic alerts: `failed`, `limit` or failure codes like `cpu_limit`. */
  events?: readonly string[];
  enabled?: boolean;
}

const ServerError = Schema.Struct({
  error: Schema.Union([Schema.String, Failure]),
  message: Schema.optionalKey(Schema.String),
});

const apiError = (status: number, body: unknown): ApiError => {
  const parsed = Schema.decodeUnknownOption(ServerError)(body);
  if (Option.isNone(parsed))
    return new ApiError({
      status,
      code: `http_${status}`,
      message: `HTTP ${status}`,
      body,
    });
  const { error, message } = parsed.value;
  return typeof error === "string"
    ? new ApiError({ status, code: error, message: message ?? error, body })
    : new ApiError({
        status,
        code: error.code,
        message: error.message,
        failure: error,
        body,
      });
};

/** Parses a response body; an empty body is `null`, invalid JSON is `None`. */
const parseJson = (text: string): Option.Option<unknown> => {
  if (text === "") return Option.some(null);
  try {
    return Option.some(JSON.parse(text));
  } catch {
    return Option.none();
  }
};

const segment = encodeURIComponent;
const isFinal = (r: JobResult) =>
  r.status !== "queued" && r.status !== "running";

/** Last hop reached in a continuation chain. */
interface Cursor {
  current: string;
  hops: number;
}

/**
 * Held reads (no `pollMs` given): the server answers a status check as soon
 * as the execution is final or `continued`, or after at most this long.
 */
const MAX_HOLD_MS = 10_000;
/** The default delay between checks, as before (one a second). */
const POLL_MS = 1_000;
/** Ids in one `POST executions/wait`. */
const MAX_WAIT_IDS = 100;
/** The server says it honoured the wait (absent: an older server, or a cap). */
const WAITED_HEADER = "x-functions-waited";

/** A body and whether the server honoured a wait. */
interface Reply {
  readonly json: Json;
  readonly waited: boolean;
}

/**
 * Delay before the next check, after a non-final answer of a held read
 * (`heldMs`: from sending it to its answer, as the client measures it,
 * network included; `askedMs`: the `waitMs` it asked).
 *
 * - Not waited (older server, cap reached): a second, exactly as before.
 * - Waited and held about as long as asked: at once. An honest server only
 *   answers "waited, still running" once `waitMs` has elapsed, so this
 *   never starts checks faster than one a second (`askedMs` >= 1 s).
 * - Otherwise (a server or proxy that says it waited but answers early,
 *   whatever the round trip): a second after the answer, as before.
 *   (`waitAll` re-asks sooner after an early answer that reports an
 *   execution ended, see `waitAllHeld`.)
 */
const nextDelay = (
  waited: boolean,
  heldMs: number,
  askedMs: number,
): number => {
  if (!waited) return POLL_MS;
  if (askedMs > 0 && heldMs >= Math.max(POLL_MS, 0.9 * askedMs)) return 0;
  return POLL_MS;
};

/**
 * What a crash-restart of the service (or a gateway losing it) answers:
 * a held check that fails so gets one plain check before the wait fails.
 * Quotas (429) and every other 4xx are never retried.
 */
const transient = (error: RequestError): boolean =>
  error instanceof NetworkError ||
  (error instanceof ApiError && [502, 503, 504].includes(error.status));

/** Builds the client service for a gateway URL and API key. */
export const make = (config: ClientConfig): ZyrkClientService => {
  const base = `${config.url.replace(/\/$/, "")}/v1/functions/`;

  const send = Effect.fnUntraced(function* (
    method: string,
    path: string,
    body?: unknown,
  ): Effect.fn.Return<Reply, RequestError> {
    const url = base + path;
    const response = yield* Effect.tryPromise({
      try: async (signal) => {
        const response = await fetch(url, {
          method,
          headers: {
            authorization: `Bearer ${config.apiKey}`,
            "content-type": "application/json",
          },
          ...(body === undefined ? {} : { body: JSON.stringify(body) }),
          redirect: "error",
          signal,
        });
        return {
          status: response.status,
          ok: response.ok,
          waited: response.headers?.get?.(WAITED_HEADER) === "1",
          text: await response.text(),
        };
      },
      catch: (cause) =>
        new NetworkError({
          url,
          message: `${method} ${url}: ${messageOf(cause)}`,
          cause,
        }),
    });
    const parsed = parseJson(response.text);
    if (!response.ok)
      return yield* apiError(
        response.status,
        Option.getOrElse(parsed, () => response.text),
      );
    if (Option.isNone(parsed))
      return yield* new DecodeError({
        what: `${method} ${path}`,
        message: "Response body is not JSON",
      });
    const json = yield* decode(Json, `${method} ${path}`)(parsed.value);
    return { json, waited: response.waited };
  });
  const request = (method: string, path: string, body?: unknown) =>
    send(method, path, body).pipe(Effect.map((r) => r.json));

  /** `query`: `""` (a plain read) or `?waitMs=N`. */
  const executionAt = (id: string, query = "") =>
    send("GET", `executions/${segment(id)}${query}`).pipe(
      Effect.flatMap((reply) =>
        decode(
          Job,
          "execution",
        )(reply.json).pipe(
          Effect.map((job) => ({ job, waited: reply.waited })),
        ),
      ),
    );
  const execution = (id: string) =>
    executionAt(id).pipe(Effect.map((r) => r.job));

  /**
   * Follows `nextExecutionId` links from `cursor`, moving it to the last hop
   * reached (a `continued` record never changes), so the next poll resumes
   * there; reports under the id asked for. Each read carries `query()`;
   * `waited` is that of the last one.
   */
  const followWith = (
    id: string,
    cursor: Cursor,
    query: () => string,
  ): Effect.Effect<{ result: JobResult; waited: boolean }, RequestError> =>
    Effect.suspend(() =>
      executionAt(cursor.current, query()).pipe(
        Effect.flatMap(({ job, waited }) => {
          if (job.status !== "continued" || cursor.hops >= 10_000)
            return Effect.succeed({
              result: { ...toJobResult(job), id },
              waited,
            });
          cursor.current = job.nextExecutionId;
          cursor.hops++;
          return followWith(id, cursor, query);
        }),
      ),
    );
  const follow = (id: string, cursor: Cursor) =>
    followWith(id, cursor, () => "").pipe(Effect.map((r) => r.result));
  const cursorAt = (id: string): Cursor => ({ current: id, hops: 0 });
  const result = (id: string) => follow(id, cursorAt(id));

  const deadlineOf = (options: WaitOptions) =>
    options.timeoutMs === undefined ? Infinity : Date.now() + options.timeoutMs;
  /**
   * The wait asked of the server for a check starting now: never more than
   * the time left; none in the last second (checked as before), `-1`.
   */
  const holdFor = (deadline: number) => {
    const left = deadline - Date.now();
    return left >= POLL_MS ? Math.min(MAX_HOLD_MS, left) : -1;
  };
  const waitQuery = (ms: number) => (ms >= 0 ? `?waitMs=${ms}` : "");
  /**
   * Runs a held check, interrupted (its request aborted) at the deadline:
   * `None` then. A check that holds nothing is never cut, as before.
   */
  const guarded = <A, E>(
    check: Effect.Effect<A, E>,
    held: boolean,
    deadline: number,
  ): Effect.Effect<Option.Option<A>, E> =>
    held && deadline !== Infinity
      ? check.pipe(Effect.timeoutOption(Math.max(0, deadline - Date.now())))
      : check.pipe(Effect.map(Option.some));
  /**
   * A held check (open most of the time, unlike a poll) that fails as a
   * restart of the service makes it fail does not fail the wait yet: once
   * the second since it started is over, `plain` runs once, exactly as the
   * next poll would have; its failure is the wait's. No request after the
   * deadline: `None` if it is reached first. `failed` counts these in the
   * wait: from the second on, the wait polls (held reads failing while
   * plain ones work, as when the service refuses new connections).
   */
  const survive = <A>(
    check: Effect.Effect<Option.Option<A>, RequestError>,
    held: boolean,
    sentAt: number,
    deadline: number,
    plain: Effect.Effect<A, RequestError>,
    failed: () => void,
  ): Effect.Effect<Option.Option<A>, RequestError> =>
    held
      ? check.pipe(
          Effect.catchIf(transient, () =>
            Effect.suspend(() => {
              failed();
              const now = Date.now();
              if (now >= deadline) return Effect.succeed(Option.none<A>());
              const at = Math.min(sentAt + POLL_MS, deadline);
              return Effect.sleep(Math.max(0, at - now)).pipe(
                Effect.flatMap(() => plain),
                Effect.map(Option.some),
              );
            }),
          ),
        )
      : check;

  /** Repeats `check` every `pollMs` until it returns `Some` or `timeoutMs` elapses. */
  const poll = <A, E>(
    check: Effect.Effect<Option.Option<A>, E>,
    options: WaitOptions,
    onTimeout: () => Effect.Effect<A, E>,
  ): Effect.Effect<A, E> => {
    const deadline =
      options.timeoutMs === undefined
        ? Infinity
        : Date.now() + options.timeoutMs;
    const step: Effect.Effect<A, E> = check.pipe(
      Effect.flatMap(
        Option.match({
          onSome: Effect.succeed,
          onNone: () => {
            const left = deadline - Date.now();
            if (left <= 0) return onTimeout();
            return Effect.sleep(Math.min(options.pollMs ?? 1000, left)).pipe(
              Effect.flatMap(() => step),
            );
          },
        }),
      ),
    );
    return step;
  };

  // The cursor belongs to one run of the effect: running it again starts
  // from the first id, as a new call does.
  const wait = (id: string, options: WaitOptions = {}) =>
    Effect.suspend(() =>
      options.pollMs === undefined
        ? waitHeld(id, cursorAt(id), options)
        : waitFrom(id, cursorAt(id), options),
    );

  /** `Some(result)` once succeeded; fails once ended otherwise. */
  const outcome = (
    id: string,
    r: JobResult,
  ): Effect.Effect<Option.Option<Json>, WaitError> => {
    switch (r.status) {
      case "succeeded":
        return Effect.succeed(Option.some(r.result));
      case "failed":
        return Effect.fail(
          new ExecutionFailed({ executionId: id, failure: r.error }),
        );
      case "cancelled":
      case "expired":
      case "acknowledged":
        return Effect.fail(
          new ExecutionEnded({ executionId: id, status: r.status }),
        );
      case "queued":
      case "running":
        return Effect.succeed(Option.none());
    }
  };
  const timedOut = (id: string, options: WaitOptions) =>
    Effect.fail(
      new WaitTimeout({ executionId: id, timeoutMs: options.timeoutMs ?? 0 }),
    );

  /** With an explicit `pollMs`: exactly the fixed-interval polling. */
  const waitFrom = (id: string, cursor: Cursor, options: WaitOptions) =>
    poll<Json, WaitError>(
      follow(id, cursor).pipe(Effect.flatMap((r) => outcome(id, r))),
      options,
      () => timedOut(id, options),
    );

  /**
   * Without `pollMs`: each check asks the server to hold it until the
   * execution is final or continued (`waitMs`). A server that does not
   * say it waited is checked once a second, as before.
   */
  const waitHeld = (
    id: string,
    cursor: Cursor,
    options: WaitOptions,
  ): Effect.Effect<Json, WaitError> => {
    const deadline = deadlineOf(options);
    // Held checks that failed (`survive`); from the second on, polling.
    let failures = 0;
    const step: Effect.Effect<Json, WaitError> = Effect.suspend(() => {
      const sentAt = Date.now();
      const polling = failures >= 2;
      const asked = polling ? 0 : Math.max(0, holdFor(deadline));
      const held = asked > 0;
      const check = followWith(id, cursor, () =>
        polling ? "" : waitQuery(holdFor(deadline)),
      );
      const plain = followWith(id, cursor, () => "");
      return survive(
        guarded(check, held, deadline),
        held,
        sentAt,
        deadline,
        plain,
        () => failures++,
      ).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => timedOut(id, options),
            onSome: ({ result, waited }) =>
              outcome(id, result).pipe(
                Effect.flatMap(
                  Option.match({
                    onSome: (value) => Effect.succeed(value),
                    onNone: () => {
                      const now = Date.now();
                      const left = deadline - now;
                      if (left <= 0) return timedOut(id, options);
                      const delay = Math.min(
                        nextDelay(waited, now - sentAt, asked),
                        left,
                      );
                      return delay > 0
                        ? Effect.sleep(delay).pipe(Effect.flatMap(() => step))
                        : step;
                    },
                  }),
                ),
              ),
          }),
        ),
      );
    });
    return step;
  };

  // Every id is read again on every round, finished ones included: the
  // statuses returned are those of the last round (a result acknowledged
  // meanwhile is reported so). Only the chains are not walked again: each
  // entry keeps its own cursor, for one run of the effect.
  const waitAll = (ids: readonly string[], options: WaitOptions = {}) =>
    options.pollMs === undefined
      ? waitAllHeld(ids, options)
      : waitAllPolled(ids, options);

  const waitAllPolled = (ids: readonly string[], options: WaitOptions) =>
    Effect.suspend(() => {
      const latest = new Map<string, JobResult>();
      const entries = ids.map((id) => ({ id, cursor: cursorAt(id) }));
      const snapshot = () => ids.map((id) => latest.get(id)!);
      const check = Effect.forEach(
        entries,
        ({ id, cursor }) =>
          follow(id, cursor).pipe(
            Effect.tap((r) => Effect.sync(() => latest.set(id, r))),
          ),
        { concurrency: 8 },
      ).pipe(
        Effect.map(() =>
          ids.every((id) => isFinal(latest.get(id)!))
            ? Option.some(snapshot())
            : Option.none(),
        ),
      );
      return poll(check, options, () => Effect.sync(snapshot));
    });

  /**
   * Without `pollMs`. The statuses returned are still those of the last
   * round, every id (finished ones included) read in it; a round is one of:
   *
   * - `probe` (first, and as long as the server does not support waiting):
   *   today's round, each read carrying `waitMs=0` (holds nothing; a server
   *   that supports waiting says so); then one a second after it, as before.
   * - `multi`: `POST executions/wait` with the current hop of every entry
   *   (at most 100 ids a request, chunks run together), held by the server
   *   until one still running settles; at most until a second before the
   *   deadline, the last read being a plain one at the deadline (as before).
   *   The first goes out when today's second round would have (one request
   *   instead of one per id). A hop that continued is followed at once (as
   *   a round followed it), and before returning (deadline, all final).
   * - `single` (one id): today's round, its read held as in `wait`.
   * - `rounds`: today's round, if the multi-id route turned out missing,
   *   or after a second held round failed (`survive`).
   *
   * A held round that fails as a restart of the service makes it fail gets
   * one plain round, as `wait` does (`survive`).
   */
  const waitAllHeld = (
    ids: readonly string[],
    options: WaitOptions,
  ): Effect.Effect<JobResult[], RequestError> =>
    Effect.suspend(() => {
      const deadline = deadlineOf(options);
      const startedAt = Date.now();
      /** To the next whole second since the first round started. */
      const untilTick = (now: number) =>
        (POLL_MS - ((now - startedAt) % POLL_MS)) % POLL_MS;
      const latest = new Map<string, JobResult>();
      // `readAt`: the hop whose record `latest` holds for this entry; a
      // cursor moved past it (a continued hop of a multi-id answer, a
      // follow cut at the deadline) means that record is stale.
      type Entry = { id: string; cursor: Cursor; readAt?: string };
      const entries: Entry[] = ids.map((id) => ({ id, cursor: cursorAt(id) }));
      const snapshot = () => ids.map((id) => latest.get(id)!);
      const allFinal = () => ids.every((id) => isFinal(latest.get(id)!));
      const seen = (entry: Entry, r: JobResult) => {
        latest.set(entry.id, r);
        entry.readAt = entry.cursor.current;
      };
      let mode: "probe" | "multi" | "single" | "rounds" =
        ids.length === 1 ? "single" : "probe";
      // Held rounds that failed (`survive`); from the second on, `rounds`.
      let failures = 0;

      type Round = { waited: boolean; advanced: boolean; progressed: boolean };
      const round = (
        list: readonly Entry[],
        query: () => string,
      ): Effect.Effect<Round, RequestError> =>
        Effect.forEach(
          list,
          (entry) =>
            followWith(entry.id, entry.cursor, query).pipe(
              Effect.tap((r) => Effect.sync(() => seen(entry, r.result))),
              Effect.map((r) => r.waited),
            ),
          { concurrency: 8 },
        ).pipe(
          Effect.map((waited) => ({
            waited: waited.some((w) => w),
            advanced: false,
            progressed: false,
          })),
        );
      const plainRound = () => round(entries, () => "");
      /**
       * The statuses to return: entries whose record is stale are read at
       * their current hop first, plainly, as today's last round read them.
       */
      const fresh = Effect.suspend(() => {
        const stale = entries.filter((e) => e.readAt !== e.cursor.current);
        return stale.length === 0
          ? Effect.sync(snapshot)
          : round(stale, () => "").pipe(Effect.map(snapshot));
      });

      const multi = (waitMs: number): Effect.Effect<Round, RequestError> => {
        const distinct = [...new Set(entries.map((e) => e.cursor.current))];
        const chunks: string[][] = [];
        for (let i = 0; i < distinct.length; i += MAX_WAIT_IDS)
          chunks.push(distinct.slice(i, i + MAX_WAIT_IDS));
        return Effect.forEach(
          chunks,
          (chunk) =>
            send("POST", "executions/wait", { ids: chunk, waitMs }).pipe(
              Effect.flatMap((reply) => readMulti(chunk, reply)),
            ),
          { concurrency: 8 },
        ).pipe(
          // The route itself is missing (not an unknown id: that is a
          // record of the answer): today's round, now and from then on.
          Effect.catchIf(
            (e): e is ApiError =>
              e instanceof ApiError && [400, 404, 405].includes(e.status),
            () => Effect.succeed(null),
          ),
          Effect.flatMap((answers) => {
            if (answers === null) {
              mode = "rounds";
              return plainRound();
            }
            const records = new Map<string, Job | ApiError>();
            for (const answer of answers)
              for (const [id, record] of answer.records)
                records.set(id, record);
            let advanced = false;
            let progressed = false;
            for (const entry of entries) {
              const { cursor } = entry;
              const record = records.get(cursor.current)!;
              if (record instanceof ApiError) return Effect.fail(record);
              if (record.status === "continued" && cursor.hops < 10_000) {
                cursor.current = record.nextExecutionId;
                cursor.hops++;
                advanced = true;
              } else {
                const r = { ...toJobResult(record), id: entry.id };
                const before = latest.get(entry.id);
                if (before !== undefined && !isFinal(before) && isFinal(r))
                  progressed = true;
                seen(entry, r);
              }
            }
            return Effect.succeed({
              waited: answers.every((a) => a.waited),
              advanced,
              progressed,
            });
          }),
        );
      };

      const step: Effect.Effect<JobResult[], RequestError> = Effect.suspend(
        () => {
          const sentAt = Date.now();
          const left = deadline - sentAt;
          let asked = 0;
          let check: Effect.Effect<Round, RequestError>;
          switch (mode) {
            case "multi": {
              // Ends a second before the deadline: the last read is a plain
              // one at the deadline, as the last round was.
              asked =
                left === Infinity
                  ? MAX_HOLD_MS
                  : left - POLL_MS >= POLL_MS
                    ? Math.min(MAX_HOLD_MS, left - POLL_MS)
                    : 0;
              check = multi(asked);
              break;
            }
            case "single":
              asked = Math.max(0, holdFor(deadline));
              check = round(entries, () => waitQuery(holdFor(deadline)));
              break;
            case "probe":
              check = round(entries, () => "?waitMs=0");
              break;
            case "rounds":
              check = plainRound();
              break;
          }
          const held = asked > 0;
          return survive(
            guarded(check, held, deadline),
            held,
            sentAt,
            deadline,
            plainRound(),
            () => {
              if (++failures >= 2) mode = "rounds";
            },
          ).pipe(
            Effect.flatMap(
              Option.match({
                // Cut at the deadline: entries not read at their current
                // hop (none read yet: one id, timeout under 10 s) get one
                // plain read, as the last round was.
                onNone: () => fresh,
                onSome: (r): Effect.Effect<JobResult[], RequestError> => {
                  if (!r.advanced && allFinal()) return fresh;
                  const now = Date.now();
                  if (deadline - now <= 0) return fresh;
                  let delay: number;
                  if (mode === "probe") {
                    // A second after the first round, as the second round
                    // went out: then one request instead of one per id.
                    if (r.waited) mode = "multi";
                    delay = POLL_MS;
                  } else if (r.advanced) delay = 0;
                  else if (mode === "multi" || mode === "single") {
                    delay = nextDelay(r.waited, now - sentAt, asked);
                    // Answered early because an execution ended: the next
                    // check goes out at the next second of the first
                    // round's rhythm, when a round would have read the
                    // others (never later, at most one a second).
                    if (r.waited && r.progressed)
                      delay = Math.min(delay, untilTick(now));
                  } else delay = POLL_MS;
                  delay = Math.min(delay, deadline - now);
                  return delay > 0
                    ? Effect.sleep(delay).pipe(Effect.flatMap(() => step))
                    : step;
                },
              }),
            ),
          );
        },
      );
      return step;
    });

  /** The records of a `POST executions/wait` answer, by id. */
  const readMulti = (
    chunk: readonly string[],
    reply: Reply,
  ): Effect.Effect<
    { records: Map<string, Job | ApiError>; waited: boolean },
    RequestError
  > => {
    const body = reply.json as {
      executions?: unknown;
      waited?: unknown;
    } | null;
    const list = body?.executions;
    if (!Array.isArray(list) || list.length !== chunk.length)
      return Effect.fail(
        new DecodeError({
          what: "POST executions/wait",
          message: "expected one record per id",
        }),
      );
    return Effect.forEach(
      list as unknown[],
      (
        item,
        i,
      ): Effect.Effect<readonly [string, Job | ApiError], DecodeError> => {
        const missing =
          typeof item === "object" &&
          item !== null &&
          (item as { error?: unknown }).error !== undefined;
        if (missing) {
          const error = { error: (item as { error: unknown }).error };
          return Effect.succeed([chunk[i]!, apiError(404, error)] as const);
        }
        return decode(
          Job,
          "execution",
        )(item).pipe(Effect.map((job) => [chunk[i]!, job] as const));
      },
    ).pipe(
      Effect.map((pairs) => ({
        records: new Map<string, Job | ApiError>(pairs),
        waited: reply.waited && body?.waited === true,
      })),
    );
  };

  const start = (program: string, input: StartInput) =>
    request("POST", `programs/${segment(program)}/invoke`, {
      ...input,
      requestId: input.requestId ?? crypto.randomUUID(),
    }).pipe(
      Effect.flatMap(decode(Started, "start response")),
      Effect.map((started) => started.id),
    );

  return {
    request,
    deploy: (program, code, options = {}) =>
      request("PUT", `programs/${segment(program)}`, {
        code,
        force: options.force ?? false,
      }),
    programs: () =>
      request("GET", "programs").pipe(
        Effect.flatMap(decode(Schema.Array(ProgramSummary), "programs")),
      ),
    inspect: (program) => request("GET", `programs/${segment(program)}`),
    pause: (program, paused = true) =>
      request("POST", `programs/${segment(program)}/pause`, { paused }),
    executions: (program) =>
      request("GET", `programs/${segment(program)}/executions`),
    start,
    execution,
    result,
    wait,
    waitAll,
    run: (program, input, options) =>
      start(program, input).pipe(Effect.flatMap((id) => wait(id, options))),
    acknowledge: (id) => request("POST", `executions/${segment(id)}/ack`, {}),
    cancel: (id) => request("POST", `executions/${segment(id)}/cancel`, {}),
    events: (afterSeq) =>
      request(
        "GET",
        afterSeq === undefined ? "events" : `events?after_seq=${afterSeq}`,
      ),
    measurements: () => request("GET", "measurements"),
    webhook: () => request("GET", "webhook"),
    setWebhook: (config) => request("PUT", "webhook", config),
    deleteWebhook: () => request("DELETE", "webhook"),
    rotateWebhookSecret: (options = {}) =>
      request("POST", "webhook/rotate", options),
    testWebhook: () => request("POST", "webhook/test", {}),
    webhookDeliveries: (limit) =>
      request(
        "GET",
        limit === undefined
          ? "webhook/deliveries"
          : `webhook/deliveries?limit=${limit}`,
      ),
  };
};

/** Reads `TH_API_URL` and `TH_API_KEY` from the environment. */
export const clientConfig: Effect.Effect<ClientConfig, ConfigError> =
  Config.all({
    url: Config.String("TH_API_URL"),
    apiKey: Config.Redacted("TH_API_KEY"),
  }).pipe(
    Effect.map(({ url, apiKey }) => ({ url, apiKey: Redacted.value(apiKey) })),
    Effect.mapError(
      (error) =>
        new ConfigError({
          message: `Set TH_API_URL and TH_API_KEY: ${error.message.split("\n")[0]}`,
        }),
    ),
  );

/** The Zyrk functions HTTP client as an Effect service. */
export class ZyrkClient extends Context.Service<
  ZyrkClient,
  ZyrkClientService
>()("@johannc-dev/zyrk/ZyrkClient") {
  static readonly layer = (config: ClientConfig): Layer.Layer<ZyrkClient> =>
    Layer.succeed(ZyrkClient, make(config));
  /** Layer configured from `TH_API_URL` / `TH_API_KEY`. */
  static readonly layerConfig: Layer.Layer<ZyrkClient, ConfigError> =
    Layer.effect(ZyrkClient, Effect.map(clientConfig, make));
}

/** Runs an effect, rejecting with its typed error (or the abort reason). */
const runPromise = async <A, E>(
  effect: Effect.Effect<A, E>,
  signal?: AbortSignal,
): Promise<A> => {
  signal?.throwIfAborted();
  const exit = await Effect.runPromiseExit(effect, { signal });
  if (Exit.isSuccess(exit)) return exit.value;
  if (signal?.aborted && Cause.hasInterrupts(exit.cause)) throw signal.reason;
  throw Cause.squash(exit.cause);
};

/**
 * Promise façade over {@link ZyrkClient}. Methods reject with the tagged
 * error classes of `./errors` (`ApiError`, `NetworkError`…). Every method
 * takes an `AbortSignal`: in its options object when it has one, else as its
 * last argument.
 */
export class FunctionsClient {
  private readonly client: ZyrkClientService;
  private readonly config: ClientConfig;
  constructor(config: ClientConfig) {
    this.client = make(config);
    this.config = config;
  }
  /**
   * What functions stored in `ctx.storage.short` / `ctx.storage.long`, over
   * HTTP (no WebSocket needed). Same shapes as in functions.
   */
  storage(area: "short" | "long" | "durable"): HttpStorageArea {
    return httpStorageArea(this.config, area);
  }
  request(
    method: string,
    path: string,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<Json> {
    return runPromise(this.client.request(method, path, body), signal);
  }
  deploy(
    program: string,
    code: string,
    options: DeployOptions & AbortOptions = {},
  ): Promise<Json> {
    return runPromise(
      this.client.deploy(program, code, options),
      options.signal,
    );
  }
  programs(signal?: AbortSignal): Promise<readonly ProgramSummary[]> {
    return runPromise(this.client.programs(), signal);
  }
  inspect(program: string, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.inspect(program), signal);
  }
  pause(program: string, paused = true, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.pause(program, paused), signal);
  }
  executions(program: string, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.executions(program), signal);
  }
  start(
    program: string,
    input: StartInput,
    signal?: AbortSignal,
  ): Promise<string> {
    return runPromise(this.client.start(program, input), signal);
  }
  execution(id: string, signal?: AbortSignal): Promise<Job> {
    return runPromise(this.client.execution(id), signal);
  }
  result(id: string, signal?: AbortSignal): Promise<JobResult> {
    return runPromise(this.client.result(id), signal);
  }
  wait(id: string, options: WaitOptions & AbortOptions = {}): Promise<Json> {
    return runPromise(this.client.wait(id, options), options.signal);
  }
  waitAll(
    ids: readonly string[],
    options: WaitOptions & AbortOptions = {},
  ): Promise<JobResult[]> {
    return runPromise(this.client.waitAll(ids, options), options.signal);
  }
  run(
    program: string,
    input: RunInput,
    options: WaitOptions & AbortOptions = {},
  ): Promise<Json> {
    return runPromise(this.client.run(program, input, options), options.signal);
  }
  acknowledge(id: string, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.acknowledge(id), signal);
  }
  cancel(id: string, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.cancel(id), signal);
  }
  events(afterSeq?: number, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.events(afterSeq), signal);
  }
  measurements(signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.measurements(), signal);
  }
  webhook(signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.webhook(), signal);
  }
  setWebhook(config: WebhookConfig, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.setWebhook(config), signal);
  }
  deleteWebhook(signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.deleteWebhook(), signal);
  }
  rotateWebhookSecret(
    options: RotateOptions = {},
    signal?: AbortSignal,
  ): Promise<Json> {
    return runPromise(this.client.rotateWebhookSecret(options), signal);
  }
  testWebhook(signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.testWebhook(), signal);
  }
  webhookDeliveries(limit?: number, signal?: AbortSignal): Promise<Json> {
    return runPromise(this.client.webhookDeliveries(limit), signal);
  }
  /** Starts a history replay of a subscription (`POST programs/{p}/replay`). */
  replay(
    program: string,
    request: ReplayRequest,
    signal?: AbortSignal,
  ): Promise<ReplayRecord> {
    return this.request(
      "POST",
      `programs/${encodeURIComponent(program)}/replay`,
      request,
      signal,
    ) as unknown as Promise<ReplayRecord>;
  }
  /** Status and progress of a replay. */
  replayStatus(id: string, signal?: AbortSignal): Promise<ReplayRecord> {
    return this.request(
      "GET",
      `replays/${encodeURIComponent(id)}`,
      undefined,
      signal,
    ) as unknown as Promise<ReplayRecord>;
  }
  cancelReplay(id: string, signal?: AbortSignal): Promise<ReplayRecord> {
    return this.request(
      "POST",
      `replays/${encodeURIComponent(id)}/cancel`,
      {},
      signal,
    ) as unknown as Promise<ReplayRecord>;
  }
  /** Executions of a replay still queued or running (`ctx.jobs` mode); finished ones are in {@link replayEmits}. */
  replayExecutions(id: string, after = 0, signal?: AbortSignal): Promise<Json> {
    return this.request(
      "GET",
      `replays/${encodeURIComponent(id)}/executions?after=${after}`,
      undefined,
      signal,
    );
  }
  /**
   * The replay's live feed (never on the account stream, never stored):
   * its `ctx.emit` values and each execution's final record, in order,
   * after `afterSeq` (200 at most). Reading frees everything up to
   * `afterSeq`: pass the last `seq` received, while the replay runs (it
   * pauses when 16 MiB wait, and fails after 2 min without a read).
   */
  replayEmits(
    id: string,
    afterSeq = 0,
    signal?: AbortSignal,
  ): Promise<ReplayFeedItem[]> {
    return this.request(
      "GET",
      `replays/${encodeURIComponent(id)}/emits?after_seq=${afterSeq}`,
      undefined,
      signal,
    ) as unknown as Promise<ReplayFeedItem[]>;
  }
}

// ---------------------------------------------------------------- storage --

/** Lakebed's `StorageObjectHead` as the HTTP headers describe it. */
export interface HttpStorageHead {
  readonly key: string;
  readonly size: number;
  readonly contentType: string;
  readonly metadata: Readonly<Record<string, string>>;
  readonly lastModified: string;
  /** ISO 8601 (`x-expires-at`); `null` in `durable`. */
  readonly expiresAt: string | null;
  readonly etag: string;
}

export interface HttpStorageObject extends HttpStorageHead {
  readonly body: Uint8Array;
}

/** `ctx.storage` of the account, seen from outside over HTTP. */
export interface HttpStorageArea {
  /** `null` when absent or expired; `range` sends `Range: bytes=…`. */
  get(
    key: string,
    options?: { offset?: number; length?: number; signal?: AbortSignal },
  ): Promise<HttpStorageObject | null>;
  head(key: string, signal?: AbortSignal): Promise<HttpStorageHead | null>;
  /** Uploads a dataset for functions to read (`ifAbsent`: `If-None-Match: *`). */
  put(
    key: string,
    body: Uint8Array | ArrayBuffer | string | Blob,
    options?: {
      contentType?: string;
      metadata?: Record<string, string>;
      ifAbsent?: boolean;
      /** `If-Match`: only if the object still has this etag (412 `precondition_failed`). */
      ifMatch?: string;
      signal?: AbortSignal;
    },
  ): Promise<Json>;
  delete(
    key: string,
    options?: { ifMatch?: string; signal?: AbortSignal },
  ): Promise<void>;
  list(
    prefix?: string,
    options?: { cursor?: string | null; limit?: number; signal?: AbortSignal },
  ): Promise<{ objects: Json[]; cursor: string | null }>;
  usage(signal?: AbortSignal): Promise<Json>;
}

/**
 * The path of a key: each `/`-separated part percent-encoded. Empty, `.`
 * and `..` parts cannot travel in a URL, so such keys are refused here
 * (they stay usable from functions).
 */
export const storageKeyPath = (key: string): string => {
  const parts = key.split("/");
  if (key === "" || parts.some((p) => p === "" || p === "." || p === ".."))
    throw new ApiError({
      status: 400,
      code: "invalid_request",
      message: "Over HTTP, a key cannot have empty, '.' or '..' parts",
      body: null,
    });
  return parts.map(encodeURIComponent).join("/");
};

const httpStorageArea = (
  config: ClientConfig,
  area: "short" | "long" | "durable",
): HttpStorageArea => {
  const base = `${config.url.replace(/\/$/, "")}/v1/functions/storage/`;
  const call = async (
    method: string,
    path: string,
    init: {
      headers?: Record<string, string>;
      body?: BodyInit;
      signal?: AbortSignal;
    } = {},
  ) => {
    const url = base + path;
    try {
      return await fetch(url, {
        method,
        headers: { authorization: `Bearer ${config.apiKey}`, ...init.headers },
        ...(init.body === undefined ? {} : { body: init.body }),
        redirect: "error",
        ...(init.signal ? { signal: init.signal } : {}),
      });
    } catch (cause) {
      throw new NetworkError({
        url,
        message: `${method} ${url}: ${messageOf(cause)}`,
        cause,
      });
    }
  };
  const fail = async (response: Response): Promise<never> => {
    const text = await response.text();
    throw apiError(
      response.status,
      Option.getOrElse(parseJson(text), () => text),
    );
  };
  const json = async (response: Response): Promise<Json> => {
    if (!response.ok) return fail(response);
    return (await response.json()) as Json;
  };
  const headOf = (key: string, response: Response): HttpStorageHead => {
    const h = response.headers;
    const metadata: Record<string, string> = {};
    h.forEach((value, name) => {
      if (name.startsWith("x-meta-")) metadata[name.slice(7)] = value;
    });
    const range = h.get("content-range");
    const total = range
      ? Number(range.split("/")[1])
      : Number(h.get("content-length") ?? 0);
    return {
      key,
      size: total,
      contentType: h.get("content-type") ?? "application/octet-stream",
      metadata,
      lastModified: h.get("last-modified") ?? "",
      expiresAt: h.get("x-expires-at"),
      etag: (h.get("etag") ?? "").replace(/^"|"$/g, ""),
    };
  };
  const objectPath = (key: string) => `${area}/${storageKeyPath(key)}`;
  return {
    get: async (key, options = {}) => {
      // `bytes=N-(N-1)` is no range: the server would send the whole
      // object. Zero bytes are read without downloading anything (only the
      // head, to answer null for a missing object).
      if (options.length === 0) {
        const response = await call("HEAD", objectPath(key), {
          signal: options.signal,
        });
        if (response.status === 404) return null;
        if (!response.ok) return fail(response);
        return { ...headOf(key, response), body: new Uint8Array(0) };
      }
      const headers: Record<string, string> = {};
      if (options.offset !== undefined || options.length !== undefined) {
        const start = options.offset ?? 0;
        headers.range =
          options.length === undefined
            ? `bytes=${start}-`
            : `bytes=${start}-${start + options.length - 1}`;
      }
      const response = await call("GET", objectPath(key), {
        headers,
        signal: options.signal,
      });
      if (response.status === 404) return null;
      if (!response.ok) return fail(response);
      return {
        ...headOf(key, response),
        body: new Uint8Array(await response.arrayBuffer()),
      };
    },
    head: async (key, signal) => {
      const response = await call("HEAD", objectPath(key), { signal });
      if (response.status === 404) return null;
      if (!response.ok) return fail(response);
      return headOf(key, response);
    },
    put: async (key, body, options = {}) => {
      const headers: Record<string, string> = {
        "content-type":
          options.contentType ??
          (typeof body === "string"
            ? "text/plain; charset=utf-8"
            : "application/octet-stream"),
      };
      for (const [name, value] of Object.entries(options.metadata ?? {}))
        headers[`x-meta-${name}`] = value;
      if (options.ifAbsent) headers["if-none-match"] = "*";
      if (options.ifMatch !== undefined)
        headers["if-match"] = `"${options.ifMatch}"`;
      return json(
        await call("PUT", objectPath(key), {
          headers,
          body: body as BodyInit,
          signal: options.signal,
        }),
      );
    },
    delete: async (key, options = {}) => {
      const headers: Record<string, string> = {};
      if (options.ifMatch !== undefined)
        headers["if-match"] = `"${options.ifMatch}"`;
      const response = await call("DELETE", objectPath(key), {
        headers,
        signal: options.signal,
      });
      if (!response.ok) await fail(response);
    },
    list: async (prefix = "", options = {}) => {
      const query = new URLSearchParams({ prefix });
      if (options.cursor) query.set("cursor", options.cursor);
      if (options.limit !== undefined)
        query.set("limit", String(options.limit));
      return (await json(
        await call("GET", `${area}?${query}`, { signal: options.signal }),
      )) as {
        objects: Json[];
        cursor: string | null;
      };
    },
    usage: async (signal) => json(await call("GET", "usage", { signal })),
  };
};
