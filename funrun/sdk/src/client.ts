import {
  Cause,
  Config,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Redacted,
  Result,
  Schema,
} from "effect";
import {
  decode,
  Job,
  Json,
  ProgramDeleted,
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
export type {
  Job,
  JobResult,
  ProgramDeleted,
  ProgramSummary,
} from "./contracts.js";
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
  /**
   * Deletes the program and everything bound to it (versions, state,
   * subscriptions, executions, replays); what runs of it is cancelled.
   * The account's storage stays. Fails with `program_not_found` (404) when
   * there is no such program, also when a retried call already deleted it.
   */
  delete(program: string): Effect.Effect<ProgramDeleted, RequestError>;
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
  /**
   * `envelope` (default): `{id, seq, type, …, data}`. `raw`: the body is
   * `data` alone, for Discord or Telegram (`ctx.webhook.send({ content })`).
   */
  format?: "envelope" | "raw";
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
/**
 * A held read answered `continued` within this much of its round trip:
 * the hop had continued before the read reached the server.
 */
const FOLLOW_SLACK_MS = 25;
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
 * Where polling (a check, then the next one a second after its answer)
 * would send its checks: its "ticks". A wait without `pollMs` sends each
 * of its checks on one of these ticks, never two on the same one, and
 * asks the server to hold a check until a later tick: it then never sends
 * more requests than polling in any stretch of time, and is never later
 * to see a change (a held check sees it as it happens; the next one goes
 * out with polling's next check).
 *
 * The ticks are `anchor + k * (1 s + rtt)`: `anchor`, the start of the
 * call (polling's first check) or a second after a plain answer (each
 * answer moves polling's rhythm); `rtt`, the round trip of a plain check
 * (of a whole round in `waitAll`), unknown until one is measured.
 */
interface Rhythm {
  anchor: number;
  /** The last tick a check went out for (none twice). */
  last: number;
  rtt: number | undefined;
}
const rhythmFrom = (start: number): Rhythm => ({
  anchor: start,
  last: start,
  rtt: undefined,
});
const periodOf = (rhythm: Rhythm) => POLL_MS + (rhythm.rtt ?? 0);
/** The first tick at or after `t` that no check went out for. */
const tickFrom = (rhythm: Rhythm, t: number) => {
  const period = periodOf(rhythm);
  const from = Math.max(t, rhythm.last + 1);
  const k = Math.max(0, Math.ceil((from - rhythm.anchor) / period));
  return rhythm.anchor + k * period;
};
/** The last tick at or before `t`, `-Infinity` if none. */
const tickBefore = (rhythm: Rhythm, t: number) =>
  t < rhythm.anchor
    ? -Infinity
    : rhythm.anchor +
      Math.floor((t - rhythm.anchor) / periodOf(rhythm)) * periodOf(rhythm);
/**
 * A plain answer at `now` to a check sent at `sentAt` for the tick `tick`
 * (sent on it, or late for it): polling's check of that tick is answered
 * a round trip after it, and polling sends its next a second after that.
 */
const answered = (
  rhythm: Rhythm,
  sentAt: number,
  now: number,
  tick = sentAt,
) => {
  rhythm.rtt = now - sentAt;
  rhythm.anchor = tick + rhythm.rtt + POLL_MS;
};

/** The wait asked of the server, and the tick its answer is due on. */
interface Plan {
  readonly waitMs: number;
  readonly tick: number | undefined;
}
/**
 * The wait for a check sent at `sentAt` whose answer takes `rtt` to come
 * back, at most `cap` (10 s, and the answer due by the deadline): the
 * longest that ends `offset` after a tick (`tick`), if it is at least a
 * second, else `cap` (no tick). `undefined`: under a second, a plain check.
 */
const planFor = (
  rhythm: Rhythm,
  sentAt: number,
  rtt: number,
  offset: number,
  cap: number,
): Plan | undefined => {
  if (!(cap >= POLL_MS)) return undefined;
  const cappedAt = Math.min(cap, MAX_HOLD_MS);
  const tick = tickBefore(rhythm, sentAt + rtt + cappedAt - offset);
  const waitMs = tick + offset - sentAt - rtt;
  return tick > rhythm.last && waitMs >= POLL_MS
    ? { waitMs, tick }
    : { waitMs: cappedAt, tick: undefined };
};

/**
 * What a crash-restart of the service (or a gateway losing it) answers:
 * a held check that fails so gets one plain check before the wait fails
 * (`recover`). A 429 (the gateway's rate limit, 30 requests a second per
 * account) and every other 4xx are never retried.
 */
const transient = (error: RequestError): boolean =>
  error instanceof NetworkError ||
  (error instanceof ApiError && [502, 503, 504].includes(error.status));

const sleepUntil = (t: number) =>
  Effect.suspend(() => {
    const ms = t - Date.now();
    return ms > 0 ? Effect.sleep(ms) : Effect.void;
  });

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
  const waitQuery = (plan: Plan | undefined) =>
    plan === undefined ? "" : `?waitMs=${plan.waitMs}`;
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
   * A held check (open most of the time, unlike a poll) that failed at
   * `failedAt` as a restart of the service makes it fail does not fail the
   * wait yet: `check` (a plain one) runs for polling's first check to reach
   * the service after the failure (half a round trip `one` before
   * `failedAt`; `offset` after its tick for polling's last reads of a
   * round): then, or at once if that time has passed (polling's check got
   * there before the client could know); the service had as long to come
   * back as before polling's check, which it replaces. While the round
   * trip is unknown, a second after the failure. If it fails too before a
   * second has passed since the failure, once more a second after it;
   * then its failure is the wait's. At the deadline at the latest, never
   * after it: `None` if it is already reached. `tick`: the tick it was for.
   */
  const recover = <A>(
    rhythm: Rhythm,
    failedAt: number,
    deadline: number,
    check: Effect.Effect<A, RequestError>,
    one: number | undefined = rhythm.rtt,
    offset = 0,
  ): Effect.Effect<
    Option.Option<{ value: A; sentAt: number; tick: number | undefined }>,
    RequestError
  > =>
    Effect.gen(function* () {
      if (failedAt >= deadline) return Option.none();
      const safe = failedAt + POLL_MS;
      const due =
        one === undefined
          ? undefined
          : tickFrom(rhythm, failedAt - one - offset);
      const at = Math.min(
        due === undefined ? safe : Math.max(due + offset, failedAt),
        deadline,
      );
      const tick = due !== undefined && due < deadline ? due : undefined;
      yield* sleepUntil(at);
      rhythm.last = Math.max(rhythm.last, tick ?? at);
      const sentAt = Date.now();
      const first = yield* Effect.result(check);
      if (Result.isSuccess(first))
        return Option.some({ value: first.success, sentAt, tick });
      if (!transient(first.failure) || sentAt >= safe || Date.now() >= deadline)
        return yield* Effect.fail(first.failure);
      yield* sleepUntil(Math.min(safe, deadline));
      const again = Date.now();
      rhythm.last = Math.max(rhythm.last, again);
      const value = yield* check;
      return Option.some({ value, sentAt: again, tick: undefined });
    });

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
   * Without `pollMs`: each check goes out on a tick of polling's rhythm
   * (`Rhythm`) and asks the server to hold it until the execution is final
   * or continued, at most until a later tick (`waitMs`, at most 10 s, the
   * answer due by the deadline; under a second left, a plain check):
   *
   * - held to its end: the next check goes out on that tick, at once;
   * - answered without the wait (older server, cap reached): on polling's
   *   next tick, a second after the answer, exactly as polling;
   * - answered early but said held (a server or proxy that does not hold):
   *   a second after the answer, as polling;
   * - continued: the next hop is read at once if the hop had continued
   *   before the read reached the server (polling's check would have
   *   followed it as well); if it continued while held, when polling's
   *   first check to reach the server after that reads it (that check's
   *   tick, plus a round trip): polling's checks and these then read the
   *   same hops, as long as each other;
   * - failed as a restart makes it fail: `recover`. Two such failures with
   *   no held check answered in between (held reads failing while plain
   *   ones work): plain checks on polling's ticks for the rest of the wait.
   *
   * The deadline gets one plain check, as polling's last. `latest`: the
   * last record read (none: the deadline passed before any answer).
   */
  const holdOne = (
    id: string,
    cursor: Cursor,
    options: WaitOptions,
  ): Effect.Effect<{ latest: JobResult | undefined }, RequestError> =>
    Effect.gen(function* () {
      const start = Date.now();
      const deadline = deadlineOf(options);
      const rhythm = rhythmFrom(start);
      const plain = followWith(id, cursor, () => "");
      let failures = 0;
      let polling = false;
      let at = start;
      // The tick this read belongs to (none: off polling's rhythm).
      let tick: number | undefined = start;
      // The read sent last: when, and the wait it asked.
      let sentAt = start;
      let plan: Plan | undefined;
      const planNow = () => {
        sentAt = Date.now();
        const rtt = rhythm.rtt ?? 0;
        plan = polling
          ? undefined
          : planFor(rhythm, sentAt, rtt, 0, deadline - sentAt - rtt);
      };
      for (;;) {
        yield* sleepUntil(at);
        if (tick !== undefined) rhythm.last = Math.max(rhythm.last, tick);
        planNow();
        const held = plan !== undefined;
        const read = Effect.suspend(() =>
          executionAt(cursor.current, waitQuery(plan)),
        );
        const tried = yield* Effect.result(guarded(read, held, deadline));
        let result: JobResult;
        let now: number;
        if (Result.isFailure(tried)) {
          if (!held || !transient(tried.failure))
            return yield* Effect.fail(tried.failure);
          if (++failures >= 2) polling = true;
          const recovered = yield* recover(rhythm, Date.now(), deadline, plain);
          if (Option.isNone(recovered)) return { latest: undefined };
          const { value, sentAt: s, tick: due } = recovered.value;
          now = Date.now();
          result = value.result;
          if (due !== undefined) answered(rhythm, s, now, due);
          else if (rhythm.rtt === undefined) rhythm.rtt = now - s;
          // Sent late for its tick: the next may go as late for its own.
          const lag = due === undefined ? 0 : s - due;
          tick = tickFrom(rhythm, now - lag);
          at = Math.max(tick, now);
        } else if (Option.isNone(tried.success)) {
          // Cut at the deadline (answered later than due): polling's last
          // check, at the deadline.
          const { result: last } = yield* plain;
          return { latest: last };
        } else {
          const { job, waited } = tried.success.value;
          now = Date.now();
          const asked = plan?.waitMs ?? 0;
          const heldMs = now - sentAt;
          const full = asked > 0 && heldMs >= Math.max(POLL_MS, 0.9 * asked);
          if (job.status === "continued" && cursor.hops < 10_000) {
            cursor.current = job.nextExecutionId;
            cursor.hops++;
            if (!waited || heldMs <= (rhythm.rtt ?? 0) + FOLLOW_SLACK_MS) {
              // Continued before the read arrived: followed at once, as
              // polling's check follows it (its next goes a second after
              // that read's answer).
              if (tick !== undefined) {
                if (!waited) rhythm.rtt = heldMs;
                rhythm.anchor = now + (rhythm.rtt ?? 0) + POLL_MS;
              }
              at = now;
            } else {
              // Polling's first check to reach the server after it (half a
              // round trip ago) reads it, and the next hop a round trip
              // after that check left.
              failures = 0;
              const rtt = rhythm.rtt ?? 0;
              tick = tickFrom(rhythm, now - rtt);
              at = tick + rtt;
              rhythm.anchor = at + rtt + POLL_MS;
            }
            if (at >= deadline) {
              at = deadline;
              tick = undefined;
            }
            continue;
          }
          result = { ...toJobResult(job), id };
          if (!waited) {
            if (tick !== undefined) answered(rhythm, sentAt, now);
            else if (rhythm.rtt === undefined) rhythm.rtt = heldMs;
            tick = at = tickFrom(rhythm, now);
          } else if (!full) {
            // Said held, answered early (a server or proxy that does not
            // hold): polling's next check would go a second after it.
            rhythm.anchor = now + POLL_MS;
            tick = at = rhythm.anchor;
          } else {
            failures = 0;
            if (rhythm.rtt === undefined) {
              rhythm.rtt = Math.max(0, heldMs - asked);
              tick = at = tickFrom(rhythm, now);
            } else if (plan?.tick !== undefined) {
              tick = plan.tick;
              at = Math.max(now, plan.tick);
            } else tick = at = tickFrom(rhythm, now);
          }
        }
        if (isFinal(result) || now >= deadline) return { latest: result };
        if (at >= deadline) {
          at = deadline;
          tick = undefined;
        }
      }
    });

  /** Without `pollMs`: `holdOne`, then the outcome. */
  const waitHeld = (
    id: string,
    cursor: Cursor,
    options: WaitOptions,
  ): Effect.Effect<Json, WaitError> =>
    holdOne(id, cursor, options).pipe(
      Effect.flatMap(({ latest }) =>
        latest === undefined
          ? timedOut(id, options)
          : outcome(id, latest).pipe(
              Effect.flatMap(
                Option.match({
                  onSome: Effect.succeed,
                  onNone: () => timedOut(id, options),
                }),
              ),
            ),
      ),
    );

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
   * round, every id (finished ones included) read in it. One id: as `wait`
   * (`holdOne`). Otherwise each check goes out on a tick of polling's
   * rhythm of rounds (`Rhythm`, its round trip that of a whole round):
   *
   * - `probe` (first, and as long as the server does not support waiting):
   *   polling's round, each read carrying `waitMs=0` (holds nothing; a
   *   server that supports waiting says so).
   * - `multi`: `POST executions/wait` with the current hop of every entry
   *   (at most 100 ids a request, chunks run together), held by the server
   *   until one still running settles, at most until a later tick (answer
   *   due by the deadline). It goes out when polling's round sends its last
   *   reads (`offset` after the tick), so it sees what that round sees.
   *   Held to its end: the next goes out at once; answered without the
   *   wait (cap): on the next tick; early, an execution ended or a hop
   *   continued: at once (a continued hop is followed, as a round follows
   *   it) unless that would be more requests than polling's so far, else
   *   on the next tick. The deadline gets one more read.
   * - `rounds`: polling's round, if the multi-id route turned out missing,
   *   or after two held checks failed with none answered in between.
   *
   * A held check that fails as a restart makes it fail: `recover`, with a
   * plain round. Before returning, entries whose record predates their
   * current hop are read at it (`fresh`), as polling's last round read
   * them.
   */
  const waitAllHeld = (
    ids: readonly string[],
    options: WaitOptions,
  ): Effect.Effect<JobResult[], RequestError> =>
    Effect.suspend(() => {
      if (ids.length === 1) {
        const id = ids[0]!;
        const cursor = cursorAt(id);
        return holdOne(id, cursor, options).pipe(
          Effect.flatMap(({ latest }) =>
            latest === undefined ? follow(id, cursor) : Effect.succeed(latest),
          ),
          Effect.map((r) => [r]),
        );
      }
      return waitMany(ids, options);
    });

  const waitMany = (
    ids: readonly string[],
    options: WaitOptions,
  ): Effect.Effect<JobResult[], RequestError> =>
    Effect.gen(function* () {
      const start = Date.now();
      const deadline = deadlineOf(options);
      const rhythm = rhythmFrom(start);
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
      // Requests sent (hops not counted), and polling's by `t` at least:
      // its first reads, then `ids.length` a round, spread over it (its
      // reads go out early in the round).
      let sent = 0;
      const pollingSent = (t: number) =>
        Math.max(
          Math.min(ids.length, 8),
          (ids.length * (t - start)) / periodOf(rhythm),
        );
      // One read's round trip (the quickest of a round).
      let rtt1: number | undefined;
      /**
       * How long polling's round lasts: its reads, 8 at a time in order,
       * each entry `1 + walks[j]` reads in a row (the hops it follows).
       */
      const pool = (walks?: readonly number[]) => {
        const slots: number[] = Array(Math.min(8, entries.length)).fill(0);
        const starts = entries.map((_, j) => {
          const i = slots.indexOf(Math.min(...slots));
          const startsAt = slots[i]!;
          slots[i] = startsAt + (1 + (walks?.[j] ?? 0)) * (rtt1 ?? 0);
          return startsAt;
        });
        return { starts, length: Math.max(0, ...slots) };
      };
      const roundTime = (walks?: readonly number[]) => pool(walks).length;
      /** A round read every entry: polling's next a second after its end. */
      const roundEnded = (sentAt: number, now: number, tick = sentAt) => {
        answered(rhythm, sentAt, now, tick);
        rhythm.rtt = roundTime();
      };
      // Polling's last reads of a round go out this long after it starts.
      const offsetOf = () => Math.max(0, (rhythm.rtt ?? 0) - (rtt1 ?? 0));

      const round = (list: readonly Entry[], query: () => string) =>
        Effect.suspend(() => {
          sent += list.length;
          return Effect.forEach(
            list,
            (entry) =>
              Effect.suspend(() => {
                const t = Date.now();
                return followWith(entry.id, entry.cursor, query).pipe(
                  Effect.tap((r) => Effect.sync(() => seen(entry, r.result))),
                  Effect.map((r) => ({
                    waited: r.waited,
                    took: Date.now() - t,
                  })),
                );
              }),
            { concurrency: 8 },
          );
        }).pipe(
          Effect.map((reads) => {
            for (const r of reads) rtt1 = Math.min(rtt1 ?? Infinity, r.took);
            return reads.some((r) => r.waited);
          }),
        );
      const plainRound = () => round(entries, () => "");
      /**
       * The statuses to return: entries whose record is stale are read at
       * their current hop first, plainly, as polling's last round read them.
       */
      const fresh = Effect.suspend(() => {
        const stale = entries.filter((e) => e.readAt !== e.cursor.current);
        return stale.length === 0
          ? Effect.sync(snapshot)
          : round(stale, () => "").pipe(Effect.map(snapshot));
      });

      type Multi = {
        waited: boolean;
        advanced: boolean;
        progressed: boolean;
        /** Per entry: 1 if its hop continued (followed). */
        walks: number[];
      };
      /** `null`: the route itself is missing (an older server). */
      const multi = (
        waitMs: number,
      ): Effect.Effect<Multi | null, RequestError> => {
        const distinct = [...new Set(entries.map((e) => e.cursor.current))];
        const chunks: string[][] = [];
        for (let i = 0; i < distinct.length; i += MAX_WAIT_IDS)
          chunks.push(distinct.slice(i, i + MAX_WAIT_IDS));
        sent += chunks.length;
        return Effect.forEach(
          chunks,
          (chunk) =>
            send("POST", "executions/wait", { ids: chunk, waitMs }).pipe(
              Effect.flatMap((reply) => readMulti(chunk, reply)),
            ),
          { concurrency: 8 },
        ).pipe(
          // Not an unknown id: that is a record of the answer.
          Effect.catchIf(
            (e): e is ApiError =>
              e instanceof ApiError && [400, 404, 405].includes(e.status),
            () => Effect.succeed(null),
          ),
          Effect.flatMap((answers) => {
            if (answers === null) return Effect.succeed(null);
            const records = new Map<string, Job | ApiError>();
            for (const answer of answers)
              for (const [id, record] of answer.records)
                records.set(id, record);
            let advanced = false;
            let progressed = false;
            const walks = entries.map(() => 0);
            for (const [j, entry] of entries.entries()) {
              const { cursor } = entry;
              const record = records.get(cursor.current)!;
              if (record instanceof ApiError) return Effect.fail(record);
              if (record.status === "continued" && cursor.hops < 10_000) {
                cursor.current = record.nextExecutionId;
                cursor.hops++;
                advanced = true;
                walks[j] = 1;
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
              walks,
            });
          }),
        );
      };

      if (ids.length === 0) return [];
      let mode: "probe" | "multi" | "rounds" = "probe";
      // Held checks failed with none answered since; from the second on,
      // `rounds`.
      let failures = 0;
      let at = start;
      let tick: number | undefined = start;
      // The last held check was answered without the wait (cap reached):
      // the next goes out `offsetOf()` after its tick.
      let capped = false;
      // The tick the last check went out for; whether this check is for
      // it (sent on it, or following the hops its answer continued into).
      let current = start;
      let onRound = true;
      let following = false;
      // The hops polling's round of `current` follows, per entry (those
      // seen continued for it), and those of the next round.
      let roundWalks: number[] = entries.map(() => 0);
      let nextWalks: number[] | undefined;
      for (;;) {
        yield* sleepUntil(at);
        if (tick !== undefined) {
          rhythm.last = current = tick;
          roundWalks = nextWalks ?? entries.map(() => 0);
          nextWalks = undefined;
        }
        onRound = tick !== undefined || (following && onRound);
        following = false;
        const checkAt = Date.now();
        const offset = capped ? offsetOf() : 0;
        let now: number;
        if (mode !== "multi") {
          const waited = yield* round(
            entries,
            mode === "probe" ? () => "?waitMs=0" : () => "",
          );
          now = Date.now();
          if (tick !== undefined) roundEnded(checkAt, now);
          if (mode === "probe" && waited) mode = "multi";
          if (allFinal() || now >= deadline) return yield* fresh;
          tick = tickFrom(rhythm, now);
          at = tick;
        } else {
          const one = rtt1 ?? 0;
          const plan = planFor(
            rhythm,
            checkAt,
            one,
            offset,
            deadline - checkAt - one,
          );
          const tried = yield* Effect.result(
            guarded(multi(plan?.waitMs ?? 0), plan !== undefined, deadline),
          );
          now = Date.now();
          if (Result.isFailure(tried)) {
            if (plan === undefined || !transient(tried.failure))
              return yield* Effect.fail(tried.failure);
            if (++failures >= 2) mode = "rounds";
            // The plain check: one `POST` that holds nothing (an ordinary
            // request, as a plain read is), sent when polling's round sends
            // its last reads.
            const late = offsetOf();
            const recovered = yield* recover(
              rhythm,
              now,
              deadline,
              multi(0),
              one,
              late,
            );
            if (Option.isNone(recovered)) return yield* fresh;
            now = Date.now();
            const { value: r, sentAt, tick: due } = recovered.value;
            if (r === null) {
              // The route is gone (a rollback): polling's rounds.
              mode = "rounds";
              yield* plainRound();
              now = Date.now();
            }
            if (due !== undefined) rhythm.anchor = due + roundTime() + POLL_MS;
            if ((r === null || !r.advanced) && allFinal()) return yield* fresh;
            if (now >= deadline) return yield* fresh;
            if (r !== null && r.advanced) {
              // Followed at once, as polling's round follows them.
              tick = undefined;
              at = now;
              following = due !== undefined;
            } else {
              // Sent late for its tick: the next may go as late.
              const lag = due === undefined ? 0 : sentAt - (due + late);
              tick = tickFrom(rhythm, now - lag);
              at = Math.max(tick, now);
            }
          } else if (Option.isNone(tried.success)) {
            // Cut at the deadline (answered later than due): one more read.
            yield* multi(0);
            return yield* fresh;
          } else if (tried.success.value === null) {
            // The route is missing: polling's rounds, now and from then on.
            mode = "rounds";
            yield* plainRound();
            const end = Date.now();
            roundEnded(now, end);
            if (allFinal() || end >= deadline) return yield* fresh;
            tick = tickFrom(rhythm, end);
            at = tick;
          } else {
            const r = tried.success.value;
            if (!r.advanced && allFinal()) return yield* fresh;
            if (now >= deadline) return yield* fresh;
            const asked = plan?.waitMs ?? 0;
            const heldMs = now - checkAt;
            const full =
              r.waited && asked > 0 && heldMs >= Math.max(POLL_MS, 0.9 * asked);
            if (full || (r.waited && (r.progressed || r.advanced)))
              failures = 0;
            capped = !r.waited;
            const after = capped ? offsetOf() : 0;
            // A hop that continued while held (not before the check
            // reached the server).
            const walked =
              r.advanced && r.waited && heldMs > one + FOLLOW_SLACK_MS;
            if (onRound && !walked)
              r.walks.forEach((w, j) => (roundWalks[j]! += w));
            // Capped before polling's round sent its last reads: once more
            // for that round, then.
            const last = current + Math.max(0, roundTime(roundWalks) - one);
            const again: boolean =
              capped && onRound && !r.advanced && last > now;
            // Capped, the hops followed: this was polling's round, whose
            // next goes a second after its end.
            if (capped && onRound && !r.advanced && !again)
              rhythm.anchor = now + POLL_MS;
            const next: number = again ? current : tickFrom(rhythm, now);
            const nextAt = again ? last : next + after;
            // Up to 8 ids, a hop that continued while held is followed
            // when polling's first round to reach the server after it does
            // (its last reads, those hops included, `roundTime` after its
            // start). Beyond, at once, polling's rounds modelled.
            if (walked && entries.length > 8) {
              // Followed at once; polling follows them in the round whose
              // read of the entry reaches the server after it continued.
              const { starts } = pool(roundWalks);
              r.walks.forEach((w, j) => {
                if (w === 0) return;
                if (current + starts[j]! + one >= now) roundWalks[j]! += w;
                else (nextWalks ??= entries.map(() => 0))[j]! += w;
              });
              rhythm.anchor = current + roundTime(roundWalks) + POLL_MS;
            }
            if (walked && entries.length <= 8) {
              const length = roundTime(r.walks);
              tick = tickFrom(rhythm, now - one);
              at = tick + Math.max(0, length - one);
              rhythm.anchor = tick + length + POLL_MS;
              nextWalks = r.walks;
            } else if (
              // A hop that had continued before the check reached the
              // server or an execution ended (followed at once, as a
              // round would), or held to its end before polling's next
              // round (rounds longer than 10 s): at once, unless more
              // requests than polling's so far.
              r.advanced ||
              (r.waited && r.progressed) ||
              (full && plan?.tick === undefined)
            ) {
              if (r.advanced && onRound && r.waited && !walked)
                rhythm.anchor = now + one + POLL_MS;
              const chunks = Math.ceil(entries.length / MAX_WAIT_IDS);
              if (sent + chunks <= pollingSent(now)) {
                tick = undefined;
                at = now;
                following = r.advanced;
              } else {
                tick = next;
                at = nextAt;
              }
            } else if (full && plan?.tick !== undefined) {
              tick = plan.tick;
              at = Math.max(now, plan.tick + offset);
            } else {
              tick = next;
              at = nextAt;
            }
          }
        }
        if (at >= deadline) {
          at = deadline;
          tick = undefined;
        }
      }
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
    delete: (program) =>
      request("DELETE", `programs/${segment(program)}`).pipe(
        Effect.flatMap(decode(ProgramDeleted, "delete response")),
      ),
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
  /** See {@link ZyrkClientService.delete}. */
  delete(program: string, signal?: AbortSignal): Promise<ProgramDeleted> {
    return runPromise(this.client.delete(program), signal);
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

/** The head of a stored object as the HTTP headers describe it. */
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
