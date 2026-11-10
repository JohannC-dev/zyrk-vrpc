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
  /** Delay between two status checks, in milliseconds (default 1000). */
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

/** Builds the client service for a gateway URL and API key. */
export const make = (config: ClientConfig): ZyrkClientService => {
  const base = `${config.url.replace(/\/$/, "")}/v1/functions/`;

  const request = Effect.fnUntraced(function* (
    method: string,
    path: string,
    body?: unknown,
  ): Effect.fn.Return<Json, RequestError> {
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
    return yield* decode(Json, `${method} ${path}`)(parsed.value);
  });

  const execution = (id: string) =>
    request("GET", `executions/${segment(id)}`).pipe(
      Effect.flatMap(decode(Job, "execution")),
    );

  /** Follows `nextExecutionId` links; reports under the id asked for. */
  const result = (id: string): Effect.Effect<JobResult, RequestError> => {
    const follow = (
      current: string,
      hops: number,
    ): Effect.Effect<JobResult, RequestError> =>
      execution(current).pipe(
        Effect.flatMap((job) =>
          job.status === "continued" && hops < 10_000
            ? follow(job.nextExecutionId, hops + 1)
            : Effect.succeed({ ...toJobResult(job), id }),
        ),
      );
    return follow(id, 0);
  };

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

  const wait = (id: string, options: WaitOptions = {}) =>
    poll<Json, WaitError>(
      result(id).pipe(
        Effect.flatMap((r): Effect.Effect<Option.Option<Json>, WaitError> => {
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
        }),
      ),
      options,
      () =>
        Effect.fail(
          new WaitTimeout({
            executionId: id,
            timeoutMs: options.timeoutMs ?? 0,
          }),
        ),
    );

  const waitAll = (ids: readonly string[], options: WaitOptions = {}) => {
    const latest = new Map<string, JobResult>();
    const snapshot = () => ids.map((id) => latest.get(id)!);
    const check = Effect.forEach(
      ids.filter((id) => !latest.has(id) || !isFinal(latest.get(id)!)),
      (id) =>
        result(id).pipe(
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
  constructor(config: ClientConfig) {
    this.client = make(config);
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
}
