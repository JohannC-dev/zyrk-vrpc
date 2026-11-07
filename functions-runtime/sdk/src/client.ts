import {
  Cause,
  Config,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Redacted,
  Schedule,
  Schema,
} from "effect";
import { decode, Job, Json } from "./contracts.js";
import {
  ApiError,
  ConfigError,
  DecodeError,
  ExecutionEnded,
  ExecutionFailed,
  Failure,
  NetworkError,
} from "./errors.js";

export * from "./errors.js";

export interface ClientConfig {
  readonly url: string;
  readonly apiKey: string;
}
export interface StartInput {
  readonly function: string;
  readonly args: Json;
  readonly onComplete?: string;
  readonly requestId?: string;
}
export interface WaitOptions {
  /** Delay between two status checks, in milliseconds (default 1000). */
  readonly pollMs?: number;
}

/** Errors of a single HTTP call to the service. */
export type RequestError = NetworkError | ApiError | DecodeError;
/** Errors of waiting for an execution result. */
export type WaitError = RequestError | ExecutionFailed | ExecutionEnded;

export interface ZyrkClientService {
  request(
    method: string,
    path: string,
    body?: unknown,
  ): Effect.Effect<Json, RequestError>;
  deploy(
    program: string,
    code: string,
    options?: { readonly force?: boolean },
  ): Effect.Effect<Json, RequestError>;
  /** Starts an execution and returns its id. */
  start(
    program: string,
    input: StartInput,
  ): Effect.Effect<string, RequestError>;
  execution(id: string): Effect.Effect<Job, RequestError>;
  /** Polls until the execution (following continuations) produces a result. */
  wait(id: string, options?: WaitOptions): Effect.Effect<Json, WaitError>;
  run(
    program: string,
    input: Omit<StartInput, "onComplete">,
    options?: WaitOptions,
  ): Effect.Effect<Json, WaitError>;
  acknowledge(id: string): Effect.Effect<Json, RequestError>;
  cancel(id: string): Effect.Effect<Json, RequestError>;
  pause(program: string, paused?: boolean): Effect.Effect<Json, RequestError>;
  inspect(program: string): Effect.Effect<Json, RequestError>;
}

const ServerError = Schema.Struct({
  error: Schema.Union([Schema.String, Failure]),
});
const Started = Schema.Struct({ id: Schema.String });

const apiError = (status: number, body: unknown): ApiError => {
  const parsed = Schema.decodeUnknownOption(ServerError)(body);
  if (Option.isNone(parsed))
    return new ApiError({
      status,
      code: `http_${status}`,
      message: `HTTP ${status}`,
      body,
    });
  const error = parsed.value.error;
  return typeof error === "string"
    ? new ApiError({ status, code: error, message: error, body })
    : new ApiError({
        status,
        code: error.code,
        message: error.message,
        failure: error,
        body,
      });
};

const segment = encodeURIComponent;

/** Builds the client service for a given gateway URL and API key. */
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
          message: `${method} ${url}: ${cause instanceof Error ? cause.message : String(cause)}`,
          cause,
        }),
    });
    let parsed: unknown;
    try {
      parsed = response.text === "" ? null : JSON.parse(response.text);
    } catch {
      if (!response.ok) return yield* apiError(response.status, response.text);
      return yield* new DecodeError({
        what: `${method} ${path}`,
        message: "Response body is not JSON",
      });
    }
    if (!response.ok) return yield* apiError(response.status, parsed);
    return yield* decode(Json, `${method} ${path}`)(parsed);
  });

  const execution = (id: string) =>
    request("GET", `executions/${segment(id)}`).pipe(
      Effect.flatMap(decode(Job, "execution")),
    );

  const start = (program: string, input: StartInput) =>
    request("POST", `programs/${segment(program)}/invoke`, {
      ...input,
      requestId: input.requestId ?? crypto.randomUUID(),
    }).pipe(
      Effect.flatMap(decode(Started, "start response")),
      Effect.map((started) => started.id),
    );

  const wait = (id: string, options: WaitOptions = {}) => {
    let current = id;
    // One status check; continuations are followed immediately.
    const check: Effect.Effect<Option.Option<Json>, WaitError> = Effect.suspend(
      () => execution(current),
    ).pipe(
      Effect.flatMap((job): Effect.Effect<Option.Option<Json>, WaitError> => {
        switch (job.status) {
          case "continued":
            current = job.nextExecutionId;
            return check;
          case "succeeded":
            return Effect.succeed(Option.some(job.result));
          case "failed":
            return Effect.fail(
              new ExecutionFailed({ executionId: job.id, failure: job.error }),
            );
          case "cancelled":
          case "expired":
          case "acknowledged":
            return Effect.fail(
              new ExecutionEnded({ executionId: job.id, status: job.status }),
            );
          case "queued":
          case "running":
            return Effect.succeed(Option.none());
        }
      }),
    );
    return check.pipe(
      Effect.repeat({
        schedule: Schedule.spaced(options.pollMs ?? 1000),
        until: Option.isSome,
      }),
      Effect.flatMap((result) =>
        Option.isSome(result) ? Effect.succeed(result.value) : Effect.never,
      ),
    );
  };

  return {
    request,
    deploy: (program, code, options = {}) =>
      request("PUT", `programs/${segment(program)}`, {
        code,
        force: options.force ?? false,
      }),
    start,
    execution,
    wait,
    run: (program, input, options) =>
      start(program, input).pipe(Effect.flatMap((id) => wait(id, options))),
    acknowledge: (id) => request("POST", `executions/${segment(id)}/ack`, {}),
    cancel: (id) => request("POST", `executions/${segment(id)}/cancel`, {}),
    pause: (program, paused = true) =>
      request("POST", `programs/${segment(program)}/pause`, { paused }),
    inspect: (program) => request("GET", `programs/${segment(program)}`),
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
 * error classes from `./errors` (`ApiError`, `NetworkError`, ...).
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
    options: { force?: boolean } = {},
  ): Promise<Json> {
    return runPromise(this.client.deploy(program, code, options));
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
  wait(
    id: string,
    options: { signal?: AbortSignal; pollMs?: number } = {},
  ): Promise<Json> {
    return runPromise(this.client.wait(id, options), options.signal);
  }
  run(
    program: string,
    input: { function: string; args: Json; requestId?: string },
    options: { signal?: AbortSignal; pollMs?: number } = {},
  ): Promise<Json> {
    return runPromise(this.client.run(program, input, options), options.signal);
  }
  acknowledge(id: string): Promise<Json> {
    return runPromise(this.client.acknowledge(id));
  }
  cancel(id: string): Promise<Json> {
    return runPromise(this.client.cancel(id));
  }
  pause(program: string, paused = true): Promise<Json> {
    return runPromise(this.client.pause(program, paused));
  }
  inspect(program: string): Promise<Json> {
    return runPromise(this.client.inspect(program));
  }
}
