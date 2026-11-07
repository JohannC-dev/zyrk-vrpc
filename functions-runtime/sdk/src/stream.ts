import { Socket } from "phoenix";
import { Cause, Effect, Queue, Result, Schema, Stream } from "effect";
import { Json } from "./contracts.js";
import { DecodeError, NetworkError } from "./errors.js";

export const ExecutionEvent = Schema.Struct({
  seq: Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0)),
  executionId: Schema.String,
  workflow: Schema.String,
  program: Schema.String,
  function: Schema.String,
  version: Schema.String,
  attempt: Schema.Number,
  createdAt: Schema.Number,
  kind: Schema.Literals([
    "queued",
    "running",
    "succeeded",
    "failed",
    "cancelled",
    "expired",
    "acknowledged",
    "emitted",
    "continued",
  ]),
  data: Json,
});
export type ExecutionEvent = typeof ExecutionEvent.Type;

/** Events between `resumeAfter` and `headSeq` were dropped by the server. */
export const Gap = Schema.Struct({
  resumeAfter: Schema.Number,
  headSeq: Schema.Number,
});
export type Gap = typeof Gap.Type;

export type FunctionsMessage =
  | { readonly _tag: "Execution"; readonly event: ExecutionEvent }
  | { readonly _tag: "Gap"; readonly gap: Gap };

export type StreamError = DecodeError | NetworkError;

export interface StreamOptions {
  readonly url: string;
  readonly apiKey: string;
  /** Resume after this sequence number. */
  readonly afterSeq?: number;
}

interface Handlers {
  message(message: FunctionsMessage): void;
  /** Fatal: the subscription cannot continue. */
  fail(error: StreamError): void;
  /** Transient socket error; phoenix reconnects and rejoins from the cursor. */
  transient(error: unknown): void;
}

const decoder =
  <S extends Schema.Codec<any, unknown>>(schema: S, what: string) =>
  (raw: unknown): Result.Result<S["Type"], DecodeError> =>
    Schema.decodeUnknownResult(schema)(raw).pipe(
      Result.mapError(
        (error) => new DecodeError({ what, message: error.message }),
      ),
    );
const decodeEvent = decoder(ExecutionEvent, "execution event");
const decodeGap = decoder(Gap, "stream gap");

function connect(options: StreamOptions, handlers: Handlers) {
  let cursor = options.afterSeq;
  const endpoint = new URL("/v1/stream", options.url);
  endpoint.protocol =
    endpoint.protocol === "https:" || endpoint.protocol === "wss:"
      ? "wss:"
      : "ws:";
  const socket = new Socket(endpoint.toString(), {
    params: { api_key: options.apiKey },
    transport: WebSocket,
  });
  const channel = socket.channel("functions", () =>
    cursor === undefined ? {} : { after_seq: cursor },
  );
  channel.on("execution", (raw: unknown) => {
    const result = decodeEvent(raw);
    if (Result.isFailure(result)) return handlers.fail(result.failure);
    const event = result.success;
    if (cursor !== undefined && event.seq <= cursor) return;
    cursor = event.seq;
    handlers.message({ _tag: "Execution", event });
  });
  channel.on("gap", (raw: unknown) => {
    const result = decodeGap(raw);
    if (Result.isFailure(result)) return handlers.fail(result.failure);
    cursor = result.success.resumeAfter;
    handlers.message({ _tag: "Gap", gap: result.success });
  });
  socket.onError((error) => handlers.transient(error));
  channel.onError((error) => handlers.transient(error));
  socket.connect();
  channel.join().receive("error", (reason: unknown) =>
    handlers.fail(
      new NetworkError({
        url: endpoint.toString(),
        message: `Stream join refused: ${JSON.stringify(reason)}`,
        cause: reason,
      }),
    ),
  );
  return {
    close() {
      channel.leave();
      socket.disconnect();
    },
    get cursor() {
      return cursor;
    },
  };
}

/**
 * Live execution events of the account. Gaps are emitted as values; the
 * stream fails on undecodable payloads or when the server refuses the join.
 * The socket is closed when the stream is interrupted or ends.
 */
export const executionEvents = (
  options: StreamOptions,
): Stream.Stream<FunctionsMessage, StreamError> =>
  Stream.callback<FunctionsMessage, StreamError>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() =>
        connect(options, {
          message: (message) => void Queue.offerUnsafe(queue, message),
          fail: (error) => void Queue.failCauseUnsafe(queue, Cause.fail(error)),
          transient: () => {},
        }),
      ),
      (connection) => Effect.sync(() => connection.close()),
    ),
  );

/** Callback API kept for existing users; errors are tagged `StreamError`s or raw socket errors. */
export function subscribeFunctions(options: {
  url: string;
  apiKey: string;
  afterSeq?: number;
  onEvent: (event: ExecutionEvent) => void;
  onGap?: (gap: Gap) => void;
  onError?: (error: unknown) => void;
}) {
  return connect(options, {
    message: (message) =>
      message._tag === "Execution"
        ? options.onEvent(message.event)
        : options.onGap?.(message.gap),
    fail: (error) => options.onError?.(error),
    transient: (error) => options.onError?.(error),
  });
}
