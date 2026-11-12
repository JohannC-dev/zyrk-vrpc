import { Socket } from "phoenix";
import { Cause, Effect, Queue, Result, Stream } from "effect";
import {
  type Decodable,
  ExecutionEvent,
  Gap,
  decodeWith,
} from "./contracts.js";
import { DecodeError, NetworkError } from "./errors.js";

// Defined in contracts; re-exported for stream users.
export { ExecutionEvent, Gap } from "./contracts.js";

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

const decoder = <S extends Decodable>(schema: S, what: string) =>
  decodeWith(
    schema,
    undefined,
    (message) => new DecodeError({ what, message }),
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
  // The server ends the channel for good (access removed, or closed by the
  // server): phoenix never rejoins a closed channel, so the stream fails
  // once, with the reason, and the socket is closed (no reconnection).
  let closed = false;
  const end = (reason: string, message: string, cause: unknown) => {
    if (closed) return;
    closed = true;
    socket.disconnect();
    handlers.fail(
      new NetworkError({ url: endpoint.toString(), message, cause, reason }),
    );
  };
  // `{available: false}` alone is transient (the service is briefly
  // unreachable, `{available: true}` follows): nothing to do.
  channel.on("status", (raw: unknown) => {
    const status = raw as { available?: unknown; reason?: unknown } | null;
    if (status?.available === false && status.reason === "functions_disabled")
      end(
        "functions_disabled",
        "Functions access was removed from this account: the server closed the stream",
        raw,
      );
  });
  channel.onClose((cause: unknown) =>
    end(
      "channel_closed",
      `The server closed the stream: subscribe again with afterSeq ${cursor ?? "(unset)"}`,
      cause,
    ),
  );
  socket.onError((error) => handlers.transient(error));
  channel.onError((error) => handlers.transient(error));
  socket.connect();
  channel.join().receive("error", (reason: unknown) => {
    const code = (reason as { reason?: unknown } | null)?.reason;
    handlers.fail(
      new NetworkError({
        url: endpoint.toString(),
        message: `Stream join refused: ${JSON.stringify(reason)}`,
        cause: reason,
        ...(typeof code === "string" ? { reason: code } : {}),
      }),
    );
  });
  return {
    close() {
      closed = true;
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
 * stream fails on undecodable payloads, when the server refuses the join,
 * and with a {@link NetworkError} whose `reason` is `functions_disabled`
 * (Functions access removed) or `channel_closed` (the server closed the
 * channel: subscribe again with `afterSeq`). A transient `status`
 * `{available: false}` does not end it. The socket is closed when the
 * stream is interrupted or ends.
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

/**
 * Callback API kept for existing users; errors are tagged `StreamError`s or
 * raw socket errors. After a `NetworkError` with `reason`
 * `functions_disabled` or `channel_closed` the socket is closed and nothing
 * more arrives.
 */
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
