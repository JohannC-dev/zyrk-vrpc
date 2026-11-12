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

/**
 * Close codes of a connection the server refuses for its key, when asked
 * with `on_refusal=close` (without it, a refused upgrade is an HTTP 403 that
 * a WebSocket client cannot tell from a network failure). Sent only from an
 * up-to-date key table: a server that is starting, or whose table is stale,
 * answers 403 (see the rule in {@link executionEvents}).
 */
const refusals: Record<number, readonly [reason: string, message: string]> = {
  4401: [
    "invalid_key",
    "The API key is no longer valid (revoked or unknown): the server refused the connection",
  ],
  4403: [
    "key_suspended",
    "The account of this API key is suspended: the server refused the connection",
  ],
};

/** Pause before reconnecting after the server closed the connection (1000). */
const reconnectDelay = (closes: number) =>
  Math.min(5_000, 500 * 2 ** closes) * (0.5 + Math.random() / 2);

function connect(options: StreamOptions, handlers: Handlers) {
  let cursor = options.afterSeq;
  const endpoint = new URL("/v1/stream", options.url);
  endpoint.protocol =
    endpoint.protocol === "https:" || endpoint.protocol === "wss:"
      ? "wss:"
      : "ws:";
  const socket = new Socket(endpoint.toString(), {
    params: { api_key: options.apiKey, on_refusal: "close" },
    transport: WebSocket,
  });
  const channel = socket.channel("functions", () =>
    cursor === undefined ? {} : { after_seq: cursor },
  );
  // The account of the first join that named one (an older server names
  // none). Each join's reply is checked before any of its messages is
  // handled: until then they wait in `held` (a server sends the reply first;
  // this does not depend on it).
  let account: string | undefined;
  let checked = false;
  let held: (() => void)[] = [];
  const gated =
    (handle: (raw: unknown) => void) =>
    (raw: unknown): void => {
      if (closed) return;
      if (!checked) return void held.push(() => handle(raw));
      handle(raw);
    };
  channel.on(
    "execution",
    gated((raw) => {
      const result = decodeEvent(raw);
      if (Result.isFailure(result)) return handlers.fail(result.failure);
      const event = result.success;
      if (cursor !== undefined && event.seq <= cursor) return;
      cursor = event.seq;
      handlers.message({ _tag: "Execution", event });
    }),
  );
  channel.on(
    "gap",
    gated((raw) => {
      const result = decodeGap(raw);
      if (Result.isFailure(result)) return handlers.fail(result.failure);
      cursor = result.success.resumeAfter;
      handlers.message({ _tag: "Gap", gap: result.success });
    }),
  );
  // The stream ends for good (access removed, channel closed by the server,
  // key refused, key moved to another account): it fails once, with the
  // reason; the channel is left and the socket closed (no reconnection).
  let closed = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const stop = () => {
    closed = true;
    held = [];
    clearTimeout(timer);
    channel.leave();
    socket.disconnect();
  };
  const end = (reason: string, message: string, cause: unknown) => {
    if (closed) return;
    stop();
    handlers.fail(
      new NetworkError({ url: endpoint.toString(), message, cause, reason }),
    );
  };
  // `{available: false}` alone is transient (the service is briefly
  // unreachable, `{available: true}` follows): nothing to do.
  channel.on(
    "status",
    gated((raw) => {
      const status = raw as { available?: unknown; reason?: unknown } | null;
      if (status?.available === false && status.reason === "functions_disabled")
        end(
          "functions_disabled",
          "Functions access was removed from this account: the server closed the stream",
          raw,
        );
    }),
  );
  channel.onClose((cause: unknown) =>
    end(
      "channel_closed",
      `The server closed the stream: subscribe again with afterSeq ${cursor ?? "(unset)"}`,
      cause,
    ),
  );
  // The client reconnects by itself after a dropped connection, not after
  // one the server closed normally (1000): the server does that when the
  // key changes (revoked, moved to another account) or its key table is
  // stale, and the new connection says what holds now. Reconnect then too,
  // with a growing pause while no join succeeds.
  let closes = 0;
  socket.onClose((event: { code?: number } | undefined) => {
    if (closed) return;
    checked = false;
    const refusal = refusals[event?.code ?? 0];
    if (refusal) return end(refusal[0], refusal[1], event);
    if (event?.code !== 1000) return;
    clearTimeout(timer);
    timer = setTimeout(() => {
      if (closed || socket.connectionState() !== "closed") return;
      socket.disconnect(() => {
        if (!closed) socket.connect();
      });
    }, reconnectDelay(closes++));
  });
  socket.onError((error) => {
    checked = false;
    handlers.transient(error);
  });
  channel.onError((error) => {
    checked = false;
    handlers.transient(error);
  });
  socket.connect();
  channel
    .join()
    .receive("ok", (reply: unknown) => {
      if (closed) return;
      const named = (reply as { account?: unknown } | null)?.account;
      if (typeof named === "string") {
        account ??= named;
        if (named !== account)
          return end(
            "account_changed",
            "The API key now belongs to another account: the stream of the previous account ended (its events are not followed on the new one)",
            reply,
          );
      }
      checked = true;
      closes = 0;
      const waiting = held;
      held = [];
      for (const handle of waiting) if (!closed) handle();
    })
    .receive("error", (reason: unknown) => {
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
      stop();
    },
    get cursor() {
      return cursor;
    },
  };
}

/**
 * Live execution events of the account. Gaps are emitted as values.
 *
 * The stream reconnects by itself after a dropped or closed connection (no
 * network, a server restart or deploy, a connection the server closed) and
 * resumes after the last event. It fails, once, with:
 * - a {@link DecodeError} on an undecodable payload;
 * - a {@link NetworkError} when the server refuses the join, with the
 *   server's `reason` (`unauthorized`, `functions_disabled`,
 *   `functions_unavailable`);
 * - a {@link NetworkError} whose `reason` is `functions_disabled` (Functions
 *   access removed) or `channel_closed` (the server closed the channel:
 *   subscribe again with `afterSeq`);
 * - a {@link NetworkError} whose `reason` is `invalid_key` (the key was
 *   revoked, replaced or is unknown) or `key_suspended` (its account is
 *   suspended): the server refused the connection for this key, which only
 *   a server with an up-to-date view of the keys does. A refusal that
 *   could be temporary (a server starting, a network failure, the
 *   connection limit) never ends the stream: it keeps reconnecting;
 * - a {@link NetworkError} whose `reason` is `account_changed`: a
 *   reconnection joined another account than the first join (the key was
 *   moved to another account). No event of the other account is delivered.
 *
 * A transient `status` `{available: false}` does not end it. An older
 * server that does not say why it refused a connection, or which account a
 * join belongs to, gives neither `invalid_key` nor `account_changed`: the
 * stream then keeps reconnecting, as before. The socket is closed and no
 * reconnection happens once the stream is interrupted or has failed.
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
 * raw socket errors (transient: it reconnects by itself). After a
 * `NetworkError` whose `reason` is `functions_disabled`, `channel_closed`,
 * `invalid_key`, `key_suspended` or `account_changed` (see
 * {@link executionEvents}) the socket is closed and nothing more arrives.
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
