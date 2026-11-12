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
  /**
   * How long the server must keep refusing the key, with no successful join
   * in between, before the stream ends with `invalid_key` (or `unauthorized`).
   * Default 360 000 ms (6 min). See {@link executionEvents}: below the
   * server's longest key sync delay, a key created just before the stream
   * started could end it.
   */
  readonly keyRefusalWindowMs?: number;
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
 * Close code of a connection the server refuses for its key, when asked with
 * `on_refusal=close` (without it, a refused upgrade is an HTTP 403 that a
 * WebSocket client cannot tell from a network failure). A suspicion only:
 * see {@link defaultKeyRefusalWindowMs}.
 */
const refusedKey = 4401;

/**
 * Default of {@link StreamOptions.keyRefusalWindowMs}. The server refuses a
 * key (4401, or a join refused `unauthorized`) when its key table, synced
 * less than 300 s ago, does not hold it: a revoked key, but also a key
 * created after that table's last successful sync (a sync every 15 s,
 * fetched within 10 s; for up to 300 s while the key source cannot be
 * reached) or briefly missing from one sync. After 300 s without a sync the
 * server stops refusing keys (it answers 403, retried as a network failure).
 * So refusals of a valid key cannot last more than 310 s: 360 s = 300 s
 * (staleness bound) + 10 s (fetch timeout) + 2 × 15 s (sync interval) + 20 s
 * margin. A revoked key's stream ends at most one reconnection pause (5 s)
 * after this window.
 */
const defaultKeyRefusalWindowMs = 360_000;

/** Pause before connecting again after a close the client handles (1000, 4401). */
const reconnectDelay = (closes: number) =>
  Math.min(5_000, 500 * 2 ** closes) * (0.5 + Math.random() / 2);

function connect(options: StreamOptions, handlers: Handlers) {
  let cursor = options.afterSeq;
  const window = options.keyRefusalWindowMs ?? defaultKeyRefusalWindowMs;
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
  // this does not depend on it). `checked` is reset when the channel errors,
  // which every lost connection does (phoenix errors the joined channel on
  // any socket close or error).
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
  // key refused for longer than the window, key moved to another account):
  // it fails once, with the reason; the channel is left and the socket
  // closed (no reconnection).
  let closed = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const stop = () => {
    closed = true;
    held = [];
    clearTimeout(timer);
    channel.leave();
    socket.disconnect();
  };
  const fail = (message: string, cause: unknown, reason?: string) => {
    if (closed) return;
    stop();
    handlers.fail(
      new NetworkError({
        url: endpoint.toString(),
        message,
        cause,
        ...(reason === undefined ? {} : { reason }),
      }),
    );
  };
  // `{available: false}` alone is transient (the service is briefly
  // unreachable, `{available: true}` follows): nothing to do.
  channel.on(
    "status",
    gated((raw) => {
      const status = raw as { available?: unknown; reason?: unknown } | null;
      if (status?.available === false && status.reason === "functions_disabled")
        fail(
          "Functions access was removed from this account: the server closed the stream",
          raw,
          "functions_disabled",
        );
    }),
  );
  channel.onClose((cause: unknown) =>
    fail(
      `The server closed the stream: subscribe again with afterSeq ${cursor ?? "(unset)"}`,
      cause,
      "channel_closed",
    ),
  );
  // Phoenix reconnects by itself after a dropped connection (1006, 1012…),
  // not after one the server closed normally (1000: a key changed — revoked,
  // moved to another account — or the server's key table is stale), and at
  // once, in a loop, after a refusal (4401). Those two the client handles:
  // connect again after its own pause, growing while no join succeeds (up
  // to 5 s), reset by a successful join.
  let closes = 0;
  let pending = false;
  const reconnect = () => {
    if (pending) return;
    pending = true;
    socket.disconnect();
    timer = setTimeout(() => {
      pending = false;
      socket.connect();
    }, reconnectDelay(closes++));
  };
  // A refusal of the key (4401, a join refused `unauthorized`) is only a
  // suspicion: a key created or changed less than a key sync ago, a sync
  // glitch, a key table gone stale between connect and join are refused
  // too. The stream ends only when refusals have lasted `window` with no
  // successful join in between; until then it reconnects, silently.
  let refusedSince: number | undefined;
  const refused = (reason: string, message: string, cause: unknown) => {
    const now = Date.now();
    refusedSince ??= now;
    if (now - refusedSince >= window) return fail(message, cause, reason);
    reconnect();
  };
  socket.onClose((event: { code?: number } | undefined) => {
    if (closed || pending) return;
    if (event?.code === refusedKey)
      return refused(
        "invalid_key",
        `The API key is no longer valid (revoked, unknown, or its account is not active): the server refused it for ${Math.round(window / 1000)} s`,
        event,
      );
    if (event?.code === 1000) reconnect();
  });
  // Reported after the close that caused it is handled: nothing is
  // reported while the key is refused (the stream retries silently).
  const transient = (error: unknown) =>
    queueMicrotask(() => {
      if (!closed && refusedSince === undefined) handlers.transient(error);
    });
  socket.onError(transient);
  channel.onError((error) => {
    checked = false;
    transient(error);
  });
  socket.connect();
  channel
    .join()
    .receive("ok", (reply: unknown) => {
      if (closed) return;
      // The account check needs a server that names the account: against
      // one that does not (an older one, during a rollout or rollback), a
      // join is accepted unchecked.
      const named = (reply as { account?: unknown } | null)?.account;
      if (typeof named === "string") {
        account ??= named;
        if (named !== account)
          return fail(
            "The API key now belongs to another account: the stream of the previous account ended (its events are not followed on the new one)",
            reply,
            "account_changed",
          );
      }
      checked = true;
      closes = 0;
      refusedSince = undefined;
      const waiting = held;
      held = [];
      for (const handle of waiting) if (!closed) handle();
    })
    .receive("error", (reason: unknown) => {
      if (closed) return;
      const code = (reason as { reason?: unknown } | null)?.reason;
      const message = `Stream join refused: ${JSON.stringify(reason)}`;
      // `unauthorized`: the key no longer grants the socket as the server's
      // table has it now (revoked, moved, or that table just went stale):
      // the server closes the socket too. Any other refusal is final.
      if (code === "unauthorized") return refused(code, message, reason);
      fail(message, reason, typeof code === "string" ? code : undefined);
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
 *   server's `reason` (`functions_disabled`, `functions_unavailable`);
 * - a {@link NetworkError} whose `reason` is `functions_disabled` (Functions
 *   access removed) or `channel_closed` (the server closed the channel:
 *   subscribe again with `afterSeq`);
 * - a {@link NetworkError} whose `reason` is `invalid_key` (the key was
 *   revoked, replaced or is unknown, or its account is not active) or
 *   `unauthorized` (the same, seen at the join): the server kept refusing
 *   the key for {@link StreamOptions.keyRefusalWindowMs} (default 6 min)
 *   with no successful join in between. A single refusal never ends the
 *   stream: a key created or changed less than a key sync ago, or a server
 *   whose key data is briefly behind, is refused too; the stream retries
 *   (every 5 s at most) and goes on as soon as a join succeeds. A refusal
 *   that the server does not name (a server starting, a network failure,
 *   the connection limit) is retried with no time limit;
 * - a {@link NetworkError} whose `reason` is `account_changed`: a
 *   reconnection joined another account than the first join (the key was
 *   moved to another account). No event of the other account is delivered.
 *   This check needs a server that names the account in its join reply: a
 *   join answered without `account` (an older server, e.g. during a rollout
 *   or rollback) is accepted unchecked.
 *
 * A transient `status` `{available: false}` does not end it. An older
 * server that does not say why it refused a connection gives no
 * `invalid_key`: the stream then keeps reconnecting, as before. The socket
 * is closed and no reconnection happens once the stream is interrupted or
 * has failed.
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
 * raw socket errors (transient: it reconnects by itself). While the server
 * refuses the key (see {@link executionEvents}) nothing is reported: it
 * retries silently, and reports once if the refusal lasts the whole window.
 * After a `NetworkError` (`functions_disabled`, `functions_unavailable`,
 * `channel_closed`, `invalid_key`, `unauthorized`, `account_changed`) the
 * socket is closed and nothing more arrives.
 */
export function subscribeFunctions(options: {
  url: string;
  apiKey: string;
  afterSeq?: number;
  /** See {@link StreamOptions.keyRefusalWindowMs}. */
  keyRefusalWindowMs?: number;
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
