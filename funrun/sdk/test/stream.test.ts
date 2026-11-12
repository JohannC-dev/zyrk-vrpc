import assert from "node:assert/strict";
import { afterEach, beforeEach, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { Cause, Effect, Exit, Stream } from "effect";
import { NetworkError } from "../dist/errors.js";
import {
  executionEvents,
  subscribeFunctions,
  type FunctionsMessage,
} from "../dist/stream.js";

type Frame = [string | null, string | null, string, string, unknown];

/**
 * What the server does with the next connections, one entry per connection
 * (then `accept`): `accept` opens it and answers the join; `refuse` is a
 * failed upgrade as a WebSocket client sees it (an HTTP 403, a gateway that
 * is down or booting, no network: an error then close 1006, never opened);
 * `close <code>` opens it and closes it at once (the gateway's refusal of an
 * invalid key when asked for one).
 */
type Behaviour = "accept" | "refuse" | { close: number };

/**
 * A WebSocket speaking the server's side of Phoenix Channels v2: it accepts
 * the `functions` join (or refuses it with `refuse`), answering with
 * `account` when set (an older server sends none), and lets the test push
 * frames on the channel.
 */
class FakeSocket {
  static instances: FakeSocket[] = [];
  static refuse: unknown = null;
  static account: string | undefined = undefined;
  static script: Behaviour[] = [];
  /** Pushed right after the join reply, before the test sees the join. */
  static afterJoin: ((s: FakeSocket) => void) | null = null;
  /** Pushed before the join reply (with the new join's ref). */
  static beforeReply: ((s: FakeSocket) => void) | null = null;
  readyState = 0;
  binaryType = "arraybuffer";
  onopen?: () => void;
  onclose?: (event: {
    code: number;
    reason: string;
    wasClean: boolean;
  }) => void;
  onerror?: (error: unknown) => void;
  onmessage?: (event: { data: string }) => void;
  joinRef: string | null = null;
  joined = false;
  closed = false;
  joins: unknown[] = [];
  readonly url: string;
  constructor(url: string) {
    this.url = url;
    FakeSocket.instances.push(this);
    const behaviour = FakeSocket.script.shift() ?? "accept";
    setImmediate(() => {
      if (behaviour === "refuse") {
        this.readyState = 3;
        this.closed = true;
        this.onerror?.(new Error("upgrade refused"));
        this.onclose?.({ code: 1006, reason: "", wasClean: false });
        return;
      }
      this.readyState = 1;
      this.onopen?.();
      if (behaviour !== "accept") this.serverClose(behaviour.close);
    });
  }
  /** The server closes the connection with `code`. */
  serverClose(code: number) {
    if (this.closed) return;
    this.closed = true;
    this.readyState = 2;
    setImmediate(() => {
      this.readyState = 3;
      this.onclose?.({ code, reason: "", wasClean: true });
    });
  }
  send(data: string) {
    if (this.closed) return;
    const [joinRef, ref, topic, event, payload] = JSON.parse(data) as Frame;
    if (topic === "functions" && event === "phx_join") {
      this.joinRef = joinRef;
      this.joins.push(payload);
      const refused = FakeSocket.refuse;
      const account = FakeSocket.account;
      FakeSocket.beforeReply?.(this);
      this.receive([
        joinRef,
        ref,
        topic,
        "phx_reply",
        refused === null
          ? {
              status: "ok",
              response:
                account === undefined
                  ? { replay: true }
                  : { replay: true, account },
            }
          : { status: "error", response: refused },
      ]);
      if (refused === null) FakeSocket.afterJoin?.(this);
      this.joined = refused === null;
    } else if (event === "phx_leave" || event === "heartbeat")
      this.receive([
        joinRef,
        ref,
        topic,
        "phx_reply",
        { status: "ok", response: {} },
      ]);
  }
  close(code = 1000, reason = "") {
    if (this.closed) return;
    this.closed = true;
    // As a WebSocket: closing now, closed when the close event fires.
    this.readyState = 2;
    setImmediate(() => {
      this.readyState = 3;
      this.onclose?.({ code, reason, wasClean: true });
    });
  }
  receive(frame: Frame) {
    setImmediate(() => this.onmessage?.({ data: JSON.stringify(frame) }));
  }
  /** A push of the server on the joined channel. */
  push(event: string, payload: unknown) {
    this.receive([this.joinRef, null, "functions", event, payload]);
  }
}

const original = globalThis.WebSocket;
beforeEach(() => {
  FakeSocket.instances = [];
  FakeSocket.refuse = null;
  FakeSocket.account = undefined;
  FakeSocket.script = [];
  FakeSocket.afterJoin = null;
  FakeSocket.beforeReply = null;
  (globalThis as { WebSocket: unknown }).WebSocket = FakeSocket;
});
/** Streams the tests leave running, interrupted after each test. */
const running: AbortController[] = [];
afterEach(() => {
  for (const stop of running.splice(0)) stop.abort();
  (globalThis as { WebSocket: unknown }).WebSocket = original;
});

const options = { url: "https://zyrk.test", apiKey: "thk_test" };

/** The fake socket once the channel is joined (on connection `after`+). */
async function joined(after = 0, ms = 1_000): Promise<FakeSocket> {
  for (let i = 0; i < ms / 5; i++) {
    const s = FakeSocket.instances.at(-1);
    if (s?.joined && FakeSocket.instances.length > after) return s;
    await sleep(5);
  }
  throw new Error("the stream never joined");
}

const event = (seq: number) => ({
  seq,
  executionId: `e${seq}`,
  workflow: "w",
  program: "p",
  function: "f",
  version: "v",
  attempt: 1,
  createdAt: 0,
  kind: "emitted",
  data: { n: seq },
});

/** Runs `executionEvents` to its end, feeding the server side with `serve`. */
async function run(serve: (s: FakeSocket) => Promise<void> | void) {
  const fiber = Effect.runPromiseExit(
    Stream.runCollect(executionEvents(options)),
  );
  await serve(await joined());
  return fiber;
}

const failureOf = (exit: Exit.Exit<unknown, unknown>) => {
  assert.ok(Exit.isFailure(exit), "the stream should fail");
  const error = Cause.squash(exit.cause);
  assert.ok(error instanceof NetworkError, String(error));
  return error;
};

test("removed Functions access ends the stream with a typed error, socket closed", async () => {
  const exit = await run((s) => {
    s.push("execution", event(1));
    s.push("status", { available: false, reason: "functions_disabled" });
    // What the server does next: it closes the channel.
    s.push("phx_close", {});
  });
  const error = failureOf(await exit);
  assert.equal(error.reason, "functions_disabled");
  assert.match(error.message, /Functions access was removed/);
  assert.deepEqual(error.cause, {
    available: false,
    reason: "functions_disabled",
  });
  assert.equal(FakeSocket.instances.length, 1);
  assert.ok(FakeSocket.instances[0]!.closed);
});

test("a channel closed by the server ends the stream (channel_closed), no reconnection", async () => {
  const exit = await run((s) => {
    s.push("execution", event(7));
    s.push("phx_close", {});
  });
  const error = failureOf(await exit);
  assert.equal(error.reason, "channel_closed");
  assert.match(error.message, /afterSeq 7/);
  await sleep(100);
  assert.equal(FakeSocket.instances.length, 1);
  assert.ok(FakeSocket.instances[0]!.closed);
});

test("a transient {available: false} does not end the stream", async () => {
  const fiber = Effect.runPromise(
    Stream.runCollect(Stream.take(executionEvents(options), 2)),
  );
  const s = await joined();
  s.push("status", { available: false });
  s.push("execution", event(1));
  s.push("status", { available: true });
  s.push("execution", event(2));
  const got = (await fiber) as unknown as FunctionsMessage[];
  assert.deepEqual(
    Array.from(got, (m) => (m._tag === "Execution" ? m.event.seq : null)),
    [1, 2],
  );
});

test("a refused join keeps its NetworkError, with the server's reason", async () => {
  FakeSocket.refuse = { reason: "functions_unavailable" };
  const exit = await Effect.runPromiseExit(
    Stream.runCollect(executionEvents(options)),
  );
  const error = failureOf(exit);
  assert.equal(error.reason, "functions_unavailable");
  assert.match(error.message, /Stream join refused/);
});

test("subscribeFunctions reports removed access once and stops", async () => {
  const errors: unknown[] = [];
  const events: number[] = [];
  subscribeFunctions({
    ...options,
    onEvent: (e) => events.push(e.seq),
    onError: (e) => errors.push(e),
  });
  const s = await joined();
  s.push("execution", event(3));
  s.push("status", { available: false, reason: "functions_disabled" });
  s.push("phx_close", {});
  await sleep(100);
  assert.deepEqual(events, [3]);
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof NetworkError);
  assert.equal((errors[0] as NetworkError).reason, "functions_disabled");
  assert.equal(FakeSocket.instances.length, 1);
  assert.ok(s.closed);
});

test("closing a subscription is not reported as a server close", async () => {
  const errors: unknown[] = [];
  const sub = subscribeFunctions({
    ...options,
    onEvent: () => {},
    onError: (e) => errors.push(e),
  });
  await joined();
  sub.close();
  await sleep(50);
  assert.deepEqual(errors, []);
});

// Key changes. The gateway closes a revoked or moved key's sockets (close
// 1000) and, asked with `on_refusal=close`, answers a connection whose key
// it knows to be invalid with close 4401 (`key_suspended`: 4403).

const seqs = (got: FunctionsMessage[]) =>
  got.map((m) => (m._tag === "Execution" ? m.event.seq : -1));

/** Collects a stream's events while it runs; resolves with its exit. */
function follow() {
  const got: FunctionsMessage[] = [];
  const stop = new AbortController();
  running.push(stop);
  const exit = Effect.runPromiseExit(
    Stream.runForEach(executionEvents(options), (m) =>
      Effect.sync(() => void got.push(m)),
    ),
    { signal: stop.signal },
  );
  return { got, exit };
}

async function settled<A>(promise: Promise<A>, ms: number) {
  return Promise.race([promise, sleep(ms).then(() => "pending" as const)]);
}

test("the connection asks the gateway for a readable refusal", async () => {
  const sub = subscribeFunctions({ ...options, onEvent: () => {} });
  const s = await joined();
  assert.equal(new URL(s.url).searchParams.get("on_refusal"), "close");
  sub.close();
});

test("a revoked key ends the stream (invalid_key), no reconnection afterwards", async () => {
  FakeSocket.account = "acct-a";
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(1));
  await sleep(20);
  // Revocation: the server closes the socket; the reconnection is refused.
  FakeSocket.script = [{ close: 4401 }];
  s.serverClose(1000);
  const result = await settled(exit, 3_000);
  assert.notEqual(result, "pending", "the stream should have ended");
  const error = failureOf(result as Exit.Exit<unknown, unknown>);
  assert.equal(error.reason, "invalid_key");
  assert.match(error.message, /no longer valid/);
  assert.deepEqual(seqs(got), [1]);
  const count = FakeSocket.instances.length;
  assert.equal(count, 2);
  await sleep(700);
  assert.equal(FakeSocket.instances.length, count, "no reconnection");
});

test("a suspended account ends the stream (key_suspended)", async () => {
  FakeSocket.script = [{ close: 4403 }];
  const { exit } = follow();
  const result = await settled(exit, 1_000);
  assert.notEqual(result, "pending");
  const error = failureOf(result as Exit.Exit<unknown, unknown>);
  assert.equal(error.reason, "key_suspended");
  await sleep(300);
  assert.equal(FakeSocket.instances.length, 1);
});

test("subscribeFunctions reports a revoked key once and stops", async () => {
  const errors: unknown[] = [];
  subscribeFunctions({
    ...options,
    onEvent: () => {},
    onError: (e) => errors.push(e),
  });
  const s = await joined();
  FakeSocket.script = [{ close: 4401 }];
  s.serverClose(1000);
  await sleep(2_000);
  const fatal = errors.filter((e) => e instanceof NetworkError);
  assert.equal(fatal.length, 1);
  assert.equal((fatal[0] as NetworkError).reason, "invalid_key");
  const count = FakeSocket.instances.length;
  await sleep(700);
  assert.equal(FakeSocket.instances.length, count);
});

test("a gateway restart (closed, then refused connects while it boots) does not end the stream", async () => {
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(1));
  await sleep(20);
  // Drained (1012), then down or booting: upgrades refused (an HTTP 403
  // while the key table loads is not the invalid-key close).
  FakeSocket.script = Array(6).fill("refuse");
  s.serverClose(1012);
  const back = await joined(7, 5_000);
  assert.deepEqual(back.joins.at(-1), { after_seq: 1 });
  back.push("execution", event(2));
  await sleep(50);
  assert.equal(await settled(exit, 10), "pending");
  assert.deepEqual(seqs(got), [1, 2]);
  await Effect.runPromise(Effect.void);
});

test("connections closed by the server (1000) reconnect: a stale key table or a key sync that keeps the key", async () => {
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(4));
  await sleep(20);
  FakeSocket.script = ["refuse", "refuse"];
  s.serverClose(1000);
  const back = await joined(3, 8_000);
  assert.deepEqual(back.joins.at(-1), { after_seq: 4 });
  back.push("execution", event(5));
  await sleep(50);
  assert.equal(await settled(exit, 10), "pending");
  assert.deepEqual(seqs(got), [4, 5]);
});

test("the network down for a while, then back: the stream continues", async () => {
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(1));
  await sleep(20);
  // About 1.3 s of refused connections (the client's backoff).
  FakeSocket.script = Array(8).fill("refuse");
  s.onclose?.({ code: 1006, reason: "", wasClean: false });
  s.closed = true;
  const back = await joined(9, 8_000);
  back.push("execution", event(2));
  await sleep(50);
  assert.equal(await settled(exit, 10), "pending");
  assert.deepEqual(seqs(got), [1, 2]);
});

for (const [order, code] of [
  ["after", 1000],
  ["before", 1000],
  ["after", 1006],
] as const)
  test(`a key moved to another account ends the stream before any of its events (event ${order} the join reply, close ${code})`, async () => {
    FakeSocket.account = "acct-a";
    const { got, exit } = follow();
    const s = await joined();
    s.push("execution", event(1));
    await sleep(20);
    FakeSocket.account = "acct-b";
    const pushB = (b: FakeSocket) => b.push("execution", event(99));
    if (order === "after") FakeSocket.afterJoin = pushB;
    else FakeSocket.beforeReply = pushB;
    // 1000: the gateway closes the moved key's socket; 1006: the connection
    // drops (network, restart) while the key moves.
    s.serverClose(code);
    const result = await settled(exit, 3_000);
    assert.notEqual(result, "pending", "the stream should have ended");
    const error = failureOf(result as Exit.Exit<unknown, unknown>);
    assert.equal(error.reason, "account_changed");
    assert.deepEqual(seqs(got), [1], "no event of the new account");
    const count = FakeSocket.instances.length;
    await sleep(700);
    assert.equal(FakeSocket.instances.length, count, "no reconnection");
  });

test("subscribeFunctions reports a moved key once, without its events", async () => {
  FakeSocket.account = "acct-a";
  const errors: unknown[] = [];
  const events: number[] = [];
  subscribeFunctions({
    ...options,
    onEvent: (e) => events.push(e.seq),
    onError: (e) => errors.push(e),
  });
  const s = await joined();
  FakeSocket.account = "acct-b";
  FakeSocket.afterJoin = (b) => b.push("execution", event(99));
  s.serverClose(1000);
  await sleep(2_000);
  assert.deepEqual(events, []);
  const fatal = errors.filter((e) => e instanceof NetworkError);
  assert.equal(fatal.length, 1);
  assert.equal((fatal[0] as NetworkError).reason, "account_changed");
});

test("an older gateway (no account in the join reply): a reconnection never fails", async () => {
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(1));
  await sleep(20);
  s.serverClose(1000);
  const back = await joined(1, 3_000);
  back.push("execution", event(2));
  await sleep(50);
  assert.equal(await settled(exit, 10), "pending");
  assert.deepEqual(seqs(got), [1, 2]);
});

test("a gateway upgraded during the stream (the account appears) does not fail it", async () => {
  const { got, exit } = follow();
  const s = await joined();
  s.push("execution", event(1));
  await sleep(20);
  FakeSocket.account = "acct-a";
  s.serverClose(1012);
  const back = await joined(1, 3_000);
  back.push("execution", event(2));
  await sleep(20);
  back.serverClose(1012);
  const again = await joined(2, 3_000);
  again.push("execution", event(3));
  await sleep(50);
  assert.equal(await settled(exit, 10), "pending");
  assert.deepEqual(seqs(got), [1, 2, 3]);
});

test("subscribeFunctions: closing it stops a pending reconnection", async () => {
  const sub = subscribeFunctions({ ...options, onEvent: () => {} });
  const s = await joined();
  s.serverClose(1000);
  await sleep(20);
  sub.close();
  await sleep(2_000);
  assert.equal(FakeSocket.instances.length, 1);
});
