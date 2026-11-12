import assert from "node:assert/strict";
import { afterEach, beforeEach, mock, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { Cause, Effect, Exit, Stream } from "effect";
import { NetworkError } from "../dist/errors.js";
import {
  executionEvents,
  subscribeFunctions as subscribe,
  type FunctionsMessage,
} from "../dist/stream.js";

type Frame = [string | null, string | null, string, string, unknown];

/**
 * What the server does with the next connections, one entry per connection
 * (then `accept`): `accept` opens it and answers the join; `refuse` is a
 * failed upgrade as a WebSocket client sees it (an HTTP 403, a gateway that
 * is down or booting, no network: an error then close 1006, never opened);
 * `close <code>` opens it and closes it at once without answering anything
 * (the gateway's refusal of an invalid key when asked for one: 4401).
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
  /** The behaviour once `script` is used up (`accept` when null). */
  static next: Behaviour | null = null;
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
  /** Frames are not answered (a connection closed by the server's init). */
  muted = false;
  readonly url: string;
  readonly created = Date.now();
  constructor(url: string) {
    this.url = url;
    FakeSocket.instances.push(this);
    const behaviour = FakeSocket.script.shift() ?? FakeSocket.next ?? "accept";
    setImmediate(() => {
      if (behaviour === "refuse") {
        this.readyState = 3;
        this.closed = true;
        this.onerror?.(new Error("upgrade refused"));
        this.onclose?.({ code: 1006, reason: "", wasClean: false });
        return;
      }
      this.readyState = 1;
      if (behaviour !== "accept") this.muted = true;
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
    if (this.closed || this.muted) return;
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
      // The gateway closes the socket of a key it no longer grants.
      if ((refused as { reason?: unknown } | null)?.reason === "unauthorized")
        this.serverClose(1000);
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
  FakeSocket.next = null;
  FakeSocket.afterJoin = null;
  FakeSocket.beforeReply = null;
  (globalThis as { WebSocket: unknown }).WebSocket = FakeSocket;
});
/** Streams the tests leave running, interrupted after each test. */
const running: AbortController[] = [];
/** Subscriptions the tests leave open, closed after each test (an open one
 * would keep reconnecting, and the test process from exiting). */
const open: { close(): void }[] = [];
const subscribeFunctions: typeof subscribe = (o) => {
  const sub = subscribe(o);
  open.push(sub);
  return sub;
};
afterEach(async () => {
  for (const stop of running.splice(0)) stop.abort();
  for (const sub of open.splice(0)) sub.close();
  // The closed sockets' last callbacks run before the fake clock goes: a
  // fake timer id cleared afterwards could be one of the next test's.
  for (let i = 0; i < 6; i++)
    await new Promise<void>((resolve) => setImmediate(resolve));
  mock.timers.reset();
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

// Refusals of the key, on a fake clock. The gateway refuses a key its table
// does not hold (close 4401 at connect, a join refused `unauthorized`), which
// a valid key also gets for a while: created less than a sync ago, missing
// from one sync, a table gone stale between connect and join. The stream
// ends only when refusals last the window (default 6 min) with no
// successful join in between.

const window = 360_000;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
async function flush() {
  for (let i = 0; i < 6; i++) await turn();
}
function fakeClock() {
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
}
/** Advances the fake clock by `ms`, letting the socket's I/O run. */
async function advance(ms: number, step = 50) {
  for (let t = 0; t < ms; t += step) {
    mock.timers.tick(Math.min(step, ms - t));
    await flush();
  }
}
/** Advances the fake clock until `done()`; the fake ms it took. */
async function until(done: () => boolean, max: number, step = 10) {
  const start = Date.now();
  await flush();
  while (!done()) {
    if (Date.now() - start > max) throw new Error(`not within ${max} ms`);
    mock.timers.tick(step);
    await flush();
  }
  return Date.now() - start;
}
const last = () => FakeSocket.instances.at(-1)!;
const isJoined = () => FakeSocket.instances.at(-1)?.joined === true;

function watch(extra: { keyRefusalWindowMs?: number } = {}) {
  const errors: unknown[] = [];
  const events: number[] = [];
  const sub = subscribeFunctions({
    ...options,
    ...extra,
    onEvent: (e) => events.push(e.seq),
    onError: (e) => errors.push(e),
  });
  const fatal = () =>
    errors.filter((e): e is NetworkError => e instanceof NetworkError);
  return { errors, events, sub, fatal };
}

/** The stream joined, then the server closes it (1000) and refuses as `next`. */
async function revokeAfterJoin(next: () => void) {
  await until(isJoined, 1_000);
  next();
  last().serverClose(1000);
  await until(() => FakeSocket.instances.length === 2, 1_000);
}

for (const late of [1_500, 14_000, 60_000, 300_000])
  test(`a key that reaches the gateway ${late / 1000} s after the stream starts just works`, async () => {
    fakeClock();
    FakeSocket.next = { close: 4401 };
    const w = watch();
    await advance(late);
    assert.ok(FakeSocket.instances.length > 1, "it kept trying");
    FakeSocket.next = null;
    const took = await until(isJoined, 5_100);
    assert.ok(took <= 5_100, `joined ${took} ms after the key arrived`);
    last().push("execution", event(1));
    await flush();
    assert.deepEqual(w.events, [1]);
    assert.deepEqual(w.errors, [], "nothing reported while refused");
  });

test("Effect stream: a key that arrives late (14 s) just works", async () => {
  fakeClock();
  FakeSocket.next = { close: 4401 };
  const { got, exit } = follow();
  await advance(14_000);
  FakeSocket.next = null;
  await until(isJoined, 5_100);
  last().push("execution", event(1));
  await flush();
  assert.deepEqual(seqs(got), [1]);
  assert.equal(await settled(exit, 0), "pending");
});

test("a revoked key ends the stream (invalid_key) within the window plus one pause, then nothing", async () => {
  fakeClock();
  FakeSocket.account = "acct-a";
  const w = watch();
  await revokeAfterJoin(() => (FakeSocket.next = { close: 4401 }));
  const first = last().created;
  const before = w.errors.length;
  await until(() => w.fatal().length > 0, window + 10_000, 100);
  const took = Date.now() - first;
  assert.ok(took >= window && took <= window + 5_100, `ended after ${took} ms`);
  assert.equal(w.errors.length, before + 1, "the refusals were not reported");
  assert.equal(w.fatal()[0]!.reason, "invalid_key");
  assert.match(w.fatal()[0]!.message, /no longer valid/);
  const count = FakeSocket.instances.length;
  // A tight loop would make dozens of connections per second.
  assert.ok(count < took / 1_000, `${count} connections in ${took} ms`);
  await advance(30_000, 500);
  assert.equal(FakeSocket.instances.length, count, "no reconnection");
  assert.equal(w.errors.length, before + 1);
});

test("Effect stream: a revoked key fails it with invalid_key", async () => {
  fakeClock();
  const { exit } = follow();
  await revokeAfterJoin(() => (FakeSocket.next = { close: 4401 }));
  await until(() => FakeSocket.instances.length > 30, window, 100);
  await advance(window - 30_000 + 5_100, 200);
  const result = await settled(exit, 0);
  assert.notEqual(result, "pending", "the stream should have ended");
  assert.equal(
    failureOf(result as Exit.Exit<unknown, unknown>).reason,
    "invalid_key",
  );
});

for (const missing of [1_000, 20_000])
  test(`a key missing from the gateway's table for ${missing / 1000} s does not end the stream`, async () => {
    fakeClock();
    const w = watch();
    await until(isJoined, 1_000);
    last().push("execution", event(1));
    await flush();
    await revokeAfterJoin(() => (FakeSocket.next = { close: 4401 }));
    await advance(missing);
    FakeSocket.next = null;
    await until(isJoined, 5_100);
    assert.deepEqual(last().joins.at(-1), { after_seq: 1 });
    last().push("execution", event(2));
    await flush();
    assert.deepEqual(w.events, [1, 2]);
    assert.deepEqual(w.fatal(), []);
  });

test("a successful join resets the window: two refusal periods of 5 min do not end it", async () => {
  fakeClock();
  const w = watch();
  for (let i = 0; i < 2; i++) {
    await revokeAfterJoin(() => (FakeSocket.next = { close: 4401 }));
    await advance(300_000, 200);
    FakeSocket.next = null;
    await until(isJoined, 5_100);
    FakeSocket.instances = [last()];
  }
  await advance(window, 500);
  assert.deepEqual(w.fatal(), []);
});

test("a join refused `unauthorized` (the gateway's table stale between connect and join) is retried silently", async () => {
  fakeClock();
  const w = watch();
  await until(isJoined, 1_000);
  last().push("execution", event(3));
  await flush();
  await revokeAfterJoin(() => (FakeSocket.refuse = { reason: "unauthorized" }));
  const before = w.errors.length;
  await advance(20_000);
  const joins = FakeSocket.instances.reduce((n, s) => n + s.joins.length, 0);
  assert.ok(joins <= 12, `${joins} joins in 20 s`);
  FakeSocket.refuse = null;
  await until(isJoined, 5_100);
  assert.deepEqual(last().joins.at(-1), { after_seq: 3 });
  last().push("execution", event(4));
  await flush();
  assert.deepEqual(w.events, [3, 4]);
  assert.equal(w.errors.length, before, "nothing reported");
});

test("a join refused `unauthorized` for the whole window ends the stream (unauthorized)", async () => {
  fakeClock();
  const w = watch();
  await revokeAfterJoin(() => (FakeSocket.refuse = { reason: "unauthorized" }));
  await until(() => w.fatal().length > 0, window + 10_000, 100);
  assert.equal(w.fatal().length, 1);
  assert.equal(w.fatal()[0]!.reason, "unauthorized");
});

test("subscribeFunctions: any other refused join is reported once and stops (no rejoin loop)", async () => {
  fakeClock();
  FakeSocket.refuse = { reason: "functions_unavailable" };
  const w = watch();
  await advance(30_000, 100);
  assert.equal(w.errors.length, 1);
  assert.equal(w.fatal()[0]!.reason, "functions_unavailable");
  assert.equal(FakeSocket.instances.length, 1);
  assert.equal(FakeSocket.instances[0]!.joins.length, 1);
  assert.ok(FakeSocket.instances[0]!.closed);
});

test("keyRefusalWindowMs: 0 ends at the first 4401; other 4xxx closes are not refusals", async () => {
  fakeClock();
  for (const code of [4403, 4000, 4400]) {
    FakeSocket.instances = [];
    FakeSocket.next = { close: code };
    const w = watch({ keyRefusalWindowMs: 0 });
    await advance(10_000);
    assert.deepEqual(w.fatal(), [], `close ${code}`);
    assert.ok(FakeSocket.instances.length > 3, `close ${code}: reconnects`);
    w.sub.close();
  }
  FakeSocket.next = { close: 4401 };
  const w = watch({ keyRefusalWindowMs: 0 });
  await until(() => w.fatal().length > 0, 1_000);
  assert.equal(w.fatal()[0]!.reason, "invalid_key");
});

test("a dropped connection (1006) is reconnected by phoenix at once, not after the client's pause", async () => {
  fakeClock();
  watch();
  await until(isJoined, 1_000);
  const s = last();
  s.closed = true;
  s.readyState = 3;
  s.onclose?.({ code: 1006, reason: "", wasClean: false });
  const took = await until(() => FakeSocket.instances.length === 2, 1_000, 5);
  assert.ok(took < 100, `reconnected after ${took} ms`);
});

test("server closes (1000): the pause grows to 5 s at most and a successful join resets it", async () => {
  fakeClock();
  watch();
  await until(isJoined, 1_000);
  FakeSocket.script = Array(10).fill({ close: 1000 });
  last().serverClose(1000);
  await until(() => FakeSocket.instances.length === 12 && isJoined(), 60_000);
  const gaps = FakeSocket.instances
    .slice(1)
    .map((s, i) => s.created - FakeSocket.instances[i]!.created);
  assert.ok(Math.max(...gaps) <= 5_050, `pauses ${gaps}`);
  assert.ok(gaps.at(-1)! >= 2_500, `the pause grew: ${gaps}`);
  last().serverClose(1000);
  const took = await until(() => FakeSocket.instances.length === 13, 6_000);
  assert.ok(took <= 520, `after a join the pause is back to 0.5 s: ${took}`);
});

test("closing a subscription cancels its pending reconnection", async () => {
  fakeClock();
  const w = watch();
  await until(isJoined, 1_000);
  last().serverClose(1000);
  await flush();
  w.sub.close();
  await advance(10_000);
  assert.equal(FakeSocket.instances.length, 1);
});
