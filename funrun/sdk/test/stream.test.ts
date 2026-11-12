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
 * A WebSocket speaking the server's side of Phoenix Channels v2: it accepts
 * the `functions` join (or refuses it with `refuse`) and lets the test push
 * frames on the channel.
 */
class FakeSocket {
  static instances: FakeSocket[] = [];
  static refuse: unknown = null;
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
  readonly url: string;
  constructor(url: string) {
    this.url = url;
    FakeSocket.instances.push(this);
    setImmediate(() => {
      this.readyState = 1;
      this.onopen?.();
    });
  }
  send(data: string) {
    const [joinRef, ref, topic, event] = JSON.parse(data) as Frame;
    if (topic === "functions" && event === "phx_join") {
      this.joinRef = joinRef;
      const refused = FakeSocket.refuse;
      this.receive([
        joinRef,
        ref,
        topic,
        "phx_reply",
        refused === null
          ? { status: "ok", response: { replay: true } }
          : { status: "error", response: refused },
      ]);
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
  (globalThis as { WebSocket: unknown }).WebSocket = FakeSocket;
});
afterEach(() => {
  (globalThis as { WebSocket: unknown }).WebSocket = original;
});

const options = { url: "https://zyrk.test", apiKey: "thk_test" };

/** The fake socket once the channel is joined. */
async function joined(): Promise<FakeSocket> {
  for (let i = 0; i < 200; i++) {
    const s = FakeSocket.instances.at(-1);
    if (s?.joined) return s;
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
