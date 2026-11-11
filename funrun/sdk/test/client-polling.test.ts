/**
 * Request counts of `wait` / `waitAll` under fake timers: every GET counts
 * against the per-minute quota at the gateway (60 a minute by default, which
 * one check a second just fits), so a wait never costs more requests than it
 * did, and reports at the same time. `fetch` is stubbed and jobs advance with
 * the mocked clock.
 *
 * Two servers: `old` ignores `waitMs` (an older gateway or funrun, or a cap
 * reached: no `x-functions-waited`), `new` holds reads as funrun does
 * (`GET executions/{id}?waitMs=`, `POST executions/wait`).
 */
import { test, mock, beforeEach, afterEach } from "node:test";
import assert from "node:assert/strict";
import { ApiError, FunctionsClient, WaitTimeout } from "../dist/client.js";

const realImmediate = setImmediate;
const realFetch = globalThis.fetch;

/** Execution records by id, as a function of the ms elapsed since start. */
const jobs = new Map<string, (elapsed: number) => unknown>();
let requests = 0;
let t0 = 0;
/** `misbehaving`: says it waited, answers at once. `nomulti`: no `POST executions/wait`. */
let server: "old" | "new" | "misbehaving" | "nomulti" = "old";
/** Paths and queries asked, in order. */
let asked: string[] = [];
/** When each request was sent (ms since t0). */
let sentAt: number[] = [];

const record = (id: string, extra: object) => ({
  id,
  program: "p",
  version: "v",
  workflow: "wf",
  function: "f",
  createdAt: 1,
  attempt: 1,
  usage: { cpuMs: 1, wallMs: 2, readBytes: 3, hostOps: 4, peakHeapBytes: 5 },
  ...extra,
});

const reply = (status: number, value: unknown, waited = false) =>
  ({
    status,
    ok: status >= 200 && status < 300,
    ...(waited ? { headers: new Headers({ "x-functions-waited": "1" }) } : {}),
    text: async () => JSON.stringify(value),
  }) as Response;

const statusOf = (r: unknown) => (r as { status: string }).status;
const pending = (r: unknown) =>
  statusOf(r) === "queued" || statusOf(r) === "running";
const tick = () => new Promise((r) => setTimeout(r, 10));

/** Holds until `done()` or `ms` (at most 10 s) elapse; rejects on abort. */
const hold = async (
  ms: number,
  done: () => boolean,
  signal?: AbortSignal | null,
) => {
  const until = Date.now() + Math.min(ms, 10_000);
  while (!done() && Date.now() < until) {
    if (signal?.aborted) throw new DOMException("aborted", "AbortError");
    await tick();
  }
  if (signal?.aborted) throw new DOMException("aborted", "AbortError");
};

/** The `new` server's answers (funrun behind the gateway that opts in). */
const held = async (
  path: string,
  url: URL,
  init: RequestInit | undefined,
): Promise<Response> => {
  const now = () => Date.now() - t0;
  const exec = /\/v1\/functions\/executions\/([^/]+)$/.exec(path);
  if (init?.method === "POST" && path.endsWith("/executions/wait")) {
    if (server === "nomulti")
      return reply(404, { error: "execution_not_found" });
    const { ids, waitMs } = JSON.parse(String(init.body)) as {
      ids: string[];
      waitMs: number;
    };
    const read = () =>
      ids.map((id) => {
        return jobs.get(id)?.(now()) ?? { id, error: "execution_not_found" };
      });
    const first = read();
    const holds =
      first.every(
        (r) => !("error" in (r as object)) && statusOf(r) !== "continued",
      ) && first.some(pending);
    if (holds && waitMs > 0 && server !== "misbehaving")
      await hold(
        waitMs,
        () => read().some((r, i) => pending(first[i]) && !pending(r)),
        init.signal,
      );
    return reply(200, { executions: read(), waited: true }, true);
  }
  if (exec) {
    const make = jobs.get(decodeURIComponent(exec[1]!));
    if (!make || make(now()) === undefined)
      return reply(404, { error: "execution_not_found" });
    const wait = url.searchParams.get("waitMs");
    if (wait === null) return reply(200, make(now()));
    if (server !== "misbehaving")
      await hold(Number(wait), () => !pending(make(now())), init?.signal);
    return reply(200, make(now()), true);
  }
  return reply(404, { error: "not_found" });
};

/** A job that runs for `ms`, then succeeds with `result`. */
const single = (id: string, ms: number, result: unknown = 1) =>
  jobs.set(id, (elapsed) =>
    elapsed < ms
      ? record(id, { status: "running" })
      : record(id, { status: "succeeded", result }),
  );

/**
 * A chain `id`, `id.1` … `id.hops`: hop `i` continues at `(i+1)·ms/(hops+1)`,
 * the last one succeeds at `ms`.
 */
const chain = (id: string, hops: number, ms: number) => {
  const name = (i: number) => (i === 0 ? id : `${id}.${i}`);
  for (let i = 0; i <= hops; i++) {
    const endsAt = ((i + 1) * ms) / (hops + 1);
    jobs.set(name(i), (elapsed) =>
      elapsed < endsAt
        ? record(name(i), { status: "running" })
        : i < hops
          ? record(name(i), {
              status: "continued",
              nextExecutionId: name(i + 1),
            })
          : record(name(i), { status: "succeeded", result: hops }),
    );
  }
};

const client = new FunctionsClient({
  url: "http://gateway.test",
  apiKey: "thk_test",
});

beforeEach(() => {
  jobs.clear();
  requests = 0;
  server = "old";
  asked = [];
  sentAt = [];
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  t0 = Date.now();
  globalThis.fetch = (async (input: string | URL, init?: RequestInit) => {
    requests++;
    const url = new URL(String(input));
    const path = url.pathname;
    asked.push(`${init?.method ?? "GET"} ${path}${url.search}`);
    sentAt.push(Date.now() - t0);
    if (server !== "old") return held(path, url, init);
    const exec = /\/v1\/functions\/executions\/([^/]+)$/.exec(path);
    if (exec) {
      const make = jobs.get(decodeURIComponent(exec[1]!));
      return make
        ? reply(200, make(Date.now() - t0))
        : reply(404, { error: "execution_not_found" });
    }
    if (path.endsWith("/limited"))
      return reply(429, {
        error: { kind: "limit", code: "rate_limited", message: "slow down" },
      });
    return reply(404, { error: "not_found" });
  }) as typeof fetch;
});
afterEach(() => {
  globalThis.fetch = realFetch;
  mock.timers.reset();
});

const flush = async () => {
  for (let i = 0; i < 8; i++) await new Promise((r) => realImmediate(r));
};

/** Runs `call` to the end, moving the fake clock 10 ms at a time. */
const drive = async <T>(call: () => Promise<T>) => {
  let settled: { ok: true; value: T } | { ok: false; error: unknown } | null =
    null;
  call().then(
    (value) => (settled = { ok: true, value }),
    (error) => (settled = { ok: false, error }),
  );
  await flush();
  while (settled === null) {
    mock.timers.tick(10);
    await flush();
  }
  const done = settled as
    | { ok: true; value: T }
    | { ok: false; error: unknown };
  return { ...done, requests, elapsed: Date.now() - t0 };
};

/**
 * Counts measured on the previous client (fixed 1000 ms poll, chain walked
 * from its first id on every poll), same scenarios, same fake clock.
 */
const BEFORE = {
  noop: 2,
  fiveSeconds: 6,
  sixtySeconds: 61,
  chain1: 11,
  chain3: 18,
  chain10: 42,
  bunched: 5,
  waitAll20: 217,
} as const;
/** Counts now: pinned, so that walking a chain again shows. */
const AFTER = {
  noop: 2,
  fiveSeconds: 6,
  sixtySeconds: 61,
  chain1: 8,
  chain3: 10,
  chain10: 17,
  bunched: 5,
  waitAll20: 155,
} as const;

const report: Record<string, { before: number; after: number; ms: number }> =
  {};
const check = (
  name: keyof typeof BEFORE,
  run: { requests: number; elapsed: number },
) => {
  report[name] = { before: BEFORE[name], after: run.requests, ms: run.elapsed };
  assert.equal(run.requests, AFTER[name], name);
  assert.ok(run.requests <= BEFORE[name], `${name}: ${run.requests}`);
};

test("a no-op job is reported at the first poll, as before", async () => {
  single("n", 50, { ok: true });
  const run = await drive(() => client.wait("n"));
  assert.deepEqual(run.ok && run.value, { ok: true });
  assert.equal(run.elapsed, 1_000);
  check("noop", run);
});

test("a 5 s job costs the same requests", async () => {
  single("five", 5_000);
  const run = await drive(() => client.wait("five"));
  assert.equal(run.ok, true);
  assert.equal(run.elapsed, 5_000);
  check("fiveSeconds", run);
});

test("a 60 s job stays within 61 requests", async () => {
  single("sixty", 60_000);
  const run = await drive(() => client.wait("sixty"));
  assert.equal(run.ok, true);
  assert.equal(run.elapsed, 60_000);
  check("sixtySeconds", run);
});

for (const [hops, key] of [
  [1, "chain1"],
  [3, "chain3"],
  [10, "chain10"],
] as const)
  test(`a chain of ${hops} hop(s) resumes from the last hop`, async () => {
    chain(`c${hops}`, hops, 6_000);
    const run = await drive(() => client.wait(`c${hops}`));
    assert.deepEqual(run.ok && run.value, hops);
    assert.equal(run.elapsed, 6_000);
    check(key, run);
    assert.ok(run.requests < BEFORE[key]);
  });

test("a chain whose hops all end between two polls costs the same", async () => {
  const ends = [1_800, 1_850, 1_900];
  const name = (i: number) => (i === 0 ? "b" : `b.${i}`);
  ends.forEach((end, i) =>
    jobs.set(name(i), (elapsed) =>
      elapsed < end
        ? record(name(i), { status: "running" })
        : i < ends.length - 1
          ? record(name(i), {
              status: "continued",
              nextExecutionId: name(i + 1),
            })
          : record(name(i), { status: "succeeded", result: "B" }),
    ),
  );
  const run = await drive(() => client.wait("b"));
  assert.deepEqual(run.ok && run.value, "B");
  assert.equal(run.elapsed, 2_000);
  check("bunched", run);
});

test("waitAll over 20 executions resumes each chain", async () => {
  const ids = Array.from({ length: 20 }, (_, k) => `a${k}`);
  ids.forEach((id, k) =>
    k % 4 === 0 ? chain(id, 3, 300 * (k + 1)) : single(id, 300 * (k + 1), k),
  );
  const run = await drive(() => client.waitAll(ids));
  assert.equal(run.ok, true);
  const results = run.ok ? run.value : [];
  assert.deepEqual(
    results.map((r) => [r.id, r.status, r.status === "succeeded" && r.result]),
    ids.map((id, k) => [id, "succeeded", k % 4 === 0 ? 3 : k]),
  );
  assert.equal(run.elapsed, 6_000);
  check("waitAll20", run);
  assert.ok(run.requests < BEFORE.waitAll20);
});

test("waitAll reports the statuses of its last round", async () => {
  // Finished at 500 ms, acknowledged elsewhere at 1500 ms, while the other
  // execution still runs: reported as acknowledged, as before.
  jobs.set("early", (elapsed) =>
    elapsed < 500
      ? record("early", { status: "running" })
      : elapsed < 1_500
        ? record("early", { status: "succeeded", result: 1 })
        : record("early", { status: "acknowledged" }),
  );
  single("late", 2_500, 2);
  const run = await drive(() => client.waitAll(["early", "late"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), [
    "acknowledged",
    "succeeded",
  ]);
  assert.equal(run.elapsed, 3_000);
  // Every id is read on every round: 4 rounds of 2.
  assert.equal(run.requests, 8);
});

test("waitAll handles the same id several times and an empty list", async () => {
  chain("d", 3, 3_000);
  const run = await drive(() => client.waitAll(["d", "d", "d"]));
  assert.deepEqual(run.ok && run.value.map((r) => [r.id, r.status]), [
    ["d", "succeeded"],
    ["d", "succeeded"],
    ["d", "succeeded"],
  ]);
  requests = 0;
  const none = await drive(() => client.waitAll([]));
  assert.deepEqual(none.ok && none.value, []);
  assert.equal(none.requests, 0);
});

test("waitAll runs at most 8 requests at once", async () => {
  const ids = Array.from({ length: 30 }, (_, k) => `p${k}`);
  ids.forEach((id) => single(id, 0));
  let inFlight = 0;
  let most = 0;
  const stubbed = globalThis.fetch;
  globalThis.fetch = (async (input: string | URL) => {
    inFlight++;
    most = Math.max(most, inFlight);
    await new Promise((r) => realImmediate(r));
    inFlight--;
    return stubbed(input);
  }) as typeof fetch;
  const run = await drive(() => client.waitAll(ids));
  assert.equal(run.ok, true);
  assert.equal(run.requests, 30);
  assert.equal(most, 8);
});

test("an explicit pollMs is honoured exactly", async () => {
  single("fixed", 5_000);
  const run = await drive(() => client.wait("fixed", { pollMs: 1000 }));
  assert.equal(run.requests, BEFORE.fiveSeconds);
  assert.equal(run.elapsed, 5_000);
  single("tiny", 50);
  requests = 0;
  t0 = Date.now();
  const fast = await drive(() => client.wait("tiny", { pollMs: 400 }));
  assert.equal(fast.requests, 2);
  assert.equal(fast.elapsed, 400);
});

test("timeout and 429 behave as before", async () => {
  single("slow", 60_000);
  const timedOut = await drive(() => client.wait("slow", { timeoutMs: 3_500 }));
  assert.ok(!timedOut.ok && timedOut.error instanceof WaitTimeout);
  assert.equal(timedOut.elapsed, 3_500);
  assert.equal(timedOut.requests, 5);
  jobs.set("slow", () => {
    throw new Error("unused");
  });
  const limited = await drive(() => client.request("GET", "limited"));
  assert.ok(
    !limited.ok &&
      limited.error instanceof ApiError &&
      limited.error.status === 429,
  );
  // A 429 during a wait fails the wait at once, without retry.
  let calls = 0;
  globalThis.fetch = (async () => {
    calls++;
    return reply(429, {
      error: { kind: "limit", code: "rate_limited", message: "slow down" },
    });
  }) as typeof fetch;
  const waited = await drive(() => client.wait("any"));
  assert.ok(!waited.ok && waited.error instanceof ApiError);
  assert.equal(calls, 1);
});

// ---- a server that holds reads -------------------------------------------

/** Counts with the `new` server: pinned, and never above `AFTER`. */
const HELD = {
  noop: 1,
  fiveSeconds: 1,
  sixtySeconds: 6,
  chain1: 2,
  chain3: 4,
  chain10: 11,
  bunched: 3,
  waitAll20: 37,
} as const;
const heldReport: Record<string, { requests: number; ms: number }> = {};
const checkHeld = (
  name: keyof typeof HELD,
  run: { requests: number; elapsed: number },
) => {
  heldReport[name] = { requests: run.requests, ms: run.elapsed };
  assert.ok(run.requests <= AFTER[name], `${name}: ${run.requests}`);
  assert.equal(run.requests, HELD[name], name);
};

test("held: a no-op job is reported as it ends, in one request", async () => {
  server = "new";
  single("n", 50, { ok: true });
  const run = await drive(() => client.wait("n"));
  assert.deepEqual(run.ok && run.value, { ok: true });
  assert.ok(run.elapsed >= 50 && run.elapsed <= 70, `${run.elapsed}`);
  assert.deepEqual(asked, ["GET /v1/functions/executions/n?waitMs=10000"]);
  checkHeld("noop", run);
});

test("held: 5 s and 60 s jobs", async () => {
  server = "new";
  single("five", 5_000);
  const five = await drive(() => client.wait("five"));
  assert.equal(five.ok, true);
  assert.ok(five.elapsed >= 5_000 && five.elapsed <= 5_020);
  checkHeld("fiveSeconds", five);
  requests = 0;
  t0 = Date.now();
  single("sixty", 60_000);
  const sixty = await drive(() => client.wait("sixty"));
  assert.equal(sixty.ok, true);
  assert.ok(sixty.elapsed >= 60_000 && sixty.elapsed <= 60_020);
  checkHeld("sixtySeconds", sixty);
});

for (const [hops, key] of [
  [1, "chain1"],
  [3, "chain3"],
  [10, "chain10"],
] as const)
  test(`held: a chain of ${hops} hop(s), one request a hop`, async () => {
    server = "new";
    chain(`c${hops}`, hops, 6_000);
    const run = await drive(() => client.wait(`c${hops}`));
    assert.deepEqual(run.ok && run.value, hops);
    assert.ok(run.elapsed >= 6_000 && run.elapsed <= 6_020);
    checkHeld(key, run);
  });

test("held: a chain whose hops all end close together", async () => {
  server = "new";
  const ends = [1_800, 1_850, 1_900];
  const name = (i: number) => (i === 0 ? "b" : `b.${i}`);
  ends.forEach((end, i) =>
    jobs.set(name(i), (elapsed) =>
      elapsed < end
        ? record(name(i), { status: "running" })
        : i < ends.length - 1
          ? record(name(i), {
              status: "continued",
              nextExecutionId: name(i + 1),
            })
          : record(name(i), { status: "succeeded", result: "B" }),
    ),
  );
  const run = await drive(() => client.wait("b"));
  assert.deepEqual(run.ok && run.value, "B");
  assert.ok(run.elapsed >= 1_900 && run.elapsed <= 1_920);
  checkHeld("bunched", run);
});

test("held: waitAll over 20 executions holds one request for the set", async () => {
  server = "new";
  const ids = Array.from({ length: 20 }, (_, k) => `a${k}`);
  ids.forEach((id, k) =>
    k % 4 === 0 ? chain(id, 3, 300 * (k + 1)) : single(id, 300 * (k + 1), k),
  );
  const run = await drive(() => client.waitAll(ids));
  const results = run.ok ? run.value : [];
  assert.deepEqual(
    results.map((r) => [r.id, r.status, r.status === "succeeded" && r.result]),
    ids.map((id, k) => [id, "succeeded", k % 4 === 0 ? 3 : k]),
  );
  // The first round reads each id (`waitMs=0`: the server says it can
  // wait), then only `POST executions/wait`.
  assert.equal(asked.filter((a) => a.startsWith("GET")).length, 20);
  assert.ok(
    asked.slice(20).every((a) => a === "POST /v1/functions/executions/wait"),
  );
  assert.ok(run.elapsed >= 6_000 && run.elapsed <= 6_020, `${run.elapsed}`);
  checkHeld("waitAll20", run);
});

test("held: waitAll reports the statuses of its last round", async () => {
  server = "new";
  jobs.set("early", (elapsed) =>
    elapsed < 500
      ? record("early", { status: "running" })
      : elapsed < 1_500
        ? record("early", { status: "succeeded", result: 1 })
        : record("early", { status: "acknowledged" }),
  );
  single("late", 2_500, 2);
  const run = await drive(() => client.waitAll(["early", "late"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), [
    "acknowledged",
    "succeeded",
  ]);
  assert.ok(run.elapsed >= 2_500 && run.elapsed <= 2_520);
  assert.ok(run.requests <= 8, `${run.requests}`);
});

test("held: waitAll with duplicates, an empty list, an unknown id", async () => {
  server = "new";
  chain("d", 3, 3_000);
  const run = await drive(() => client.waitAll(["d", "d", "d"]));
  assert.deepEqual(run.ok && run.value.map((r) => [r.id, r.status]), [
    ["d", "succeeded"],
    ["d", "succeeded"],
    ["d", "succeeded"],
  ]);
  assert.ok(run.elapsed >= 3_000 && run.elapsed <= 3_020);
  // Old rounds: 3, then 6 a round for three rounds (each entry walks a hop).
  assert.equal(run.requests, 7);
  requests = 0;
  const none = await drive(() => client.waitAll([]));
  assert.deepEqual(none.ok && none.value, []);
  assert.equal(none.requests, 0);
  // An id that disappears after the first round fails as a read would.
  t0 = Date.now();
  single("x", 5_000);
  jobs.set("gone", (elapsed) =>
    elapsed < 100 ? record("gone", { status: "running" }) : undefined,
  );
  const lost = await drive(() => client.waitAll(["x", "gone"]));
  assert.ok(
    !lost.ok &&
      lost.error instanceof ApiError &&
      lost.error.status === 404 &&
      lost.error.code === "execution_not_found",
  );
});

test("held: one id in waitAll is held as in wait", async () => {
  server = "new";
  single("one", 4_000, 7);
  const run = await drive(() => client.waitAll(["one"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), ["succeeded"]);
  assert.equal(run.requests, 1);
  assert.ok(run.elapsed >= 4_000 && run.elapsed <= 4_020);
});

test("held: an explicit pollMs never holds", async () => {
  server = "new";
  single("fixed", 5_000);
  const run = await drive(() => client.wait("fixed", { pollMs: 1000 }));
  assert.equal(run.requests, BEFORE.fiveSeconds);
  assert.equal(run.elapsed, 5_000);
  assert.ok(asked.every((a) => !a.includes("waitMs")));
  requests = 0;
  t0 = Date.now();
  asked = [];
  single("p1", 2_500);
  single("p2", 2_500);
  const all = await drive(() => client.waitAll(["p1", "p2"], { pollMs: 1000 }));
  assert.equal(all.requests, 8);
  assert.ok(asked.every((a) => a.startsWith("GET") && !a.includes("waitMs")));
});

test("held: the timeout fires at the deadline, the held request aborted", async () => {
  server = "new";
  single("slow", 60_000);
  const signals: AbortSignal[] = [];
  const stubbed = globalThis.fetch;
  globalThis.fetch = (async (input: string | URL, init?: RequestInit) => {
    if (init?.signal) signals.push(init.signal);
    return stubbed(input, init);
  }) as typeof fetch;
  const timedOut = await drive(() => client.wait("slow", { timeoutMs: 3_500 }));
  assert.ok(!timedOut.ok && timedOut.error instanceof WaitTimeout);
  assert.equal(timedOut.elapsed, 3_500);
  assert.deepEqual(asked, ["GET /v1/functions/executions/slow?waitMs=3500"]);
  assert.ok(signals[0]!.aborted);
  // Never asks more than the time left, and the last second is checked
  // as before (no wait asked).
  requests = 0;
  t0 = Date.now();
  asked = [];
  const short = await drive(() => client.wait("slow", { timeoutMs: 800 }));
  assert.ok(!short.ok && short.error instanceof WaitTimeout);
  assert.equal(short.elapsed, 800);
  assert.deepEqual(asked, [
    "GET /v1/functions/executions/slow",
    "GET /v1/functions/executions/slow",
  ]);
  // waitAll: held until a second before the deadline, then read at it.
  requests = 0;
  t0 = Date.now();
  asked = [];
  single("slow2", 60_000);
  const all = await drive(() =>
    client.waitAll(["slow", "slow2"], { timeoutMs: 3_500 }),
  );
  assert.deepEqual(all.ok && all.value.map((r) => r.status), [
    "running",
    "running",
  ]);
  assert.ok(all.elapsed >= 3_500 && all.elapsed <= 3_520, `${all.elapsed}`);
  assert.ok(all.requests <= 5 * 2, `${all.requests}`);
  // One id, cut before its first answer: one plain read at the deadline.
  requests = 0;
  t0 = Date.now();
  const one = await drive(() => client.waitAll(["slow"], { timeoutMs: 2_000 }));
  assert.deepEqual(one.ok && one.value.map((r) => r.status), ["running"]);
  assert.ok(one.elapsed >= 2_000 && one.elapsed <= 2_020);
  assert.equal(one.requests, 2);
});

test("held: an abort signal cancels the held request", async () => {
  server = "new";
  single("sixty", 60_000);
  const controller = new AbortController();
  setTimeout(() => controller.abort(new Error("stop")), 2_500);
  const run = await drive(() =>
    client.wait("sixty", { signal: controller.signal }),
  );
  assert.ok(!run.ok && (run.error as Error).message === "stop");
  assert.ok(run.elapsed >= 2_500 && run.elapsed <= 2_520);
  assert.equal(run.requests, 1);
});

test("a server that says it waited but answers at once cannot make the client spin", async () => {
  server = "misbehaving";
  single("five", 5_000);
  const run = await drive(() => client.wait("five"));
  assert.equal(run.ok, true);
  assert.ok(run.requests <= BEFORE.fiveSeconds, `${run.requests}`);
  for (let i = 1; i < sentAt.length; i++)
    assert.ok(sentAt[i]! - sentAt[i - 1]! >= 1_000, `${sentAt}`);
  requests = 0;
  t0 = Date.now();
  sentAt = [];
  single("p1", 5_000);
  single("p2", 5_000);
  const all = await drive(() => client.waitAll(["p1", "p2"]));
  assert.equal(all.ok, true);
  // Old rounds: 6 of 2 requests.
  assert.ok(all.requests <= 12, `${all.requests}`);
});

test("held: without the multi-id route, waitAll falls back to rounds", async () => {
  server = "nomulti";
  single("p1", 2_500);
  single("p2", 2_500);
  const run = await drive(() => client.waitAll(["p1", "p2"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), [
    "succeeded",
    "succeeded",
  ]);
  assert.equal(run.elapsed, 3_000);
  // 2 + 1 (the refused POST) + 3 rounds of 2: one more than the 8 of old
  // rounds, a case no deployed pair of versions produces (funrun's signal
  // and its multi-id route ship together, see docs/FUNCTIONS.md).
  assert.equal(run.requests, 9);
});

test("request counts before / after", () => {
  console.log("\nold server (no wait): requests, reported at (ms)");
  console.log("scenario       before  after  reported at (ms)");
  for (const [name, r] of Object.entries(report))
    console.log(
      `${name.padEnd(14)} ${String(r.before).padStart(6)} ${String(r.after).padStart(6)}  ${r.ms}`,
    );
  console.log("\nserver that holds reads");
  console.log("scenario       requests  reported at (ms)");
  for (const [name, r] of Object.entries(heldReport))
    console.log(
      `${name.padEnd(14)} ${String(r.requests).padStart(8)}  ${r.ms}`,
    );
});
