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
import {
  ApiError,
  FunctionsClient,
  NetworkError,
  WaitTimeout,
} from "../dist/client.js";

const realImmediate = setImmediate;
const realFetch = globalThis.fetch;

/** Execution records by id, as a function of the ms elapsed since start. */
const jobs = new Map<string, (elapsed: number) => unknown>();
let requests = 0;
let t0 = 0;
/**
 * `misbehaving`: says it waited, answers at once. `liar`: says it waited,
 * answers after `liarMs` (shorter than `waitMs`). `nomulti`: no
 * `POST executions/wait`.
 */
let server: "old" | "new" | "misbehaving" | "liar" | "nomulti" = "old";
let liarMs = 500;
/** Round trip of every request (half before the server reads, half after). */
let latency = 0;
/** Added to `latency` for the n-th request of a call (a varying round trip). */
let jitter: (n: number) => number = () => 0;
/**
 * Failures to inject, in order: the first whose `match` accepts a request
 * consumes it, which then fails after `after` ms (a crash while it is held)
 * with a network error or that status.
 */
let faults: {
  match: (asked: string) => boolean;
  after: number;
  kind: "network" | number;
}[] = [];
/**
 * The service down from `at` for `dur` ms (a restart): a request reaching
 * it then fails with a 503; a held read open at `at` fails then.
 */
let outages: { at: number; dur: number }[] = [];
/** From this time on (ms since t0) the server is at its cap: nothing held. */
let capFrom = Infinity;
/** A proxy that cuts a request open this long (network error). */
let cutAfter = Infinity;
/** Paths and queries asked, in order. */
let asked: string[] = [];
/** When each request was sent (ms since t0). */
let sentAt: number[] = [];
/** The `waitMs` of each `POST executions/wait`, in order. */
let postWaits: number[] = [];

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
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A held read cut by a restart or by the proxy. */
class Cut extends Error {
  readonly kind: "network" | number;
  constructor(kind: "network" | number) {
    super("cut");
    this.kind = kind;
  }
}
/**
 * Holds until `done()` or `ms` (at most 10 s) elapse; rejects on abort,
 * and with `Cut` if the service restarts or the proxy cuts meanwhile.
 */
const hold = async (
  ms: number,
  done: () => boolean,
  signal?: AbortSignal | null,
) => {
  const arrived = Date.now() - t0;
  const until = Date.now() + Math.min(ms, 10_000);
  while (!done() && Date.now() < until) {
    if (signal?.aborted) throw new DOMException("aborted", "AbortError");
    await tick();
    const now = Date.now() - t0;
    if (outages.some((o) => o.at > arrived && o.at <= now)) throw new Cut(503);
    if (now - arrived >= cutAfter) throw new Cut("network");
  }
  if (signal?.aborted) throw new DOMException("aborted", "AbortError");
};
const capped = () => Date.now() - t0 >= capFrom;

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
    if (capped()) return reply(200, { executions: first, waited: false });
    const holds =
      first.every(
        (r) => !("error" in (r as object)) && statusOf(r) !== "continued",
      ) && first.some(pending);
    if (holds && waitMs > 0 && server === "liar") {
      if (liarMs > 0) await sleep(Math.min(liarMs, waitMs));
    } else if (holds && waitMs > 0 && server !== "misbehaving")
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
    if (wait === null || capped()) return reply(200, make(now()));
    if (server === "liar") {
      if (pending(make(now())) && liarMs > 0)
        await sleep(Math.min(liarMs, Number(wait)));
    } else if (server !== "misbehaving")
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
  postWaits = [];
  latency = 0;
  jitter = () => 0;
  liarMs = 500;
  faults = [];
  outages = [];
  capFrom = Infinity;
  cutAfter = Infinity;
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  t0 = Date.now();
  globalThis.fetch = stub;
});

/**
 * A client that keeps asking (a regression: "any answer is progress") is
 * stopped here, its wait failed, instead of the suite running on.
 */
const MAX_REQUESTS = 20_000;
const stub = (async (input: string | URL, init?: RequestInit) => {
  requests++;
  if (requests > MAX_REQUESTS)
    throw new Error(`more than ${MAX_REQUESTS} requests in one test call`);
  const url = new URL(String(input));
  const path = url.pathname;
  const line = `${init?.method ?? "GET"} ${path}${url.search}`;
  asked.push(line);
  sentAt.push(Date.now() - t0);
  if (init?.method === "POST" && path.endsWith("/executions/wait"))
    postWaits.push(
      (JSON.parse(String(init.body)) as { waitMs: number }).waitMs,
    );
  const fault = faults.findIndex((f) => f.match(line));
  if (fault >= 0) {
    const [{ after, kind }] = faults.splice(fault, 1) as [(typeof faults)[0]];
    if (after > 0) await sleep(after);
    if (kind === "network") throw new TypeError("fetch failed");
    return reply(kind, {
      error: kind === 429 ? "rate_limited" : "functions_unavailable",
    });
  }
  const trip = latency + jitter(requests);
  if (trip > 0) await sleep(trip / 2);
  const arrived = Date.now() - t0;
  let response: Response;
  if (outages.some((o) => arrived >= o.at && arrived < o.at + o.dur))
    response = reply(503, { error: "functions_unavailable" });
  else
    try {
      response = await answer(path, url, init);
    } catch (error) {
      if (!(error instanceof Cut)) throw error;
      if (trip > 0) await sleep(trip / 2);
      if (error.kind === "network") throw new TypeError("fetch failed");
      return reply(error.kind, { error: "functions_unavailable" });
    }
  if (trip > 0) await sleep(trip / 2);
  return response;
}) as typeof fetch;

const answer = async (
  path: string,
  url: URL,
  init: RequestInit | undefined,
): Promise<Response> => {
  if (path.endsWith("/invoke")) return reply(200, { id: "run" });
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
};
afterEach(() => {
  globalThis.fetch = realFetch;
  mock.timers.reset();
});

const flush = async () => {
  for (let i = 0; i < 8; i++) await new Promise((r) => realImmediate(r));
};

/** No scenario lasts longer (fake time): beyond, the test fails. */
const MAX_VIRTUAL_MS = 2 * 3_600_000;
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
    if (Date.now() - t0 > MAX_VIRTUAL_MS)
      throw new Error(`still waiting after ${MAX_VIRTUAL_MS} ms (fake time)`);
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
  waitAll20: 41,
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
  // The first hop continued while held: the next ones are read when
  // polling's check at 2 s reads them (polling reports then too).
  assert.equal(run.elapsed, 2_000);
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
  // Held until polling's check at 3 s, then its checks at 3 s and at the
  // deadline (polling: 0, 1000, 2000, 3000, 3500).
  assert.deepEqual(asked, [
    "GET /v1/functions/executions/slow?waitMs=3000",
    "GET /v1/functions/executions/slow",
    "GET /v1/functions/executions/slow",
  ]);
  assert.deepEqual(sentAt, [0, 3_000, 3_500]);
  // A round trip not known yet (1 s): the hold, due at 4 s, is cut at the
  // deadline, its request aborted; polling's last check, at the deadline.
  restart();
  latency = 1_000;
  const cut = await drive(() => client.wait("slow", { timeoutMs: 3_500 }));
  assert.ok(!cut.ok && cut.error instanceof WaitTimeout);
  assert.ok(signals.at(-2)!.aborted);
  assert.deepEqual(sentAt, [0, 3_500]);
  // Polling (0, 2000, 3500) reports it as late: its last answer.
  assert.equal(cut.elapsed, 4_500);
  // The round trip known (300 ms, from the first hold), the last hold is
  // due before the deadline: nothing cut, the deadline checked plainly.
  restart();
  latency = 300;
  const known = signals.length;
  // (Polling's tick of 26 s falls within a round trip after it.)
  const due = await drive(() => client.wait("slow", { timeoutMs: 25_900 }));
  assert.ok(!due.ok && due.error instanceof WaitTimeout);
  assert.ok(signals.slice(known).every((s) => !s.aborted));
  // Polling: 24.7 s (19 × 1.3 s), then 25.9 s, the deadline.
  assert.equal(asked.at(-1), "GET /v1/functions/executions/slow");
  assert.equal(sentAt.at(-1), 25_900);
  latency = 0;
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

/** Starts a new scenario on the same fake clock (jobs keep their setup). */
const restart = () => {
  requests = 0;
  t0 = Date.now();
  asked = [];
  sentAt = [];
  postWaits = [];
  faults = [];
};
const isStatus = (e: unknown, status: number) =>
  e instanceof ApiError && e.status === status;
const heldRead = (a: string) => a.includes("waitMs=");
const plainRead = (a: string) => a.startsWith("GET") && !a.includes("waitMs=");

// ---- a held check that fails (the service restarting) --------------------

test("held: one failure of a held read is survived with the next poll's request", async () => {
  server = "new";
  single("ten", 10_000, "done");
  // funrun killed 4 s into the held read, back at once.
  faults = [{ match: heldRead, after: 4_000, kind: 503 }];
  const run = await drive(() => client.wait("ten"));
  assert.deepEqual(run.ok && run.value, "done");
  assert.ok(run.elapsed >= 10_000 && run.elapsed <= 10_020, `${run.elapsed}`);
  assert.deepEqual(asked, [
    "GET /v1/functions/executions/ten?waitMs=10000",
    "GET /v1/functions/executions/ten",
    "GET /v1/functions/executions/ten?waitMs=10000",
  ]);
  // The plain check a second after the failure (as a poll follows an
  // answer: the restart had that long), held reads again a second later.
  assert.deepEqual(sentAt, [0, 5_000, 6_000]);
  // A network error as the request leaves: the same.
  restart();
  faults = [{ match: heldRead, after: 0, kind: "network" }];
  const lost = await drive(() => client.wait("ten"));
  assert.deepEqual(lost.ok && lost.value, "done");
  assert.deepEqual(sentAt, [0, 1_000, 2_000]);
  // Held reads that always fail (funrun refusing new connections: the
  // gateway's held pool needs some, its main pool reuses its own), plain
  // reads fine: after a second failure, polling for the rest of the wait,
  // never more than a check a second, the result when polling gets it.
  restart();
  faults = Array.from({ length: 50 }, () => ({
    match: heldRead,
    after: 0,
    kind: 502,
  }));
  const broken = await drive(() => client.wait("ten"));
  assert.deepEqual(broken.ok && broken.value, "done");
  assert.equal(broken.elapsed, 10_000);
  assert.deepEqual(
    sentAt,
    Array.from({ length: 11 }, (_, k) => k * 1_000),
  );
  assert.equal(asked.filter(heldRead).length, 2);
});

test("held: two failures in a row fail the wait with the second, as a poll would", async () => {
  server = "new";
  single("ten", 10_000);
  faults = [
    { match: heldRead, after: 3_000, kind: 503 },
    { match: plainRead, after: 0, kind: 502 },
  ];
  const run = await drive(() => client.wait("ten"));
  assert.ok(!run.ok && isStatus(run.error, 502), `${!run.ok && run.error}`);
  assert.equal(run.requests, 2);
  assert.deepEqual(sentAt, [0, 4_000]);
  restart();
  faults = [
    { match: heldRead, after: 0, kind: 504 },
    { match: plainRead, after: 0, kind: "network" },
  ];
  const lost = await drive(() => client.wait("ten"));
  assert.ok(!lost.ok && lost.error instanceof NetworkError);
  assert.equal(lost.requests, 2);
  assert.deepEqual(sentAt, [0, 1_000]);
  // run: the same (its start is not a held read, it is never retried).
  restart();
  faults = [
    { match: heldRead, after: 2_000, kind: 503 },
    { match: plainRead, after: 0, kind: 503 },
  ];
  single("run", 10_000);
  const ran = await drive(() => client.run("p", { function: "f", args: null }));
  assert.ok(!ran.ok && isStatus(ran.error, 503));
  assert.equal(ran.requests, 3);
});

test("held: a failure close to the deadline: no request after it", async () => {
  server = "new";
  single("slow", 60_000);
  // 700 ms left when it fails: the plain check at the deadline (polling:
  // 0, 1000, 1500), then WaitTimeout.
  faults = [{ match: heldRead, after: 800, kind: 503 }];
  const run = await drive(() => client.wait("slow", { timeoutMs: 1_500 }));
  assert.ok(!run.ok && run.error instanceof WaitTimeout);
  assert.equal(run.elapsed, 1_500);
  assert.deepEqual(asked, [
    "GET /v1/functions/executions/slow?waitMs=1000",
    "GET /v1/functions/executions/slow",
  ]);
  assert.deepEqual(sentAt, [0, 1_500]);
  // 100 ms left: the same.
  restart();
  faults = [{ match: heldRead, after: 1_400, kind: 503 }];
  const late = await drive(() => client.wait("slow", { timeoutMs: 1_500 }));
  assert.ok(!late.ok && late.error instanceof WaitTimeout);
  assert.deepEqual(sentAt, [0, 1_500]);
  // A plain check that fails at the deadline: that error, as a poll's.
  restart();
  faults = [
    { match: heldRead, after: 1_200, kind: 503 },
    { match: plainRead, after: 0, kind: 503 },
  ];
  const twice = await drive(() => client.wait("slow", { timeoutMs: 1_500 }));
  assert.ok(!twice.ok && isStatus(twice.error, 503));
  assert.deepEqual(sentAt, [0, 1_500]);
  // Failing 200 ms in, a second before the deadline: the plain check at it.
  restart();
  faults = [{ match: heldRead, after: 200, kind: 503 }];
  const edge = await drive(() => client.wait("slow", { timeoutMs: 1_000 }));
  assert.ok(!edge.ok && edge.error instanceof WaitTimeout);
  assert.equal(edge.elapsed, 1_000);
  assert.deepEqual(sentAt, [0, 1_000]);
  // The job ends meanwhile: the plain check reports it.
  restart();
  single("soon", 700, "ok");
  faults = [{ match: heldRead, after: 300, kind: 503 }];
  const soon = await drive(() => client.wait("soon", { timeoutMs: 1_500 }));
  assert.deepEqual(soon.ok && soon.value, "ok");
  assert.deepEqual(sentAt, [0, 1_300]);
  // Aborted while waiting out the second: nothing more is sent.
  restart();
  faults = [{ match: heldRead, after: 300, kind: 503 }];
  const controller = new AbortController();
  setTimeout(() => controller.abort(new Error("stop")), 600);
  const aborted = await drive(() =>
    client.wait("slow", { signal: controller.signal }),
  );
  assert.ok(!aborted.ok && (aborted.error as Error).message === "stop");
  assert.equal(aborted.elapsed, 600);
  assert.equal(aborted.requests, 1);
});

test("held: waitAll survives one failure of its held request, not two", async () => {
  server = "new";
  single("p1", 8_000, 1);
  single("p2", 8_000, 2);
  faults = [{ match: (a) => a.startsWith("POST"), after: 2_000, kind: 503 }];
  const run = await drive(() => client.waitAll(["p1", "p2"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), [
    "succeeded",
    "succeeded",
  ]);
  assert.ok(run.elapsed >= 8_000 && run.elapsed <= 8_020, `${run.elapsed}`);
  // One plain check of both (a POST holding nothing), then held.
  assert.deepEqual(asked, [
    "GET /v1/functions/executions/p1?waitMs=0",
    "GET /v1/functions/executions/p2?waitMs=0",
    "POST /v1/functions/executions/wait",
    "POST /v1/functions/executions/wait",
    "POST /v1/functions/executions/wait",
  ]);
  assert.deepEqual(postWaits.slice(1, 2), [0]);
  // In place of polling's round of 3 s: the first to reach the server
  // after the failure (at 3 s); held again on polling's next tick.
  assert.deepEqual(sentAt, [0, 0, 1_000, 3_000, 4_000]);
  // The plain round fails too, on polling's tick (2 s) before a second has
  // passed since the failure: once more a second after the failure; that
  // failure is the wait's.
  restart();
  faults = [
    { match: (a) => a.startsWith("POST"), after: 500, kind: 504 },
    { match: (a) => a.startsWith("POST"), after: 0, kind: "network" },
    { match: (a) => a.startsWith("POST"), after: 0, kind: "network" },
  ];
  const lost = await drive(() => client.waitAll(["p1", "p2"]));
  assert.ok(!lost.ok && lost.error instanceof NetworkError);
  assert.equal(lost.elapsed, 2_500);
  assert.deepEqual(sentAt, [0, 0, 1_000, 2_000, 2_500]);
  // One id: its held read, as in wait.
  restart();
  faults = [
    { match: heldRead, after: 2_000, kind: 503 },
    { match: plainRead, after: 0, kind: 503 },
  ];
  const one = await drive(() => client.waitAll(["p1"]));
  assert.ok(!one.ok && isStatus(one.error, 503));
  assert.equal(one.requests, 2);
  restart();
  faults = [{ match: heldRead, after: 2_000, kind: 503 }];
  const survived = await drive(() => client.waitAll(["p1"]));
  assert.deepEqual(survived.ok && survived.value.map((r) => r.status), [
    "succeeded",
  ]);
  assert.deepEqual(sentAt, [0, 3_000, 4_000]);
});

test("held: a 429 or another 4xx is never retried; pollMs is untouched", async () => {
  server = "new";
  single("ten", 10_000);
  for (const status of [429, 400, 401, 404]) {
    restart();
    faults = [{ match: heldRead, after: 2_000, kind: status }];
    const run = await drive(() => client.wait("ten"));
    assert.ok(!run.ok && isStatus(run.error, status), `${status}`);
    assert.equal(run.requests, 1);
  }
  restart();
  single("p1", 8_000);
  single("p2", 8_000);
  faults = [{ match: (a) => a.startsWith("POST"), after: 1_000, kind: 429 }];
  const all = await drive(() => client.waitAll(["p1", "p2"]));
  assert.ok(!all.ok && isStatus(all.error, 429));
  assert.equal(all.requests, 3);
  // An explicit pollMs fails at the first failure, as before.
  restart();
  faults = [{ match: () => true, after: 0, kind: 503 }];
  const polled = await drive(() => client.wait("ten", { pollMs: 1_000 }));
  assert.ok(!polled.ok && isStatus(polled.error, 503));
  assert.equal(polled.requests, 1);
});

test("an older server: a failed check gets the plain check at the next poll's time", async () => {
  // The client asks a wait the server ignores; a failure then costs the
  // request the next poll would have sent anyway, at the same time.
  server = "old";
  single("ten", 10_000);
  let n = 0;
  faults = [{ match: () => ++n === 3, after: 0, kind: 503 }];
  const run = await drive(() => client.wait("ten"));
  assert.equal(run.ok, true);
  assert.equal(run.requests, 11);
  assert.deepEqual(
    sentAt,
    Array.from({ length: 11 }, (_, k) => k * 1_000),
  );
});

// ---- waitAll at its deadline ---------------------------------------------

/** `id` runs until `at`, then continues into `${id}.1`, which is `next`. */
const continues = (id: string, at: number, next: "succeeded" | "running") => {
  jobs.set(id, (elapsed) =>
    elapsed < at
      ? record(id, { status: "running" })
      : record(id, { status: "continued", nextExecutionId: `${id}.1` }),
  );
  jobs.set(`${id}.1`, () =>
    next === "succeeded"
      ? record(`${id}.1`, { status: "succeeded", result: `${id}!` })
      : record(`${id}.1`, { status: "running" }),
  );
};

test("waitAll at its deadline reports the hop a chain continued into, as before", async () => {
  const cases: [string, string[], number, () => void][] = [
    [
      "into a hop already succeeded",
      ["a", "b"],
      5_000,
      () => {
        continues("a", 4_950, "succeeded");
        single("b", 60_000);
      },
    ],
    [
      "several chains in the last round",
      ["a", "b", "c", "d"],
      5_000,
      () => {
        continues("a", 4_950, "succeeded");
        single("b", 60_000);
        continues("c", 4_960, "running");
        continues("d", 4_990, "succeeded");
      },
    ],
    [
      "into a running hop",
      ["a", "b"],
      5_000,
      () => {
        continues("a", 4_950, "running");
        single("b", 60_000);
      },
    ],
    [
      "one id, its held follow cut at the deadline",
      ["a"],
      5_000,
      () => continues("a", 3_000, "running"),
    ],
    [
      "one id, into a hop already succeeded",
      ["a"],
      5_000,
      () => continues("a", 4_950, "succeeded"),
    ],
  ];
  for (const [name, ids, timeoutMs, setup] of cases) {
    jobs.clear();
    setup();
    server = "old";
    restart();
    const before = await drive(() =>
      client.waitAll(ids, { timeoutMs, pollMs: 1_000 }),
    );
    for (const kind of ["new", "old"] as const) {
      server = kind;
      restart();
      const now = await drive(() => client.waitAll(ids, { timeoutMs }));
      assert.ok(before.ok && now.ok, name);
      assert.deepEqual(now.value, before.value, `${name}, ${kind}`);
      assert.ok(now.elapsed <= 5_020, `${name}: ${now.elapsed}`);
      assert.ok(now.requests <= before.requests, `${name}: ${now.requests}`);
    }
  }
});

// ---- requests per calendar minute ----------------------------------------

/** Requests in each calendar minute, for a call started `offset` ms into one. */
const perMinute = (times: readonly number[], offset: number) => {
  const counts = new Map<number, number>();
  for (const t of times) {
    const minute = Math.floor((offset + t) / 60_000);
    counts.set(minute, (counts.get(minute) ?? 0) + 1);
  }
  return counts;
};
/**
 * The worst `held - polled` over every calendar minute and every start
 * offset in a minute (10 ms steps): <= 0 means never more requests in any
 * calendar minute than polling.
 */
const worstMinute = (held: readonly number[], polled: readonly number[]) => {
  let worst = -Infinity;
  for (let offset = 0; offset < 60_000; offset += 10) {
    const mine = perMinute(held, offset);
    const theirs = perMinute(polled, offset);
    for (const [minute, n] of mine)
      worst = Math.max(worst, n - (theirs.get(minute) ?? 0));
  }
  return worst;
};

const mixedIds = (n: number) => Array.from({ length: n }, (_, k) => `m${k}`);
/** `n` executions ending over 75 s, one in three a chain of 2 hops. */
const mixed = (n: number) =>
  mixedIds(n).forEach((id, k) => {
    const ms = Math.round((75_000 * (k + 1)) / n);
    if (k % 3 === 0) chain(id, 2, ms);
    else single(id, ms, k);
  });
type Options = { pollMs?: number; timeoutMs?: number };
type Scenario = readonly [string, () => void, (o: Options) => Promise<unknown>];
const SWEEP: Scenario[] = [
  ["wait 75 s", () => single("w", 75_000), (o) => client.wait("w", o)],
  ["wait chain", () => chain("wc", 4, 75_000), (o) => client.wait("wc", o)],
  [
    "wait timeout",
    () => single("wt", 120_000),
    (o) => client.wait("wt", { ...o, timeoutMs: 30_500 }),
  ],
  [
    "run 75 s",
    () => single("run", 75_000, "r"),
    (o) => client.run("p", { function: "f", args: null }, o),
  ],
  ...[2, 8, 20].map(
    (n) =>
      [
        `waitAll ${n}`,
        () => mixed(n),
        (o: Options) => client.waitAll(mixedIds(n), o),
      ] as const,
  ),
  [
    "waitAll 8 timeout",
    () => mixed(8),
    (o) => client.waitAll(mixedIds(8), { ...o, timeoutMs: 40_000 }),
  ],
];
const sweepReport: string[] = [];

/** One call's request times (ms since its start) and outcome. */
const timeline = async (
  setup: () => void,
  call: () => Promise<unknown>,
  kind: typeof server,
) => {
  jobs.clear();
  setup();
  server = kind;
  restart();
  const run = await drive(call);
  return { run, times: [...sentAt] };
};
const outcomeOf = (run: { ok: boolean; value?: unknown; error?: unknown }) =>
  run.ok ? run.value : (run.error as Error).constructor.name;

test("no calendar minute gets more requests than polling, whatever the start", async () => {
  for (const [name, setup, call] of SWEEP) {
    const polled = await timeline(setup, () => call({ pollMs: 1_000 }), "old");
    const line = [name.padEnd(18), String(polled.times.length).padStart(6)];
    for (const kind of ["old", "new"] as const) {
      const held = await timeline(setup, () => call({}), kind);
      assert.deepEqual(outcomeOf(held.run), outcomeOf(polled.run), name);
      const worst = worstMinute(held.times, polled.times);
      assert.ok(worst <= 0, `${name}, ${kind} server: +${worst} in a minute`);
      if (kind === "old")
        assert.deepEqual(held.times, polled.times, `${name}: as before`);
      line.push(
        String(held.times.length).padStart(6),
        String(worst).padStart(4),
      );
    }
    sweepReport.push(line.join(" "));
  }
  // The timing never depends on where in the minute the call starts.
  const [, setup, call] = SWEEP.find(([name]) => name === "waitAll 8")!;
  const first = await timeline(setup, () => call({}), "new");
  mock.timers.reset();
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 3_600_059_990 });
  const shifted = await timeline(setup, () => call({}), "new");
  assert.deepEqual(shifted.times, first.times);
});

test("a server that says it waited but answers early never costs more than polling, whatever the latency", async () => {
  const cases: Scenario[] = [
    ["wait 30 s", () => single("w", 30_000), (o) => client.wait("w", o)],
    [
      "waitAll 2",
      () => {
        single("p1", 20_000);
        single("p2", 30_000);
      },
      (o) => client.waitAll(["p1", "p2"], o),
    ],
  ];
  for (const ms of [0, 300, 1_500])
    for (const [name, setup, call] of cases) {
      latency = ms;
      const polled = await timeline(
        setup,
        () => call({ pollMs: 1_000 }),
        "old",
      );
      for (const [kind, lie] of [
        ["liar", 0],
        ["liar", 500],
        ["liar", 5_000],
        ["liar", 9_500],
        ["new", 0],
      ] as const) {
        liarMs = lie;
        const held = await timeline(setup, () => call({}), kind);
        const what = `${name}, ${kind} ${lie} ms, latency ${ms} ms`;
        assert.deepEqual(outcomeOf(held.run), outcomeOf(polled.run), what);
        assert.ok(
          held.times.length <= polled.times.length,
          `${what}: ${held.times.length} > ${polled.times.length}`,
        );
        // Never ahead of polling: its k-th request never goes out before
        // polling's k-th, so no stretch from the start costs more.
        held.times.forEach((t, k) =>
          assert.ok(t >= polled.times[k]!, `${what}: request ${k} at ${t}`),
        );
        // An honest server: no calendar minute either. (A liar makes the
        // wait slower, by its delay at each check: its last request can
        // fall in a minute polling had already left.)
        if (kind === "new")
          assert.ok(worstMinute(held.times, polled.times) <= 0, what);
        if (kind === "liar")
          sweepReport.push(
            `${what.padEnd(40)} polling ${polled.times.length}, held ${held.times.length}`,
          );
      }
    }
});

test("an older server with a varying round trip: polling's request times", async () => {
  // Each answer moves polling's rhythm: the wait follows it, not a model.
  for (const [name, setup, call] of SWEEP.slice(0, 5)) {
    const conf = () => {
      latency = 200;
      jitter = (n) => [0, 600, 100, 1_400, 40][n % 5]!;
    };
    conf();
    const polled = await timeline(setup, () => call({ pollMs: 1_000 }), "old");
    conf();
    const held = await timeline(setup, () => call({}), "old");
    assert.deepEqual(held.times, polled.times, name);
  }
});

// ---- restarts, caps and proxies against polling --------------------------

/** Polling and the held wait in the same conditions (`conf`), compared. */
const versus = async (
  setup: () => void,
  call: (o: Options) => Promise<unknown>,
  conf: () => void,
) => {
  conf();
  const polled = await timeline(setup, () => call({ pollMs: 1_000 }), "old");
  conf();
  const held = await timeline(setup, () => call({}), "new");
  return { polled, held };
};
const restartCases: Scenario[] = [
  ["wait 30 s", () => single("w", 30_000, "ok"), (o) => client.wait("w", o)],
  ["wait chain", () => chain("wc", 2, 37_000), (o) => client.wait("wc", o)],
  [
    "waitAll 2",
    () => {
      single("p1", 20_000);
      single("p2", 30_000);
    },
    (o) => client.waitAll(["p1", "p2"], o),
  ],
];

test("after a restart: never later than polling, never more in a minute", async () => {
  // A held read open when the service restarts fails; its plain check
  // goes for polling's first check to reach the service after it.
  for (const [name, setup, call] of restartCases)
    for (const dur of [55, 500])
      for (let at = 27_000; at < 30_000; at += 100) {
        const what = `${name}, down ${dur} ms at ${at}`;
        const { polled, held } = await versus(setup, call, () => {
          outages = [{ at, dur }];
        });
        if (!polled.run.ok) continue;
        assert.ok(held.run.ok, `${what}: failed where polling survived`);
        assert.ok(
          held.run.elapsed <= polled.run.elapsed,
          `${what}: ${held.run.elapsed} > ${polled.run.elapsed}`,
        );
        assert.ok(worstMinute(held.times, polled.times) <= 0, what);
      }
  // A round trip of 1.5 s: polling's check may reach the service in the
  // round trip after the failure, before the client can know; then at
  // most that round trip (less the outage) later, never a tick later.
  latency = 1_500;
  const [, one, wait] = restartCases[0]!;
  for (let at = 26_000; at < 30_000; at += 100) {
    const { polled, held } = await versus(one, wait, () => {
      latency = 1_500;
      outages = [{ at, dur: 55 }];
    });
    if (!polled.run.ok) continue;
    assert.ok(held.run.ok, `1.5 s, down at ${at}`);
    assert.ok(
      held.run.elapsed - polled.run.elapsed <= 1_500 - 55,
      `1.5 s, down at ${at}: ${held.run.elapsed} vs ${polled.run.elapsed}`,
    );
  }
  latency = 0;
  // The reviewer's case: down 55 ms at 28.9 s, the job ends at 30 s: the
  // plain check on polling's tick (29 s), held again on the next (30 s).
  const [, setup, call] = restartCases[0]!;
  outages = [{ at: 28_900, dur: 55 }];
  const late = await timeline(setup, () => call({}), "new");
  assert.equal(late.run.elapsed, 30_000);
  assert.deepEqual(late.times, [0, 10_000, 20_000, 29_000, 30_000]);
});

test("held reads work again after a failure: no polling for the rest of the wait", async () => {
  // Two restarts a minute apart in a 10-minute wait (off polling's ticks:
  // it survives them too).
  const { polled, held } = await versus(
    () => single("long", 600_000, "ok"),
    (o) => client.wait("long", o),
    () => {
      outages = [
        { at: 60_500, dur: 55 },
        { at: 120_500, dur: 55 },
      ];
    },
  );
  assert.ok(polled.run.ok && held.run.ok);
  assert.equal(held.run.elapsed, polled.run.elapsed);
  // 60 held reads plus a plain check per restart (polling: 601).
  assert.ok(held.times.length <= 64, `${held.times.length}`);
  assert.ok(worstMinute(held.times, polled.times) <= 0);
  // A proxy cutting every held read at 8 s: two failures in a row with
  // none held to its end in between, then polling's checks: never more.
  const cut = await versus(
    () => single("cut", 60_000, "ok"),
    (o) => client.wait("cut", o),
    () => {
      cutAfter = 8_000;
    },
  );
  assert.ok(cut.polled.run.ok && cut.held.run.ok);
  assert.ok(cut.held.run.elapsed <= cut.polled.run.elapsed);
  assert.ok(cut.held.times.length <= cut.polled.times.length);
  assert.ok(worstMinute(cut.held.times, cut.polled.times) <= 0);
});

test("held: waitAll polls in rounds after two failures in a row", async () => {
  server = "new";
  single("p1", 20_000, 1);
  single("p2", 20_000, 2);
  const heldPost = (a: string) => a.startsWith("POST") && postWaits.at(-1)! > 0;
  faults = [
    { match: heldPost, after: 2_000, kind: 503 },
    { match: heldPost, after: 2_000, kind: 503 },
  ];
  const run = await drive(() => client.waitAll(["p1", "p2"]));
  assert.deepEqual(run.ok && run.value.map((r) => r.status), [
    "succeeded",
    "succeeded",
  ]);
  // Probe, held POST (fails), plain check, held POST (fails), plain
  // check: from then on polling's rounds, nothing held.
  assert.deepEqual(
    postWaits.map((w) => w > 0),
    [true, false, true, false],
  );
  const last = asked.findLastIndex((a) => a.startsWith("POST"));
  // Polling's rounds from 7 s to 20 s, 2 reads each.
  assert.equal(asked.slice(last + 1).length, 28);
  assert.deepEqual(
    [...new Set(sentAt.slice(last + 1))],
    Array.from({ length: 14 }, (_, k) => 7_000 + k * 1_000),
  );
  assert.ok(asked.slice(last + 1).every(plainRead), asked.join());
  assert.equal(run.elapsed, 20_000);
});

test("a server reaching its cap mid-wait: as polling, whatever the latency", async () => {
  const cases: Scenario[] = [
    ["wait", () => single("w", 40_000), (o) => client.wait("w", o)],
    ["wait chain", () => chain("wc", 2, 40_000), (o) => client.wait("wc", o)],
    [
      "waitAll 2",
      () => {
        chain("a", 2, 20_000);
        single("b", 40_000, 2);
      },
      (o) => client.waitAll(["a", "b"], o),
    ],
    [
      "waitAll 8",
      () => mixedIds(8).forEach((id, k) => single(id, 5_000 * (k + 1), k)),
      (o) => client.waitAll(mixedIds(8), o),
    ],
    [
      "waitAll 20",
      () => mixedIds(20).forEach((id, k) => single(id, 2_000 * (k + 1), k)),
      (o) => client.waitAll(mixedIds(20), o),
    ],
  ];
  for (const ms of [0, 300, 1_500])
    for (const [name, setup, call] of cases)
      for (const from of [0, 5_000, 12_345, 25_000]) {
        const what = `${name}, latency ${ms}, cap from ${from}`;
        const { polled, held } = await versus(setup, call, () => {
          latency = ms;
          capFrom = from;
        });
        assert.deepEqual(outcomeOf(held.run), outcomeOf(polled.run), what);
        assert.ok(
          held.run.elapsed <= polled.run.elapsed,
          `${what}: ${held.run.elapsed} > ${polled.run.elapsed}`,
        );
        held.times.forEach((t, k) =>
          assert.ok(t >= polled.times[k]!, `${what}: request ${k} at ${t}`),
        );
        assert.ok(worstMinute(held.times, polled.times) <= 0, what);
      }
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
  console.log(
    "\nper calendar minute, every start offset: total requests and worst",
  );
  console.log("(held - polling) in a minute, old server then new server");
  console.log("scenario           polled    old    Δ    new    Δ");
  for (const line of sweepReport) console.log(line);
});
