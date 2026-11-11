/**
 * Request counts of `wait` / `waitAll` under fake timers: every GET counts
 * against the per-minute quota at the gateway. `fetch` is stubbed and jobs
 * advance with the mocked clock.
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

const reply = (status: number, value: unknown) =>
  ({
    status,
    ok: status >= 200 && status < 300,
    text: async () => JSON.stringify(value),
  }) as Response;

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
  mock.timers.enable({ apis: ["setTimeout", "Date"], now: 1_000_000 });
  t0 = Date.now();
  globalThis.fetch = (async (input: string | URL) => {
    requests++;
    const path = new URL(String(input)).pathname;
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
  waitAll20: 217,
} as const;
/** How many more requests the faster first 2 s may cost. */
const SLACK = 3;

const report: Record<string, { before: number; after: number; ms: number }> =
  {};
const check = (
  name: keyof typeof BEFORE,
  run: { requests: number; elapsed: number },
  strict: boolean,
) => {
  report[name] = { before: BEFORE[name], after: run.requests, ms: run.elapsed };
  if (strict)
    assert.ok(run.requests < BEFORE[name], `${name}: ${run.requests}`);
  else
    assert.ok(
      run.requests <= BEFORE[name] + SLACK,
      `${name}: ${run.requests} > ${BEFORE[name]} + ${SLACK}`,
    );
};

test("a no-op job is reported within 250 ms", async () => {
  single("n", 50, { ok: true });
  const run = await drive(() => client.wait("n"));
  assert.deepEqual(run, {
    ok: true,
    value: { ok: true },
    requests: run.requests,
    elapsed: run.elapsed,
  });
  assert.equal(run.elapsed, 250);
  check("noop", run, false);
});

test("a 5 s job costs at most 3 more requests", async () => {
  single("five", 5_000);
  const run = await drive(() => client.wait("five"));
  assert.equal(run.ok, true);
  assert.equal(run.elapsed, 5_000);
  check("fiveSeconds", run, false);
});

test("a 60 s job costs at most 3 more requests", async () => {
  single("sixty", 60_000);
  const run = await drive(() => client.wait("sixty"));
  assert.equal(run.ok, true);
  assert.equal(run.elapsed, 60_000);
  check("sixtySeconds", run, false);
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
    check(key, run, hops >= 2);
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
  check("waitAll20", run, true);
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

test("request counts before / after", () => {
  console.log("\nscenario       before  after  reported at (ms)");
  for (const [name, r] of Object.entries(report))
    console.log(
      `${name.padEnd(14)} ${String(r.before).padStart(6)} ${String(r.after).padStart(6)}  ${r.ms}`,
    );
});
