import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Cause, Deferred, Effect, Exit } from "effect";
import { Store, type Job } from "../store.js";
import { Engine } from "../engine.js";
import { Events } from "../events.js";
import type { Json } from "@johannc-dev/zyrk/contracts";
import { ExecutionFailure, limits, type Rpc } from "../protocol.js";
import { sandbox as runSandbox, type SandboxInput } from "../sandbox.js";
import type { Upstream } from "../upstream.js";

/** Runs an effect; a failure rejects with the typed error itself (or the defect). */
export async function perform<A, E>(effect: Effect.Effect<A, E>): Promise<A> {
  const exit = await Effect.runPromiseExit(effect);
  if (Exit.isSuccess(exit)) return exit.value;
  throw Cause.squash(exit.cause);
}
/** Lifts a promise-returning fake: an ExecutionFailure rejection stays typed, anything else is a defect. */
export const lift =
  <Args extends unknown[], A>(run: (...args: Args) => Promise<A>) =>
  (...args: Args): Effect.Effect<A, ExecutionFailure> =>
    Effect.tryPromise({
      try: () => run(...args),
      catch: (error) => error,
    }).pipe(
      Effect.catch((error) =>
        error instanceof ExecutionFailure
          ? Effect.fail(error)
          : Effect.die(error),
      ),
    );
/** Runs one sandboxed attempt with a promise-based SDK handler. */
export const sandbox = (
  input: SandboxInput,
  handle: (request: Rpc) => Promise<Json>,
) => perform(runSandbox(input, lift(handle)));
export type PromiseUpstream = {
  [K in keyof Upstream]: (
    ...args: Parameters<Upstream[K]>
  ) => Promise<Effect.Success<ReturnType<Upstream[K]>>>;
};
export function fromPromises(fake: PromiseUpstream): Upstream {
  return {
    allowed: lift(fake.allowed),
    query: lift(fake.query),
    events: lift(fake.events),
    renewPriceLeases: lift(fake.renewPriceLeases),
    releasePriceLeases: lift(fake.releasePriceLeases),
    priceEvents: lift(fake.priceEvents),
  };
}

export function fixture(overrides: Partial<PromiseUpstream> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "functions-test-"));
  const store = new Store(join(dir, "state.sqlite"));
  const upstream = fromPromises({
    allowed: async () => true,
    query: async () => ({ items: [{ value: 7 }] }),
    events: async () => ({ headSeq: 0, oldestSeq: 1, items: [] }),
    renewPriceLeases: async () => [],
    releasePriceLeases: async () => {},
    priceEvents: async () => ({
      instance: "test",
      headSeq: 0,
      oldestSeq: 1,
      gap: false,
      items: [],
      rules: [],
    }),
    ...overrides,
  });
  const engine = new Engine(store, upstream, {
    ...limits,
    cpuMs: 1000,
    wallMs: 5000,
  });
  return {
    engine,
    store,
    events: () =>
      new Events(store, upstream, engine.options, (account, program) =>
        engine.isDeploying(account, program),
      ),
    async close() {
      await perform(engine.stop());
      store.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}
export const bundle = (functions: string, extra = "") =>
  `var __app={default:{functions:{${functions}}${extra}}};`;
/** Waits for every running attempt to be recorded. */
export const drain = (engine: Engine) =>
  perform(
    Effect.all(
      [...engine.active.values()].map((e) => Deferred.await(e.done)),
      {
        discard: true,
      },
    ),
  );
export async function settle(
  engine: Engine,
  id: string,
  account = "alice",
): Promise<Job> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    await perform(engine.tick());
    await drain(engine);
    const job = engine.store.job(account, id);
    assert.ok(job);
    if (job.status !== "running" && job.status !== "queued") return job;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("Execution did not settle");
}
