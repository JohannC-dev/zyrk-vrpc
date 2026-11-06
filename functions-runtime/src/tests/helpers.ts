import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Store, type Job } from "../store.js";
import { Engine } from "../engine.js";
import { limits } from "../protocol.js";
import type { Upstream } from "../upstream.js";

export function fixture(overrides: Partial<Upstream> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "functions-test-"));
  const store = new Store(join(dir, "state.sqlite"));
  const upstream: Upstream = {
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
  };
  const engine = new Engine(store, upstream, {
    ...limits,
    cpuMs: 1000,
    wallMs: 5000,
  });
  return {
    engine,
    store,
    async close() {
      await engine.stop();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}
export const bundle = (functions: string, extra = "") =>
  `var __app={default:{functions:{${functions}}${extra}}};`;
export async function settle(
  engine: Engine,
  id: string,
  account = "alice",
): Promise<Job> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    await engine.tick();
    await Promise.all([...engine.active.values()].map((e) => e.done));
    const job = engine.store.job(account, id);
    assert.ok(job);
    if (job.status !== "running" && job.status !== "queued") return job;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("Execution did not settle");
}
