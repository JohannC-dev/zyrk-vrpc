import { test } from "node:test";
import assert from "node:assert/strict";
import { ExecutionFailure } from "../protocol.js";
import { bundle, drain, fixture, perform, settle } from "./helpers.js";

function gate() {
  let release: () => void;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, resolve: () => release() };
}

test("cancellation during authorization cannot restart a queued job", async () => {
  const entered = gate(),
    release = gate();
  let waiting = false;
  const f = fixture({
    allowed: async () => {
      if (waiting) {
        entered.resolve();
        await release.promise;
      }
      return true;
    },
  });
  try {
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>42")),
    );
    const job = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "one",
      ),
    );
    waiting = true;
    const tick = perform(f.engine.tick());
    await entered.promise;
    await perform(f.engine.cancel("alice", job.id));
    release.resolve();
    await tick;
    await drain(f.engine);
    assert.equal(f.store.job("alice", job.id)?.status, "cancelled");
  } finally {
    release.resolve();
    await f.close();
  }
});

for (const change of ["remove", "replace"] as const) {
  test(`an in-flight poll cannot undo subscription ${change}`, async () => {
    const entered = gate(),
      release = gate();
    let polling = false;
    const f = fixture({
      events: async () => {
        if (polling) {
          entered.resolve();
          await release.promise;
        }
        return {
          headSeq: polling ? 1 : 0,
          oldestSeq: 1,
          items: polling
            ? [
                {
                  publishSeq: 1,
                  mint: "token",
                  trader: "wallet",
                  quote: { mint: "sol", raw: "1" },
                  cumulativeQuoteRawAfter: "1",
                  signalEligible: true,
                  sinceCreationComplete: true,
                },
              ]
            : [],
        };
      },
    });
    try {
      await perform(
        f.engine.deploy(
          "alice",
          "analysis",
          bundle(
            `main:async()=>null,change:async(ctx)=>{
          ${change === "remove" ? "await ctx.subscriptions.remove('feed')" : "await ctx.subscriptions.set('feed',{function:'main',trigger:{kind:'interval',everyMs:1000},recovery:'latest',maxReplayEvents:1})"};
          return null;
        }`,
            ",subscriptions:{feed:{function:'main',trigger:{kind:'trade'},recovery:'replay',maxReplayEvents:1000}}",
          ),
        ),
      );
      polling = true;
      const tick = perform(f.events().tick());
      await entered.promise;
      const job = await perform(
        f.engine.launch(
          "alice",
          "analysis",
          { function: "change", args: null },
          "change",
        ),
      );
      assert.equal((await settle(f.engine, job.id)).status, "succeeded");
      const before = f.store.subscriptions("alice", "analysis");
      release.resolve();
      await tick;
      assert.deepEqual(f.store.subscriptions("alice", "analysis"), before);
      assert.equal(f.store.activeJobs().length, 0);
    } finally {
      release.resolve();
      await f.close();
    }
  });
}

for (const failure of ["quota", "database"] as const) {
  test(`a forced deployment rejected by ${failure} preserves existing work`, async () => {
    const f = fixture();
    try {
      await perform(
        f.engine.deploy("alice", "analysis", bundle("main:async()=>42")),
      );
      const previous = f.store.program("alice", "analysis");
      assert.ok(previous);
      const job = await perform(
        f.engine.launch(
          "alice",
          "analysis",
          { function: "main", args: null },
          "one",
        ),
      );
      const stream = f.store.stream("alice", 0);
      if (failure === "quota") {
        const manifest = f.store.version(
          "alice",
          "analysis",
          previous.version,
        ).manifest;
        for (let n = 0; n < 32; n++)
          f.store.putVersion(
            "alice",
            "storage",
            String(n),
            "/*" + "x".repeat(1024 * 1024 - 4) + "*/",
            manifest,
          );
      } else {
        f.store.db.exec(
          "CREATE TRIGGER reject_activation BEFORE UPDATE ON programs BEGIN SELECT RAISE(ABORT, 'activation rejected'); END",
        );
      }
      await assert.rejects(
        perform(
          f.engine.deploy(
            "alice",
            "analysis",
            bundle("main:async()=>43"),
            true,
          ),
        ),
        (error) =>
          failure === "quota"
            ? error instanceof ExecutionFailure &&
              error.detail.code === "stored_code_limit"
            : error instanceof Error &&
              error.message.includes("activation rejected"),
      );
      assert.deepEqual(f.store.program("alice", "analysis"), previous);
      assert.equal(f.store.job("alice", job.id)?.status, "queued");
      assert.deepEqual(f.store.stream("alice", 0), stream);
    } finally {
      await f.close();
    }
  });
}
