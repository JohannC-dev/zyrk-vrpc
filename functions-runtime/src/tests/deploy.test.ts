import { test } from "node:test";
import assert from "node:assert/strict";
import { Effect } from "effect";
import { ExecutionFailure } from "../protocol.js";
import { fixture, bundle, perform, settle } from "./helpers.js";

test("new deployment preserves queued version; force cancels old executions", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>1")),
    );
    const old = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "old",
      ),
    );
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>2")),
    );
    const done = await settle(f.engine, old.id);
    if (done.status !== "succeeded") throw new Error("failed");
    assert.equal(done.result, 1);
    const cancelled = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "cancelled",
      ),
    );
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>3"), true),
    );
    assert.equal(f.store.job("alice", cancelled.id)?.status, "cancelled");
  } finally {
    await f.close();
  }
});
test("invalid deployments preserve the active version and migrations are atomic", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle("main:async(ctx)=>{await ctx.state.set('value',1);return null}"),
      ),
    );
    await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "state",
          ),
        )
      ).id,
    );
    const old = f.store.program("alice", "analysis")?.version;
    await assert.rejects(
      perform(f.engine.deploy("alice", "analysis", "invalid javascript ?")),
    );
    assert.equal(f.store.program("alice", "analysis")?.version, old);
    await assert.rejects(
      perform(
        f.engine.deploy(
          "alice",
          "analysis",
          bundle("main:async()=>null", ",stateVersion:1"),
        ),
      ),
    );
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async()=>null,migrate:async(ctx,args)=>({value:args.state.value+1})",
          ",stateVersion:1,migration:'migrate'",
        ),
      ),
    );
    assert.deepEqual(f.store.program("alice", "analysis")?.state, { value: 2 });
  } finally {
    await f.close();
  }
});
test("migration compares state structurally, not by key order", async () => {
  let rewrite: ((state: Record<string, number>) => void) | undefined;
  const f = fixture({
    events: async () => {
      rewrite?.({ b: 2, a: 1 });
      return { headSeq: 0, oldestSeq: 1, items: [] };
    },
  });
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx)=>{await ctx.state.set('a',1);await ctx.state.set('b',2);return null}",
        ),
      ),
    );
    await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "state",
          ),
        )
      ).id,
    );
    const migrating = bundle(
      "main:async()=>null,migrate:async(ctx,args)=>args.state",
      ",stateVersion:1,migration:'migrate'",
    );
    const program = f.store.program("alice", "analysis");
    assert.ok(program);
    const set = (state: Record<string, number>) => {
      f.store.putProgram({ ...program, state });
    };
    rewrite = (state) => {
      set(state);
    };
    await perform(f.engine.deploy("alice", "analysis", migrating));
    assert.deepEqual(f.store.program("alice", "analysis")?.state, {
      a: 1,
      b: 2,
    });
  } finally {
    await f.close();
  }
});
test("migration is rejected when state changed while it was checked", async () => {
  let rewrite = false;
  const f = fixture({
    events: async () => ({ headSeq: 0, oldestSeq: 1, items: [] }),
  });
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle("main:async(ctx)=>{await ctx.state.set('a',1);return null}"),
      ),
    );
    await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "state",
          ),
        )
      ).id,
    );
    const program = f.store.program("alice", "analysis");
    assert.ok(program);
    f.engine.upstream.events = () => {
      if (rewrite) f.store.putProgram({ ...program, state: { a: 2 } });
      return Effect.succeed({ headSeq: 0, oldestSeq: 1, items: [] });
    };
    rewrite = true;
    await assert.rejects(
      perform(
        f.engine.deploy(
          "alice",
          "analysis",
          bundle(
            "main:async()=>null,migrate:async(ctx,args)=>args.state",
            ",stateVersion:1,migration:'migrate'",
          ),
        ),
      ),
      (error) =>
        error instanceof ExecutionFailure &&
        error.detail.code === "state_changed_during_migration",
    );
  } finally {
    await f.close();
  }
});
test("revocation prevents execution and forbids new deployments", async () => {
  let enabled = true;
  const f = fixture({ allowed: async () => enabled });
  try {
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>42")),
    );
    const job = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "blocked",
      ),
    );
    enabled = false;
    await perform(f.engine.tick());
    assert.equal(f.store.job("alice", job.id)?.status, "queued");
    await assert.rejects(
      perform(f.engine.deploy("alice", "other", bundle("main:async()=>42"))),
      (error) =>
        error instanceof ExecutionFailure && error.detail.kind === "permission",
    );
  } finally {
    await f.close();
  }
});
