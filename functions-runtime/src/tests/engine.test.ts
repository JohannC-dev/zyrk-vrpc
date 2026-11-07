import { test } from "node:test";
import assert from "node:assert/strict";
import { Engine } from "../engine.js";
import { Effect } from "effect";
import { ExecutionFailure, fault, limits } from "../protocol.js";
import type { MarketEvent } from "../upstream.js";

import { drain, fixture, bundle, perform, settle } from "./helpers.js";

test("deployment, data reads, composition and persistent state work across separate calls", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(`helper: async(ctx,args)=>args*2, main: async(ctx,args)=>{
      const data=await ctx.data.query({kind:'volumeSearch',params:{}});
      const value=await ctx.invoke('helper',data.items[0].value);
      await ctx.state.set('last',value); return value;
    }, read:async(ctx)=>ctx.state.get('last')`),
      ),
    );
    const first = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "first",
      ),
    );
    assert.equal(
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "first",
          ),
        )
      ).id,
      first.id,
    );
    const result = await settle(f.engine, first.id);
    assert.equal(result.status, "succeeded");
    if (result.status === "succeeded") assert.equal(result.result, 14);
    const second = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "read", args: null },
            "second",
          ),
        )
      ).id,
    );
    assert.equal(second.status, "succeeded");
    if (second.status === "succeeded") assert.equal(second.result, 14);
    assert.ok(result.usage.readBytes > 0);
  } finally {
    await f.close();
  }
});
test("children and state commit only when the parent succeeds; completion invokes user code", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(`
      broken:async(ctx)=>{await ctx.state.set('bad',true);await ctx.jobs.start({function:'child',args:null});throw new Error('bad input');},
      main:async(ctx)=>ctx.jobs.start({function:'child',args:21,onComplete:'complete'}),
      child:async(ctx,args)=>args*2,
      complete:async(ctx,args)=>{const result=await ctx.jobs.result(args.executionId);await ctx.state.set('answer',result.result);return result.result;}
    `),
      ),
    );
    const broken = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "broken", args: null },
            "broken",
          ),
        )
      ).id,
    );
    assert.equal(broken.status, "failed");
    assert.equal(broken.attempt, 1);
    assert.deepEqual(f.store.program("alice", "analysis")?.state, {});
    assert.equal(f.store.jobs("alice").length, 1);
    const parent = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "parent",
          ),
        )
      ).id,
    );
    assert.equal(parent.status, "succeeded");
    if (parent.status !== "succeeded" || typeof parent.result !== "string")
      throw new Error("Expected child id");
    await settle(f.engine, parent.result);
    const completed = await settle(f.engine, `${parent.result}:completion`);
    assert.equal(completed.status, "succeeded");
    assert.equal(f.store.program("alice", "analysis")?.state.answer, 42);
  } finally {
    await f.close();
  }
});
test("infrastructure retries twice while program errors do not retry", async () => {
  let attempts = 0;
  const f = fixture({
    query: async () => {
      attempts++;
      throw fault("infrastructure", "upstream_unavailable");
    },
  });
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx)=>ctx.data.query({kind:'volumeSearch',params:{}})",
        ),
      ),
    );
    const job = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "retry",
          ),
        )
      ).id,
    );
    assert.equal(attempts, 3);
    assert.equal(job.attempt, 3);
    assert.equal(job.status, "failed");
    if (job.status === "failed") assert.equal(job.error.kind, "infrastructure");
  } finally {
    await f.close();
  }
});
test("output cap includes logs and acknowledgement removes stored result and inputs", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "large:async(ctx)=>{await ctx.log('x'.repeat(40000));return 'y'.repeat(40000)},small:async()=>({secret:'result'})",
        ),
      ),
    );
    const large = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "large", args: null },
            "large",
          ),
        )
      ).id,
    );
    assert.equal(large.status, "failed");
    if (large.status === "failed") assert.equal(large.error.kind, "limit");
    const small = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "small", args: { secret: "input" } },
            "small",
          ),
        )
      ).id,
    );
    await perform(f.engine.acknowledge("alice", small.id));
    const stored = f.store.job("alice", small.id);
    assert.equal(stored?.status, "acknowledged");
    assert.ok(!JSON.stringify(stored).includes('"secret"'));
    assert.equal(f.store.job("bob", small.id), undefined);
    await assert.rejects(perform(f.engine.acknowledge("bob", small.id)));
  } finally {
    await f.close();
  }
});
test("expiry also removes results from the persistent record", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle("main:async()=>({secret:'old'})"),
      ),
    );
    const result = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "expiry",
          ),
        )
      ).id,
    );
    await perform(
      f.store.atomically(() =>
        f.store.expire(Date.now() + limits.resultTtlMs + 1),
      ),
    );
    assert.equal(f.store.job("alice", result.id)?.status, "expired");
    assert.ok(
      !JSON.stringify(f.store.job("alice", result.id)).includes('"secret"'),
    );
  } finally {
    await f.close();
  }
});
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
function market(seq: number): MarketEvent {
  return {
    publishSeq: seq,
    mint: "token",
    trader: "wallet",
    quote: { mint: "sol", raw: "10" },
    cumulativeQuoteRawAfter: String(seq * 10),
    signalEligible: true,
    sinceCreationComplete: true,
  };
}
test("subscriptions catch up with a bounded gap and persist cursor with work", async () => {
  let head = 0;
  const f = fixture({
    events: async (after, count) => ({
      headSeq: head,
      oldestSeq: 1,
      items: Array.from({ length: head }, (_, i) => market(i + 1))
        .filter((e) => e.publishSeq > after)
        .slice(0, count),
    }),
  });
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx,args)=>args",
          ",subscriptions:{trades:{function:'main',trigger:{kind:'trade'},recovery:'replay',maxReplayEvents:2}}",
        ),
      ),
    );
    head = 5;
    const events = f.events();
    await perform(events.tick());
    const job = f.store.activeJobs()[0];
    assert.ok(job);
    const result = await settle(f.engine, job.id);
    assert.equal(result.status, "succeeded");
    if (result.status === "succeeded") {
      const data = result.result;
      assert.ok(data && typeof data === "object" && !Array.isArray(data));
      const items = (data as Record<string, unknown>).events;
      assert.ok(Array.isArray(items));
      assert.equal(items.length, 3);
      assert.deepEqual(items[0], {
        kind: "gap",
        reason: "replay_limit",
        after: 0,
        resumeAfter: 3,
      });
    }
    assert.equal(f.store.subscriptions("alice", "analysis")[0]?.cursor, 5);
    await perform(events.tick());
    assert.equal(f.store.jobs("alice").length, 1);
  } finally {
    await f.close();
  }
});
test("cancellation rolls back state and staged child jobs", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx)=>{await ctx.state.set('bad',true);while(true){} }",
        ),
      ),
    );
    const job = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "cancel",
      ),
    );
    await perform(f.engine.tick());
    await perform(f.engine.cancel("alice", job.id));
    await drain(f.engine);
    assert.equal(f.store.job("alice", job.id)?.status, "cancelled");
    assert.deepEqual(f.store.program("alice", "analysis")?.state, {});
  } finally {
    await f.close();
  }
});

test("tenant state and results are isolated even when the guest supplies another execution id", async () => {
  const f = fixture();
  try {
    const code = bundle(
      "main:async(ctx,args)=>args,get:async(ctx,args)=>ctx.jobs.result(args)",
    );
    await perform(f.engine.deploy("alice", "analysis", code));
    await perform(f.engine.deploy("bob", "analysis", code));
    const secret = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: "private" },
            "secret",
          ),
        )
      ).id,
    );
    const result = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "bob",
            "analysis",
            { function: "get", args: secret.id },
            "steal",
          ),
        )
      ).id,
      "bob",
    );
    assert.equal(result.status, "failed");
    assert.ok(!JSON.stringify(result).includes("private"));
  } finally {
    await f.close();
  }
});

test("a restarted service retries the interrupted attempt with its pinned version", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy("alice", "analysis", bundle("main:async()=>42")),
    );
    const job = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "restart",
      ),
    );
    await perform(
      f.store.atomically(() =>
        f.store.putJob({
          ...job,
          status: "running",
          startedAt: Date.now(),
          attempt: 1,
        }),
      ),
    );
    const recovered = await perform(Engine.make(f.store, f.engine.upstream));
    const result = await settle(recovered, job.id);
    assert.equal(result.status, "succeeded");
    assert.equal(result.attempt, 2);
    await perform(recovered.stop());
  } finally {
    await f.close();
  }
});

test("restart recovery rolls back a terminal failure if its completion cannot be queued", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle("main:async()=>42,complete:async()=>null"),
      ),
    );
    const job = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null, onComplete: "complete" },
        "restart-failure",
      ),
    );
    await perform(
      f.store.atomically(() =>
        f.store.putJob({
          ...job,
          status: "running",
          startedAt: Date.now(),
          attempt: 3,
        }),
      ),
    );
    const before = f.store.stream("alice", 0);
    f.store.db.exec(
      "CREATE TRIGGER reject_completion BEFORE INSERT ON jobs WHEN NEW.id LIKE '%:completion' BEGIN SELECT RAISE(ABORT, 'completion rejected'); END",
    );

    await assert.rejects(
      () => perform(Engine.make(f.store, f.engine.upstream)),
      /completion rejected/,
    );
    assert.equal(f.store.job("alice", job.id)?.status, "running");
    assert.deepEqual(f.store.stream("alice", 0), before);

    f.store.db.exec("DROP TRIGGER reject_completion");
    const recovered = await perform(Engine.make(f.store, f.engine.upstream));
    assert.equal(f.store.job("alice", job.id)?.status, "failed");
    assert.equal(
      f.store.job("alice", `${job.id}:completion`)?.status,
      "queued",
    );
    await perform(recovered.stop());
  } finally {
    await f.close();
  }
});

test("a 24-hour stop-loss search continues page by page while retaining only position state", async () => {
  let reads = 0;
  const f = fixture({
    query: async (query) => {
      assert.equal(query.kind, "tokenOperations");
      if (query.kind !== "tokenOperations") throw new Error("Unexpected query");
      reads++;
      const cursor = Number(query.params.cursor ?? 0);
      return {
        items: [
          {
            price: cursor === 4 ? 80 : 100,
            ms: cursor === 4 ? 86400000 : cursor * 1000,
          },
        ],
        nextCursor: cursor === 4 ? null : String(cursor + 1),
      };
    },
  });
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(`main:async(ctx,args)=>{
      const page=await ctx.data.query({kind:'tokenOperations',mint:'So11111111111111111111111111111111111111112',params:{since_ms:0,until_ms:86400001,...(args.cursor?{cursor:args.cursor}:{})}});
      for(const trade of page.items){if(trade.price<=args.entry*(1-args.sl))return {exitMs:trade.ms,price:trade.price};}
      if(page.nextCursor)return ctx.jobs.continue({...args,cursor:page.nextCursor});
      return {exitMs:null};
    }`),
      ),
    );
    const root = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: { entry: 100, sl: 0.1 } },
        "long-history",
      ),
    );
    let result = await settle(f.engine, root.id);
    while (result.status === "continued")
      result = await settle(f.engine, result.nextExecutionId);
    assert.equal(result.status, "succeeded");
    if (result.status === "succeeded")
      assert.deepEqual(result.result, { exitMs: 86400000, price: 80 });
    assert.equal(reads, 5);
    assert.equal(result.workflow, root.id);
    assert.equal(f.store.workflowUsage(root.id).attempts, 5);
    await perform(f.engine.acknowledge("alice", root.id));
    assert.equal(f.store.job("alice", result.id)?.status, "acknowledged");
  } finally {
    await f.close();
  }
});

test("continuations share the total read budget rather than resetting it", async () => {
  const f = fixture({ query: async () => ({ data: "x".repeat(80) }) });
  try {
    f.engine.options.maxWorkflowReadBytes = 150;
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx,args)=>{await ctx.data.query({kind:'volumeSearch',params:{}});return ctx.jobs.continue(args)}",
        ),
      ),
    );
    const root = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "budget",
      ),
    );
    let result = await settle(f.engine, root.id);
    while (result.status === "continued")
      result = await settle(f.engine, result.nextExecutionId);
    assert.equal(result.status, "failed");
    if (result.status === "failed") assert.equal(result.error.kind, "limit");
    assert.equal(result.attempt, 1);
    assert.equal(f.store.workflowUsage(root.id).attempts, 2);
  } finally {
    await f.close();
  }
});

test("small query responses cannot reset cumulative native scan work across continuations", async () => {
  let reads = 0;
  const f = fixture({
    query: async () => {
      reads++;
      return { items: [], queryCost: { sqliteSteps: 4_000_000 } };
    },
  });
  try {
    f.engine.options.maxWorkflowQuerySteps = 9_000_000;
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx,args)=>{await ctx.data.query({kind:'volumeSearch',params:{}});return ctx.jobs.continue(args)}",
        ),
      ),
    );
    const root = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "query-budget",
      ),
    );
    let result = await settle(f.engine, root.id);
    while (result.status === "continued")
      result = await settle(f.engine, result.nextExecutionId);
    assert.equal(result.status, "failed");
    if (result.status === "failed")
      assert.equal(result.error.code, "workflow_query_work_limit");
    assert.equal(reads, 2);
    assert.equal(result.attempt, 1);
    assert.equal(f.store.workflowUsage(root.id).querySteps, 8_000_000);
  } finally {
    await f.close();
  }
});

test("cancelling the original execution also stops its queued continuation", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle("main:async(ctx,args)=>ctx.jobs.continue(args)"),
      ),
    );
    const root = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "cancel-continuation",
      ),
    );
    const continued = await settle(f.engine, root.id);
    assert.equal(continued.status, "continued");
    if (continued.status !== "continued") return;
    await perform(f.engine.cancel("alice", root.id));
    await perform(f.engine.tick());
    assert.equal(
      f.store.job("alice", continued.nextExecutionId)?.status,
      "cancelled",
    );
    assert.equal(f.store.workflowUsage(root.id).attempts, 1);
  } finally {
    await f.close();
  }
});

test("private stream carries live user events, replay cursors and redaction after acknowledgement", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx)=>{await ctx.emit({stage:'sensitive-progress'});return {answer:'sensitive-result'}}",
        ),
      ),
    );
    const root = await perform(
      f.engine.launch(
        "alice",
        "analysis",
        { function: "main", args: null },
        "stream",
      ),
    );
    await settle(f.engine, root.id);
    const stream = JSON.stringify(f.store.stream("alice", 0));
    assert.ok(stream.includes("sensitive-progress"));
    assert.ok(stream.includes("sensitive-result"));
    assert.ok(!JSON.stringify(f.store.stream("bob", 0)).includes("sensitive"));
    await perform(f.engine.acknowledge("alice", root.id));
    assert.ok(
      !JSON.stringify(f.store.stream("alice", 0)).includes("sensitive"),
    );
    await perform(
      f.store.atomically(() =>
        f.store.expire(Date.now() + limits.resultTtlMs + 1),
      ),
    );
    assert.ok(
      JSON.stringify(f.store.stream("alice", 0)).includes('"gap":true'),
    );
  } finally {
    await f.close();
  }
});

test("small repeated stream messages cannot bypass the output cap through envelope overhead", async () => {
  const f = fixture();
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "analysis",
        bundle(
          "main:async(ctx)=>{for(let i=0;i<1000;i++)await ctx.emit(null);return null}",
        ),
      ),
    );
    const result = await settle(
      f.engine,
      (
        await perform(
          f.engine.launch(
            "alice",
            "analysis",
            { function: "main", args: null },
            "stream-limit",
          ),
        )
      ).id,
    );
    assert.equal(result.status, "failed");
    if (result.status === "failed")
      assert.equal(result.error.code, "output_limit");
    assert.equal(result.attempt, 1);
  } finally {
    await f.close();
  }
});
