import { test } from "node:test";
import assert from "node:assert/strict";
import { Events } from "../events.js";
import { Effect } from "effect";
import { PriceLeases, planLeases, priceRule, sameRule } from "../prices.js";
import type { PricePage, PriceRule } from "../upstream.js";
import { fixture, bundle, perform, settle } from "./helpers.js";

const MINT = "So11111111111111111111111111111111111111112";
const OTHER = "11111111111111111111111111111111";

/** Minimal stand-in for the Rust price lease registry and its event buffer. */
function rust() {
  const state = {
    instance: "a",
    items: [] as PricePage["items"][number][],
    leases: new Map<string, PriceRule>(),
    renewals: [] as { id: string; rule: PriceRule }[][],
    released: [] as string[],
  };
  const head = () => state.items.at(-1)?.publishSeq ?? 0;
  const status = (rule: PriceRule) => ({
    ruleId: "1",
    state: "ready",
    coverageSinceMs: 0,
    rule,
  });
  return {
    state,
    signal(rule: PriceRule, extra: Record<string, unknown> = {}) {
      state.items.push({
        type: "signal",
        publishSeq: head() + 1,
        ruleId: "1",
        rule,
        series: { mint: MINT },
        ...extra,
      });
    },
    coverageGap(mint: string, coverageSinceMs: number, reason: string) {
      state.items.push({
        type: "coverage_gap",
        publishSeq: head() + 1,
        mint,
        coverageSinceMs,
        reason,
      });
    },
    upstream: {
      renewPriceLeases: async (leases: { id: string; rule: PriceRule }[]) => {
        state.renewals.push(leases);
        return leases.map(({ id, rule }) => {
          state.leases.set(id, rule);
          return {
            id,
            binding: {
              ruleId: "1",
              instance: state.instance,
              afterSeq: head(),
              status: status(rule),
            },
          };
        });
      },
      releasePriceLeases: async (ids: string[]) => {
        for (const id of ids) state.leases.delete(id);
        state.released.push(...ids);
      },
      priceEvents: async (after: number, limit: number) => ({
        instance: state.instance,
        headSeq: head(),
        oldestSeq: state.items[0]?.publishSeq ?? head() + 1,
        items: state.items.filter((i) => i.publishSeq > after).slice(0, limit),
        rules: [...state.leases.values()].slice(0, 1).map(status),
      }),
    },
  };
}
const global: PriceRule = {
  scope: "global",
  mode: "rise",
  factor: 2,
  durationMs: 15000,
};
const subscription = (name: string, trigger: string) =>
  `${name}:{function:'main',trigger:{kind:'priceVariation',${trigger}},recovery:'replay'}`;

async function deliver(
  f: ReturnType<typeof fixture>,
  events: Events,
): Promise<unknown[]> {
  await perform(events.tick());
  const job = f.store.activeJobs()[0];
  assert.ok(job, "expected a delivery");
  const result = await settle(f.engine, job.id);
  assert.equal(result.status, "succeeded");
  if (result.status !== "succeeded") return [];
  const value = result.result as { events: unknown[] };
  return value.events;
}

test("price subscriptions lease their rule and deliver only matching live signals", async () => {
  const r = rust();
  r.signal(global); // Anterior signals are never replayed.
  const f = fixture(r.upstream);
  try {
    await perform(
      f.engine.deploy(
        "alice",
        "prices",
        bundle(
          "main:async(ctx,args)=>args",
          `,subscriptions:{${subscription("rise", "mode:'rise',factor:2,durationMs:15000")}}`,
        ),
      ),
    );
    const events = f.events();
    assert.deepEqual(await deliver(f, events), [
      {
        kind: "priceStatus",
        status: { state: "ready", coverageSinceMs: 0 },
      },
    ]);
    assert.deepEqual(r.state.renewals[0]?.[0]?.rule, global);
    const sub = f.store.subscriptions("alice", "prices")[0];
    assert.equal(sub?.instance, "a");
    assert.equal(sub?.cursor, 1);

    r.signal(global, { observedAtMs: 1 });
    r.signal(global, { invalidated: true });
    r.signal({ ...global, factor: 3 });
    r.coverageGap(OTHER, 9, "source_gap");
    const delivered = await deliver(f, events);
    assert.deepEqual(delivered, [
      {
        kind: "priceVariation",
        signal: {
          publishSeq: 2,
          ruleId: "1",
          rule: global,
          series: { mint: MINT },
          observedAtMs: 1,
        },
      },
      {
        kind: "gap",
        reason: "price_coverage",
        after: 4,
        mint: OTHER,
        coverageSinceMs: 9,
        cause: "source_gap",
      },
    ]);
    assert.equal(f.store.subscriptions("alice", "prices")[0]?.cursor, 5);

    // A Rust restart changes the instance: the cursor restarts with an explicit gap.
    r.state.instance = "b";
    r.state.items = [];
    await perform(events.tick());
    assert.equal(f.store.activeJobs().length, 0);
    const reset = await deliver(f, events);
    assert.deepEqual(reset[0], {
      kind: "gap",
      reason: "source_reset",
      after: 5,
      fromInstance: "a",
      toInstance: "b",
      resumeAfter: 0,
    });
    assert.equal(f.store.subscriptions("alice", "prices")[0]?.instance, "b");

    // Removing the subscription releases its lease.
    await perform(
      f.engine.deploy("alice", "prices", bundle("main:async(ctx,args)=>args")),
    );
    await perform(events.tick());
    assert.equal(r.state.leases.size, 0);
    assert.equal(r.state.released.length, 1);
  } finally {
    await f.close();
  }
});

test("token rules ignore other mints and rejected leases are reported once", async () => {
  const r = rust();
  const f = fixture(r.upstream);
  try {
    f.engine.options.maxPriceSubscriptionsPerAccount = 1;
    await perform(
      f.engine.deploy(
        "alice",
        "prices",
        bundle(
          "main:async(ctx,args)=>args",
          `,subscriptions:{${subscription("a", `mint:'${MINT}',mode:'both',factor:11,durationMs:60000`)},${subscription("b", "mode:'fall',factor:2,durationMs:15000")}}`,
        ),
      ),
    );
    const events = f.events();
    await perform(events.tick());
    const jobs = f.store.activeJobs();
    assert.equal(jobs.length, 2);
    const results = await Promise.all(jobs.map((j) => settle(f.engine, j.id)));
    const bySub = Object.fromEntries(
      results.map((j) => [
        j.subscription,
        j.status === "succeeded"
          ? (j.result as { events: unknown[] }).events
          : [],
      ]),
    );
    assert.deepEqual(bySub.b, [
      {
        kind: "priceStatus",
        status: { state: "unavailable", reason: "price_subscription_limit" },
      },
    ]);
    assert.equal(r.state.renewals[0]?.length, 1);
    assert.deepEqual(r.state.renewals[0]?.[0]?.rule, {
      scope: "token",
      mint: MINT,
      mode: "both",
      factor: 11,
      durationMs: 60000,
    });
    const token = r.state.renewals[0]![0]!.rule;
    r.coverageGap(OTHER, 1, "x");
    await perform(events.tick());
    assert.equal(
      f.store.activeJobs().length,
      0,
      "other mint and repeated status are silent",
    );
    r.signal(token);
    const [signal] = await deliver(f, events);
    assert.equal((signal as { kind: string }).kind, "priceVariation");
  } finally {
    await f.close();
  }
});

test("lease planning caps each account deterministically", () => {
  const trigger = {
    kind: "priceVariation",
    mode: "rise",
    factor: 2,
    durationMs: 15000,
  } as const;
  const c = (account: string, program: string, name: string) => ({
    account,
    program,
    name,
    trigger,
  });
  const plan = planLeases(
    [c("a", "p", "z"), c("b", "p", "x"), c("a", "p", "y"), c("a", "o", "w")],
    2,
  );
  assert.equal(plan.desired.size, 3);
  assert.equal(plan.refused.size, 1);
  const refused = planLeases([c("a", "p", "z")], 0);
  assert.deepEqual([...refused.refused.keys()], [...plan.refused.keys()]);
});

test("sameRule compares every rule field and ignores key order", () => {
  const token: PriceRule = { ...global, scope: "token", mint: MINT };
  assert.ok(
    sameRule(token, {
      durationMs: 15000,
      factor: 2,
      mint: MINT,
      mode: "rise",
      scope: "token",
    }),
  );
  assert.ok(!sameRule(token, { ...token, mint: OTHER }));
  assert.ok(!sameRule(global, token));
  assert.ok(!sameRule(global, { ...global, mode: "fall" }));
});

test("lease delivery is tagged and status ignores key order", async () => {
  const r = rust();
  const f = fixture(r.upstream);
  const leases = new PriceLeases(f.engine.upstream);
  const drained = (status: Record<string, unknown>) => () =>
    Effect.succeed({
      cursor: 0,
      events: [],
      page: { rules: [{ ruleId: "1", ...status }] as never },
    });
  try {
    const sub = { cursor: 0, nextAt: 0, instance: null };
    const never = () => Effect.die("unexpected drain");
    // Delivery consumes announced statuses only once its result commits.
    const commit = <T extends { ack?: { apply(): void } } | null>(
      polled: T,
    ) => {
      polled?.ack?.apply();
      return polled;
    };
    assert.equal(
      await perform(leases.deliver({ id: "x", rule: global }, sub, 0, never)),
      null,
    );
    const trigger = {
      kind: "priceVariation",
      mode: "rise",
      factor: 2,
      durationMs: 15000,
    } as const;
    const plan = planLeases(
      [{ account: "a", program: "p", name: "n", trigger }],
      0,
    );
    await perform(leases.sync(plan, 0));
    const refused = [...plan.leases.values()][0];
    assert.ok(refused);
    assert.deepEqual([...plan.refused.keys()], [refused.id]);
    const unavailable = [
      {
        kind: "priceStatus",
        status: { state: "unavailable", reason: "price_subscription_limit" },
      },
    ];
    const attempt = await perform(leases.deliver(refused, sub, 0, never));
    assert.deepEqual(attempt?.events, unavailable);
    // An uncommitted status is reported again.
    assert.deepEqual(
      (await perform(leases.deliver(refused, sub, 0, never)))?.events,
      unavailable,
    );
    commit(attempt);
    assert.equal(await perform(leases.deliver(refused, sub, 0, never)), null);
    assert.equal(r.state.released.length, 0);
    await perform(
      leases.sync(
        { desired: new Map(), refused: new Map(), leases: new Map() },
        1,
      ),
    );
    assert.equal(
      r.state.released.length,
      0,
      "locally refused entries are never released",
    );
    const rule = priceRule(trigger);
    const bound = [
      ...planLeases(
        [{ account: "a", program: "p", name: "m", trigger }],
        1,
      ).leases.values(),
    ][0]!;
    assert.deepEqual(bound.rule, rule);
    const desired = new Map([[bound.id, bound.rule]]);
    await perform(
      leases.sync({ desired, refused: new Map(), leases: new Map() }, 2),
    );
    const events = async (status: Record<string, unknown>) =>
      commit(await perform(leases.deliver(bound, sub, 2, drained(status))))
        ?.events.length;
    // Only changed statuses are reported, whatever their key order.
    assert.equal(
      await events({ state: "ready", a: 1, b: [1, { c: 2, d: 3 }] }),
      1,
    );
    assert.equal(
      await events({ b: [1, { d: 3, c: 2 }], a: 1, state: "ready" }),
      0,
    );
    assert.equal(
      await events({ state: "ready", a: 2, b: [1, { c: 2, d: 3 }] }),
      1,
    );
  } finally {
    await f.close();
  }
});

test("a recovered lease reports its gap until a delivery commits", async () => {
  const r = rust();
  const f = fixture(r.upstream);
  const leases = new PriceLeases(f.engine.upstream);
  try {
    const trigger = {
      kind: "priceVariation",
      mode: "rise",
      factor: 2,
      durationMs: 15000,
    } as const;
    const plan = planLeases(
      [{ account: "a", program: "p", name: "n", trigger }],
      1,
    );
    const lease = [...plan.leases.values()][0]!;
    await perform(leases.sync(plan, 0));
    // Same Rust instance as the binding, so only the recovery gap applies.
    const sub = { cursor: 7, nextAt: 0, instance: "a" };
    const gap = { kind: "gap", reason: "lease_recovery", after: 7 };
    const ok = (cursor: number) => () =>
      Effect.succeed({
        cursor,
        events: [],
        page: { rules: [{ ruleId: "1", state: "ready" }] as never },
      });

    // A failed drain commits nothing: the gap must survive it.
    const failed = await Effect.runPromise(
      Effect.flip(
        leases.deliver(lease, sub, 1, () => Effect.fail("upstream down")),
      ),
    );
    assert.equal(failed, "upstream down");

    // So must a Rust restart between the binding and the page read.
    r.state.instance = "b";
    assert.equal(
      await perform(
        leases.deliver(lease, sub, 1, (_cursor, source) =>
          source
            .page(7, 1)
            .pipe(Effect.as({ cursor: 7, events: [], page: { rules: [] } })),
        ),
      ),
      null,
      "restart mid-read yields nothing",
    );
    r.state.instance = "a";
    await perform(leases.sync(plan, 2));

    const first = await perform(leases.deliver(lease, sub, 3, ok(8)));
    assert.deepEqual(first?.events[0], gap);
    // Delivered but never committed (refused or failed commit): still owed.
    const retry = await perform(leases.deliver(lease, sub, 3, ok(8)));
    assert.deepEqual(retry?.events[0], gap);
    retry?.ack?.apply();
    const after = await perform(
      leases.deliver(lease, { ...sub, cursor: 8 }, 4, ok(9)),
    );
    assert.equal(
      after?.events.some((e) => (e as { kind: string }).kind === "gap"),
      false,
      "a committed delivery consumes the gap",
    );
  } finally {
    await f.close();
  }
});
