import { Effect, Schema, Semaphore } from "effect";
import { randomUUID } from "node:crypto";
import { logError } from "./log.js";
import { Json } from "@johannc-dev/zyrk/contracts";
import { toJson } from "./json.js";
import {
  queuedJob,
  type Store,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";
import { perAccount, type MarketEvent, type Upstream } from "./upstream.js";
import type { JobPolicy } from "./jobs.js";
import {
  PriceLeases,
  planLeases,
  subscriptionKey,
  type PlannedLease,
  type Polled,
} from "./prices.js";

type Page<T> = {
  headSeq: number;
  oldestSeq: number;
  items: readonly T[];
};
/** An upstream sequence went backwards; the poll is abandoned and retried. */
export class SourceError extends Schema.TaggedError<SourceError>()(
  "SourceError",
  { message: Schema.String },
) {}

type Trigger = StoredSubscription["trigger"];
type MarketTrigger = Extract<Trigger, { kind: "trade" | "volume" }>;

/** Persist the cursor and the resulting work in one transaction. */
export class Events {
  private readonly round = Semaphore.makeUnsafe(1);
  readonly prices: PriceLeases;
  private readonly store: Store;
  constructor(
    private readonly policy: JobPolicy,
    private readonly upstream: Upstream,
    /** Deploying programs accept no event deliveries. */
    private readonly isDeploying: (account: string, program: string) => boolean,
  ) {
    this.store = policy.store;
    this.prices = new PriceLeases(upstream);
  }
  private get options() {
    return this.policy.options;
  }
  /** One polling round over every active subscription; an overlapping round is skipped, not queued. */
  readonly tick = Effect.fnUntraced(function* (this: Events, now = Date.now()) {
    yield* Effect.gen({ self: this }, function* () {
      const active: {
        program: StoredProgram;
        sub: StoredSubscription;
        deploying: boolean;
      }[] = [];
      // Errors propagate: a failed permission lookup aborts the round.
      const permitted = perAccount((account) => this.upstream.allowed(account));
      const { store } = this;
      for (const program of yield* store.atomically(() => store.programs())) {
        if (program.paused) continue;
        if (!(yield* Effect.flatten(permitted(program.account)))) continue;
        const deploying = this.isDeploying(program.account, program.name);
        const subs = yield* store.atomically(() =>
          store.subscriptions(program.account, program.name),
        );
        for (const sub of subs)
          if (!sub.paused) active.push({ program, sub, deploying });
      }
      // Price leases stay renewed while a delivery is pending or a deployment runs.
      const plan = planLeases(
        active.flatMap(({ program, sub }) =>
          sub.trigger.kind === "priceVariation"
            ? [
                {
                  account: program.account,
                  program: program.name,
                  name: sub.name,
                  trigger: sub.trigger,
                },
              ]
            : [],
        ),
        this.options.maxPriceSubscriptionsPerAccount,
      );
      yield* this.prices
        .sync(plan, now)
        .pipe(
          Effect.catchCause((cause) => logError("price_lease_error", cause)),
        );
      for (const { program, sub, deploying } of active) {
        // Backpressure keeps one pending delivery per subscription; the source cursor records the backlog.
        if (deploying) continue;
        const backlogged = yield* store.atomically(() =>
          store.hasActiveSubscriptionJob(
            program.account,
            program.name,
            sub.name,
          ),
        );
        if (backlogged) continue;
        // One failing source must not stall the others.
        const lease = plan.leases.get(
          subscriptionKey(program.account, program.name, sub.name),
        );
        yield* this.poll(program, sub, lease, now).pipe(
          Effect.catchCause((cause) =>
            logError("subscription_poll_error", cause),
          ),
        );
      }
    }).pipe(this.round.withPermitsIfAvailable(1), Effect.asVoid);
  });
  /** Poll the subscription's source, then commit its progress and events once. */
  private poll(
    program: StoredProgram,
    sub: StoredSubscription,
    /** Planned for every price subscription of the round. */
    lease: PlannedLease | undefined,
    now: number,
  ) {
    return this.source(sub, lease, now).pipe(
      Effect.flatMap((result) =>
        result ? this.commit(program, sub, result) : Effect.void,
      ),
    );
  }
  /** What the subscription's trigger has produced since its cursor. */
  private source(
    sub: StoredSubscription,
    lease: PlannedLease | undefined,
    now: number,
  ): Effect.Effect<Polled | null, unknown> {
    const trigger = sub.trigger;
    switch (trigger.kind) {
      case "interval":
        return Effect.sync(() => this.interval(sub, trigger, now));
      case "trade":
      case "volume":
        return this.market(sub, trigger, now);
      case "priceVariation":
        return lease
          ? this.price(lease, sub, now)
          : Effect.die(
              new Error(`price subscription ${sub.name} has no planned lease`),
            );
      default:
        return trigger satisfies never;
    }
  }
  /**
   * Persist the cursor and the resulting work in one transaction, then apply
   * the poll's acknowledgement if the cursor advanced: poll-side state is
   * consumed only by a commit that took effect.
   */
  private commit(
    program: StoredProgram,
    sub: StoredSubscription,
    { progress, events, ack }: Polled,
  ) {
    const { store } = this;
    const advanced = store.atomically(() => {
      // A deployment may have started while the caller was polling.
      if (this.isDeploying(program.account, program.name)) return false;
      const current = store.program(program.account, program.name);
      if (!current || current.paused || current.version !== program.version)
        return false;
      if (
        !store.advanceSubscription(program.account, program.name, sub, progress)
      )
        return false;
      if (!events.length) return true;
      this.policy.checkQueue(1);
      store.putJob(
        queuedJob({
          id: randomUUID(),
          account: program.account,
          program: program.name,
          version: program.version,
          function: sub.function,
          args: { kind: "events", subscription: sub.name, events },
          subscription: sub.name,
        }),
      );
      return true;
    });
    return advanced.pipe(
      Effect.map((done) => {
        if (done) ack?.apply();
      }),
    );
  }
  /** Bounded catch-up shared by every sequenced source. */
  private drain = Effect.fnUntraced(function* <
    P extends Page<{ publishSeq: number }>,
    E,
  >(
    this: Events,
    sub: StoredSubscription,
    start: number,
    now: number,
    page: (after: number, limit: number) => Effect.Effect<P, E>,
    classify: (item: P["items"][number]) => Json[],
  ): Effect.fn.Return<
    /** `page` is the last one fetched: the freshest view of the source. */
    { cursor: number; events: Json[]; page: P },
    E | SourceError
  > {
    let cursor = start;
    const events: Json[] = [];
    /** Reports a gap after the cursor and moves the cursor to `to`. */
    const gapTo = (reason: string, to: number, field = "resumeAfter") => {
      events.push({ kind: "gap", reason, after: cursor, [field]: to });
      cursor = to;
    };
    const head = yield* page(cursor, 1);
    if (head.headSeq < cursor) gapTo("source_reset", head.headSeq, "head");
    const maximum = Math.min(sub.maxReplayEvents, this.options.maxReplayEvents);
    if (head.headSeq - cursor > maximum)
      gapTo("replay_limit", head.headSeq - maximum);
    if (head.oldestSeq > cursor + 1) gapTo("retention", head.oldestSeq - 1);
    // nextAt records the last successful poll, including across restarts.
    if (
      sub.recovery === "latest" &&
      sub.nextAt < now - this.options.recoveryStaleMs &&
      cursor < head.headSeq
    )
      gapTo("recovery_disabled", head.headSeq);
    const last = yield* page(
      cursor,
      Math.min(maximum, this.options.maxChildren),
    );
    for (const item of last.items) {
      if (item.publishSeq <= cursor)
        return yield* new SourceError({
          message: "Non-monotonic upstream event sequence",
        });
      if (item.publishSeq > cursor + 1)
        gapTo("missing_events", item.publishSeq - 1);
      cursor = item.publishSeq;
      events.push(...classify(item));
    }
    return { cursor, events, page: last };
  });
  private market = Effect.fnUntraced(function* (
    this: Events,
    sub: StoredSubscription,
    trigger: MarketTrigger,
    now: number,
  ) {
    const upstream = this.upstream;
    const { cursor, events } = yield* this.drain(
      sub,
      sub.cursor,
      now,
      (after, limit) => upstream.events(after, limit),
      (event) =>
        this.matches(trigger, event)
          ? [{ kind: trigger.kind, operation: toJson(event) }]
          : [],
    );
    return {
      progress: { cursor, nextAt: now, instance: sub.instance },
      events,
    };
  });
  /** The lease supplies the price source; this adds the bounded catch-up. */
  private price(lease: PlannedLease, sub: StoredSubscription, now: number) {
    return this.prices.deliver(lease, sub, now, (cursor, source) =>
      this.drain(sub, cursor, now, source.page, source.classify),
    );
  }
  private interval(
    sub: StoredSubscription,
    trigger: Extract<Trigger, { kind: "interval" }>,
    now: number,
  ): Polled | null {
    if (sub.nextAt > now) return null;
    const every = trigger.everyMs;
    const due = Math.floor((now - sub.nextAt) / every) + 1;
    const max = Math.min(sub.maxReplayEvents, this.options.maxReplayEvents);
    const count = sub.recovery === "latest" ? 1 : Math.min(due, max);
    const events: Json[] = [];
    if (due > count)
      events.push({
        kind: "gap",
        reason:
          sub.recovery === "latest" ? "recovery_disabled" : "replay_limit",
        missed: due - count,
      });
    const first = sub.nextAt + (due - count) * every;
    for (let i = 0; i < count; i++)
      events.push({ kind: "interval", scheduledAt: first + i * every });
    return {
      progress: {
        cursor: sub.cursor,
        nextAt: sub.nextAt + due * every,
        instance: sub.instance,
      },
      events,
    };
  }
  private matches(t: MarketTrigger, event: MarketEvent): boolean {
    switch (t.kind) {
      case "trade":
        return (
          (!t.mint || t.mint === event.mint) &&
          (!t.wallet || t.wallet === event.trader)
        );
      case "volume": {
        if (
          (t.mint && t.mint !== event.mint) ||
          (t.quote && t.quote !== event.quote.mint) ||
          !event.signalEligible ||
          !event.sinceCreationComplete ||
          event.cumulativeQuoteRawAfter === null
        )
          return false;
        const total = BigInt(event.cumulativeQuoteRawAfter),
          amount = BigInt(event.quote.raw),
          threshold = BigInt(t.thresholdRaw);
        return total - amount < threshold && threshold <= total;
      }
    }
  }
}
