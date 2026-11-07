import { Cause, Effect, Schema } from "effect";
import type { Engine } from "./engine.js";
import { Json } from "@johannc-dev/zyrk/contracts";
import {
  attempt,
  type Store,
  type StoredProgram,
  type StoredSubscription,
} from "./store.js";
import type { Limits } from "./protocol.js";
import type { MarketEvent, PriceBinding, Upstream } from "./upstream.js";
import {
  PriceLeases,
  leaseId,
  planLeases,
  priceRule,
  sameRule,
  type PriceTrigger,
} from "./prices.js";

type Page<T> = {
  headSeq: number;
  oldestSeq: number;
  items: readonly T[];
};
/** The Rust price buffer restarted mid-read: its cursors no longer apply. */
class InstanceChanged extends Schema.TaggedError<InstanceChanged>()(
  "InstanceChanged",
  {},
) {}
/** An upstream sequence went backwards; the poll is abandoned and retried. */
export class SourceError extends Schema.TaggedError<SourceError>()(
  "SourceError",
  { message: Schema.String },
) {}
const toJson = Schema.decodeUnknownSync(Json);

type Trigger = StoredSubscription["trigger"];
type Kind = Trigger["kind"];
type Progress = Pick<StoredSubscription, "cursor" | "nextAt" | "instance">;
/** What one poll produced: the new cursor state and the work it implies. */
type Polled = { progress: Progress; events: Json[] };
/** A poll yields `null` when there is nothing to commit this round. */
type Source<K extends Kind> = (
  program: StoredProgram,
  sub: StoredSubscription,
  trigger: Extract<Trigger, { kind: K }>,
  now: number,
) => Effect.Effect<Polled | null, unknown>;
type MarketTrigger = Extract<Trigger, { kind: "trade" | "volume" }>;

/** Persist the cursor and the resulting work in one transaction. */
export class Events {
  private busy = false;
  readonly prices: PriceLeases;
  /** One source per trigger kind; `tick` polls and commits uniformly. */
  private readonly sources: { readonly [K in Kind]: Source<K> } = {
    interval: (_program, sub, trigger, now) =>
      Effect.sync(() => this.interval(sub, trigger, now)),
    trade: (_program, sub, trigger, now) => this.market(sub, trigger, now),
    volume: (_program, sub, trigger, now) => this.market(sub, trigger, now),
    priceVariation: (program, sub, trigger, now) =>
      this.price(program, sub, trigger, now),
  };
  constructor(
    private readonly store: Store,
    private readonly upstream: Upstream,
    private readonly options: Limits,
    private readonly engine: Pick<Engine, "commitEvents" | "isDeploying">,
  ) {
    this.prices = new PriceLeases(upstream);
  }
  /** One polling round over every active subscription; rounds never overlap. */
  readonly tick = Effect.fnUntraced(function* (this: Events, now = Date.now()) {
    if (this.busy) return;
    this.busy = true;
    yield* Effect.gen({ self: this }, function* () {
      const active: {
        program: StoredProgram;
        sub: StoredSubscription;
        deploying: boolean;
      }[] = [];
      const permitted = new Map<string, boolean>();
      for (const program of this.store.programs()) {
        if (program.paused) continue;
        if (!permitted.has(program.account))
          permitted.set(
            program.account,
            yield* this.upstream.allowed(program.account),
          );
        if (!permitted.get(program.account)) continue;
        const deploying = this.engine.isDeploying(
          program.account,
          program.name,
        );
        for (const sub of this.store.subscriptions(
          program.account,
          program.name,
        ))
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
          Effect.catchCause((cause) =>
            report("price_lease_error", Cause.squash(cause)),
          ),
        );
      for (const { program, sub, deploying } of active) {
        // Backpressure keeps one pending delivery per subscription; the source cursor records the backlog.
        if (
          deploying ||
          this.store.hasActiveSubscriptionJob(
            program.account,
            program.name,
            sub.name,
          )
        )
          continue;
        // One failing source must not stall the others.
        yield* this.poll(program, sub, now).pipe(
          Effect.catchCause((cause) =>
            report("subscription_poll_error", Cause.squash(cause)),
          ),
        );
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          this.busy = false;
        }),
      ),
    );
  });
  /** Poll the subscription's source, then commit its progress and events once. */
  private poll(program: StoredProgram, sub: StoredSubscription, now: number) {
    // The table is indexed by `sub.trigger.kind`, which TypeScript cannot correlate with the trigger.
    const source = this.sources[sub.trigger.kind] as Source<Kind>;
    return source(program, sub, sub.trigger, now).pipe(
      Effect.flatMap((polled) =>
        polled
          ? attempt(() =>
              this.engine.commitEvents(
                program,
                sub,
                polled.progress,
                polled.events,
              ),
            )
          : Effect.void,
      ),
    );
  }
  /** Bounded catch-up shared by every sequenced source. */
  private drain = Effect.fnUntraced(function* <
    T extends { publishSeq: number },
    E,
  >(
    this: Events,
    sub: StoredSubscription,
    start: number,
    now: number,
    page: (after: number, limit: number) => Effect.Effect<Page<T>, E>,
    classify: (item: T) => Json[],
  ): Effect.fn.Return<{ cursor: number; events: Json[] }, E | SourceError> {
    let cursor = start;
    const events: Json[] = [];
    const head = yield* page(cursor, 1);
    if (head.headSeq < cursor) {
      events.push({
        kind: "gap",
        reason: "source_reset",
        after: cursor,
        head: head.headSeq,
      });
      cursor = head.headSeq;
    }
    const maximum = Math.min(sub.maxReplayEvents, this.options.maxReplayEvents);
    if (head.headSeq - cursor > maximum) {
      events.push({
        kind: "gap",
        reason: "replay_limit",
        after: cursor,
        resumeAfter: head.headSeq - maximum,
      });
      cursor = head.headSeq - maximum;
    }
    if (head.oldestSeq > cursor + 1) {
      events.push({
        kind: "gap",
        reason: "retention",
        after: cursor,
        resumeAfter: head.oldestSeq - 1,
      });
      cursor = head.oldestSeq - 1;
    }
    // nextAt records the last successful poll, including across restarts.
    if (
      sub.recovery === "latest" &&
      sub.nextAt < now - 5000 &&
      cursor < head.headSeq
    ) {
      events.push({
        kind: "gap",
        reason: "recovery_disabled",
        after: cursor,
        resumeAfter: head.headSeq,
      });
      cursor = head.headSeq;
    }
    const { items } = yield* page(
      cursor,
      Math.min(maximum, this.options.maxChildren),
    );
    for (const item of items) {
      if (item.publishSeq <= cursor)
        return yield* new SourceError({
          message: "Non-monotonic upstream event sequence",
        });
      if (item.publishSeq > cursor + 1)
        events.push({
          kind: "gap",
          reason: "missing_events",
          after: cursor,
          resumeAfter: item.publishSeq - 1,
        });
      cursor = item.publishSeq;
      events.push(...classify(item));
    }
    return { cursor, events };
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
  private price = Effect.fnUntraced(function* (
    this: Events,
    program: StoredProgram,
    sub: StoredSubscription,
    trigger: PriceTrigger,
    now: number,
  ) {
    const prices = this.prices;
    const id = leaseId(program.account, program.name, sub.name, trigger);
    const lease = prices.lookup(id, now);
    if (!("binding" in lease)) {
      const reason = lease.unavailable;
      const status = { state: "unavailable", reason };
      if (reason && prices.announce(id, status))
        return {
          progress: {
            cursor: sub.cursor,
            nextAt: sub.nextAt,
            instance: sub.instance,
          },
          events: [
            { kind: "priceStatus", status: { state: "unavailable", reason } },
          ],
        };
      return null;
    }
    const { binding } = lease;
    // A cursor only means something within one Rust instance: reconcile it once, here.
    const events: Json[] = [];
    let cursor = sub.cursor;
    const recovered = prices.takeRecovered(id);
    if (sub.instance !== binding.instance) {
      if (sub.instance !== null)
        events.push({
          kind: "gap",
          reason: "source_reset",
          after: cursor,
          fromInstance: sub.instance,
          toInstance: binding.instance,
          resumeAfter: binding.afterSeq,
        });
      cursor = binding.afterSeq;
    } else if (recovered)
      // A new lease may have recreated the rule and lost its episodes or coverage.
      events.push({ kind: "gap", reason: "lease_recovery", after: cursor });
    const rule = priceRule(trigger);
    let rules: readonly PriceBinding["status"][] = [binding.status];
    const drained = yield* this.drain(
      sub,
      cursor,
      now,
      (after, limit) =>
        this.upstream.priceEvents(after, limit).pipe(
          Effect.flatMap((page) => {
            if (page.instance !== binding.instance)
              return Effect.fail(new InstanceChanged());
            rules = page.rules;
            return Effect.succeed(page);
          }),
        ),
      (item): Json[] => {
        if (item.type === "signal") {
          // Invalidated signals advance the cursor but are never delivered.
          if (item.invalidated || !sameRule(item.rule, rule)) return [];
          const { type: _type, invalidated: _invalidated, ...signal } = item;
          return [{ kind: "priceVariation", signal: toJson(signal) }];
        }
        if (trigger.mint && trigger.mint !== item.mint) return [];
        return [
          {
            kind: "gap",
            reason: "price_coverage",
            after: item.publishSeq - 1,
            mint: item.mint,
            coverageSinceMs: item.coverageSinceMs,
            cause: item.reason,
          },
        ];
      },
    ).pipe(
      Effect.catchTag("InstanceChanged", () =>
        Effect.sync(() => {
          prices.forget(id);
        }),
      ),
    );
    if (!drained) return null;
    events.push(...drained.events);
    const {
      ruleId: _ruleId,
      rule: _rule,
      ...status
    } = rules.find((r) => r.ruleId === binding.ruleId) ?? binding.status;
    if (prices.announce(id, status))
      events.push({ kind: "priceStatus", status: toJson(status) });
    return {
      progress: {
        cursor: drained.cursor,
        nextAt: now,
        instance: binding.instance,
      },
      events,
    };
  });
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
const report = (event: string, error: unknown) =>
  Effect.sync(() => {
    process.stderr.write(
      JSON.stringify({ event, message: String(error) }) + "\n",
    );
  });
