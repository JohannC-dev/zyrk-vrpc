import type { Engine } from "./engine.js";
import { json, type Json } from "@johannc-dev/zyrk/contracts";
import type { StoredProgram, StoredSubscription } from "./store.js";
import type { MarketEvent, PriceBinding } from "./upstream.js";
import {
  PriceLeases,
  leaseId,
  planLeases,
  priceRule,
  sameRule,
  type PriceTrigger,
} from "./prices.js";

type Page<T> = { headSeq: number; oldestSeq: number; items: T[] };
/** The Rust price buffer restarted mid-read: its cursors no longer apply. */
class InstanceChanged extends Error {}

/** Persist the cursor and the resulting work in one transaction. */
export class Events {
  private busy = false;
  readonly prices: PriceLeases;
  constructor(private readonly engine: Engine) {
    this.prices = new PriceLeases(engine.upstream);
  }
  async tick(now = Date.now()): Promise<void> {
    if (this.busy) return;
    this.busy = true;
    try {
      const active: {
        program: StoredProgram;
        sub: StoredSubscription;
        deploying: boolean;
      }[] = [];
      const permitted = new Map<string, boolean>();
      for (const program of this.engine.store.programs()) {
        if (program.paused) continue;
        if (!permitted.has(program.account))
          permitted.set(
            program.account,
            await this.engine.upstream.allowed(program.account),
          );
        if (!permitted.get(program.account)) continue;
        const deploying = this.engine.deploying.has(
          this.engine.key(program.account, program.name),
        );
        for (const sub of this.engine.store.subscriptions(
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
        this.engine.options.maxPriceSubscriptionsPerAccount,
      );
      await this.prices
        .sync(plan, now)
        .catch((error) => report("price_lease_error", error));
      for (const { program, sub, deploying } of active) {
        // Backpressure keeps one pending delivery per subscription; the source cursor records the backlog.
        if (
          deploying ||
          this.engine.store.hasActiveSubscriptionJob(
            program.account,
            program.name,
            sub.name,
          )
        )
          continue;
        const t = sub.trigger;
        if (t.kind === "interval") this.interval(program, sub, now);
        else
          // One failing source must not stall the others.
          await (
            t.kind === "priceVariation"
              ? this.price(program, sub, t, now)
              : this.market(program, sub, now)
          ).catch((error) => report("subscription_poll_error", error));
      }
    } finally {
      this.busy = false;
    }
  }
  /** Bounded catch-up shared by every sequenced source. */
  private async drain<T extends { publishSeq: number }>(
    sub: StoredSubscription,
    start: number,
    now: number,
    page: (after: number, limit: number) => Promise<Page<T>>,
    classify: (item: T) => Json[],
  ): Promise<{ cursor: number; events: Json[] }> {
    let cursor = start;
    const events: Json[] = [];
    const head = await page(cursor, 1);
    if (head.headSeq < cursor) {
      events.push({
        kind: "gap",
        reason: "source_reset",
        after: cursor,
        head: head.headSeq,
      });
      cursor = head.headSeq;
    }
    const maximum = Math.min(
      sub.maxReplayEvents,
      this.engine.options.maxReplayEvents,
    );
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
    const { items } = await page(
      cursor,
      Math.min(maximum, this.engine.options.maxChildren),
    );
    for (const item of items) {
      if (item.publishSeq <= cursor)
        throw new Error("Non-monotonic upstream event sequence");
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
  }
  private async market(
    program: StoredProgram,
    sub: StoredSubscription,
    now: number,
  ): Promise<void> {
    const upstream = this.engine.upstream;
    const { cursor, events } = await this.drain(
      sub,
      sub.cursor,
      now,
      (after, limit) => upstream.events(after, limit),
      (event) =>
        this.matches(sub, event)
          ? [{ kind: sub.trigger.kind, operation: json.parse(event) }]
          : [],
    );
    this.engine.commitEvents(
      program,
      sub,
      { cursor, nextAt: now, instance: sub.instance },
      events,
    );
  }
  private async price(
    program: StoredProgram,
    sub: StoredSubscription,
    trigger: PriceTrigger,
    now: number,
  ): Promise<void> {
    const prices = this.prices;
    const id = leaseId(program.account, program.name, sub.name, trigger);
    const lease = prices.lookup(id, now);
    if (!("binding" in lease)) {
      const reason = lease.unavailable;
      const status = { state: "unavailable", reason };
      if (reason && prices.announce(id, status))
        this.engine.commitEvents(
          program,
          sub,
          { cursor: sub.cursor, nextAt: sub.nextAt, instance: sub.instance },
          [{ kind: "priceStatus", status: { state: "unavailable", reason } }],
        );
      return;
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
    let rules: PriceBinding["status"][] = [binding.status];
    let drained;
    try {
      drained = await this.drain(
        sub,
        cursor,
        now,
        async (after, limit) => {
          const page = await this.engine.upstream.priceEvents(after, limit);
          if (page.instance !== binding.instance) throw new InstanceChanged();
          rules = page.rules;
          return page;
        },
        (item): Json[] => {
          if (item.type === "signal") {
            // Invalidated signals advance the cursor but are never delivered.
            if (item.invalidated || !sameRule(item.rule, rule)) return [];
            const { type: _type, invalidated: _invalidated, ...signal } = item;
            return [{ kind: "priceVariation", signal: json.parse(signal) }];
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
      );
    } catch (error) {
      if (!(error instanceof InstanceChanged)) throw error;
      prices.forget(id);
      return;
    }
    events.push(...drained.events);
    const {
      ruleId: _ruleId,
      rule: _rule,
      ...status
    } = rules.find((r) => r.ruleId === binding.ruleId) ?? binding.status;
    if (prices.announce(id, status))
      events.push({ kind: "priceStatus", status: json.parse(status) });
    this.engine.commitEvents(
      program,
      sub,
      { cursor: drained.cursor, nextAt: now, instance: binding.instance },
      events,
    );
  }
  private interval(
    program: StoredProgram,
    sub: StoredSubscription,
    now: number,
  ): void {
    if (sub.trigger.kind !== "interval" || sub.nextAt > now) return;
    const every = sub.trigger.everyMs;
    const due = Math.floor((now - sub.nextAt) / every) + 1;
    const max = Math.min(
      sub.maxReplayEvents,
      this.engine.options.maxReplayEvents,
    );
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
    this.engine.commitEvents(
      program,
      sub,
      {
        cursor: sub.cursor,
        nextAt: sub.nextAt + due * every,
        instance: sub.instance,
      },
      events,
    );
  }
  private matches(sub: StoredSubscription, event: MarketEvent): boolean {
    const t = sub.trigger;
    switch (t.kind) {
      case "interval":
      case "priceVariation":
        return false;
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
function report(event: string, error: unknown): void {
  process.stderr.write(
    JSON.stringify({ event, message: String(error) }) + "\n",
  );
}
