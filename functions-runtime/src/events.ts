import type { Engine } from "./engine.js";
import { json, type Json } from "@johannc-dev/zyrk/contracts";
import type { StoredProgram, StoredSubscription } from "./store.js";
import type { MarketEvent } from "./upstream.js";

/** Persist the cursor and the resulting work in one transaction. */
export class Events {
  private busy = false;
  constructor(private readonly engine: Engine) {}
  async tick(now = Date.now()): Promise<void> {
    if (this.busy) return;
    this.busy = true;
    try {
      const permitted = new Map<string, boolean>();
      for (const program of this.engine.store.programs()) {
        if (
          program.paused ||
          this.engine.deploying.has(
            this.engine.key(program.account, program.name),
          )
        )
          continue;
        if (!permitted.has(program.account))
          permitted.set(
            program.account,
            await this.engine.upstream.allowed(program.account),
          );
        if (!permitted.get(program.account)) continue;
        for (const sub of this.engine.store.subscriptions(
          program.account,
          program.name,
        )) {
          if (sub.paused) continue;
          // Backpressure keeps one pending delivery per subscription; the source cursor records the backlog.
          if (
            this.engine.store
              .activeJobs()
              .some(
                (j) =>
                  j.account === program.account &&
                  j.program === program.name &&
                  j.subscription === sub.name,
              )
          )
            continue;
          if (sub.trigger.kind === "interval") this.interval(program, sub, now);
          else await this.market(program, sub);
        }
      }
    } finally {
      this.busy = false;
    }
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
      { cursor: sub.cursor, nextAt: sub.nextAt + due * every },
      events,
    );
  }
  private async market(
    program: StoredProgram,
    sub: StoredSubscription,
  ): Promise<void> {
    const upstream = this.engine.upstream;
    const head = await upstream.events(sub.cursor, 1);
    let cursor = sub.cursor;
    const notices: Json[] = [];
    if (head.headSeq < cursor) {
      notices.push({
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
    const lag = head.headSeq - cursor;
    if (lag > maximum) {
      notices.push({
        kind: "gap",
        reason: "replay_limit",
        after: cursor,
        resumeAfter: head.headSeq - maximum,
      });
      cursor = head.headSeq - maximum;
    }
    if (head.oldestSeq > cursor + 1) {
      notices.push({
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
      sub.nextAt < Date.now() - 5000 &&
      cursor < head.headSeq
    ) {
      notices.push({
        kind: "gap",
        reason: "recovery_disabled",
        after: cursor,
        resumeAfter: head.headSeq,
      });
      cursor = head.headSeq;
    }
    const page = await upstream.events(
      cursor,
      Math.min(maximum, this.engine.options.maxChildren),
    );
    const events: Json[] = [...notices];
    for (const event of page.items) {
      if (event.publishSeq <= cursor)
        throw new Error("Non-monotonic upstream event sequence");
      if (event.publishSeq > cursor + 1)
        events.push({
          kind: "gap",
          reason: "missing_events",
          after: cursor,
          resumeAfter: event.publishSeq - 1,
        });
      cursor = event.publishSeq;
      if (this.matches(sub, event))
        events.push({ kind: sub.trigger.kind, operation: json.parse(event) });
    }
    this.engine.commitEvents(
      program,
      sub,
      { cursor, nextAt: Date.now() },
      events,
    );
  }
  private matches(sub: StoredSubscription, event: MarketEvent): boolean {
    const t = sub.trigger;
    switch (t.kind) {
      case "interval":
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
