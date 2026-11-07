import { createHash } from "node:crypto";
import { Effect, Schema } from "effect";
import { toJson } from "./json.js";
import { Json } from "@johannc-dev/zyrk/contracts";
import {
  PriceRule,
  type PriceBinding,
  type PricePage,
  type Upstream,
} from "./upstream.js";
import type { ExecutionFailure } from "./protocol.js";
import type { StoredSubscription } from "./store.js";

// Rust leases last 60 s; renewing every 20 s tolerates two failed rounds.
const LEASE_MS = 60_000;
const RENEW_MS = 20_000;
const RETRY_MS = 1_000;
const BATCH = 256;

/** The Rust price buffer restarted mid-read: its cursors no longer apply. Never leaves a delivery. */
export class InstanceChanged extends Schema.TaggedError<InstanceChanged>()(
  "InstanceChanged",
  {},
) {}
export type Progress = Pick<
  StoredSubscription,
  "cursor" | "nextAt" | "instance"
>;
/**
 * What one poll produced: the new cursor state and the work it implies. A poll
 * yields `null` when there is nothing to commit.
 */
export type Polled = {
  progress: Progress;
  events: Json[];
  /** Applied once `progress` and `events` are durably committed; skipped when the commit fails or is superseded. */
  ack?: PriceAck;
};

export type PriceTrigger = Extract<
  StoredSubscription["trigger"],
  { kind: "priceVariation" }
>;
export function priceRule(t: PriceTrigger): PriceRule {
  const rule = { mode: t.mode, factor: t.factor, durationMs: t.durationMs };
  return t.mint
    ? { scope: "token", mint: t.mint, ...rule }
    : { scope: "global", ...rule };
}
/** Changing the rule changes the lease: Rust refuses a new rule under a live lease. */
export function leaseId(
  account: string,
  program: string,
  name: string,
  trigger: PriceTrigger,
): string {
  const digest = createHash("sha256")
    .update(JSON.stringify([account, program, name, priceRule(trigger)]))
    .digest("hex");
  return `fn_${digest}`;
}
/** Derived from the schema, so a field added to PriceRule is compared automatically. */
export const sameRule = Schema.toEquivalence(PriceRule);
const sameStatus = Schema.toEquivalence(Json);

export interface LeaseCandidate {
  account: string;
  program: string;
  name: string;
  trigger: PriceTrigger;
}
/** The lease of one subscription: its id and the rule Rust holds under it. */
export interface PlannedLease {
  id: string;
  rule: PriceRule;
}
export interface LeasePlan {
  desired: Map<string, PriceRule>;
  /** Rejected locally, without reaching Rust. */
  refused: Map<string, string>;
  /** Every candidate's lease, desired or refused, by {@link subscriptionKey}. */
  leases: Map<string, PlannedLease>;
}
export const subscriptionKey = (
  account: string,
  program: string,
  name: string,
): string => [account, program, name].join("\0");
/** Rust shares its rules and leases with WebSocket clients, so each account gets a bounded share. */
export function planLeases(
  candidates: LeaseCandidate[],
  maxPerAccount: number,
): LeasePlan {
  const plan: LeasePlan = {
    desired: new Map(),
    refused: new Map(),
    leases: new Map(),
  };
  const counts = new Map<string, number>();
  const key = (c: LeaseCandidate) =>
    subscriptionKey(c.account, c.program, c.name);
  const sorted = [...candidates].sort((a, b) =>
    key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0,
  );
  for (const c of sorted) {
    const lease = {
      id: leaseId(c.account, c.program, c.name, c.trigger),
      rule: priceRule(c.trigger),
    };
    plan.leases.set(key(c), lease);
    const count = counts.get(c.account) ?? 0;
    counts.set(c.account, count + 1);
    if (count < maxPerAccount) plan.desired.set(lease.id, lease.rule);
    else plan.refused.set(lease.id, "price_subscription_limit");
  }
  return plan;
}

type BoundState = {
  kind: "bound";
  binding: PriceBinding;
  expires: number;
  /** Set when this process (re)acquired the lease; cleared once a delivery reporting it commits. */
  recovered: boolean;
};
type LeaseState =
  /** Sent to Rust without a usable answer yet; it may exist there. */
  | { kind: "pending" }
  | BoundState
  /** Never delivers. `local` leases were refused by {@link planLeases}: Rust never saw them, so there is nothing to release. */
  | { kind: "unavailable"; reason: string; local: boolean };
/** What a lease holds for a subscription, before any event is drained. */
type PreparedLease =
  /** A live binding with the subscription cursor reconciled against it. */
  | {
      _tag: "Bound";
      state: BoundState;
      cursor: number;
      preamble: Json[];
    }
  /** Refused, rejected or expired; `reason` is never empty. */
  | { _tag: "Unavailable"; reason: string }
  /** Not answered yet: nothing to deliver and nothing to report. */
  | { _tag: "Unknown" };
/** The events drained from the bound Rust instance, and the rule statuses of the last page. */
export interface PriceDrain {
  cursor: number;
  events: Json[];
  page: Pick<PricePage, "rules">;
}
/**
 * How to read the price buffer for one lease: pages pinned to the bound Rust
 * instance, and the events a page item means for the lease's rule. The caller
 * supplies the bounded catch-up around them.
 */
export interface PriceSource {
  page(
    after: number,
    limit: number,
  ): Effect.Effect<PricePage, ExecutionFailure | InstanceChanged>;
  classify(item: PricePage["items"][number]): Json[];
}
/**
 * The lease state a delivery consumes once it commits: the recovery flag of
 * the binding it read, and the status it reported.
 */
export class PriceAck {
  constructor(
    private readonly entries: Map<string, Entry>,
    private readonly id: string,
    /** The status reported, if it was new. */
    private readonly status: Json | undefined,
    /** The binding read, whose recovery gap was delivered. */
    private readonly bound?: BoundState,
  ) {}
  apply(): void {
    const entry = this.entries.get(this.id);
    if (!entry) return;
    // A renewal since the read replaced the state and re-flags it.
    if (this.bound && entry.state === this.bound) this.bound.recovered = false;
    if (this.status !== undefined) entry.announced = this.status;
  }
}
interface Entry {
  state: LeaseState;
  /**
   * Last status reported for this lease. It deliberately survives state
   * transitions: statuses report changes, so a rebind to the same status is silent.
   */
  announced?: Json;
}

/** Owns the Rust price leases of every active hosted subscription. */
export class PriceLeases {
  private readonly entries = new Map<string, Entry>();
  private renewAt = 0;
  constructor(private readonly upstream: Upstream) {}

  /** Releases dropped leases, then renews every desired lease when due. Never fails. */
  readonly sync = Effect.fnUntraced(function* (
    this: PriceLeases,
    plan: LeasePlan,
    now: number,
  ) {
    yield* this.release(plan);
    yield* this.renew(plan.desired, now);
  });
  /** Drops leases no longer planned and tells Rust about those it may hold. */
  private release({ desired, refused }: LeasePlan) {
    const released: string[] = [];
    for (const [id, entry] of this.entries)
      if (!desired.has(id) && !refused.has(id)) {
        this.entries.delete(id);
        if (!(entry.state.kind === "unavailable" && entry.state.local))
          released.push(id);
      }
    for (const [id, reason] of refused)
      this.set(id, { kind: "unavailable", reason, local: true });
    return Effect.forEach(
      chunks(released),
      // Lease expiry covers a failed release.
      (ids) => this.upstream.releasePriceLeases(ids).pipe(Effect.ignore),
      { discard: true },
    );
  }
  /** Renews every desired lease when due, or soon if one is still unbound. */
  private renew = Effect.fnUntraced(function* (
    this: PriceLeases,
    desired: Map<string, PriceRule>,
    now: number,
  ) {
    const unbound = [...desired.keys()].some((id) => {
      const kind = this.entries.get(id)?.state.kind;
      return kind === undefined || kind === "pending";
    });
    if (!desired.size || (now < this.renewAt && !unbound)) return;
    this.renewAt = now + RETRY_MS;
    let complete = true;
    for (const chunk of chunks(
      [...desired].map(([id, rule]) => ({ id, rule })),
    )) {
      for (const { id } of chunk)
        if (!this.entries.has(id)) this.set(id, { kind: "pending" });
      const renewed = yield* this.upstream
        .renewPriceLeases(chunk)
        .pipe(Effect.option);
      if (renewed._tag === "None") {
        complete = false;
        continue;
      }
      for (const result of renewed.value) {
        if (!desired.has(result.id)) continue;
        if ("error" in result)
          this.set(result.id, {
            kind: "unavailable",
            // Rust codes are non-empty literals; guard the wire boundary anyway.
            reason: result.error || "price_lease_failed",
            local: false,
          });
        else this.recover(result.id, result.binding, now);
      }
    }
    if (complete) this.renewAt = now + RENEW_MS;
  });
  /** Binds a renewed lease; one that was not held, or had expired, is flagged as recovered. */
  private recover(id: string, binding: PriceBinding, now: number): void {
    const known = this.entries.get(id)?.state;
    this.set(id, {
      kind: "bound",
      binding,
      expires: now + LEASE_MS,
      recovered:
        known?.kind === "bound"
          ? known.recovered || known.expires <= now
          : true,
    });
  }
  private set(id: string, state: LeaseState): void {
    const entry = this.entries.get(id);
    if (entry) entry.state = state;
    else this.entries.set(id, { state });
  }
  /**
   * Delivers one subscription's pending price work: `read` drains events from
   * the bound Rust instance, through the {@link PriceSource} that applies the
   * lease's rule, starting at the reconciled cursor. Yields `null` when there
   * is nothing to commit (unknown lease, unchanged status, or a Rust restart
   * mid-read, which drops the binding so the next round rebinds).
   *
   * Delivering is read-only: the recovery gap and the reported status are
   * consumed by the result's {@link PriceAck}, so a delivery that never
   * commits (failed read, restart, refused commit) is reported again next round.
   */
  deliver<E>(
    lease: PlannedLease,
    sub: Progress,
    now: number,
    read: (
      cursor: number,
      source: PriceSource,
    ) => Effect.Effect<PriceDrain, E | InstanceChanged>,
  ): Effect.Effect<Polled | null, E> {
    const prepared = this.prepare(lease.id, sub, now);
    switch (prepared._tag) {
      case "Unknown":
        return Effect.succeed(null);
      case "Unavailable":
        return Effect.succeed(this.deliverUnavailable(lease.id, sub, prepared));
      case "Bound":
        return this.deliverBound(lease, now, prepared, read);
    }
  }
  /** An unavailable lease reports its reason once, without moving the cursor. */
  private deliverUnavailable(
    id: string,
    sub: Progress,
    { reason }: Extract<PreparedLease, { _tag: "Unavailable" }>,
  ): Polled | null {
    const status = { state: "unavailable", reason };
    if (!this.isNewStatus(id, status)) return null;
    return {
      progress: sub,
      events: [{ kind: "priceStatus", status }],
      ack: new PriceAck(this.entries, id, status),
    };
  }
  /** A bound lease drains its events, and reports its rule status when it changed. */
  private deliverBound<E>(
    { id, rule }: PlannedLease,
    now: number,
    { state, cursor, preamble }: Extract<PreparedLease, { _tag: "Bound" }>,
    read: (
      cursor: number,
      source: PriceSource,
    ) => Effect.Effect<PriceDrain, E | InstanceChanged>,
  ): Effect.Effect<Polled | null, E> {
    const { binding } = state;
    return read(cursor, this.source(rule, binding)).pipe(
      Effect.map((drained): Polled | null => {
        const {
          ruleId: _ruleId,
          rule: _rule,
          ...status
        } = drained.page.rules.find((r) => r.ruleId === binding.ruleId) ??
        binding.status;
        const events = [...preamble, ...drained.events];
        const fresh = this.isNewStatus(id, status);
        if (fresh) events.push({ kind: "priceStatus", status: toJson(status) });
        return {
          progress: {
            cursor: drained.cursor,
            nextAt: now,
            instance: binding.instance,
          },
          events,
          ack: new PriceAck(
            this.entries,
            id,
            fresh ? toJson(status) : undefined,
            state,
          ),
        };
      }),
      Effect.catch((error) =>
        error instanceof InstanceChanged
          ? Effect.sync(() => {
              this.set(id, { kind: "pending" });
              this.renewAt = 0;
              return null;
            })
          : Effect.fail(error),
      ),
    );
  }
  /** Reads pages from the bound Rust instance and keeps the events meant for `rule`. */
  private source(rule: PriceRule, binding: PriceBinding): PriceSource {
    return {
      page: (after, limit) =>
        this.upstream
          .priceEvents(after, limit)
          .pipe(
            Effect.flatMap((page) =>
              page.instance !== binding.instance
                ? Effect.fail(new InstanceChanged())
                : Effect.succeed(page),
            ),
          ),
      classify: (item) => {
        if (item.type === "signal") {
          // Invalidated signals advance the cursor but are never delivered.
          if (item.invalidated || !sameRule(item.rule, rule)) return [];
          const { type: _type, invalidated: _invalidated, ...signal } = item;
          return [{ kind: "priceVariation", signal: toJson(signal) }];
        }
        if (rule.mint && rule.mint !== item.mint) return [];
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
    };
  }
  /**
   * Reconciles a subscription's cursor with the live binding. A cursor only
   * means something within one Rust instance, so a new instance restarts at
   * the binding and a recovered lease reports a gap; both are returned as the
   * `preamble` to deliver ahead of the drained events. Reads the recovery flag
   * without clearing it: the committed delivery does.
   */
  private prepare(id: string, sub: Progress, now: number): PreparedLease {
    const state = this.entries.get(id)?.state;
    switch (state?.kind) {
      case "unavailable":
        return { _tag: "Unavailable", reason: state.reason };
      case "bound":
        if (state.expires <= now)
          return { _tag: "Unavailable", reason: "lease_expired" };
        break;
      default:
        return { _tag: "Unknown" };
    }
    const { binding, recovered } = state;
    const preamble: Json[] = [];
    let cursor = sub.cursor;
    if (sub.instance !== binding.instance) {
      if (sub.instance !== null)
        preamble.push({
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
      preamble.push({ kind: "gap", reason: "lease_recovery", after: cursor });
    return { _tag: "Bound", state, cursor, preamble };
  }
  /** Whether `status` differs from the last announced one, whatever its key order. */
  private isNewStatus(id: string, status: Json): boolean {
    const entry = this.entries.get(id);
    if (!entry) return false;
    return !(
      entry.announced !== undefined && sameStatus(entry.announced, status)
    );
  }
}
function chunks<T>(items: T[]): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += BATCH)
    out.push(items.slice(i, i + BATCH));
  return out;
}
