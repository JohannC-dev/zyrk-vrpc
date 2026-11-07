import { createHash } from "node:crypto";
import { Effect, Schema } from "effect";
import { Json } from "@johannc-dev/zyrk/contracts";
import { PriceRule, type PriceBinding, type Upstream } from "./upstream.js";
import type { StoredSubscription } from "./store.js";

// Rust leases last 60 s; renewing every 20 s tolerates two failed rounds.
const LEASE_MS = 60_000;
const RENEW_MS = 20_000;
const RETRY_MS = 1_000;
const BATCH = 256;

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
export interface LeasePlan {
  desired: Map<string, PriceRule>;
  /** Rejected locally, without reaching Rust. */
  refused: Map<string, string>;
}
/** Rust shares its rules and leases with WebSocket clients, so each account gets a bounded share. */
export function planLeases(
  candidates: LeaseCandidate[],
  maxPerAccount: number,
): LeasePlan {
  const plan: LeasePlan = { desired: new Map(), refused: new Map() };
  const perAccount = new Map<string, number>();
  const key = (c: LeaseCandidate) => [c.account, c.program, c.name].join("\0");
  const sorted = [...candidates].sort((a, b) =>
    key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0,
  );
  for (const c of sorted) {
    const id = leaseId(c.account, c.program, c.name, c.trigger);
    const count = perAccount.get(c.account) ?? 0;
    perAccount.set(c.account, count + 1);
    if (count < maxPerAccount) plan.desired.set(id, priceRule(c.trigger));
    else plan.refused.set(id, "price_subscription_limit");
  }
  return plan;
}

type LeaseState =
  /** Sent to Rust without a usable answer yet; it may exist there. */
  | { kind: "pending" }
  | {
      kind: "bound";
      binding: PriceBinding;
      expires: number;
      /** Set when this process (re)acquired the lease; consumed by the next delivery. */
      recovered: boolean;
    }
  /** Refused by Rust. */
  | { kind: "rejected"; reason: string }
  /** Refused locally by {@link planLeases}; Rust never saw it, so there is nothing to release. */
  | { kind: "refused"; reason: string };
/** What {@link PriceLeases.prepare} knows about a lease. */
export type PreparedLease =
  /** A live binding with the subscription cursor reconciled against it. */
  | {
      _tag: "Bound";
      binding: PriceBinding;
      cursor: number;
      preamble: Json[];
    }
  /** Refused, rejected or expired; `reason` is never empty. */
  | { _tag: "Unavailable"; reason: string }
  /** Not answered yet: nothing to deliver and nothing to report. */
  | { _tag: "Unknown" };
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
    { desired, refused }: LeasePlan,
    now: number,
  ) {
    const released: string[] = [];
    for (const [id, entry] of this.entries)
      if (!desired.has(id) && !refused.has(id)) {
        this.entries.delete(id);
        if (entry.state.kind !== "refused") released.push(id);
      }
    for (const [id, reason] of refused)
      this.set(id, { kind: "refused", reason });
    for (let i = 0; i < released.length; i += BATCH)
      // Lease expiry covers a failed release.
      yield* this.upstream
        .releasePriceLeases(released.slice(i, i + BATCH))
        .pipe(Effect.ignore);

    const unbound = [...desired.keys()].some((id) => {
      const kind = this.entries.get(id)?.state.kind;
      return kind === undefined || kind === "pending";
    });
    if (!desired.size || (now < this.renewAt && !unbound)) return;
    this.renewAt = now + RETRY_MS;
    const leases = [...desired].map(([id, rule]) => ({ id, rule }));
    let complete = true;
    for (let i = 0; i < leases.length; i += BATCH) {
      const chunk = leases.slice(i, i + BATCH);
      for (const { id } of chunk)
        if (!this.entries.has(id)) this.set(id, { kind: "pending" });
      const renewed = yield* this.upstream
        .renewPriceLeases(chunk)
        .pipe(Effect.option);
      if (renewed._tag === "None") {
        complete = false;
        continue;
      }
      const results = renewed.value;
      for (const result of results) {
        if (!desired.has(result.id)) continue;
        if ("error" in result) {
          this.set(result.id, {
            kind: "rejected",
            // Rust codes are non-empty literals; guard the wire boundary anyway.
            reason: result.error || "price_lease_failed",
          });
          continue;
        }
        const known = this.entries.get(result.id)?.state;
        this.set(result.id, {
          kind: "bound",
          binding: result.binding,
          expires: now + LEASE_MS,
          recovered:
            known?.kind === "bound"
              ? known.recovered || known.expires <= now
              : true,
        });
      }
    }
    if (complete) this.renewAt = now + RENEW_MS;
  });
  private set(id: string, state: LeaseState): void {
    const entry = this.entries.get(id);
    if (entry) entry.state = state;
    else this.entries.set(id, { state });
  }
  /**
   * Reconciles a subscription's cursor with the live binding. A cursor only
   * means something within one Rust instance, so a new instance restarts at
   * the binding and a recovered lease reports a gap; both are returned as the
   * `preamble` to deliver ahead of the drained events. Consumes the recovery flag.
   */
  prepare(
    id: string,
    sub: Pick<StoredSubscription, "cursor" | "instance">,
    now: number,
  ): PreparedLease {
    const state = this.entries.get(id)?.state;
    switch (state?.kind) {
      case "rejected":
      case "refused":
        return { _tag: "Unavailable", reason: state.reason };
      case "bound":
        if (state.expires <= now)
          return { _tag: "Unavailable", reason: "lease_expired" };
        break;
      default:
        return { _tag: "Unknown" };
    }
    const { binding } = state;
    const recovered = this.takeRecovered(id);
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
    return { _tag: "Bound", binding, cursor, preamble };
  }
  private takeRecovered(id: string): boolean {
    const state = this.entries.get(id)?.state;
    if (state?.kind !== "bound" || !state.recovered) return false;
    state.recovered = false;
    return true;
  }
  /** Drops a binding whose Rust instance disappeared; the next round rebinds it. */
  forget(id: string): void {
    this.set(id, { kind: "pending" });
    this.renewAt = 0;
  }
  /** Returns true once per distinct status value, whatever its key order. */
  announce(id: string, status: Json): boolean {
    const entry = this.entries.get(id);
    if (!entry) return false;
    if (entry.announced !== undefined && sameStatus(entry.announced, status))
      return false;
    entry.announced = status;
    return true;
  }
}
