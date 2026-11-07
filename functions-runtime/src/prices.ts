import { createHash } from "node:crypto";
import { Effect } from "effect";
import type { Json } from "@johannc-dev/zyrk/contracts";
import type { PriceBinding, PriceRule, Upstream } from "./upstream.js";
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
export function sameRule(a: PriceRule, b: PriceRule): boolean {
  return (
    a.scope === b.scope &&
    a.mint === b.mint &&
    a.mode === b.mode &&
    a.factor === b.factor &&
    a.durationMs === b.durationMs
  );
}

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
  | { kind: "rejected"; reason: string; local: boolean };
/** A live binding with the subscription cursor reconciled against it. */
export interface PreparedLease {
  binding: PriceBinding;
  cursor: number;
  preamble: Json[];
}
interface Entry {
  state: LeaseState;
  announced?: string;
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
        if (entry.state.kind !== "rejected" || !entry.state.local)
          released.push(id);
      }
    for (const [id, reason] of refused)
      this.set(id, { kind: "rejected", reason, local: true });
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
            reason: result.error,
            local: false,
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
  /** The live binding, or why there is none (no reason while still unknown). */
  lookup(
    id: string,
    now: number,
  ): { binding: PriceBinding } | { unavailable?: string } {
    const state = this.entries.get(id)?.state;
    switch (state?.kind) {
      case "bound":
        return state.expires > now
          ? { binding: state.binding }
          : { unavailable: "lease_expired" };
      case "rejected":
        return { unavailable: state.reason };
      default:
        return {};
    }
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
  ): PreparedLease | { unavailable?: string } {
    const lease = this.lookup(id, now);
    if (!("binding" in lease)) return lease;
    const { binding } = lease;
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
    return { binding, cursor, preamble };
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
  /** Returns true once per distinct status value. */
  announce(id: string, status: unknown): boolean {
    const entry = this.entries.get(id);
    const text = JSON.stringify(status);
    if (!entry || entry.announced === text) return false;
    entry.announced = text;
    return true;
  }
}
