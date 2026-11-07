import type { Subscription } from "@johannc-dev/zyrk/contracts";
import type { StoredSubscription } from "./store.js";

/** A subscription before the store assigns its revision. */
export type NewSubscription = Omit<StoredSubscription, "revision">;

/** How a (re)declared subscription will be stored, once its head (if needed) is known. */
export interface SubscriptionPlan {
  /** Whether {@link build} needs the current market head; if not, any value will do. */
  readonly needsHead: boolean;
  build(head: number): NewSubscription;
}

/**
 * Plans the subscription a (re)declaration produces. Cursors are only
 * reusable within the same source (market publications or price signals);
 * otherwise a market subscription starts at the market head.
 */
export function planSubscription(
  old: StoredSubscription | undefined,
  name: string,
  spec: Subscription,
  nextAt: number,
): SubscriptionPlan {
  const price = spec.trigger.kind === "priceVariation";
  const reuse = old && (old.trigger.kind === "priceVariation") === price;
  return {
    needsHead: !reuse && !price,
    build: (head) => ({
      ...spec,
      name,
      cursor: reuse ? old.cursor : price ? 0 : head,
      instance: reuse ? old.instance : null,
      nextAt,
      paused: false,
    }),
  };
}
