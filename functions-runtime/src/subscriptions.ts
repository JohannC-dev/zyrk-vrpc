import type { Subscription } from "@johannc-dev/zyrk/contracts";
import type { Manifest } from "./protocol.js";
import type { Store, StoredProgram, StoredSubscription } from "./store.js";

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

/** What a deployment changes about a program's subscriptions. */
export interface SubscriptionDeployment {
  readonly account: string;
  readonly program: string;
  readonly description: Manifest;
  /** The program before the deployment, whose manifest declared the old static subscriptions. */
  readonly previous: StoredProgram | undefined;
  /** The market head a new market subscription starts at. */
  readonly head: number;
}

/**
 * Transaction body: drops static subscriptions the new manifest no longer
 * declares, pauses those whose function disappeared, and (re)declares every
 * static subscription of the manifest.
 */
export function reconcileSubscriptions(
  store: Store,
  { account, program, description, previous, head }: SubscriptionDeployment,
): void {
  const existing = store.subscriptions(account, program);
  const priorStatic = previous
    ? store.version(account, program, previous.version).manifest.subscriptions
    : {};
  for (const oldName of Object.keys(priorStatic))
    if (!Object.hasOwn(description.subscriptions, oldName))
      store.removeSubscription(account, program, oldName);
  for (const old of existing)
    if (!description.functions.includes(old.function))
      store.putSubscription(account, program, { ...old, paused: true });
  for (const [name, sub] of Object.entries(description.subscriptions)) {
    const old = existing.find((s) => s.name === name);
    store.putSubscription(
      account,
      program,
      planSubscription(old, name, sub, old?.nextAt ?? Date.now()).build(head),
    );
  }
}
