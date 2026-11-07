/**
 * Fair round-robin over per-owner queues: each pick serves the next owner
 * after the last one served (in sorted order, wrapping around), taking that
 * owner's first eligible item. The cursor persists across rounds.
 */
export class RoundRobin {
  private last = "";

  /**
   * Removes and returns the next eligible item, or `undefined` when no owner
   * has one. Owners with no eligible item are dropped from `queues` for the
   * round, so eligibility may only ever shrink while a round lasts.
   */
  next<T>(
    queues: Map<string, T[]>,
    eligible: (item: T) => boolean,
  ): { owner: string; item: T } | undefined {
    for (;;) {
      const owners = [...queues.keys()].sort();
      if (!owners.length) return undefined;
      const owner = owners.find((o) => o > this.last) ?? owners[0]!;
      const queue = queues.get(owner)!;
      const index = queue.findIndex(eligible);
      if (index === -1) {
        queues.delete(owner);
        continue;
      }
      this.last = owner;
      const [item] = queue.splice(index, 1);
      if (!queue.length) queues.delete(owner);
      return { owner, item: item! };
    }
  }
}
