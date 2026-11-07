import { test } from "node:test";
import assert from "node:assert/strict";
import { RoundRobin } from "../roundRobin.js";

const pickAll = (
  rr: RoundRobin,
  queues: Map<string, string[]>,
  eligible: (item: string) => boolean = () => true,
) => {
  const out: string[] = [];
  for (let p = rr.next(queues, eligible); p; p = rr.next(queues, eligible))
    out.push(p.item);
  return out;
};

test("round-robin alternates owners in sorted order", () => {
  const queues = new Map([
    ["b", ["b1", "b2"]],
    ["a", ["a1", "a2", "a3"]],
  ]);
  assert.deepEqual(pickAll(new RoundRobin(), queues), [
    "a1",
    "b1",
    "a2",
    "b2",
    "a3",
  ]);
  assert.equal(queues.size, 0);
});

test("round-robin resumes after the last owner served and skips ineligible items", () => {
  const rr = new RoundRobin();
  assert.equal(rr.next(new Map([["b", ["b1"]]]), () => true)?.owner, "b");
  const queues = new Map([
    ["a", ["a1"]],
    ["b", ["b-blocked", "b2"]],
    ["c", ["c-blocked"]],
  ]);
  assert.deepEqual(
    pickAll(rr, queues, (item) => !item.endsWith("blocked")),
    ["a1", "b2"],
  );
  assert.equal(queues.size, 0, "owners with nothing eligible are dropped");
});
