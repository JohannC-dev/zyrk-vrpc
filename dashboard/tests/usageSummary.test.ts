import { test } from "node:test";
import assert from "node:assert/strict";
import { summarizeUsage } from "../lib/usage.ts";

const now = Date.parse("2026-11-07T12:00:00Z");
const row = (keyId: string, day: string, requests: number, rejected = 0) => ({ keyId, day, requests, wsMessages: 1, rejected });

test("agrège par jour et par clé sur une fenêtre complète", () => {
  const s = summarizeUsage([row("a", "2026-11-07", 10, 2), row("b", "2026-11-07", 5), row("a", "2026-11-01", 3), row("a", "2026-09-01", 99)], now);
  assert.equal(s.days.length, 30);
  assert.equal(s.days.at(-1)!.day, "2026-11-07");
  assert.deepEqual(s.today, { requests: 15, ws: 2, rejected: 2 });
  assert.deepEqual(s.total, { requests: 18, ws: 3, rejected: 2 });
  assert.equal(s.peak, 17);
  assert.deepEqual([...s.perKey].map(([k, c]) => [k, c.requests]), [["a", 13], ["b", 5]]);
});

test("sans données : jours vides et peak non nul", () => {
  const s = summarizeUsage([], now);
  assert.equal(s.peak, 1);
  assert.deepEqual(s.today, { requests: 0, ws: 0, rejected: 0 });
});
