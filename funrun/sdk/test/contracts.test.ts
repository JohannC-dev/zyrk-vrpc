import { test } from "node:test";
import assert from "node:assert/strict";
import { Option, Schema } from "effect";
import { Subscription } from "../dist/contracts.js";

const decode = Schema.decodeUnknownOption(Subscription);
const sub = (trigger: object) => ({
  function: "on",
  trigger,
  recovery: "replay",
});

test("subscription triggers accept decimal factors and volume windows", () => {
  for (const factor of [2, 11, 1.01, 1.2, 1.1111]) {
    const t = {
      kind: "priceVariation",
      mode: "fall",
      factor,
      durationMs: 15000,
    };
    assert.ok(Option.isSome(decode(sub(t))), String(factor));
  }
  for (const factor of [1, 1.009, 11.5, 1.23456, "2"]) {
    const t = {
      kind: "priceVariation",
      mode: "rise",
      factor,
      durationMs: 15000,
    };
    assert.ok(Option.isNone(decode(sub(t))), String(factor));
  }
  assert.ok(
    Option.isSome(
      decode(sub({ kind: "volume", thresholdRaw: "5", windowMs: 60000 })),
    ),
  );
  assert.ok(Option.isSome(decode(sub({ kind: "volume", thresholdRaw: "5" }))));
  for (const windowMs of [999, 3600001, 1.5]) {
    assert.ok(
      Option.isNone(
        decode(sub({ kind: "volume", thresholdRaw: "5", windowMs })),
      ),
    );
  }
});
