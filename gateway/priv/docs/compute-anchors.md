# Windows around a trade (`anchors`)

```ts
// Copy trading: each wallet's first buy of a token, the price 3 s and 10 s
// later, the volume of the next 10 s; without trades of abandoned blocks nor
// mayhem tokens; SOL only.
import { OrderFlag, MarketFlag } from "@johannc-dev/zyrk";
const r = await ctx.compute({
  range: { since, until },
  quote: "SOL",
  where: { orderFlags: { hasNone: OrderFlag.notFinalized }, marketFlags: { hasNone: MarketFlag.mayhem } },
  anchors: { by: ["trader", "token"], where: { side: "buy" } },
  measures: {
    buyTime: { anchor: "timeMs" },
    buyQuote: { anchor: "quoteAmount" },
    buyTokens: { anchor: "tokenAmount" },
    buyPrice: { anchor: "execPrice" },
    price: { asOf: "execPrice", offsetMs: [3000, 10000] }, // columns "price@3000", "price@10000"
    volume10s: { sum: "quoteAmount", window: [0, 10000] },
  },
  allowPartial: true, // over every token, one skipped operation would fail the call
}, { output: { area: "short", key: "copy/2026-11-07.jsonl" } }); // large: written to storage
```

- One row per **anchor**: the first trade, in its token's sequence, of each
  group of `anchors.by` (which includes `token`) among the trades kept by the
  plan (`quote`, `where`) and `anchors.where` (`pick: "first"`, the only
  choice: `"last"` is refused).
- **Time along a token's sequence**: each trade's `timeMs` (provider time,
  ms), raised to the largest `timeMs` before it in the sequence, so that time
  never goes back. Offsets and windows use this time `t` of the anchor; the
  on-chain block time (1 s) is not used.
- `{anchor: field}`: a field of the anchor trade.
- `{asOf: field, offsetMs: n}`: `field` of the **last** trade of the token
  whose time is at or before `t + n`; for `n >= 0`, among the trades at or
  after the anchor in the sequence (so the answer is never a trade before
  your buy: with no trade in between, it is the anchor itself); for `n < 0`,
  among those before it. `direction: "after"`: the **first** trade at or
  after `t + n`. `withinMs` (default and at most 1 h) bounds how far from
  `t + n` it looks; none found: `NaN` / `null`. `offsetMs` may be an array:
  one column per offset, `"<name>@<offset>"`.
- `{sum | count | … : field, window: [a, b]}`: over the token's trades
  whose time is in `[t + a, t + b)` (`a >= 0`: from the anchor on), within an
  hour of the anchor.
- Groups of `(trader, token)` with plain measures also work: `{first:
  "timeMs", where: {side: "buy"}}`, `{first: "quoteAmount", where: {side:
  "buy"}}`… with the same `where` describe the same trade (the first buy).

**Flags.** `marketFlags` is `market.flags` of a read (`MarketFlag`), with
the chain bits (`chainBreak`, `chainUnchecked`, `quoteChainBreak`,
`quoteChainUnchecked`) as a read without `withOrder` of the
token's whole hour sets them (in provider order, whatever the plan's range:
a read whose window starts within an hour sees each pool's first trade there
unchecked). `orderFlags` is `order.flags` (`OrderFlag`): `notFinalized`
(128) marks a trade of an abandoned block; for the open hour and hours whose
on-chain order is not known yet, every trade has `unknownNotCovered` (32),
so `hasNone: OrderFlag.notFinalized` keeps them (require
`hasAny: OrderFlag.known` to keep only checked ones). `signalFlags` is the
`signalFlags` column of `ctx.data` (`SignalFlag`, manipulation signals,
below).

**Manipulation signals (`SignalFlag`).** The service marks trades whose
gains an outside trader could not reach. Read them as the column
`"signalFlags"` named in `columns` of `ctx.data.tokenTrades` /
`walletTrades` (a `Uint8Array`, only when named), or as `signalFlags` in
`where` of `ctx.compute` (`hasNone`, `hasAny`). Bits:
- `reserveJump` (1): the trade's provider row multiplies its pool's
  effective SOL (quote) reserve by 5 or more (bonding curve: the virtual SOL
  reserve; PumpSwap: real reserve plus the signed virtual part, real only on
  inverted pools). Mostly near-empty pools.
- `bundle` (2): a buy in the creation slot of a bundled launch: at least 3
  wallets other than the creator buy in that slot, together at least 5 % of
  the supply. Every buy of that slot is marked, the creator's included.
- `wash` (4): a leg of a wallet's buy/sell round trip on the token (2 slots
  at most apart, token amounts within 5 %), inside one transaction or
  repeated (at least 3 round trips of that wallet on the token within 30
  minutes).
- `unchecked` (128): no signals for this trade's hour yet; the other bits
  are 0. An hour gets its signals once the next hour is sealed too (1 to 2
  hours after the trade); the open hour is always `unchecked`. Add
  `SignalFlag.unchecked` to a `hasNone` mask to keep checked hours only.
Measured on a real day: about 2.4 % of trades are marked (wash 2.3 %,
bundle 0.14 %, reserveJump 0.013 %).

**Candles.** `candles(ctx, mint, { interval, since, until?, quote?, where?
})` from the SDK runs one `ctx.compute` plan (`groupBy: [{time: interval}]`,
first/max/min/last `execPrice`, `sum` of `quoteAmount`, `count`) and returns
`{timeMs, open, high, low, close, volume, trades}` per bucket with trades,
in time order; `candlesPlan(mint, options)` gives the plan alone. `"1s"`
candles over a token's whole first day take about half a second of service
time. At most 31 days and 100 000 candles per call: split longer windows.

**Writing to storage.** `ctx.compute(plan, { output: { area, key } })` writes
the rows to `ctx.storage[area]` as JSON lines (`application/x-ndjson`): one
object per row, keys then measures by name, exact integers as decimal text,
NaN and infinities as `null`. Same quotas and pacing as `ctx.storage`; one
storage object: up to 64 MiB of JSON lines (about 250 000 rows of the copy
trading plan above) and 2 000 000 rows, checked before anything is written
(`compute_result_limit`: split the range); one plan per call. Answer: the summary
(`length`, `keys`, `measures`, `coverage`, `complete`, `skipped`, `stats`)
and `output: {area, key, rows, bytes, etag}`. One `output` is written at a
time per execution: with several at once (`Promise.all`), the next one
starts when the previous one is written.

**More use cases.**

```ts
const day = 86_400_000, now = Date.now();
// 30-day "strong start" backtest: SOL volume in the first 5 minutes vs the next hour.
await ctx.compute({ range: { since: now - 30 * day, until: now }, created: { since: now - 30 * day, until: now - 2 * 3_600_000 },
  groupBy: ["token"], allowPartial: true,
  measures: { early: { sum: "quoteAmount", where: { ageMs: { lt: 300_000 } } },
              next: { sum: "quoteAmount", where: { ageMs: { gte: 300_000, lt: 3_900_000 } } } },
  having: { early: { gt: 0 } } }, { output: { area: "short", key: "strong-start.jsonl" } });
// Snipers: buys within 30 s of creation, and how many of those tokens did over 100 SOL in their first hour.
await ctx.compute({ range: { since: now - 7 * day, until: now }, created: { since: now - 7 * day, until: now - 3_600_000 },
  with: { outcome: { measures: { vol1h: { sum: "quoteAmount", where: { ageMs: { lt: 3_600_000 } } } } } },
  where: { side: "buy", ageMs: { lt: 30_000 } }, groupBy: ["trader"],
  measures: { sniped: { countDistinct: "token" }, winners: { countDistinct: "token", where: { "outcome.vol1h": { gt: 100 } } } },
  having: { sniped: { gte: 5 } }, orderBy: [{ by: "winners", desc: true }], limit: 1000, allowPartial: true });
// One-minute candles of a token since its creation (31 days at most;
// createdMs is null for a token created before retention).
const info = await ctx.data.tokenInfo(mint);
const since = Math.max(info.createdMs ?? now - 31 * day, now - 31 * day);
await ctx.compute({ range: { since, until: now }, tokens: [mint], groupBy: [{ time: "1m" }],
  measures: { open: { first: "execPrice" }, high: { max: "execPrice" }, low: { min: "execPrice" },
              close: { last: "execPrice" }, volume: { sum: "quoteAmount" } }, orderBy: ["time"], allowPartial: true });
// Rugs: the creator sold 80 % or more of what it bought within 10 minutes.
await ctx.compute({ range: { since: now - day, until: now }, created: { since: now - day, until: now - 600_000 },
  where: { isCreator: true, ageMs: { lt: 600_000 } }, groupBy: ["token"],
  measures: { bought: { sum: "tokenRaw", where: { side: "buy" } }, sold: { sum: "tokenRaw", where: { side: "sell" } },
              soldShare: { ratio: ["sold", "bought"] } },
  having: { soldShare: { gte: 0.8 } }, allowPartial: true });
// A parameter grid: one read, several thresholds.
await ctx.compute([5, 10, 50].map((t) => ({ range: { since: now - day, until: now }, groupBy: ["token"], allowPartial: true,
  measures: { n: { count: true, where: { quoteAmount: { gte: t } } } }, having: { n: { gte: 1 } } })));
```

**Limits of `ctx.compute`** (function limits, [Hosted function limits](function-limits.md)). The service's time
for `ctx.compute` is not your CPU (`cpuMs`) nor your read time: it is
counted apart (`computeMs` in `GET measurements`).

- Per execution: 5 minutes of the service's time and 4 billion trades read
  (`compute_limit`). No daily limit per account.
- One call: 100 000 result rows (2 000 000 with `output`,
  `compute_result_limit`, checked before the rows are built), about 768 MiB
  of memory (estimated: hours being read, groups, distinct values, rows of
  the result; `compute_memory_limit`: group less finely, narrow the range,
  or filter more): a day grouped by `[trader, token]` (4 M groups) does not
  fit. The result's size counts in the history read limit (256 MiB) unless
  written to storage.
- Your account runs **one `ctx.compute` call at a time**, on a few cores:
  calls of executions running at once wait for their turn. The wall time of
  a call and of its wait for its turn do not count in the 60 s wall limit
  (given back whole, within the execution's 14 minutes of waits, shared
  with the history read waits); the call's own limit is its 5 minutes of
  service time. A wait for the turn that would use up those 14 minutes ends
  with `compute_limit`, `retryAfterMs` 5000 and a message that says so:
  start fewer compute calls at once (one call grouped by wallet rather than
  one execution per wallet, or one execution after another).
- A call is stopped with its execution (wall time, cancellation). All these
  can be caught.
- About 3 s of the service's time per day of every token (a whole day of
  trades): 30 days take about a minute and a half of it, within the 5
  minutes of one execution.

**Locally.** `zyrk export --compute '<plan or [plans]>' --out data` saves
the service's answer for that plan (`POST /v1/functions/compute`
`{plan}`, within one request: split long ranges; relative windows are
resolved then); `zyrk dev` answers `ctx.compute` with it (the same plan,
same JSON) and throws `local_data_missing` with the command otherwise.
