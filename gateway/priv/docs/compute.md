# Computing over history (`ctx.compute`)

`ctx.compute(plan)` runs an aggregate over the trades of **every token** (or
of a list of tokens) in a window, described as data and run by the service
next to the history: each hour is read once for all tokens and all the plans
of the call, instead of one token at a time. Nothing you write runs there:
a plan only combines the operators below. The answer is the same as the same
computation written in JavaScript over `ctx.data.tokenTrades` (same trades,
amounts, quote rules, rejected operations and window `[since, until)`),
including the open hour.

```ts
import { defineProgram, computeRows } from "@johannc-dev/zyrk";
export default defineProgram({
  functions: {
    async hot(ctx) {
      // Top 20 tokens by SOL volume of the last 15 minutes, with at least 30 distinct buyers.
      const r = await ctx.compute({
        range: { last: "15m" },
        groupBy: ["token"],
        measures: {
          volume: { sum: "quoteAmount" },
          buyers: { countDistinct: "trader", where: { side: "buy" } },
        },
        having: { buyers: { gte: 30 } },
        top: { by: "volume", n: 20 },
        allowPartial: true,
      });
      return computeRows(r); // [{token, buyers, volume}, …], largest volume first
    },
  },
});
```

**A plan** (JSON; unknown fields are refused, `invalid_plan` names the field):

- `range`: `{since, until?}` (ms) or `{last: "15m", until?}`; `until`
  defaults to now; 31 days at most.
- `tokens`: only these mints (up to 10 000; a few of them are read token by
  token, as `ctx.data` reads them).
- `created`: `{since, until}` or `{last}`: only the tokens created in that
  window (their `create` seen in its hours). Range and `created` together
  span 31 days at most.
- `quote`: which trades count, by quote mint: `"SOL"` (default), a mint,
  `"auto"` (per token: SOL when it has a SOL trade in the range, else its
  quote with the most trades, as `tokenTotals`; needs `token` in `groupBy`;
  not with `anchors`: pick a quote there)
  or `"any"` (then quote amounts are measured only with `quoteMint` in
  `groupBy`).
- `where`: a filter on trade fields: `side` (`"buy"`, `"sell"`), `protocol`
  (`"pumpfun"`, `"pumpswap"`, `"meteora-dbc"`, `"meteora-damm-v2"`), `token`, `trader`, `quoteMint` (`"SOL"` names
  the SOL mint), `timeMs`, `ageMs` (time since the token's creation),
  `quoteRaw`, `tokenRaw` (exact integers; write values beyond 2^53 as decimal
  strings), `quoteAmount`, `tokenAmount`, `execPrice` (`quoteAmount /
  tokenAmount`: the real price, fees included, as amounts are what the
  trader really paid or got; see [Trades](data-trades.md)), `isCreator` (the trader signed the token's creation),
  `marketFlags`, `orderFlags`, `signalFlags` (bits, see below). A field takes a value
  (equality) or operators `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `notIn`,
  and for flags `hasAll`, `hasAny`, `hasNone` (a mask); several fields or
  operators all must hold; combine with `and`, `or`, `not`. A comparison with
  an unknown value (no trader, a creation not seen) is false, `ne` included.
- `groupBy`: up to 4 of `"token"`, `"trader"`, `"quoteMint"`, `"side"`,
  `"protocol"`, `{time: "1m"}` (UTC buckets), `{age: "1m"}` (buckets since
  creation). No `groupBy`: one row.
- `measures` (1 to 16, named; results list them in name order):
  `{count: true}`, `{countDistinct: "trader" | "token" | "quoteMint"}`,
  `{sum | min | max | avg | first | last: field}`, `{ratio: [a, b]}`
  (`Number(a) / Number(b)` of two other measures). Each may take its own
  `where`. Exact integer sums and min/max/first/last of `quoteRaw`/`tokenRaw`
  are `bigint` (`compute_overflow` beyond 64 bits); NaN values (an
  `execPrice` of no amounts) are left out.
- `having`: a filter on measures and keys of a group. `top: {by, n, per?}`:
  the `n` groups with the largest `by` (per partition of the `per` keys).
  `orderBy`: `["time", {by: "volume", desc: true}]`. `limit`.
- `allowPartial`: accept a window not fully covered, or operations that
  normalization rejects (counted in `skipped`); without it, the call fails
  with `partial_coverage` or `history_preparing` as a read does.
- `with`: stages, measures per token readable from the plan's `where` as
  `"<stage>.<measure>"` (a join by token; one more pass over the hours).
  A stage measures each token over the range: no `anchor`, `asOf` nor
  `window` there.
- `anchors`: windows around a trade (below).

**An array of plans** (up to 8) is one read for all: `ctx.compute([p1, p2])`
answers `[r1, r2]` (a parameter grid costs about one plan). Their windows
together span 31 days at most (`invalid_window`). Measure names have no `.`
nor `@`; each column name appears once.

**The answer**: `{length, keys, measures, columns, coverage, complete,
skipped, stats}`. `columns[name]` holds `length` values: addresses and names
as strings (`null`: a trade without trader), numbers as a `Float64Array`
(time buckets: the bucket's first ms), exact integers as `bigint` (or
`null`). `computeRows(r)` gives the rows as objects. `stats`: hours read,
trades read, groups, the service's time (`cpuMs`, every thread: history
reading done for you, not your CPU).

**Order of a token's trades.** `first`, `last` and anchors follow each
token's own sequence: the order `ctx.data.tokenTrades(mint, { withOrder: true
})` returns (hours in order, each by `slot`, `txIndex`, `eventIndex`, then
the provider's order; a trade whose transaction is not known yet comes last
in its slot). Within one token this is exact; between tokens it is only a
fixed, deterministic order.
