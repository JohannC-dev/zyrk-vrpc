# Triggers and deliveries

- Triggers: `{kind:"trade", mint?, wallet?}`, `{kind:"volume", thresholdRaw, mint?, quote?, windowMs?}`,
  `{kind:"priceVariation", mode, factor, durationMs, mint?}`,
  `{kind:"interval", everyMs}` (1 s to 24 h),
  `{kind:"poolEvent", mint?, events?}` with `events` among `migrate`,
  `createPool`, `add`, `remove`, `create` (default: all). Omit `mint` to react
  to **any** token. A subscription is `{function, trigger, recovery:
  "latest"|"replay", maxReplayEvents?}` (`replay` catches up after an
  interruption, `latest` skips to now). 64 subscriptions per program.
  Deliveries of one subscription run one at a time, in order.
- `maxReplayEvents` (default and maximum 1000) counts the subscription's own
  events, not every trade of the market: a filtered `trade` or a `volume`
  subscription keeps up with the market whatever its rate, and gets no
  delivery while nothing matches. Only when more of its own events than
  that are waiting does it get one `replay_limit` gap (its oldest events
  are skipped). Trades are kept for about 10 000 publications (around 30 s,
  less at market peaks): a subscription stopped longer gets one `retention`
  gap for the whole hole (then a `replay_limit` one if what is left of its
  own events is still more than `maxReplayEvents`). A new subscription starts
  now; with `recovery:"latest"`, one not served for over 5 s skips to now
  with one `recovery_disabled` gap.
- A delivery that fails for good with any error that is not an
  infrastructure one (an uncaught exception, but also a limit such as
  `cpu_limit` or `read_limit`; not `account_memory_limit`) pauses its
  subscription (`zyrk inspect` shows it). Infrastructure errors are retried
  (up to 3 attempts in all) and do not pause it. Redeploying resumes the
  subscriptions the program declares; `ctx.subscriptions.set` of the same
  name resumes one it added.
- The function receives a delivery (`isDelivery(args)`): `{kind: "events",
  subscription, events: [...], replay?}`, at most 32 events. Events:
  `{kind:"trade", operation}`, `{kind:"volume", operation, windowMs?,
  windowQuoteRaw?}`, `{kind:"poolEvent", event}`, `{kind:"interval",
  scheduledAt}`, `{kind:"priceVariation", signal}`, `{kind:"priceStatus",
  status}`, `{kind:"gap", reason, …}` (what was lost is always said:
  `retention`, `replay_limit`, `missing_events`, `source_reset`,
  `price_coverage`, `window_not_observed`…).
- An `operation` (trade), abridged:

  ```json
  {"id":"hour:line:op","mint":"…","pool":"…","protocol":"pumpfun|pumpswap|meteora-dbc|meteora-damm-v2","trader":"…","signature":"…|null",
   "side":"buy|sell","token":{"raw":"…","amount":"…","decimals":6},
   "quote":{"mint":"So11111111111111111111111111111111111111112","raw":"…","amount":"…","decimals":9},
   "time":{"ms":0,"receivedMs":0},"order":{"slot":0,"ord":"hour:line:op"},"tx":{"id":0,"index":0,"flags":["bySignature"]},
   "prices":{"priceSol":{"value":"…","kind":"provider_reported_unvalidated"}},"usdValue":{"amount":"…","validated":false},
   "market":{"tokenReserveRaw":"…|null","quoteReserveRaw":"…|null","virtualTokenReserveRaw":"…|null","virtualQuoteReserveRaw":"…|null",
     "virtualTokenReserveSignedRaw":"…|null","virtualQuoteReserveSignedRaw":"-…|null","reserveConvention":"after_row","poolFeeBps":"…","routeFeeBps":"…","signer":"…"},
   "publishSeq":0,"cumulativeQuoteRawAfter":"…|null","sinceCreationComplete":true,"signalEligible":true}
  ```

  `id` is the trade id of history columns (`operationTradeId(op)`): a trade
  received live and read later in history is recognised.
- A `poolEvent` delivery is `{kind:"poolEvent", event}`: `event.kind`, `mint`,
  `pool` (a migration's **new** PumpSwap or Meteora DAMM v2 pool), `trader` (liquidity provider of
  `add`/`remove`, `null` when the row's liquidity operations have several),
  `token.raw`/`quote.raw` (total added or removed by all the row's liquidity
  operations, unsigned; `"0"` on the unchanged side of a one-sided change; the
  provider's signed `changeLiquidity` rows are `add` or `remove` too),
  `market.tokenReserveRaw`/`quoteReserveRaw` (reserves **after** the event),
  `id` = `"hour:line:65535"` (its `withEvents` row in history).
- `volume` without `windowMs`: fires once, on the trade that brings the
  token's volume since creation (in that trade's quote; `quote` to watch
  one) to at least `thresholdRaw`. Only when the service knows that volume
  for sure and the trade is on time, i.e. both flags of the operation are
  true:
  - `sinceCreationComplete`: the service saw the token's creation live and
    every trade of it since. A token created before the service's live
    stream last started, or before an interruption of that stream (restart,
    outage, lost rows), never fires: its total is not known for sure
    (`cumulativeQuoteRawAfter` may then be `null`). Older tokens: check
    their volume with `tokenTotals` instead.
  - `signalEligible`: the trade reached the service shortly after it was
    received (30 s by default). Trades that arrive late, e.g. caught up
    after an outage, never fire.
  These trades are skipped without any `gap` event: a function can stay
  silent for these reasons alone.
- `volume` with `windowMs` (1000..3600000): the token's volume over the
  last `windowMs` (provider time) goes from below the threshold to at least it
  on a trade; the event adds `windowMs` and `windowQuoteRaw`. It fires again
  only after the window volume fell back below the threshold. Trades that
  are not `signalEligible` (late) are ignored, without a `gap`. It needs one
  full window (+30 s) observed after a service restart or a stream loss;
  trades it could not judge (that time, or a subscription lagging more than
  the largest window + 10 min) come as `{kind:"gap",
  reason:"window_not_observed", after, resumeAfter, missed}`, never
  silently.
- `priceVariation`: a token's price rises (`rise`), falls (`fall`) or both
  (`both`: the rise and the fall within the same window, in any order) by
  `factor` within `durationMs` (15000..3600000). `factor`: 1.01 to 11, at
  most 4 decimals. `rise`: end ≥ start × factor; `fall`: end ≤ start ÷
  factor. Percent helper: `priceFactor(20)` = 1.2 (+20 %),
  `priceFactor(-10)` = 1.1111 (−10 %). Without `mint` it watches every
  token. The `signal` carries `metric: "price_variation"`, the token in
  **`series.mint`**, `rule`, `legs` (`[{direction, proof}]`, the two
  witness points), `observedAtMs`, `emittedAtMs`. Only SOL-quoted trades of
  at least 0.001 SOL count; the price is the observed average execution
  price (`priceBasis: "average_execution_price"`), not the pool's marginal
  price. `priceStatus` events report the rule's state (e.g.
  `{state: "unavailable", reason}`). 8 price subscriptions per account; the
  service holds at most 128 distinct global rules and 4096 distinct token
  rules (`price_rule_limit` beyond).
- Time inside a handler: `deliveryNow(delivery)` (the simulated clock in a
  replay, else now).
