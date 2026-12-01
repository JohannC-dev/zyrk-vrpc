# Token snapshots, creator history and helpers

The state of **every token** frozen at fixed ages since its creation:
**1, 2, 5, 10 and 30 min, 1 h, 1 h 30, 2 h, then every 30 min** until its
last trade, and its **latest known state**. Computed once by the service
for everyone, from the same trades `tokenTrades` returns (in on-chain order,
with the sequence time of `ctx.compute`: the largest `timeMs` so far).

- `ctx.data.tokenSnapshots(q)`, with **one** of `created: {sinceMs, untilMs}`
  (tokens created in that window, 31 days at most) or `mints: [...]` (1 to
  1000); `ages`: ages in ms, each one of the ages above (default: every
  age); `latest: true` adds each token's latest state; `carry: true` (with
  `ages`) gives, at an age the token did not live to, its last state
  (`kind: "final"`), once that age is more than an hour before the end of
  the hours built.
- `ctx.data.creatorHistory(wallet, {sinceMs?, untilMs?, ages?, carry?})`: the
  tokens whose creation `wallet` **signed** (not `creatorFeeRecipient`),
  created in the window (31 days at most; default: the 31 days before
  `untilMs`, now by default), one row per token (its latest state) plus the
  `ages` asked. Its read of the wallet counts in history reads as
  `walletTrades` with `withMarket` and `withEvents` would.
- The answer has the shape of a `ctx.compute` result (`length`, `keys`,
  `measures`, `columns`, `coverage`, `complete`, `stats`; `computeRows(r)`
  gives objects), one row per token and age, sorted by creation time, token,
  age (latest state last). Columns: `token`, `ageMs`, `kind` (`"age"`,
  `"final"`, `"latest"`), `createdMs`, `creator` (the signer of its
  creation), `quoteMint`, `quoteDecimals`, `tokenDecimals`, `asOfMs`,
  `lastTradeMs`, `buys`, `sells`, `buyers`, `sellers`, `holders`,
  `buyQuoteRaw`, `sellQuoteRaw` (`bigint`), `buyVolume`, `sellVolume`,
  `lastPrice`, `athPrice`, `athMs`, `top1Raw`, `top10Raw` (`bigint`),
  `top1Share`, `top10Share`, `creatorBoughtRaw`, `creatorSoldRaw`
  (`bigint`), `creatorSoldShare`, `creatorFirstSellMs`, `migratedMs`,
  `curveEndMs`, `otherQuoteTrades`, `skipped`, `flags`. Counts, volumes and
  prices are in the token's quote (that of its first trade); `migratedMs` /
  `curveEndMs` cover both Pump.fun → PumpSwap and Meteora DBC → DAMM v2 /
  PumpSwap transitions. Positions (`holders`, `top1Raw`, `top10Raw`,
  `top1Share`, `top10Share`) count every quote and include wallet-to-wallet
  SPL transfers and SPL / Token-2022 burns, while excluding pool addresses and
  Meteora DBC / DAMM v2 custody authorities (`FhVo3…`, `HLnp…`). A trade
  through a router counts for its `trader` (the router's account), in every
  hour: the router-to-wallet moves (`routerHop` transfers) are not applied.
- **Coverage.** Snapshots are built sealed hour by sealed hour, in order,
  about an hour after the hour ends: the open hour is not covered (read
  `tokenTrades` for it). `coverage.snapshotsUntilMs` is the end of the last
  hour served; `complete` is true when every sealed hour is served and the
  `created` window ends before it. When an hour is being rebuilt (its data
  changed), reads stop before it (`snapshotsUntilMs` earlier, `complete:
  false`): read again later. Tokens created before the retained history
  have no snapshot.
- **Limits.** At most 100 000 rows per answer, counted as they are read
  (with `latest` or `carry`, each token followed counts as one):
  `snapshot_result_limit`, narrow the window or ask fewer ages (a whole day
  at every age is about 176 000 rows; a day at one age about 17 000; a
  day's latest states about 45 000). At most 1 GiB of snapshots decompressed
  per call (a day is about 14 MB): `query_work_limit`. 256 ages, 1000 mints.
  The answer's columns count in history reads. A malformed query:
  `invalid_argument`.

## Helpers

`compareChainOrder`, `OrderFlag`, `tradeId`, `tradeAt`, `addressAt`,
`addressIndex`, `mintOf`, `traderOf`, `poolOf`, `quoteMintOf`, `sideOf`,
`operationTradeId`, `isDelivery`, `isFinal`, `Side`, `MarketFlag`,
`MarketEvent`, `priceFactor`, `deliveryNow`, `computeRows`, `SOL_MINT`,
`HOUR_MS`.
