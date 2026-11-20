# Quotes, old hours, coverage and retention

- Every trade has its `quoteMint` and `quoteDecimals` (the quote's
  decimals), whatever the quote.
- Rows sent before **2026-10-29 18:15 UTC** have no `quoteDecimals` from the
  provider: they read at the decimals of a table of 2 156 quotes (same
  result as rows carrying them). Still rejected (counted in `skipped`, the
  hour `complete: false`): trades in a quote missing from that table, and
  liquidity adds and removals of those hours. New quotes appear every hour,
  so about 2.6 % of the operations quoted outside SOL/USDC in those hours
  stay skipped (two October hours sampled). A local export made before this
  rule keeps them skipped until it is made again.
- Which quote a read counts: `walletTrades`/`tokenTrades` return every
  quote. `tokenTotals`: SOL by default, `quote: "auto"` or a mint.
  `volumeSearch`: SOL by default or a mint, never `"auto"`. `ctx.compute`:
  `"SOL"` by default, a mint, `"auto"` or `"any"`.

## Coverage and retention

`coverage` says what history a read could use: `complete`, `gaps`
(`[{fromMs, toMs, reason}]`), `retentionHorizonMs` (history before it is no
longer kept), `beforeRetention`, `availableFromMs`, `sealedUntilMs`,
`liveUntilMs`, `preparing`. You find it in each answer of `tokenTotals`, in
each page of `volumeSearch`, in each `ctx.compute` answer and, after
`zyrk export`, in `data/reads/<id>/read.json`.

History is kept for a whole number of UTC days, between 30 and 60
depending on the host: `retentionHorizonMs` is a UTC midnight that moves
forward one day each day. Read it rather than assuming a value. A window that starts before
it fails with `partial_coverage` unless partial results are allowed.
