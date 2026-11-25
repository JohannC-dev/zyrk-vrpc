# Token reads: `tokenTotals`, `tokenInfo`, `volumeSearch`

`ctx.data.tokenTotals(mint, {quote?})`: the token's volume since creation in
one quote: `{mint, quoteMint, quoteDecimals, quotes, cumulativeRaw, buyRaw,
sellRaw, buys, sells, known, asOfMs, scope, coverage, partial,
sinceCreation: {complete, createdMs, reason}, creation, metadata}` (raw
amounts are decimal strings, in units of `quoteDecimals`).

- Quote: without `quote`, SOL, always (a token traded only in USDC then
  shows zero). `quote: "auto"`: SOL, unless the token has trades in other
  quotes only (then its quote with the most trades). `quote: "<mint>"`: that
  quote. `quotes` lists every quote the token traded in, `{quoteMint, buys,
  sells}`, most trades first.
- `quoteDecimals` is known for SOL, USDC, any quote the token's rows give
  and the quote table (else `null`: amounts are then at 18 decimals and
  never complete).
- The sum covers retained history only: it is a volume since creation only
  when `sinceCreation.complete` is true.
- `creation` has `timeMs`, `slot`, `signature`, `signer` (the wallet that
  signed the creation), `creator` (the creator fee recipient, falling back to
  `signer` for Meteora DBC creations where no separate fee address is sent),
  `pool`, `initialBuyRaw`, and its `name`/`symbol`/`uri`, or is `null`
  (creation before retention, or in the open hour).
- A call that needs too much work fails with `query_work_limit`.

## `tokenInfo`

`ctx.data.tokenInfo(mint)`: `{mint, known, createdMs, creation, metadata}`,
no volumes, at most two rows decoded (a few ms); prefer it to `tokenTotals`
when volumes are not needed. `metadata` (also in `tokenTotals`) holds the
**latest known values**, copied from the newest row of the token reachable
without a scan (last row of the newest open hour, else of its last sealed
hour, else its `create`): `name`, `symbol`, `uri`, `supply` (token units,
may be fractional), `decimals`, `tokenProgram`, `mintAuthority`,
`freezeAuthority`, `quoteMint`, `quoteName`, `quoteSymbol`, `quoteUri`,
`quoteDecimals` (`null` when the row lacks them; names cut at 128/64/512
UTF-8 bytes, with `namesAsOfMs`/`namesTruncated`), plus `asOfMs`, `slot`,
`signature` of that row and `source` (`"open"` or `"sealed"`). `null`
without any row. `creation` (and `createdMs`) is only looked for in the
token's first retained row: `null` for a token created before retention.
For a token created in the open (current) hour, `createdMs` is already set
while `creation` stays `null` until that hour is sealed.

## `volumeSearch`

`ctx.data.volumeSearch({since, until, min?, max?, quote?, limit?, allow_partial?})`:
tokens ranked by volume (buys + sells, all pools of the mint, descending,
then by mint), an async iterator of pages (the SDK follows the cursor).

- `since`/`until` are Unix **seconds aligned to the minute**, range
  `[since, until)`, ≤ 31 days.
- `min`/`max` are decimal amounts of the quote.
- Quote: SOL by default; `quote: <mint>` for another; `quote: "auto"` is
  refused with `invalid_quote` (a ranking compares tokens in one quote).
  USD volumes are not available.
- `limit`: items per page, 1 to 1000 (default 100).
- `allow_partial` is `false` by default: a window with a coverage gap (or
  before the retained history) fails with `partial_coverage`; pass
  `allow_partial: true` to rank what is there (`partial: true` on the page).
- A page is `{items, nextCursor, quoteMint, quoteDecimals, unit, scale,
  partial, coverage, window}` (`quoteMint`: the quote counted, as in
  `tokenTotals`; `quoteDecimals`: 9 for SOL, 6 for USDC, else `null`, amounts
  then at 18 decimals; `unit` is `quoteMint` and `scale` the decimals of
  `volumeRaw`), each item `{mint, volume, buyVolume, sellVolume, buys,
  sells, volumeRaw}` (decimal strings; `volumeRaw` at `scale` decimals: 9
  for SOL, 6 for USDC, 18 for another quote).
- A page that needs more than 5 s of work (or 4096 stored blocks) fails with
  `query_work_limit`: narrow the window.

## Token transfers and burns (HTTP)

`GET /v1/tokens/{mint}/transfers?since_ms&until_ms&limit` returns wallet-to-wallet
SPL transfers (`kind: "transfer"`) and SPL / Token-2022 burns (`kind: "burn"`)
for `mint` over `[since_ms, until_ms)` (default: last 7 days; max 31 days;
`limit` 1 to 1000, default 100), sorted by `(slot, timeMs, kind)`.

- Response: `{mint, decimals, items, truncated, complete, corruptHours,
  window: {sinceMs, untilMs}, transfersCoverage: {coveredHours, totalHours},
  burnsCoverage: {coveredHours, totalHours}}`.
- Each item has `kind` (`"transfer"` or `"burn"`), `mint`, `from` (sender or
  burn authority), `to` (recipient wallet, `null` for burns), `amount`,
  `amountRaw`, `decimals`, `slot`, `timeMs` (plus `signer`/`signature` for
  transfers and `txIndex` for burns).
- `burnsCoverage` counts sealed hours only (open hours do not have finalized
  burns yet). Requests exceeding 5 s of server work fail with `429
  query_work_limit`.
