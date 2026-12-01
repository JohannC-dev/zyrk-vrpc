# Reading trades: `walletTrades`, `tokenTrades` and `tokenTradesMany`

`ctx.data.walletTrades(wallet, q)` and `ctx.data.tokenTrades(mint, q)` are
async iterators of `HourBatch`, one hour per batch, oldest first (break out
of the loop to stop reading), with
`q = {sinceMs, untilMs, side?, allowPartial?, withSignatures?, withMarket?, withEvents?, withOrder?, withTx?, columns?, marketColumns?}`.

| Option | Default | Effect |
| --- | --- | --- |
| `sinceMs`, `untilMs` | required | window `[sinceMs, untilMs)`, ≤ 31 days, includes the open hour |
| `side` | both | `"buy"` or `"sell"` only; also removes event rows |
| `allowPartial` | false | accept incomplete hours (`complete: false`) instead of `partial_coverage` |
| `withSignatures` | false | `signatures` (88 characters per trade) |
| `withMarket` | false | `batch.market` (reserves, fees, signer, flags) |
| `withEvents` | false | event rows (`side` 2); implies `withMarket` |
| `withOrder` | false | `batch.order` and on-chain sort |
| `withTx` | false | `batch.tx` (transaction of each trade); order unchanged |
| `columns` | all | only these batch columns, by name; see "Only some columns" below |
| `marketColumns` | `"all"` | `"listed"`: with `withMarket`/`withEvents`, keep only the `market.*` columns named in `columns` (enables fast pre-decoded reads) |

**What a read contains.**

- A **wallet** read: the trades where the wallet is the trader, in every
  quote; with `withEvents` and no `side`, also the tokens the wallet created
  (signed), not the fees it received.
- A **token** read: the rows of that mint only: its own trades (in its own
  pools and their quote) and, with `withEvents` and no `side`, its events.
  Trades of tokens priced in it are in the reads of those tokens;
  `volumeSearch({…, quote: mint})` lists them with their volume in that
  quote. Pump.fun, PumpSwap, Meteora DBC (`meteora-dbc`) and Meteora DAMM v2
  (`meteora-damm-v2`) are covered: a quote that trades on none of them
  (tokenized stocks, tokens launched on other venues) has no rows, its read is
  empty.
- Rows in **any quote** (SOL, USDC or another token: about a fifth of the
  tokens traded in an hour are not quoted in SOL) read alike: each trade
  carries `quoteMint` and `quoteDecimals`. Reads never filter by quote: test
  `quoteMint` yourself.

**A batch** has `hour`, `source` (`"sealed"|"live"`), `complete`, `skipped`,
`length`, `addresses` (dictionary of this batch) and one typed array per
field: `line`, `op`, `slot`, `timeMs`, `receivedMs`, `side` (0 buy, 1 sell,
2 event), `protocol` (0 pumpfun, 1 pumpswap, 2 meteora-dbc, 3 meteora-damm-v2), `mint`/`quoteMint`
(`Uint32Array` indexes into `addresses`, always set), `pool`/`trader`
(indexes into `addresses`, `-1` = absent), `tokenRaw`/`quoteRaw`
(BigUint64, exact), `tokenDecimals`/`quoteDecimals`,
`tokenAmount`/`quoteAmount`, `price`, `priceSol`, `priceUsd`,
`quotePriceUsd`, `usdValue` (provider prices, unvalidated; absent = `NaN`),
`signatures?`. Trade id = `"hour:line:op"` (`tradeId(batch, i)`), the same
id as trades delivered by subscriptions. Without `allowPartial`, an
incomplete hour fails with `partial_coverage`.

- `quotePriceSol` (`Float64Array`, only when `columns` names it): the
  provider's price of one quote unit in SOL (the SOL leg of a multihop
  `SOL -> quote -> token`; `NaN` when absent).
  Not a fast column: it reads from blocks.
- `tokenOwner` (`Int32Array`, only when `columns` names it): for a trade
  through a router, whose `trader` is the router's account (as the
  provider reports it), the wallet that really received (buy) or gave
  (sell) the tokens, as an index into `addresses`; `-1` otherwise. Derived
  from the transaction's balances: the trader's balance did not move by the
  trade's amount and exactly one other wallet (not the pool) did, and that
  wallet is the transaction's signer. Hours written before this change:
  `-1`. Not a fast column. Wallet reads (`walletTrades`) index by `trader`
  and ignore this column; a program that keeps positions by wallet may
  credit the trade to `tokenOwner` when it is `>= 0` (to `trader`
  otherwise), nothing does it for you.
- Provider prices are reported, not validated execution prices. Signatures
  may become unavailable a few hours after the trade.
- One amount rule everywhere: `quoteRaw`/`quoteAmount` (and `usdValue`) is
  what the trader **really paid** (buy) or **received** (sell), **fees
  included**, on pump.fun and PumpSwap alike; `tokenRaw` what the trader got
  or gave (an inverted-pool buy: tokens net of the token fee). So
  `quoteRaw / tokenRaw` is the real execution price. **Changed on
  2026-11-21:** since 14:44:57 UTC the provider reports real amounts; older
  data (other rules: amounts before fees on the curve, gross PumpSwap sells,
  ~70 % of PumpSwap buys before fees) is converted at read. Residual error:
  curve exact for 99 % of trades (±1 raw unit otherwise; 0.30 % on the ~0.1 %
  of trades that pay the protocol fee alone), PumpSwap sells within 2
  lamports, PumpSwap buys off by the pool fee when the instruction (guessed
  from the row's reserves) is wrong (< 0.5 bp for 90 % of buys, −4 bp at the
  1st percentile, 0.05 %-fee pools ambiguous). Meteora pools already
  reported real amounts: not converted.

**Sealed and open hours.** Trades are filed by hour. The current hour is
open (`source: "live"`): readable within seconds, but its rows may still
change when it is sealed. A few minutes after an hour ends it is sealed
(`source: "sealed"`): its rows are final. A trade is therefore in a sealed
hour between a few minutes and about an hour after it happened.
`coverage.sealedUntilMs` says up to where hours are sealed.

**Determinism.** Identical reads (and replays) give identical bytes. The
only change an hour can still get: on-chain order added to it later (its
trades then switch from provider to chain order, visible in `order.flags`
and `orderFallback`).

## Only some columns (`columns`)

`q.columns` lists the batch columns your code uses, by name (`"timeMs"`,
`"quoteRaw"`, `"trader"`, `"market.flags"`…). The batch then holds only
those (the others are `undefined`), plus always `hour`, `source`,
`complete`, `skipped`, `length` and `addresses`. Without `columns` nothing
changes.

- **Same values** as a read without `columns`: same trades, same order,
  same `skipped` and `complete`. One difference: `addresses` keeps only the
  addresses your columns name (in order of first use, trade by trade:
  `mint`, `pool`, `trader`, `quoteMint`, `market.creatorFeeRecipient`,
  `market.signer`), so indexes differ but `addressAt(batch,
  batch.trader[i])` is the same address. `columns: []` reads lengths only.
- **Fast columns**: `line`, `op`, `slot`, `timeMs`, `side`, `protocol`,
  `mint`, `trader`, `quoteMint`, `tokenRaw`, `tokenDecimals`, `quoteRaw`,
  `quoteDecimals`, `tokenAmount`, `quoteAmount`, `market.flags`, plus (hours
  prepared since they were added) `pool`, `market.event`, `market.tokenReserve`,
  `market.quoteReserve`, `market.virtualTokenReserve`,
  `market.virtualQuoteReserve`, `market.virtualTokenReserveSigned`,
  `market.virtualQuoteReserveSigned`, `market.poolFeeBps`,
  `market.routeFeeBps` (and `signalFlags`, joined afterwards).
  - `withOrder` and `withTx` (joined trade by trade) are served fast without
    `withMarket` or `withEvents`; `withTx` only with the first list of fast
    columns (not `pool` or the other columns added since), `withOrder` with
    `market.flags` only on hours prepared since those columns were added.
  - Without `marketColumns: "listed"`, `withMarket` and `withEvents` add
    every `market.*` column (including `market.signer`, `market.priorityFeeRaw`,
    etc.), which reads from blocks (existing behavior unchanged).
  - With **`marketColumns: "listed"`**, `withMarket` and `withEvents` keep
    only the `market.*` columns named in `columns`. A `tokenTrades` read of
    the fast columns above with `marketColumns: "listed"` plus `withEvents`
    and/or `withOrder` is served from pre-decoded files (same values,
    including exact `market.flags` chain bits on cut hours and under
    `withOrder`). Other columns (`price`, `receivedMs`, provider prices,
    `market.holderRewardsBps`, `market.creatorFeeRecipient`, `market.signer`,
    `market.priorityFeeRaw`), `withSignatures`, and `withTx` with
    `withMarket`, `withEvents` or a column added since read from blocks.
    Execution price = `quoteRaw / tokenRaw` (`price` is the provider's).
- `market.flags` alone gives `batch.market.flags` only. On hours prepared
  since the pool and market columns were added, even cut hours and
  `withOrder` are served fast; older hours read cut-hour chain bits, those
  columns, `withEvents` and `withOrder` with `market.flags` from blocks
  (same result).
- `walletTrades` accepts `columns` (smaller batch) but is not served fast.
- **Read limit**: a batch counts the bytes of its columns only
  (`readBytes`), so the same limit reads about 4x more trades with 4
  columns.
- An unknown name, or `columns` that is not an array of strings:
  `invalid_argument`.
- Local runs: `zyrk export --columns timeMs,side,quoteRaw` exports those
  columns only and serves local reads of those columns or fewer; an export
  without `--columns` serves every read (market columns only with
  `--with-market`).

```js
// Backtest over the 200 busiest SOL tokens of a window.
const COLS = ["timeMs", "side", "tokenRaw", "quoteRaw", "quoteMint"];
const mints = [];
for await (const page of ctx.data.volumeSearch({ since: sinceMs / 1000, until: untilMs / 1000, limit: 200 })) {
  for (const item of page.items) mints.push(item.mint);
  break;
}
for (const mint of mints) {
  for await (const b of ctx.data.tokenTrades(mint, { sinceMs, untilMs, allowPartial: true, columns: COLS })) {
    const sol = b.addresses.indexOf(SOL_MINT);
    for (let i = 0; i < b.length; i++) {
      if (b.quoteMint[i] !== sol) continue;
      // b.side[i], b.timeMs[i], execution price b.quoteRaw[i] / b.tokenRaw[i] ...
    }
  }
}
```

## Many tokens at once (`tokenTradesMany`)

History is stored hour by hour, so a loop of `tokenTrades` over many tokens
re-reads the same hour files once per token, in small scattered pieces; on a
cold disk the waits dominate. `ctx.data.tokenTradesMany(q)` reads the same
trades hour by hour instead: each hour opened once for all your tokens, its
pieces read together, the next hours requested while your code handles the
current one.

```js
for await (const b of ctx.data.tokenTradesMany({
  tokens: mints,                 // every token over sinceMs/untilMs, or
  // tokenWindows: [{ mint, sinceMs?, untilMs? }],  // one window per token
  sinceMs, untilMs,
  columns: ["timeMs", "side", "tokenRaw", "quoteRaw", "quoteMint"],
  // and the options of tokenTrades: side, allowPartial, with*...
})) {
  // b.token: the mint; b.tokenIndex: its index in tokens / tokenWindows.
}
```

- **Same batches.** Each batch is exactly the `HourBatch` that
  `tokenTrades(token, its window)` returns for that hour (same columns,
  values, `complete`, `skipped`, `addresses`), plus `token` and
  `tokenIndex`. A token's batches, in order, are those of its own read.
  Same bytes counted against the read limit.
- **Order.** Increasing `hour`, then the order of your tokens. A mint may
  appear twice (two windows): two series of batches.
- **Fast with fast columns** of the first list only (not `pool` or the
  columns added since) and no `with*` option (no `withOrder` or `withTx`
  either). Otherwise it is still exact (same batches, same
  order) but reads each token as `tokenTrades` does (no gain), holding at
  most 32 MB of batches read ahead (one more is read again when its turn
  comes). `marketColumns` is not accepted
  (`invalid_argument`): read those tokens with `tokenTrades`.
- **Checked first.** Each window's coverage is checked at the first
  `next()`: a coverage gap (`partial_coverage`) and `history_preparing` come
  before the first batch. One exception, as with `tokenTrades`: without
  `allowPartial`, an hour holding rejected operations fails with
  `partial_coverage` at its batch, so possibly mid-read (earlier batches
  already delivered).
- **A snapshot at the start.** The read covers the hours as they are at the
  first `next()`: an hour sealed or opened after that is not read (start a
  new read to see it). An hour sealed again meanwhile is read as it is now.
- **Limits.** 1 to 5000 tokens per read; at most 8 reads open at once per
  execution (`break`, an error or the end of a read closes it). Same read
  limits as `tokenTrades`; a long read stops between two pieces of work once
  the read time is used up. Service memory stays bounded per open read: the
  hours where each token has trades, one group of an hour's tokens at a time
  (260,000 trades at most) and, without fast columns, at most 32 MB of
  batches read ahead.
- **Local runs** read each token from its own export, as `tokenTrades`.

Measured cold (disk cache dropped before each run), one real day (24 h,
about 1 M trades per hour), the tokens with the most SOL volume read with 6
fast columns on one thread: 200 tokens 2.9 s → 1.8 s, 1000 tokens 6.5 s →
4.3 s on a local NVMe disk; with a simulated slow disk (1 ms per read missing
from the cache) 200 tokens 6.5 s → 3.1 s, 1000 tokens 27.8 s → 5.5 s. Same
bytes read from the disk either way.

## Market fields (`withMarket`)

`batch.market`: `tokenReserve`/`quoteReserve` (BigUint64, raw, pool state
**after** the provider row), `virtualTokenReserve`/`virtualQuoteReserve`,
`poolFeeBps`/`routeFeeBps`/`holderRewardsBps`, `creatorFeeRecipient`/`signer`
(indexes into `addresses`, `-1` when absent; `signer` is the transaction
signer), `priorityFeeRaw` (lamports), `flags` (`MarketFlag`: reserves 1,
virtualReserves 2 (both virtual sides), multiOpRow 4, chainBreak 8,
chainUnchecked 16, creatorInitialBuy 32, cashback 64, mayhem 128,
feeWithoutToken 256, invertedPool 512: PumpSwap pool inverted on-chain, fees
in tokens, a buy's tokenRaw is what the buyer got, fees taken off, virtualTokenReserve
1024, virtualQuoteReserve 2048, quoteChainBreak 4096, quoteChainUnchecked
8192), `event` (`MarketEvent`, 0 for a trade). Without `withMarket` none of
these is read or sent, unless named in `columns`.

Signed virtual reserves: `virtualTokenReserveSigned`/`virtualQuoteReserveSigned`
(BigInt64, `0n` when absent) hold the provider's value **with its sign**.
They are sent only when named in `columns` (e.g. `{withMarket: true,
columns: ["side", "quoteRaw", "market.virtualQuoteReserveSigned"]}`; remember
`columns` also limits the base columns), never by `withMarket` alone. PumpSwap
sends negative virtual reserves (fees parked in the SOL vault: 342 752 trades
in 24 h; `virtualTokensInPool` on most inverted-pool trades: 4.9 M): the
unsigned columns keep them absent (`0`, flag unset) as before. A signed side
is set when its flag is set (same value) or when it is negative. Operations
(deliveries) carry `virtualTokenReserveSignedRaw`/`virtualQuoteReserveSignedRaw`
(text, may be negative, `null` when absent).

Virtual reserves mean two different things. On pump.fun (bonding curve)
they are the curve's total virtual reserves after the row, the ones its
constant product uses (they already include the real ones). On PumpSwap they
are an amount added to the real reserve, and the value **before** the trade.
A PumpSwap trade usually has one side only (pools created by pump.fun: the
quote side); each side is set when its own flag is (`virtualTokenReserve`,
`virtualQuoteReserve`), else it is 0 (in operations: `null`). Test the side
you need, not `virtualReserves`.

What PumpSwap values are (hour 2026-11-07 12h joined to the chain):
- `quoteRaw`: what the trader really paid or received, fees included (at
  the time of this measure a sell was still the gross amount before fees).
- `quoteReserve`: the on-chain reserve before the trade `+ quoteRaw` (buy)
  or `- quoteRaw` (sell): after the trade, **fees ignored**.
- `virtualQuoteReserve`: the value **before** the trade; may be negative
  (signed column).
- The fee split (LP / protocol / creator / buyback) is not given: no exact
  reserve after a trade can be computed from its row alone.

Effective quote (SOL) reserve = real + virtual, the one that follows
on-chain. Before a trade: `quoteReserve - flow + virtualQuoteReserveSigned`,
the flow being what the pool got (buy, +) or gave (sell, -) **before fees**
(a multi-operation row: its whole quote flow). As `quoteRaw` is the real
amount, a sell took `quoteRaw` plus the pool fee out of the pool
(`quoteRaw * 10000 / (10000 - poolFeeBps)`, within 2 lamports); a buy put in
`quoteRaw` (`buy_exact_quote_in`) or `quoteRaw` minus the fee (`buy`), the row
not saying which. After a trade: the "before" value of the pool's next row (exact
on 98.85 % of trades; unknown for a pool's last trade until another one).
`quoteReserve + virtualQuoteReserve` mixes two instants (right on 1.2 % of
trades, off by up to the trade's fees): do not use it. The provider's
`price` is exactly `(quoteReserve + virtualQuoteReserve) / tokenReserve`
(normal pools), `quoteReserve / (tokenReserve + virtualTokenReserve)`
(inverted pools), `virtualQuoteReserve / virtualTokenReserve` (pump.fun
curve), signed values: a provider price, not the pool's price after the
trade. The service publishes no computed effective reserve or pool price.

Chain checks (token reads with every side only; other reads, Meteora protocols
`2` and `3`, and the first row of a pool in the batch, are `chainUnchecked`
and `quoteChainUnchecked`; so is an inverted-pool row of so many operations
that its possible fees make more than 256 combinations; an inverted-pool row
of several operations sent since 2026-11-21 14:44:57 UTC, and the pool's row
after it, are `chainUnchecked`: no fee reading explains their token reserve
yet). Amounts are real ones, while a pool moves by the amount before fees:
each trade is read both ways and a row breaks when no reading fits:
- `chainBreak` checks the **token** reserve only: the previous row of the
  pool, minus tokens bought, plus tokens sold (and liquidity) does not give
  this row's. Inverted pools: the provider's reserve leaves out the token fee
  of the row's last trade; every possible fee is accepted (a sell's depends on
  the on-chain instruction, and half the protocol fee stays without a fee
  recipient). 24 h: 0.095 % of checked rows.
- `quoteChainBreak` checks the **SOL** side. PumpSwap: the effective reserve
  before this row differs from the previous row's plus its quote flow by more
  than that row's possible fees (`quoteRaw * max(poolFeeBps, routeFeeBps) /
  10000`, rounded up, + 2; plus the row's own fees but its last trade's on a
  multi-operation row; no fee tolerance on inverted pools, whose SOL side
  takes no fee). Pump.fun: `quoteReserve` differs from the previous
  row's plus this row's quote flow by more than 2 raw units a trade. Quote flow: buys and liquidity added
  `+quoteRaw`, sells and liquidity removed `-quoteRaw`. 24 h: 0.19 % of
  normal-pool rows (real jumps: `SweepPoolFee`/`BoostBuyAndBurn` the provider
  does not send, missing rows). `quoteChainUnchecked`: no SOL check (every
  `chainUnchecked` row, a virtual quote reserve on one side of the pair only,
  a previous PumpSwap row without fee rate, local exports made before this
  bit). Read with the provider's amounts, these checks flagged since
  2026-11-21 14:44:57 UTC 91–93 % of curve trades, 46 % of PumpSwap sells,
  100 % of inverted-pool buys; with the one rule (167 398 real rows around
  the change): at most 0.01 % on the curve and normal pools, 0.13–0.57 % of
  checked inverted-pool rows, as before the change.

## Event rows (`withEvents`)

`withEvents: true` (implies `withMarket`; only without `side`) adds pool events
as rows with `side` 2 (`Side.event`) and `op` 65535, their kind in
`market.event`: migrate 1 (new pool in `pool`), createPool 2, add 3, remove
4, create 5, and fee distributions of the token: feeHolders 6,
feeShareholders 7, feeCreator 8, feeSocial 9, feeOther 10 (`quoteMint` =
mint paid, `quoteRaw` = total paid by the row, `tokenRaw` 0, `trader` = the
recipient if only one, else -1). Skip them (`side[i] === Side.event`) when
you sum trades; `sideOf` throws on them.

- Liquidity (PumpSwap and Meteora DAMM v2 pools): add 3 = liquidity added,
  remove 4 = removed, `trader` the liquidity provider (-1 when the row's
  liquidity operations have several), `tokenRaw`/`quoteRaw` the unsigned
  total of all the row's liquidity operations (a Meteora "zap" can list two
  deposits; trades in the same row are not counted), the reserves
  after it in `market.*`. A one-sided change (some pools allow it) has 0 on
  the other side. Since November 2026 the provider sends liquidity as one
  `changeLiquidity` row with signed amounts (read as add or remove by their
  sign; the token side decides mixed signs, never seen on these pools) and,
  until 2026-12-01, also its old `add`/`remove` row of the same transaction:
  each change is one event. In hours received with both, the event is the
  first row's `line`: an `id` taken from those hours before this rule names
  the next line.
- Token reads get every event of the mint.
- Wallet reads get the tokens the wallet created: a `create` row, `trader`
  -1, `market.signer` the wallet, with or without an initial buy (the buy
  row of the same `line`, flag `creatorInitialBuy`). Not the fees it
  received.
- Creator fees collected from a creator vault name no token
  (`feeWithoutToken`) and are in no token read.
- A token created in the open hour has its `create` row there, while
  `creation` of `tokenTotals` stays `null` until that hour is sealed.

## On-chain order (`withOrder`, `withTx`)

`withTx: true` adds `tx` = `{id (Uint32, 0xffffffff unknown), index
(Uint16), flags (TxFlag: bySignature 1, byChain 2, chainIndex 4,
providerIndex 8, unknown 16)}` (same `id` = same transaction); the batch
order does not change.

`withOrder: true` adds `order` = `{txIndex (Uint32, 0xffffffff unknown),
eventIndex (Uint16, rank of the trade's event in its transaction, 0xffff
unknown), blockTimeMs (chain block time, NaN unknown), flags (OrderFlag:
known 1, bySignature 2, ambiguous 4, amountDiffers 8, unknownNoMatch 16,
unknownNotCovered 32, unknownNoKey 64, notFinalized 128)}`; the batch is then
sorted by `(slot, txIndex, eventIndex, line, op)`: exact inside one token;
between tokens of a slot, on-chain only where full chain order exists, else
provider order, stable and deterministic (unknown last in its slot; the open
hour is not ordered yet; `compareChainOrder` sorts across batches).

- By default the service only checks finality: most hours stay in provider
  order, their trades flagged `unknownNotCovered` even with `withOrder`;
  full chain order (`known`, `txIndex`, `eventIndex`) is optional and only
  present where enabled.
- `notFinalized` = the slot has no finalized block: a phantom trade, drop
  it. It is set whether or not full order exists, about a minute after the
  hour is sealed: never on live deliveries, never on the open hour.
