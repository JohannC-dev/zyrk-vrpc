# How to… (recipes)

Each recipe names the read and the parameters that make the data appear.
Reads cover at most 31 days per call: loop over windows for longer spans,
and remember that history before `coverage.retentionHorizonMs` is gone
([Coverage and retention](data-coverage.md)).

- **Tokens created by a wallet, and what became of them.**
  `ctx.data.creatorHistory(wallet, {sinceMs?, untilMs?})` (31 days at most,
  the last 31 days by default): one row per token the wallet **signed** the
  creation of, with its latest state (buys, sells, holders, how much the
  creator sold, migration...), precomputed; add `ages: [300_000]` for its
  state at 5 minutes ([Token snapshots](data-snapshots.md)). To read the creation
  rows themselves: `ctx.data.walletTrades(wallet, {sinceMs,
  untilMs, withEvents: true})`, **without `side`** (`side: "buy"` or
  `"sell"` leaves creation rows out, and without `withEvents` there are no
  creation rows at all). Each creation is a row with `side` 2
  (`Side.event`) and `market.event` 5 (`MarketEvent.create`); its `trader`
  is -1 and **`market.signer`** is the wallet. The token is `mintOf(b, i)`.
  Do not look for the wallet in `creation.creator` of `tokenTotals` /
  `tokenInfo`, nor in `market.creatorFeeRecipient`: those name the creator
  fee recipient, which differs from the signer for about 17 % of
  creations and is then often a program address, not a wallet;
  `creation.signer` is the wallet that signed.

  ```ts
  for await (const b of ctx.data.walletTrades(wallet, { sinceMs, untilMs, withEvents: true }))
    for (let i = 0; i < b.length; i++)
      if (b.side[i] === Side.event && b.market!.event[i] === MarketEvent.create)
        created.push({ mint: mintOf(b, i), timeMs: b.timeMs[i] });
  ```

  The creator's initial buy, if any, is the buy row of the same `line`
  (flag `MarketFlag.creatorInitialBuy`). About 15 % of tokens are created
  without one, and most tokens quoted in another token (58 %): reading only
  buys misses them.
- **Every token of a day at 5 minutes (or 1 hour, or its latest state).**
  `ctx.data.tokenSnapshots({created: {sinceMs, untilMs}, ages: [300_000],
  carry: true})`: one row per token created in the window, its state when
  it was 5 minutes old (or its last state if it died before, `kind:
  "final"`), precomputed: a fraction of a second for a day, instead of
  re-reading every trade ([Token snapshots](data-snapshots.md)).
- **Trades of a wallet.** `walletTrades(wallet, {sinceMs, untilMs})`: the
  trades where the wallet is the trader, in every quote (test `quoteMint`).
  `side: "buy"` / `"sell"` keeps one side. Add `withMarket` for reserves and
  fees, `withSignatures` for signatures (they may be gone a few hours after
  the trade), `withOrder` for on-chain order.
- **Trades of a token.** `tokenTrades(mint, {sinceMs, untilMs})`: the rows of
  that mint only (all its pools). `withEvents: true` adds its creation,
  migration, pool creation, liquidity and fee rows.
- **Volume of a token, in SOL or another quote.** `ctx.data.tokenTotals(mint)`
  counts SOL trades only. `{quote: "auto"}` picks SOL, or the token's own
  quote when it never traded in SOL; `{quote: "<mint>"}` names one. `quotes`
  in the answer lists every quote the token traded in. For a window rather
  than "since creation": `ctx.compute({range, tokens: [mint], quote: "auto",
  groupBy: ["token"], measures: {volume: {sum: "quoteAmount"}}})`.
- **Tokens ranked by volume in a window.** `ctx.data.volumeSearch({since,
  until, min?, quote?})` (seconds, minute-aligned). One quote per ranking:
  SOL by default, `quote: "<mint>"` for another; `quote: "auto"` is refused.
- **Read many tokens fast.** `tokenTrades(mint, {sinceMs, untilMs, columns: [...]})`
  with only the columns you use ([Only some columns](data-trades.md)): about
  2.5x less service time, and about 4x more trades under the same read
  limit. For a backtest over many tokens, read them all at once with
  `ctx.data.tokenTradesMany({tokens: [...], sinceMs, untilMs, columns})`
  ([Many tokens at once](data-trades.md)): the same batches, hour by hour, up
  to 5x faster on a cold disk. To aggregate over every token at once,
  `ctx.compute` ([Computing over history (ctx.compute)](compute.md)).
- **Tokens traded against a given quote** (e.g. tokens priced in USDC):
  `volumeSearch({since, until, quote: "<quote mint>"})`. A read of the quote
  mint itself does not return them.
- **First buyers of a token.** `ctx.compute({range: {since, until},
  tokens: [mint], quote: "auto", where: {side: "buy"}, groupBy: ["token", "trader"],
  measures: {firstBuy: {first: "timeMs"}}, orderBy: ["firstBuy"],
  limit: 50})`, with `since = Math.max(createdMs, until - 31 * 86_400_000)`
  (a range spans 31 days at most) and `createdMs` from `tokenInfo(mint)`:
  it is `null` for a token created before retention (its first buyers are
  no longer kept), so test it first; or read
  `tokenTrades(mint, {sinceMs: createdMs, untilMs, withOrder: true})` and
  keep the first distinct traders of buy rows (`withOrder` sorts each hour
  in on-chain order where it is known).
- **A token's name, supply and creation.** `ctx.data.tokenInfo(mint)` (a few
  ms, no volumes). Its last price: `priceSol` of its last row in
  `tokenTrades` (the open hour is included).
- **React live to a wallet's trades or a token's trades.** A subscription
  `{kind: "trade", wallet}` or `{kind: "trade", mint}` ([Triggers and deliveries](triggers.md)).
- **Results outside a function.** `ctx.storage` objects over HTTP ([Storage](storage.md)), `ctx.emit` on the WebSocket ([Live execution events (WebSocket)](websocket.md)) or `ctx.webhook.send`
  ([Webhooks](webhooks.md)).
- **Finding tokens and wallets to test with**:

```ts
import { defineProgram, traderOf } from "@johannc-dev/zyrk";
export default defineProgram({
  functions: {
    async topTokens(ctx, args) {          // {"since": <unix s, minute>, "until": …}
      const { since, until } = args as { since: number; until: number };
      const search = { since, until, min: "100", limit: 20, allow_partial: true };
      for await (const page of ctx.data.volumeSearch(search))
        return page;                      // first page: {items: [{mint, volume, …}], partial, …}
      return null;
    },
    async traders(ctx, args) {            // {"mint": …, "sinceMs": …, "untilMs": …}
      const { mint, sinceMs, untilMs } = args as { mint: string; sinceMs: number; untilMs: number };
      const seen = new Set<string>();
      for await (const b of ctx.data.tokenTrades(mint, { sinceMs, untilMs, allowPartial: true }))
        for (let i = 0; i < b.length; i++) { const t = traderOf(b, i); if (t) seen.add(t); }
      return [...seen].slice(0, 100);
    },
  },
});
```

`npx zyrk deploy explore explore.ts && npx zyrk run explore topTokens '{"since":1794024000,"until":1794027600}'`.
