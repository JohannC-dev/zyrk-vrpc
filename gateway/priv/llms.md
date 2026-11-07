# Zyrk Token History API

> Finalized Pump.fun / PumpSwap trade history on Solana, volume search, live
> per-token trade streams, live volume-threshold and price-variation signals,
> and (for some accounts) hosted TypeScript functions. This page is written for
> AI agents and developers: it lists everything a client can do with this host.

Base URL: this host (e.g. `https://zss.nathanc.dev`). All amounts are exact
decimal **strings**; never parse them as floats when precision matters.

## Authentication and limits

- Every `/v1` route needs an API key `thk_…`, created by the account owner in
  the web dashboard. Send `Authorization: Bearer thk_…` (or `x-api-key: thk_…`).
  On the WebSocket, pass `api_key=thk_…` as a query parameter.
- New accounts must be approved by an administrator before keys work.
- Default per-key limits (an admin may change them): 60 requests/min,
  10 000 requests/day, 2 WebSocket connections, 50 subscriptions per connection.
- Errors are JSON `{"error": "<code>", "detail": …}`. `429` and `503` carry a
  `Retry-After` header: wait that many seconds, then retry.
- Account usage and limits are **not** available through the API, only in the dashboard.

## HTTP history (sealed hours only)

History covers **sealed** hours, about one hour behind real time. For the most
recent trades use the WebSocket. Lists include `coverage`; if coverage is
incomplete the call returns `409 partial_coverage` unless `allow_partial=true`.

| Route | Purpose |
| --- | --- |
| `GET /v1/tokens/{mint}/operations?since_ms&until_ms&limit&cursor&allow_partial` | trades of one token |
| `GET /v1/wallets/{wallet}/buys?since_ms&until_ms&limit&cursor&allow_partial` | buys made by one wallet |
| `GET /v1/tokens/{mint}/totals?quote` | cumulative volume since creation (`cumulativeRaw`, `sinceCreation.complete`) |
| `GET /v1/volume/search?since&until&min&max&quote&limit&cursor&allow_partial` | tokens ranked by volume |

- `limit` ≤ 1000 (default 100). Window ≤ 31 days. Default `since_ms` is 7 days
  before `until_ms`; default `until_ms` is the end of the last sealed hour.
- Paginate by passing `nextCursor` back as `cursor` until it is `null`.
  `409 cursor_expired` means: restart pagination from the beginning.
- `volume/search`: `since`/`until` are Unix **seconds aligned to the minute**,
  range `[since, until)`. Volume = buys + sells, default quote SOL;
  `quote=<mint>` for another quote. `currency=USD` is not supported
  (`400 usd_volume_unavailable`). Fields: `volume`, `buyVolume`, `sellVolume`, `buys`, `sells`.

Operation shape (abridged):

```json
{"id":"…","mint":"…","pool":"…","protocol":"pumpfun|pumpswap","trader":"…","signature":"…|null",
 "side":"buy|sell","token":{"raw":"…","amount":"…","decimals":6},
 "quote":{"mint":"So11111111111111111111111111111111111111112","raw":"…","amount":"…","decimals":9},
 "time":{"ms":0,"precision":"provider_timestamp_ms"},
 "prices":{"priceSol":{"value":"…","kind":"provider_reported_unvalidated"}},
 "usdValue":{"amount":"…","validated":false}}
```

Provider prices are reported, not validated execution prices. `signature` may
become `null` a few hours after the trade.

Example:

```sh
curl -H "Authorization: Bearer $KEY" "https://zss.nathanc.dev/v1/tokens/<MINT>/operations?limit=100"
```

## WebSocket (live)

```
wss://zss.nathanc.dev/v1/stream/websocket?api_key=thk_…&vsn=2.0.0
```

Phoenix Channels v2: each frame is `[join_ref, ref, topic, event, payload]`.
Join a topic with `phx_join`, then push events on it.

| Topic | Push | Receive |
| --- | --- | --- |
| `trades:<mint>` | — | `trade` (one operation, shape above) |
| `signals` | `subscribe {…}`, `unsubscribe {"id":"…"}` (see "Signals" below) | `signal`, `status` |
| `functions` | join option `{"after_seq": N}` | `execution`, `gap {resumeAfter, headSeq}` (hosted functions only) |
| any | — | `status {upstream: "available"\|"unavailable"}` |

### Signals: be notified when **any** token matches a condition

You do not need to know the token in advance. One topic, `signals`, carries
two kinds of rule, selected by `metric`. Each rule has a `scope`:

- `"scope":"global"` (**the usual case**): watch **every** token; each `signal`
  tells you which token matched. Do not send `mint`.
- `"scope":"token"` with `"mint":"…"`: watch only that one token.

**Price variation**: a token's price rises and/or falls by a factor within a time window.

```text
→ subscribe {"metric":"price_variation","scope":"global","mode":"rise","factor":2,"durationMs":30000}
← reply     {"id":"…","state":"…","metric":"price_variation","quoteMint":"So111…","minimumQuoteRaw":"1000000"}
← signal    {"metric":"price_variation","subscription":"…","series":{"mint":"<THE TOKEN>",…},"rule":{…},"legs":[…],"observedAtMs":…}
```

The matching token is in **`series.mint`**. `mode` is `rise`, `fall` or `both`;
`factor` is an integer 2..11; `durationMs` is 15000..3600000. `status` events
report warm-up/coverage while the rule prepares.

**Cumulative volume threshold**: a token's volume since creation crosses `threshold` (in SOL by default).

```text
→ subscribe {"scope":"global","threshold":"500"}
← reply     {"id":"…","state":"waiting"}
← signal    {"metric":"cumulative_volume_since_creation","subscription":"…","mint":"<THE TOKEN>","thresholdRaw":"…","cumulativeRaw":"…","basis":"…"}
```

The matching token is in **`mint`**. With `scope:"token"`, `state` may be
`fired` (already crossed, signal sent immediately), `waiting` or
`pending_incomplete` (cumulative not guaranteed, no signal).

Unsubscribe with `unsubscribe {"id":"…"}`. Price and volume rules share the
per-connection subscription quota. To get the token's details after a signal,
call `GET /v1/tokens/{mint}/operations` or join `trades:<mint>`.

Price-variation details: `factor` 11 on a rise means +1000 %, on a fall the
price divided by 11. In `both` mode the rise and the fall must fit in the same
window, in any order. Only SOL-quoted trades of at least 0.001 SOL are
considered. The price is the observed average execution price, not the pool's
marginal price. Price and volume subscriptions share the per-connection quota.

Raw session:

```text
→ ["1","1","trades:<MINT>","phx_join",{}]
← [null,null,"trades:<MINT>","trade",{…}]
→ ["2","2","signals","phx_join",{}]
→ ["2","3","signals","subscribe",{"metric":"price_variation","scope":"global","mode":"rise","factor":2,"durationMs":30000}]
→ [null,"4","phoenix","heartbeat",{}]     every 30 s
```

Mandatory client rules:

- **Heartbeat** at least every 30 s; the server closes after 90 s of silence.
- **Reconnect** with exponential backoff (1 s, 2 s, 4 s … 30 s, with jitter),
  then **re-create every subscription**. `trades` and `signals` have no replay:
  fetch missed trades over HTTP. `functions` resumes from `after_seq`.
- Global volume signals only fire for future crossings of tokens created while
  the service ran without interruption.

Not available: a firehose of all market trades, live per-wallet streams.

## Hosted functions and SDK (restricted)

**Not every account has access today.** Hosted functions and the SDK
`@johannc-dev/zyrk` only work for accounts on which an administrator has
enabled "hosted functions". Other accounts get `403 {"error":"functions_disabled"}` on
`/v1/functions/*` and a `functions_disabled` error/status on the `functions`
channel; use the HTTP and WebSocket API above instead. Do not assume access:
check with a cheap call (e.g. `GET /v1/functions/executions/<any-id>`, where
`403 functions_disabled` means no access) and fall back if refused.

With access, a TypeScript program runs in a sandbox on the server (no Node,
filesystem or network), reads data through `ctx` and reacts to triggers.

```sh
npm i @johannc-dev/zyrk        # "type": "module", Node 24+
export TH_API_URL=https://zss.nathanc.dev TH_API_KEY=thk_…
npx zyrk build prog.ts && npx zyrk deploy myprog prog.ts
npx zyrk run myprog hello '{"name":"x"}'
```

```ts
import { defineProgram } from "@johannc-dev/zyrk";
export default defineProgram({
  stateVersion: 0,
  subscriptions: {
    big: { function: "onEvents", recovery: "replay", maxReplayEvents: 1000,
           trigger: { kind: "volume", thresholdRaw: "100000000000" } },
  },
  functions: {
    async onEvents(ctx, args) { await ctx.emit(args); },
    async hello(ctx, args) { return { ok: true, args }; },
  },
});
```

- Triggers: `{kind:"trade", mint?, wallet?}`, `{kind:"volume", thresholdRaw, mint?, quote?}`,
  `{kind:"interval", everyMs}` (1 s to 24 h). Omit `mint` to react to **any** token. There is no price-variation trigger
  for functions yet; use the `signals` channel.
- `ctx.data.query({kind, params})` / `ctx.data.pages(...)` with `kind` in
  `tokenOperations`, `walletOperations`, `walletBuys`, `tokenTotals`, `volumeSearch`.
- `ctx.state.get/set/delete`, `ctx.jobs.start/result/continue`,
  `ctx.subscriptions.set/remove`, `ctx.invoke`, `ctx.emit`, `ctx.log`. Bundle ≤ 1 MB.
- HTTP without SDK, under `/v1/functions/`: `PUT programs/{prog}` `{code, force}`,
  `POST programs/{prog}/invoke` `{function, args, requestId}` → `{id}`,
  `GET executions/{id}`, `POST executions/{id}/ack`, `POST executions/{id}/cancel`.
  `requestId` makes invocations idempotent.

## Health

`GET /health/live`, `GET /health/ready` (no key needed).
