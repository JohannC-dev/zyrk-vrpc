# Replaying history to a function

Send past events to a function **in exactly the live delivery format**, so the
same code runs in tests and live:

```text
POST /v1/functions/programs/{p}/replay
{"subscription":{"function":"onTrades","trigger":{"kind":"trade","mint":"<MINT>"}},
 "sinceMs":1794024000000,"untilMs":1794027600000,"speed":"max"}
→ 202 {"id":"…","status":"running","progress":{…},…}
GET  /v1/functions/replays/{id}              status, progress (fraction, simulatedMs), usage
GET  /v1/functions/replays/{id}/emits        live feed: emits and results (?after_seq=N, frees ≤ N)
GET  /v1/functions/replays/{id}/executions   executions still queued or running (ctx.jobs mode)
POST /v1/functions/replays/{id}/cancel
```

In code: `ctx.subscriptions.replay({subscription, sinceMs, untilMs, mints?, batchSize?, keepStorage?})`;
from the client: `client.replay(program, request)`, `client.replayEmits(id, afterSeq)`.

- Results come live, nothing is stored for 24 h: read `/emits?after_seq=N`
  while the replay runs, passing the last `seq` you got. Items, in order:
  `{seq, kind: "emitted", executionId, data, …}` (a `ctx.emit`) and
  `{seq, kind: "execution", execution: {id, status, result, error, logs, …}}`
  (each delivery's final record, after its emits). Reading after N frees
  1..N. What waits is bounded (16 MiB per replay, 32 MiB per account): the
  replay then pauses, and fails with `replay_feed_full` if nothing is read
  for 2 min. A finished replay's unread items stay 15 min. Only the replay
  record (status, progress, usage, error) is kept (24 h).
- A replay runs 30 minutes at most, waits included (`replay_duration_limit`):
  split long windows.
- Scope: the trigger's `mint`; or `mints` (1..100 tokens, merged in one
  order); or neither = every token (window ≤ 1 h). Window ≤ 24 h, in the past,
  sealed hours only. `priceVariation` ≤ 6 h and named tokens only; `interval`
  ticks on the simulated clock.
- Order: hour by hour, real on-chain order inside an hour; pool events after
  the trades of their line. Unknown chain position: provider order and
  `orderFallback: true` on the event.
- Deliveries as live: ≤ 32 events (`interval`: one tick each), one at a time,
  replay-local `publishSeq`, or up to `batchSize` events (optional, 1..1000,
  not for `interval`; argument, output and op limits × ⌈batchSize/32⌉,
  CPU/wall/memory unchanged; live never sends more than 32; event arguments
  128 KiB × ⌈batchSize/32⌉), `gap` events (`history_gap`, `retention`,
  `not_sealed`, with `fromMs`/`toMs`), plus `replay: {id, delivery, clockMs,
  sinceMs, untilMs, simulated: true}`. Use `deliveryNow(delivery)` for the
  time (simulated clock, never goes back); `Date.now()` stays real.
  `ctx.data.*` reads today's history, not the state at the simulated time:
  bound reads with `untilMs: replay.clockMs`. `signalEligible` is always
  true; since-creation volume is known only for tokens created inside the
  window.
- Isolation: no webhook, no execution events (WebSocket or
  `/v1/functions/events`); `ctx.state` is a private copy that starts empty;
  `ctx.storage` (all areas) is the replay's own space, empty at start, never
  the account's objects, counted in the account's `short` quota (1 GiB)
  while it runs and deleted at the end. To keep it: `keepStorage: {to:
  "long"|"durable", from?: area (default: to), keys?: [≤1000 keys]}` copies
  it at the end of a successful replay, within the target area's quota
  (refused as a whole: record `keptStorage: {copied: false, error}`; else
  `{copied: true, objects, bytes}`). `ctx.subscriptions.*` fails with
  `replay_isolated`. A delivery that fails for good stops the replay
  (`delivery_failed`).
- Each delivery is still a normal execution (fresh context, same limits,
  retries), run by the replay itself: state, emits and results are kept in
  memory and handed over in batches (at most 1 s late on `/emits` and
  `progress`). Execution ids are derived from the replay. A delivery that
  calls `ctx.jobs.start`/`wait`/`result` restarts as a queued job (its emits
  dropped, `ctx.storage` writes before the call happen twice) and the replay
  goes on that way, slower.
- Replay jobs (and their children) see only that replay's executions and
  share 2 of the account's 8 execution slots. `cancel` → `cancelling` (slot
  kept) until the replay really stops, then `cancelled`.
- Limits per account: 2 running at once, no daily limit; per replay 10 min
  of CPU, 8 GiB of reads, 250 000 deliveries, 10 million events; 3 replays at
  once on the service; CPU and reads count in `/v1/functions/measurements`.
- Speed (measured on real hours, history already prepared): ~15 000 events/s
  with live's 32-event batches (an hour of every token in ~1 min with an empty
  function, ~2 min with a copy-trading bot), ~22 000/s with `batchSize: 1000`.
  An hour never replayed before first waits for the service to prepare it
  (~2 min for every token).
- When to use `batchSize`: long replays or many tokens where speed matters,
  with a function that handles each event quickly and independently. Up to
  ~2× faster than default batches (every token × 1 h, copy-trading function:
  108 s → 53 s with `batchSize: 1000`). Trade-off: CPU (10 s), wall (60 s)
  and memory per delivery stay live's, so a heavy function keeps smaller
  batches. Decisions are identical whatever the batch size (same events,
  order and state; only the split into deliveries changes).
