# HTTP routes and health

All under `/v1/functions/`, JSON in and out (the SDK client and CLI call them
for you). Every request counts 1 in the HTTP rate limit ([HTTP API limits](http-limits.md)).

| Route | Purpose |
| --- | --- |
| `PUT programs/{prog}` `{code, force?}` | deploy a built bundle (`force`: cancel executions in flight) |
| `GET programs` | programs of the account (`name`, `version`, `stateVersion`, `paused`) |
| `GET programs/{prog}` | one program: manifest, subscriptions, `stateBytes` |
| `POST programs/{prog}/pause` `{paused}` | suspend or resume its deliveries (`zyrk pause`/`resume`) |
| `DELETE programs/{prog}` | delete it and everything bound to it (`zyrk delete`, [Jobs, state and programs](jobs.md)) → `200 {deleted, program, removed}` |
| `POST programs/{prog}/invoke` `{function, args, requestId, onComplete?}` | start an execution → `202 {id, …}` |
| `GET programs/{prog}/executions` | its recent executions (summaries) |
| `GET executions/{id}[?waitMs=N]` | full record: `status`, `result`, `error`, `logs`, usage |
| `POST executions/wait` `{ids, waitMs}` | several records, held until one settles |
| `POST executions/{id}/ack` | acknowledge (frees the result) |
| `POST executions/{id}/cancel` | cancel |
| `GET events?after_seq=N` | execution events of the account (the WebSocket's, polled) |
| `GET measurements` | daily usage of the account |
| `POST programs/{prog}/replay` | start a replay ([Replaying history to a function](replay.md)) |
| `GET programs/{prog}/replays` | replays of a program |
| `GET replays` | replays of the account |
| `GET replays/{id}` | one replay: status, progress, usage |
| `GET replays/{id}/emits?after_seq=N` | its live feed |
| `GET replays/{id}/executions?after=N` | its executions still queued or running |
| `POST replays/{id}/cancel` | cancel a replay |
| `GET history/{token\|wallet}/{key}` | history export for local runs ([Run and test locally](local.md)) |
| `GET totals/{mint}[?quote=]` | `tokenTotals` JSON for local runs ([Run and test locally](local.md)) |
| `GET info/{mint}` | `tokenInfo` JSON for local runs ([Run and test locally](local.md)) |
| `GET volume/search?…` | one `volumeSearch` page for local runs ([Run and test locally](local.md)) |
| `POST compute` `{plan}` | the answer of `ctx.compute(plan)` for local runs ([Computing over history (ctx.compute)](compute.md)) |
| `POST snapshots` `{query}` | the answer of `tokenSnapshots` (or `creatorHistory`: `{creator, ...options}`) for local runs ([Run and test locally](local.md)) |
| `GET\|HEAD\|PUT\|DELETE storage/{area}/{key}`, `GET storage/{area}`, `GET storage/usage` | storage ([Storage](storage.md)) |
| `PUT webhook`, `GET webhook`, `DELETE webhook`, `POST webhook/rotate`, `POST webhook/test`, `GET webhook/deliveries` | webhook ([Webhooks](webhooks.md)) |

- `requestId` (1–128 bytes) makes invocations idempotent: the same id
  returns the same execution (`request_expired` once that record is gone).
  Execution status: `queued`, `running`, `succeeded`, `failed`, `cancelled`,
  `expired`, `acknowledged`, or `continued` (follow `nextExecutionId`; the
  SDK's `result`/`wait` do). Finished results are kept 15 min; `ack` frees
  them earlier.
- Held reads: `GET executions/{id}?waitMs=N` answers as soon as the
  execution is final or `continued`, else after N ms (N above 10000 is
  treated as 10000; a value that is not a number gives an ordinary read,
  answered at once). The header `x-functions-waited: 1` says the wait was
  honoured; `waitMs=0` holds nothing and only asks for that header. When
  too many reads are already held, the request is answered at once,
  without the header. `POST executions/wait` `{ids (1-100), waitMs}` →
  `{executions, waited}`: answers when any of them still queued or running
  settles (unknown ids come as `{id, error: "execution_not_found"}`). One
  request of the rate limit each. The SDK's `wait`/`waitAll`/`run` use held
  reads automatically when the server supports them; with `pollMs` they
  poll.
- Logs (`ctx.log`) are in the execution record (`zyrk execution <id>`); emits
  (`ctx.emit`) and status changes are execution events.

## Health

`GET /health/live`, `GET /health/ready` (no key needed).
