# HTTP API limits

These limits apply to requests sent to this host, and only to them. They
are independent of the hosted function limits ([Hosted function limits](function-limits.md)). Defaults; an
administrator may change them for an account.

- **One rate limit: 30 requests per second per account**, all its keys
  together (revoked or regenerated keys included: a new key does not get a
  fresh allowance). A burst of up to one second's worth is accepted. Beyond
  it: `429 rate_limited` with `Retry-After` (seconds).
- **Every request counts 1**, whatever it does or weighs: an export of a
  large hour, a storage transfer, a held read (`waitMs`) or a `POST
  executions/wait` all count 1.
- **No daily quota.** There is no daily request count and no daily export
  budget.
- Webhook deliveries, executions of your functions and their reads are not
  requests: they never count here.
- **Per-request limits** remain (they bound one request, not a day):
  - exports (`history/…`): one hour per answer, an hour over 64 MiB is
    refused (`413 export_too_large`); a request scans at most 48 hours and
    stops after about 8 s of reading, answering a cursor (`resumeAfterHour`);
    one export read at a time per account (`429 export_busy`, also when the
    whole service is busy; retry after `retryAfterMs`). The same one-at-a-time
    rule covers `totals/…`, `info/…`, `volume/search` and `compute`;
  - `volume/search` and `totals/…`: a page or call that needs too much work
    fails with `query_work_limit`;
  - `POST compute` runs within one request (split long ranges), with the
    limits of one `ctx.compute` call ([Computing over history (ctx.compute)](compute.md)): those are function limits;
  - held reads: `waitMs` at most 10000 ms; `POST executions/wait` takes
    1 to 100 ids;
  - storage over HTTP: objects ≤ 64 MiB, at most 4 storage requests of an
    account at once (`429 storage_busy`), a transfer slower than 64 KiB/s
    after its first 10 s is cut ([Storage](storage.md)).
- **WebSocket**: 2 connections per key, 50 subscriptions per connection
  (joining `functions` takes one). Messages on an open socket are not
  requests.
- Request limits are shown in the dashboard. Usage of your functions (CPU,
  reads, exports, storage) is in `GET /v1/functions/measurements`
  (`zyrk measurements`).
