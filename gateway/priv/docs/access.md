# Access, keys and errors

**Not every account has access today.** Hosted functions and the SDK
`@johannc-dev/zyrk` only work for accounts on which an administrator has
enabled "hosted functions". Other accounts get `403 {"error":"functions_disabled"}`
on `/v1/functions/*`, and the `functions` channel refuses their join
(`functions_disabled`). Do not assume access: check with a cheap call
(e.g. `GET /v1/functions/programs`, where `403 functions_disabled` means no
access).

- Every route needs an API key `thk_…`, created by the account owner in the
  web dashboard. Send `Authorization: Bearer thk_…` (or `x-api-key: thk_…`).
  On the WebSocket, pass `api_key=thk_…` as a query parameter. The SDK and
  CLI read `TH_API_URL` (this host) and `TH_API_KEY`.
- New accounts must be approved by an administrator before keys work.
- If an API key is revoked, moved to another account, or has its connection
  or subscription limits lowered, its open WebSocket connections are closed
  and the client must reconnect. If Functions access is removed, the
  `functions` channel receives `status` `{available: false, reason:
  "functions_disabled"}` and is closed, while other channels stay open.
  An HTTP request whose key changes while it runs gets the refusal a new
  request would get, or `409 {"error":"key_changed"}` if the key moved to
  another account; a transfer already started is cut (connection reset,
  never a short file that looks complete).

**Errors** are JSON: `{"error":"<code>"}` (sometimes with `message`) or
`{"error":{"kind","code","message"}}`; test the code, not the message.
`kind` gives the status: `program` 400, `limit` 429, `infrastructure` 503,
`permission` 403.

- `401 invalid_key` (unknown, revoked or malformed key, or an account not
  approved yet), `401 key_suspended` (key or account suspended),
  `403 functions_disabled` (no Functions access).
- `429 rate_limited`: over the HTTP rate limit ([HTTP API limits](http-limits.md)). It carries a
  `Retry-After` header in seconds: wait that long, then retry.
- `503 auth_unavailable` (keys cannot be checked right now) carries
  `Retry-After: 15`: wait that long, then retry.
- Exports and the local-data reads (`history/…`, `totals/…`, `info/…`,
  `volume/search`, `compute`) put `retryAfterMs` in the body (`null` when
  retrying will not help, e.g. `export_too_large`).
- Nothing else carries a delay: `503 functions_unavailable` (the service
  could not be reached), any `503` of kind `infrastructure`, `429
  storage_busy`, `service_capacity` (1000 executions queued) and
  `webhook_queue_full`: retry with exponential backoff (1 s, 2 s, 4 s … 30
  s, with jitter). Other `429` of kind `limit` (`program_count_limit`,
  `subscription_limit`, `price_rule_limit`…) are limits, not rate limits:
  the same request fails again.
