# Webhooks

Push to your bot, no polling, outside the HTTP rate limit:
`await ctx.webhook.send(payload)` (JSON ≤ 16 KiB, counted in the 64 KiB
output, 32 per execution) queues it at once → `{id, seq}`.

- Configure with `PUT /v1/functions/webhook {url: "https://…", events?:
  ["failed","limit","cpu_limit"…], format?: "envelope"|"raw"}` (first call returns the secret),
  `GET`/`DELETE /v1/functions/webhook`, `POST /v1/functions/webhook/rotate`
  (old secret valid 24 h more; a second rotation within that time needs
  `{"force": true}`), `POST /v1/functions/webhook/test`,
  `GET /v1/functions/webhook/deliveries?limit=` (1–100, default 50) (CLI:
  `zyrk webhook set|get|test|deliveries|rotate|delete`). URL: https, a host
  name (no IP literal), port 443 (default) or 8443 only; private/internal
  addresses are refused.
- Each POST has `x-zyrk-signature: t=<unix>,v1=<hex>` = HMAC-SHA256(secret,
  t + "." + raw body), `x-zyrk-id`, `x-zyrk-seq`; body `{id, seq, type,
  createdAt, executionId, attempt, index, data}`. Verify with
  `verifyWebhook(secret, headers, rawBody, {toleranceSec: 300})` from
  `@johannc-dev/zyrk/webhook`.
- Discord / Telegram: a program has no network, so set their URL as the
  account webhook with `format: "raw"` (CLI `zyrk webhook set <url> --raw`):
  the body is then `data` alone, no envelope (`id`/`seq` only in headers).
  Discord: `https://discord.com/api/webhooks/<id>/<token>`, send
  `{content: "…"}`. Telegram:
  `https://api.telegram.org/bot<token>/sendMessage?chat_id=<chat>`, send
  `{text: "…"}`. Test messages and `events` alerts carry their text in both
  `content` and `text`. One webhook per account: for both, use your own relay.
- Dedup on `id` (at least once); `seq` +1 per account, never restarts (a gap
  = a message given up); messages never queued (full queue) take no `seq`
  and count in `dropped`; ordered per account (next waits for 2xx or
  give-up); retries on timeout (5 s), 408, 429, 5xx with backoff for 24 h
  counted from when the message heads its queue; 3xx/4xx fail at once.
  `send(payload, {onFull: "drop"})` drops instead of failing when the queue
  is full (`{dropped: true}`).
- Limits: 20 deliveries/s per account and 50/s per destination host; 5 s for
  DNS + connect + send + answer; 1000 messages pending.
- Delivery errors: `timeout`, `connect_error`, `dns_error`,
  `blocked_address`, `invalid_url`, `redirect`, `rate_limited`. A disabled
  webhook keeps its queue (nothing is given up meanwhile; the 24 h restart
  when it is enabled again). `DELETE` removes the configuration and the
  queue, the delivery log stays readable. Errors: `webhook_not_configured`,
  `webhook_queue_full` (1000 pending), `webhook_limit`,
  `webhook_payload_too_large`.
