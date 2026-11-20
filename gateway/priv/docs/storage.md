# Storage

- Files of the account, shared by all its programs, in three areas:
  `ctx.storage.short` (1 GiB, each object expires 24 h
  after its last write), `ctx.storage.long` (500 MiB, 7 days) and
  `ctx.storage.durable` (50 MiB, never expires: `expiresAt` is `null`); reads
  do not extend expiry: rewrite an object to keep it.
- API: `put(key, body, {contentType, metadata, ifAbsent, ifMatch})`,
  `get(key, {offset?, length?})` → `{body, contentType, metadata, size,
  expiresAt, etag} | null`, `head`, `delete`, `list(prefix, {maxObjects,
  after})` → `[{key, size, contentType, lastModified}]` with `.cursor` /
  `.truncated`, `usage()`; helpers `getJSON`/`putJSON`, `getText`,
  `writer(key)`. `get(key, {length: 0})` reads nothing (head only).
  `ifMatch: etag` on `put`/`delete` writes only if the object did not change
  (atomic). Writes are immediate and kept even if the execution fails.
- Sizes: keys 1–512 bytes UTF-8; objects ≤ 64 MiB, each counting at least
  4 KiB + key + metadata, ≤ 100 000 per area.
- Limits: per execution 1 GiB of storage read + written (`io_limit`) and 4
  `writer`s open at once (`upload_limit`); per account 64 MiB/s read +
  written, functions and HTTP together (beyond, calls wait up to 5 s, then
  `storage_rate_limited`).
- Errors (`e.code`): `quota_exceeded` (area full), `too_large`,
  `invalid_request`, `blocked_type` (executables, HTML, scripts),
  `already_exists` (`ifAbsent`), `precondition_failed` (`ifMatch`),
  `value_changed` (the object was rewritten while a large `get` read it:
  read it again), `io_limit` (the execution read + wrote 1 GiB),
  `upload_limit` (more than 4 `writer`s open at once in one execution),
  `unavailable`, `storage_rate_limited`; over HTTP also `not_found` (404, no
  object with that key) and `storage_busy`. The error type also lists
  `forbidden`, which the service does not return today.
- The same objects over HTTP with the API key (no WebSocket needed):
  `GET|HEAD|PUT|DELETE /v1/functions/storage/{short|long|durable}/{key}`
  (`If-Match` → 412 if changed, `Range`, `If-None-Match`, `x-meta-*`
  headers, `x-expires-at`; `PUT` needs `content-length` ≤ 64 MiB),
  `GET /v1/functions/storage/{area}?prefix=&cursor=&limit=` → `{objects,
  cursor}`, `GET /v1/functions/storage/usage`. Each storage request counts
  1 in the HTTP rate limit, whatever its size. At most 4 storage requests of
  an account at once (429 `storage_busy`), and a transfer slower than
  64 KiB/s after its first 10 s is cut; key segments `.`, `..` or empty are
  refused (400).
