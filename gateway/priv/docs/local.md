# Run and test locally

Same `ctx`, on exported history: export once, then iterate without the
service.

```sh
npx zyrk export --token <mint> --since 2026-11-01 --until 2026-11-08 --with-market --with-order --with-tx -o data/
npx zyrk export --wallet <address> --side buy --since 2026-11-01 --until 2026-11-02 -o data/
npx zyrk export --totals <mint> -o data/                     # for ctx.data.tokenTotals / tokenInfo
npx zyrk export --volume-search '{"since":1793491200,"until":1793577600,"min":"100"}' -o data/
npx zyrk export --snapshots '{"created":{"sinceMs":1793491200000,"untilMs":1793577600000},"ages":[300000]}' -o data/
npx zyrk dev prog.ts solBought '{"wallet":"<address>","sinceMs":1793491200000,"untilMs":1793577600000}' --data data/
npx zyrk dev prog.ts - --data data/ --replay trades --since 2026-11-01 --until 2026-11-02
```

(`prog.ts` is the quick-start program, its `MINT` set to the exported
token; `trades` is its token subscription.)

**The export routes.** History comes one hour per request from
`GET /v1/functions/history/{token|wallet}/{key}?since_ms&until_ms&side&with_signatures&with_market&with_events&with_order&with_tx&allow_partial&after_hour`
(binary `application/vnd.zyrk.hour`: `"ZXH1"`, meta length as a
little-endian u32, meta JSON
`{format:"zyrk-hour/2", coverage, batch: null|{hour, zstdBytes}, resumeAfterHour, done}`,
then the hour file, zstd with checksum). A request scans at most 48 hours
and answers a cursor (`resumeAfterHour`) when it stops early. A cut transfer
closes the connection (never a short body that looks complete). `--totals`
and `--volume-search` read `GET /v1/functions/totals/{mint}[?quote=]`,
`GET /v1/functions/info/{mint}` and `GET /v1/functions/volume/search?…` (the
parameters of `volumeSearch`, one page per request): the JSON a deployed
function's call returns, with the same checks and errors; `--snapshots`
reads `POST /v1/functions/snapshots` `{query}` (the query of
`tokenSnapshots`, or `{"creator": wallet, ...options}` for
`creatorHistory`; answered as `application/vnd.zyrk.snapshots`, a JSON
body; one answer built at a time on the service, in arrival order:
`429 export_busy` after 5 s of waiting, retry; a creator query's wallet read
is bounded like a function's, 256 MiB, `read_limit`).
Each request
counts 1 in the HTTP rate limit; per-request limits (64 MiB per hour, one
read at a time per account) are in [HTTP API limits](http-limits.md). Usage is in `measurements`
(`exportBytes`, `exportReadMs`, `exportRequests`).

- Reruns resume, and re-download hours that were open or not sealed
  (`--refresh`: all).
- A local read needs an export of the same scope (`--token`/`--wallet`),
  options (`--side`, `--with-*`) and a window that contains it, else
  `local_data_missing`. `tokenTotals`/`tokenInfo` need `--totals <mint>`
  (`--quote` for another quote); `volumeSearch` needs `--volume-search` with
  exactly the same parameters, `tokenSnapshots` / `creatorHistory`
  `--snapshots` with the same query. `--rpm N` paces the export.
- Local `ctx.data.tokenInfo` needs the info file that `zyrk export --totals
  <mint>` writes: a data folder exported by an earlier version has only the
  totals, and `tokenInfo` then fails with `local_data_missing` until you run
  `zyrk export --totals <mint>` again.
- When the service refuses a call for its arguments (for example
  `invalid_window`, `invalid_limit`, `invalid_cursor` or `query_work_limit`),
  `zyrk export` saves that error, prints a warning and exits with code 0; in
  a local run the same call throws the same error (`code`, `message`,
  `retryAfterMs`) as a deployed function.
- Totals or search pages exported while an hour was still open produce a
  warning in local runs: export them again for a fresh copy.
- When the server is busy (429), `zyrk export` waits and retries for at most
  12 attempts or 5 minutes in a row, then stops: run the same command again
  later, it resumes.
- In tests: `import { runLocal, LocalRunner } from "@johannc-dev/zyrk/local"`;
  `await runLocal("prog.ts", "fn", args, { data: "data/", state: {}, storage: "memory" })`
  → `{status, result, resultText, error, logs, emits, executions, warnings}`;
  `runner.replay({ subscription, sinceMs, untilMs, batchSize?, onFeed?, keepStorage?, maxDurationMs? })`
  → `{runs, state, emits, progress, keptStorage?}` (with `onFeed(item)` the
  service's feed items arrive as they come and nothing is kept; without it,
  over 16 MiB → `replay_feed_full`; own storage space as the service's),
  deliveries as the service's replays (32 events or `batchSize`, `replay`
  field, gaps, `orderFallback`, isolated state that starts empty). A local
  replay needs a trigger with a `mint` (or a `wallet` for `trade`) whose
  history was exported (side any); replay market-wide triggers on the
  service.
- Identical to the service: the sandbox bootstrap, batches byte for byte when
  the read uses the exported window and options, read errors,
  state/jobs/subscriptions/output/op limits, `ctx.storage`,
  `ctx.webhook.send` (`webhook_not_configured` unless
  `{ webhook: { configured: true } }`; never sent). `tokenTotals`,
  `tokenInfo` and `volumeSearch` answer the JSON the service returned at
  export time; with an export made before `--totals` also saved the token
  info, `tokenInfo` is derived from the totals (`createdMs` =
  `sinceCreation.createdMs`).
- Different: CPU and memory only measured roughly (warnings, nothing
  preempted), narrower windows re-cut edge hours (dictionary indexes may
  differ), data frozen at export, no retries, no `priceVariation` replay;
  replayed operations lack `prices`, `usdValue`, `finality`, `provenance`,
  `market`. Corrupt files: `local_data_corrupt`.
