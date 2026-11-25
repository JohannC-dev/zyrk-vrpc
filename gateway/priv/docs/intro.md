# Zyrk Hosted Functions

> Run your own TypeScript functions next to finalized Pump.fun, PumpSwap,
> Meteora DBC and Meteora DAMM v2 trade history on Solana. A function reads history in typed columns, reacts
> to live triggers (trades, volume thresholds, price variations, pool events,
> timers), runs parallel jobs, keeps state and files, and pushes results to
> your webhook. The same code replays past events and runs on your machine
> on exported history.

This file is the table of contents. Each page below stands on its own: read
only the ones your task needs. Everything in one file:
[llms-full.txt](llms-full.txt).

## Always true

- Base URL: this host (e.g. `https://zss.nathanc.dev`). Every HTTP route is
  under `/v1/functions/`, with an API key (`thk_…`, see [Access, keys and
  errors](docs/access.md)). Not every account has access to hosted functions.
- All amounts in JSON are exact decimal **strings**: never parse them as
  floats when precision matters.
- Code runs in a V8 sandbox: no Node APIs, no filesystem, no `fetch`, no
  timers. Everything goes through `ctx` ([Quick start](docs/quick-start.md)).
- Two independent sets of limits. **HTTP limits** count your requests to
  this host ([HTTP API limits](docs/http-limits.md)). **Function limits** bound
  the code that runs on the service: CPU, wall time, memory, reads,
  `ctx.compute`, storage ([Hosted function limits](docs/function-limits.md)).
  The HTTP rate limit never stops a running function. A request beyond an
  account limit is refused with its own code (`program_count_limit`,
  `stored_code_limit`, `compute_limit`, `quota_exceeded`), not
  `rate_limited`: retrying soon does not help.
- History reads cover at most 31 days per call, and nothing before the
  retention horizon ([Coverage and retention](docs/data-coverage.md)).
