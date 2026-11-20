# Hosted function limits

These bound what your code does on the service. They are not HTTP limits
([HTTP API limits](http-limits.md)) and do not change with your request rate. Defaults; the service
may tune them. The values are exported by `@johannc-dev/zyrk/limits`.

**Per execution**

- 10 s CPU (`cpu_limit`), history reads not included.
- 60 s wall (`wall_limit`); time spent waiting for history reads does not
  count (below); an execution lasts 15 minutes at most.
- 256 MiB heap (`memory_limit`, not retried: it would reach it again).
- History reads: 256 MiB (`read_limit`) and 30 s of read time
  (`read_time_limit`; a read already started finishes first).
- 10 000 host operations (`op_limit`: calls of `ctx.state`, `ctx.jobs`,
  `ctx.subscriptions`, `ctx.storage`, `ctx.webhook`, `ctx.log`, `ctx.emit`,
  `console`; a storage value over 4 MiB takes several).
- 64 KiB output (result + logs + emits, `output_limit`).
- Arguments: 32 KiB for direct calls and jobs, 128 KiB for an event delivery
  (live or replay; 32 real trades are ~64 KB).
- 32 children (`ctx.jobs.start`) and a nesting depth of 16
  (`child_execution_limit`).
- 1 GiB of storage read + written (`io_limit`), 4 `writer`s open at once
  (`upload_limit`).
- 32 webhook messages ([Webhooks](webhooks.md)).
- `ctx.compute`: 5 minutes of the service's time and 4 billion trades read
  (`compute_limit`), per call 100 000 result rows (2 000 000 with `output`)
  and about 768 MiB of memory ([Computing over history (ctx.compute)](compute.md)).
- `read_limit`, `op_limit`, `query_work_limit` and the `ctx.compute` errors
  can be caught.

**Wall time and history reads.** The time an execution waits for
`walletTrades`, `tokenTrades`, `tokenTradesMany`, `tokenTotals`, `tokenInfo`,
`volumeSearch` and `ctx.compute` (its call and its wait for its turn) is given back to the
60 s wall limit (in steps of about 0.2 s). Your code, `ctx.jobs.wait`, the
other `ctx` calls (not `ctx.compute`) and `ctx.storage` still count. One
read call gives back at most 2 minutes (a read that hangs ends up counting);
a `ctx.compute` call and its wait for its turn are given back whole; at most
14 minutes in all: an execution lasts 15 minutes at most, then
`wall_limit`, or `execution_timeout` when the service stops it itself (also
kind `limit`, not retried). `ctx.jobs.wait` returns at the latest at the
limit known when it was called (reads made while it waits do not extend it);
jobs not finished yet come back `queued` or `running`, as with `timeoutMs`.
Usage is unchanged: `wallMs` is the real duration, reads included.

**Per workflow** (one invocation or delivery with all its `continue` hops,
children and `onComplete` functions): 60 s CPU, 1 GiB of history reads,
180 s of read time, 256 attempts; then `workflow_budget_exhausted`. An
execution alone in its workflow always has its own limits above; executions
of one workflow running at once share what is left of its budget (each at
least a quarter of its own limits while some is left).

**Per account**

- 8 executions running at once (replays share at most 2 of them), 1000 queued
  (`service_capacity` beyond).
- 2 GiB of memory shared by its executions. Near that, the one holding the
  most memory fails with `account_memory_limit` (kind `limit`, its message
  says how much it held; retried once, on its first attempt, and it does not
  pause its subscription) and the others go on; past it, every running
  execution of the account fails with `process_memory_limit` (retried). Keep
  less data alive at once in parallel executions. Nothing to configure: the
  service reclaims memory between executions by itself.
- `ctx.compute`: no daily limit; 5 minutes of the service's time per
  execution ([Computing over history (ctx.compute)](compute.md)).
- 32 programs (`program_count_limit`; delete one to free a slot), 32 MiB of
  stored code (`stored_code_limit`), bundle ≤ 1 MiB (`bundle_too_large`).
- 64 subscriptions per program (`subscription_limit`), 8 price
  subscriptions.
- State: 32 MiB per program (`state_too_large`), 1 MiB per value
  (`state_value_too_large`).
- Storage: `short` 1 GiB (24 h), `long` 500 MiB (7 days), `durable` 50 MiB
  (never expires); 64 MiB/s read + written, functions and HTTP together
  ([Storage](storage.md)).
- Replays: 2 running at once, no daily limit; per replay 10 min of CPU,
  8 GiB of reads, 250 000 deliveries, 10 million events, 30 minutes
  ([Replaying history to a function](replay.md)).
- Webhooks: 1000 messages pending, 20 deliveries/s ([Webhooks](webhooks.md)).
- Finished results are kept 15 min; the last 1000 execution events of the
  account are kept.

**Retries.** An execution that fails on an infrastructure error (kind
`infrastructure`) is run again with backoff, up to 3 attempts in all. Other
failures are final.

**`safe_mode_limit`.** The service runs some functions in a more economical
mode of the JavaScript engine when it has measured them faster that way. If
an execution runs out of CPU time, time or stack in that mode, the function
goes back to the normal mode for good and the execution is run again at
once, once per execution, without counting as an attempt (a second time
follows the usual rule). The failed attempt's CPU and reads are billed as
always: billing is always the CPU used, and finding the faster mode can cost
a little more once per function. Like any retry, it may redo side effects
(webhooks, storage writes).

**Sharing between accounts.** When every place of the service is taken and
another account waits, an account that has kept its place busy for 2
minutes without a break starts no new execution; the ones running finish
normally, within their limits (never stopped or restarted), then the place
goes to the account waiting. One exception, so that a parent waiting for its
children gets them: jobs of the same workflow (its children and their
`continue` hops) that one of its executions waits for with `ctx.jobs.wait`
still start, but only while one of the executions already running when the
sharing began still runs: at most one execution wall limit (pushed back by
its read waits). After that nothing new starts until the place is given up.
Other jobs of the account (other workflows, `onComplete`) wait. Several
accounts waiting are served one after another; if the account waiting got
another place or has nothing left to run, the busy account carries on as
before. A place freed this way is kept 2 s for the account waiting:
meanwhile a deploy or quote of another account may answer
`sandbox_capacity` (retry). A replay keeps its 30-minute maximum in all:
long reads do not extend it.
