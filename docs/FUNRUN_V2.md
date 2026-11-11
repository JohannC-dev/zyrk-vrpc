# funrun v2 — hosted functions on V8, in Rust

Status: integrated on `funrun/integration` (the four threads merged, contract
v2 applied, pieces wired, end-to-end tested). The cutover is part of the same
pull request: `functions-runtime/` (TypeScript + QuickJS, SDK 0.1) is deleted,
CI builds and deploys `funrun` instead. Deployment is manual until the
Coolify steps of [`DEPLOY.md`](DEPLOY.md#fonctions-hébergées--funrun-v2-bascule)
are done.

## Why

Measured on 2026-11-08 with the real `walletBacktest` of zyrk (one wallet over
7 days: 3,000 of its trades plus 18,327 trades of its 60 tokens). Same code,
same result in every variant:

| Variant | Decode | Compute | Total |
| --- | --- | --- | --- |
| QuickJS + JSON (v1) | ~0.95 s | ~1.7 s | ~2.9 s |
| V8 + JSON | ~0.15 s | ~0.18 s | ~0.35 s |
| V8 + columns | ~0.02 s | ~0.17 s | ~0.19 s |
| **funrun-sandbox** (isolated, `ctx.data` columns) | ~0.02 s | ~0.13 s | **~0.15 s** |

Data for the same backtest: 28.8 MB of JSON, 2.1 MB in columns. v1 also paid
~0.5 s per execution (a new Node process, QuickJS load, bundle evaluation).

The benchmark is committed in [`funrun/bench`](../funrun/bench/README.md)
with a stand-in engine (`engine.ts`, not zyrk's rules), so its compute times
are lower than the table above. Reference runs (2026-11-08, this machine):

| Run | Result |
| --- | --- |
| `run.mjs`: V8 + columns / V8 + JSON / QuickJS + JSON, guest only | 40 ms / 226 ms / 1,303 ms |
| `service.mjs`: **through the real service** (HTTP invoke → result, orchestrator + isolated sandbox process) | **50 ms median** (42 ms min), 43 ms of it inside the program |
| 8 backtests at once through the service (one account) | 155 ms in all |
| deployment of the 449 KB bundle | 54 ms |

Same result everywhere: 18,331 events, 60 signals, 58 trades,
realized PnL −0.548939614.

## Decisions (agreed with the product owner, 2026-11-08)

1. **JavaScript / TypeScript only**, like Convex. Pure JS plus npm packages
   bundled at deploy time. No Node APIs, **no network access** (no `fetch`).
2. **No built-in strategies.** We ship tooling (fast engine, light data,
   parallel jobs), never an opinion. Our own strategy code is a customer like
   any other.
3. **Public from day one**: any key holder may deploy code. Isolation is built
   for untrusted code.
4. **The whole runtime is in Rust** (orchestration included), as a service
   separate from `token-api`, on the same machine, designed so execution can
   move to other machines later.
5. **V8 embedded in Rust** (`v8` crate / rusty_v8). Limits in **CPU time**.
6. **One sandbox process per account**, kept alive; **a fresh V8 context per
   execution**. Up to 8 executions of one account at once (one isolate per
   worker thread of that process).
7. **History is read directly from the THP2 files** by the sandbox,
   in-process, read-only. No HTTP and no JSON on the data path.
8. **Columns**: guest code receives trades hour by hour as typed arrays.
9. **SDK 0.2, clean cut.** v1 programs are refused at deployment
   (`sdk_version_unsupported`). New database, nothing migrated.
10. **Same limits as v1** except **state: 32 MiB per program** (1 MiB per
    value) and **8 parallel executions per account**.
11. **Parallel grids**: `ctx.jobs.start(...)` plus `ctx.jobs.wait(...)`.
12. **Full parity before cutover** (see the checklist below).
13. **Cutover in the same PR** as the integration: v1, its SDK, Dockerfile,
    compose and CI job are deleted.

### Decided during integration (product owner, 2026-11-08)

- **Deterministic child ids.** `id = derived_id(parent id, "child:{n}")`: the
  parent's id (no attempt number) and the rank `n` of the `ctx.jobs.start`
  call in the attempt. Children start at once. A retried parent finds the
  same children again: no duplicate, no recomputation (a finished child keeps
  its result). Children are cancelled only when the parent ends for good
  (failed without retry, cancelled, force-redeployed).
- **Batches of one subscription run one at a time, in order** (FIFO per
  account/program/subscription; a retry or a continuation keeps its place).
  Manual jobs and grids stay parallel (8 per account); per state key the last
  commit wins. Documented with a `watchlist` example in `FUNCTIONS.md`.
- **Isolation in Docker with targeted rights** (see [Deployment](#deployment)):
  `seccomp=unconfined` (each sandbox installs its own, stricter filter), only
  `SETUID`, `SETGID`, `KILL`; each account process runs as its own Linux user
  in a network-less namespace, under its own memory cgroup; `--probe` at
  start, a failure stops the service.
- **One trade id.** Columns: `"hour:line:op"` (`hour` = file hour). Live
  events: token-api already carries the provider order (`order.ord`, built
  from the journal file hour, `_liveLine` and the op index, exactly what the
  columns use for live rows), so funrun delivers `operation.id =
  "hour:line:op"` too. Only an archive import that renumbered a live hour's
  lines into `_archiveLine` would make the two differ.

### Decided after launch (2026-11-09)

- **History reads are not guest CPU.** Reads run in-process on the
  execution's worker thread (zstd decompression, ~60 ms per hour of an
  active wallet): counted in `cpu_ms`, a 7-day read hit the 10 s limit while
  the user's code took 150 ms. The worker measures its thread CPU inside every
  `HistoryReader` call (`watchdog::ReadClock`); guest `cpu_ms` = thread CPU −
  read time. Reads are not free: they have their own limits,
  `ExecLimits::read_ms` (30 s, `read_time_limit`, Limit) and
  `AccountLimits::workflow_read_ms` (180 s), are reported in
  `Usage::read_ms` (`readMs` on executions and daily measurements) and
  charged/settled on the workflow like CPU. The watchdog checks both every
  tick (the read in progress counted); a reader call already started
  finishes (it is bounded to one hour or one page), the next one is refused.
  Wall time still bounds everything.
- **Workflow budgets are reserved by share.** Reserving the full
  per-execution limits (10 s CPU, 256 MiB) let only a parent and 3 children
  of a workflow run at once. An attempt now reserves, for CPU, read bytes and
  read time each, `min(exec_limit, max(remaining / parallel_executions,
  exec_limit / 4), remaining)` and runs with that as its limits; it is
  refused (`workflow_budget_exhausted`) only when a budget is exhausted. The
  unused part is refunded when the attempt is settled. With default limits a
  parent and 7 children are all admitted.

## Layout

| Path | What |
| --- | --- |
| `crates/funrun-proto` | Shared contract: columns, IPC, launch convention, limits. Changed by integration only. |
| `crates/history-columns` | `ColumnsReader` over THP2 + open live hours, returning `HourBatch`. |
| `crates/funrun-sandbox` | Account sandbox binary: V8, contexts, limits, OS isolation, guest bootstrap, history in-process. |
| `crates/funrun` | Service binary: HTTP API, SQLite store, scheduling, retries, jobs, state, subscriptions, prices, events, sandbox pool, per-account users and cgroups. |
| `funrun/sdk` | `@johannc-dev/zyrk` 0.2: types, `defineProgram`, build, client, CLI, examples. |
| `funrun/bench` | walletBacktest benchmark, guest-only and through the service. |

## Contract (`crates/funrun-proto`, v2)

### History columns (`columns`)

- `HistoryReader::read_hour(&ReadRequest)` returns the first hour **after**
  `after_hour` with data for the scope, filtered to the window, scope and side.
  Stateless: the guest iterator calls it once per `next()`.
- Same data and coverage rules as `query::page` (equivalence tested on the
  same stores, raw price included).
- `HourBatch`: `hour` is the **file** hour; `source` (`Sealed`/`Live`) is
  always set; columns include the raw provider `price`; `signatures` is
  `Option<Vec<Option<String>>>` (`null` in JS for a signature not stored);
  every `Vec` has capacity = length (moved into V8 without copy;
  `HourBatch::shrink`, `HourBatch::consistent`).
- An hour of the window with a coverage gap and no operation is returned as an
  empty batch with `complete: false` (with `allow_partial`), so the guest sees
  the window's coverage.
- Sealed wallet hours are read through the hour's `wallets.t2` (THP2
  storage v2, [DESIGN.md](DESIGN.md#stockage-v2--walletst2-par-heure)): an
  active wallet (20 rows or more in the hour) from its copy, 1 to 3 frames
  of 1,024 rows; another wallet from its own rows in its own blocks; every
  block of the hour while the file is missing or stale (same batch). Each
  probe reads the `hours` row and the file's directory only, outside any
  transaction held across reads. Token hours are unchanged. A pooled
  connection is dropped once `index.sqlite` was replaced
  (`history2 drop-wallet-tables`).
- `ReadError::code` lists every code, including those of `volume_search`
  (`invalid_parameter`, `invalid_limit`, `invalid_amount`, `invalid_cursor`,
  `usd_volume_unavailable`, `query_work_limit`) and `token_totals`.

### Sandbox IPC (`ipc`)

- **Launch convention** (in `ipc.rs`): the orchestrator binds a Unix socket and
  starts the sandbox with an empty environment plus `FUNRUN_SOCKET` and the
  other names of `ipc::env`; `Ready { pid, isolation }` is the first frame,
  within `READY_TIMEOUT_MS`. Frames are `u32` LE length + JSON, at most
  `MAX_FRAME_BYTES` (48 MiB, a migration carries 32 MiB of state), checked on
  both sides before reading or writing a body.
- `ToSandbox`: `Load`, `Unload { code_hash }`, `Run`, `OpResult`, `Cancel`,
  `Shutdown`. `FromSandbox`: `Ready`, `Loaded { result: Result<Manifest, _> }`,
  `Op`, `Done { outcome, usage }`.
- **`Loaded` carries the manifest** (`sdk`, functions, `stateVersion`,
  `migration`, `subscriptions`), read from top-level code at `Load`; the
  sandbox refuses a bundle without `__app.default.__zyrkSdk === "0.2"` with
  `sdk_version_unsupported` (user/program). The orchestrator validates the
  manifest again. The old `__manifest__` run is gone.
- **`IsolationReport`** in `Ready` (netns, Landlock status, seccomp, uid,
  gid). The pool refuses a report that is not `strict()` (and, with per-account
  users, a uid that is not the one it chose) unless
  `FUNRUN_ALLOW_WEAK_ISOLATION=1` (development and tests only, logged loudly).
- **Kinds**: `FailureKind::{User, Limit, Infrastructure, Cancelled}`.
  `OpError` carries a `kind`: an uncaught op error fails the execution with
  that kind (a limit stays a limit, an outage is retried). The mapping to the
  public kinds (`program`, `limit`, `infrastructure`, `permission`), the HTTP
  statuses and retries is in one place: `funrun::error::kinds`.
- **`Continue`** has a single source: the `Continue` op. `Outcome` is `Ok` or
  `Failed`; once a `Continue` op is answered the execution ends as
  `continued` whatever value it returns.
- **`JobWait` / `JobResult`** answer typed `JobRecord { id, status,
  result | error }` (continuations followed, `id` = the id asked for). At most
  `AccountLimits::max_job_waits()` = `parallel_executions - 1` executions of
  an account wait at once (`job_wait_limit`, catchable).
- **`Usage`** gains `output_bytes`. The orchestrator trusts nothing from a
  sandbox: frames are bounded, ops/dones for executions not routed to that
  process are dropped, failure codes must be short `[a-z0-9_]` words
  (otherwise `sandbox_error`), messages are truncated, manifests re-validated,
  and every usage number is clamped (CPU ≤ its own wall clock and the
  reservation, read time ≤ wall clock − CPU and the reservation, reads ≤ the
  limit it passed, finite, non-negative). `Usage` also gains `read_ms` (CPU
  spent serving history reads, not in `cpu_ms`).

### Guest API

The SDK 0.2 `.d.ts` (`funrun/sdk/src/sdk.ts`) is the reference; user
documentation in [`FUNCTIONS.md`](FUNCTIONS.md). `ctx.execution` is
`{ id, workflow, program, version, attempt }`.

### HTTP API (orchestrator)

Same routes, auth and supervisor token as v1, so the gateway's
`FunctionsController` and `functions` channel are unchanged (checked against
the gateway code; `mix test`: 69 tests green). Body changes are listed in
`FUNCTIONS.md` (« Changements du contrat HTTP »). Like v1: 64 connections at
once, 10 s for the request head, 15 s for the body (408). A bundle load waits
at most 8 s so that a deployment stays under the gateway's 30 s proxy timeout.
The handler work is bounded too, so no request holds one of the 64
connections indefinitely: authorizing the account 4 s at most
(`authorize_ms`; the gateway's answer is cached 3 s per account, failures
0.5 s), a whole deployment 25 s (`deploy_ms`, answered 503
`deployment_timeout`; its commit is one transaction at the end, so it is
applied fully or not at all). 4 s + 25 s stays under the gateway's
`receive_timeout: 30_000` (`functions_controller.ex`); the gateway sends the
body at once, so the 15 s body allowance does not add up in practice.

### Storage

SQLite in WAL mode at `/data/funrun/funrun.sqlite`. Fresh start, no v1 data.

### User storage (`ctx.storage`, `crates/funrun/src/storage.rs`)

Decided 2026-11-10: per account, `short` (1 GiB, each object expires 24 h
after its last write) and `long` (500 MiB, 7 days); reads never extend an
expiry. Added 2026-11-10 for a client: `durable` (50 MiB,
`FUNRUN_STORAGE_DURABLE_MB`), which never expires (`expires_at` is
`i64::MAX` in the index, so neither reads nor the sweep ever reach it;
`expiresAt` is `null`, no `x-expires-at`), for trading state that must
outlive an outage longer than 7 days; and conditional writes: `ifMatch`
on `put`/`delete` (HTTP `If-Match`, `"*"` for any existing object) fails
with `precondition_failed` (412) unless the live etag matches, checked
in the commit itself under the ledger lock (an early check at upload
start only saves a useless upload). Reachable from functions and, since 2026-11-10, over HTTP through
the gateway (`/v1/functions/storage/*` → funrun `/v1/storage/*`,
`storage_http.rs`), so users fetch what functions produced without a
WebSocket.

- **Lakebed's shape.** The surface follows Lakebed's storage
  (`lakebed/dist/storage.d.ts`, `storage-ledger.d.ts`): `put(key, body,
  {contentType, metadata, ifAbsent})`, `get` → `{body, contentType,
  metadata, size}`, `head`, `delete` (idempotent), `list(prefix,
  {maxObjects})` → `{key, size, contentType, lastModified}`; its error codes
  and statuses (`quota_exceeded` 413, `too_large` 413, `not_found` 404,
  `invalid_request` 400, `forbidden` 403, `unavailable` 503, `blocked_type`
  415); its content-type sanitizing, blocked types and magic-byte sniffing;
  its serve-time headers (`nosniff`, `default-src 'none'; sandbox`, active
  types as downloads); and its ledger with the same usage split. On top:
  TTL areas, `expiresAt`/`etag` in heads, ranges, a chunked `writer`, JSON
  and text helpers, `after` to page `list`, and four codes Lakebed lacks
  (`already_exists` 409, `value_changed` 409, `io_limit` 429,
  `upload_limit` 429, `precondition_failed` 412).
- **Not mapped.** Lakebed's visibility (`public`/`private` objects, public
  URLs) and per-uploader delete rights: here one account owns its objects,
  every access needs the API key, and nothing is public. Lakebed's random
  object ids: our keys are chosen by the program (stable cache keys).
  `recover(before, inspect)` with a staleness window and `head` probes of a
  remote bucket: one process owns our disk, so `recover` runs once at
  start and settles every entry from the index itself. Lakebed's
  `"recovered"` is a transient state there; here it is only logged. Its
  `reserve(input, listExisting)` import of pre-ledger objects: our ledger
  exists from the first object.
- **Through the orchestrator, not a mounted directory.** Storage ops are
  `HostOp::Storage*` over the existing socket and the orchestrator serves
  them for the attempt's own account; over HTTP, for the account of the
  gateway's `x-functions-account` (after `Engine::authorize`), never one
  in the path. Sandboxes keep a read-only, network-less, Landlocked view
  with no writable path. The cost is base64 in JSON frames (4/3 bytes,
  ~0.6 s of CPU for 64 MiB written then read in a release build).
- **Layout.** `FUNRUN_STORAGE_DIR` (default `/data/funrun/storage`, mode
  0700): its own SQLite index `index.sqlite` (`items` keyed by
  account/area/key with an `expires_at` index, `usage` per account and
  area, `ledger` of non-committed entries) and one file per object under
  `blobs/<sha256(account)[..16]>/` named by a random id. Keys are only SQL
  strings, never paths (1–512 bytes of UTF-8 without control characters).
- **Charge and count.** An object costs `max(size, 4096) + key + metadata`
  bytes of quota (`FUNRUN_STORAGE_MIN_OBJECT_BYTES`): a loop of empty
  objects with long keys cannot grow the index or the inode count for
  free. Each area also holds at most `FUNRUN_STORAGE_MAX_OBJECTS` (100 000)
  objects per account, uploads of new keys in progress included, checked
  at reservation and again in the commit.
- **Lock.** One mutex guards the index (one SQLite connection). Only SQL
  runs under it: an upload's file is fsynced, renamed to its final name
  under `blobs/` and its directory fsynced *before* the commit takes the
  lock (no reader can name it until its row exists; `recover` deletes such
  a file if its `writing` entry is left). Measured with small writes
  (1 KiB, release build, this machine): before, ~3 000 puts/s for one
  account and ~3 200 for two in parallel; after, ~4 350 and ~4 650. What
  remains serialized is SQLite's own commit (WAL, `synchronous=FULL`):
  per-account locks would not help with one connection; a pool of
  connections or relaxed sync would, at a cost in safety, and is left out.
- **Ledger.** A write is `reserved` (quota checked against committed +
  ledger bytes, Lakebed's `usedBytes`), then `writing` once its temporary
  file exists; an HTTP `PUT` holds its `content-length` at once, a
  function `writer` grows its entry chunk by chunk. The commit transaction
  checks the quota exactly, records the object, drops its entry and moves
  the replaced object to `deleting` until its file is unlinked (deletes and
  expiries too). `usage` answers `usedBytes`, `reservedBytes`,
  `uncertainBytes` (`writing`), `committedBytes`, `deletingBytes` and the
  first 100 entries. An upload not committed when its execution or request
  ends is cancelled.
- **Crash safety.** At start, `recover` renames committed objects still in
  `tmp/` into place, cancels `reserved`/`writing` entries (deleting their
  temporary and final files) and finishes `deleting` ones; index rows whose
  file is missing are dropped, logged (`storage_missing_file`) and taken
  out of usage. `tmp/` is fsynced after a new file, `blobs/` after a new
  shard directory, a shard after each rename. A reader sees the old or the new
  object, never a mix; a chunked read reports `value_changed` if the object
  is replaced between chunks. Tested with a real `kill -9` of a writing
  process.
- **Expiry.** Reads filter on `expires_at`, so expiry is exact. A sweeper
  thread moves expired objects to `deleting` every 30 s, 1000 per
  transaction along the `expires_at` index, then unlinks them; a write
  refused for its quota first drops that area's expired objects.
- **HTTP.** `GET`/`HEAD` stream the file in 1 MiB reads with
  `content-type`, `content-length`, `etag`, `last-modified`,
  `x-expires-at`, `x-meta-*`, single `Range` (206/416) and `If-None-Match`
  (304); `PUT` streams the body in 1 MiB writes (`content-length`
  required, `x-meta-*`, `If-None-Match: *` = `ifAbsent`, 5 min to arrive);
  `DELETE` 204; `GET /v1/storage/{area}?prefix=&cursor=&limit=` and
  `GET /v1/storage/usage`. The gateway refuses a `PUT` without length or
  over 64 MiB before calling funrun, skips its JSON parser for these
  routes, and relays bodies in 1 MiB chunks both ways. It talks HTTP/1 to
  funrun on purpose: Finch then runs the request in the controller's
  process, which owns `conn`, so the body stream and the relay callback can
  read and write it (through the process dictionary). HTML, JavaScript and
  XML (SVG included) are served as attachments.
- **Limits and accounting.** 64 MiB per object
  (`FUNRUN_STORAGE_MAX_OBJECT_MB`), metadata 16 entries / 4 KiB, 1000
  objects per `list`, 4 uploads per execution, and
  `ExecLimits::storage_bytes` (1 GiB read + written per execution,
  `FUNRUN_EXEC_STORAGE_MB`, `io_limit`). Job `Usage` has
  `storageReadBytes`, `storageWriteBytes`, `storageCalls`, `storageMs`; the
  daily `measurements` count function and HTTP bytes in
  `storage_read`/`storage_written`, and calls and time in
  `storage_calls`/`storage_ms` (columns added in place); an HTTP download
  counts the bytes actually handed to the connection (a client that leaves
  early is charged what it got). Writes are not
  part of the attempt's staged effects: a failed or retried attempt keeps
  what it wrote.
- **Operators.** `UserStorage::usage_all()` answers every account's
  committed bytes and objects plus the global committed, ledger and cap:
  the hook for the admin snapshot (`feat/funrun-admin-observability`, not
  merged when this landed).

## Wiring

- The sandbox reads THP2 through `history_columns::ColumnsReader` opened after
  Landlock (read-only on the THP2 directory) and before seccomp; open hours
  come from the shared index (`Live::Snapshot`, see
  [Live hours](#live-hours-per-account)).
- The orchestrator starts the real `funrun-sandbox` (`--netns required`),
  each live process as its own uid (`FUNRUN_SANDBOX_UID_BASE/COUNT`, one slot
  leased per live process, preferred slot = hash of the account), in its own
  memory cgroup (`memory.max` = 2 GiB, swap 0, `oom.group`), with the RSS
  watchdog kept as a fallback. Only the spawned pid may connect to its socket
  (`SO_PEERCRED`).
- At start, `funrun` checks its capabilities and runs `funrun-sandbox --probe`
  exactly as a real sandbox; any missing wall stops the service.

## Tests

`cargo test --workspace` (294 tests) and `npm test` in `funrun/sdk` (42).

End to end (`crates/funrun/tests/e2e.rs`): the real orchestrator (engine,
scheduler loop, HTTP API on a socket) with the real sandbox binary and OS
isolation, a synthetic THP2 store (`examples/thp2_service_storage`, 20,000
operations) and bundles built by the real SDK 0.2 build:

- the three SDK examples deployed and run: wallet history (800 trades of the
  bot wallet), the `jobs.start`/`jobs.wait` grid (9 cells), the volume
  subscription fed with a store operation as token-api publishes it (reads the
  last hour in columns, emits);
- columns equal to the paginated HTTP route (count, sum of raw amounts, first
  and last ids, coverage);
- a chain of `continue`; children found again after the parent's sandbox is
  killed and the parent retried (same ids, each child ran once); a crash in
  the middle of a run retried;
- `cpu_limit`, `memory_limit`, `output_limit` (not retried); cancellation of
  a busy isolate; the sandbox still answers afterwards;
- a v1 bundle refused (`400 sdk_version_unsupported`); an unisolated sandbox
  refused by a strict pool (`503 sandbox_isolation`).

`FUNRUN_E2E=1` (set in CI) turns missing prerequisites (sandbox binary, store
builder, Node, built SDK) into a failure instead of `SKIP`.

Docker (agent run on this host, Docker 29.8.2, kernel 7.2): the image built
from `crates/funrun/Dockerfile`, started with `deploy/funrun.compose.yml`,
probe green (netns, Landlock fully enforced, seccomp, own uid, every forbidden
action refused), sandboxes as distinct uids in their own cgroups, a memory
hog killed by the kernel and reported `process_memory_limit`; without
`seccomp=unconfined` or `KILL` the service refuses to start.

## Parity checklist

The v1 tests (`functions-runtime/src/tests/`, deleted at cutover, see git
history) are ported as Rust tests, adapted to SDK 0.2:

| v1 test file | Status in funrun |
| --- | --- |
| `round-robin` | `round_robin.rs`. |
| `engine` | `tests/engine.rs`: composition, state, children + completion, retries, catchable faults, output cap incl. logs, ack/expiry redaction, subscription catch-up, cancellation, tenant isolation, restart recovery, continuations, shared workflow budgets, stream, emit envelope cap. |
| `deploy` | `tests/deploy.rs`: pinned versions, `force`, invalid bundles, v1 bundles, `migration_required`, atomic migrations, `state_changed_during_migration`, revocation. |
| `lifecycle` | cancellation during authorization, in-flight polls vs subscription remove/replace, forced deployment refused by quota or database. |
| `prices` | `prices.rs`, `events.rs`, plus lease persistence. |
| `api` | `tests/api.rs`, `tests/http_limits.rs`, and the end-to-end tests with the real SDK build. |
| `boundary` | Dropped: tested v1's Effect sync/async seam. Typed refusals vs internal errors are covered by `store` tests. |
| `query-contract`, `sandbox` | In the sandbox and columns crates (`history-columns/tests/equivalence.rs`, `funrun-sandbox/tests/*`) and end to end. |

New in SDK 0.2 and tested (`tests/sdk02.rs`, `tests/isolation.rs`, e2e): 8
executions per account, fair share under a global cap, grids, waits following
continuations and timing out with a snapshot, the wait guard, deterministic
children across a crash retry, ordered subscription batches, state limits and
per-key merge, crash → new process → retry, unresponsive sandbox killed, idle
processes stopped, per-account uids, weak isolation refused.

v1 behaviours dropped or changed on purpose:

- **One execution per program at a time** → up to 8 per account. An attempt
  stages its state writes and commits them as a per-key delta when it
  succeeds (last commit wins per key).
- **Children appeared only when the parent succeeded** → they start at once,
  with deterministic ids (see decisions).
- **Global queue of 1,000** → `AccountLimits::queued_executions` per account.
  **Global concurrency 4** → `FUNRUN_MAX_RUNNING` plus 8 per account.
- **Read metering in the orchestrator** → reads happen in the sandbox; the
  orchestrator reserves a share of the workflow remainder at admission (see
  decisions) and settles it against the (clamped) reported usage.
- **Lease recovery gap after every restart** → leases are persisted.
- **Per-attempt RSS sampling** → per account process (cgroup `memory.max`,
  watchdog fallback): going over fails every execution of the process with
  `infrastructure/process_memory_limit` (retried).
- **Top-level side effects** → ops at module load are refused by the sandbox
  itself (`invalid_program`) instead of `top_level_side_effect`.

## Live hours per account

Measured with `crates/history-columns/examples/live_cost.rs`: a synthetic
busy open hour (≈ 1 M rows/hour, 278 rows/s, one zstd frame per second like
`history2`; 3,598 frames, 235 MB compressed; 15 k mints, 70 k wallets), the
journal growing during the run, real reader processes, `/proc` sampling.
50 processes of a full hour do not fit in this machine's RAM: measured on a
quarter hour and extrapolated.

**Each sandbox indexing the live journals itself** (`Live::Ticker`, 100 ms):

| Accounts | Steady CPU (all) | Index RSS per process | Catch-up of a full hour |
| --- | --- | --- | --- |
| 1 | 0.009 core | 212 MB (peak 251) | 16 s |
| 8 | 0.09 core | 214 MB | 34–35 s each |
| 50 | ~0.5–0.8 core | ~214 MB, **~10.7 GB in all** | ~2–3 min |

CPU is fine; memory (4× the 50 MB budget, 1.7 GB for 8 accounts in a 6 GB
container) and catch-up (no live data for seconds after each sandbox start)
are not. **Chosen: one shared, read-only index.** `funrun-live-index`
(`crates/history-columns/src/bin/`, supervised by `funrun`,
`crates/funrun/src/live_index.rs`) runs `OpenHours::tick` once and publishes
each open hour as immutable segment files plus an atomically renamed
`state.json` in `FUNRUN_LIVE_INDEX_DIR` (a tmpfs, ~90 MB per open hour, up to
~175 MB during a compaction). Sandboxes read it with `Live::Snapshot`
(memory-mapped, binary search in place, no thread), through a second
read-only Landlock path; the startup probe checks it is readable and not
writable. Equivalence with `Live::Shared(OpenHours)` is tested on the same
journals (every scope, side, window, partial mode, totals, volume search,
growth through compaction, broken/rewritten/removed journals).

| Accounts | CPU (readers, all) | Private RSS per process | First live read |
| --- | --- | --- | --- |
| 1 | 0.0002 core | 0.36 MB | 1.5 ms |
| 8 | 0.0016 core | 0.36 MB | 1.8 ms |
| 50 (full hour, real processes) | 0.009 core | 0.36 MB | 2.3 ms |

The publisher costs 1.6–1.8 % of one core and catches up a full hour in
12–19 s once, at service start (until then reads of the open hour answer
`history_preparing`, as after a token-api restart). Without
`FUNRUN_LIVE_INDEX_DIR`, sandboxes fall back to their own ticker.

## Operator view

`GET /admin/snapshot` (`crates/funrun/src/admin.rs`): service token and **no**
`x-functions-account` (with one: 404; the gateway's user proxy always sends
one and only reaches `/v1/...`). Fetched on demand only: dashboard page
`/admin/functions` → Convex action `funrun.snapshot` → gateway
`/internal/funrun/snapshot` (`FUNRUN_ADMIN_SECRET`) → here, every 15 s while
the page is visible; funrun reuses a snapshot for 10 s. Nothing is pushed
to or stored in Convex; the page reads only the e-mails of the accounts it
shows (`admin.emails`).

Bounded whatever the number of accounts: health (version, start, probe,
live index), capacity (sandboxes, running, `jobs.wait`, queue, workflows,
container cgroup memory/OOM kills/pids/CPU throttling, SQLite size), the 25
busiest accounts (today and 30 days, outcomes per cause, CPU, read time and
bytes, outputs; the rest summed), live sandboxes, 31 days overall, 24 h of
5-minute buckets, the last 50 program failures, 50 service failures
(memory, sandbox, internal: a separate list, never pushed out by guest
errors) and 50 incidents (collapsed repeats) and
the last 20 process starts. No guest data: ids, names, codes and the
orchestrator's own messages (quoted fragments removed).

History is funrun's own (`crate::monitor`, schema 4): outcome columns on
`measurements` (kept 400 days, `/v1/measurements` unchanged), with
`measurement_days` (all accounts per day) and `measurement_recent` (each
account's last 30 days, ranked by an index, shifted once a day by
`Store::roll_recent`) so a snapshot never reads every account's days
(5,000 accounts × 31 days: 2.8 ms, against 240 ms before; test
`snapshot_cost_with_5000_accounts`, ignored by default). And
`ops_buckets` (48 h), `ops_entries` (200 per kind: `failure`,
`service_failure`, `incident`) and `ops_starts` (100), written about once a
minute and at stop (marked saved only once written: a failed write is
retried), reloaded at start. A missing bucket
means funrun was not running; a start without `stoppedAt` before it means it
died (crash, OOM, host). Every incident is also logged with `log_event`.

## Deployment

Image `crates/funrun/Dockerfile` (both binaries, V8 archive pinned by
sha256), compose `deploy/funrun.compose.yml`, CI job `funrun` (+ image and
deploy step gated on `vars.COOLIFY_FUNRUN_UUID`), job `sdk`. The exact manual
Coolify steps before the merge are in
[`DEPLOY.md`](DEPLOY.md#fonctions-hébergées--funrun-v2-bascule).

Container rights, and why:

| Option | Why |
| --- | --- |
| `cap_drop: ALL`, `cap_add: SETUID, SETGID` | start each sandbox as its account's uid (`setgroups`, `setresgid`, `setresuid`); Docker gives no capability to a non-root user, so the image runs as uid 0 with only these |
| `cap_add: KILL` | kill a sandbox running as another uid (without it the RSS watchdog silently failed) |
| `seccomp=unconfined` | Docker's profile refuses `unshare(CLONE_NEWUSER\|CLONE_NEWNET)`; each sandbox installs its own stricter filter |
| `no-new-privileges:true` | no privilege gain through exec; Landlock and seccomp need it |
| `writable-cgroups=true`, `cgroup: private` | a `memory.max` per sandbox (Docker ≥ 28; otherwise the RSS watchdog) |
| THP2 volume read-only, `read_only: true`, `/tmp` and `/run/funrun-live` tmpfs | the service writes only its database volume and the shared live index (memory) |

## Risks left

- **V8 bugs** remain the main risk of running public code (a JIT bug gives
  code execution in that account's sandbox process). The walls around it:
  own uid, empty network namespace, Landlock read-only on THP2, seccomp
  allow-list, memory cgroup, untrusted-frame handling in the orchestrator.
  Keep rusty_v8 on the latest V8 patch; the V8 heap sandbox needs a source
  build (not done).
- **funrun runs as uid 0** in its container (3 capabilities only); it can
  write root-owned files on its writable mounts.
- **Production host checked, not run**: Contabo has Docker 29.9.3 (≥ 28 for
  `writable-cgroups`), cgroup v2, user namespaces enabled, and Ubuntu 26.04
  with `apparmor_restrict_unprivileged_userns=1`. funrun therefore runs under
  its own AppArmor profile `deploy/apparmor/funrun` (docker-default plus
  `userns`), which parses on that host but has not run there yet. The probe
  at start refuses to run if the isolation is incomplete; `DEPLOY.md` lists
  the steps.
- **Not tested on real production THP2 data** through funrun (synthetic store
  and captured pages only).
- **Memory**: a cgroup OOM kills the whole account process; every execution in
  it is retried. A huge native allocation can overshoot the V8 heap limit
  before termination.
- **HTTP**: idle keep-alive connections are closed after 10 s (v1: 5 s); the
  15 s body timeout starts once the head is read.
- **Trade ids**: live and column ids diverge only if an archive import
  renumbers a live hour.
- **Uid reuse** across a rolling deploy (two containers) is harmless (separate
  pid namespaces) but means uids are not stable per account forever.
