# funrun v2 — hosted functions on V8, in Rust

Status: in progress on the integration branch `feat/funrun-v2`.
Replaces `functions-runtime/` (TypeScript + QuickJS) at cutover.

## Why

Measured on 2026-11-08 with the real `walletBacktest` of zyrk (one wallet over
7 days: 3,000 of its trades plus 18,327 trades of its 60 tokens). Same code,
same result in every variant:

| Variant | Decode | Compute | Total |
| --- | --- | --- | --- |
| QuickJS + JSON (v1 today) | ~0.95 s | ~1.7 s | ~2.9 s |
| V8 + JSON | ~0.15 s | ~0.18 s | ~0.35 s |
| V8 + columns | ~0.02 s | ~0.17 s | ~0.19 s |
| **funrun-sandbox** (isolated, `ctx.data` columns) | ~0.02 s | ~0.13 s | **~0.15 s** |

Data for the same backtest: 28.8 MB of JSON, 2.1 MB in columns. v1 also pays
~0.5 s per execution (a new Node process, QuickJS load, bundle evaluation) and
several JSON round trips between Rust, the Node host and the guest. The
benchmark lives outside the repo (`/tmp/zyrk-perf/bench/`); a committed version
is part of the SDK work below.

## Decisions (agreed with the product owner, 2026-11-08)

1. **JavaScript / TypeScript only**, like Convex. Pure JS plus npm packages
   bundled at deploy time. No Node APIs, **no network access** (no `fetch`).
2. **No built-in strategies.** We ship tooling (fast engine, light data, parallel
   jobs), never an opinion (triage, backtest, thresholds). Our own strategy code
   is a customer like any other.
3. **Public from day one**: any key holder may deploy code. Isolation is built
   for untrusted code.
4. **The whole runtime is rewritten in Rust** (orchestration included), as a
   service separate from `token-api`, on the same machine, designed so execution
   can move to other machines later.
5. **V8 embedded in Rust** (`v8` crate / rusty_v8). Limits in **CPU time**, not
   instruction counts.
6. **One sandbox process per account**, kept alive; **a fresh V8 context per
   execution**. Up to 8 executions of one account at once (one isolate per
   worker thread of that process).
7. **History is read directly from the THP2 files** by the sandbox, in-process,
   read-only. No HTTP and no JSON on the data path.
8. **Columns**: guest code receives trades hour by hour as typed arrays.
   No pages of 1000, no cursors.
9. **SDK 0.2, clean cut.** The v1 API (`ctx.data.query/pages` with JSON trades)
   is removed. v1 programs are refused at redeploy; running ones are paused at
   cutover. New database, nothing migrated.
10. **Same limits as v1** (10 s CPU, 60 s wall, 256 MiB heap…), except
    **state: 32 MiB per program** (1 MiB per value) and **8 parallel
    executions per account**.
11. **Parallel grids**: `ctx.jobs.start(...)` plus a new `ctx.jobs.wait(...)`.
12. **Full parity before cutover**: subscriptions (trade, volume,
    priceVariation, interval), WebSocket event stream, continuations, children,
    retries, compatible redeploys, `inspect`, measurements.
13. **v1 is frozen** until cutover: no more fixes to `functions-runtime/`.

## Layout

| Path | Owner thread | What |
| --- | --- | --- |
| `crates/funrun-proto` | integration only | Shared types: columns, IPC, limits. Change it only on `feat/funrun-v2`. |
| `crates/history-columns` | **columns** | `HistoryReader` over THP2 + open live hours, returning `HourBatch`. |
| `crates/funrun-sandbox` | **executor** | Account sandbox binary: V8, contexts, limits, OS isolation, guest bootstrap, host ops client. |
| `crates/funrun` | **orchestrator** | Service binary: HTTP API, SQLite store, scheduling, retries, jobs, state, subscriptions, prices, events, sandbox pool. |
| `funrun/sdk` | **sdk** | `@johannc-dev/zyrk` 0.2: types, `defineProgram`, build, client, CLI, docs, examples, benchmark. |

The root `Cargo.toml` is a workspace (`members = ["crates/*"]`). The root
package `token-history` stays the THP2 library and binaries;
`history-columns` depends on it by path.

## Contracts

### History columns (`funrun_proto::columns`)

- `HistoryReader::read_hour(&ReadRequest) -> Result<Option<HourBatch>>` returns
  the first hour **after** `after_hour` that holds data for the scope, already
  filtered to the window, scope and side. It is stateless: the guest async
  iterator calls it once per `next()`.
- Same data and coverage rules as today's `query::page`: sealed hours (through
  `wallet_trades` for wallets, through `token_days` blocks for tokens) and open
  live hours (`serve::open`), same order `(hour, line, op)`, same rejected-op
  counting, same coverage/retention semantics, mapped onto
  `complete`/`skipped` and `ReadError` codes. Equivalence with `query::page`
  is tested on the same stores.
- Decode **only what the batch needs**, straight into columns: no
  `serde_json::Value` per row, no sha256 id. Ids become `"{hour}:{line}:{op}"`.
- Readers must never hold a SQLite read transaction for long: the THP2 index
  uses `journal_mode=DELETE`, so a reader blocks seals and the
  `wallet_trades` migration (observed in prod: `503 storage_unavailable` after
  5 s during the migration). The columns thread also evaluates switching the
  index to WAL (writer is `history2`), as a separate commit with its own tests.
- `token_totals` and `volume_search` keep their JSON shapes (small results).

### Sandbox IPC (`funrun_proto::ipc`)

- Unix socket, frames = `u32` LE length + JSON. Orchestrator sends `Load`
  (once per bundle per sandbox), `Run`, `OpResult`, `Cancel`, `Shutdown`.
  Sandbox sends `Ready`, `Loaded`, `Op`, `Done{outcome, usage}`.
- History reads never cross the socket. Durable effects always do
  (`HostOp`): the orchestrator is the only writer of its database.
- `ctx.invoke` runs in the same context and budget, without an op.

### Isolation (executor)

- One process per account, spawned by the orchestrator with: its own user,
  no network namespace, Landlock read-only on the THP2 directory and nothing
  else, seccomp allow-list, `RLIMIT_AS`/`RLIMIT_NOFILE`, no core dumps,
  `AccountLimits::sandbox_rss_bytes`.
- Inside: one isolate per worker thread (`parallel_executions`), a **new
  context per execution**, never shared between accounts.
- CPU limit: thread CPU clock watchdog → `TerminateExecution`. Heap: isolate
  heap limit + near-heap-limit callback → terminate with `limit` /
  `memory_limit`. Wall limit enforced by the orchestrator too (kills the
  process if it does not answer).
- V8 flags: no `--allow-natives-syntax`, no WebAssembly unless decided later,
  `--jitless` **off** (that is the whole point), keep V8 on the latest patch.
- Guest globals: ECMAScript built-ins, `TextEncoder/TextDecoder`,
  `structuredClone`, `console` → `ctx.log`, `crypto.getRandomValues`.
  Nothing else.

#### Executor results (2026-11-08, `crates/funrun-sandbox/README.md`)

- Same walletBacktest in the release sandbox with full OS isolation, read
  through `ctx.data.walletTrades/tokenTrades` (213 hourly batches, 3.4 MB of
  columns moved into V8 without copy): **~150–165 ms end to end** per run,
  identical result. A fresh context (bootstrap + bundle evaluation, code
  cache from `Load`): **~0.5 ms**. Process start: ~20 ms. Peak live heap
  34 MB; RSS 106 MB after one run, 423 MB with 8 runs at once (404 ms).
- V8: prebuilt rusty_v8 `=152.2.0`, archive pinned by sha256 in the
  Dockerfile (`RUSTY_V8_ARCHIVE` + `RUSTY_V8_ARCHIVE_SHA256`).
- Docker: the funrun container needs `seccomp=unconfined` (Docker's default
  profile refuses `unshare`, so no network namespace; every sandbox installs
  its own stricter filter). Landlock and the sandbox seccomp work in the
  default container. `funrun-sandbox --probe` checks a deployment.
- Also removed from guest globals: `WebAssembly`, `SharedArrayBuffer`,
  `FinalizationRegistry` (callbacks outside any execution).

### Guest API, SDK 0.2 (sdk thread writes the `.d.ts`; this is the shape)

```ts
interface Context {
  readonly execution: { id: string; workflow: string; version: string; attempt: number };
  readonly data: {
    walletTrades(wallet: string, w: Window & { side?: "buy" | "sell" }): AsyncIterable<HourBatch>;
    tokenTrades(mint: string, w: Window & { side?: "buy" | "sell" }): AsyncIterable<HourBatch>;
    tokenTotals(mint: string, o?: { quote?: string }): Promise<Json>;
    volumeSearch(params: VolumeSearchParams): AsyncIterable<Json>;
  };
  readonly state: { get(key): Promise<Json>; set(key, value): Promise<void>; delete(key): Promise<void> };
  readonly jobs: {
    start(i: { function: string; args: Json; onComplete?: string }): Promise<string>;
    wait(ids: string | string[], o?: { timeoutMs?: number }): Promise<JobResult[]>;
    result(id: string): Promise<JobResult>;
    continue(args: Json): Promise<string>;
  };
  readonly subscriptions: { set(name, s: Subscription): Promise<void>; remove(name): Promise<void> };
  invoke(name: string, args: Json): Promise<Json>;
  log(v: Json): Promise<void>;
  emit(v: Json): Promise<void>;
}
type Window = { sinceMs: number; untilMs: number; allowPartial?: boolean; withSignatures?: boolean };
interface HourBatch {
  hour: number; source: "sealed" | "live"; complete: boolean; skipped: number; length: number;
  addresses: string[];                 // dictionary of this batch
  line: Uint32Array; op: Uint16Array; slot: Float64Array; timeMs: Float64Array; receivedMs: Float64Array;
  side: Uint8Array; protocol: Uint8Array; // side 0 buy / 1 sell; protocol 0 pumpfun / 1 pumpswap
  mint: Uint32Array; pool: Int32Array; trader: Int32Array; quoteMint: Uint32Array;
  tokenRaw: BigUint64Array; tokenDecimals: Uint8Array; quoteRaw: BigUint64Array; quoteDecimals: Uint8Array;
  tokenAmount: Float64Array; quoteAmount: Float64Array;
  priceSol: Float64Array; priceUsd: Float64Array; quotePriceUsd: Float64Array; usdValue: Float64Array;
  signatures?: string[];
}
```

Typed arrays are backed by Rust memory (V8 backing stores), not copied.

### HTTP API (orchestrator)

Same routes, auth and supervisor token as `functions-runtime/src/server.ts`
(`/health/*`, `/v1/programs…`, `/v1/executions…`, `/v1/events`,
`/v1/measurements`), so the gateway proxy (`FunctionsController`) and
`FUNCTIONS_URL`/`FUNCTIONS_TOKEN` do not change. Bodies may change where SDK
0.2 needs it (e.g. job results); every change is listed in `docs/FUNCTIONS.md`.
Price leases keep calling the `token-api` internal price routes as v1 does.

### Storage (orchestrator)

New SQLite database in WAL mode at `/data/funrun/funrun.sqlite` (programs,
versions, executions, workflows, jobs, state, subscriptions, events, leases).
Fresh start, no v1 data.

## Parity checklist (orchestrator + executor)

Port the behaviour covered by `functions-runtime/src/tests/` — `api`,
`boundary`, `deploy`, `engine`, `lifecycle`, `prices`, `query-contract`,
`round-robin`, `sandbox` — as Rust tests, adapted to SDK 0.2. A v1 behaviour we
drop must be listed here with the reason.

### Orchestrator status (`crates/funrun`, thread orchestrator)

Tests: `cargo test -p funrun` (unit tests in `src/`, integration tests in
`crates/funrun/tests/` against real SQLite and real sandbox processes of
`funrun-fake-sandbox`, a test double that speaks `funrun_proto::ipc` and runs a
JSON step language instead of JavaScript).

| v1 test file | Status in funrun |
| --- | --- |
| `round-robin` | Ported (`round_robin.rs`). |
| `engine` | Ported (`tests/engine.rs`): composition, state, children + completion, retries, catchable program faults, output cap incl. logs, ack/expiry redaction, subscription catch-up, cancellation rollback, tenant isolation, restart recovery (incl. rolled-back completion), continuations, shared workflow budgets, stream and redaction, emit envelope cap. |
| `deploy` | Ported (`tests/deploy.rs`): pinned versions, `force`, invalid bundles, `migration_required`, atomic migrations, structural state comparison, `state_changed_during_migration`, revocation. |
| `lifecycle` | Ported: cancellation during authorization, in-flight polls vs subscription remove/replace (`events.rs`), forced deployment rejected by quota or by the database. |
| `prices` | Ported (`prices.rs`, `events.rs`): every test, plus lease persistence. |
| `api` | Ported (`tests/api.rs`): auth, 401/403/404/429, ownership, listings without payloads, ack, pause patching only `paused`, cancel route, events and measurements. The two tests that build the npm example and the invalid-initialization program with the SDK belong to the sdk thread; the server side (refusal before activation) is covered with `initOps`/`loadError` bundles. |
| `boundary` | Dropped: it tests the Effect sync/async seam of v1. The Rust equivalent (typed refusals vs internal errors, rollback) is covered by `store` unit tests and the forced-deployment database test. |
| `query-contract`, `sandbox` | Not orchestrator behaviour: history reads, guest globals, CPU/heap limits and pagination move into the sandbox (executor + columns threads). The orchestrator side (wall kill, crash restart, limit failures not retried) is in `tests/sdk02.rs`. |

New in SDK 0.2 and tested (`tests/sdk02.rs`): 8 executions per account (also
of one program), fair share under a global cap, `ctx.jobs.wait` grids,
waits following continuations and timing out with a snapshot, a failed parent
cancelling the children it released, the wait guard (`job_wait_limit`), state
limits (1 MiB per value, 32 MiB per program, per-key merge of parallel
commits), crash → new process → retry, unresponsive sandbox killed past its
wall time, sibling of a killed execution retried, idle processes stopped.

v1 behaviours dropped or changed on purpose:

- **One execution per program at a time** → up to 8 per account, any
  program. State is no longer a snapshot written back whole: an attempt stages
  its writes and commits them as a per-key delta when it succeeds (last commit
  wins per key; a failed or cancelled attempt writes nothing).
- **Children appear only when the parent succeeds** → still true, except that
  `ctx.jobs.wait` releases the staged children to the queue at once (a grid
  cannot wait for jobs that do not exist). A parent that then fails cancels the
  released children that are still active.
- **Child ids** are `sha256(parent:child:{attempt}:{n})` instead of
  `sha256(parent:child:{n})`: a retry never collides with a child a previous
  attempt released.
- **Global queue of 1,000 active jobs** → `AccountLimits::queued_executions`
  per account. **Global concurrency 4** → `FUNRUN_MAX_RUNNING` (default 32)
  plus 8 per account.
- **Read metering in the orchestrator** (bytes of Rust JSON pages,
  `page_memory_limit`, `concurrent_read_limit`, `history_work_limit`) → reads
  happen in the sandbox: at admission the orchestrator reserves
  `min(ExecLimits::read_bytes, workflow remainder)` against the workflow (like
  CPU), passes it as the attempt's `read_bytes` limit, and settles it against
  the reported `Usage::read_bytes`; without a report (crash, kill) the
  reservation stays charged.
- **Lease recovery gap after every restart** → leases are persisted
  (`price_leases`): an unexpired lease restored at startup does not report
  `lease_recovery` again.
- **Per-attempt RSS sampling** → per account process: going over
  `sandbox_rss_bytes` kills the process and fails every execution in it with
  `infrastructure/process_memory_limit` (they cannot be told apart, so all
  are retried rather than failing innocent siblings for good).

### Orchestrator ↔ sandbox conventions not in `funrun-proto`

- **Spawn**: the orchestrator binds a Unix socket in `FUNRUN_RUN_DIR`, starts
  `FUNRUN_SANDBOX_BIN` with an empty environment plus `FUNRUN_SOCKET`,
  `FUNRUN_ACCOUNT`, `FUNRUN_PARALLEL`, `FUNRUN_RSS_BYTES`, `FUNRUN_THP2_DIR`,
  accepts one connection and expects `Ready { pid }` within 10 s.
- **Manifest**: at deployment the orchestrator `Load`s the bundle, then sends
  `Run` with the reserved function `__manifest__` (not a valid `Name`). The
  sandbox answers `Done { Ok(manifest) }` with
  `{functions, stateVersion, migration?, subscriptions}` as v1's validate mode;
  any `Op` during it fails the deployment with `top_level_side_effect`.
- **Migration**: `Run` of the migration function with args
  `{from, to, state}` and `input_bytes`/`output_bytes` raised to the state
  limit; any `Op` fails it with `migration_must_be_pure`.
- **Cancel / kill**: the orchestrator sends `Cancel` on user cancellation,
  revocation, forced deployment, a non-program fault from a host op, or at
  `wall_ms + 2 s`; if no `Done` arrives 2 s later it kills the whole account
  process (siblings fail with `infrastructure/sandbox_killed` and are retried).
- **Outcome**: when a `Continue` op was answered, the orchestrator records a
  continuation whatever the outcome value (`Ok` or `Continued`).
- **`JobWait` answer**: an array of job records (same shape as
  `ctx.jobs.result`), in the order of `ids`, each followed through its
  continuations; at the timeout (default and maximum: the remaining wall
  time) the current records are returned, possibly still `queued`/`running`.
  At most `parallel_executions - 1` executions of an account may wait at once;
  beyond that the op fails with the catchable code `job_wait_limit`.

### Deployment (prepared, not deployed)

- Image: `crates/funrun/Dockerfile` (context: repository root) builds `funrun`
  and, once merged, `funrun-sandbox`. Compose: `deploy/funrun.compose.yml`
  (volume `funrun-data` at `/data/funrun`, the token-api THP2 volume read-only
  at `/thp2`, sockets on the `/tmp` tmpfs).
- Coolify: new « Docker Compose » resource on the backend network with
  `GHCR_OWNER`, `FUNRUN_SHA`, `FUNCTIONS_TOKEN` (same value as the gateway),
  `INTERNAL_TOKEN`, `BACKEND_NETWORK`, `THP2_VOLUME` (real name of the
  token-api resource's `thp2-data` volume, Coolify prefixes it). At cutover:
  set the gateway's `FUNCTIONS_URL` to `http://funrun:8790` (no code change),
  then stop the `functions` resource. Size `FUNRUN_MEM_LIMIT` /
  `FUNRUN_MAX_SANDBOXES` together (each sandbox may use 2 GiB).
- CI (`.github/workflows/ci.yml`): add a `funrun` path filter
  (`crates/funrun/**`, `crates/funrun-proto/**`, `crates/funrun-sandbox/**`,
  `crates/history-columns/**`, `deploy/funrun.compose.yml`), run
  `cargo clippy -p funrun --all-targets -- -D warnings` and
  `cargo test -p funrun` in the existing Rust job, and add
  `('funrun', '.', 'crates/funrun/Dockerfile', 'linux/amd64')` to the image
  matrix. Keep the deploy step for it manual until cutover.
- Isolation inside Docker: `cap_drop: ALL` forbids a per-sandbox Unix user
  and the default Docker seccomp profile forbids unprivileged network
  namespaces; Landlock and seccomp only need `no-new-privileges`. Without a
  network namespace, the sandbox seccomp filter must refuse `socket`/`connect`
  (the IPC socket is already connected). To decide with the executor thread.

## Workflow

- Integration branch `feat/funrun-v2` (from `main`). Thread branches:
  `funrun/columns`, `funrun/executor`, `funrun/orchestrator`, `funrun/sdk`,
  each from `feat/funrun-v2`.
- **No pull request until the final one**: every PR runs CI (cost). Threads
  push their branch; integration merges locally, runs `cargo test --workspace`
  and the SDK tests, then cross-reviews. One PR `feat/funrun-v2 → main` at the
  end, then cutover.
- Code against the contract, with stubs for the other threads' pieces
  (an in-memory `HistoryReader`, a fake orchestrator socket…).
- `cargo fmt`, `clippy -D warnings` on new crates, tests for every behaviour.
