# funrun-sandbox

Account sandbox of funrun v2 (`docs/FUNRUN_V2.md`): one process per account,
spawned and kept alive by the orchestrator. It runs guest JavaScript in V8
with CPU, wall, heap, I/O and operation limits, inside OS isolation.

```text
funrun-sandbox (--fd N | --connect PATH) [--workers N] [--history-dir DIR]
               [--netns required|best-effort|off] [--address-space BYTES]
               [--open-files N] [--history-fixture FILE] [--no-isolation] [--probe]
```

- `--fd N`: the orchestrator's end of a `socketpair` (preferred), framed as
  `funrun_proto::ipc` (u32 LE length + JSON). `--connect` is for development.
- `--workers N`: `AccountLimits::parallel_executions` (default 8).
- `--history-dir`: the THP2 directory, the only path readable after Landlock.
- `--probe`: apply the isolation, try forbidden things, print a JSON report
  and exit. Run it in a new environment (container, host) before going live.
- `--history-fixture`: in-memory history (tests, benchmark, local dev).

History comes from `history_columns::ColumnsReader` on `--history-dir`
(or `$FUNRUN_THP2_DIR`), opened after Landlock and before seccomp, with
the shared open-hours index of `funrun-live-index` (`--live-index DIR` /
`$FUNRUN_LIVE_INDEX_DIR`, a second read-only Landlock path), or its own
`Live::Ticker` without it (`--live-tick-ms`, `--no-live`; ~200 MB per process
for a busy hour, see `docs/FUNRUN_V2.md`). Without
`--fd`/`--connect` the binary follows the launch convention of
`funrun_proto::ipc` (`$FUNRUN_SOCKET`, `$FUNRUN_PARALLEL`).

## Inside

| Piece | File |
| --- | --- |
| Dispatcher: frames, bundles, FIFO queue, op routing, cancel, shutdown | `src/server.rs` |
| Worker: one isolate, a fresh context per execution, the event loop | `src/worker.rs` |
| Guest bootstrap: `ctx` of SDK 0.2, allowed globals | `src/bootstrap.js` |
| Natives: ops, history columns (zero copy), text, randomness | `src/natives.rs` |
| CPU / wall watchdog, cancellation | `src/watchdog.rs` |
| V8 flags, array buffer budget | `src/engine.rs` |
| OS isolation and the probe | `src/isolation.rs` |
| Memory headroom of the process: cleanup, squeeze, shed | `src/headroom.rs` |
| In-memory `HistoryReader` | `src/memory.rs` |
| Stable failure codes | `src/codes.rs` |

Bundles keep the v1 SDK build shape: one IIFE script with
`globalName: "__app"`, `__app.default = defineProgram({ functions })`.

## Decisions

### V8 build: prebuilt rusty_v8, pinned

`v8 = "=152.2.0"`, linked with the static library that the rusty_v8 release
publishes (`librusty_v8_release_x86_64-unknown-linux-gnu.a.gz`, 40 MB,
sha256 `b6683e9afcb77fbd8cb2c3acf45d34d52029ab216b332522c95179c12f0fed3c`).

- **Compiling V8 from source** takes about an hour and tens of GB per target
  (GN, ninja, clang, Chromium toolchain). It would only buy the *V8 heap
  sandbox* (`v8_enable_sandbox`), which rusty_v8 does not prebuild. Not worth
  it now; see "Risks left".
- **CI**: the build script downloads the archive once per cache (the
  `target/` cache of `Swatinem/rust-cache` keeps it): about +45 s on a cold
  build, plus linking a 200 MB static library. CI today runs `cargo test` on
  the root package only, which does not build this crate.
- **Dockerfile** (orchestrator image): download the archive in its own layer
  and pin it, so the build never depends on GitHub at compile time and a
  tampered archive fails the build:

  ```dockerfile
  ADD --checksum=sha256:b6683e9afcb77fbd8cb2c3acf45d34d52029ab216b332522c95179c12f0fed3c \
      https://github.com/denoland/rusty_v8/releases/download/v152.2.0/librusty_v8_release_x86_64-unknown-linux-gnu.a.gz /rv8/
  ENV RUSTY_V8_ARCHIVE=/rv8/librusty_v8_release_x86_64-unknown-linux-gnu.a.gz \
      RUSTY_V8_ARCHIVE_SHA256=b6683e9afcb77fbd8cb2c3acf45d34d52029ab216b332522c95179c12f0fed3c
  RUN cargo build --release --locked -p funrun-sandbox --bin funrun-sandbox
  ```

  Tested in `rust:1.91-bookworm`: 25 s for the crate, binary 49 MB stripped.
  A binary built on a newer host glibc does not run on bookworm: build in the
  image.
- **Upgrades**: bump the version, the URL and both hashes together, and
  follow V8 security releases (rusty_v8 ships a release per V8 update). After
  an upgrade, check that stderr has no "unrecognized flag" line.

### One isolate per worker thread, a new context per execution

Each of the `--workers` threads owns one isolate for its whole life, created
on first use. A pool shared between threads would need `v8::Locker` and gives
nothing here: an account has at most 8 executions at once, one per thread.

Kept from one execution to the next (immutable, safe):

- the compiled bootstrap and bundles (`UnboundScript`, up to 64 per isolate)
  and the V8 code cache produced at `Load`, so a worker compiles a bundle in
  well under a millisecond;
- V8's internal, per-isolate caches (bytecode, type feedback of shared
  functions). They live in the account's own process only.

Never kept: the context (global object, built-ins, module state of the
bundle, `globalThis` writes, prototype pollution), its microtask queue (each
context has its own and it is dropped with it, so work queued by a stopped
execution never runs later), pending operations, the execution state. An
isolate that reached its heap limit, or whose heap limit changes, is dropped
and recreated. Garbage of earlier contexts stays in the heap until the next
GC; it is unreachable from JavaScript.

## Limits and codes

All in `ExecLimits`; codes are stable (`src/codes.rs`).

| Limit | How | Code | Kind |
| --- | --- | --- | --- |
| `cpu_ms` | thread CPU clock minus read time, watchdog every 2 ms → `TerminateExecution` | `cpu_limit` | Limit |
| `read_ms` | thread CPU clock inside `HistoryReader` calls (`ReadClock`), watchdog every 2 ms (read in progress counted, it finishes) and before each read | `read_time_limit` | Limit |
| `wall_ms` | watchdog, and a deadline while waiting for ops | `wall_limit` | Limit |
| `heap_bytes` | isolate heap limit + near-heap-limit callback; array buffers capped by a counting allocator, history columns and `TextEncoder` output charged to the same budget | `memory_limit` | Limit |
| process (`FUNRUN_RSS_BYTES`) | `src/headroom.rs`: its own `VmRSS` every 10 ms; above 95 % the running execution whose isolate holds the most is stopped (its isolate cleaned up, the others go on); cleanups between executions above 75 %, squeezes above 90 % | `memory_limit` | Limit |
| stack | V8 stack limit (8 MiB threads) | `stack_limit` (uncaught) | Limit |
| `input_bytes` | JSON of `args` | `input_limit` | Limit |
| `output_bytes` | JSON of the result | `output_limit` | Limit |
| `read_bytes` | bytes of columns delivered (and of JSON reads) | `read_limit` (catchable, then sticky) | Limit |
| `host_ops` | ops sent (console included; console beyond the limit is dropped) | `op_limit` (catchable) | Limit |

Other failures: `program_error`, `invalid_program`, `unknown_function`,
`invocation_depth`, `unawaited_operation`, `program_stalled`,
`invalid_result`, `invalid_argument` (User); `cancelled` (Limit, see the
contract notes in the report); `unknown_bundle`, `sandbox_shutdown`,
`duplicate_execution`, `sandbox_error` (Infrastructure). Read errors keep
the reader's code: `invalid_window`, `partial_coverage` (User);
`history_preparing`, `storage_busy`, `history_unavailable` (Infrastructure).

Errors made by the sandbox carry `e.code` (and `e.retryAfterMs`) and
private V8 fields (kind, code, message): an uncaught one fails the
execution with those, whatever the guest later wrote to `e.code` or
`e.message`. A guest that sets `e.code = "storage_busy"` on its own error
still gets `program_error`, so it cannot make itself retried, and it cannot
relabel a caught sandbox error either.

Natives never coerce their arguments (no guest `valueOf`/`toString` runs
inside them) and the bootstrap reads each field of a guest object once. A
program declaration over 1 MiB fails the load (`invalid_program`); a frame
over `MAX_FRAME_BYTES` is replaced by a small failure (`Loaded` with
`invalid_program`, `Done` with `output_limit`), never dropped.

`Usage.cpu_ms` is the CPU time of the worker thread for the execution,
history reads included (they run on that thread). V8 runs with
`--single-threaded` on a platform without a worker pool
(`new_single_threaded_default_platform`): garbage collection (marking,
sweeping, parallel phases) and JIT compilation happen on that same thread
instead of V8 background threads, which the per-thread clock would not see
(a GC-heavy guest moved about 40% of its CPU there; checked by
`tests/limits.rs`). The trade-off: no concurrent GC or compilation, so GC
pauses and TurboFan compiles are synchronous and an execution's wall time
can grow by the work that used to run beside it (the total CPU is the
same, it is now counted). Measuring the
process CPU instead would mix the executions of parallel workers. `peak_heap_bytes` is the
larger of the live heap after each GC and the growth during the execution.

## Guest globals

ECMAScript built-ins, minus `WebAssembly` (also refused per isolate),
`SharedArrayBuffer` and `FinalizationRegistry` (its callbacks would run
outside any execution). Plus `console` (→ `Log` ops, fire and forget),
`TextEncoder`, `TextDecoder` (UTF-8), `structuredClone`,
`crypto.getRandomValues`. The test `only_documented_globals_exist` fails on
anything else. Time zone is UTC (`TZ=UTC0`).

## OS isolation

Applied by the binary, in this order (`src/isolation.rs`):

1. single-threaded: `RLIMIT_CORE=0`, `RLIMIT_NOFILE`, optional `RLIMIT_AS`,
   close every inherited descriptor but the socket; new user + network
   namespace (uid/gid mapped to themselves: no interface but a down `lo`);
   `PR_SET_DUMPABLE=0`, `PR_SET_NO_NEW_PRIVS`; Landlock ABI v6: read-only on
   `--history-dir`, nothing else on the filesystem, no TCP bind/connect, no
   signals or abstract Unix sockets outside the sandbox.
2. after V8 and every thread exist: a seccomp allow-list on all threads
   (EPERM otherwise). No `socket`, `connect`, `execve`, `fork`/`clone`
   without `CLONE_THREAD` (`clone3` → ENOSYS), `ptrace`, `mount`, `unshare`,
   `setns`, `bpf`, `io_uring`, `perf_event_open`, `kill`; `tgkill` only on
   the own pid, `prctl` only for thread names.

`tests/os_isolation.rs` checks it with `--probe` (read THP2 ok; write THP2,
`/etc/passwd`, `/proc/self`, `/tmp`, sockets, fork, exec, ptrace, unshare,
signals: all refused; no core, not dumpable). Where the kernel lacks user
namespaces or Landlock these tests print `SKIP`; `FUNRUN_REQUIRE_ISOLATION=1`
turns that into a failure (use it on the production host).

### What the deployment must grant (Docker / Coolify)

Tested with Docker 29 on this host (kernel 7.2, no AppArmor), sandbox built
in `rust:1.91-bookworm` and run as uid 1000 in `node:24-bookworm-slim`:

| Container option | netns | Landlock | seccomp |
| --- | --- | --- | --- |
| default (`no-new-privileges:true`) | refused (Docker's seccomp blocks `unshare`) | yes | yes |
| `security_opt: [seccomp=unconfined]` | yes | yes | yes |

- Give the **funrun** container `security_opt: ["seccomp=unconfined",
  "no-new-privileges:true"]`. The container only runs our orchestrator; each
  sandbox installs its own, much stricter filter before running guest code.
  (A custom Docker profile = default + `unshare`/`clone` with
  `CLONE_NEWUSER|CLONE_NEWNET` also works, at the cost of maintaining it.)
- On an Ubuntu host with `kernel.apparmor_restrict_unprivileged_userns=1`,
  the AppArmor profile `deploy/apparmor/funrun` (docker-default plus
  `userns`), loaded on the host and named with `apparmor=funrun`;
  `user.max_user_namespaces` must be > 0. The profile parses with AppArmor
  5.0.2 (Ubuntu 26.04); not run here (no AppArmor on this host).
- Mount the THP2 volume read-only in the funrun container.
- Run `funrun-sandbox --probe --history-dir /thp2` once in the container:
  every check must say "permission denied" except `read_history`.
- Start sandboxes with `--netns required` in production. `best-effort` keeps
  running without the namespace (seccomp still refuses every socket) and
  reports `netns_error`.
- No privilege is needed for Landlock, seccomp or rlimits. The orchestrator
  starts each account process as its own uid (`CAP_SETUID/CAP_SETGID`, plus
  `CAP_KILL` to stop it) and in its own memory cgroup: see
  `crates/funrun/src/isolation.rs` and `deploy/funrun.compose.yml`.
- Memory: leave `--address-space` unset (V8 reserves large virtual ranges)
  and enforce `AccountLimits::sandbox_rss_bytes` in the orchestrator, from
  `/proc/<pid>/status` (`VmRSS`, readable although the sandbox is not
  dumpable) or a cgroup v2 `memory.max` per sandbox. The sandbox keeps
  under it itself (`src/headroom.rs`, `FUNRUN_SANDBOX_TRIM_PERCENT`,
  `FUNRUN_SANDBOX_SHED_PERCENT`); the kill stays the last resort. Its
  `/proc/self/statm` is opened before Landlock (`read_own_memory` in the
  probe).

## Measures

### Memory headroom

`examples/headroom_bench.rs`, release binary, this machine under load from
other jobs (medians of 5 runs; 2026-11-12):

- One cleanup (`low_memory_notification`, the context gone, as between
  executions) of an isolate that held 50 / 150 / 250 MiB: 8.6 / 50 / 94 ms
  of CPU, resident memory 108 → 17, 213 → 19, 371 → 28 MiB. A squeeze
  (critical memory pressure, the data still live, as during an execution):
  67 / 136 / 230 ms, giving back the garbage only (109 → 63, 213 → 154,
  371 → 253 MiB).
- Dropping and recreating an isolate gives back almost nothing (a 150 MiB
  isolate: 154 → 150 MiB after the drop; V8 keeps the pages of a disposed
  isolate in the process): a cleanup, not a recycle. `--no-memory-pool`
  changed nothing measurable (3 runs).
- 8 busy workers, cap 2 GiB, 20 s, `steady` mix (each execution keeps
  ~60–170 MiB alive, then makes garbage): resident memory median 1654 →
  1557 MiB, p95 1731 → 1668, max 1768 → 1694, no failure, throughput and
  `cpu_ms` within the noise (2.0 → 2.2 executions/s, 1032 → 994 ms).
  `spiky` mix (one large execution in 8): median 1418 MiB both ways (never
  above 75 %: nothing done); with `FUNRUN_SANDBOX_TRIM_PERCENT=50`, 1310 MiB
  and `cpu_ms` 355 → 413 (likely the next execution paying the page faults
  of the pages given back; the noise here is about ±30 ms).
- `tests/memory_headroom.rs`: eight executions growing to 128 MiB each, the
  cap between seven and eight of them: without the headroom the process
  goes over its cap (the orchestrator kills it, all eight fail); with it one
  fails with `memory_limit`, seven succeed, the process stays under.

### walletBacktest

`examples/zyrk_bench.rs` + `bench/` (walletBacktest of zyrk, one wallet over 7
days, 3,000 + 18,327 trades, 213 hourly batches, 3.4 MB of columns), release
binary with full isolation, this machine (12 threads):

| What | Result |
| --- | --- |
| process start → `Ready` (isolation included) | 20–25 ms |
| `Load` (compile, validate, code cache; 26 KB bundle) | 3.5 ms |
| context start (`noop`: new context + bootstrap + bundle evaluation), inside / end to end | 0.46 ms / 0.51 ms (first: 2.1 ms) |
| walletBacktest, end to end, median of 5 | **149–164 ms** (first run 169–185 ms) |
| of which reads + typed arrays → objects | 16–22 ms |
| result | identical to the QuickJS and V8 references (18,331 events, 60 signals, 50 trades, same PnL) |
| peak live heap | 34 MB |
| process RSS: idle / after 1 run / 8 runs at once | 14 MB / 106 MB / 423 MB |
| 8 backtests at once (one per worker) | 404 ms wall in total |

To reproduce:

```sh
node crates/funrun-sandbox/bench/build.mjs ~/.t3/projects/zyrk /tmp/zyrk-perf/bench/sandbox-bundle.js
cargo build --release -p funrun-sandbox --bins --examples
target/release/examples/zyrk_bench /tmp/zyrk-perf/data/pages.json /tmp/zyrk-perf/bench/sandbox-bundle.js 5
```

## Risks left

- **V8 bugs** are the main risk of running public code: a JIT bug gives code
  execution in the sandbox process. The layers above then limit it to this
  account's own executions and data, reading THP2 (public data), and talking
  to the orchestrator over its socket. The orchestrator must treat every
  frame as untrusted (validate, scope to the account) and must not trust
  `Usage` for hard budgets (measure the process CPU itself). Mitigations:
  keep rusty_v8 on the latest V8 patch; later, build V8 with its heap
  sandbox (`v8_enable_sandbox`, source build) if the cost is accepted.
- **Uids are per live process**, not fixed per account forever: the
  orchestrator leases one uid of its range per running sandbox (two live
  sandboxes never share one).
- **No network namespace under Docker's default seccomp**: sockets are still
  refused by our seccomp, but the deployment should grant `unshare`.
- **Memory**: a single native allocation that V8 cannot interrupt (a huge
  `JSON.parse`) can overshoot the heap limit by up to 50% before
  termination; V8 aborts the whole process on a true OOM (the orchestrator
  sees the end of stream: `Infrastructure`, retried). RSS must be capped
  outside.
- **SQLite in WAL mode** (evaluated by the columns thread) needs write
  access to `-shm` for readers: incompatible with read-only Landlock unless
  the index is opened `immutable` or a read-only WAL setup is used.
