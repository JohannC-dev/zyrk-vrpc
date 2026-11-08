# walletBacktest benchmark

Measures the same guest workload three ways:

| Variant             | What it stands for                                               |
| ------------------- | ---------------------------------------------------------------- |
| QuickJS + JSON (v1) | the removed v1 runtime: JSON pages + zod, in QuickJS             |
| V8 + JSON (0.1 API) | the 0.1 data path on V8                                          |
| V8 + columns (0.2)  | an SDK 0.2 program reading `HourBatch` columns hour by hour (v2) |

The workload is `walletBacktest`: one wallet over 7 days, its buys (3 000 at
most) and the first 1 000 trades of each of its first 60 tokens. The program
dedupes, sorts in provider order, normalizes, triages and replays copies.

## The engine is a stand-in

`engine.ts` is a **minimal, embedded replacement** for zyrk's research engine
(`analyzeHistory` and `runBacktest` in the zyrk repo), so the benchmark does
not depend on that repo. It does the same kind of work (sorting, pairing buys
and sells, scanning the market between them, a single-pass replay) without
zyrk's rules. Consequences:

- **decode** times are comparable with `docs/FUNRUN_V2.md` (same data, same
  parsing);
- **compute** times are lower than with zyrk's engine, and the result is not
  zyrk's result. It is not a strategy, only CPU work.

## Running

```sh
cd funrun/bench
npm install            # quickjs-emscripten is optional: without it, QuickJS is skipped
TH_API_URL=https://… TH_API_KEY=thk_… npm run capture   # read-only, public API
npm run bench          # = node run.mjs 3
```

`capture.mjs [wallet] [untilMs]` writes `data/pages.json` (≈ 29 MB, not
committed). Defaults are the wallet and window of the measurement in
`docs/FUNRUN_V2.md`.

`run.mjs` builds the hour batches **outside** the timed part (they stand in
for the Rust reader, `crates/history-columns`, measured on its own), then
times the guest in a fresh `node:vm` context (V8) or a QuickJS runtime. It
fails if the variants disagree on the result.

## Reference run (2026-11-08, this machine, Node 26)

```
{"bundleKb":449,"jsonMb":28.8,"columnsMb":2.9,"walletTrades":3000,"marketTrades":18327,"hourBatches":152}
variant                     decodeMs  computeMs  totalMs  loadMs
V8 + columns (0.2)                 6         29       40       5
V8 + JSON (0.1 API)              201         29      226       6
QuickJS + JSON (v1 today)       1041        262     1303      71
Same result in every variant: {"events":18331,"signals":60,"trades":58,"realizedPnl":-0.548939614,"eligible":true}
```

`columnsMb` counts every column of every batch (all 24 fields); the 2.1 MB of
the design doc counted only the fields the old bench used. Neither includes
the per-execution cost of v1 (new Node process, QuickJS load: ≈ 0.5 s).

## Through the real service

`service.mjs` runs the same workload end to end on funrun v2: the
orchestrator (`crates/funrun`, HTTP API, scheduler) starts the real
`funrun-sandbox` process with its OS isolation, the program is built with the
SDK 0.2 build and deployed over HTTP, and each run is timed from
`POST …/invoke` to the result read back with `GET /v1/executions/{id}`
(polled every 2 ms). History comes from the captured pages turned into columns
(`zyrk_bench --write-fixture`): the captured data is not a THP2 store.

```sh
cargo build --release -p funrun-sandbox --bins --examples
cargo build --release -p funrun --examples
(cd ../sdk && npm ci && npm run build)
npm ci --ignore-scripts --omit=optional
node service.mjs 5
```

Reference run (2026-11-08, this machine, release build, full isolation):

```
{"bundleKb":449,"rows":21327,"deployMs":54,"httpMedianMs":50,"httpMinMs":42,
 "programMedianMs":43,"cpuMedianMs":44,"eightAtOnceMs":155,"sandboxRssMb":385,
 "result":{"eligible":true,"events":18331,"realizedPnl":-0.548939614,"signals":60,"trades":58}}
```

- **50 ms** per backtest, request to result, of which 43 ms inside the
  program (decode + compute); v1 took ≈ 1.3 s of guest work plus ≈ 0.5 s of
  process start per execution.
- 8 backtests at once (one per worker of the account process): 155 ms in all.
- Same result as every variant above.
