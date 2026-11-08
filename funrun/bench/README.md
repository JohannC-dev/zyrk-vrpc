# walletBacktest benchmark

Measures the same guest workload three ways:

| Variant                   | What it stands for                                               |
| ------------------------- | ---------------------------------------------------------------- |
| QuickJS + JSON (v1 today) | `functions-runtime/`: JSON pages + zod, in QuickJS               |
| V8 + JSON (0.1 API)       | the 0.1 data path on V8                                          |
| V8 + columns (0.2)        | an SDK 0.2 program reading `HourBatch` columns hour by hour (v2) |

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
