# THP2 storage v2: raw results (2026-11-09)

Summarised in `docs/WALLET_READ_COST.md` § 9. Store: the 24 real hours of
`/home/johann/wrc-data/thp2`, hard-linked into a work store whose index got
every key of `addrs.bin` (`fill_keys.py`), a complete `wallet_trades`
(old `history2 index-wallet-trades`) and `wallet_days` (`fill_wallet_days.py`),
so that the old binary is a valid reference for any wallet.

| File | What |
| --- | --- |
| `wallets.txt` | the 29 wallets of the equality bench (`pick_wallets.py`) |
| `equality_before.jsonl`, `equality_after.jsonl` | `wallet_equality` digests, old binary then new: identical |
| `wallet_cost_*.jsonl` | `wallet_cost` best-of runs; `after_recompress` predates the one-shot zstd decode (5nG 150 ms there, 135 ms after the fix) |
| `http_times_*.txt` | full HTTP pagination of `haqq…` and `5nG…`, 3 passes |
| `build_wallet_files_*.txt` | `history2 build-wallet-files` per hour and totals |
| `drop_and_recompress.txt` | `drop-wallet-tables` and `recompress` on the work store, sizes |
| `write_bench.jsonl` | `bench_seal_append_and_prune_on_a_production_sized_index`, with `THP2_DEBUG_COMMIT` |
| `readers_during_upgrade_and_drop.txt` | a reader polling the index during the v0 → v1 upgrade, then during `drop-wallet-tables` |
| `*.sh`, `*.py` | the scripts that produced them (paths of the development machine) |
