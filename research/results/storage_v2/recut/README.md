# Re-cut of existing hours to 2,048 rows (2026-11-09)

Summarised in `docs/WALLET_READ_COST.md` § 9.7. Same 24 real hours.

| File | What |
| --- | --- |
| `cost_oldprod.jsonl` | research-branch `wallet_cost` (`64ae491`) on a v0 index with a complete `wallet_days` and no `wallet_trades`: the block scan prod does for 10–24 October |
| `cost_before_cut.jsonl`, `cost_after_cut.jsonl` | `wallet_cost` with `wallets.t2`, blocks of 8,192 then 2,048 rows |
| `upgrade.json`, `upgrade_log.jsonl` | `history2 upgrade-hours --workers 2`: totals (last line: wall, CPU, RSS) and per hour |
| `blocks_*_cut.txt` | block rows, blocks above 2,048, max rows; bytes |
| `equality_after_cut.jsonl` | `wallet_equality` after the cut: identical to `../equality_before.jsonl` |
| `wallet_days_from_wallet_files.rs.txt` | the helper that wrote the complete v0 `wallet_days` |
