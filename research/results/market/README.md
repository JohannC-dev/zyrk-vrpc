# Market columns: raw measurements (2026-11-10)

Real rows of `/home/johann/wrc-data/thp2` (24 hours, 2026-11-06-16 to 2026-11-07-15).

| File | What |
| --- | --- |
| `census24.txt` | per hour: row kinds, creates with/without breakdown, create trader/creatorFee vs txSigner |
| `chain_fees_h04.txt` | `an.py` on hour 2026-11-07-04 (812 567 rows): reserve chaining (after/before), break causes, quote delta / quoteAmount, implied fee vs poolFeeRate, txSigner vs trader, priorityFee |
| `an.py`, `an2.py` | the scripts (`an2.py`: chaining per pool kind, same-slot reorder test, custom-pool mismatch / amount) |

Read cost (`examples/market_cost.rs`, best of 3, 24 h): busiest token (288 124 rows) 1 017 → 1 341 ms with `with_market`; 4 978 rows 14.7 → 19.7 ms; 211 rows 2.2 → 2.8 ms. Plain reads unchanged (the fields are not projected).
Storage: `wallets.t2` 692 → ≈ 881 MB per 24 h (zstd 19, cut blocks): +16.9 GB at 90 days.
