#!/bin/bash
# Production-sized index of version 0 for the benches: the reference index
# (19.2 M keys, 24 real hours, wallet tables) plus token_days of 28 more days,
# copied from a real day (valid curves), to reach ~2.3 M rows as in production.
set -e
W=/home/johann/wrc-data/work
rm -rf $W/bench_v0; mkdir -p $W/bench_v0/live
cp $W/index_v0_ref.sqlite $W/bench_v0/index.sqlite
echo '{"format":"THP2"}' > $W/bench_v0/report.json
ln -s $W/thp2/hours $W/bench_v0/hours
sqlite3 $W/bench_v0/index.sqlite <<SQL
PRAGMA cache_size=-1000000;
BEGIN;
WITH RECURSIVE k(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM k WHERE i<28)
INSERT INTO token_days SELECT mint, 20763-i, blocks, curves FROM token_days, k WHERE day=20763;
COMMIT;
SELECT count(*), count(distinct day) FROM token_days;
SQL
ls -l $W/bench_v0/index.sqlite
