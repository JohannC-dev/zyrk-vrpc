#!/bin/bash
set -e
W=/home/johann/wrc-data/work; S=$W/thp2; R=$W/results; N=$W/new-bin
read _ A B < $R/window.txt
# Index v0 -> v1, as the collector does at start (migrate_index).
[ "$(sqlite3 $S/index.sqlite "PRAGMA user_version")" = 1 ] || sqlite3 $S/index.sqlite "BEGIN IMMEDIATE; ALTER TABLE hours ADD COLUMN blocks_file TEXT NOT NULL DEFAULT 'blocks.t2'; PRAGMA user_version=1; COMMIT;"
rm -f $S/hours/*/wallets.t2
python3 -I $W/timed.py $N/history2 build-wallet-files $S --workers 1 > $R/build1.json 2> $R/build1.err
rm -f $S/hours/*/wallets.t2
python3 -I $W/timed.py $N/history2 build-wallet-files $S --workers 4 > $R/build4.json 2> $R/build4.err
du -cb $S/hours/*/wallets.t2 | tail -1 > $R/wallets_bytes.txt
du -cb $S/hours/*/blocks.t2 | tail -1 > $R/blocks_bytes.txt
$W/eq.sh $N new
$N/wallet_cost $S $A $B 5 wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m token:oCZHH8HnEBCPipEGdEcP3f45pQAaM7nh7P6EkRPpump token:J3vJZTTKMvsCuYuCWhZwXKBKuuH8UXy6eyoZpe7SK1QX token:5YVdDEtMzzVXtHZ2jNn5ckBzH6moEG9UmoT7MqbXpump token:ifw4qWE2zNNXRxnXEP7j95mEBTweptz12aYs6XSpump > $R/cost_new.jsonl 2> $R/cost_new.err
$N/wallet_cost_profile $S $A $B 3 wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m > $R/cost_new_profile.jsonl 2>&1
$W/http_times.sh $N new
echo done
