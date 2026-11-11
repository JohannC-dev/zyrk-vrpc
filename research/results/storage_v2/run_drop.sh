#!/bin/bash
set -e
W=/home/johann/wrc-data/work; S=$W/thp2; R=$W/results; N=$W/new-bin
mkdir -p $S/live
ls -l $S/index.sqlite > $R/drop_before.txt
sqlite3 "file:$S/index.sqlite?mode=ro" "select name, sum(pgsize) from dbstat group by name order by 2 desc limit 12" >> $R/drop_before.txt || true
python3 -I $W/timed.py $N/history2 drop-wallet-tables $S > $R/drop.json 2> $R/drop.err
ls -l $S/index.sqlite >> $R/drop.json
# recompression of the (old) hours, collector stopped
python3 -I $W/timed.py $N/history2 recompress $S > $R/recompress.json 2> $R/recompress.err
du -cb $S/hours/*/blocks-z19.t2 | tail -1 > $R/blocks_z19_bytes.txt
du -cb $S/hours/*/wallets.t2 | tail -1 > $R/wallets_z19_bytes.txt
read _ A B < $R/window.txt
$N/wallet_cost $S $A $B 5 wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m token:oCZHH8HnEBCPipEGdEcP3f45pQAaM7nh7P6EkRPpump token:J3vJZTTKMvsCuYuCWhZwXKBKuuH8UXy6eyoZpe7SK1QX token:5YVdDEtMzzVXtHZ2jNn5ckBzH6moEG9UmoT7MqbXpump token:ifw4qWE2zNNXRxnXEP7j95mEBTweptz12aYs6XSpump > $R/cost_z19.jsonl 2> $R/cost_z19.err
$W/eq.sh $N z19
echo done
