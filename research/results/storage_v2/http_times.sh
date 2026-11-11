#!/bin/bash
# usage: http_times.sh BIN_DIR TAG
W=/home/johann/wrc-data/work; S=$W/thp2; R=$W/results
for w in haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq 5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m; do
  echo $w > $W/one.txt
  for i in 1 2 3; do echo "$w $($1/wallet_equality $S $W/one.txt 2>&1 >/dev/null)"; done
done > $R/times_$2.txt
