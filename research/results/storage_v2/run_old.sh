#!/bin/bash
set -e
W=/home/johann/wrc-data/work; S=$W/thp2; R=$W/results
SINCE=$(( 491392 * 0 ))
H0=$(sqlite3 "file:$S/index.sqlite?mode=ro" "select min(hour) from hours"); H1=$(sqlite3 "file:$S/index.sqlite?mode=ro" "select max(hour)+1 from hours")
A=$((H0*3600000)); B=$((H1*3600000))
echo "window $A $B" > $R/window.txt
$W/old-bin/wallet_equality $S $W/wallets.txt > $R/eq_old.jsonl 2> $R/eq_old.err
$W/old-bin/wallet_cost $S $A $B 5 wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m auto-tokens > $R/cost_old.jsonl 2> $R/cost_old.err
/home/johann/wrc-data/work/http_times.sh /home/johann/wrc-data/work/old-bin old
echo done
