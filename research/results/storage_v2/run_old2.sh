#!/bin/bash
set -e
W=/home/johann/wrc-data/work; S=$W/thp2; R=$W/results
read _ A B < $R/window.txt
$W/old-bin/wallet_cost $S $A $B 5 wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m auto-tokens > $R/cost_old.jsonl 2> $R/cost_old.err
$W/http_times.sh $W/old-bin old
