#!/bin/bash
# contention.sh OUT: latency of a small account's cold reads alone, then while
# 1 and 8 heavy readers (another account reading every token) run.
B=${B:-target/release/examples/read_budget_cost}
S=${S:-/home/johann/coldbench/store}
W="1793980800000 1794067200000"
OUT=$1
psi() { awk '{print $2}' /proc/pressure/cpu | head -1 | cut -d= -f2; }
iopsi() { awk '{print $2}' /proc/pressure/io | head -1 | cut -d= -f2; }
probe() { # label cores mode
  local before=$(psi) iob=$(iopsi)
  local line=$(COLD=1 taskset -c $2 $B $S $W $3)
  echo "{\"label\":\"$1\",\"cores\":\"$2\",\"psi_before\":$before,\"psi_after\":$(psi),\"io_psi_before\":$iob,\"io_psi_after\":$(iopsi),\"r\":$line}" >> $OUT
}
for heavy in 0 1 8; do
  pids=()
  for k in $(seq 1 $heavy); do
    ( while true; do SKIP=$(( (k-1) * 9600 )) LIMIT=9600 taskset -c 2-5 $B $S $W all >> ${OUT%.jsonl}-heavy-$heavy-$k.json; done ) &
    pids+=($!)
  done
  [ $heavy -gt 0 ] && sleep 8
  for i in 1 2 3 4 5; do
    probe "heavy$heavy-busiest-same" 2-5 busiest
    probe "heavy$heavy-small-same" 2-5 rank:1000
    probe "heavy$heavy-busiest-other" 0-1 busiest
    probe "heavy$heavy-small-other" 0-1 rank:1000
  done
  for p in "${pids[@]}"; do kill $p 2>/dev/null; done
  pkill -f "read_budget_cost $S $W all" 2>/dev/null
  wait
done
echo done > $OUT.done
