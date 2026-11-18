#!/bin/bash
# series.sh OUT: 5 runs each of busiest warm/cold, all warm/cold, pinned to 6-9.
B=${B:-target/release/examples/read_budget_cost}
S=${S:-/home/johann/coldbench/store}
W="1793980800000 1794067200000"
OUT=$1
psi() { awk '{print $2}' /proc/pressure/cpu | head -1 | cut -d= -f2; }
iopsi() { awk '{print $2}' /proc/pressure/io | head -1 | cut -d= -f2; }
run() { # label env... mode
  local label=$1; shift
  local before=$(psi) iob=$(iopsi)
  local line=$(env "$@" taskset -c 6-9 $B $S $W ${MODE})
  echo "{\"label\":\"$label\",\"psi_before\":$before,\"psi_after\":$(psi),\"io_psi_before\":$iob,\"io_psi_after\":$(iopsi),\"r\":$line}" >> $OUT
}
for i in 1 2 3 4 5; do
  MODE=busiest run busiest-warm X=1
  MODE=busiest run busiest-cold COLD=1
  MODE=busiest run busiest-market-cold COLD=1 MARKET=1
done
for i in 1 2 3 4 5; do
  MODE=all run all-cold COLD=1
  MODE=all run all-warm X=1
done
echo done >> $OUT.done
