#!/bin/bash
# usage: eq.sh BIN_DIR TAG  — wallet_equality over wallets.txt, 4 processes
W=/home/johann/wrc-data/work; R=$W/results
split -n l/4 -d $W/wallets.txt $W/wl.
for i in 0 1 2 3; do $1/wallet_equality $W/thp2 $W/wl.0$i > $R/eq_$2.$i 2> $R/eq_$2.$i.err & done
wait
cat $R/eq_$2.0 $R/eq_$2.1 $R/eq_$2.2 $R/eq_$2.3 > $R/eq_$2.jsonl
cat $R/eq_$2.*.err
