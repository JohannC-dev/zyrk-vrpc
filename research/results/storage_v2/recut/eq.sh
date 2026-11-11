#!/bin/bash
# eq.sh STORE TAG: wallet_equality over wallets.txt in 4 processes
W=/home/johann/wrc-data/work2
split -n l/4 -d $W/wallets.txt $W/wl.
for i in 0 1 2 3; do $W/bin/wallet_equality $1 $W/wl.0$i > $W/eq_$2.$i 2> $W/eq_$2.$i.err & done
wait
cat $W/eq_$2.0 $W/eq_$2.1 $W/eq_$2.2 $W/eq_$2.3 > $W/eq_$2.jsonl
