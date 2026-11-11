#!/bin/bash
set -e
W=/home/johann/wrc-data/work2; B=$W/bin
H0=$(sqlite3 "file:$W/v1/index.sqlite?mode=ro" "select min(hour) from hours"); H1=$(sqlite3 "file:$W/v1/index.sqlite?mode=ro" "select max(hour)+1 from hours")
A=$((H0*3600000)); Z=$((H1*3600000))
WL="wallet:5nG1HzdepLgtRnf7ViW1fdT7RQ4FnvmF1UqmsqRS6j5m wallet:GufTyPAEPaTyEgxWaH94d9u93KkiMyvcynrNaURAgXsZ wallet:FV8TeupQPKJXFmwKYbEPR3hCCoD6c2fcQJj6rK7cf7Fd wallet:6Jr68r7PgSBCnEQmd8shejeJCD9vkPSSJNCPrj1zmZkK wallet:7YdCMJX7d1Hj9WoXEaJCEsYzCE7ftKCMTx1jZTGoBroW wallet:Cn795ctnyTjy6H6pKXY6zdanMnYi2QjeURcYzKRUwvot wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq token:oCZHH8HnEBCPipEGdEcP3f45pQAaM7nh7P6EkRPpump token:J3vJZTTKMvsCuYuCWhZwXKBKuuH8UXy6eyoZpe7SK1QX"
$W/eq.sh $W/v1 before
python3 -I $W/timed.py $B/history2 upgrade-hours $W/v1 --workers 2 > $W/upgrade.json 2> $W/upgrade.err
sqlite3 "file:$W/v1/index.sqlite?mode=ro" "select count(*), sum(rows>2048), max(rows) from blocks; select sum(data_bytes) from hours" > $W/blocks_after_cut.txt
du -cb $W/v1/hours/*/wallets.t2 | tail -1 >> $W/blocks_after_cut.txt
$B/wallet_cost $W/v1 $A $Z 5 $WL > $W/cost_after_cut.jsonl 2>/dev/null
$W/eq.sh $W/v1 after
echo done
