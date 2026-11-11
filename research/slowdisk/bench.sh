#!/usr/bin/env bash
# Cold reads of 1, 3 and 7 concurrent guests under the slow-disk shim.
#
#   research/slowdisk/bench.sh BIN_DIR OUT_FILE [DELAY_US]
#
# BIN_DIR holds `concurrent_cost` (built from crates/history-columns/examples).
# Before each run the store's files are dropped from the page cache
# (POSIX_FADV_DONTNEED, coldbench/scripts/evict.py; the store is only read).
set -euo pipefail
BIN=$1
OUT=$2
DELAY=${3:-0}
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
SO=$ROOT/target/slowdisk.so
[ -f "$SO" ] || cc -O2 -shared -fPIC -o "$SO" "$HERE/slowdisk.c" -lpthread
STORE=${STORE:-/home/johann/coldbench/store}
EVICT=/home/johann/coldbench/scripts/evict.py
S=1793980800000
U=1794067200000
SCOPES=(
  token:oCZHH8HnEBCPipEGdEcP3f45pQAaM7nh7P6EkRPpump
  wallet:ARu4n5mFdZogZAravu7CcizaojWnS6oqka37gdLT5SZn
  token:J3vJZTTKMvsCuYuCWhZwXKBKuuH8UXy6eyoZpe7SK1QX
  wallet:haqq6qnVBCZt97amh9VUFZRFCkD6NJxoYifacCuqqqq
  token:F9Yz51QZpvS5fWdqgmt8wgEWHjg2E5YdwLvSjsrGpump
  wallet:FFWMnqjgZ23UdSh39wMGFgkNUjEv8Dwg7xYpJRqnAZQm
  token:DKSBXMtJaJQYsi8rFegxzZJZDXvK3JDai56YZ7CRpump
)
for n in ${READERS:-1 3 7}; do
  python3 -I "$EVICT" "$STORE"
  echo "== readers=$n delay_us=$DELAY" >>"$OUT"
  SLOWDISK_DELAY_US=$DELAY SLOWDISK_OUT=$OUT LD_PRELOAD=$SO \
    "$BIN/concurrent_cost" "$STORE" $S $U "${SCOPES[@]:0:$n}" >>"$OUT"
done
