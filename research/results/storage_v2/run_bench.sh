#!/bin/bash
set -e
W=/home/johann/wrc-data/work
cd /home/johann/.t3/worktrees/token-history/t3-06267a4a
export PATH=/home/johann/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin:$PATH
: keep
THP2_DEBUG_COMMIT=1 THP2_BENCH_SOURCE=$W/thp2 THP2_BENCH_HOURS=2026-11-07-14,2026-11-07-15 THP2_BENCH_INDEX=$W/bench_v0/index.sqlite THP2_BENCH_DIR=$W/bench \
  cargo test --release --locked -p token-history --bin history2 bench_seal -- --ignored --nocapture > $W/results/bench.txt 2>&1
du -sh $W/bench/index.sqlite >> $W/results/bench.txt
: keep
echo done
