#!/usr/bin/env bash
# Reproduce the numbers in README: TPC-C-like at 3 and 5 nodes, and
# recovery after kill -9 of one node. Results land in results/.
#   scripts/run_benchmarks.sh [WAREHOUSES] [DURATION]
set -euo pipefail
cd "$(dirname "$0")/.."
W=${1:-16}; D=${2:-60s}
BIN=${BIN:-./bin}
mkdir -p results "$BIN"
go build -o "$BIN/distsql" ./cmd/distsql
go build -o "$BIN/bench" ./cmd/bench
export BIN
for n in 3 5; do
  echo "== $n nodes"
  bash scripts/bench.sh "$n" "$W" "$W" "$D" "results/tpcc-${n}n.json" | tee "results/tpcc-${n}n.txt"
done
echo "== recovery: 5 nodes, kill -9 node 5 at 20s"
KILL_AT=20s bash scripts/bench.sh 5 "$W" "$W" "$D" results/recovery-5n.json | tee results/recovery-5n.txt
