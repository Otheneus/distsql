#!/usr/bin/env bash
# Start an N-node local cluster (real processes), load the TPC-C-like
# dataset, run the workload, print results, stop the cluster.
#
#   scripts/bench.sh NODES WAREHOUSES CONNS DURATION [OUT.json]
#   scripts/bench.sh 3 4 32 60s results/tpcc-3n.json
#
# Env: BIN (binaries dir, default ./bin), RUN (data root, default /tmp/distsql-bench),
#      KILL_AT=20s  kill -9 the busiest leaseholder this long into the run (recovery test)
set -euo pipefail
N=${1:-3}; W=${2:-4}; C=${3:-32}; D=${4:-60s}; OUT=${5:-}
BIN=${BIN:-./bin}
RUN=${RUN:-/tmp/distsql-bench}
rm -rf "$RUN"; mkdir -p "$RUN"

peers=""; boot=""; urls=""
for i in $(seq 1 "$N"); do
  peers+="${peers:+,}$i=127.0.0.1:$((7000+i))"
  urls+="${urls:+,}postgres://root@127.0.0.1:$((26256+i))/defaultdb?sslmode=disable"
done
boot=$(seq -s, 1 $((N < 3 ? N : 3)))

pids=()
cleanup() { for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
for i in $(seq 1 "$N"); do
  b=""; [ "$i" -le 3 ] && b="-bootstrap $boot"
  "$BIN/distsql" -id "$i" -data "$RUN/n$i" -listen "127.0.0.1:$((7000+i))" \
    -sql "127.0.0.1:$((26256+i))" -peers "$peers" -pprof "127.0.0.1:$((6060+i))" $b >"$RUN/n$i.log" 2>&1 &
  pids+=($!)
done
sleep 3
"$BIN/bench" -urls "${urls%%,*}" -warehouses "$W" -load
sleep 2
if [ -n "${KILL_AT:-}" ]; then
  ( sleep "${KILL_AT%s}"
    # kill the node holding the most leases (the busiest leaseholder)
    best=1; bl=-1
    for i in $(seq 1 "$N"); do
      l=$(curl -s "http://127.0.0.1:$((6060+i))/debug/leases" | awk '{print $2}')
      echo "node $i replicas/leases: $(curl -s "http://127.0.0.1:$((6060+i))/debug/leases")"
      if [ "${l:-0}" -gt "$bl" ]; then bl=$l; best=$i; fi
    done
    echo "kill -9 node $best (leaseholder of $bl ranges) at $(date +%s.%N)"; kill -9 "${pids[$((best-1))]}" ) &
fi
args=(-urls "$urls" -warehouses "$W" -conns "$C" -duration "$D")
[ -n "$OUT" ] && args+=(-json "$OUT")
[ -n "${KILL_AT:-}" ] && args+=(-timeline "${OUT%.json}-timeline.csv")
"$BIN/bench" "${args[@]}"
