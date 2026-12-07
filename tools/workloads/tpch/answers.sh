#!/usr/bin/env bash
# Each TPC-H query once on one server (after tpc.sh loaded it), answers to
# OUT/qN.out and milliseconds to OUT/times. Compare two servers' OUT
# directories with compare.py.
#
#   answers.sh rdb|pg QUERY_DIR OUT [timeout_s]
set -uo pipefail
. "$(dirname "$0")/../common.sh"
which=$1; queries=$(cd "$2" && pwd); out=$3; limit=${4:-300}
read -r port user <<<"$(target_conn "$which")"
mkdir -p "$out"; out=$(cd "$out" && pwd); : > "$out/times"
for n in $(seq 1 22); do
  t0=$(date +%s%N)
  docker run --rm -i --network none --user "$(id -u):$(id -g)" -v "$WORK:$WORK" -v "$queries:$queries" \
    -e PGOPTIONS="-c statement_timeout=${limit}s" "$PG_IMAGE" \
    psql -h "$WORK/sock" -p "$port" -U "$user" -d tpch_1 -XAtq -F '|' -f "$queries/q$n.sql" > "$out/q$n.out" 2>&1
  echo "q$n $(( ($(date +%s%N) - t0) / 1000000 ))" >> "$out/times"
done
