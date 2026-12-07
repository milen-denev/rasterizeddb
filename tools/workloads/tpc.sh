#!/usr/bin/env bash
# TPC-C and TPC-H through go-tpc, on a server servers.sh started.
#
#   tpc.sh rdb|pg tpcc [warehouses] [seconds] [threads...]
#       loads (once), runs each thread count, then go-tpc's consistency checks
#   tpc.sh rdb|pg tpch [scale] [timeout_s]
#       loads (once), runs the 22 queries one after another, once, each
#       stopped after timeout_s (default 300). go-tpc's own --check is not
#       used: its expected answers are TiDB's (CHAR padding, date formats,
#       other substitution parameters) and it fails PostgreSQL's correct ones.
#       Compare the two servers' answers instead (docs/performance.md).
#
# GO_TPC names the go-tpc binary (default: go-tpc on PATH).
set -euo pipefail
. "$(dirname "$0")/common.sh"
which=$1; bench=$2
read -r port user <<<"$(target_conn "$which")"
GO_TPC=${GO_TPC:-go-tpc}
go_tpc() { taskset -c "$CLIENT_CPUS" "$GO_TPC" "$@" -d postgres -H 127.0.0.1 -P "$port" -U "$user" --conn-params sslmode=disable; }
ensure_db() { sql "$which" "SELECT 1 FROM pg_database WHERE datname = '$1'" | grep -q 1 || sql "$which" "CREATE DATABASE $1"; }

case $bench in
tpcc)
  wh=${3:-10}; secs=${4:-60}; shift $(( $# < 4 ? $# : 4 ))
  threads=("$@"); [ ${#threads[@]} -eq 0 ] && threads=(1 8 32)
  db=tpcc_$wh
  if ! sql "$which" "SELECT 1 FROM pg_database WHERE datname = '$db'" | grep -q 1; then
    sql "$which" "CREATE DATABASE $db"
    t0=$(date +%s)
    go_tpc tpcc prepare -D "$db" --warehouses "$wh" -T 8 --no-check >/dev/null 2>&1 || go_tpc tpcc prepare -D "$db" --warehouses "$wh" -T 8 --no-check
    echo "loaded $wh warehouses in $(( $(date +%s) - t0 )) s"
  fi
  printf "%-4s %8s %10s %12s %12s %10s\n" target threads tpmC new_order_p50 new_order_p99 errors
  for t in "${threads[@]}"; do
    out=$(go_tpc tpcc run -D "$db" --warehouses "$wh" -T "$t" --time "${secs}s" --interval 1000s 2>&1 || true)
    tpmc=$(sed -n 's/^tpmC: \([0-9.]*\).*/\1/p' <<<"$out")
    no=$(grep '^\[Summary\] NEW_ORDER ' <<<"$out" || true)
    p50=$(sed -n 's/.*50th(ms): \([0-9.]*\).*/\1/p' <<<"$no"); p99=$(sed -n 's/.*99th(ms): \([0-9.]*\), 99.9th.*/\1/p' <<<"$no")
    errs=$(grep -c '_ERR' <<<"$out" || true)
    printf "%-4s %8s %10s %12s %12s %10s\n" "$which" "$t" "${tpmc:-ERR}" "${p50:--}" "${p99:--}" "$errs"
    [ -z "$tpmc" ] && tail -5 <<<"$out" >&2
  done
  echo "consistency checks:"
  go_tpc tpcc check -D "$db" --warehouses "$wh" -T 4 2>&1 | grep -E "failed|Finished" || true
  ;;
tpch)
  sf=${3:-1}; db=tpch_$sf
  if ! sql "$which" "SELECT 1 FROM pg_database WHERE datname = '$db'" | grep -q 1; then
    sql "$which" "CREATE DATABASE $db"
    t0=$(date +%s)
    go_tpc tpch prepare -D "$db" --sf "$sf" -T 8 >/dev/null 2>&1
    [ "$which" = pg ] && sql pg "VACUUM ANALYZE" >/dev/null || true
    echo "loaded scale $sf in $(( $(date +%s) - t0 )) s"
  fi
  limit=$(( ${4:-300} * 1000 ))
  taskset -c "$CLIENT_CPUS" "$GO_TPC" tpch run -d postgres -H 127.0.0.1 -P "$port" -U "$user" \
    --conn-params "sslmode=disable&statement_timeout=$limit" -D "$db" --sf "$sf" --count 22 -T 1 \
    --interval 10000s --ignore-error 2>&1 | grep -E "^\[Summary\] Q|check|failed|rror" || true
  ;;
*) echo "usage: tpc.sh rdb|pg tpcc|tpch ..."; exit 2;;
esac
