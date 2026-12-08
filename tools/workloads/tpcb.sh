#!/usr/bin/env bash
# pgbench's built-in TPC-B-like transaction (three UPDATEs, a SELECT and an
# INSERT in one transaction, on rows chosen at random), on a server
# servers.sh started: concurrent read-write transactions.
#
#   tpcb.sh rdb|pg [scale] [seconds] [clients...]
#
# A transaction that fails (a serialization failure or a deadlock) is retried
# up to 10 times (--max-tries); "failed" counts the ones that still failed.
set -euo pipefail
. "$(dirname "$0")/common.sh"
which=$1; scale=${2:-10}; secs=${3:-30}; shift $(( $# < 3 ? $# : 3 ))
clients=("$@"); [ ${#clients[@]} -eq 0 ] && clients=(1 8 32 64)
read -r port user <<<"$(target_conn "$which")"
client pgbench -h "$WORK/sock" -p "$port" -U "$user" -i -s "$scale" -q postgres >/dev/null 2>&1
printf "%-4s %8s %12s %12s %10s %10s\n" target clients tps avg_lat_ms failed retried
for c in "${clients[@]}"; do
  out=$(client pgbench -h "$WORK/sock" -p "$port" -U "$user" -n -M prepared --max-tries 10 \
    -c "$c" -j $(( c < 8 ? c : 8 )) -T "$secs" postgres 2>&1) || true
  tps=$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' <<<"$out")
  lat=$(sed -n 's/^latency average = \([0-9.]*\) ms/\1/p' <<<"$out")
  failed=$(sed -n 's/^number of failed transactions: \([0-9]*\).*/\1/p' <<<"$out")
  retried=$(sed -n 's/^number of transactions retried: \([0-9]*\).*/\1/p' <<<"$out")
  printf "%-4s %8s %12s %12s %10s %10s\n" "$which" "$c" "${tps:-ERR}" "${lat:--}" "${failed:--}" "${retried:-0}"
  [ -z "$tps" ] && tail -5 <<<"$out" >&2
done
