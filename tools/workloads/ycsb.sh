#!/usr/bin/env bash
# YCSB core workloads through pgbench, on a server servers.sh started.
#
#   ycsb.sh rdb|pg load  [records]
#   ycsb.sh rdb|pg run   [records] [seconds] [clients...]
#
# Rows are YCSB's: a BIGINT key and ten 100-byte text fields (about 1 KB).
# Keys are drawn Zipfian (pgbench's random_zipfian, s = 1.01; YCSB's default
# constant is 0.99, which pgbench no longer offers).
#   A  50% read, 50% update          (update heavy)
#   B  95% read,  5% update          (read mostly)
#   C 100% read                      (read only)
#   E  95% scan (1-100 rows), 5% insert
#   F  50% read, 50% read-modify-write in one transaction
# Workload D (read latest) is left out: pgbench cannot draw from a
# distribution that follows the newest inserts.
set -euo pipefail
. "$(dirname "$0")/common.sh"
which=$1; mode=$2; records=${3:-1000000}
read -r port user <<<"$(target_conn "$which")"
psql_() { client psql -h "$WORK/sock" -p "$port" -U "$user" -d postgres -XAtq -v ON_ERROR_STOP=1 "$@"; }

if [ "$mode" = load ]; then
  psql_ -f "$here/ycsb/schema.sql"
  chunk=50000
  t0=$(date +%s%N)
  for ((lo = 0; lo < records; lo += chunk)); do
    hi=$(( lo + chunk < records ? lo + chunk : records ))
    psql_ -c "INSERT INTO usertable SELECT g, lpad(g::text, 100, 'a'), lpad(g::text, 100, 'b'), lpad(g::text, 100, 'c'), lpad(g::text, 100, 'd'), lpad(g::text, 100, 'e'), lpad(g::text, 100, 'f'), lpad(g::text, 100, 'g'), lpad(g::text, 100, 'h'), lpad(g::text, 100, 'i'), lpad(g::text, 100, 'j') FROM generate_series($lo, $((hi - 1))) AS g"
  done
  [ "$which" = pg ] && psql_ -c "VACUUM ANALYZE usertable"
  t1=$(date +%s%N)
  echo "loaded $records rows in $(( (t1 - t0) / 1000000 )) ms ($(( records * 1000000000 / (t1 - t0) )) rows/s)"
  exit 0
fi

secs=${4:-30}; shift $(( $# < 4 ? $# : 4 ))
clients=("$@"); [ ${#clients[@]} -eq 0 ] && clients=(1 16 64)
declare -A mix=(
  [A]="-f $here/ycsb/read.sql@50 -f $here/ycsb/update.sql@50"
  [B]="-f $here/ycsb/read.sql@95 -f $here/ycsb/update.sql@5"
  [C]="-f $here/ycsb/read.sql"
  [E]="-f $here/ycsb/scan.sql@95 -f $here/ycsb/insert.sql@5"
  [F]="-f $here/ycsb/read.sql@50 -f $here/ycsb/rmw.sql@50"
)
printf "%-4s %-8s %8s %12s %12s %8s\n" target workload clients ops_per_s avg_lat_ms failed
for w in A B C E F; do
  for c in "${clients[@]}"; do
    # shellcheck disable=SC2086
    out=$(client pgbench -h "$WORK/sock" -p $port -U $user -n -M prepared \
      -D records="$records" ${mix[$w]} -c "$c" -j $(( c < 8 ? c : 8 )) -T "$secs" postgres 2>&1) || true
    tps=$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' <<<"$out")
    lat=$(sed -n 's/^latency average = \([0-9.]*\) ms/\1/p' <<<"$out")
    failed=$(sed -n 's/^number of failed transactions: \([0-9]*\).*/\1/p' <<<"$out")
    printf "%-4s %-8s %8s %12s %12s %8s\n" "$which" "$w" "$c" "${tps:-ERR}" "${lat:--}" "${failed:--}"
    [ -z "$tps" ] && echo "$out" | tail -5 >&2
  done
done
