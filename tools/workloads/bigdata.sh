#!/usr/bin/env bash
# Data larger than the memory the server may use: YCSB rows loaded without a
# limit, the page cache dropped, then the server restarted under a memory cap
# (a cgroup for RasterizedDB, docker --memory for PostgreSQL) and read.
#
#   bigdata.sh rdb|pg [records] [cap] [seconds]
#
# The page cache is dropped with sudo when it needs no password, else the
# data directory's files are evicted one by one (common.sh `evict_cache`).
# RDB_ARGS="--index-storage snapshot" loads the indexes saved at shutdown
# rather than rebuilding them from the rows at the open.
set -uo pipefail
. "$(dirname "$0")/common.sh"
which=$1; records=${2:-10000000}; cap=${3:-2G}; secs=${4:-60}
read -r port user <<<"$(target_conn "$which")"
# SKIP_LOAD=1 reads the data the last run loaded, under this run's RDB_ARGS.
"$here/servers.sh" stop "$which" || exit 1
if [ -z "${SKIP_LOAD:-}" ]; then
  "$here/servers.sh" wipe "$which"
  "$here/servers.sh" start "$which" || exit 1
  "$here/ycsb.sh" "$which" load "$records"
  "$here/servers.sh" stop "$which" || exit 1
fi
[ "$which" = pg ] && docker rm -f rdbwl_pg18 >/dev/null
echo "on disk: $(data_size "$which")"
evict_cache "$which"
if [ "$which" = pg ]; then
  PG_SHARED_BUFFERS=512MB "$here/servers.sh" start pg --mem "$cap"
else
  "$here/servers.sh" start rdb --mem "$cap"
fi
"$here/ready.sh" "$which" || { echo "server did not come up under $cap"; exit 1; }
printf "%-4s %-14s %8s %12s %12s\n" target workload clients ops_per_s avg_lat_ms
for w in "read_uniform:-f $here/ycsb/read_uniform.sql" "read_zipfian:-f $here/ycsb/read.sql" \
         "B_95r_5u:-f $here/ycsb/read.sql@95 -f $here/ycsb/update.sql@5"; do
  name=${w%%:*}; files=${w#*:}
  # shellcheck disable=SC2086
  out=$(client pgbench -h "$WORK/sock" -p "$port" -U "$user" -n -M prepared -D records="$records" \
    $files -c 16 -j 8 -T "$secs" postgres 2>&1) || true
  tps=$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' <<<"$out"); lat=$(sed -n 's/^latency average = \([0-9.]*\) ms/\1/p' <<<"$out")
  printf "%-4s %-14s %8s %12s %12s\n" "$which" "$name" 16 "${tps:-ERR}" "${lat:--}"
  [ -z "$tps" ] && tail -3 <<<"$out" >&2
done
if [ "$which" = rdb ]; then
  pid=$(cat "$WORK/rdb.pid"); cg=$(cut -d: -f3 "/proc/$pid/cgroup" 2>/dev/null)
  echo "server alive: $(kill -0 "$pid" 2>/dev/null && echo yes || echo no); cgroup memory.peak: $(cat /sys/fs/cgroup$cg/memory.peak 2>/dev/null)"
else
  echo "server alive: $(docker inspect -f '{{.State.Running}} oom={{.State.OOMKilled}}' rdbwl_pg18)"
fi
"$here/servers.sh" stop "$which"
