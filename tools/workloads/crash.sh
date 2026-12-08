#!/usr/bin/env bash
# Crash-recovery workload: TPC-B writes from many clients, the server killed
# with SIGKILL mid-run, then restarted.
#
#   crash.sh rdb|pg [scale] [clients] [run_seconds_before_kill] [rounds]
#
# Each round reports:
#   restart_ms   from starting the killed server again to its first answered query
#   acked        commits pgbench saw acknowledged before the kill
#   history      rows in pgbench_history after recovery (one per committed transaction)
#   lost         acknowledged commits missing after recovery (must be 0)
#   balanced     whether sum(abalance) = sum(bbalance) = sum(tbalance) = sum(delta):
#                every TPC-B transaction changes all four by the same amount, so a
#                transaction applied in part shows up here (must be yes)
#
# SIGKILL is a process crash, not a power cut: the kernel still holds what the
# server wrote. Power cuts are tested separately (rasterizeddb_core power_loss
# suites cut a recorded write trace at every sync point).
set -euo pipefail
. "$(dirname "$0")/common.sh"
which=$1; scale=${2:-10}; clients=${3:-16}; secs=${4:-20}; rounds=${5:-3}
read -r port user <<<"$(target_conn "$which")"
db=postgres
q() { sql "$which" "$1"; }

"$here/servers.sh" start "$which"
client pgbench -h "$WORK/sock" -p "$port" -U "$user" -i -s "$scale" -q $db
printf "%-6s %5s %10s %8s %8s %5s %9s\n" target round restart_ms acked history lost balanced
for round in $(seq "$rounds"); do
  before=$(q "SELECT count(*) FROM pgbench_history")
  logdir=$(mktemp -d "$WORK/crashlog.XXXX")
  ( CLIENT_DIR=$logdir client pgbench -h "$WORK/sock" -p "$port" -U "$user" \
      -n -c "$clients" -j 4 -T $((secs + 60)) -M prepared -l $db >/dev/null 2>&1 || true ) &
  bench=$!
  sleep "$secs"
  "$here/servers.sh" kill "$which"
  wait $bench || true
  acked=$(cat "$logdir"/pgbench_log.* 2>/dev/null | wc -l)
  rm -rf "$logdir"
  t0=$(date +%s%N)
  "$here/servers.sh" start "$which"
  # Polled from the host: a client container per try would add its own start-up.
  until "$here/ready.sh" "$which"; do sleep 0.01; done
  t1=$(date +%s%N)
  history=$(( $(q "SELECT count(*) FROM pgbench_history") - before ))
  lost=$(( acked > history ? acked - history : 0 ))
  sums=$(q "SELECT (SELECT sum(abalance) FROM pgbench_accounts) || ' ' || (SELECT sum(bbalance) FROM pgbench_branches) || ' ' || (SELECT sum(tbalance) FROM pgbench_tellers) || ' ' || (SELECT coalesce(sum(delta),0) FROM pgbench_history)")
  read -r a b t h <<<"$sums"
  bal=no; [ "$a" = "$b" ] && [ "$b" = "$t" ] && [ "$t" = "$h" ] && bal=yes
  printf "%-6s %5s %10s %8s %8s %5s %9s\n" "$which" "$round" $(( (t1 - t0) / 1000000 )) "$acked" "$history" "$lost" "$bal"
done
"$here/servers.sh" stop "$which"
