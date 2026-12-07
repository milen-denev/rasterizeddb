#!/usr/bin/env bash
# Restarts under real drivers: whether a restart after a clean shutdown loads
# the indexes from their snapshot, whether one after SIGKILL extends the last
# snapshot instead of rebuilding (docs/persistent-indexes.md, "Crash delta"),
# and whether every answer stays right across both.
#
#   restart.sh [warehouses] [seconds] [rounds]
#
# RasterizedDB only. Each round runs go-tpc's TPC-C (lib/pq) at 8 threads and,
# beside it, a psql session inserting into a table with a full-text GIN index.
# Odd rounds then stop the server cleanly; even rounds SIGKILL it halfway.
# After each restart:
#   restart_ms   from start to the first answered query
#   loaded/delta/built   the server's rdb_index_snapshot_*_total counters: opens
#                that loaded their indexes, of those the crash deltas, and
#                opens that built from rows
#   tpcc_check   go-tpc's TPC-C consistency conditions (ok = none failed)
#   index_check  rdb_index_check on every table: missing index entries (must be 0)
#   verify       rdb_verify_database() on both databases (every value read
#                back, indexes and filter checked): tables not "ok" (must be 0)
#   fts          a GIN-indexed to_tsvector match counted against the same
#                rows chosen without the index (must be equal)
set -euo pipefail
. "$(dirname "$0")/common.sh"
wh=${1:-4}; secs=${2:-60}; rounds=${3:-4}
read -r port user <<<"$(target_conn rdb)"
OPS=${OPS:-127.0.0.1:5996}
export RDB_ARGS="${RDB_ARGS:-} --ops-listen $OPS"
GO_TPC=${GO_TPC:-go-tpc}
go_tpc() { taskset -c "$CLIENT_CPUS" "$GO_TPC" "$@" -d postgres -H 127.0.0.1 -P "$port" -U "$user" --conn-params sslmode=disable; }
sqld() { client psql -h "$WORK/sock" -p "$port" -U "$user" -d "$1" -XAtq -v ON_ERROR_STOP=1 -c "$2"; }
metric() { curl -s "http://$OPS/metrics" | awk -v n="$1" '$1 == n { print $2 }'; }
db=tpcc_$wh

"$here/servers.sh" start rdb
if ! sqld postgres "SELECT 1 FROM pg_database WHERE datname = '$db'" | grep -q 1; then
  sqld postgres "CREATE DATABASE $db"
  go_tpc tpcc prepare -D "$db" --warehouses "$wh" -T 8 --no-check >/dev/null 2>&1
fi
if ! sqld postgres "SELECT 1 FROM pg_database WHERE datname = 'fts'" | grep -q 1; then
  sqld postgres "CREATE DATABASE fts"
  sqld fts "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL)"
  sqld fts "CREATE INDEX docs_fts ON docs USING gin (to_tsvector('english', body))"
fi
tables=$(sqld "$db" "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")
# One word in three is 'alpha': the index's answer has a twin without it.
fts_writer() {
  local from=$1
  awk -v f="$from" 'BEGIN { split("alpha beta gamma", w, " ");
    for (i = f; i < f + 2000000; i += 50) { s = "INSERT INTO docs VALUES ";
      for (j = i; j < i + 50; j++) s = s (j > i ? ", " : "") "(" j ", '\''document " j " about " w[j % 3 + 1] " and more words'\'')";
      print s ";" } }' | client psql -h "$WORK/sock" -p "$port" -U "$user" -d fts -Xq -v ON_ERROR_STOP=1 >/dev/null 2>&1 || true
}
check_all() {
  local missing=0 t r
  for t in $tables; do
    # relation|file_sets|rows_checked|index_entries|missing_entries|…
    r=$(sqld "$db" "SELECT rdb_index_check('$t')" 2>&1 | awk -F'|' 'NF > 4 { m += $5 } END { print m + 0 }' || true)
    [[ "$r" =~ ^[0-9]+$ ]] || { echo "index_check $t: $r" >&2; r=1; }
    missing=$((missing + r))
  done
  echo "$missing"
}

printf "%-5s %-6s %10s %7s %6s %6s %10s %11s %7s %s\n" round stop restart_ms loaded delta built tpcc_check index_check verify fts
for round in $(seq "$rounds"); do
  next=$(( $(sqld fts "SELECT coalesce(max(id), 0) FROM docs") + 1 ))
  fts_writer "$next" &
  writer=$!
  if (( round % 2 )); then
    go_tpc tpcc run -D "$db" --warehouses "$wh" -T 8 --time "${secs}s" --interval 1000s >/dev/null 2>&1 || true
    "$here/servers.sh" stop rdb
    how=clean
  else
    # go-tpc does not give up on a connection the kill cut: bounded.
    ( timeout -s KILL $((secs + 30)) taskset -c "$CLIENT_CPUS" "$GO_TPC" tpcc run -D "$db" --warehouses "$wh" -T 8 \
        --time "$((secs + 60))s" --interval 1000s -d postgres -H 127.0.0.1 -P "$port" -U "$user" \
        --conn-params sslmode=disable >/dev/null 2>&1 || true ) &
    bench=$!
    sleep $((secs / 2))
    "$here/servers.sh" kill rdb
    wait "$bench" || true
    how=kill
  fi
  wait "$writer" || true
  t0=$(date +%s%N)
  "$here/servers.sh" start rdb
  until "$here/ready.sh" rdb; do sleep 0.01; done
  t1=$(date +%s%N)
  check=$(go_tpc tpcc check -D "$db" --warehouses "$wh" -T 4 2>&1 || true)
  if grep -qi "fail" <<<"$check"; then tc=FAILED; grep -i fail <<<"$check" | head -5 >&2; else tc=ok; fi
  missing=$(check_all)
  verify=0
  for d in "$db" fts; do
    # Rows only (table|rows_decoded|columns|indexes|checksums|result): a
    # notice such as "gin indexes are not compared" goes to stderr.
    bad=$(sqld "$d" "SELECT rdb_verify_database()" 2>/dev/null | awk -F'|' 'NF >= 6 && $NF != "ok" { n++; print > "/dev/stderr" } END { print n + 0 }' || true)
    verify=$((verify + bad))
  done
  by_index=$(sqld fts "SELECT count(*) FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'alpha')")
  by_rows=$(sqld fts "SELECT count(*) FROM docs WHERE id % 3 = 0")
  fts="$by_index/$by_rows"; [ "$by_index" = "$by_rows" ] || fts="$fts MISMATCH"
  # Read last: the checks above waited for every table's index load.
  printf "%-5s %-6s %10s %7s %6s %6s %10s %11s %7s %s\n" "$round" "$how" $(( (t1 - t0) / 1000000 )) \
    "$(metric rdb_index_snapshot_loaded_total)" "$(metric rdb_index_snapshot_delta_total)" \
    "$(metric rdb_index_snapshot_built_total)" "$tc" "$missing" "$verify" "$fts"
done
"$here/servers.sh" stop rdb
