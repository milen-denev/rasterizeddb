#!/usr/bin/env bash
# Starts or stops the two servers the workloads compare, on one disk, each
# answering on a unix socket (pgbench) and on loopback TCP (the Go TPC driver,
# whose PostgreSQL driver cannot be pointed at a socket).
#
#   servers.sh start rdb|pg [--mem 2G]   start one, optionally capped at a memory size
#   servers.sh stop  rdb|pg
#   servers.sh kill  rdb|pg              SIGKILL, for the crash-recovery workload
#   servers.sh wipe  rdb|pg              delete its data directory
#
# Environment: WORK (data root, default /mnt/rdb-scratch/bench), RDB_BIN,
# PG_IMAGE (default postgres:18, the glibc build), SERVER_CPUS (default 0-7),
# RDB_ARGS (extra rasterizeddb_core arguments), RDB_LOG_LEVEL (default error),
# PG_ARGS (extra postgres -c settings).
set -euo pipefail
. "$(dirname "$0")/common.sh"
cmd=$1; which=$2; shift 2
mem=""
while [ $# -gt 0 ]; do case $1 in --mem) mem=$2; shift 2;; *) echo "unknown $1"; exit 2;; esac; done
pg=rdbwl_pg18

case "$cmd:$which" in
start:rdb)
  mkdir -p "$WORK/rdb"
  # The postgres image's entrypoint chowns the shared socket directory and
  # sets its sticky bit, so stale sockets of ours can end up owned by its
  # user: we could neither replace them nor tell them from live ones.
  rm -f "$WORK/sock/rdb.sock" "$WORK/sock/.s.PGSQL.5998" 2>/dev/null ||
    sudo -n rm -f "$WORK/sock/rdb.sock" "$WORK/sock/.s.PGSQL.5998"
  run=(taskset -c "$SERVER_CPUS")
  # MemoryMax counts the page cache the server's own reads pull in, so the
  # data set really is larger than the memory the server may use.
  [ -n "$mem" ] && run=(systemd-run --user --scope --quiet -p MemoryMax="$mem" -p MemorySwapMax=0 "${run[@]}")
  # shellcheck disable=SC2086
  "${run[@]}" "$RDB_BIN" --location "$WORK/rdb" --protocol both --log-level "${RDB_LOG_LEVEL:-error}" \
    --rdb-socket "$WORK/sock/rdb.sock" --rdb-tcp off --rdb-socket-auth trust \
    --pg-socket-dir "$WORK/sock" --pg-port 5998 --pg-addr 127.0.0.1 --pg-auth trust --pg-socket-auth trust --pg-tls disable \
    ${RDB_ARGS:-} >>"$WORK/rdb.log" 2>&1 &
  echo $! >"$WORK/rdb.pid"
  for _ in $(seq 3000); do [ -S "$WORK/sock/.s.PGSQL.5998" ] && break; sleep 0.02; done
  { [ -S "$WORK/sock/.s.PGSQL.5998" ] && kill -0 "$(cat "$WORK/rdb.pid")" 2>/dev/null; } ||
    { echo "rdb did not start"; tail "$WORK/rdb.log"; exit 1; }
  ;;
start:pg)
  mkdir -p "$WORK/pg"
  if docker container inspect $pg >/dev/null 2>&1; then
    docker start $pg >/dev/null
  else
    # shellcheck disable=SC2086
    docker run -d --name $pg --network host --cpuset-cpus "$SERVER_CPUS" ${mem:+--memory $mem --memory-swap $mem} \
      --shm-size 1g -e POSTGRES_HOST_AUTH_METHOD=trust \
      -v "$WORK/pg:/var/lib/postgresql" -v "$WORK/sock:/var/run/postgresql" "$PG_IMAGE" \
      -p 5997 -c listen_addresses=127.0.0.1 -c shared_buffers=${PG_SHARED_BUFFERS:-2GB} -c max_connections=300 \
      -c max_wal_size=8GB ${PG_ARGS:-} >/dev/null
  fi
  for _ in $(seq 3000); do docker exec $pg pg_isready -q -h /var/run/postgresql -p 5997 2>/dev/null && break; sleep 0.05; done
  ;;
stop:rdb)
  pid=$(cat "$WORK/rdb.pid" 2>/dev/null || true)
  [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  # A server with a large data set can take a while to shut down; starting
  # another on the same directory before it has gone is refused.
  for _ in $(seq 6000); do kill -0 "$pid" 2>/dev/null || break; sleep 0.05; done
  if kill -0 "$pid" 2>/dev/null; then echo "rdb $pid did not stop in 300 s"; exit 1; fi
  ;;
stop:pg) docker stop -t 60 $pg >/dev/null 2>&1 || true ;;
kill:rdb) kill -9 "$(cat "$WORK/rdb.pid")"; sleep 0.2 ;;
kill:pg) docker kill -s KILL $pg >/dev/null ;;
wipe:rdb) rm -rf "$WORK/rdb" "$WORK/rdb.log" ;;
wipe:pg)
  docker rm -f $pg >/dev/null 2>&1 || true
  docker run --rm -v "$WORK:/w" alpine:3 rm -rf /w/pg 2>/dev/null || docker run --rm -v "$WORK:/w" "$PG_IMAGE" rm -rf /w/pg
  ;;
*) echo "usage: servers.sh start|stop|kill|wipe rdb|pg [--mem SIZE]"; exit 2;;
esac
