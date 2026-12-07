# Sourced by the workload scripts.
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(cd "$here/../.." && pwd)
WORK=${WORK:-/mnt/rdb-scratch/bench}
RDB_BIN=${RDB_BIN:-$root/target/release/rasterizeddb_core}
PG_IMAGE=${PG_IMAGE:-postgres:18}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPUS=${CLIENT_CPUS:-8-15}
mkdir -p "$WORK/sock"; chmod 777 "$WORK/sock" 2>/dev/null || true
# Size of a server's data directory, and evicting it from the page cache so a
# run starts cold. Both work without root: PostgreSQL's files belong to the
# container's user, so they are read from inside a container as that user.
# `dd iflag=nocache count=0` asks the kernel to drop a file's cached pages.
in_pg_dir() { docker run --rm --user 999:999 --network none -v "$WORK/pg:/d" "$PG_IMAGE" sh -c "$1"; }
data_size() {
  if [ "$1" = pg ]; then in_pg_dir 'du -sh /d | cut -f1'; else du -sh "$WORK/rdb" | cut -f1; fi
}
evict_cache() {
  sync
  if sudo -n true 2>/dev/null; then sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches'; return; fi
  if [ "$1" = pg ]; then
    in_pg_dir 'find /d -type f -exec dd if={} iflag=nocache count=0 status=none \;'
  else
    find "$WORK/rdb" -type f -exec dd if={} iflag=nocache count=0 status=none \;
  fi
}
target_conn() { # rdb|pg -> "port user"
  if [ "$1" = rdb ]; then echo "5998 rasterized"; else echo "5997 postgres"; fi
}
# pgbench and psql come from the PostgreSQL image, pinned to the client cores,
# with no network: they reach either server through the shared socket directory.
client() {
  docker run --rm -i --network none --cpuset-cpus "$CLIENT_CPUS" --user "$(id -u):$(id -g)" \
    -v "$WORK:$WORK" -v "$here:$here" -w "${CLIENT_DIR:-$WORK}" "$PG_IMAGE" "$@"
}
sql() { # target statement
  read -r port user <<<"$(target_conn "$1")"
  client psql -h "$WORK/sock" -p "$port" -U "$user" -d postgres -XAtq -v ON_ERROR_STOP=1 -c "$2"
}
