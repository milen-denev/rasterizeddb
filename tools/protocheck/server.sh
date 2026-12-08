#!/bin/bash
# Starts a RasterizedDB server with all four front ends on unix sockets only
# (trust auth, no TLS, no TCP) for protocheck, and waits until they listen.
#   server.sh start BIN DATA_DIR SOCK_DIR PG_PORT LOG [extra flags…]   -> prints the pid
#   server.sh stop  SOCK_DIR PG_PORT            (SIGTERM, then SIGKILL after 30 s)
#   server.sh kill9 SOCK_DIR PG_PORT
set -u
pid_of() {
  ss -lxp 2>/dev/null | grep -F "$1/.s.PGSQL.$2 " | sed -n 's/.*pid=\([0-9]*\).*/\1/p' | head -1
}
case "$1" in
start)
  BIN=$2 DATA=$3 SOCK=$4 PORT=$5 LOG=$6; shift 6
  mkdir -p "$DATA" "$SOCK"
  setsid "$BIN" --location "$DATA" --protocol all \
    --pg-port "$PORT" --pg-tcp off --pg-socket-dir "$SOCK" --pg-socket-auth trust --pg-auth trust --pg-tls disable \
    --pg-user rasterized --pg-password 'Check#2026' \
    --rdb-socket "$SOCK/rdb.sock" --rdb-tcp off --rdb-socket-auth trust --rdb-auth trust \
    --mysql-socket "$SOCK/my.sock" --mysql-socket-auth trust --mysql-auth trust --mysql-tls disable \
    --mssql-socket "$SOCK/tds.sock" --mssql-socket-auth trust --mssql-auth trust --mssql-tls disable \
    --log-level warn "$@" >> "$LOG" 2>&1 < /dev/null &
  for i in $(seq 1 240); do
    if [ -S "$SOCK/tds.sock" ] && [ -S "$SOCK/my.sock" ] && [ -S "$SOCK/rdb.sock" ] && [ -S "$SOCK/.s.PGSQL.$PORT" ]; then
      P=$(pid_of "$SOCK" "$PORT"); [ -n "$P" ] && { echo "$P"; exit 0; }
    fi
    timeout 0.5 tail -f /dev/null
  done
  echo "server did not come up; see $LOG" >&2; exit 1 ;;
stop|kill9)
  P=$(pid_of "$2" "$3"); [ -z "$P" ] && exit 0
  if [ "$1" = kill9 ]; then kill -9 "$P"; else kill "$P"; fi
  for i in $(seq 1 60); do kill -0 "$P" 2>/dev/null || exit 0; timeout 0.5 tail -f /dev/null; done
  kill -9 "$P"; echo "had to SIGKILL $P" >&2 ;;
*) echo "usage: server.sh start|stop|kill9 …" >&2; exit 2 ;;
esac
