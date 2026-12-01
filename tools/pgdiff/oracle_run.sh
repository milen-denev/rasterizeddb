#!/bin/bash
# usage: oracle_run.sh BIN DIR [PORT] ; DIR from oracle.py. Starts BIN on a fresh
# data directory (pgwire, trust), loads setup.sql, runs oracle.sql into
# DIR/ours.txt, stops the server. No PostgreSQL needed. Then oracle_check.py DIR.
BIN=$1; D=$(readlink -f "$2"); PORT=${3:-55483}; DB=$(mktemp -d "${TMPDIR:-/var/tmp}/rdb_oracle_XXXXXX")
PSQLF="-AtX -q -P null=NULL -v ON_ERROR_STOP=0"
"$BIN" --location "$DB" --protocol pgwire --pg-port "$PORT" --pg-auth trust > "$D/server.log" 2>&1 < /dev/null &
SPID=$!
for i in $(seq 1 120); do
  psql -h 127.0.0.1 -p "$PORT" -U postgres -AtXc 'select 1' >/dev/null 2>&1 && break
  kill -0 $SPID 2>/dev/null || { echo "server exited during start-up"; tail -20 "$D/server.log"; rm -rf "$DB"; exit 2; }
  sleep 0.5
done
{ printf '\\set VERBOSITY terse\n'; cat "$D/setup.sql"; } | psql -h 127.0.0.1 -p "$PORT" -U postgres $PSQLF > "$D/ours.setup.txt" 2>&1
{ printf '\\set VERBOSITY terse\n'; cat "$D/oracle.sql"; } | timeout 1800 psql -h 127.0.0.1 -p "$PORT" -U postgres $PSQLF > "$D/ours.txt" 2>&1
echo "psql exit $?" >> "$D/server.log"
kill $SPID 2>/dev/null; wait $SPID 2>/dev/null
rm -rf "$DB"
if grep -a -q panicked "$D/server.log"; then echo "the server log has a panic:"; grep -a -m3 panicked "$D/server.log"; fi
