#!/bin/bash
# usage: run.sh BIN DIR  ; DIR holds setup.sql + queries.sql (from gen.py). Writes DIR/pg.txt, DIR/ours.txt
# PG17 in docker --rm on 55481 (C.UTF-8), ours on 55482 with a fresh data dir. Stops both after.
BIN=$1; D=$(readlink -f "$2"); DB=/var/tmp/pgdiff_db_$$
PSQLF="-AtX -q -P null=NULL -v ON_ERROR_STOP=0"
hdr() { printf '\\set VERBOSITY terse\n'; cat "$1"; }
docker run --rm -d --name pgdiff_pg17 -e POSTGRES_PASSWORD=x -e POSTGRES_INITDB_ARGS="--locale=C.UTF-8" -p 127.0.0.1:55481:5432 postgres:17 >/dev/null || exit 1
rm -rf "$DB"; mkdir -p "$DB"
setsid nohup "$BIN" --location "$DB" --protocol pgwire --pg-port 55482 --pg-auth trust > "$D/server.log" 2>&1 < /dev/null &
SPID=$!
for i in $(seq 1 60); do PGPASSWORD=x psql -h 127.0.0.1 -p 55481 -U postgres -AtXc 'select 1' >/dev/null 2>&1 && break; timeout 1 tail -f /dev/null; done
for i in $(seq 1 60); do ss -ltn | grep -q ":55482 " && break; timeout 1 tail -f /dev/null; done
hdr "$D/setup.sql" > "$D/setup.run.sql"; hdr "$D/queries.sql" > "$D/queries.run.sql"
PGPASSWORD=x psql -h 127.0.0.1 -p 55481 -U postgres $PSQLF -f "$D/setup.run.sql" > "$D/pg.setup.txt" 2>&1
PGPASSWORD=x timeout 1200 psql -h 127.0.0.1 -p 55481 -U postgres $PSQLF -f "$D/queries.run.sql" > "$D/pg.txt" 2>&1 &
P1=$!
psql -h 127.0.0.1 -p 55482 -U postgres $PSQLF -f "$D/setup.run.sql" > "$D/ours.setup.txt" 2>&1
timeout 1800 psql -h 127.0.0.1 -p 55482 -U postgres $PSQLF -f "$D/queries.run.sql" > "$D/ours.txt" 2>&1
echo "ours psql exit $?" >> "$D/server.log"
wait $P1
kill $SPID 2>/dev/null; for i in $(seq 1 50); do ps -p $SPID >/dev/null || break; timeout 0.2 tail -f /dev/null; done
docker stop pgdiff_pg17 >/dev/null
rm -rf "$DB"
echo done
