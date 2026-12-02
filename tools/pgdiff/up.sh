#!/bin/bash
# usage: up.sh BIN ; starts PG17 (55491) and ours (55492, data /var/tmp/pgdiff_live), loads r1/setup.sql into both
BIN=$1; DB=/var/tmp/pgdiff_live; S=$(dirname "$(readlink -f "$0")")
OLD=$(ss -ltnp | grep ':55492 ' | grep -o 'pid=[0-9]*' | cut -d= -f2); [ -n "$OLD" ] && kill $OLD && while ps -p $OLD >/dev/null; do timeout 0.2 tail -f /dev/null; done
docker ps --format '{{.Names}}' | grep -q '^pgdiff_live$' || docker run --rm -d --name pgdiff_live -e POSTGRES_PASSWORD=x -e POSTGRES_INITDB_ARGS="--locale=C.UTF-8" -p 127.0.0.1:55491:5432 postgres:17 >/dev/null
rm -rf $DB; mkdir -p $DB
setsid nohup "$BIN" --location $DB --protocol pgwire --pg-port 55492 --pg-auth trust > $S/live_server.log 2>&1 < /dev/null &
for i in $(seq 1 60); do PGPASSWORD=x psql -h 127.0.0.1 -p 55491 -U postgres -AtXc 'select 1' >/dev/null 2>&1 && break; timeout 1 tail -f /dev/null; done
for i in $(seq 1 60); do ss -ltn | grep -q ":55492 " && break; timeout 1 tail -f /dev/null; done
PGPASSWORD=x psql -h 127.0.0.1 -p 55491 -U postgres -AtXq -f ${SETUP:-$S/r1/setup.sql} >/dev/null 2>&1
psql -h 127.0.0.1 -p 55492 -U postgres -AtXq -f ${SETUP:-$S/r1/setup.sql} 2>&1 | head -3
echo up
