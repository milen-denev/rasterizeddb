#!/usr/bin/env bash
# The local cloud end to end: starts it, provisions two tenants through the
# gateway's API (tenant on its shard, hosted there, routed to it: what a
# provisioning service does), and checks what a hosted service promises
# them. Needs psql, curl and
# jq on the host, the postgres:17 image (for the operator's look at the
# shards), and the binaries from ./build.sh.
#
#   ./smoke.sh            start, check, then `docker compose down -v`
#   SMOKE_KEEP=1 ./smoke.sh   leave the cloud running afterwards
set -uo pipefail
cd "$(dirname "$0")"
port=${RDB_CLOUD_PG_PORT:-6432}
pass=0
fail=0
check() { # name, then a command that must succeed
  local name=$1; shift
  if "$@" >/tmp/rdb-cloud-smoke.out 2>&1; then
    pass=$((pass + 1)); echo "PASS  $name"
  else
    fail=$((fail + 1)); echo "FAIL  $name"; sed 's/^/        /' /tmp/rdb-cloud-smoke.out | head -8
  fi
}
# psql as a customer, through the gateway: $1 role, $2 password, $3 database.
as() {
  PGPASSWORD=$2 psql "host=127.0.0.1 port=$port user=$1 dbname=$3 sslmode=require connect_timeout=10" \
    -X -At -v ON_ERROR_STOP=1 -c "$4"
}
# Must fail, with this text in the error.
refused() {
  local out
  if out=$(as "$1" "$2" "$3" "$4" 2>&1); then echo "ran: $out"; return 1; fi
  grep -q -- "$5" <<<"$out" || { echo "refused otherwise: $out"; return 1; }
}
# The operator on a shard directly (the internal network), as `rasterized`.
on_shard() {
  docker run --rm --network "${COMPOSE_PROJECT_NAME:-rdb-cloud}_shards" -e PGPASSWORD="$OPERATOR_PW" postgres:17 \
    psql "host=shard$1 port=5432 user=rasterized dbname=$2 connect_timeout=10" -X -At -v ON_ERROR_STOP=1 -c "$3"
}
api() { ./api.sh "$@"; }
# A tenant: made on its shard, hosted there for every role, routed to it.
provision() { # db owner password shard [features-json]
  local features=${5:-}
  [ -n "$features" ] || features='{}'
  local body="{\"name\": \"$1\", \"owner\": \"$2\", \"password\": \"$3\", \"features\": $features, \"limits\": {\"connections\": 20, \"statement_timeout\": \"30s\"}}"
  api POST "/v1/shards/$4/tenants" "$body" && api PUT "/v1/shards/$4/hosted/$1/*" && api PUT "/v1/shards/$4/routes/$1/*" '{"state": "open"}'
}
# A session in the background whose statements run 2 s apart; all it
# prints (rows and errors) goes to $4.
slow_session() { # role password database out statements...
  local role=$1 pw=$2 db=$3 out=$4; shift 4
  ( for st in "$@"; do echo "$st"; sleep 2; done ) |
    PGPASSWORD=$pw psql "host=127.0.0.1 port=$port user=$role dbname=$db sslmode=require connect_timeout=10" -X -At >"$out" 2>&1 &
}
cleanup() {
  if [ -z "${SMOKE_KEEP:-}" ]; then docker compose down -v --remove-orphans >/dev/null 2>&1; fi
}
trap cleanup EXIT

for b in rasterizeddb_core_enterprise rasterizeddb_gateway_enterprise; do
  [ -x "bin/$b" ] || { echo "bin/$b is missing: run ./build.sh first"; exit 2; }
done
# The traffic ledger written every 2 s, so its checks need not wait a minute.
export RDB_CLOUD_TRAFFIC_FLUSH_SECS=${RDB_CLOUD_TRAFFIC_FLUSH_SECS:-2}
docker compose down -v --remove-orphans >/dev/null 2>&1
echo "starting the local cloud…"
docker compose up -d --build --wait --quiet-pull >/dev/null || { docker compose logs --tail 40; exit 1; }
OPERATOR_PW=$(docker compose exec -T gateway cat /state/secrets/operator_password)

A=acme_admin; APW=acme-password-123
G=globex_admin; GPW=globex-password-123

# --- provisioning ---------------------------------------------------------
check "API: health" api GET /v1/health
check "API: tenant acme on shard 1, kv off" provision acme $A $APW 1 '{"kv": false}'
check "API: tenant globex on shard 2" provision globex $G $GPW 2
check "API: a second acme on shard 1 is refused" bash -c "! ./api.sh POST /v1/shards/1/tenants '{\"name\": \"acme\", \"owner\": \"x\", \"password\": \"$APW\"}'"
check "API: a tenant on a shard not in the map is refused" bash -c "! ./api.sh GET /v1/shards/9/tenants"
check "API: shard 1 lists acme with its limits, without kv" bash -c \
  "./api.sh GET /v1/shards/1/tenants | jq -e '.tenants | map(select(.database==\"acme\" and .connections==20 and (.features|index(\"kv\")|not))) | length == 1'"
check "API: shard 2 lists globex only" bash -c "./api.sh GET /v1/shards/2/tenants | jq -e '[.tenants[].database] == [\"globex\"]'"
check "API: shard 1's routes are acme's database, open" bash -c "./api.sh GET /v1/shards/1/routes | jq -e '.routes == [.routes[] | select(.database==\"acme\" and .role==\"*\" and .state==\"open\")] and (.routes|length) == 1'"
check "API: the map lists three shards" bash -c "./api.sh GET /v1/shards | jq -e '.shards | length == 3'"

# --- a customer's own database ----------------------------------------------
check "acme logs in through the gateway (TLS + SCRAM)" as $A $APW acme "SELECT 1"
check "acme makes a table and reads it back" bash -c \
  "$(declare -f as); port=$port; as $A $APW acme 'CREATE TABLE notes (id INT PRIMARY KEY, body TEXT)' && as $A $APW acme \"INSERT INTO notes VALUES (1, 'hi')\" && [ \"\$(as $A $APW acme 'SELECT body FROM notes')\" = hi ]"
check "acme's own hash-partitioned table takes every key (no cluster range is a tenant's)" bash -c \
  "$(declare -f as); port=$port; as $A $APW acme 'CREATE TABLE ev (id INT PRIMARY KEY, v TEXT NOT NULL) PARTITION BY HASH (id)' && as $A $APW acme \"INSERT INTO ev VALUES (1, 'v1'),(2, 'v2'),(3, 'v3'),(4, 'v4'),(5, 'v5'),(6, 'v6'),(7, 'v7'),(8, 'v8'),(9, 'v9'),(10, 'v10'),(11, 'v11'),(12, 'v12'),(13, 'v13'),(14, 'v14'),(15, 'v15'),(16, 'v16'),(17, 'v17'),(18, 'v18'),(19, 'v19'),(20, 'v20'),(21, 'v21'),(22, 'v22'),(23, 'v23'),(24, 'v24'),(25, 'v25'),(26, 'v26'),(27, 'v27'),(28, 'v28'),(29, 'v29'),(30, 'v30'),(31, 'v31'),(32, 'v32'),(33, 'v33'),(34, 'v34'),(35, 'v35'),(36, 'v36'),(37, 'v37'),(38, 'v38'),(39, 'v39'),(40, 'v40'),(41, 'v41'),(42, 'v42'),(43, 'v43'),(44, 'v44'),(45, 'v45'),(46, 'v46'),(47, 'v47'),(48, 'v48'),(49, 'v49'),(50, 'v50'),(51, 'v51'),(52, 'v52'),(53, 'v53'),(54, 'v54'),(55, 'v55'),(56, 'v56'),(57, 'v57'),(58, 'v58'),(59, 'v59'),(60, 'v60'),(61, 'v61'),(62, 'v62'),(63, 'v63'),(64, 'v64'),(65, 'v65'),(66, 'v66'),(67, 'v67'),(68, 'v68'),(69, 'v69'),(70, 'v70'),(71, 'v71'),(72, 'v72'),(73, 'v73'),(74, 'v74'),(75, 'v75'),(76, 'v76'),(77, 'v77'),(78, 'v78'),(79, 'v79'),(80, 'v80'),(81, 'v81'),(82, 'v82'),(83, 'v83'),(84, 'v84'),(85, 'v85'),(86, 'v86'),(87, 'v87'),(88, 'v88'),(89, 'v89'),(90, 'v90'),(91, 'v91'),(92, 'v92'),(93, 'v93'),(94, 'v94'),(95, 'v95'),(96, 'v96'),(97, 'v97'),(98, 'v98'),(99, 'v99'),(100, 'v100'),(101, 'v101'),(102, 'v102'),(103, 'v103'),(104, 'v104'),(105, 'v105'),(106, 'v106'),(107, 'v107'),(108, 'v108'),(109, 'v109'),(110, 'v110'),(111, 'v111'),(112, 'v112'),(113, 'v113'),(114, 'v114'),(115, 'v115'),(116, 'v116'),(117, 'v117'),(118, 'v118'),(119, 'v119'),(120, 'v120'),(121, 'v121'),(122, 'v122'),(123, 'v123'),(124, 'v124'),(125, 'v125'),(126, 'v126'),(127, 'v127'),(128, 'v128'),(129, 'v129'),(130, 'v130'),(131, 'v131'),(132, 'v132'),(133, 'v133'),(134, 'v134'),(135, 'v135'),(136, 'v136'),(137, 'v137'),(138, 'v138'),(139, 'v139'),(140, 'v140'),(141, 'v141'),(142, 'v142'),(143, 'v143'),(144, 'v144'),(145, 'v145'),(146, 'v146'),(147, 'v147'),(148, 'v148'),(149, 'v149'),(150, 'v150'),(151, 'v151'),(152, 'v152'),(153, 'v153'),(154, 'v154'),(155, 'v155'),(156, 'v156'),(157, 'v157'),(158, 'v158'),(159, 'v159'),(160, 'v160'),(161, 'v161'),(162, 'v162'),(163, 'v163'),(164, 'v164'),(165, 'v165'),(166, 'v166'),(167, 'v167'),(168, 'v168'),(169, 'v169'),(170, 'v170'),(171, 'v171'),(172, 'v172'),(173, 'v173'),(174, 'v174'),(175, 'v175'),(176, 'v176'),(177, 'v177'),(178, 'v178'),(179, 'v179'),(180, 'v180'),(181, 'v181'),(182, 'v182'),(183, 'v183'),(184, 'v184'),(185, 'v185'),(186, 'v186'),(187, 'v187'),(188, 'v188'),(189, 'v189'),(190, 'v190'),(191, 'v191'),(192, 'v192'),(193, 'v193'),(194, 'v194'),(195, 'v195'),(196, 'v196'),(197, 'v197'),(198, 'v198'),(199, 'v199'),(200, 'v200')\" && [ \"\$(as $A $APW acme 'SELECT count(*) FROM ev')\" = 200 ] && [ \"\$(as $A $APW acme 'SELECT v FROM ev WHERE id = 177')\" = v177 ]"
check "the table is on shard 1" bash -c "[ \"\$($(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 1 acme 'SELECT count(*) FROM notes')\" = 1 ]"
check "shard 0 has no database acme" bash -c "! ($(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 0 acme 'SELECT 1')"

# --- isolation -------------------------------------------------------------
check "acme's owner cannot log in to globex" bash -c "! ($(declare -f as); port=$port; as $A $APW globex 'SELECT 1')"
check "acme does not see globex in pg_database" bash -c \
  "$(declare -f as); port=$port; ! as $A $APW acme 'SELECT datname FROM pg_database' | grep -qx globex"
check "an unrouted login (the operator) is refused at the gateway" bash -c "! ($(declare -f as); port=$port; as rasterized '$OPERATOR_PW' postgres 'SELECT 1')"
check "SHOW GATEWAY is the operator's" refused $A $APW acme "SHOW GATEWAY" "operator"
check "rdb.route_key cannot be set" refused $A $APW acme "SET rdb.route_key = '1'" "locked to its shard"

# --- the deny-list -----------------------------------------------------------
check "deny: CREATE DATABASE" refused $A $APW acme "CREATE DATABASE other" "not allowed"
check "deny: behind a comment and EXPLAIN" refused $A $APW acme "/* x */ explain analyze create database other" "not allowed"
check "deny: COPY … PROGRAM" refused $A $APW acme "COPY notes TO PROGRAM 'id'" "not allowed"
check "deny: making a superuser" refused $A $APW acme "ALTER ROLE $A SUPERUSER" "not allowed"
check "deny: SET CONFIG" refused $A $APW acme "SET CONFIG max_connections = 1" "not allowed"
check "deny: SHOW TENANTS" refused $A $APW acme "SHOW TENANTS" "not allowed"
check "deny: pg_terminate_backend" refused $A $APW acme "SELECT pg_terminate_backend(1)" "not allowed"

# --- features, per tenant ----------------------------------------------------
check "feature: kv off for acme" refused $A $APW acme "KV SET k 1" "kv feature"
check "feature: kv on for globex (the shard's default)" as $G $GPW globex "KV SET k 1"
check "feature: kv on for acme, live at its next statement" api PATCH /v1/shards/1/tenants/acme '{"features": {"kv": true}}'
check "  ...acme now runs KV" as $A $APW acme "KV SET k 1"
check "feature: roles on: acme makes an app role" as $A $APW acme "CREATE ROLE acme_app LOGIN PASSWORD 'acme-app-password-1'"
check "  ...which logs in through the gateway, locked to acme's shard" bash -c \
  "$(declare -f as); port=$port; as $A $APW acme 'GRANT SELECT ON notes TO acme_app' && [ \"\$(as acme_app acme-app-password-1 acme 'SELECT body FROM notes')\" = hi ]"
check "  ...and cannot use SHOW GATEWAY either" refused acme_app acme-app-password-1 acme "SHOW GATEWAY" "operator"
check "feature: roles off for acme" api PATCH /v1/shards/1/tenants/acme '{"features": {"roles": false}}'
check "  ...CREATE ROLE is refused" refused $A $APW acme "CREATE ROLE other LOGIN" "roles feature"
check "feature: listen_notify on" as $A $APW acme "NOTIFY ch, 'x'"
check "feature: broker off (the shard's default)" refused $G $GPW globex "BROKER CREATE TOPIC t" "broker feature"
check "feature: an unknown name is refused" bash -c "! ./api.sh PATCH /v1/shards/1/tenants/acme '{\"features\": {\"teleport\": true}}'"

# --- limits ----------------------------------------------------------------------
check "limits: set through the API" bash -c "./api.sh PATCH /v1/shards/2/tenants/globex '{\"limits\": {\"connections\": 5}}' | jq -e '.connections == 5'"

# --- editing the map, and one tenant, without the others ------------------------
T=/tmp/rdb-cloud-smoke
rm -f $T.*
slow_session $A $APW acme $T.acme "SELECT 'a1';" "SELECT 'a2';" "SELECT 'a3';"
sleep 1
epoch0=$(./api.sh GET /v1/shards | jq .epoch)
check "map: shard 0 gets a standby (an edit, one epoch up), while acme's session runs" bash -c \
  "./api.sh PATCH /v1/shards/0 '{\"standbys\": [\"shard0:7700\"]}' | jq -e '.epoch == $((epoch0 + 1))'"
wait
check "  ...acme's open session ran every statement, before and after it" bash -c "[ \"\$(cat $T.acme)\" = \"\$(printf 'a1\\na2\\na3')\" ]"
check "  ...and the next session at the new epoch too" as $A $APW acme "SELECT 1"
check "map: a shard still owning ranges cannot leave" bash -c "! ./api.sh DELETE /v1/shards/0"
check "map: an address that is not host:port is refused" bash -c "! ./api.sh PATCH /v1/shards/0 '{\"address\": \"nowhere\"}'"

# globex: a transaction that is open when its route is paused.
slow_session $G $GPW globex $T.globex "BEGIN;" "SELECT 'g1';" "SELECT 'g2';" "COMMIT;" "SELECT 'g3';"
sleep 3
( ./api.sh PUT "/v1/shards/2/routes/globex/*" '{"state": "paused", "drain_secs": 20}' > $T.pause 2>&1 ) &
sleep 1
start=$(date +%s%N)
check "pause: acme runs while globex is paused" as $A $APW acme "SELECT count(*) FROM notes"
took=$(( ($(date +%s%N) - start) / 1000000 ))
check "  ...without waiting on it (${took} ms)" test "$took" -lt 1500
( s0=$(date +%s); out=$(as $G $GPW globex "SELECT 'late'" 2>&1); echo "$out $(( $(date +%s) - s0 ))" > $T.late ) &
while ! grep -q drained $T.pause 2>/dev/null; do sleep 0.2; done
check "  ...the pause waited for globex's transaction, then its session was gone" jq -e '.drained == true and .state == "paused"' $T.pause
sleep 1
check "  ...reopened" api PUT "/v1/shards/2/routes/globex/*" '{"state": "open"}'
wait
check "  ...globex's transaction finished where it began" bash -c "grep -qx g1 $T.globex && grep -qx g2 $T.globex && grep -qx COMMIT $T.globex"
check "  ...then its session was ended (57P01), not its next statement run" bash -c "! grep -qx g3 $T.globex && grep -qE 'editing database|closed the connection|terminating connection' $T.globex"
check "  ...a login during the pause waited, then got in" bash -c "read out secs < $T.late; [ \"\$out\" = late ] && [ \"\$secs\" -ge 1 ]"

# --- statistics and admin views ----------------------------------------------------
check "stats: the overview has every shard up, with its backup status" bash -c \
  "./api.sh GET /v1/overview | jq -e '.shards_down == 0 and (.shards | length) == 3 and all(.shards[]; .reachable and (.backup | type) == \"array\")'"
check "stats: a shard's status, round trip and epochs" bash -c "./api.sh GET /v1/shards/1/status | jq -e '.reachable and .map_current and .round_trip_ms > 0'"
check "stats: acme's database statistics, read in it" bash -c "./api.sh GET '/v1/shards/1/stats?database=acme' | jq -e '.rows | map(select(.metric == \"name\" and .value == \"acme\")) | length == 1'"
check "stats: the shard's config and query statistics" bash -c "./api.sh GET /v1/shards/1/config | jq -e '.rows | length > 10' && ./api.sh GET /v1/shards/1/query-stats | jq -e '.rows | length > 0'"
check "stats: an unknown view is 404" bash -c "! ./api.sh GET /v1/shards/1/secrets"
check "stats: acme at a glance (tenant, database, route, its own statements only)" bash -c \
  "./api.sh GET /v1/shards/1/tenants/acme/stats | jq -e '.tenant.database == \"acme\" and (.database | length) > 0 and .routes[0].state == \"open\" and (.recent_queries | length) > 0 and all(.recent_queries[]; .database == \"acme\")'"

# --- the native protocol, through the gateway --------------------------------------
nport=${RDB_CLOUD_NATIVE_PORT:-61170}
native() { # role password database statements...
  local u=$1 p=$2 d=$3; shift 3
  RDB_ADDR=127.0.0.1:$nport RDB_USER=$u RDB_PASSWORD=$p RDB_DATABASE=$d timeout 90 bin/native_probe "$@"
}
check "native: acme logs in (SCRAM bound to TLS) and reads its row" bash -c "$(declare -f native); nport=$nport; native $A $APW acme \"SELECT body FROM notes WHERE id = 1\" | grep -q hi"
check "native: a wrong password is refused" bash -c "$(declare -f native); nport=$nport; native $A wrong-password-1 acme 'SELECT 1' | grep -q 'CONNECT ERR'"
check "native: acme's owner cannot log in to globex" bash -c "$(declare -f native); nport=$nport; native $A $APW globex 'SELECT 1' | grep -q 'CONNECT ERR'"
check "native: the deny-list holds" bash -c "$(declare -f native); nport=$nport; native $A $APW acme 'CREATE DATABASE other' | grep -q 'ERR.*not allowed'"
check "native: a transaction through the gateway commits" bash -c \
  "$(declare -f native); nport=$nport; native $A $APW acme 'CREATE TABLE natx (id INT PRIMARY KEY)' 'TX:INSERT INTO natx VALUES (1) ;; INSERT INTO natx VALUES (2) ;; SELECT count(*) FROM natx' 'SELECT count(*) FROM natx' > $T.ntx; grep -q COMMIT $T.ntx && [ \"\$(grep -c 2 $T.ntx)\" -ge 2 ]"
check "native: and one rolled back by its error leaves nothing" bash -c \
  "$(declare -f native); nport=$nport; native $A $APW acme 'TX:INSERT INTO natx VALUES (3) ;; INSERT INTO natx VALUES (1)' 'SELECT count(*) FROM natx' | tail -1 | grep -q 2"
# globex: a native transaction open when its route is paused.
check "native: globex makes a table" bash -c "$(declare -f native); nport=$nport; native $G $GPW globex 'CREATE TABLE gn (id INT PRIMARY KEY)' | grep -q OK"
( native $G $GPW globex "TX:INSERT INTO gn VALUES (1) ;; sleep=3000 ;; SELECT count(*) FROM gn" "SELECT 'after'" > $T.ngl 2>&1 ) &
sleep 1
( ./api.sh PUT "/v1/shards/2/routes/globex/*" '{"state": "paused", "drain_secs": 20}' > $T.npause 2>&1 ) &
while ! grep -q drained $T.npause 2>/dev/null; do sleep 0.2; done
check "native pause: drained once globex's native transaction ended" jq -e '.drained == true' $T.npause
check "  ...acme's native session is not touched" bash -c "$(declare -f native); nport=$nport; native $A $APW acme 'SELECT count(*) FROM natx' | grep -q 2"
sleep 1
check "  ...reopened" api PUT "/v1/shards/2/routes/globex/*" '{"state": "open"}'
wait
check "  ...the transaction committed where it began" bash -c "grep -q COMMIT $T.ngl"
check "  ...and the client's next statement reconnected, once the route opened" bash -c "grep -q after $T.ngl"

# --- backups, sold per database ------------------------------------------------
# Until something holds, at most $2 seconds: a check that waits on real state.
until_ok() { local t=$1; shift; local i; for ((i = 0; i < t * 2; i++)); do "$@" >/dev/null 2>&1 && return 0; sleep 0.5; done; "$@"; }
snapshots() { ./api.sh GET /v1/shards/$1/backups | jq '[.rows[] | select(.kind == "snapshot")] | length'; }
ship_log() { ./api.sh POST /v1/shards/$1/backup '{"kind": "wal"}' >/dev/null; }
check "backup: shard 1 backs up to the store" bash -c "./api.sh GET /v1/shards/1/backup | jq -e '[.rows[] | select(.metric == \"configured\")][0].value == true'"
before=$(snapshots 1)
check "backup: acme has no backup add-on, so a past point is refused" bash -c \
  "./api.sh POST /v1/shards/1/tenants/acme/restore '{\"name\": \"acme_x\", \"at\": \"2026-01-01T00:00:00Z\"}' 2>&1 | grep -q 'backup add-on'"
check "backup: a copy of now needs no add-on" bash -c "./api.sh POST /v1/shards/1/tenants/acme/restore '{\"name\": \"acme_now\"}' | jq -e '.database == \"acme_now\"' && ./api.sh DELETE /v1/shards/1/tenants/acme_now >/dev/null"
check "backup: the add-on switched on for acme" api PATCH /v1/shards/1/tenants/acme '{"features": {"backup": true, "ha": true}}'
ship_log 1
check "  ...a snapshot follows at once (its first restore point)" until_ok 90 bash -c "[ \"\$($(declare -f snapshots); snapshots 1)\" -gt $before ]"

# --- point-in-time restore of one database ----------------------------------
check "pitr: row 1, then the log shipped" bash -c "$(declare -f as); port=$port; as $A $APW acme 'CREATE TABLE pit (id INT PRIMARY KEY)' >/dev/null; as $A $APW acme 'INSERT INTO pit VALUES (1)' && $(declare -f ship_log); ship_log 1"
sleep 2
T=$(date -u +%FT%TZ)
sleep 2
check "pitr: row 2 after the point, shipped too" bash -c "$(declare -f as); port=$port; as $A $APW acme 'INSERT INTO pit VALUES (2)' && $(declare -f ship_log); ship_log 1"
check "pitr: acme restored as it was at the point, into acme_t" bash -c "./api.sh POST /v1/shards/1/tenants/acme/restore '{\"name\": \"acme_t\", \"at\": \"$T\"}' | jq -e '.database == \"acme_t\"'"
check "  ...hosted and routed like a new database" bash -c "./api.sh PUT '/v1/shards/1/hosted/acme_t/*' >/dev/null && ./api.sh PUT '/v1/shards/1/routes/acme_t/*' '{\"state\": \"open\"}' >/dev/null"
check "  ...its owner logs in with the password it had then, and sees row 1 only" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme_t 'SELECT count(*) FROM pit')\" = 1 ]"
check "  ...acme itself is untouched" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM pit')\" = 2 ]"

# --- a standby on another shard, then a failover --------------------------------
standby_state() { on_shard 0 postgres "SHOW STANDBY STATUS" | awk -F'|' '$1 == "acme" { print $3 }'; }
standby_caught_up() { on_shard 0 postgres "SHOW STANDBY STATUS" | awk -F'|' '$1 == "acme" && $3 == "following" && $4 == $5 { ok = 1 } END { exit !ok }'; }
check "standby: shard 0 follows acme from shard 1's log" bash -c "$(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 0 postgres \"STANDBY FOLLOW DATABASE acme FROM S3 PREFIX 'shard1/'\""
check "  ...seeded and following" until_ok 90 bash -c "$(declare -f on_shard standby_state); OPERATOR_PW='$OPERATOR_PW'; [ \"\$(standby_state)\" = following ]"
check "standby: a table made, written and renamed on the primary" bash -c \
  "$(declare -f as); port=$port; as $A $APW acme 'CREATE TABLE ren (id INT PRIMARY KEY, v TEXT)' && as $A $APW acme \"INSERT INTO ren VALUES (1, 'kept')\" && as $A $APW acme 'ALTER TABLE ren RENAME TO renamed' && $(declare -f ship_log); ship_log 1"
check "  ...the standby catches up" until_ok 90 bash -c "$(declare -f on_shard standby_caught_up); OPERATOR_PW='$OPERATOR_PW' standby_caught_up"
check "failover: acme's route on shard 1 paused and drained" bash -c "./api.sh PUT '/v1/shards/1/routes/acme/*' '{\"state\": \"paused\", \"drain_secs\": 20}' | jq -e '.drained'"
check "  ...the standby promoted on shard 0" bash -c "$(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 0 postgres 'STANDBY PROMOTE DATABASE acme' | grep -q promoted"
check "  ...its record adopted from shard 1 (limits and features follow)" bash -c \
  "./api.sh POST /v1/shards/0/tenants/acme/adopt '{\"from\": 1}' | jq -e '.connections == 20 and (.features | index(\"backup\")) and (.features | index(\"kv\"))'"
check "  ...hosted and routed on shard 0, unhosted on shard 1" bash -c \
  "./api.sh PUT '/v1/shards/0/hosted/acme/*' >/dev/null && ./api.sh PUT '/v1/shards/0/routes/acme/*' '{\"state\": \"open\"}' >/dev/null && ./api.sh DELETE '/v1/shards/1/hosted/acme/*' >/dev/null"
check "  ...acme logs in as before and has every row, the renamed table too" bash -c \
  "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM pit')\" = 2 ] && [ \"\$(as $A $APW acme 'SELECT v FROM renamed')\" = kept ] && ! as $A $APW acme 'SELECT 1 FROM ren' 2>/dev/null"
check "  ...and writes land on shard 0" bash -c \
  "$(declare -f as on_shard); port=$port; OPERATOR_PW='$OPERATOR_PW'; as $A $APW acme 'INSERT INTO pit VALUES (3)' && [ \"\$(on_shard 0 acme 'SELECT count(*) FROM pit')\" = 3 ]"
check "  ...the old copy on shard 1 dropped" api DELETE /v1/shards/1/tenants/acme

# --- admission: dedicated and shared shards ------------------------------------
check "admission: shard 0 locked to acme (a dedicated shard)" bash -c "$(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 0 postgres 'ALTER SHARD SET ADMISSION LOCKED (acme)' | grep -q locked"
check "  ...another customer is refused there" bash -c \
  "./api.sh POST /v1/shards/0/tenants '{\"name\": \"intruder\", \"owner\": \"intruder_admin\", \"password\": \"intruder-pass-123\"}' 2>&1 | grep -q locked"
check "  ...acme keeps working" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM pit')\" = 3 ]"
check "admission: shard 2 shared, room for 1 GB of reserved storage" bash -c "$(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW' on_shard 2 postgres \"ALTER SHARD SET ADMISSION OPEN CAPACITY (storage = '1GB', connections = 100)\" | grep -q open"
check "  ...a database asking for 2 GB is refused" bash -c \
  "./api.sh POST /v1/shards/2/tenants '{\"name\": \"big\", \"owner\": \"big_admin\", \"password\": \"big-password-123\", \"limits\": {\"connections\": 5, \"storage\": \"2GB\"}}' 2>&1 | grep -q 'no room'"
check "  ...one asking for no storage limit is refused (it reserves nothing)" bash -c \
  "./api.sh POST /v1/shards/2/tenants '{\"name\": \"nolimit\", \"owner\": \"nl_admin\", \"password\": \"nolimit-pass-123\"}' 2>&1 | grep -q 'needs a storage limit'"
check "  ...one that fits is taken" bash -c \
  "./api.sh POST /v1/shards/2/tenants '{\"name\": \"small\", \"owner\": \"small_admin\", \"password\": \"small-password-1\", \"limits\": {\"connections\": 5, \"storage\": \"512MB\"}}' | jq -e '.database == \"small\"' && ./api.sh DELETE /v1/shards/2/tenants/small >/dev/null"
check "admission: both shards opened again" bash -c "$(declare -f on_shard); OPERATOR_PW='$OPERATOR_PW'; on_shard 0 postgres 'ALTER SHARD SET ADMISSION OPEN' >/dev/null && on_shard 2 postgres 'ALTER SHARD SET ADMISSION OPEN' >/dev/null"

# --- the API's standby and failover: planned, then with the primary dead ------
# Shard $1's standby row for acme: caught up when following and applied = shipped.
caught_up_on() { on_shard "$1" postgres "SHOW STANDBY STATUS" | awk -F'|' '$1 == "acme" && $3 == "following" && $4 == $5 { ok = 1 } END { exit !ok }'; }
check "api standby: refused on acme's own shard" bash -c "./api.sh POST /v1/shards/0/tenants/acme/standby '{\"on\": 0}' 2>&1 | grep -q 'protects nothing'"
check "api standby: shard 1 follows acme from shard 0" bash -c "./api.sh POST /v1/shards/0/tenants/acme/standby '{\"on\": 1}' | jq -e '.standby == 1 and .prefix != null'"
check "  ...listed, with shard 1's status" until_ok 90 bash -c "./api.sh GET /v1/standbys | jq -e '.standbys[] | select(.database == \"acme\" and .standby == 1 and .status.state == \"following\")'"
check "  ...caught up" until_ok 90 bash -c "$(declare -f on_shard caught_up_on); OPERATOR_PW='$OPERATOR_PW' caught_up_on 1"
check "api failover: a row written just before, its log not shipped by hand" bash -c "$(declare -f as); port=$port; as $A $APW acme 'INSERT INTO pit VALUES (4)'"
check "api failover: acme moved 0 -> 1, primary up: every step ok" bash -c \
  "./api.sh POST /v1/shards/0/tenants/acme/failover '{\"to\": 1, \"drain_secs\": 20}' | tee /dev/stderr | jq -e '[.steps[].ok] | all and length == 7'"
check "  ...the log was shipped by the failover itself: the last row is there" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM pit')\" = 4 ]"
check "  ...writes land on shard 1" bash -c \
  "$(declare -f as on_shard); port=$port; OPERATOR_PW='$OPERATOR_PW'; as $A $APW acme 'INSERT INTO pit VALUES (5)' && [ \"\$(on_shard 1 acme 'SELECT count(*) FROM pit')\" = 5 ]"
check "  ...shard 0 no longer admits acme's sessions, its copy dropped" api DELETE /v1/shards/0/tenants/acme
check "  ...the standby's entry is gone" bash -c "./api.sh GET /v1/standbys | jq -e '[.standbys[] | select(.database == \"acme\")] == []'"
check "api standby: shard 0 follows acme from shard 1" bash -c "./api.sh POST /v1/shards/1/tenants/acme/standby '{\"on\": 0}' | jq -e '.standby == 0'"
check "  ...caught up after a shipment" until_ok 120 bash -c "$(declare -f ship_log on_shard caught_up_on); OPERATOR_PW='$OPERATOR_PW'; ship_log 1; caught_up_on 0"
check "api failover: shard 1 stopped (the primary lost)" docker stop -t 2 "${COMPOSE_PROJECT_NAME:-rdb-cloud}-shard1-1"
check "api failover: acme moved 1 -> 0 from the record kept at standby time" bash -c \
  "./api.sh POST /v1/shards/1/tenants/acme/failover '{\"to\": 0}' | tee /dev/stderr | jq -e '[.steps[].ok] | all'"
check "  ...acme logs in with the same password and has the shipped rows" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM pit')\" = 5 ]"
check "  ...and keeps its limits and add-ons" bash -c "./api.sh GET /v1/shards/0/tenants/acme | jq -e '.connections == 20 and (.features | index(\"backup\"))'"
check "api failover: shard 1 back" bash -c "docker start ${COMPOSE_PROJECT_NAME:-rdb-cloud}-shard1-1 >/dev/null && $(declare -f until_ok on_shard); OPERATOR_PW='$OPERATOR_PW' until_ok 120 on_shard 1 postgres 'SELECT 1' || { docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}} {{.State.Error}}' ${COMPOSE_PROJECT_NAME:-rdb-cloud}-shard1-1; docker logs --tail 40 ${COMPOSE_PROJECT_NAME:-rdb-cloud}-shard1-1 > /tmp/rdb-smoke-shard1.diag 2>&1; exit 1; }"

# --- the traffic ledger and per-shard link compression -------------------------
# The shard acme is routed to now (after the failovers above).
acme_shard() { for s in 0 1 2; do ./api.sh GET "/v1/shards/$s/routes" 2>/dev/null | jq -e '.routes[] | select(.database == "acme" and .state == "open")' >/dev/null && { echo "$s"; return; }; done; return 1; }
# acme's month in the ledger, `[in_wire, in_plain, statements]`, once it is
# settled: two reads a flush (2 s here) apart that agree.
ledger_now() {
  local a b i
  b=$(./api.sh GET /v1/traffic/acme | jq -c '[.in_wire, .in_plain, .statements]') || return 1
  for i in $(seq 20); do
    sleep 2.5; a=$b
    b=$(./api.sh GET /v1/traffic/acme | jq -c '[.in_wire, .in_plain, .statements]') || return 1
    [ "$a" = "$b" ] && { echo "$b"; return 0; }
  done
  return 1
}
# Three statements each moving 200 KB from the shard; then what the ledger
# added for them: `$1` wire / plain at most (compressed), or at least `$2`.
T0=/tmp/rdb-cloud-smoke.ledger0
traffic_moved() { # max-ratio min-ratio
  ledger_now >"$T0" || { echo "the ledger did not settle"; return 1; }
  for i in 1 2 3; do as $A $APW acme "SELECT repeat('x', 200000)" | wc -c | grep -qx 200001 || return 1; done
  local after; after=$(ledger_now) || { echo "the ledger did not settle"; return 1; }
  echo "before $(cat "$T0") after $after"
  jq -en --argjson a "$(cat "$T0")" --argjson b "$after" --argjson max "$1" --argjson min "$2" \
    '($b[1] - $a[1]) as $plain | ($b[0] - $a[0]) as $wire | $plain >= 600000 and ($b[2] - $a[2]) >= 3 and $wire <= $plain * $max and $wire >= $plain * $min'
}
S=$(acme_shard)
check "traffic: acme is on shard ${S:-?}" test -n "$S"
check "compression: shard $S's link set to zstd 9 through the API" bash -c "./api.sh PUT /v1/shards/$S/compression '{\"level\": 9}' | jq -e '.level == 9 and .effective == 9 and .source == \"shard\"'"
check "  ...shown with the gateway's default" bash -c "./api.sh GET /v1/shards/$S/compression | jq -e '.level == 9 and .effective == 9 and .default == \"off\"'"
check "  ...a level past 19 is refused" bash -c "! ./api.sh PUT /v1/shards/$S/compression '{\"level\": 23}'"
check "  ...the change is in the audit" bash -c "./api.sh GET '/v1/audit?limit=5' | jq -e '[.audit[] | select(.method == \"PUT\" and .path == \"/v1/shards/$S/compression\" and .status == 200)] | length >= 1'"
check "traffic: 600 KB from the shard, compressed: in_wire well under in_plain" traffic_moved 0.1 0
check "  ...GET /v1/traffic/acme shows the bytes" bash -c "./api.sh GET /v1/traffic/acme | jq -e '.in_plain > 600000 and .in_wire > 0 and .out_wire > 0 and .statements > 0 and .in_wire < .in_plain'"
check "  ...GET /v1/traffic over the hour, hourly, lists acme and the gateway's own calls" bash -c \
  "now=\$(date +%s); ./api.sh GET \"/v1/traffic?from=\$((now - now % 3600))&to=\$((now + 3600))&hourly=1\" | jq -e '([.databases[].database] | index(\"acme\") and index(\"(gateway)\")) and ([.hours[] | select(.database == \"acme\")] | length) == 1'"
check "  ...one database's range" bash -c \
  "now=\$(date +%s); ./api.sh GET \"/v1/traffic?from=0&to=\$((now + 3600))&database=acme\" | jq -e '[.databases[].database] == [\"acme\"] and .databases[0].in_plain > 600000'"
check "compression: shard $S's link off through the API" bash -c "./api.sh PUT /v1/shards/$S/compression '{\"level\": \"off\"}' | jq -e '.level == \"off\" and .effective == \"off\"'"
check "traffic: the same 600 KB uncompressed: in_wire about in_plain" traffic_moved 1.05 0.95
check "compression: shard $S back to the default" bash -c "./api.sh DELETE /v1/shards/$S/compression | jq -e '.level == null and .source == \"default\" and .effective == \"off\"'"

# --- removal -------------------------------------------------------------------
check "API: globex paused and drained" bash -c "./api.sh PUT '/v1/shards/2/routes/globex/*' '{\"state\": \"paused\", \"drain_secs\": 10}' | jq -e '.drained'"
check "  ...its tenant dropped" api DELETE /v1/shards/2/tenants/globex
check "  ...no longer hosted" api DELETE "/v1/shards/2/hosted/globex/*"
check "  ...its route removed" api DELETE "/v1/shards/2/routes/globex/*"
check "  ...now shard 2 holds no route" bash -c "./api.sh GET /v1/shards/2/routes | jq -e '.routes == []'"
check "  ...its owner can no longer log in" bash -c "! ($(declare -f as); port=$port; as $G $GPW globex 'SELECT 1')"
check "  ...acme is untouched" bash -c "$(declare -f as); port=$port; [ \"\$(as $A $APW acme 'SELECT count(*) FROM notes')\" = 1 ]"

echo
echo "$pass passed, $fail failed"
[ "$fail" = 0 ] || { echo "--- gateway log"; docker compose logs --tail 30 gateway; }
[ "$fail" = 0 ]
