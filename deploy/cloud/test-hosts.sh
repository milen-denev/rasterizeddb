#!/usr/bin/env bash
# Checks the kit the way an operator uses it, on two stand-in hosts: plain
# Ubuntu 26.04 containers with nothing of ours in them (a shard host, a
# gateway host), installed by pki.sh + install.sh from the kit, the services
# run as their unit runs them, then a customer database provisioned through
# the API and logged in to from outside. Containers stand in for machines
# only here; the service does not run in them.
#
#   NO_BUILD=1 ./test-hosts.sh     # with the binaries already in docker/cloud/bin
#
# Needs docker, curl, jq and psql on this machine. Leaves nothing behind.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/rdb-hosts.XXXXXX")
net=rdb-hosts-test
subnet=10.89.0
shard_ip=$subnet.11 gw_ip=$subnet.10
# The gateway dials shards over IPv6 (in production their public IPv6
# addresses: no IPv4 to pay for). Customers reach the gateway over IPv4 here.
subnet6=fd89:89::
shard_ip6=${subnet6}11 gw_ip6=${subnet6}10
pass=0 fail=0
cleanup() {
  docker rm -f rdbhost-shard0 rdbhost-gateway >/dev/null 2>&1
  docker network rm "$net" >/dev/null 2>&1
  rm -rf "$work"
}
trap cleanup EXIT
check() {
  local what=$1; shift
  if "$@" >/dev/null 2>&1; then pass=$((pass + 1)); echo "ok   $what"; else fail=$((fail + 1)); echo "FAIL $what"; fi
}

echo "== kit and bundles"
"$here/make-kit.sh" "$work/kit" >/dev/null || { echo "make-kit failed"; exit 1; }
"$here/pki.sh" --out "$work/cluster" --shard "0=$shard_ip6" --gateway "$gw_ip" >/dev/null || { echo "pki failed"; exit 1; }
chmod -R a+rX "$work"   # the stand-in hosts read the copy as root
check "a shard's bundle holds no gateway key" test ! -e "$work/cluster/shard0/gateway.key"
check "a gateway's bundle holds no shard key" test ! -e "$work/cluster/gateway-$gw_ip/shard0.key"
check "no bundle holds the CA key" bash -c "! find '$work/cluster' -path '*/ca/*' -prune -o -name 'ca.key' -print | grep -q ."

echo "== two hosts"
docker network rm "$net" >/dev/null 2>&1
docker network create --subnet "$subnet.0/24" --ipv6 --subnet "${subnet6}/64" "$net" >/dev/null
for h in "shard0 $shard_ip $shard_ip6" "gateway $gw_ip $gw_ip6"; do
  set -- $h
  docker run -d --name "rdbhost-$1" --hostname "rdbhost-$1" --network "$net" --ip "$2" --ip6 "$3" \
    -v "$work:/media/cluster-copy:ro" ubuntu:26.04 sleep infinity >/dev/null
done
check "the map names the shard by its IPv6 address" grep -q "^shard 0 \[$shard_ip6\]:7700$" "$work/cluster/cluster.map"
on() { local host=$1; shift; docker exec "rdbhost-$host" bash -c "$*"; }
# What a unit's ExecStart does, as its User=, with its EnvironmentFile=.
# run_as_unit HOST ROLE DATA_DIR
run_as_unit() {
  docker exec -d "rdbhost-$1" bash -c \
    "su -s /bin/bash rasterizeddb -c 'set -a; . /etc/rasterizeddb/$2.env; set +a; exec /usr/local/lib/rasterizeddb-cloud/$2.sh >>/var/lib/$3/service.log 2>&1'"
}

echo "== install"
check "install.sh shard" on shard0 "/media/cluster-copy/kit/install.sh shard --kit /media/cluster-copy/kit --bundle /media/cluster-copy/cluster/shard0 --private-addr $shard_ip6"
# A public certificate as a customer would see it (a public CA's, in
# production), and the renewal that replaces it later.
for n in first second; do
  "$here/public-cert.sh" --out "$work/public" --name "db-$n.example" --ip "$gw_ip" >/dev/null
  cp "$work/public/db-$n.example.pem" "$work/public-$n.pem"
  cp "$work/public/db-$n.example.key" "$work/public-$n.key"
done
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=a-ca.example" -keyout "$work/public-ca.key" -out "$work/public-ca.pem" 2>/dev/null
chmod a+r "$work"/public-*
refused() { "$work/kit/install.sh" gateway --kit "$work/kit" --root "$work/staged" --bundle "$work/cluster/gateway-$gw_ip" --public-cert "$1" --public-key "$2" 2>&1 | grep -q "$3"; }
check "a CA's certificate is refused as the gateway's own" refused "$work/public-ca.pem" "$work/public-ca.key" "CA's certificate"
check "and one with another's key" refused "$work/public-first.pem" "$work/public-second.key" "is not the key of"
check "install.sh gateway" on gateway "/media/cluster-copy/kit/install.sh gateway --kit /media/cluster-copy/kit --bundle /media/cluster-copy/cluster/gateway-$gw_ip --api-bind $gw_ip --public-cert /media/cluster-copy/public-first.pem --public-key /media/cluster-copy/public-first.key"
# Checked every 2 s here (60 s by default), so the test does not wait.
on gateway "echo 'tls_reload_secs = 2' >> /etc/rasterizeddb/gateway.conf"
check "the shard's key is the service user's alone" on shard0 "[ \"\$(stat -c '%U %a' /etc/rasterizeddb/tls/shard0.key)\" = 'rasterizeddb 600' ]"
check "the unit file is in place" on shard0 "grep -q 'ExecStart=/usr/local/lib/rasterizeddb-cloud/shard.sh' /etc/systemd/system/rdb-shard.service"
check "the gateway host holds no shard key" on gateway "! ls /etc/rasterizeddb/tls | grep -q shard"
check "a second install keeps the config" on shard0 "echo '# kept' >> /etc/rasterizeddb/shard.conf; /media/cluster-copy/kit/install.sh shard --kit /media/cluster-copy/kit --bundle /media/cluster-copy/cluster/shard0 --private-addr $shard_ip6 >/dev/null; grep -q '# kept' /etc/rasterizeddb/shard.conf"

echo "== start"
run_as_unit shard0 shard rasterizeddb
for _ in $(seq 60); do on shard0 "exec 3<>/dev/tcp/$shard_ip6/7700" 2>/dev/null && break; sleep 1; done
check "the shard answers the gateway over IPv6" on gateway "exec 3<>/dev/tcp/$shard_ip6/7700"
check "and not over IPv4" bash -c "! docker exec rdbhost-gateway timeout 2 bash -c 'exec 3<>/dev/tcp/$shard_ip/7700'"
# Only meaningful with the shard up: its operator port answers on loopback
# and not on the private address.
check "its operator port answers on loopback" on shard0 "exec 3<>/dev/tcp/127.0.0.1/5432"
check "and not on the private address" bash -c "! timeout 2 bash -c 'exec 3<>/dev/tcp/$shard_ip/5432'"
run_as_unit gateway gateway rdb-gateway
for _ in $(seq 60); do (exec 3<>"/dev/tcp/$gw_ip/6432") 2>/dev/null && break; sleep 1; done
check "the gateway answers customers" bash -c "exec 3<>/dev/tcp/$gw_ip/6432"

echo "== a customer"
token=$(cat "$work/cluster/api.token")
api() { curl -sS -f -X "$1" -H "Authorization: Bearer $token" ${3:+-H 'Content-Type: application/json' --data-binary "$3"} "http://$gw_ip:9102$2"; }
for _ in $(seq 30); do api GET /v1/health >/dev/null 2>&1 && break; sleep 1; done
check "the API answers with the token" api GET /v1/health
check "the API refuses without it" bash -c "! curl -sf http://$gw_ip:9102/v1/shards"
check "a tenant is made on the shard" api POST /v1/shards/0/tenants '{"name": "acme", "owner": "acme_admin", "password": "acme-password-123"}'
check "it is hosted" api PUT '/v1/shards/0/hosted/acme/*'
check "it is routed" api PUT '/v1/shards/0/routes/acme/*' '{"state": "open"}'
q() { PGPASSWORD=acme-password-123 psql "host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require" -XAtc "$1" 2>&1; }
check "its owner logs in and writes" bash -c "[ \"\$(PGPASSWORD=acme-password-123 psql 'host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require' -XAt -c 'CREATE TABLE t (id INT PRIMARY KEY)' -c 'INSERT INTO t VALUES (7)' -c 'SELECT id FROM t' | tail -1)\" = 7 ]"
check "a wrong password is refused" bash -c "! PGPASSWORD=nope-nope-nope psql 'host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require' -XAtc 'SELECT 1'"
check "the deny-list holds on a host too" bash -c "q() { PGPASSWORD=acme-password-123 psql 'host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require' -XAtc \"\$1\" 2>&1; }; q 'CREATE DATABASE other' | grep -q 'not allowed'"
check "the data is in the shard host's data directory" on shard0 "[ -d /var/lib/rasterizeddb/data/acme ]"

echo "== certificate renewal"
check "customers see the public certificate" bash -c "served() { echo | timeout 5 openssl s_client -starttls postgres -connect $gw_ip:6432 2>/dev/null | openssl x509 -noout -subject; }; served | grep -q db-first.example"
gw_pid_before=$(on gateway 'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = rasterizeddb_ga ] && echo ${p#/proc/}; done' | head -1)
# An open session across the renewal.
PGPASSWORD=acme-password-123 psql "host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require" -XAt \
  -c "SELECT 1" -c "SELECT pg_sleep(6)" -c "SELECT id FROM t" > "$work/held.out" 2>&1 &
held=$!
sleep 1
on gateway "install -o rasterizeddb -m 0644 /media/cluster-copy/public-second.pem /etc/rasterizeddb/tls/public.pem.new && install -o rasterizeddb -m 0600 /media/cluster-copy/public-second.key /etc/rasterizeddb/tls/public.key.new && mv /etc/rasterizeddb/tls/public.key.new /etc/rasterizeddb/tls/public.key && mv /etc/rasterizeddb/tls/public.pem.new /etc/rasterizeddb/tls/public.pem"
sleep 4
check "new connections get the renewed certificate" bash -c "echo | timeout 5 openssl s_client -starttls postgres -connect $gw_ip:6432 2>/dev/null | openssl x509 -noout -subject | grep -q db-second.example"
check "and log in (channel binding on the new one)" bash -c "[ \"\$(PGPASSWORD=acme-password-123 psql 'host=$gw_ip port=6432 user=acme_admin dbname=acme sslmode=require' -XAtc 'SELECT id FROM t')\" = 7 ]"
wait "$held"
check "a session open across the renewal carries on" bash -c "tail -1 '$work/held.out' | grep -qx 7"
gw_pid_after=$(on gateway 'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = rasterizeddb_ga ] && echo ${p#/proc/}; done' | head -1)
check "the gateway did not restart" test -n "$gw_pid_before" -a "$gw_pid_before" = "$gw_pid_after"

echo
echo "$pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "--- shard log"; on shard0 "tail -20 /var/lib/rasterizeddb/service.log" 2>/dev/null
  echo "--- gateway log"; on gateway "tail -20 /var/lib/rdb-gateway/service.log" 2>/dev/null
fi
[ "$fail" = 0 ]
