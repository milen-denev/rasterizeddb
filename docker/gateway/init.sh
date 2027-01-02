#!/usr/bin/env bash
# Makes what the server and its gateway know each other by, once, in /state
# (a second run leaves it): a private CA, a certificate for each, the
# cluster's id and a map with one shard, the server.
set -euo pipefail
S=/state
if [ -f "$S/.ready" ]; then
  echo "rdb-gateway-init: $S already made, left as it is"
  exit 0
fi
umask 077
mkdir -p "$S/tls"
# The CA's key and the requests stay in the container's own /tmp: nothing is
# signed again, so they go with it.
work=$(mktemp -d)
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=rasterizeddb local CA" \
  -keyout "$work/ca.key" -out "$S/tls/ca.pem" 2>/dev/null
for name in server gateway; do
  printf 'subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n' \
    "$name" > "$work/$name.ext"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$name" -keyout "$S/tls/$name.key" -out "$work/$name.csr" 2>/dev/null
  openssl x509 -req -in "$work/$name.csr" -CA "$S/tls/ca.pem" -CAkey "$work/ca.key" -CAcreateserial \
    -CAserial "$work/ca.srl" -days 3650 -extfile "$work/$name.ext" -out "$S/tls/$name.pem" 2>/dev/null
done
openssl rand -hex 16 > "$S/cluster.id"
printf 'rasterizeddb shard map\nformat 1\ncluster %s\nepoch 1\nroute_v 1\nshard 0 server:7700\nrange 0x0 0\n' \
  "$(cat "$S/cluster.id")" > "$S/cluster.map"
openssl rand -hex 32 > "$S/login_salt"
touch "$S/.ready"
echo "rdb-gateway-init: made in $S"
