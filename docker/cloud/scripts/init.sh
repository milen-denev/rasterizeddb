#!/usr/bin/env bash
# Makes the cluster's shared state in /state once (a second run leaves it):
#   cluster.id, cluster.map      the cluster and its shards (shard<N>:7700)
#   tls/ca.pem, tls/<name>.pem   a private CA; a certificate per shard and one
#                                for the gateway (server and client auth)
#   secrets/operator_password    the shards' bootstrap role `rasterized`
#   secrets/api.token            the gateway configuration API's bearer token
#   secrets/s3_access_key,       the backup store's credentials (the store and
#   secrets/s3_secret_key        every shard read them)
# SHARDS (3) is how many shards the map lists.
set -euo pipefail
S=/state
shards=${SHARDS:-3}

# The backup store's keys: made on their own, so a state made before backups
# existed gains them without anything else changing.
s3_keys() {
  [ -f "$S/secrets/s3_secret_key" ] && return 0
  (umask 077
   printf 'rdb%s' "$(openssl rand -hex 8)" > "$S/secrets/s3_access_key"
   openssl rand -base64 30 | tr -d '\n/+=' > "$S/secrets/s3_secret_key")
  chown 10001:10001 "$S"/secrets/s3_*
  chmod 600 "$S"/secrets/s3_*
  echo "rdb-cloud-init: backup store keys made"
}

if [ -f "$S/.ready" ]; then
  s3_keys
  echo "rdb-cloud-init: $S already made (cluster $(cat "$S/cluster.id")), left as it is"
  exit 0
fi
umask 077
mkdir -p "$S/tls" "$S/secrets"
cd "$S/tls"

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=rdb-cloud local CA" \
  -keyout ca.key -out ca.pem 2>/dev/null
cert() {
  local name=$1 san=$2
  printf 'subjectAltName=%s\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n' "$san" > "$name.ext"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$name" -keyout "$name.key" -out "$name.csr" 2>/dev/null
  openssl x509 -req -in "$name.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 825 \
    -extfile "$name.ext" -out "$name.pem" 2>/dev/null
  rm -f "$name.csr" "$name.ext"
}
for ((n = 0; n < shards; n++)); do
  cert "shard$n" "DNS:shard$n,DNS:localhost,IP:127.0.0.1"
done
cert gateway "DNS:gateway,DNS:localhost,IP:127.0.0.1"
rm -f ca.key ca.srl   # nothing signs again: a new shard means a new init

openssl rand -hex 16 > "$S/cluster.id"
{
  echo "rasterizeddb shard map"
  echo "format 1"
  echo "cluster $(cat "$S/cluster.id")"
  echo "epoch 1"
  echo "route_v 1"
  for ((n = 0; n < shards; n++)); do echo "shard $n shard$n:7700"; done
  blocks=$((1 << 48))
  for ((n = 0; n < shards; n++)); do printf 'range 0x%x %d\n' $((blocks * n / shards)) "$n"; done
} > "$S/cluster.map"

openssl rand -base64 33 | tr -d '\n/+=' > "$S/secrets/operator_password"
openssl rand -hex 32 > "$S/secrets/api.token"
s3_keys

chown -R 10001:10001 "$S"
chmod 700 "$S" "$S/tls" "$S/secrets"
chmod 600 "$S"/tls/*.key "$S"/secrets/*
chmod 644 "$S"/tls/*.pem "$S/cluster.map" "$S/cluster.id"
touch "$S/.ready"
echo "rdb-cloud-init: cluster $(cat "$S/cluster.id") with $shards shards made in $S"
