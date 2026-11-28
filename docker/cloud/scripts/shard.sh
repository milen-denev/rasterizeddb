#!/usr/bin/env bash
# A shard: the enterprise server in strict tenant mode, serving the ranges
# the map gives SHARD_ID, reached by the gateway over rshard (mTLS) on 7700.
set -euo pipefail
: "${SHARD_ID:?set SHARD_ID}"
S=/state
D=/var/lib/rasterizeddb
# The map is the shard's own from its first start on: a later SHARD MAP
# INSTALL writes it here, not into the shared state.
[ -f "$D/cluster.map" ] || cp "$S/cluster.map" "$D/cluster.map"
RASTERIZEDDB_PG_PASSWORD=$(cat "$S/secrets/operator_password")
export RASTERIZEDDB_PG_PASSWORD
exec rasterizeddb_core_enterprise \
  --enterprise-config "${ENTERPRISE_CONFIG:-/etc/rdb-cloud/shard.conf}" \
  --location "$D/data" \
  --protocol both --pg-addr 0.0.0.0 --pg-port 5432 --rdb-addr 0.0.0.0 --rdb-port 61170 \
  --role shard --cluster-map "$D/cluster.map" --shard-id "$SHARD_ID" --cluster-id "$(cat "$S/cluster.id")" \
  --shard-listen 0.0.0.0:7700 \
  --shard-cert "$S/tls/shard$SHARD_ID.pem" --shard-key "$S/tls/shard$SHARD_ID.key" \
  --gateway-ca "$S/tls/ca.pem" --peer-ca "$S/tls/ca.pem" \
  --log-level "${LOG_LEVEL:-warn}" "$@"
