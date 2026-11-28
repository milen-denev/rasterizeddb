#!/usr/bin/env bash
# The gateway: every customer logs in here and is locked to the shard its
# database is on (user_routing = require; routes kept by the API).
set -euo pipefail
S=/state
D=/var/lib/rdb-gateway
# The gateway writes <map>.epoch beside its map: its own copy.
[ -f "$D/cluster.map" ] || cp "$S/cluster.map" "$D/cluster.map"
mkdir -p "$D/config"
exec rasterizeddb_gateway_enterprise \
  --config "${GATEWAY_CONFIG:-/etc/rdb-cloud/gateway.conf}" \
  --api-operator-database postgres --api-shard-role rasterized \
  --client-stats-roles rasterized \
  "$@"
