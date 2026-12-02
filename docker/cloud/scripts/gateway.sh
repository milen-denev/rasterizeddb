#!/usr/bin/env bash
# The gateway: every customer logs in here and is locked to the shard its
# database is on (user_routing = require; routes kept by the API).
#
# The same script on a real host (deploy/cloud/install.sh): RDB_STATE and
# RDB_DATA say where the map comes from and where the gateway keeps its own.
set -euo pipefail
S=${RDB_STATE:-/state}
D=${RDB_DATA:-/var/lib/rdb-gateway}
# The gateway writes <map>.epoch beside its map: its own copy.
[ -f "$D/cluster.map" ] || cp "$S/cluster.map" "$D/cluster.map"
mkdir -p "$D/config"
exec rasterizeddb_gateway_enterprise \
  --config "${GATEWAY_CONFIG:-/etc/rdb-cloud/gateway.conf}" \
  --api-operator-database postgres --api-shard-role rasterized \
  --client-stats-roles rasterized \
  --traffic-flush-secs "${RDB_TRAFFIC_FLUSH_SECS:-60}" \
  "$@"
