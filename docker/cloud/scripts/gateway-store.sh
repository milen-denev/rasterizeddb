#!/usr/bin/env bash
# The gateway's configuration store: a RasterizedDB server beside the
# gateway, holding what its configuration API keeps (settings, routes, the
# audit, the traffic ledger, the client statistics' history).
#
# It serves a unix socket only: no TCP port at all (--rdb-tcp off), the
# socket 0600 in a 0700 directory, so only the service user (the gateway's)
# reaches it, and that is the whole of its login (--rdb-socket-auth trust).
# The gateway names it with `config_store = unix:<socket>`.
#
# RDB_DATA/config is the data directory: the one the gateway's embedded
# store kept before, which this server opens as it is.
set -euo pipefail
D=${RDB_DATA:-/var/lib/rdb-gateway}
sock=${GATEWAY_STORE_SOCKET:-/run/rdb-gateway-store/store.sock}
mkdir -p "$D/config" "$(dirname "$sock")"
chmod 0700 "$D/config" "$(dirname "$sock")"
# Small and quiet: a few rows a minute. Indexes stay on disk and four
# allocator arenas are plenty.
exec rasterizeddb_core_enterprise \
  --location "$D/config" \
  --protocol rastcp --rdb-tcp off \
  --rdb-socket "$sock" --rdb-socket-auth trust --socket-mode 0600 \
  --malloc-arenas 4 --index-residency disk \
  --log-level "${LOG_LEVEL:-warn}" "$@"
