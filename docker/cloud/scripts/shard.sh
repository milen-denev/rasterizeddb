#!/usr/bin/env bash
# A shard: the enterprise server in strict tenant mode, serving the ranges
# the map gives SHARD_ID, reached by the gateway over rshard (mTLS) on 7700.
#
# The same script runs a shard in the test containers and on a real host
# (deploy/cloud/install.sh): RDB_STATE is where its certificates, secrets
# and map are (/state, /etc/rasterizeddb), RDB_DATA where it keeps its data,
# SHARD_LISTEN_ADDR / SHARD_LOCAL_ADDR what its rshard port and its own
# operator ports bind (on a host: the private address, and loopback).
set -euo pipefail
: "${SHARD_ID:?set SHARD_ID}"
S=${RDB_STATE:-/state}
D=${RDB_DATA:-/var/lib/rasterizeddb}
local_addr=${SHARD_LOCAL_ADDR:-0.0.0.0}
# host:port, an IPv6 address in brackets ([2001:db8::7]:7700): the
# gateways reach shards over public IPv6 (no IPv4 to pay for).
with_port() { case "$1" in *:*) case "$1" in \[*) echo "$1:$2" ;; *) echo "[$1]:$2" ;; esac ;; *) echo "$1:$2" ;; esac; }
# SHARD_PORT, SHARD_PG_PORT, SHARD_NATIVE_PORT: other ports, for several
# shards on one machine.
listen=$(with_port "${SHARD_LISTEN_ADDR:-0.0.0.0}" "${SHARD_PORT:-7700}")
# The map is the shard's own from its first start on: a later SHARD MAP
# INSTALL writes it here, not into the shared state.
[ -f "$D/cluster.map" ] || cp "$S/cluster.map" "$D/cluster.map"
RASTERIZEDDB_PG_PASSWORD=$(cat "$S/secrets/operator_password")
export RASTERIZEDDB_PG_PASSWORD

# Backups: every shard to its own prefix of one bucket (S3_BUCKET, empty
# turns them off). A snapshot every S3_SNAPSHOT_SECS, the log shipped every
# S3_WAL_FLUSH_SECS (the most a restore can lose), S3_RETAIN snapshots kept.
# The shard starts even when the store does not answer and holds its log
# until it does.
backup=()
# The deployment's S3 keys sign its backups and its S3 key/value store
# (kv_s3), so they are in the environment whenever they exist, backups on
# or off.
if [ -f "$S/secrets/s3_secret_key" ]; then
  AWS_ACCESS_KEY_ID=$(cat "$S/secrets/s3_access_key")
  AWS_SECRET_ACCESS_KEY=$(cat "$S/secrets/s3_secret_key")
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
fi
if [ -n "${S3_BUCKET:-}" ] && [ -f "$S/secrets/s3_secret_key" ]; then
  backup=(--s3-bucket "$S3_BUCKET" --s3-prefix "${S3_PREFIX:-shard$SHARD_ID}" --s3-region "${S3_REGION:-us-east-1}"
    --s3-snapshot-interval-secs "${S3_SNAPSHOT_SECS:-21600}" --s3-wal-flush-secs "${S3_WAL_FLUSH_SECS:-60}"
    --s3-retain-snapshots "${S3_RETAIN:-14}" --s3-start-offline)
  # No endpoint: AWS's regional one. MinIO, RustFS and the like want
  # path-style requests (S3_PATH_STYLE=1).
  [ -z "${S3_ENDPOINT:-}" ] || backup+=(--s3-endpoint "$S3_ENDPOINT")
  [ "${S3_PATH_STYLE:-0}" != 1 ] || backup+=(--s3-path-style)
fi

# MySQL / MariaDB and SQL Server clients, on the private address (only the
# gateways reach it: each deployment has its own forwarded port there), TLS
# required. SHARD_MYSQL=0 / SHARD_MSSQL=0 turn either off.
fronts=()
priv=${SHARD_LISTEN_ADDR:-}
# They bind "addr:port": an IPv6 address goes in brackets.
case "$priv" in *:*) priv="[${priv#[}"; priv="${priv%]}]" ;; esac
if [ -n "$priv" ] && [ "${SHARD_MYSQL:-1}" = 1 ]; then
  fronts+=(--mysql-port "${SHARD_MYSQL_PORT:-3306}" --mysql-addr "$priv" --mysql-tls require)
fi
if [ -n "$priv" ] && [ "${SHARD_MSSQL:-1}" = 1 ]; then
  fronts+=(--mssql-port "${SHARD_MSSQL_PORT:-1433}" --mssql-addr "$priv" --mssql-tls require)
fi

exec rasterizeddb_core_enterprise \
  --enterprise-config "${ENTERPRISE_CONFIG:-/etc/rdb-cloud/shard.conf}" \
  --location "$D/data" \
  --protocol both --pg-addr "$local_addr" --pg-port "${SHARD_PG_PORT:-5432}" --rdb-addr "$local_addr" --rdb-port "${SHARD_NATIVE_PORT:-61170}" \
  --role shard --cluster-map "$D/cluster.map" --shard-id "$SHARD_ID" --cluster-id "$(cat "$S/cluster.id")" \
  --shard-listen "$listen" \
  --shard-cert "$S/tls/shard$SHARD_ID.pem" --shard-key "$S/tls/shard$SHARD_ID.key" \
  --gateway-ca "$S/tls/ca.pem" --peer-ca "$S/tls/ca.pem" \
  --log-level "${LOG_LEVEL:-warn}" "${backup[@]}" "${fronts[@]}" "$@"
