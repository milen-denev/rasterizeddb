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
    --s3-retain-snapshots "${S3_RETAIN:-14}" --s3-start-offline
    # Restores the newest backup into a scratch copy beside the data
    # directory every S3_VERIFY_HOURS and verifies every table (0: never). The
    # portal's "Backups proven" reads its outcome; without it a backup that
    # could not be restored went unnoticed.
    --s3-verify-hours "${S3_VERIFY_HOURS:-24}"
    # Files of at least S3_INCREMENTAL_MB leave the snapshot archive and are
    # stored in S3_INCREMENTAL_CHUNK_MB pieces; a later snapshot uploads only
    # the pieces that changed (0: every snapshot is one full archive). The
    # catalogue then needs a build that knows pieces (manifest version 7).
    --s3-incremental-min-mb "${S3_INCREMENTAL_MB:-64}"
    --s3-incremental-chunk-mb "${S3_INCREMENTAL_CHUNK_MB:-32}")
  # No endpoint: AWS's regional one. MinIO, RustFS and the like want
  # path-style requests (S3_PATH_STYLE=1).
  [ -z "${S3_ENDPOINT:-}" ] || backup+=(--s3-endpoint "$S3_ENDPOINT")
  [ "${S3_PATH_STYLE:-0}" != 1 ] || backup+=(--s3-path-style)
fi

# The certificate every client-facing listener below presents: the shard's
# cluster certificate (the one its rshard port has; pki.sh and init.sh sign
# it for server authentication, with the address the gateways dial in its
# names). The server calls it "the PostgreSQL port's" (--pg-cert/--pg-key):
# its Redis, broker, Kafka, AMQP and MQTT listeners use that pair, and so do
# MySQL and SQL Server (they have --mysql-cert / --mssql-cert of their own,
# not given here), and the shard's own PostgreSQL port on loopback. Without
# the pair each of them made a self-signed certificate at every start,
# which nothing can verify. With it a gateway forward in "terminate" mode
# verifies the shard against the cluster CA before it relays a byte
# (rasterizeddb_gateway forward.rs).
front_cert=(--pg-cert "$S/tls/shard$SHARD_ID.pem" --pg-key "$S/tls/shard$SHARD_ID.key")

# MySQL / MariaDB and SQL Server clients, on the private address (only the
# gateways reach it: each deployment has its own forwarded port there), TLS
# required. Their TLS starts inside their own protocol, so their forwards
# stay pass-through: a client sees the shard's certificate (the cluster
# one, see above), not the gateway's, and cannot verify it by the
# gateway's name. SHARD_MYSQL=0 / SHARD_MSSQL=0 turn either off.
fronts=()
priv=${SHARD_LISTEN_ADDR:-}
# They bind "addr:port": an IPv6 address goes in brackets.
case "$priv" in *:*) priv="[${priv#[}"; priv="${priv%]}]" ;; esac
# MySQL and SQL Server clients reach these listeners straight through the
# gateway (their TLS is inside their own protocol), so they see this
# listener's certificate: a neutral self-signed one of its own, made once,
# never the cluster certificate (whose name and address are internal).
sql_cert_mysql=()
sql_cert_mssql=()
sql_pair="$D/sql-front"
if [ ! -s "$sql_pair.pem" ] || [ ! -s "$sql_pair.key" ]; then
  if command -v openssl >/dev/null 2>&1; then
    ( umask 077
      openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
        -subj "/CN=rasterizeddb" -keyout "$sql_pair.key.tmp" -out "$sql_pair.pem.tmp" >/dev/null 2>&1 \
        && mv "$sql_pair.key.tmp" "$sql_pair.key" && mv "$sql_pair.pem.tmp" "$sql_pair.pem" ) || true
  fi
fi
if [ -s "$sql_pair.pem" ] && [ -s "$sql_pair.key" ]; then
  sql_cert_mysql=(--mysql-cert "$sql_pair.pem" --mysql-key "$sql_pair.key")
  sql_cert_mssql=(--mssql-cert "$sql_pair.pem" --mssql-key "$sql_pair.key")
else
  # Without one they would fall back to the cluster certificate: off instead.
  echo "shard.sh: no certificate for the MySQL and SQL Server listeners could be made: they stay off" >&2
  SHARD_MYSQL=0
  SHARD_MSSQL=0
fi
if [ -n "$priv" ] && [ "${SHARD_MYSQL:-1}" = 1 ]; then
  fronts+=(--mysql-port "${SHARD_MYSQL_PORT:-3306}" --mysql-addr "$priv" --mysql-tls require "${sql_cert_mysql[@]}")
fi
if [ -n "$priv" ] && [ "${SHARD_MSSQL:-1}" = 1 ]; then
  fronts+=(--mssql-port "${SHARD_MSSQL_PORT:-1433}" --mssql-addr "$priv" --mssql-tls require "${sql_cert_mssql[@]}")
fi

# Every engine setting is given here, none left to the server's defaults:
# sized from the machine (its cores and memory), or as the customer chose in
# the portal (the agent's ConfigureServer writes these to shard.env).
#
# Sized from the machine:
#  - worker threads: one per core, at least 2 (the server's own default is
#    16 whatever the machine, which on a small one only costs memory);
#  - malloc arenas: two per core under 8 GiB, four per core above (glibc's
#    own is eight per core: freed memory goes back sooner, for a little
#    throughput under many clients);
#  - connections: a quarter of the memory in MiB, 100 to 500;
#  - log between checkpoints: 64 MiB under 8 GiB, 256 MiB above (a larger
#    log is fewer checkpoints and a longer replay after a crash);
#  - open partitions: 1,024 under 4 GiB, 4,096 above;
#  - the query cache, when on: 25,000 entries under 4 GiB, 100,000 above.
# Chosen by the customer (defaults in brackets):
#  - LOW_MEMORY [0]: 1 keeps the B-tree, hash and path indexes on disk
#    behind a small block cache (1/32 of the memory, at least 32 MiB)
#    instead of wholly in RAM, and one arena per core, so more memory is
#    left for in-memory tables and the key/value cache;
#  - INDEX_STORAGE [snapshot]: an open loads the indexes' snapshot instead
#    of rebuilding them from the rows (rebuild);
#  - FILTER [1], FILTER_BLOOM [1]: the bit-level filter index and its span
#    summaries;
#  - QUERY_CACHE [0]: the query result cache;
#  - SYNC_COMMIT [on]: off returns a commit before its sync; an OS crash or
#    a power loss can then lose the last WAL_WRITER_DELAY_MS [200] of
#    commits (never part of one);
#  - WAL_CHECKPOINT_MB: the log between checkpoints, over the sizing above.
# Each machine-sized value above can also be set on its own (empty: sized
# from the machine as above, or by LOW_MEMORY):
#  - SHARD_THREADS, SHARD_MAX_CONNECTIONS, SHARD_MALLOC_ARENAS;
#  - PARTITION_MAX_OPEN: partitions held open at once;
#  - QUERY_CACHE_ENTRIES: the query cache's entry bound;
#  - QUERY_CACHE_MB: the query cache's byte budget (empty: the server's
#    automatic one, 256 MiB or a sixteenth of memory; LOW_MEMORY's is a
#    thirty-second);
#  - INDEX_RESIDENCY: memory, hybrid or disk (LOW_MEMORY's is disk);
#  - INDEX_CACHE_MB: the block cache of hybrid or disk indexes;
#  - KV_MAX_MEMORY (e.g. 256mb), KV_EVICTION: the key/value cache below.
cores=$(nproc 2>/dev/null || echo 2)
mem_mib=$(( $(awk '/^MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo 4194304) / 1024 ))
onoff() { case "${1:-}" in 1|on|true|yes) echo "$2" ;; *) echo "$3" ;; esac; }
threads=${SHARD_THREADS:-$(( cores < 2 ? 2 : cores ))}
conns=$(( mem_mib / 4 )); [ "$conns" -ge 100 ] || conns=100; [ "$conns" -le 500 ] || conns=500
if [ "$mem_mib" -lt 8192 ]; then arenas=$(( cores * 2 )); ckpt_mb=64; else arenas=$(( cores * 4 )); ckpt_mb=256; fi
if [ "$mem_mib" -lt 4096 ]; then parts=1024; qcache=25000; else parts=4096; qcache=100000; fi
ckpt_mb=${WAL_CHECKPOINT_MB:-$ckpt_mb}
parts=${PARTITION_MAX_OPEN:-$parts}; qcache=${QUERY_CACHE_ENTRIES:-$qcache}
sizing=(--concurrent-threads "$threads" --max-connections "${SHARD_MAX_CONNECTIONS:-$conns}"
  --partition-max-open "$parts" --batch-size 10000 --simd auto --tune-allocator false
  --index-storage "${INDEX_STORAGE:-snapshot}"
  --filter "$(onoff "${FILTER:-1}" true false)" --filter-bloom "$(onoff "${FILTER_BLOOM:-1}" true false)"
  --filter-zone-bounds true --filter-backfill true --scan-prefilter true
  --enable-cache "$(onoff "${QUERY_CACHE:-0}" true false)" --cache-size "$qcache"
  --wal-checkpoint-bytes "$(( ckpt_mb * 1048576 ))" --wal-prealloc-kb 1024
  --auto-compact on --query-stats on --json-shadow-tables false
  # A customer's rows never reach the operator's log (a failed INSERT's text).
  --log-statement-values off)
# Durability flags only when the customer chose them: a PROFILE fills what is
# not given, and refuses a given flag that contradicts one it requires
# (rasterizeddb_core --list-profiles), so a default passed here would stop a
# shard under PROFILE=throughput from starting.
[ -n "${SYNC_COMMIT:-}" ] && sizing+=(--synchronous-commit "$(onoff "$SYNC_COMMIT" on off)")
[ -n "${WAL_WRITER_DELAY_MS:-}" ] && sizing+=(--wal-writer-delay-ms "$WAL_WRITER_DELAY_MS")
#  - PROFILE: comma-separated server profiles (mission-critical,
#    high-availability, throughput, analytics, hosted, development); see
#    docs/profiles.md. --log-statement-values off above is explicit, so it
#    holds under every profile (development's "on" does not override it).
[ -n "${PROFILE:-}" ] && sizing+=(--profile "$PROFILE")
#  - WRITE_MIN_FREE_MB: writes that add rows stop with 53100 while the data
#    disk has less free than this; 0 is off. Unset: the profile's, else off.
[ -n "${WRITE_MIN_FREE_MB:-}" ] && sizing+=(--write-min-free "${WRITE_MIN_FREE_MB}MB")
#  - MEMORY_LIMIT_PCT [90; 80 under 4 GiB]: past this share of memory the
#    query cache is dropped, then the statement holding the most memory is ended
#    with 53200, before the out-of-memory killer ends the server; 0 is off.
#    The operator's, not the customer's: on a small machine the killer
#    otherwise takes every database on it down (rdb-465b8dcf, 2026-12-04;
#    on 2026-12-05 the killer struck at 1.68 GB, 90% of that 1.9 GB host,
#    where the kernel and the agent leave no room above the limit). Always
#    given, so it holds under every profile too.
#  - MEMORY_GUARD_DROP_CACHES [on]: off ends a statement at once instead of
#    dropping the query cache first.
if [ "$mem_mib" -lt 4096 ]; then mem_default=80; else mem_default=90; fi
mem_limit=${MEMORY_LIMIT_PCT:-$mem_default}
if [ "$mem_limit" = 0 ]; then sizing+=(--memory-limit 0); else sizing+=(--memory-limit "${mem_limit}%"); fi
sizing+=(--memory-guard-drop-caches "$(onoff "${MEMORY_GUARD_DROP_CACHES:-on}" on off)")
#  - OPS_PORT [9187]: /livez, /readyz and /metrics on loopback, which the
#    host's rdb-agent polls and reports to the portal's watchdog. Explicit,
#    so a profile's own --ops-listen (the same address) cannot disagree.
sizing+=(--ops-listen "127.0.0.1:${OPS_PORT:-9187}")
if [ "${LOW_MEMORY:-0}" = 1 ]; then residency=disk; arenas=$cores; else residency=memory; fi
residency=${INDEX_RESIDENCY:-$residency}
if [ -n "${QUERY_CACHE_MB:-}" ]; then sizing+=(--query-cache-bytes "${QUERY_CACHE_MB}MB")
elif [ "${LOW_MEMORY:-0}" = 1 ]; then qbytes=$(( mem_mib / 32 )); [ "$qbytes" -ge 16 ] || qbytes=16
  sizing+=(--query-cache-bytes "${qbytes}MB"); fi
sizing+=(--malloc-arenas "${SHARD_MALLOC_ARENAS:-$arenas}" --index-residency "$residency")
case "$residency" in
  # Disk: 1/32 of the memory, at least 32 MiB; hybrid: 1/8, at least 64.
  disk) icache=$(( mem_mib / 32 )); [ "$icache" -ge 32 ] || icache=32
    sizing+=(--index-cache-mb "${INDEX_CACHE_MB:-$icache}" --index-delta-mb 16) ;;
  hybrid) icache=$(( mem_mib / 8 )); [ "$icache" -ge 64 ] || icache=64
    sizing+=(--index-cache-mb "${INDEX_CACHE_MB:-$icache}" --index-delta-mb 64) ;;
esac
echo "shard.sh: $cores core(s), $mem_mib MiB: ${sizing[*]}" >&2

# Redis (the key/value cache), the message broker's own protocol, Kafka,
# AMQP 0-9-1 and MQTT: on the private address, TLS on (from the first byte,
# with the cluster certificate above), a login of the form role@database
# picks the database. Each deployment has its own forwarded port for each
# on the gateways, in "terminate" mode: the gateway shows the client its
# public certificate and verifies this shard's. Kafka clients reconnect to the
# address the broker advertises: the deployment's gateway host and port
# (KAFKA_ADVERTISED_HOST/PORT, set by the portal); without it Kafka stays
# off. SHARD_KV=0 / SHARD_BROKER=0 turn the groups off.
# The key/value cache: a quarter of the memory (half in low-memory mode),
# saved to disk every 5 minutes and at a clean stop, and full rather than
# silently evicting (noeviction: a write past the bound fails).
# These bind (address, port) as given: an IPv6 address without brackets.
bare=${SHARD_LISTEN_ADDR:-}; bare=${bare#[}; bare=${bare%]}
if [ -n "$bare" ] && [ "${SHARD_KV:-1}" = 1 ]; then
  kv_mib=$(( mem_mib / 4 )); [ "${LOW_MEMORY:-0}" != 1 ] || kv_mib=$(( mem_mib / 2 ))
  fronts+=(--kv-port "${SHARD_KV_PORT:-6379}" --kv-addr "$bare" --kv-tls on --kv-auth password
    --kv-max-memory "${KV_MAX_MEMORY:-${kv_mib}mb}" --kv-eviction "${KV_EVICTION:-noeviction}" --kv-persist --kv-save-interval-secs 300)
fi
if [ -n "$bare" ] && [ "${SHARD_BROKER:-1}" = 1 ]; then
  fronts+=(--broker-port "${SHARD_BROKER_PORT:-7171}" --broker-addr "$bare" --broker-tls on --broker-auth password
    --amqp-port "${SHARD_AMQP_PORT:-5672}" --amqp-addr "$bare" --amqp-tls on --amqp-auth password
    --mqtt-port "${SHARD_MQTT_PORT:-1883}" --mqtt-addr "$bare" --mqtt-tls on --mqtt-auth password)
  if [ -n "${KAFKA_ADVERTISED_HOST:-}" ] && [ -n "${KAFKA_ADVERTISED_PORT:-}" ]; then
    fronts+=(--kafka-port "${SHARD_KAFKA_PORT:-9092}" --kafka-addr "$bare" --kafka-tls on
      --kafka-advertised-host "$KAFKA_ADVERTISED_HOST" --kafka-advertised-port "$KAFKA_ADVERTISED_PORT")
  fi
fi

# The ledger, hardened and ready to use (CREATE LEDGER TABLE, vaults):
#  - its hash chains on the root disk, never the device the data is on;
#  - every chain head anchored to the deployment's own Object Lock bucket
#    (<machine>-ledger, made with the deployment): an anchor cannot be
#    rewritten or deleted before its lock ends, by anyone, so a rollback of
#    the whole server shows. Anchored within a minute of a write; a ledger
#    write is refused while anchoring fails (fail closed).
# LEDGER_BUCKET (shard.env, written once the bucket exists) names it;
# without it nothing is anchored. LEDGER_ANCHORS=0 turns anchoring off.
if [ -d /var/lib/rasterizeddb-ledger ] && [ -w /var/lib/rasterizeddb-ledger ]; then
  export RDB_LEDGER_DIR=/var/lib/rasterizeddb-ledger
fi
ledger_bucket=${LEDGER_BUCKET:-}
if [ "${LEDGER_ANCHORS:-1}" = 1 ] && [ -n "$ledger_bucket" ] && [ -n "${AWS_ACCESS_KEY_ID:-}" ] && [ -n "${S3_ENDPOINT:-}" ]; then
  export RDB_LEDGER_ANCHORS="s3://$ledger_bucket/shard$SHARD_ID"
  export RDB_LEDGER_S3_ENDPOINT="$S3_ENDPOINT" AWS_REGION="${S3_REGION:-us-east-1}"
  export RDB_LEDGER_ANCHOR_LOCK_DAYS="${LEDGER_LOCK_DAYS:-400}"
fi

# An update by hand-over (SIGUSR2, docs/zero-downtime.md): open transactions
# have HANDOVER_DRAIN_SECS [10] to end, and the new process HANDOVER_OPEN_SECS
# [45] to open the data and serve before the old one takes it back. Short,
# because the gateways hold the shard's clients meanwhile. Given only to a
# server that knows them: one before 1.2.10 does not start with them.
handover=()
if rasterizeddb_core_enterprise --supports handover >/dev/null 2>&1; then
  handover=(--handover-drain-secs "${HANDOVER_DRAIN_SECS:-10}" --handover-open-secs "${HANDOVER_OPEN_SECS:-45}")
fi

exec rasterizeddb_core_enterprise \
  --enterprise-config "${ENTERPRISE_CONFIG:-/etc/rdb-cloud/shard.conf}" \
  --location "$D/data" \
  --protocol both --pg-addr "$local_addr" --pg-port "${SHARD_PG_PORT:-5432}" --rdb-addr "$local_addr" --rdb-port "${SHARD_NATIVE_PORT:-61170}" \
  --role shard --cluster-map "$D/cluster.map" --shard-id "$SHARD_ID" --cluster-id "$(cat "$S/cluster.id")" \
  --shard-listen "$listen" \
  --shard-cert "$S/tls/shard$SHARD_ID.pem" --shard-key "$S/tls/shard$SHARD_ID.key" \
  --gateway-ca "$S/tls/ca.pem" --peer-ca "$S/tls/ca.pem" \
  "${front_cert[@]}" \
  --log-level "${LOG_LEVEL:-warn}" "${backup[@]}" "${fronts[@]}" "${sizing[@]}" "${handover[@]}" "$@"
