#!/usr/bin/env bash
# The key service's store: an enterprise server on a unix socket only, no
# port open at all. The key service (user rdb-kms, group rdb-kms) logs in by
# peer authentication as the role rdb-kms; the socket's mode and group admit
# nobody else. Its vault holds the key material under the root key
# (KMS_ROOT_KEY in kms.conf: an HSM or TPM through PKCS#11, tpm:, OVHcloud
# KMS, or a file for development, which needs RDB_VAULT_ALLOW_FILE_KEY=1 here
# too).
#
# Env (install.sh writes /etc/rdb-kms-store/kms-store.env): RDB_DATA,
# STORE_SOCKET, KMS_USER, LOG_LEVEL, and S3_* for backups (the server's own,
# encrypted S3 backup, to a bucket no other service writes).
set -euo pipefail
D=${RDB_DATA:-/var/lib/rdb-kms-store}
S=${RDB_STATE:-/etc/rdb-kms-store}
socket=${STORE_SOCKET:-/run/rdb-kms-store/rdb.sock}
kms_user=${KMS_USER:-rdb-kms}

backup=()
if [ -n "${S3_BUCKET:-}" ] && [ -f "$S/secrets/s3_secret_key" ]; then
  AWS_ACCESS_KEY_ID=$(cat "$S/secrets/s3_access_key")
  AWS_SECRET_ACCESS_KEY=$(cat "$S/secrets/s3_secret_key")
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
  backup=(--s3-bucket "$S3_BUCKET" --s3-prefix "${S3_PREFIX:-kms}" --s3-region "${S3_REGION:-us-east-1}"
    --s3-snapshot-interval-secs "${S3_SNAPSHOT_SECS:-21600}" --s3-wal-flush-secs "${S3_WAL_FLUSH_SECS:-60}"
    --s3-retain-snapshots "${S3_RETAIN:-14}" --s3-start-offline)
  [ -z "${S3_ENDPOINT:-}" ] || backup+=(--s3-endpoint "$S3_ENDPOINT")
  [ "${S3_PATH_STYLE:-0}" != 1 ] || backup+=(--s3-path-style)
fi

# The audit ledger's head anchored outside this host (S3 Object Lock or an
# append-only directory): a rollback of the whole store then shows, even to
# someone holding this host. ANCHORS is a sink list (s3://bucket/prefix,
# dir:/path); writes are refused while anchoring fails (fail closed).
if [ -n "${ANCHORS:-}" ]; then
  export RDB_LEDGER_ANCHORS="$ANCHORS"
  [ -z "${S3_ENDPOINT:-}" ] || export RDB_LEDGER_S3_ENDPOINT="$S3_ENDPOINT"
  export AWS_REGION="${S3_REGION:-us-east-1}"
  export RDB_LEDGER_ANCHOR_LOCK_DAYS="${ANCHOR_LOCK_DAYS:-400}"
fi

# More of the server's arguments (install.sh --store-arg): replication to a
# standby's store. Split on spaces; none of them takes a value with one.
extra=()
[ -z "${STORE_ARGS:-}" ] || read -r -a extra <<< "$STORE_ARGS"

exec rasterizeddb_core_enterprise \
  --location "$D/data" \
  --protocol rastcp --rdb-tcp off \
  --rdb-socket "$socket" --rdb-socket-auth peer --rdb-user "$kms_user" \
  --socket-mode 660 --socket-group "$kms_user" \
  --log-level "${LOG_LEVEL:-warn}" "${backup[@]}" "${extra[@]}" "$@"
