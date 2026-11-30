#!/bin/sh
# Makes the backup bucket in the store once: a second run finds it there.
# BUCKET empty: backups are off, nothing to make.
set -eu
[ -n "${BUCKET:-}" ] || exit 0
key=$(cat /state/secrets/s3_access_key)
secret=$(cat /state/secrets/s3_secret_key)
code=$(curl -sS -o /tmp/answer -w '%{http_code}' --aws-sigv4 aws:amz:us-east-1:s3 \
  --user "$key:$secret" -X PUT "http://s3:9000/$BUCKET")
case "$code" in
  200) echo "s3-bucket: $BUCKET made" ;;
  409) echo "s3-bucket: $BUCKET already there" ;;
  *) echo "s3-bucket: making $BUCKET answered HTTP $code"; cat /tmp/answer; exit 1 ;;
esac
