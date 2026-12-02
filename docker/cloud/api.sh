#!/usr/bin/env bash
# One call to the gateway's configuration API, with its token:
#
#   ./api.sh GET /v1/shards
#   ./api.sh GET /v1/shards/1/tenants
#   ./api.sh PATCH /v1/shards/1/tenants/acme '{"features": {"kv": false}}'
#
# Env: RDB_CLOUD_API (http://127.0.0.1:9102), RDB_CLOUD_TOKEN (read from the
# gateway container when unset). Exits non-zero on a non-2xx answer.
set -euo pipefail
cd "$(dirname "$0")"
[ $# -ge 2 ] || { sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
method=$1 path=$2 body=${3:-}
url=${RDB_CLOUD_API:-http://127.0.0.1:${RDB_CLOUD_API_PORT:-9102}}
token=${RDB_CLOUD_TOKEN:-$(docker compose exec -T gateway cat /state/secrets/api.token | tr -d '\n')}
args=(-sS -X "$method" -H "Authorization: Bearer $token" -w '\n%{http_code}')
[ -n "$body" ] && args+=(-H 'Content-Type: application/json' --data-binary "$body")
out=$(curl "${args[@]}" "$url$path")
code=${out##*$'\n'}
out=${out%$'\n'*}
if command -v jq >/dev/null; then jq . <<<"$out" 2>/dev/null || echo "$out"; else echo "$out"; fi
[ "${code:0:1}" = 2 ] || { echo "HTTP $code" >&2; exit 1; }
