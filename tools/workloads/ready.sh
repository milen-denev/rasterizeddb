#!/usr/bin/env bash
. "$(dirname "$0")/common.sh"
read -r port user <<<"$(target_conn "$1")"
exec python3 -I "$here/ready.py" "$WORK/sock/.s.PGSQL.$port" "$user"
