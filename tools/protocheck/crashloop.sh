#!/bin/bash
# Bank transfers over all four protocols while the server is SIGKILLed and
# restarted at random moments; after every restart, the invariant and every
# acknowledged commit are verified.
#   crashloop.sh BIN WORK_DIR ROUNDS [extra server flags…]
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
BIN=$1 WORK=$2 ROUNDS=$3; shift 3
PC=${PROTOCHECK:-$HERE/target/debug/protocheck}
SOCK=/var/tmp/pck-crash PORT=55471
mkdir -p "$WORK"; rm -rf "$WORK/data" "$SOCK"; : > "$WORK/acks.txt"
LOG=$WORK/server.log
COMMON="--sock-dir $SOCK --pg-port $PORT"
"$HERE/server.sh" start "$BIN" "$WORK/data" "$SOCK" $PORT "$LOG" "$@" > /dev/null || exit 1
$PC bank --mode init --accounts 40 $COMMON || exit 1
fail=0
for r in $(seq 1 "$ROUNDS"); do
  $PC bank --mode run --secs 25 --workers 3 --accounts 40 --acklog "$WORK/acks.txt" $COMMON > "$WORK/run-$r.txt" 2>&1 &
  RUN=$!
  timeout "$(( RANDOM % 15 + 3 ))" tail -f /dev/null
  "$HERE/server.sh" kill9 "$SOCK" $PORT
  echo "== round $r: killed at $(date +%T)" >> "$LOG"
  timeout 1 tail -f /dev/null
  if ! "$HERE/server.sh" start "$BIN" "$WORK/data" "$SOCK" $PORT "$LOG" "$@" > /dev/null; then
    echo "round $r: RESTART FAILED"; fail=1; break
  fi
  wait $RUN
  tail -1 "$WORK/run-$r.txt"
  if ! $PC bank --mode verify --accounts 40 --acklog "$WORK/acks.txt" $COMMON > "$WORK/verify-$r.txt" 2>&1; then
    echo "round $r: VERIFY FAILED"; cat "$WORK/verify-$r.txt"; fail=1; break
  fi
  tail -1 "$WORK/verify-$r.txt"
done
"$HERE/server.sh" stop "$SOCK" $PORT
grep -a -m5 panicked "$LOG" && fail=1
exit $fail
