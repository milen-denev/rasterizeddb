#!/bin/bash
# Measures what a customer-controlled database's at-rest encryption costs
# (docs/customer-keys.md §7): the repo's own drivers (profile_rw: insert,
# point read, scan; durability_bench: WAL appends, multi-row inserts) on one
# ext4 -O encrypt image, against a plain directory and an fscrypt directory
# (the policy core::tde sets), interleaved, each run cold (page cache
# dropped) and warm.
#
# Usage: docker/tde/bench-fscrypt.sh <dir with profile_rw and durability_bench> [rows] [rounds]
# The image lives under $RDB_TDE_BENCH_DIR (default $HOME/.cache), removed on exit.
set -u
bins=$(realpath "$1"); rows=${2:-500000}; rounds=${3:-3}
here=$(dirname "$(realpath "$0")")
base=${RDB_TDE_BENCH_DIR:-$HOME/.cache}
work=$(mktemp -d "$base/rdb-tde-bench.XXXXXX")
trap 'rm -rf "$work"' EXIT
truncate -s 6G "$work/img"
mkfs.ext4 -q -F -O encrypt "$work/img" || exit 1
uid=$(id -u); gid=$(id -g)
docker run --rm --privileged \
  -v "$work:/w" -v "$bins:/b:ro" -v "$here:/h:ro" -v /usr/lib:/host/usr/lib:ro \
  rust:1-trixie bash -c '
    set -u
    mkdir -p /mnt/e && mount -o loop /w/img /mnt/e || exit 1
    chown '"$uid:$gid"' /mnt/e
    L="/host/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 --library-path /host/usr/lib/x86_64-linux-gnu"
    as_user() { setpriv --reuid='"$uid"' --regid='"$gid"' --clear-groups env HOME=/tmp "$@"; }
    drop() { sync; echo 3 > /proc/sys/vm/drop_caches; }
    # One keyring for both: the key is added by the user that runs the drivers.
    as_user bash -c "python3 /h/fscrypt_dir.py /mnt/e/enc > /dev/null && mkdir /mnt/e/plain" || exit 1
    for round in $(seq 1 '"$rounds"'); do
      for kind in plain enc; do
        d=/mnt/e/$kind/r$round; as_user mkdir -p $d
        echo "== round $round $kind"
        echo "-- write (synchronous_commit off)"; as_user $L /b/profile_rw write --dir $d/rw --rows '"$rows"' --sync off 2>&1 | grep "write done"
        echo "-- write (synchronous_commit on)"; as_user $L /b/profile_rw write --dir $d/sync --rows 5000 2>&1 | grep "write done"
        for w in point scan; do
          drop; echo "-- cold $w"; as_user $L /b/profile_rw read --dir $d/rw --iters 1 --workload $w 2>&1 | grep "read\["
          echo "-- warm $w"; as_user $L /b/profile_rw read --dir $d/rw --iters 20 --workload $w 2>&1 | grep "read\["
        done
        echo "-- appends"; as_user $L /b/durability_bench appends --dir $d/wal --secs 3 2>&1 | tail -1
        echo "-- insert"; as_user $L /b/durability_bench insert --dir $d/ins --rows 10000 --iters 10 2>&1 | tail -1
      done
    done
    umount /mnt/e
  '
