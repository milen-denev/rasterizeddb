#!/bin/bash
# Runs the tests that need a filesystem that can encrypt (docs/customer-keys.md):
# a fresh ext4 image made with `-O encrypt`, loop-mounted in a privileged
# container, the test binary run there as an ordinary user (fscrypt v2 keys
# need no privilege, and production does not run as root).
#
# Usage: docker/tde/run-fscrypt-tests.sh <test-binary> [test filter and flags...]
#   e.g. docker/tde/run-fscrypt-tests.sh target/debug/deps/rasterizeddb_core-<hash> tde_ --test-threads 2
#
# Needs docker and the ubuntu:26.04 image for the mount tools; the binary runs
# under the host's own loader and libraries (mounted read-only), so a host
# glibc newer than the image's does not matter. The image lives in a
# temporary directory removed on exit;
# RDB_TDE_TEST_IMAGE lets the at-rest tests scan it for plaintext.
set -u
bin=$(realpath "$1"); shift
work=$(mktemp -d "${TMPDIR:-/tmp}/rdb-fscrypt.XXXXXX")
trap 'rm -rf "$work"' EXIT
truncate -s "${RDB_TDE_IMAGE_SIZE:-3G}" "$work/img"
mkfs.ext4 -q -F -O encrypt "$work/img" || exit 1
uid=$(id -u); gid=$(id -g)
docker run --rm --privileged \
  -v "$work:/w" -v "$bin:/t/tests:ro" -v /usr/lib:/host/usr/lib:ro \
  -e RUST_BACKTRACE=1 ${RUST_LOG:+-e RUST_LOG} \
  ubuntu:26.04 bash -c '
    set -u
    mkdir -p /mnt/e && mount -o loop /w/img /mnt/e || exit 1
    mkdir -p /mnt/e/t /tmp/u && chown '"$uid:$gid"' /mnt/e/t /tmp/u
    cd /tmp/u
    setpriv --reuid='"$uid"' --regid='"$gid"' --clear-groups \
      env HOME=/tmp/u TMPDIR=/tmp/u RDB_TDE_TEST_DIR=/mnt/e/t RDB_TDE_REQUIRE=1 RDB_TDE_TEST_IMAGE=/w/img \
      /host/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 --library-path /host/usr/lib/x86_64-linux-gnu /t/tests "$@"
    rc=$?
    umount /mnt/e
    exit $rc
  ' _ "$@"
