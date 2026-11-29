#!/usr/bin/env bash
# Builds the two binaries the local cloud runs, inside Ubuntu 26.04 (so they
# run in the images whatever the host's glibc), into docker/cloud/bin/:
#
#   rasterizeddb_core_enterprise     the shard (strict tenant mode, the gate)
#   rasterizeddb_gateway_enterprise  the gateway (per-user shards, the API)
#   rasterizeddb_kms                 the key service (deploy/cloud install.sh kms)
#   native_probe                     a native-protocol client, for smoke.sh
#
# Env: PROFILE (dev_opt3: thin LTO, a few minutes; `release` is what ships,
# fat LTO, much longer), JOBS (6), CLOUD_TARGET (target/cloud-u2604 under the
# repository: kept between builds, on the repository's disk, not Docker's).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
profile=${PROFILE:-dev_opt3}
jobs=${JOBS:-6}
target=${CLOUD_TARGET:-$root/target/cloud-u2604}
mkdir -p "$target" "$here/bin"

docker build -q -t rdb-cloud-builder:local -f "$here/Dockerfile.builder" "$here" >/dev/null

# One heavy job at a time on a shared machine, when the lock wrapper is here.
heavy=()
for h in "$root/.claude/heavy/rdb-heavy" "$root/../../heavy/rdb-heavy"; do
  [ -x "$h" ] && { heavy=("$h"); break; }
done

"${heavy[@]}" docker run --rm \
  --user "$(id -u):$(id -g)" \
  -e HOME=/home/builder -e CARGO_HOME=/home/builder/.cargo -e RUSTUP_HOME=/home/builder/.rustup \
  -e PATH=/home/builder/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  -e CARGO_TARGET_DIR=/target -e CARGO_PROFILE_DEV_OPT3_DEBUG=0 \
  -v "${CARGO_HOME:-$HOME/.cargo}:/home/builder/.cargo" \
  -v "${RUSTUP_HOME:-$HOME/.rustup}:/home/builder/.rustup" \
  -v "$root:/src" -v "$target:/target" -w /src \
  rdb-cloud-builder:local \
  cargo build --profile "$profile" -j "$jobs" \
    -p rasterizeddb_server --bin rasterizeddb_core_enterprise --features rasterizeddb_server/sharding_2pc \
    -p rasterizeddb_gateway_enterprise --bin rasterizeddb_gateway_enterprise \
    -p rasterizeddb_kms --bin rasterizeddb_kms \
    -p rasterizeddb_client --example native_probe

dir=$profile
[ "$profile" = dev ] && dir=debug
for b in rasterizeddb_core_enterprise rasterizeddb_gateway_enterprise rasterizeddb_kms; do
  install -m 0755 "$target/$dir/$b" "$here/bin/$b"
done
# The smoke test's native client (not in any image).
install -m 0755 "$target/$dir/examples/native_probe" "$here/bin/native_probe"
ls -l "$here/bin"
