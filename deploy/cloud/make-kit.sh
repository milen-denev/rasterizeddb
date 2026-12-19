#!/usr/bin/env bash
# Makes the kit install.sh installs from: the binaries (shard, gateway, key service), built inside
# Ubuntu 26.04 so they run on its hosts and later ones (docker/cloud/build.sh,
# PROFILE=release by default here), the start scripts, the configs and the
# systemd units, as one directory and a tarball beside it:
#
#   ./make-kit.sh [OUT]      # OUT defaults to ./kit
#
# Then, per host: scp -r kit/ <host's bundle from pki.sh> host: and run
# install.sh there. The binaries need glibc 2.42 or later (Ubuntu 26.04);
# build on an older release (BASE in build.sh) for older hosts.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
out=${1:-$here/kit}
# NO_BUILD=1 takes the binaries already in docker/cloud/bin (for a test).
[ "${NO_BUILD:-0}" = 1 ] || PROFILE=${PROFILE:-release} "$repo/docker/cloud/build.sh"
rm -rf "$out"
mkdir -p "$out/bin" "$out/scripts" "$out/config" "$out/systemd"
cp "$repo/docker/cloud/bin/rasterizeddb_core_enterprise" "$repo/docker/cloud/bin/rasterizeddb_gateway_enterprise" "$out/bin/"
# The key service (install.sh kms), when build.sh made it.
[ ! -x "$repo/docker/cloud/bin/rasterizeddb_kms" ] || cp "$repo/docker/cloud/bin/rasterizeddb_kms" "$out/bin/"
cp "$repo/docker/cloud/scripts/shard.sh" "$repo/docker/cloud/scripts/gateway.sh" "$here/scripts/kms-store.sh" "$here/scripts/net-rps.sh" "$out/scripts/"
cp "$repo/docker/cloud/config/shard.conf" "$here/config/gateway.conf.in" "$here/config/kms.conf.in" "$here/config/99-rdb-kms.sysctl.conf" "$here/config/99-rdb-kms.grub.cfg" "$here/config/90-rdb-net.sysctl.conf" "$out/config/"
cp "$here/systemd/"*.service "$out/systemd/"
cp "$here/install.sh" "$here/install-kms.sh" "$here/pki.sh" "$here/public-cert.sh" "$here/README.md" "$out/"
chmod 0755 "$out/install.sh" "$out/install-kms.sh" "$out/pki.sh" "$out/public-cert.sh" "$out/scripts/"*.sh "$out/bin/"*
version=$(git -C "$repo" describe --always --dirty 2>/dev/null || echo unknown)
echo "$version" > "$out/VERSION"
tar -C "$(dirname "$out")" -czf "$out.tar.gz" "$(basename "$out")"
echo "make-kit.sh: $out and $out.tar.gz ($version)"
