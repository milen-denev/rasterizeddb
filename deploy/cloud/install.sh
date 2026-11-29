#!/usr/bin/env bash
# Installs one role of RasterizedDB Cloud on this machine, as a systemd
# service: one shard, or one gateway. Run it as root on the host, from the
# kit (make-kit.sh), with the host's bundle (pki.sh):
#
#   sudo ./install.sh shard --bundle ./shard0 \
#     --private-addr 10.0.0.11 \
#     --s3-endpoint https://s3.eu-central-1.amazonaws.com --s3-bucket rdb-backups \
#     --s3-region eu-central-1 --s3-access-key-file ./ak --s3-secret-key-file ./sk
#
#   sudo ./install.sh gateway --bundle ./gateway-10.0.0.10 \
#     --public-cert /etc/letsencrypt/live/db.example.com/fullchain.pem \
#     --public-key  /etc/letsencrypt/live/db.example.com/privkey.pem
#
# What it puts where:
#   /usr/local/bin/                    the role's binary
#   /usr/local/lib/rasterizeddb-cloud/ its start script
#   /etc/rasterizeddb/                 its config, certificates, secrets (0600,
#                                      owned by the service user), <role>.env
#   /var/lib/rasterizeddb/             a shard's data   (/var/lib/rdb-gateway
#                                      for a gateway)
#   /etc/systemd/system/rdb-<role>.service
#                                      (a gateway also gets
#                                      rdb-gateway-store.service: its
#                                      configuration store, a server on a
#                                      unix socket, data in
#                                      /var/lib/rdb-gateway/config)
#
# Run again, it updates the binary, the script and the unit, and keeps the
# config, the certificates and the data (--force-config rewrites the config).
#
# Options for both: --kit DIR (default: this script's directory), --root DIR
# (install under DIR instead of /, nothing started: for building an image or
# checking the layout), --no-start (install, enable, do not start).
# A shard: --private-addr (what its rshard port 7700 binds and the gateways
# dial: its public IPv6 address, by default the one in its bundle), --s3-* (backups; without them it has none),
# --snapshot-secs, --wal-flush-secs, --retain. A gateway: --public-cert,
# --public-key (what customers see; the internal certificate otherwise),
# --bind (the client ports' address, 0.0.0.0), --api-bind (127.0.0.1: the
# configuration API, for the provisioning service only).
set -euo pipefail

role=${1:-}
case "$role" in
  shard|gateway) shift ;;
  -h|--help|"") sed -n '2,40p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  *) echo "install.sh: the first argument is shard or gateway, not $role" >&2; exit 2 ;;
esac

kit=$(cd "$(dirname "$0")" && pwd)
root=/
bundle=""
start=1
force_config=0
private_addr=""
s3_endpoint="" s3_bucket="" s3_region="us-east-1" s3_ak="" s3_sk="" s3_path_style=0
snapshot_secs=21600 wal_flush_secs=60 retain=14
public_cert="" public_key=""
bind=0.0.0.0 api_bind=127.0.0.1
while [ $# -gt 0 ]; do
  case "$1" in
    --kit) kit=$2; shift 2 ;;
    --root) root=$2; start=0; shift 2 ;;
    --bundle) bundle=$2; shift 2 ;;
    --no-start) start=0; shift ;;
    --force-config) force_config=1; shift ;;
    --private-addr) private_addr=$2; shift 2 ;;
    --s3-endpoint) s3_endpoint=$2; shift 2 ;;
    --s3-bucket) s3_bucket=$2; shift 2 ;;
    --s3-region) s3_region=$2; shift 2 ;;
    --s3-access-key-file) s3_ak=$2; shift 2 ;;
    --s3-secret-key-file) s3_sk=$2; shift 2 ;;
    --s3-path-style) s3_path_style=1; shift ;;
    --snapshot-secs) snapshot_secs=$2; shift 2 ;;
    --wal-flush-secs) wal_flush_secs=$2; shift 2 ;;
    --retain) retain=$2; shift 2 ;;
    --public-cert) public_cert=$2; shift 2 ;;
    --public-key) public_key=$2; shift 2 ;;
    --bind) bind=$2; shift 2 ;;
    --api-bind) api_bind=$2; shift 2 ;;
    *) echo "install.sh: unknown argument $1" >&2; exit 2 ;;
  esac
done

die() { echo "install.sh: $*" >&2; exit 1; }
[ -n "$bundle" ] && [ -d "$bundle" ] || die "--bundle names the host's directory from pki.sh"
[ "$root" != / ] || [ "$(id -u)" = 0 ] || die "run it as root (or with --root DIR to stage it)"
[ -d "$kit/bin" ] && [ -d "$kit/scripts" ] || die "$kit is not a kit (make-kit.sh makes one): no bin/ or scripts/"

R=${root%/}
etc=$R/etc/rasterizeddb
lib=$R/usr/local/lib/rasterizeddb-cloud
unitdir=$R/etc/systemd/system
user=rasterizeddb
if [ "$role" = shard ]; then data=$R/var/lib/rasterizeddb; bin=rasterizeddb_core_enterprise; else data=$R/var/lib/rdb-gateway; bin=rasterizeddb_gateway_enterprise; fi
[ -x "$kit/bin/$bin" ] || die "the kit has no bin/$bin"

# The service user: no login, no home but its data.
if [ "$root" = / ] && ! id "$user" >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home --home-dir /var/lib/rasterizeddb --shell /usr/sbin/nologin "$user"
fi
owner() { if [ "$root" = / ]; then chown -R "$user:$user" "$@"; fi; }

install -d -m 0755 "$R/usr/local/bin" "$lib" "$unitdir"
install -d -m 0750 "$etc"
install -d -m 0700 "$etc/tls" "$etc/secrets" "$data"
install -m 0755 "$kit/bin/$bin" "$R/usr/local/bin/$bin"
install -m 0755 "$kit/scripts/$role.sh" "$lib/$role.sh"
if [ "$role" = gateway ]; then
  # The configuration store: a server beside the gateway (gateway-store.sh,
  # rdb-gateway-store.service), the kit's other binary.
  [ -x "$kit/bin/rasterizeddb_core_enterprise" ] || die "the kit has no bin/rasterizeddb_core_enterprise (the configuration store)"
  [ -f "$kit/scripts/gateway-store.sh" ] || die "the kit has no scripts/gateway-store.sh"
  install -m 0755 "$kit/bin/rasterizeddb_core_enterprise" "$R/usr/local/bin/rasterizeddb_core_enterprise"
  install -m 0755 "$kit/scripts/gateway-store.sh" "$lib/gateway-store.sh"
  install -d -m 0700 "$data/config"
fi

# This host's certificates and secrets, and nothing of any other host's.
install -m 0644 "$bundle/ca.pem" "$etc/tls/ca.pem"
install -m 0644 "$bundle/cluster.map" "$etc/cluster.map"
if [ "$role" = shard ]; then
  id=$(basename "$(ls "$bundle"/shard*.pem | head -1)" .pem); id=${id#shard}
  [ -n "$id" ] || die "$bundle holds no shard<N>.pem"
  install -m 0644 "$bundle/shard$id.pem" "$etc/tls/shard$id.pem"
  install -m 0600 "$bundle/shard$id.key" "$etc/tls/shard$id.key"
  install -m 0644 "$bundle/cluster.id" "$etc/cluster.id"
  install -m 0600 "$bundle/secrets/operator_password" "$etc/secrets/operator_password"
  [ -n "$private_addr" ] || private_addr=$(cat "$bundle/host" 2>/dev/null || true)
  [ -n "$private_addr" ] || die "--private-addr: the address the gateway reaches this shard at"
  if [ -n "$s3_bucket" ]; then
    [ -f "$s3_ak" ] && [ -f "$s3_sk" ] || die "--s3-bucket needs --s3-access-key-file and --s3-secret-key-file"
    install -m 0600 "$s3_ak" "$etc/secrets/s3_access_key"
    install -m 0600 "$s3_sk" "$etc/secrets/s3_secret_key"
  fi
  if [ ! -f "$etc/shard.conf" ] || [ "$force_config" = 1 ]; then
    install -m 0640 "$kit/config/shard.conf" "$etc/shard.conf"
  fi
  cat > "$etc/shard.env" <<EOF
# rdb-shard.service (install.sh). The start script reads these.
SHARD_ID=$id
RDB_STATE=/etc/rasterizeddb
RDB_DATA=/var/lib/rasterizeddb
ENTERPRISE_CONFIG=/etc/rasterizeddb/shard.conf
# rshard (the gateway's mTLS links) on the private address; the shard's own
# pgwire and native ports on loopback, for the operator on this host only.
SHARD_LISTEN_ADDR=$private_addr
SHARD_LOCAL_ADDR=127.0.0.1
LOG_LEVEL=warn
S3_BUCKET=$s3_bucket
S3_ENDPOINT=$s3_endpoint
S3_REGION=$s3_region
S3_SNAPSHOT_SECS=$snapshot_secs
S3_WAL_FLUSH_SECS=$wal_flush_secs
S3_RETAIN=$retain
S3_PATH_STYLE=$s3_path_style
EOF
else
  install -m 0644 "$bundle/gateway.pem" "$etc/tls/gateway.pem"
  install -m 0600 "$bundle/gateway.key" "$etc/tls/gateway.key"
  install -m 0600 "$bundle/secrets/api.token" "$etc/secrets/api.token"
  if [ -n "$public_cert" ]; then
    [ -f "$public_cert" ] && [ -f "$public_key" ] || die "--public-cert needs --public-key, both files"
    install -m 0644 "$public_cert" "$etc/tls/public.pem"
    install -m 0600 "$public_key" "$etc/tls/public.key"
    client_cert=/etc/rasterizeddb/tls/public.pem client_key=/etc/rasterizeddb/tls/public.key
    # certbot keeps its keys root's: a renewal is copied over by its deploy
    # hook, and the gateway takes it within tls_reload_secs, no restart.
    case "$public_cert" in
      /etc/letsencrypt/live/*)
        hook=$R/etc/letsencrypt/renewal-hooks/deploy/rasterizeddb-gateway.sh
        install -d -m 0755 "$(dirname "$hook")"
        cat > "$hook" <<HOOK
#!/bin/sh
# install.sh: a renewed certificate for the RasterizedDB gateway. certbot
# runs this after each renewal; the gateway serves it to new connections
# within tls_reload_secs (gateway.conf), open sessions are not touched.
set -e
install -o $user -g $user -m 0644 "$public_cert" /etc/rasterizeddb/tls/public.pem.new
install -o $user -g $user -m 0600 "$public_key" /etc/rasterizeddb/tls/public.key.new
mv /etc/rasterizeddb/tls/public.key.new /etc/rasterizeddb/tls/public.key
mv /etc/rasterizeddb/tls/public.pem.new /etc/rasterizeddb/tls/public.pem
HOOK
        chmod 0755 "$hook"
        echo "install.sh: certbot deploy hook in $hook"
        ;;
    esac
  else
    echo "install.sh: no --public-cert: customers will see the internal CA's certificate"
    client_cert=/etc/rasterizeddb/tls/gateway.pem client_key=/etc/rasterizeddb/tls/gateway.key
  fi
  if [ ! -f "$etc/gateway.conf" ] || [ "$force_config" = 1 ]; then
    sed -e "s|@BIND@|$bind|g" -e "s|@API_BIND@|$api_bind|g" \
        -e "s|@CLIENT_CERT@|$client_cert|g" -e "s|@CLIENT_KEY@|$client_key|g" \
        -e "s|@NAME@|rdb-gateway-$(cat "$bundle/host" 2>/dev/null || hostname)|g" \
        "$kit/config/gateway.conf.in" > "$etc/gateway.conf"
    chmod 0640 "$etc/gateway.conf"
  fi
  # A gateway from before the store was a server: its config named the
  # embedded store's directory (config_dir). The store server opens that
  # same directory, so the gateway only needs its address; a rebalance's
  # working files move out of it.
  if grep -q '^config_dir[[:space:]]*=' "$etc/gateway.conf"; then
    sed -i -e 's|^config_dir[[:space:]]*=.*$|config_store = unix:/run/rdb-gateway-store/store.sock\nstate_dir = /var/lib/rdb-gateway|' "$etc/gateway.conf"
    echo "install.sh: gateway.conf: config_dir replaced by config_store (the store server) and state_dir"
  fi
  if [ -d "$data/config/rebalance" ] && [ ! -e "$data/rebalance" ]; then
    mv "$data/config/rebalance" "$data/rebalance"
  fi
  cat > "$etc/gateway.env" <<EOF
# rdb-gateway.service (install.sh). The start script reads these.
RDB_STATE=/etc/rasterizeddb
RDB_DATA=/var/lib/rdb-gateway
GATEWAY_CONFIG=/etc/rasterizeddb/gateway.conf
RUST_LOG=warn
EOF
fi
chmod 0640 "$etc/$role.env"
install -m 0644 "$kit/systemd/rdb-$role.service" "$unitdir/rdb-$role.service"
units="rdb-$role.service"
if [ "$role" = gateway ]; then
  install -m 0644 "$kit/systemd/rdb-gateway-store.service" "$unitdir/rdb-gateway-store.service"
  units="rdb-gateway-store.service rdb-gateway.service"
fi
owner "$etc" "$data"

if [ "$root" != / ]; then
  echo "install.sh: $role staged under $root (nothing started)"
  exit 0
fi
if ! command -v systemctl >/dev/null || [ ! -d /run/systemd/system ]; then
  echo "install.sh: $role installed; this machine runs no systemd, so start it yourself:"
  echo "  sudo -u $user env \$(grep -v '^#' /etc/rasterizeddb/$role.env | xargs) /usr/local/lib/rasterizeddb-cloud/$role.sh"
  exit 0
fi
systemctl daemon-reload
# shellcheck disable=SC2086
systemctl enable $units >/dev/null
if [ "$start" = 1 ]; then
  # The gateway first stopped, so the store's directory is no longer held
  # by an old gateway's embedded engine when the store opens it.
  if [ "$role" = gateway ]; then systemctl stop rdb-gateway.service || true; fi
  for u in $units; do
    systemctl restart "$u"
    sleep 2
    systemctl --no-pager --lines=5 status "$u" || true
  done
fi
echo "install.sh: $role installed (journalctl -u rdb-$role -f)"
