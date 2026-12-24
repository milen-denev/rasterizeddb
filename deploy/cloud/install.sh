#!/usr/bin/env bash
# Installs one role of RasterizedDB Cloud on this machine, as a systemd
# service: one shard, one gateway, or the key service. Run it as root on the
# host, from the kit (make-kit.sh), with the host's bundle (pki.sh; the key
# service needs none):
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
#   sudo ./install.sh kms --root-key 'pkcs11:module=/usr/lib/x86_64-linux-gnu/libtpm2_pkcs11.so;token=rdb;key=kms-root;pin-source=/etc/rdb-kms-store/root/pin' \
#     --root-file ./pin --tpm --server-name kms.example.com --server-name 2001:db8::5 \
#     --allow 2001:db8:1::10 --allow 2001:db8:1::11
#   (the key service: rasterizeddb_kms on [::]:8443, its store on a unix
#   socket; see "The key service" in README.md and install.sh kms --help)
#
# What it puts where:
#   /usr/local/bin/                    the role's binary
#   /usr/local/lib/rasterizeddb-cloud/ its start script
#   /etc/rasterizeddb/                 its config, certificates, secrets (0600,
#                                      owned by the service user), <role>.env
#   /var/lib/rasterizeddb/             a shard's data   (/var/lib/rdb-gateway
#                                      for a gateway)
#   /etc/systemd/system/rdb-<role>.service
#
# Run again, it updates the binary, the script and the unit, and keeps the
# config, the certificates and the data (--force-config rewrites the config,
# and keeps the one before as <config>.prev; a gateway's new one is checked
# first, and not put in place when the new gateway refuses it).
# The running service is then replaced by a hand-over, which refuses no
# connection, where both versions can do it and only the binary changed;
# otherwise it is restarted (--restart always does). A hand-over that fails
# leaves the old process serving, and this script says so and exits 1.
#
# Options for both: --kit DIR (default: this script's directory), --root DIR
# (install under DIR instead of /, nothing started: for building an image or
# checking the layout), --no-start (install, enable, do not start),
# --restart (never a hand-over), --allow-older (go back to an older version
# although the installed one cannot tell whether it can open the data).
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
  kms) shift; exec "$(cd "$(dirname "$0")" && pwd)/install-kms.sh" "$@" ;;
  -h|--help|"") sed -n '2,50p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
  *) echo "install.sh: the first argument is shard, gateway or kms, not $role" >&2; exit 2 ;;
esac

kit=$(cd "$(dirname "$0")" && pwd)
root=/
bundle=""
start=1
force_config=0
restart=0
allow_older=0
private_addr=""
ledger_bucket=""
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
    --restart) restart=1; shift ;;
    --allow-older) allow_older=1; shift ;;
    --private-addr) private_addr=$2; shift 2 ;;
    --s3-endpoint) s3_endpoint=$2; shift 2 ;;
    --s3-bucket) s3_bucket=$2; shift 2 ;;
    --ledger-bucket) ledger_bucket=$2; shift 2 ;;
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
installed=$R/usr/local/bin/$bin

# Going back to an older server: only when it can open what the newer one
# wrote, which only the newer one knows. Asked before anything is replaced.
# (A gateway's store is made again from what the portal and the shards have.)
version_of() { "$1" --version 2>/dev/null </dev/null | awk 'NR == 1 {print $NF}' || true; }
older() { [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -1)" = "$1" ]; }
if [ "$role" = shard ] && [ "$root" = / ] && [ -x "$installed" ] && [ -e "$data/data/db_data_schema.db" ]; then
  to=$(version_of "$kit/bin/$bin"); from=$(version_of "$installed")
  if [ -n "$to" ] && [ -n "$from" ] && older "$to" "$from"; then
    if oldest=$("$installed" --data-dir-oldest "$data/data" </dev/null) && [ -n "$oldest" ]; then
      ! older "$to" "$oldest" || die "the data uses what only version $oldest and later can open, so $to would not start; nothing was changed"
      echo "install.sh: going back from $from to $to, which can open the data (it needs $oldest)"
    elif [ "$allow_older" = 1 ]; then
      echo "install.sh: going back from $from to $to unchecked (--allow-older)" >&2
    else
      die "$from cannot tell whether $to can open the data; nothing was changed (--allow-older goes on)"
    fi
  fi
fi

# What customers will be shown, checked before anything is installed: a
# certificate of the wrong kind works with lenient clients and is refused by
# strict ones, so it would be found out by a customer.
if [ "$role" = gateway ] && [ -n "$public_cert" ]; then
  [ -f "$public_cert" ] && [ -f "$public_key" ] || die "--public-cert needs --public-key, both files"
  if ! command -v openssl >/dev/null; then
    echo "install.sh: no openssl here: $public_cert is installed unchecked" >&2
  else
    openssl x509 -in "$public_cert" -noout 2>/dev/null || die "$public_cert holds no certificate"
    # The first in the file is the gateway's own; a CA's may follow it.
    if openssl x509 -in "$public_cert" -noout -text | grep -q 'CA:TRUE'; then
      die "$public_cert begins with a CA's certificate (openssl req -x509 makes one): strict clients refuse it as a server's own. public-cert.sh makes a right one"
    fi
    openssl x509 -in "$public_cert" -noout -checkend 0 >/dev/null || die "$public_cert has expired"
    [ "$(openssl x509 -in "$public_cert" -noout -pubkey)" = "$(openssl pkey -in "$public_key" -pubout 2>/dev/null)" ] ||
      die "$public_key is not the key of $public_cert"
  fi
fi

# The service user: no login, no home but its data.
if [ "$root" = / ] && ! id "$user" >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home --home-dir /var/lib/rasterizeddb --shell /usr/sbin/nologin "$user"
fi
owner() { if [ "$root" = / ]; then chown -R "$user:$user" "$@"; fi; }

install -d -m 0755 "$R/usr/local/bin" "$lib" "$unitdir"
install -d -m 0750 "$etc"
install -d -m 0700 "$etc/tls" "$etc/secrets" "$data"
# What the running process was started with: a hand-over starts the new one
# with the old one's arguments and environment, so a change of these needs a
# restart. A shard's script puts its secrets (S3 keys, the operator's
# password) there too; a gateway reads its own from the files.
started_with() {
  {
    cat "$lib/$role.sh" "$etc/$role.env" 2>/dev/null || true
    [ "$role" != shard ] || cat "$etc/cluster.id" "$etc"/secrets/* 2>/dev/null || true
  } | cksum
}
before=$(started_with)
# A config is written beside the one in use, and takes its place with the
# program. One this script did not finish with goes.
conf=$etc/$role.conf
rm -f "$conf.new"
replaced_conf=0

# This host's certificates and secrets, and nothing of any other host's.
install -m 0644 "$bundle/ca.pem" "$etc/tls/ca.pem"
install -m 0644 "$bundle/cluster.map" "$etc/cluster.map"
if [ "$role" = shard ]; then
  # The ledger chains, on the root disk: never the device the data is on
  # (the data volume is mounted at /var/lib/rasterizeddb), so one failure or
  # one attacker cannot take both.
  install -d -m 0700 "$R/var/lib/rasterizeddb-ledger"
  owner "$R/var/lib/rasterizeddb-ledger"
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
    install -m 0640 "$kit/config/shard.conf" "$conf.new"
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
# The Object Lock bucket the ledger chains are anchored to (empty: none).
LEDGER_BUCKET=$ledger_bucket
EOF
else
  install -m 0644 "$bundle/gateway.pem" "$etc/tls/gateway.pem"
  install -m 0600 "$bundle/gateway.key" "$etc/tls/gateway.key"
  install -m 0600 "$bundle/secrets/api.token" "$etc/secrets/api.token"
  if [ -n "$public_cert" ]; then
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
        "$kit/config/gateway.conf.in" > "$conf.new"
    chmod 0640 "$conf.new"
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
# From here on this script may end early: what it has just written is the
# service's again, or the version that serves could not start a second time.
owner "$etc"
# The new gateway reads this host's config, certificates and token before the
# old one is replaced: a fault is found while customers are still served.
# (A gateway that knows handover-link has --check-config; an older one would
# take it for a key.)
if [ "$role" = gateway ] && [ "$root" = / ] && [ -x "$installed" ] && "$kit/bin/$bin" --supports handover-link >/dev/null 2>&1; then
  ( set -a; . "$etc/gateway.env"
    [ ! -f "$conf.new" ] || GATEWAY_CONFIG=$conf.new
    set +a
    PATH="$kit/bin:$PATH" timeout 60 bash "$kit/scripts/gateway.sh" --check-config ) || {
    owner "$data"
    if [ -f "$conf.new" ]; then
      rm -f "$conf.new"
      die "the new gateway does not accept the config this script made for it (above); neither the old gateway nor its config was replaced"
    fi
    die "the new gateway does not accept this host's configuration (above); the old one was not replaced"
  }
fi
if [ -f "$conf.new" ]; then
  if [ -f "$conf" ]; then
    ln -f "$conf" "$conf.prev"
    replaced_conf=1
  fi
  mv -f "$conf.new" "$conf"
fi
# Renamed into place: the running process keeps its own file, and the one
# before stays beside it (.prev) for a hand-over that fails.
install -m 0755 "$kit/bin/$bin" "$installed.new"
[ ! -f "$installed" ] || ln -f "$installed" "$installed.prev"
mv -f "$installed.new" "$installed"
install -m 0755 "$kit/scripts/$role.sh" "$lib/$role.sh"
install -m 0644 "$kit/systemd/rdb-$role.service" "$unitdir/rdb-$role.service"
# Kernel networking for many clients: packet processing spread over every
# core (one-queue cloud NICs put it all on one or two), a deeper backlog.
mkdir -p "$R/etc/sysctl.d"
install -m 0644 "$kit/config/90-rdb-net.sysctl.conf" "$R/etc/sysctl.d/90-rdb-net.conf"
install -m 0755 "$kit/scripts/net-rps.sh" "$lib/net-rps.sh"
install -m 0644 "$kit/systemd/rdb-net-rps.service" "$unitdir/rdb-net-rps.service"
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
systemctl enable "rdb-$role.service" >/dev/null
sysctl -q -p /etc/sysctl.d/90-rdb-net.conf || echo "install.sh: could not apply 90-rdb-net.conf now (applied at the next boot)" >&2
systemctl enable --now rdb-net-rps.service >/dev/null || echo "install.sh: rdb-net-rps.service did not start" >&2

# hand_over: replaces the running service without refusing a connection.
# 0: the new version serves. 1: only a restart can do it. 2: it failed.
unit=rdb-$role.service
prop() { systemctl show -p "$1" --value "$unit"; }
hand_over() {
  local pid now code
  systemctl is-active --quiet "$unit" || return 1
  pid=$(prop MainPID)
  [ "${pid:-0}" != 0 ] || return 1
  if [ "$before" != "$(started_with)" ]; then
    echo "install.sh: the start script or $role.env changed: a restart"
    return 1
  fi
  [ "$(prop NotifyAccess)" = main ] || return 1
  # The program that runs, not the file: SIGUSR2 ends one that does not know
  # it. An update cut short leaves the two different.
  timeout 10 "/proc/$pid/exe" --supports handover >/dev/null 2>&1 </dev/null || return 1
  if [ "$role" = shard ]; then
    # Not grep -q: it would end the pipe early, which pipefail takes for a no.
    "$installed" --help 2>/dev/null </dev/null | grep -- --update-running >/dev/null || return 1
    code=0
    "$installed" --update-running "$unit" </dev/null || code=$?
    case $code in
      0) return 0 ;;
      3) return 1 ;;
      # 2: it does not know the outcome. What runs decides.
      2) cmp -s "/proc/$(prop MainPID)/exe" "$installed" && return 0; return 2 ;;
      *) return 2 ;;
    esac
  fi
  systemctl kill -s SIGUSR2 --kill-whom=main "$unit" || return 1
  echo "install.sh: process $pid hands over (up to 180 s)"
  for _ in $(seq 180); do
    sleep 1
    systemctl is-active --quiet "$unit" || return 1
    now=$(prop MainPID)
    [ "${now:-0}" = 0 ] || [ "$now" = "$pid" ] || { echo "install.sh: process $now serves; $pid finishes its sessions"; return 0; }
  done
  return 2
}
if [ "$start" = 1 ]; then
  outcome=1
  if [ "$restart" = 0 ]; then
    outcome=0
    hand_over || outcome=$?
  fi
  if [ "$outcome" = 2 ] && systemctl is-active --quiet "$unit"; then
    journalctl --no-pager -n 20 -u "$unit" >&2 || true
    # A crash before the next try must start what served until now.
    mv -f "$installed.prev" "$installed"
    [ "$replaced_conf" = 0 ] || mv -f "$conf.prev" "$conf"
    die "the hand-over failed; the old version serves on and is the installed one again (its log is above). With --restart this script stops it and starts the new one instead"
  fi
  if [ "$outcome" != 0 ]; then
    # Starts that failed before do not count against this one.
    systemctl reset-failed "$unit" 2>/dev/null || true
    systemctl restart "$unit"
  fi
  sleep 2
  systemctl --no-pager --lines=5 status "rdb-$role.service" || true
fi
echo "install.sh: $role installed (journalctl -u rdb-$role -f)"
