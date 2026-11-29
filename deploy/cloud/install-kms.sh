#!/usr/bin/env bash
# Installs the key service (rasterizeddb_kms) and its store on this machine,
# as two systemd services. Run as root, from the kit (make-kit.sh), through
# `install.sh kms …` or directly:
#
#   sudo ./install.sh kms \
#     --root-key 'okms+https://eu-west-lim.okms.ovh.net/api/<okms-id>/v1/servicekey/<key-id>?cert=/etc/rdb-kms-store/root/okms.pem&cert-key=/etc/rdb-kms-store/root/okms.key' \
#     --root-file ./okms.pem --root-file ./okms.key \
#     --server-name kms.example.com --server-name 2001:db8::5 \
#     --allow 2001:db8:1::10 --allow 2001:db8:1::11 \
#     --s3-bucket rdb-kms-backups --s3-region eu-west-1 \
#     --s3-access-key-file ./ak --s3-secret-key-file ./sk
#
# What it puts where:
#   /usr/local/bin/rasterizeddb_kms, rasterizeddb_core_enterprise
#   /usr/local/lib/rasterizeddb-cloud/kms-store.sh
#   /etc/rdb-kms/kms.conf                 the service's settings
#   /etc/rdb-kms-store/kms-store.env      the store's; root/ (the root key's
#                                         files), secrets/ (S3 keys), 0600,
#                                         the store user's
#   /var/lib/rdb-kms-store/               the store's data (the vault)
#   /var/lib/rdb-kms/ca.pem               the service CA's certificate, for
#                                         the callers' ca=
#   /etc/systemd/system/rdb-kms-store.service, rdb-kms.service (+ drop-ins)
#
# Users: rdb-kms-store runs the store, rdb-kms the service; the store's
# socket admits group rdb-kms only, and the service logs in by peer
# authentication. Group rdb-kms-admin (and root) may use the admin socket:
# --admin USER adds a user to it.
#
# Options:
#   --root-key URI       the root key (required): pkcs11:…, tpm:…,
#                        okms+https://… or file:… (with --allow-file-key)
#   --root-file FILE     a file the root key's URI names (a PIN, OKMS's
#                        client certificate and key): copied to
#                        /etc/rdb-kms-store/root/, the store user's, 0600
#   --tpm                the root is a TPM (tpm:, or pkcs11: through
#                        tpm2-pkcs11): the store may open /dev/tpmrm0
#   --allow-file-key     development only: RDB_VAULT_ALLOW_FILE_KEY=1
#   --listen ADDR        the listener ([::]:8443 by default; repeat for more,
#                        an IPv4 one too if callers need it)
#   --server-name NAME   a DNS name or address in the service certificate
#                        (repeat); not needed with --tls-cert
#   --tls-cert, --tls-key  a public CA's certificate and key instead
#   --allow ADDR         a caller's address or prefix (repeat): the only
#                        addresses the service's unit accepts
#   --admin USER         may run `rasterizeddb_kms admin …` (repeat)
#   --s3-*               backups, as for a shard (--s3-bucket, --s3-region,
#                        --s3-endpoint, --s3-path-style, --s3-access-key-file,
#                        --s3-secret-key-file, --snapshot-secs,
#                        --wal-flush-secs, --retain): the server's own,
#                        encrypted backup, to a bucket no other service writes
#   --kit DIR, --root DIR, --no-start, --force-config   as for install.sh
set -euo pipefail

kit=$(cd "$(dirname "$0")" && pwd)
root=/
start=1
force_config=0
root_key="" tpm=0 allow_file_key=0
root_files=() listen=() names=() allow=() admins=()
tls_cert="" tls_key=""
s3_endpoint="" s3_bucket="" s3_region="us-east-1" s3_ak="" s3_sk="" s3_path_style=0
snapshot_secs=21600 wal_flush_secs=60 retain=14
while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) sed -n '2,52p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --kit) kit=$2; shift 2 ;;
    --root) root=$2; start=0; shift 2 ;;
    --no-start) start=0; shift ;;
    --force-config) force_config=1; shift ;;
    --root-key) root_key=$2; shift 2 ;;
    --root-file) root_files+=("$2"); shift 2 ;;
    --tpm) tpm=1; shift ;;
    --allow-file-key) allow_file_key=1; shift ;;
    --listen) listen+=("$2"); shift 2 ;;
    --server-name) names+=("$2"); shift 2 ;;
    --tls-cert) tls_cert=$2; shift 2 ;;
    --tls-key) tls_key=$2; shift 2 ;;
    --allow) allow+=("$2"); shift 2 ;;
    --admin) admins+=("$2"); shift 2 ;;
    --s3-endpoint) s3_endpoint=$2; shift 2 ;;
    --s3-bucket) s3_bucket=$2; shift 2 ;;
    --s3-region) s3_region=$2; shift 2 ;;
    --s3-access-key-file) s3_ak=$2; shift 2 ;;
    --s3-secret-key-file) s3_sk=$2; shift 2 ;;
    --s3-path-style) s3_path_style=1; shift ;;
    --snapshot-secs) snapshot_secs=$2; shift 2 ;;
    --wal-flush-secs) wal_flush_secs=$2; shift 2 ;;
    --retain) retain=$2; shift 2 ;;
    *) echo "install.sh kms: unknown argument $1" >&2; exit 2 ;;
  esac
done

die() { echo "install.sh kms: $*" >&2; exit 1; }
[ "$root" != / ] || [ "$(id -u)" = 0 ] || die "run it as root (or with --root DIR to stage it)"
[ -n "$root_key" ] || die "--root-key: the root key (pkcs11:…, tpm:…, okms+https://…, file:…)"
case "$root_key" in
  pkcs11:*|tpm:*|okms+https://*) ;;
  file:*) [ "$allow_file_key" = 1 ] || die "a file: root key is for development only: add --allow-file-key" ;;
  *) die "--root-key: pkcs11:…, tpm:…, okms+https://… or file:…" ;;
esac
[ ${#listen[@]} -gt 0 ] || listen=("[::]:8443")
if [ -n "$tls_cert" ] || [ -n "$tls_key" ]; then
  [ -f "$tls_cert" ] && [ -f "$tls_key" ] || die "--tls-cert needs --tls-key, both files"
else
  [ ${#names[@]} -gt 0 ] || die "--server-name: the name(s) callers reach the service by (or --tls-cert/--tls-key)"
fi
[ ${#allow[@]} -gt 0 ] || echo "install.sh kms: no --allow: only loopback reaches the service until you add callers"
for b in rasterizeddb_kms rasterizeddb_core_enterprise; do [ -x "$kit/bin/$b" ] || die "the kit has no bin/$b"; done
[ -f "$kit/scripts/kms-store.sh" ] || die "$kit is not a kit with the key service (scripts/kms-store.sh)"

R=${root%/}
etc=$R/etc/rdb-kms
setc=$R/etc/rdb-kms-store
lib=$R/usr/local/lib/rasterizeddb-cloud
unitdir=$R/etc/systemd/system

# The users: no login, no home but their data.
if [ "$root" = / ]; then
  getent group rdb-kms >/dev/null || groupadd --system rdb-kms
  getent group rdb-kms-admin >/dev/null || groupadd --system rdb-kms-admin
  id rdb-kms >/dev/null 2>&1 || useradd --system --gid rdb-kms --no-create-home --home-dir /var/lib/rdb-kms --shell /usr/sbin/nologin rdb-kms
  id rdb-kms-store >/dev/null 2>&1 || useradd --system --user-group --no-create-home --home-dir /var/lib/rdb-kms-store --shell /usr/sbin/nologin rdb-kms-store
  # The store gives its socket to group rdb-kms, so it must belong to it.
  usermod -a -G rdb-kms rdb-kms-store
  usermod -a -G rdb-kms-admin rdb-kms
  if [ "$tpm" = 1 ] && getent group tss >/dev/null; then usermod -a -G tss rdb-kms-store; fi
  for a in "${admins[@]}"; do usermod -a -G rdb-kms-admin "$a"; done
fi
own() { if [ "$root" = / ]; then chown -R "$1" "${@:2}"; fi; }

install -d -m 0755 "$R/usr/local/bin" "$lib" "$unitdir"
install -d -m 0750 "$etc" "$setc"
install -d -m 0700 "$setc/root" "$setc/secrets" "$etc/tls"
install -d -m 0700 "$R/var/lib/rdb-kms-store"
install -d -m 0755 "$R/var/lib/rdb-kms"
install -m 0755 "$kit/bin/rasterizeddb_kms" "$R/usr/local/bin/rasterizeddb_kms"
install -m 0755 "$kit/bin/rasterizeddb_core_enterprise" "$R/usr/local/bin/rasterizeddb_core_enterprise"
install -m 0755 "$kit/scripts/kms-store.sh" "$lib/kms-store.sh"

for f in "${root_files[@]}"; do
  [ -f "$f" ] || die "--root-file $f is not a file"
  install -m 0600 "$f" "$setc/root/$(basename "$f")"
done

if [ -n "$s3_bucket" ]; then
  [ -f "$s3_ak" ] && [ -f "$s3_sk" ] || die "--s3-bucket needs --s3-access-key-file and --s3-secret-key-file"
  install -m 0600 "$s3_ak" "$setc/secrets/s3_access_key"
  install -m 0600 "$s3_sk" "$setc/secrets/s3_secret_key"
fi
cat > "$setc/kms-store.env" <<EOF
# rdb-kms-store.service (install.sh kms). The start script reads these.
RDB_STATE=/etc/rdb-kms-store
RDB_DATA=/var/lib/rdb-kms-store
STORE_SOCKET=/run/rdb-kms-store/rdb.sock
KMS_USER=rdb-kms
LOG_LEVEL=warn
S3_BUCKET=$s3_bucket
S3_ENDPOINT=$s3_endpoint
S3_REGION=$s3_region
S3_PREFIX=kms
S3_SNAPSHOT_SECS=$snapshot_secs
S3_WAL_FLUSH_SECS=$wal_flush_secs
S3_RETAIN=$retain
S3_PATH_STYLE=$s3_path_style
EOF
[ "$allow_file_key" = 1 ] && echo "RDB_VAULT_ALLOW_FILE_KEY=1" >> "$setc/kms-store.env"
chmod 0640 "$setc/kms-store.env"

if [ ! -f "$etc/kms.conf" ] || [ "$force_config" = 1 ]; then
  listen_lines=$(for l in "${listen[@]}"; do echo "listen $l"; done)
  name_lines=$(for n in "${names[@]}"; do echo "server_name $n"; done)
  tls_lines=""
  if [ -n "$tls_cert" ]; then
    install -m 0644 "$tls_cert" "$etc/tls/server.pem"
    install -m 0600 "$tls_key" "$etc/tls/server.key"
    tls_lines=$'tls_cert /etc/rdb-kms/tls/server.pem\ntls_key /etc/rdb-kms/tls/server.key'
  fi
  awk -v rk="$root_key" -v l="$listen_lines" -v n="$name_lines" -v t="$tls_lines" '
    { gsub(/@ROOT_KEY@/, rk); if ($0 == "@LISTEN@") $0 = l; if ($0 == "@SERVER_NAMES@") $0 = n; if ($0 == "@TLS_FILES@") $0 = t; print }
  ' "$kit/config/kms.conf.in" > "$etc/kms.conf"
  chmod 0640 "$etc/kms.conf"
fi

install -m 0644 "$kit/systemd/rdb-kms-store.service" "$unitdir/rdb-kms-store.service"
install -m 0644 "$kit/systemd/rdb-kms.service" "$unitdir/rdb-kms.service"
install -d -m 0755 "$unitdir/rdb-kms.service.d" "$unitdir/rdb-kms-store.service.d"
{
  echo "# install.sh kms: the callers the service admits (--allow), and loopback."
  echo "[Service]"
  for a in "${allow[@]}"; do echo "IPAddressAllow=$a"; done
  [ "$allow_file_key" = 1 ] && echo "Environment=RDB_VAULT_ALLOW_FILE_KEY=1"
  true
} > "$unitdir/rdb-kms.service.d/callers.conf"
{
  echo "# install.sh kms: what the store may reach and open."
  echo "[Service]"
  case "$root_key" in okms+https://*) need_net=1 ;; *) need_net=0 ;; esac
  [ -n "$s3_bucket" ] && need_net=1
  # Neither a remote root key nor S3: the store has no business on any network.
  [ "$need_net" = 1 ] || echo "IPAddressDeny=any"
  if [ "$tpm" = 1 ]; then
    echo "PrivateDevices=no"
    echo "DevicePolicy=closed"
    echo "DeviceAllow=/dev/tpmrm0 rw"
  fi
  true
} > "$unitdir/rdb-kms-store.service.d/local.conf"

own rdb-kms-store:rdb-kms-store "$setc" "$R/var/lib/rdb-kms-store"
own root:rdb-kms "$etc"
own rdb-kms:rdb-kms "$etc/tls" "$R/var/lib/rdb-kms"

if [ "$root" != / ]; then
  echo "install.sh kms: staged under $root (nothing started)"
  exit 0
fi
command -v systemctl >/dev/null && [ -d /run/systemd/system ] || die "this machine runs no systemd"
systemctl daemon-reload
systemctl enable rdb-kms-store.service rdb-kms.service >/dev/null
if [ "$start" = 1 ]; then
  systemctl restart rdb-kms-store.service
  systemctl restart rdb-kms.service
  sleep 3
  systemctl --no-pager --lines=5 status rdb-kms.service || true
fi
cat <<EOF
install.sh kms: installed (journalctl -u rdb-kms -f, journalctl -u rdb-kms-store -f).
The callers trust the service CA: /var/lib/rdb-kms/ca.pem (once the service has started).
Next, as root on this host:
  rasterizeddb_kms admin key create <key>
  rasterizeddb_kms admin identity create <caller>
  rasterizeddb_kms admin cert issue <caller> --csr <caller>.csr --out <caller>.pem   # or: token issue <caller> --out <caller>.token
  rasterizeddb_kms admin grant <key> <caller>
EOF
