#!/usr/bin/env bash
# Installs the key service (rasterizeddb_kms) and its store on this machine,
# as two systemd services. Run as root, from the kit (make-kit.sh), through
# `install.sh kms …` or directly:
#
#   sudo ./install.sh kms \
#     --root-key 'okms+https://eu-west-lim.okms.ovh.net/api/<okms-id>/v1/servicekey/<key-id>?cert=/etc/rdb-kms-store/root/okms.pem&cert-key=/etc/rdb-kms-store/root/okms.key' \
#     --root-file ./okms.pem --root-file ./okms.key \
#     --master-same-as-root --master-allow <okms address> \
#     --escrow-key ./escrow.pub --admin alice --admin bob \
#     --anchor s3://rdb-kms-anchors/kms --kernel-hardening \
#     --server-name kms.example.com --server-name 2001:db8::5 \
#     --allow 2001:db8:1::10 --allow 2001:db8:1::11 \
#     --s3-bucket rdb-kms-backups --s3-region eu-west-1 \
#     --s3-access-key-file ./ak --s3-secret-key-file ./sk
#
# What it puts where:
#   /usr/local/bin/rasterizeddb_kms, rasterizeddb_core_enterprise
#   /usr/local/lib/rasterizeddb-cloud/kms-store.sh
#   /etc/rdb-kms/kms.conf                 the service's settings
#   /etc/rdb-kms/master/                  the master key's files (a PIN,
#                                         OKMS's client certificate), 0600,
#                                         the service user's
#   /etc/rdb-kms/escrow.pub               the escrow's public key
#   /etc/sysctl.d/99-rdb-kms.conf         the host's kernel settings
#   /etc/default/grub.d/99-rdb-kms.cfg    (--kernel-hardening) boot options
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
# --admin USER adds a user to it. The service's own user is not a member
# (the unit gives it the group only to set the socket's group, and the
# service refuses its own uid on the socket). With two or more --admin users
# the quorum is 2: grants, certificates, tokens, enabling, destroying and
# moving a root of trust need two of them.
#
# Options:
#   --root-key URI       the root key (required): pkcs11:…, tpm:…,
#                        okms+https://… or file:… (with --allow-file-key)
#   --root-file FILE     a file the root key's URI names (a PIN, OKMS's
#                        client certificate and key): copied to
#                        /etc/rdb-kms-store/root/, the store user's, 0600
#   --tpm                the root or the master key is a TPM (tpm:, or
#                        pkcs11: through tpm2-pkcs11): both may open
#                        /dev/tpmrm0. A tpm2-pkcs11 key's URI needs
#                        ;mechanism=cbc (the TPM has no AES-GCM), and its
#                        token lives in /var/lib/rdb-kms-store/tpm2 (root) or
#                        /var/lib/rdb-kms/tpm2 (master), made by that user
#                        with tpm2_ptool before the first start
#   --master-key URI     the service's master key (pkcs11:…, tpm:…,
#                        okms+https://…, file:… with --allow-file-key). A
#                        TPM-sealed one lives where the service may write:
#                        tpm:/var/lib/rdb-kms/master.tpmkey;create (a binary
#                        built with --features tpm), or pkcs11: through
#                        tpm2-pkcs11
#   --master-file FILE   a file the master key's URI names: copied to
#                        /etc/rdb-kms/master/, the service user's, 0600
#   --master-same-as-root  the master key is the root key's provider, its
#                        files copied for the service and the URI's
#                        /etc/rdb-kms-store/root/ paths moved to
#                        /etc/rdb-kms/master/
#   --master-allow ADDR  an address the service may reach for its master key
#                        (OVHcloud KMS); repeat
#   --pkcs11-device DEV  a device the service opens for a PKCS#11 master key
#                        (a USB HSM); repeat
#   --escrow-key FILE    the escrow's public key (rasterizeddb_kms
#                        escrow-keygen, on an offline machine). Required with
#                        a TPM root or master key, unless
#                        --allow-unescrowed
#   --allow-unescrowed   a TPM-bound key without an escrow: every key is lost
#                        with this machine
#   --admin-quorum N     approvals for sensitive operations (default 2 with
#                        two or more --admin users, else 1)
#   --anchor SINK        anchor the audit ledger outside this host:
#                        s3://bucket/prefix (Object Lock; the --s3-* keys) or
#                        dir:/path (repeat for several)
#   --kernel-hardening   boot options (init_on_free, lockdown, secretmem):
#                        written for GRUB, applied at the next reboot
#   --role standby       this node waits (a replica store's node) until
#                        `rasterizeddb_kms admin promote`
#   --node-name NAME     this node's name in the lease (the host name)
#   --store-arg ARG      one more argument for the store's server (repeat):
#                        its replication to a standby's store, e.g.
#                        --store-arg=--replication --store-arg=--replication-mode=sync
#   --allow-file-key     development only: RDB_VAULT_ALLOW_FILE_KEY=1
#   --listen ADDR        the listener ([::]:8443 by default; repeat for more,
#                        an IPv4 one too if callers need it)
#   --server-name NAME   a DNS name or address in the service certificate
#                        (repeat); not needed with --tls-cert
#   --tls-cert, --tls-key  a public CA's certificate and key instead
#   --allow ADDR         a caller's address or prefix (repeat): the only
#                        addresses the service's unit accepts
#   --admin USER         may run `rasterizeddb_kms admin …` (repeat)
#   --metrics ADDR       where GET /metrics answers (127.0.0.1:9464; a
#                        loopback address only), or `off`
#   --s3-*               backups, as for a shard (--s3-bucket, --s3-region,
#                        --s3-prefix (kms; a store restored from a backup is
#                        a new database and backs up under a new prefix),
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
master_key="" master_same=0 escrow_key="" allow_unescrowed=0 quorum="" kernel_hardening=0 role=active node_name=""
master_files=() master_allow=() pkcs11_devices=() anchors=() store_args=()
root_files=() listen=() names=() allow=() admins=()
tls_cert="" tls_key="" metrics="127.0.0.1:9464"
s3_endpoint="" s3_bucket="" s3_region="us-east-1" s3_prefix="kms" s3_ak="" s3_sk="" s3_path_style=0
snapshot_secs=21600 wal_flush_secs=60 retain=60
while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) sed -n '2,200p' "$0" | sed -n '/^set -euo/q;p' | sed 's/^# \{0,1\}//'; exit 0 ;;
    --kit) kit=$2; shift 2 ;;
    --root) root=$2; start=0; shift 2 ;;
    --no-start) start=0; shift ;;
    --force-config) force_config=1; shift ;;
    --root-key) root_key=$2; shift 2 ;;
    --root-file) root_files+=("$2"); shift 2 ;;
    --tpm) tpm=1; shift ;;
    --allow-file-key) allow_file_key=1; shift ;;
    --master-key) master_key=$2; shift 2 ;;
    --master-file) master_files+=("$2"); shift 2 ;;
    --master-same-as-root) master_same=1; shift ;;
    --master-allow) master_allow+=("$2"); shift 2 ;;
    --pkcs11-device) pkcs11_devices+=("$2"); shift 2 ;;
    --escrow-key) escrow_key=$2; shift 2 ;;
    --allow-unescrowed) allow_unescrowed=1; shift ;;
    --admin-quorum) quorum=$2; shift 2 ;;
    --anchor) anchors+=("$2"); shift 2 ;;
    --kernel-hardening) kernel_hardening=1; shift ;;
    --role) role=$2; shift 2 ;;
    --node-name) node_name=$2; shift 2 ;;
    --store-arg) store_args+=("$2"); shift 2 ;;
    --store-arg=*) store_args+=("${1#--store-arg=}"); shift ;;
    --listen) listen+=("$2"); shift 2 ;;
    --server-name) names+=("$2"); shift 2 ;;
    --tls-cert) tls_cert=$2; shift 2 ;;
    --tls-key) tls_key=$2; shift 2 ;;
    --allow) allow+=("$2"); shift 2 ;;
    --admin) admins+=("$2"); shift 2 ;;
    --metrics) metrics=$2; shift 2 ;;
    --s3-endpoint) s3_endpoint=$2; shift 2 ;;
    --s3-bucket) s3_bucket=$2; shift 2 ;;
    --s3-region) s3_region=$2; shift 2 ;;
    --s3-prefix) s3_prefix=$2; shift 2 ;;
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
if [ "$master_same" = 1 ]; then
  [ -z "$master_key" ] || die "--master-key or --master-same-as-root, not both"
  master_key=${root_key//\/etc\/rdb-kms-store\/root\//\/etc\/rdb-kms\/master\/}
  master_files+=("${root_files[@]}")
fi
[ -n "$master_key" ] || die "--master-key: the service's own key (or --master-same-as-root)"
case "$master_key" in
  pkcs11:*|tpm:*|okms+https://*) ;;
  file:*) [ "$allow_file_key" = 1 ] || die "a file: master key is for development only: add --allow-file-key" ;;
  *) die "--master-key: pkcs11:…, tpm:…, okms+https://… or file:…" ;;
esac
machine_bound=0
for k in "$root_key" "$master_key"; do
  case "$k" in tpm:*|pkcs11:*tpm2*) machine_bound=1 ;; esac
done
if [ "$machine_bound" = 1 ] && [ -z "$escrow_key" ] && [ "$allow_unescrowed" = 0 ]; then
  die "a TPM-bound root or master key dies with this machine, and every key with it: --escrow-key (rasterizeddb_kms escrow-keygen, offline), or --allow-unescrowed"
fi
[ -z "$escrow_key" ] || [ -f "$escrow_key" ] || die "--escrow-key $escrow_key is not a file"
case "$role" in active|standby) ;; *) die "--role: active or standby" ;; esac
if [ -z "$quorum" ]; then
  if [ ${#admins[@]} -ge 2 ]; then quorum=2; else quorum=1; fi
fi
[ "$quorum" -ge 2 ] || echo "install.sh kms: admin quorum 1: one administrator alone can grant access (name two --admin users for dual control)"
if [ -n "$s3_bucket" ]; then durability=backup; else
  durability=local
  echo "install.sh kms: no --s3-bucket: key_durability local (a key made just before this disk dies is lost with it)"
fi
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
  # Not rdb-kms into rdb-kms-admin: the unit gives it the group for the socket.
  gpasswd -d rdb-kms rdb-kms-admin >/dev/null 2>&1 || true
  if [ "$tpm" = 1 ] && getent group tss >/dev/null; then usermod -a -G tss rdb-kms-store; usermod -a -G tss rdb-kms; fi
  for a in "${admins[@]}"; do usermod -a -G rdb-kms-admin "$a"; done
fi
own() { if [ "$root" = / ]; then chown -R "$1" "${@:2}"; fi; }

install -d -m 0755 "$R/usr/local/bin" "$lib" "$unitdir"
install -d -m 0750 "$etc" "$setc"
install -d -m 0700 "$setc/root" "$setc/secrets" "$etc/tls" "$etc/master"
install -d -m 0700 "$R/var/lib/rdb-kms-store"
install -d -m 0755 "$R/var/lib/rdb-kms"
install -m 0755 "$kit/bin/rasterizeddb_kms" "$R/usr/local/bin/rasterizeddb_kms"
install -m 0755 "$kit/bin/rasterizeddb_core_enterprise" "$R/usr/local/bin/rasterizeddb_core_enterprise"
install -m 0755 "$kit/scripts/kms-store.sh" "$lib/kms-store.sh"

for f in "${root_files[@]}"; do
  [ -f "$f" ] || die "--root-file $f is not a file"
  install -m 0600 "$f" "$setc/root/$(basename "$f")"
done

for f in "${master_files[@]}"; do
  [ -f "$f" ] || die "--master-file $f is not a file"
  install -m 0600 "$f" "$etc/master/$(basename "$f")"
done
[ -z "$escrow_key" ] || install -m 0644 "$escrow_key" "$etc/escrow.pub"

# The host's kernel settings, now; the boot options at the next reboot.
install -d -m 0755 "$R/etc/sysctl.d"
install -m 0644 "$kit/config/99-rdb-kms.sysctl.conf" "$R/etc/sysctl.d/99-rdb-kms.conf"
if [ "$kernel_hardening" = 1 ]; then
  install -d -m 0755 "$R/etc/default/grub.d"
  install -m 0644 "$kit/config/99-rdb-kms.grub.cfg" "$R/etc/default/grub.d/99-rdb-kms.cfg"
fi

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
S3_PREFIX=$s3_prefix
S3_SNAPSHOT_SECS=$snapshot_secs
S3_WAL_FLUSH_SECS=$wal_flush_secs
S3_RETAIN=$retain
S3_PATH_STYLE=$s3_path_style
ANCHORS=$(IFS=,; echo "${anchors[*]}")
STORE_ARGS="${store_args[*]}"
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
  escrow_line=""
  [ -z "$escrow_key" ] || escrow_line="escrow_key /etc/rdb-kms/escrow.pub"
  [ "$allow_unescrowed" = 0 ] || escrow_line="allow_unescrowed_machine_key yes"
  [ -n "$node_name" ] || node_name=$(hostname -s 2>/dev/null || hostname)
  metrics_line="# metrics_listen 127.0.0.1:9464"
  [ "$metrics" = off ] || metrics_line="metrics_listen $metrics"
  awk -v rk="$root_key" -v mk="$master_key" -v e="$escrow_line" -v q="$quorum" -v d="$durability" -v r="$role" -v nn="$node_name" \
      -v l="$listen_lines" -v n="$name_lines" -v t="$tls_lines" -v m="$metrics_line" '
    { gsub(/@ROOT_KEY@/, rk); gsub(/@MASTER_KEY@/, mk); gsub(/@QUORUM@/, q); gsub(/@DURABILITY@/, d); gsub(/@ROLE@/, r); gsub(/@NODE@/, nn)
      if ($0 == "@ESCROW@") $0 = e; if ($0 == "@LISTEN@") $0 = l; if ($0 == "@SERVER_NAMES@") $0 = n; if ($0 == "@TLS_FILES@") $0 = t
      if ($0 == "@METRICS@") $0 = m; print }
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
  for a in "${master_allow[@]}"; do echo "IPAddressAllow=$a"; done
  [ "$allow_file_key" = 1 ] && echo "Environment=RDB_VAULT_ALLOW_FILE_KEY=1"
  # The master key's device (a TPM, a USB HSM).
  devices=("${pkcs11_devices[@]}")
  case "$master_key" in tpm:*|pkcs11:*tpm2*) devices+=("/dev/tpmrm0") ;; esac
  if [ ${#devices[@]} -gt 0 ]; then
    echo "PrivateDevices=no"
    echo "DevicePolicy=closed"
    for d in "${devices[@]}"; do echo "DeviceAllow=$d rw"; done
  fi
  # tpm2-pkcs11 keeps its tokens in a store of the user's own.
  case "$master_key" in pkcs11:*tpm2*) echo "Environment=TPM2_PKCS11_STORE=/var/lib/rdb-kms/tpm2" ;; esac
  true
} > "$unitdir/rdb-kms.service.d/callers.conf"
{
  echo "# install.sh kms: what the store may reach and open."
  echo "[Service]"
  case "$root_key" in okms+https://*) need_net=1 ;; *) need_net=0 ;; esac
  [ -n "$s3_bucket" ] && need_net=1
  [ ${#anchors[@]} -gt 0 ] && need_net=1
  # Neither a remote root key nor S3: the store has no business on any network.
  [ "$need_net" = 1 ] || echo "IPAddressDeny=any"
  if [ "$tpm" = 1 ]; then
    echo "PrivateDevices=no"
    echo "DevicePolicy=closed"
    echo "DeviceAllow=/dev/tpmrm0 rw"
  fi
  case "$root_key" in pkcs11:*tpm2*) echo "Environment=TPM2_PKCS11_STORE=/var/lib/rdb-kms-store/tpm2" ;; esac
  true
} > "$unitdir/rdb-kms-store.service.d/local.conf"

own rdb-kms-store:rdb-kms-store "$setc" "$R/var/lib/rdb-kms-store"
own root:rdb-kms "$etc"
own rdb-kms:rdb-kms "$etc/tls" "$etc/master" "$R/var/lib/rdb-kms"

if [ "$root" != / ]; then
  echo "install.sh kms: staged under $root (nothing started)"
  exit 0
fi
command -v systemctl >/dev/null && [ -d /run/systemd/system ] || die "this machine runs no systemd"
# A TPM's PKCS#11 tokens are made once, by each service's own user, before
# the first start (docs/kms-operations.md, "A TPM through tpm2-pkcs11").
tokens_missing=0
case "$root_key" in pkcs11:*tpm2*) [ -f /var/lib/rdb-kms-store/tpm2/tpm2_pkcs11.sqlite3 ] || tokens_missing=1 ;; esac
case "$master_key" in pkcs11:*tpm2*) [ -f /var/lib/rdb-kms/tpm2/tpm2_pkcs11.sqlite3 ] || tokens_missing=1 ;; esac
if [ "$tokens_missing" = 1 ] && [ "$start" = 1 ]; then
  start=0
  echo "install.sh kms: the TPM's PKCS#11 token(s) are not made yet: nothing started. Make them (docs/kms-operations.md, 'A TPM through tpm2-pkcs11'), then: systemctl start rdb-kms-store rdb-kms"
fi
sysctl --system >/dev/null || echo "install.sh kms: sysctl --system reported errors (see /etc/sysctl.d/99-rdb-kms.conf)"
if awk 'NR > 1' /proc/swaps | grep -q .; then
  echo "install.sh kms: this host has swap; the service locks all its memory, but turning swap off (or encrypting it) is better"
fi
systemctl daemon-reload
systemctl enable rdb-kms-store.service rdb-kms.service >/dev/null
if [ "$start" = 1 ]; then
  # A unit that gave up after failed starts (a wrong setting, now corrected)
  # starts again.
  systemctl reset-failed rdb-kms-store.service rdb-kms.service 2>/dev/null || true
  systemctl restart rdb-kms-store.service
  systemctl restart rdb-kms.service
  sleep 3
  systemctl --no-pager --lines=5 status rdb-kms.service || true
fi
[ "$kernel_hardening" = 0 ] || echo "install.sh kms: boot options written to /etc/default/grub.d/99-rdb-kms.cfg: run update-grub and reboot"
cat <<EOF
install.sh kms: installed (journalctl -u rdb-kms -f, journalctl -u rdb-kms-store -f).
The host's posture and this node's role: rasterizeddb_kms admin status
What is about to expire: rasterizeddb_kms admin expiring; the metrics: curl http://$metrics/metrics
The callers trust the service CA: /var/lib/rdb-kms/ca.pem (once the service has started).
Next, as root on this host:
  rasterizeddb_kms admin key create <key>
  rasterizeddb_kms admin identity create <caller>
  rasterizeddb_kms admin cert issue <caller> --csr <caller>.csr --out <caller>.pem   # or: token issue <caller> --out <caller>.token
  rasterizeddb_kms admin grant <key> <caller>
EOF
