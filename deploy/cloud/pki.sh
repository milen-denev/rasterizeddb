#!/usr/bin/env bash
# Makes a cluster's internal trust and its map, on the operator's machine,
# as one bundle per host to copy there (and nothing else): a shard's bundle
# holds its own key, the gateway's holds its own, neither holds the other's.
#
#   ./pki.sh --out ./cluster \
#     --shard 0=2001:db8:1::11 --shard 1=2001:db8:2::12 --shard 2=db2.example \
#     --gateway 2001:db8:1::10 [--gateway ...]
#
# A shard's address is what the gateways dial: its public IPv6 address (the
# links are mutual TLS with this CA, and the shard's firewall admits only
# the gateways), a DNS name, or an IPv4 address, on port 7700 unless one
# is named: --shard 3=[2001:db8::7]:7703 (several shards behind one
# address, each on its own port).
#
# Writes:
#   cluster/ca/ca.pem, ca.key        the internal CA (keep ca.key offline;
#                                    a new host needs it to be signed)
#   cluster/shard<N>/                cluster.map, cluster.id, ca.pem,
#                                    shard<N>.pem/.key, secrets/operator_password
#   cluster/gateway-<host>/          (colons as dashes) cluster.map, ca.pem, gateway.pem/.key,
#                                    secrets/api.token
#
# The CA is for the cluster's own links only (gateway <-> shard mTLS). What
# customers connect to is the gateway's public certificate, from a public CA
# or from public-cert.sh (install.sh --public-cert). A second run with the same --out adds missing
# hosts and leaves existing keys alone; a host's address is in its
# certificate, so a host that moves needs its bundle made again (delete its
# directory first).
set -euo pipefail

out=./cluster
shards=()
gateways=()
days=825
while [ $# -gt 0 ]; do
  case "$1" in
    --out) out=$2; shift 2 ;;
    --shard) shards+=("$2"); shift 2 ;;
    --gateway) gateways+=("$2"); shift 2 ;;
    --days) days=$2; shift 2 ;;
    -h|--help) sed -n '2,26p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "pki.sh: unknown argument $1" >&2; exit 2 ;;
  esac
done
[ ${#shards[@]} -gt 0 ] || { echo "pki.sh: name at least one --shard N=host" >&2; exit 2; }
[ ${#gateways[@]} -gt 0 ] || { echo "pki.sh: name at least one --gateway host" >&2; exit 2; }
command -v openssl >/dev/null || { echo "pki.sh: needs openssl" >&2; exit 2; }

umask 077
mkdir -p "$out/ca"
ca="$out/ca"
if [ ! -f "$ca/ca.key" ]; then
  openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -subj "/CN=rasterizeddb cluster CA" \
    -keyout "$ca/ca.key" -out "$ca/ca.pem" 2>/dev/null
  echo "pki.sh: CA made in $ca (keep ca.key offline)"
fi
[ -f "$out/cluster.id" ] || openssl rand -hex 16 > "$out/cluster.id"

# A shard's address, host[:port]: [2001:db8::7]:7703, 2001:db8::7, 10.0.0.7:7703,
# db2.example. The port is 7700 unless named (several shards behind one
# address, each on its own port).
host_of() {
  case "$1" in
    \[*\]:*) local h=${1#[}; echo "${h%%]:*}" ;;
    \[*\]) local h=${1#[}; echo "${h%]}" ;;
    *:*:*) echo "$1" ;;
    *:*) echo "${1%:*}" ;;
    *) echo "$1" ;;
  esac
}
port_of() {
  case "$1" in
    \[*\]:*) echo "${1##*]:}" ;;
    *:*:*|\[*\]) echo 7700 ;;
    *:*) echo "${1##*:}" ;;
    *) echo 7700 ;;
  esac
}

# A SAN for a host: an IP address or a DNS name.
san_of() {
  if [[ $1 =~ ^[0-9.]+$ || $1 == *:* ]]; then echo "IP:$1"; else echo "DNS:$1"; fi
}

# cert DIR NAME HOST: NAME.pem/.key in DIR, for HOST (and localhost).
cert() {
  local dir=$1 name=$2 host=$3
  [ -f "$dir/$name.key" ] && return 0
  printf 'subjectAltName=%s,DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n' \
    "$(san_of "$host")" > "$dir/$name.ext"
  openssl req -newkey rsa:3072 -nodes -subj "/CN=$name" -keyout "$dir/$name.key" -out "$dir/$name.csr" 2>/dev/null
  openssl x509 -req -in "$dir/$name.csr" -CA "$ca/ca.pem" -CAkey "$ca/ca.key" -CAcreateserial \
    -days "$days" -extfile "$dir/$name.ext" -out "$dir/$name.pem" 2>/dev/null
  rm -f "$dir/$name.csr" "$dir/$name.ext" "$ca/ca.srl"
}

# The map: every shard and where the gateway reaches it, the key space
# split evenly (each customer database is held whole by one shard; the
# ranges are for range-partitioned databases).
map="$out/cluster.map"
{
  echo "rasterizeddb shard map"
  echo "format 1"
  echo "cluster $(cat "$out/cluster.id")"
  echo "epoch 1"
  echo "route_v 1"
  for s in "${shards[@]}"; do
    h=$(host_of "${s#*=}") p=$(port_of "${s#*=}")
    case "$h" in *:*) echo "shard ${s%%=*} [$h]:$p" ;; *) echo "shard ${s%%=*} $h:$p" ;; esac
  done
  n=${#shards[@]}; blocks=$((1 << 48)); i=0
  for s in "${shards[@]}"; do printf 'range 0x%x %d\n' $((blocks * i / n)) "${s%%=*}"; i=$((i + 1)); done
} > "$map.new"
if [ -f "$map" ] && ! cmp -s "$map" "$map.new"; then
  echo "pki.sh: $map exists and differs; the new one is $map.new (a live cluster changes its map through the API, not here)"
else
  mv "$map.new" "$map"
fi

for s in "${shards[@]}"; do
  id=${s%%=*} host=$(host_of "${s#*=}") port=$(port_of "${s#*=}")
  d="$out/shard$id"
  mkdir -p "$d/secrets"
  cert "$d" "shard$id" "$host"
  cp "$ca/ca.pem" "$map" "$out/cluster.id" "$d/"
  # The shard's own bootstrap operator (role `rasterized`), local to it.
  [ -f "$d/secrets/operator_password" ] || openssl rand -base64 33 | tr -d '\n/+=' > "$d/secrets/operator_password"
  echo "$host" > "$d/host"
  echo "$port" > "$d/port"
  echo "pki.sh: shard $id ($host port $port) -> $d"
done

for host in "${gateways[@]}"; do
  # Colons (IPv6) as dashes: a directory name scp and shells take as is.
  d="$out/gateway-${host//:/-}"
  mkdir -p "$d/secrets"
  cert "$d" gateway "$host"
  cp "$ca/ca.pem" "$map" "$d/"
  # One API token for every gateway, so the provisioning service talks to
  # any of them.
  [ -f "$out/api.token" ] || openssl rand -hex 32 > "$out/api.token"
  cp "$out/api.token" "$d/secrets/api.token"
  echo "$host" > "$d/host"
  echo "pki.sh: gateway $host -> $d"
done

chmod -R go-rwx "$out"
echo "pki.sh: copy each host's directory to it (scp -r), then run install.sh there"
