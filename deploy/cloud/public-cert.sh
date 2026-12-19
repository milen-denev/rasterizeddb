#!/usr/bin/env bash
# Makes the certificate customers see on a gateway, signed by a CA of your
# own, where no public CA (Let's Encrypt) issues one:
#
#   ./public-cert.sh --out ./public --name db.example.com \
#     [--ip 203.0.113.7 --ip 2001:db8:1::10] [--days 397]
#
# Run it on the operator's machine. Writes:
#   public/client-ca.pem        what customers trust (sslrootcert=,
#                               Trust=RootCa, load_ca): the same for every
#                               gateway, and it outlives their certificates
#   public/client-ca.key        signs new ones: keep it offline, never on a
#                               gateway
#   public/<name>.pem, .key     the gateway's: its certificate and then the
#                               CA's (install.sh gateway --public-cert,
#                               --public-key)
#
# Run again for another gateway, or with --renew for a new certificate of
# the same name (and the same addresses, unless --ip gives others); the CA
# is made once and kept. Customers who trust
# client-ca.pem notice neither. One who pins a certificate's fingerprint
# must be given the new one first.
#
# Not `openssl req -x509` alone: that makes a CA's certificate, and strict
# clients (rustls: CaUsedAsEndEntity) refuse one as a server's own.
set -euo pipefail

out=./public
name=""
sans=()
days=397
renew=0
while [ $# -gt 0 ]; do
  case "$1" in
    --out) out=$2; shift 2 ;;
    --name) name=$2; shift 2 ;;
    --ip) sans+=("IP:$2"); shift 2 ;;
    --days) days=$2; shift 2 ;;
    --renew) renew=1; shift ;;
    -h|--help) sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "public-cert.sh: unknown argument $1" >&2; exit 2 ;;
  esac
done
die() { echo "public-cert.sh: $*" >&2; exit 1; }
[[ $name =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] || die "--name is the DNS name customers connect to"
[ "$name" != client-ca ] || die "client-ca is the CA's own file name"
command -v openssl >/dev/null || die "needs openssl"
[ ! -f "$out/$name.key" ] || [ "$renew" = 1 ] || die "$out/$name.key exists: --renew makes a new certificate and key"

umask 077
mkdir -p "$out"
ca="$out/client-ca"
if [ ! -f "$ca.key" ]; then
  [ ! -f "$ca.pem" ] || die "$ca.pem is here without its key: bring the key back, or customers must trust a new CA"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 -days 3650 \
    -subj "/CN=RasterizedDB gateways CA" -addext "basicConstraints=critical,CA:TRUE,pathlen:0" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout "$ca.key" -out "$ca.pem" 2>/dev/null
  echo "public-cert.sh: CA made: $ca.pem for your customers, $ca.key to keep offline"
fi

t=$(mktemp -d "$out/.new.XXXXXX")
trap 'rm -rf "$t"' EXIT
san="DNS:$name"
# A renewed certificate keeps the addresses of the one it replaces, unless
# --ip gives them anew: a client that connects by address checks them.
if [ ${#sans[@]} = 0 ] && [ -f "$out/$name.pem" ]; then
  while read -r a; do sans+=("IP:$a"); done < <(openssl x509 -in "$out/$name.pem" -noout -ext subjectAltName | tr ',' '\n' | sed -n 's/^ *IP Address://p')
fi
for s in "${sans[@]}"; do san="$san,$s"; done
printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=%s\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n' "$san" > "$t/ext"
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 -subj "/CN=$name" -keyout "$t/key" -out "$t/csr" 2>/dev/null
openssl x509 -req -in "$t/csr" -CA "$ca.pem" -CAkey "$ca.key" -set_serial "0x$(openssl rand -hex 15)" -sha256 -days "$days" \
  -extfile "$t/ext" -out "$t/leaf" 2>/dev/null || die "could not sign the certificate (is every --ip an address?)"
openssl verify -x509_strict -purpose sslserver -verify_hostname "$name" -CAfile "$ca.pem" "$t/leaf" >/dev/null || die "the certificate does not verify against $ca.pem"
cat "$t/leaf" "$ca.pem" > "$t/pem"
mv "$t/key" "$out/$name.key"
mv "$t/pem" "$out/$name.pem"
echo "public-cert.sh: $name ($san) -> $out/$name.pem, $out/$name.key, until $(openssl x509 -in "$out/$name.pem" -noout -enddate | cut -d= -f2)"
