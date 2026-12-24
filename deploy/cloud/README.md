# RasterizedDB Cloud on real machines

The service runs as systemd services, one role per machine:

- **Shards** hold the customer databases. Each customer database lives
  whole on one shard.
- **Gateways** are what customers connect to: PostgreSQL clients on 6432,
  native clients on 61170. Each customer is routed by database and login to
  the shard holding its database. The gateway also serves the configuration
  API on 9102, which only the provisioning service may reach.
- **An S3 service** (AWS S3, R2, B2, Wasabi, a MinIO/RustFS cluster) holds
  the backups. It is external: nothing here runs it.

`docker/cloud` runs the same binaries and scripts in containers on one
machine, for testing. It is not a way to run the service.

## What each machine holds

| | shard host | gateway host |
|---|---|---|
| binary | `rasterizeddb_core_enterprise` | `rasterizeddb_gateway_enterprise` |
| unit | `rdb-shard.service` | `rdb-gateway.service` |
| its own key | `tls/shard<N>.key` (mTLS to the gateways) | `tls/gateway.key` (mTLS to the shards), the public certificate's key |
| secrets | `operator_password` (its local `rasterized` role), the S3 keys | `api.token` |
| listens | 7700 on its private address (rshard, gateways only); 5432 and 61170 on loopback (the operator, on the host) | 6432, 61170 (customers); 9102 and 9101 on loopback by default (API, metrics) |
| data | `/var/lib/rasterizeddb` | `/var/lib/rdb-gateway` (its copy of the map, stored settings, routes) |

No machine holds another's key. The internal CA's key (`cluster/ca/ca.key`)
stays on the operator's machine, offline.

## Installing

On the operator's machine, from this repository:

```sh
cd deploy/cloud
./make-kit.sh                      # kit/ and kit.tar.gz: binaries, scripts, configs, units
./pki.sh --out ./cluster \
  --shard 0=2001:db8:1::11 --shard 1=2001:db8:2::12 --shard 2=2001:db8:3::13 \
  --gateway 2001:db8:1::10         # the CA, the map, a bundle per host
```

Then, for each shard:

```sh
scp -r kit cluster/shard0 s3-access-key s3-secret-key root@[2001:db8:1::11]:/root/
ssh root@2001:db8:1::11 /root/kit/install.sh shard --bundle /root/shard0 \
  --private-addr 2001:db8:1::11 \
  --s3-bucket rdb-backups --s3-region eu-central-1 \
  --s3-access-key-file /root/s3-access-key --s3-secret-key-file /root/s3-secret-key
ssh root@2001:db8:1::11 shred -u /root/s3-access-key /root/s3-secret-key
```

For a MinIO- or RustFS-style store, add `--s3-endpoint https://… --s3-path-style`.

And each gateway:

```sh
scp -r kit cluster/gateway-2001-db8-1--10 root@[2001:db8:1::10]:/root/
ssh root@2001:db8:1::10 /root/kit/install.sh gateway --bundle /root/gateway-2001-db8-1--10 \
  --public-cert /etc/letsencrypt/live/db.example.com/fullchain.pem \
  --public-key  /etc/letsencrypt/live/db.example.com/privkey.pem
```

With a certificate from `/etc/letsencrypt/live/…`, install.sh also adds a
certbot deploy hook. After each renewal it copies the new pair to
`/etc/rasterizeddb/tls/public.*`, and the gateway serves it to new
connections within `tls_reload_secs` (60 s) without a restart. Open
sessions keep theirs. With another ACME client, copy the pair there the
same way: write to a `.new` file, then rename over the old one.

Without a public CA, make the pair with your own:

```sh
./public-cert.sh --out ./public --name db.example.com --ip 203.0.113.7 --ip 2001:db8:1::10
```

Pass `public/db.example.com.pem` and `.key` to install.sh, give customers
`public/client-ca.pem` to trust, and keep `client-ca.key` offline. Use the
same `--out` for every gateway, so customers trust one file. Do not pass a
plain `openssl req -x509` certificate: it is a CA's, strict clients refuse it
as a server's own, and install.sh does too.

Start the shards first: a gateway refuses customers until it reaches them.
`journalctl -u rdb-shard -f` and `journalctl -u rdb-gateway -f` follow them.

## The network

```
customers ──6432/61170 (IPv4 and IPv6)──▶ gateway
gateway   ──7700, mTLS, public IPv6────▶ shards ──443──▶ S3
provisioning ──9102──▶ gateway (API, bearer token, loopback)
```

**Gateways reach shards over the shards' public IPv6 addresses.** Cloud
providers charge for public IPv4 addresses (OVH from 1 October 2026), and a
shard needs none: customers never connect to it. Give `pki.sh` each
shard's IPv6 address (`--shard 0=2001:db8:1::11`); the map then names it
`[2001:db8:1::11]:7700`, and `install.sh --private-addr` binds rshard to
it.

That link crosses the public internet, so it must not depend on being
hidden:

- it is mutual TLS with the cluster's own CA: a shard admits only a peer
  holding a gateway certificate that CA signed, and a gateway only a shard
  it signed;
- a shard admits only sessions for databases it hosts;
- each shard's firewall admits port 7700 from the gateways' IPv6 addresses
  and nothing else.

```sh
# on each shard (ufw handles IPv6 when IPV6=yes in /etc/default/ufw)
ufw default deny incoming
ufw allow from 2001:db8:1::10 to any port 7700 proto tcp     # each gateway
ufw allow from <admin network> to any port 22 proto tcp
```

The shard's own pgwire and native ports (5432, 61170) stay on loopback.
On each gateway, open 6432 and 61170 to customers. Leave 9102 on loopback
(the default, `--api-bind`) and run the provisioning service on the gateway
host, or bind it to an address only the provisioning host can reach.

## Backups

Backups are sold per database: the backup add-on is the `backup` feature,
off by default in `shard.conf`. A shard's snapshots and archived log take in
only its databases with the add-on on, plus the operator's own database.
Switching the add-on on takes effect at the next log shipment and starts a
snapshot of the shard, so the database has a restore point within minutes.
Switching it off stops archiving that database's log, and its older backups
age out with retention.

A database with the add-on can be restored to any point from its first
snapshot onward, up to the last log shipment (every 60 s by default). A time
lands on the last shipment at or before it, so it is as fine as that
interval (`--wal-flush-secs`). The
restore goes into a new database on the same shard, as described in
`docker/cloud/README.md`. Any database can be copied as it is now.

## Upgrades

Build a new kit, copy it, and run `install.sh` again with the same
arguments. It replaces the binary, the script and the unit, and keeps the
config, the certificates and the data (`--force-config`
rewrites the config and keeps the one before as `<config>.prev`).
Then the running service **hands over** to the new version where it can: it
passes on its listening sockets, so no connection is refused
([zero downtime](../../docs/zero-downtime.md)). Where it cannot, the service is
restarted. That is so when the running version is too
old (a gateway before 1.2.7, a shard before 1.2.10) and when the start script,
the `.env` file or a shard's secrets changed. `--restart` always restarts.

- **The check first.** The new gateway reads the config before anything is
  replaced (`--check-config`, from 1.2.10 on), with `--force-config` the one
  the script has just made. If it refuses it, the script
  ends and the old version goes on as installed, with the config it had.
- **A hand-over that fails** leaves the old version serving. The script puts
  its program back in place, and with `--force-config` its config, so that a
  crash does not start the new one, prints the log and exits 1.
- **Sessions stay** on the gateway they are on: from 1.2.10 on both sides the old
  process goes on for up to an hour with the sessions it has, then closes the
  idle ones over five minutes (`handover_linger_secs`,
  `handover_linger_spread_secs`). The host needs the memory for both. A second
  update first ends the process that still stays from the one before. After an
  update that closes a hole, end the old process at once:
  `POST /v1/handover/drain`.
- **The replaced program** stays beside the new one as `<program>.prev`.
- **Going back:** run the older kit's `install.sh`. For a shard it asks the
  program that is installed which version the data needs (`--data-dir-oldest`)
  and refuses an older one, or when there is no answer. `--allow-older`
  overrides that.

Upgrade the shards one at a time, then the gateways one at a time behind the
load balancer. A shard's restart is a pause for its clients: the kit's gateway
config has `shard_down_wait_secs = 30`, so statements wait for the shard and
then run. A transaction that is open on the shard is lost, unless every gateway
holds the shard first (`PUT /v1/shards/{id}/hold`, with `shard_hold = on`; see
[Restarting a shard under its clients](../../docs/gateway.md#restarting-a-shard-under-its-clients)).

## Adding a host

- **A gateway:** run `pki.sh` again with the new `--gateway`, then install
  it. It reads the same map and uses the same API token.
- **A shard:** run `pki.sh` again with the new `--shard`. That writes
  `cluster.map.new`, because a live cluster's map changes through the API
  and not from a file. Install the shard, then add it to the running map:
  `POST /v1/shards {"id": 3, "address": "[2001:db8:4::14]:7700"}`. New databases can
  be placed there right away.

## The key service

`rasterizeddb_kms` holds key-encryption keys and wraps and unwraps data keys
with them over `kms+https://`, the protocol the vaults (`KEY PROVIDER`,
`ROTATE KEY TO`) and customer-controlled databases (`ENCRYPTION KEY`)
already speak. It runs on a host of its own, as two services:

- **`rdb-kms-store`**: an enterprise server on a unix socket only
  (`/run/rdb-kms-store/rdb.sock`, mode 660, group `rdb-kms`), no TCP port.
  Its vault `kms_vault` holds each key version's material, sealed first by
  the service's own master key (the store never sees a key in the clear)
  and then under the root key (`--root-key`): an HSM or TPM through PKCS#11 (`pkcs11:`), a TPM
  (`tpm:`, a server built with `--features tpm`), OVHcloud KMS
  (`okms+https://`) while no HSM exists, or a file (`file:`, development
  only, refused without `--allow-file-key`). The audit is the ledger table
  `kms_audit`: append-only under a retention lock, hash-chained by the
  server and again row to row by the service.
- **`rdb-kms`**: the service, as user `rdb-kms`, logged in to the store by
  peer authentication. It listens on `[::]:8443` (TLS 1.3 only) and admits
  only the addresses given with `--allow` (`IPAddressAllow`). Its certificate
  comes from its own CA (`--server-name`), or from a public CA
  (`--tls-cert`, `--tls-key`). Administration is a CLI on the host, over
  `/run/rdb-kms/admin.sock` (root and group `rdb-kms-admin`), never the
  network. Its master key (`--master-key`, or `--master-same-as-root`) is
  opened by this process only: it seals what goes to the store and signs the
  metadata, every audit row and the lease. At start it locks all its memory,
  checks the host (swap, lockdown, `memfd_secret`, confidential VM: `admin
  status`), and refuses metadata the master key did not sign or a store that
  went back in time. docs/kms-hardening.md has the whole model.

```sh
./make-kit.sh
scp -r kit okms.pem okms.key root@[2001:db8:9::20]:/root/
ssh root@2001:db8:9::20 /root/kit/install.sh kms \
  --root-key 'okms+https://eu-west-lim.okms.ovh.net/api/<okms-id>/v1/servicekey/<key-id>?cert=/etc/rdb-kms-store/root/okms.pem&cert-key=/etc/rdb-kms-store/root/okms.key' \
  --root-file /root/okms.pem --root-file /root/okms.key \
  --master-same-as-root --master-allow <the OKMS endpoint's address> \
  --escrow-key /root/escrow.pub --admin alice --admin bob \
  --anchor s3://rdb-kms-anchors/kms --kernel-hardening \
  --server-name kms.example.com --server-name 2001:db8:9::20 \
  --allow 2001:db8:1::10 --allow 2001:db8:1::11 \
  --s3-bucket rdb-kms-backups --s3-region eu-west-1 \
  --s3-access-key-file /root/ak --s3-secret-key-file /root/sk
ssh root@2001:db8:9::20 shred -u /root/okms.key /root/ak /root/sk
```

The escrow key pair is made once, on an offline machine
(`rasterizeddb_kms escrow-keygen --private-out escrow.key --public-out
escrow.pub`); only `escrow.pub` goes to the service. With two `--admin`
users the quorum is 2: a grant, a certificate, a token, enabling a key,
scheduling or cancelling a destruction and moving a root of trust each
return a pending id that another administrator approves (`admin pending`,
`admin approve <id>`, `admin reject <id>`).

Then a key per vault, an identity per caller, a credential and a grant:

```sh
# on the caller's host: its key never leaves it
rasterizeddb_kms csr --name cp-store --key-out /etc/rdb-cloud/kms/cp-store.key --csr-out cp-store.csr
# on the key service's host, as root
rasterizeddb_kms admin key create cp_pii
rasterizeddb_kms admin identity create cp-store
rasterizeddb_kms admin cert issue cp-store --csr cp-store.csr --out cp-store.pem
rasterizeddb_kms admin grant cp_pii cp-store          # --ops wrap|unwrap|both
rasterizeddb_kms admin ca > ca.pem                     # the same as /var/lib/rdb-kms/ca.pem
```

Copy `cp-store.pem` and `ca.pem` back to the caller. The vault moves over
with one statement, run where the vault is:

```sql
VAULT cp_pii ROTATE KEY TO 'kms+https://kms.example.com:8443/v1?key=cp_pii&cert=/etc/rdb-cloud/kms/cp-store.pem&cert-key=/etc/rdb-cloud/kms/cp-store.key&ca=/etc/rdb-cloud/kms/ca.pem'
```

A bearer token with the certificate (a second factor; alone only with
`require_client_cert no`): `admin token issue <caller> --out <file> [--days
N]` (shown once, only its SHA-256 kept, 90 days by default), and
`token-file=<file>` in the URI. A grant can be narrowed to contexts:
`--context 'rasterizeddb:shop*'`.

The other admin operations: `key list | rotate | set-rotation <key> <days> |
disable | enable | schedule-destroy [--days N≥7] | cancel-destroy` (`key
create --backend hsm` makes a key inside the master key's PKCS#11 token,
`--rotate-days N` rotates it by itself), `revoke`, `grants`,
`identity list`, `cert revoke <fingerprint>`, `token revoke <id>`, `audit
[--key K] [--after-seq N] [--limit N]`, `audit-verify`, and `root-rotate
'<uri>'` to move the store's vault to another root key (write the new URI
into `/etc/rdb-kms/kms.conf` as well), `master-rotate '<uri>'` likewise for
the master key, and `status`. A rotation adds a key version: new
wraps use it, old ciphertexts keep unwrapping. A destruction erases the
material once its waiting period ends (the vault's `RETAIN DELETED` enforces
the same period); the key's audit rows stay.

**More than one node.** One node serves at a time: the one holding the
lease (`kms_lease`, renewed every 10 s). A standby is a second host whose
store is a replica of the first's (synchronous replication), installed with
`--role standby` and the same master key provider (an HSM or OVHcloud KMS
both hosts reach; a TPM cannot be shared). It answers 503 to everything
until `rasterizeddb_kms admin promote` (once the active node is down; `--force`
only once it is fenced). Callers list every node:
`kms+https://kms-a:8443,kms-b:8443/v1?key=…` and move on past a node that is
down or standing by; a refusal (401/403/404) is never retried elsewhere.

**Disaster recovery.** When the store's backup survived but its root or
master key did not (a TPM with its machine, a lost HSM): restore the store,
then `rasterizeddb_kms recover --escrow-private escrow.key` with the
service stopped. It opens the master key from the escrow, puts every key
version from its recovery copy into a new vault under the configured root
key, and wraps the master key under the configured master key. HSM-backed
keys come back only from the token's own backup.
