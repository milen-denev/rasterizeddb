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
arguments. It replaces the binary, the script and the unit, and restarts the
service. It keeps the config, the certificates and the data
(`--force-config` rewrites the config). Upgrade the shards one at a time.
A shard is down for the seconds its restart takes, and its customers cannot
connect meanwhile. To make their new logins wait instead of fail, pause the
shard's routes first (`PUT /v1/shards/{id}/routes/{db}/*` with `{"state":
"paused", "drain_secs": 30}`). Logins then wait at the gateway, up to
`route_pause_wait_secs`. Reopen the routes once the shard answers. Then
upgrade the gateways, one at a time behind the load balancer.

## Adding a host

- **A gateway:** run `pki.sh` again with the new `--gateway`, then install
  it. It reads the same map and uses the same API token.
- **A shard:** run `pki.sh` again with the new `--shard`. That writes
  `cluster.map.new`, because a live cluster's map changes through the API
  and not from a file. Install the shard, then add it to the running map:
  `POST /v1/shards {"id": 3, "address": "[2001:db8:4::14]:7700"}`. New databases can
  be placed there right away.
