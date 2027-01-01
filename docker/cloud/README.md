# The local cloud

RasterizedDB as a hosted service, on one machine. It has one **gateway**
that every customer logs in to and three **shards** that hold the
customers' databases. Each customer gets one database on one shard.

This directory is the cluster only. Deciding who is a customer, which
plan they are on and which shard they go to is a provisioning service's
job, and that service lives outside this repository. It drives the cluster
through the enterprise gateway's configuration API, using the per-shard
tenant, hosting and route calls below.

```
 customers ──► gateway :6432 (PostgreSQL) :61170 (native)   ┐ public network
                 │  SCRAM + TLS, route: database → shard   │
                 │  config API :9102, metrics :9101 (loopback only)
                 ▼  mTLS (rshard)                           ┘
          shard0   shard1   shard2                          internal network,
          strict tenant mode, deny-list, features           no way in or out
```

## Running it

```sh
cd docker/cloud
./build.sh                  # the two binaries, built inside Ubuntu 26.04 (minutes, cold)
docker compose up -d --wait # init (certs, map, secrets) runs once, then shards, then gateway
# a tenant by hand: made on shard 1, hosted there, routed to it
./api.sh POST /v1/shards/1/tenants '{"name": "acme", "owner": "acme_admin", "password": "a-long-password",
                                     "features": {"kv": false}, "limits": {"connections": 20, "storage": "5GB"}}'
./api.sh PUT '/v1/shards/1/hosted/acme/*'
./api.sh PUT '/v1/shards/1/routes/acme/*' '{"state": "open"}'
psql "host=127.0.0.1 port=6432 user=acme_admin dbname=acme sslmode=require"
./smoke.sh                  # the end-to-end check (starts and removes its own cloud)
```

`docker compose down` stops the cloud and keeps the data.
`docker compose down -v` removes all of it, including the certificates and
secrets, so the next `up` makes a new cluster.

## What a customer gets, and what they don't

- **A database of their own.** `POST /v1/shards/{id}/tenants` runs
  `CREATE TENANT` on that shard: the database, with the customer's owner
  role in it. Hosting the whole database there (`acme *`) and routing it
  (`PUT /v1/shards/1/routes/acme/*`) locks the owner, and every role they make in
  it, to that shard for every session.
- **No way out of it.** The shards run strict tenant mode, so a customer
  cannot see or reach other databases, server settings, storage paths,
  other sessions, the query log, or the Redis port. The gateway refuses a
  pinned session the statements it answers itself (`SHOW GATEWAY`,
  rebalancing, client statistics). It also refuses fan-out and route-key
  overrides. A login with no route, the operator included, is refused at
  the gateway.
- **Both protocols.** PostgreSQL clients on 6432, native clients
  (`rasterizeddb_client`, Studio) on 61170. Native logins are the native
  protocol's own SCRAM exchange, bound to the TLS connection, checked
  against the same roles, and routed and locked to the shard the same way.
  A native connection is one native session on its shard, so transactions,
  temporary tables and sequences work as they do on a direct connection.
  A route edit ends it once no transaction is open, then closes the
  client's connection, and the client's reconnect lands wherever the route
  now points.
- **The other protocols, each on a port of the deployment's own.** A
  shard also serves MySQL (3306), SQL Server (1433), Redis (6379), the
  message broker (7171), Kafka (9092), AMQP (5672) and MQTT (1883) on its
  private address. Their logins are inside TLS, so the gateway cannot
  route them by user: `PUT /v1/forwards/{port}` gives a deployment a
  gateway port (20000 to 39999) carried to one of those listeners on its
  shard, with the database's firewall rule applied (`label`).
  - `"tls": "terminate"` (Redis, broker, Kafka, AMQP, MQTT, which are TLS
    from the first byte): the gateway answers the client with its public
    certificate (`tls_cert`, the one the PostgreSQL port has, renewed with
    it), so a client verifies it by the gateway's host name
    (`redis-cli --tls`, `amqps://`, `mqtts://`, Kafka `SASL_SSL`, with the
    system's CAs and no `insecure` flag). The gateway then opens its own
    TLS 1.3 session to the shard and verifies the shard's certificate
    against the cluster CA and the shard's address, as on the rshard link,
    before a byte is relayed. A shard that does not verify ends the
    connection; nothing falls back to an unverified or plaintext hop. It
    needs `tls_cert` and `shard_trust = ca:` on the gateway (`409`
    otherwise), and the shard's listeners presenting the cluster
    certificate, which `scripts/shard.sh` gives them (`--pg-cert`).
  - `"tls": "passthrough"` (the default, and the only mode for MySQL and
    SQL Server, whose TLS starts inside their own protocol): the bytes as
    they are. The client's TLS is with the shard, whose certificate is the
    cluster's, not one for the gateway's name: it encrypts, and a client
    cannot verify it without the cluster CA and the shard's address.
- **The deny-list** (`config/shard.conf`, `deny_statement`). These are
  statements no customer may run, matched on their leading words past
  comments, `EXPLAIN` and `PREPARE … AS`; `*` stands for any run of words
  (`COPY * PROGRAM`). A match fails with `42501`. The operator is not held
  to the list.
- **Features** (`config/shard.conf`, `feature NAME on|off`). Each shard has
  its defaults, and each tenant can override them through the API. A
  statement of a disabled feature fails with `0A000`. A change applies to
  the tenant's next statement, with no reconnect.

| feature | covers |
|---|---|
| `kv` | `KV …` statements |
| `ledger` | `CREATE LEDGER TABLE`, `ALTER LEDGER` |
| `vault` | `VAULT …`, `CREATE/ALTER/DROP VAULT`, `ENCRYPTED WITH VAULT` columns |
| `broker` | `BROKER …` statements |
| `listen_notify` | `LISTEN`, `UNLISTEN`, `NOTIFY`, `pg_notify()` |
| `roles` | `CREATE/ALTER/DROP ROLE` or `USER` inside the tenant's database |
| `branching` | `… BRANCH`, `SHOW BRANCH(ES)` — strict tenant mode refuses these to tenants anyway today (a branch is a database) |
| `import` | `IMPORT …` — likewise refused by strict tenant mode today |
| `search` | `search_text` columns |
| `semantic_search` | `search_text` columns declared semantic |
| `vector` | `vector`, `halfvec` and `sparsevec` columns |
| `columnar` (preview) | columnar, column-only, analytics and settling tables, `.crdb` files |
| `javascript` (preview) | functions, procedures and triggers in JavaScript; off unless switched on. The server has to allow it too (`SET CONFIG js.enabled = on`): the API does that when it switches the feature on |
| `backup` | no statement: the shard's backups take the database in |
| `ha` | no statement: the database's log is archived for a standby to follow |

Switching off `search`, `semantic_search`, `vector` or `columnar` stops new
tables and columns of that kind. Those a tenant already has can still be read
and written. Switching off `javascript` also stops the functions, procedures
and triggers the tenant already has; they are kept, and run again once it is
on. `SHOW FEATURES` lists every feature the shard knows, and
`GET /v1/shards/{id}/features` gives the same list.

A server from before these switches (1.3.0 and older) ignores them: after going
back to one, every tenant has `search`, `semantic_search`, `vector` and
`columnar`, and JavaScript too if `js.enabled` is on. They apply again once the
newer server is back.

## Operating it

`api.sh METHOD PATH [JSON]` makes one call to the configuration API. It
reads the token from the gateway container unless `RDB_CLOUD_TOKEN` is
set. These are the calls a provisioning service makes:

Everything but the port forwards is under `/v1/shards`:

| call | does |
|---|---|
| `GET /v1/shards[/{id}]` | the map (epoch, shards, text), or one shard |
| `POST /v1/shards` | `{"id", "address", "standbys"?}`: a shard added, owning nothing yet (start it with the map text the call returns) |
| `PATCH /v1/shards/{id}` | `{"address"?, "standbys"?}` |
| `DELETE /v1/shards/{id}` | only once it owns no range and no route points at it |
| `GET /v1/shards/{id}/features` | the features this shard knows |
| `GET /v1/shards/{id}/tenants[/{name}]` | a shard's tenants: owner, limits, features in force |
| `POST /v1/shards/{id}/tenants` | `{"name", "owner", "password", "limits"?, "features"?}`: `CREATE TENANT` |
| `PATCH /v1/shards/{id}/tenants/{name}` | `{"features": {"kv": false, "roles": null}}` (`null` is the shard's default), `{"limits": {…}}` (replaces them all); live at the tenant's next statement |
| `DELETE /v1/shards/{id}/tenants/{name}` | `DROP TENANT`: the database and its data |
| `PUT`, `DELETE /v1/shards/{id}/hosted/{db}/{role}` | whether the shard admits pinned sessions of that login (`*`: every role of `db`) |
| `GET /v1/shards/{id}/routes` | the routes to the shard, each with its state, sessions and sessions in a transaction |
| `PUT /v1/shards/{id}/routes/{db}/{role}` | `{"state": "open" \| "paused", "drain_secs"?: N}`: where the gateway sends that login |
| `DELETE /v1/shards/{id}/routes/{db}/{role}` | removes the route |
| `GET /v1/forwards` | the port forwards open now: `{"forwards": [{"port", "target", "label", "tls"}]}` |
| `PUT /v1/forwards/{port}` | `{"target": "[shard address]:6379", "label"?: "<database>", "tls"?: "passthrough" \| "terminate"}`: stored and open at once; the same again is a no-op, another target or mode re-opens the port. `terminate` is refused for 3306 and 1433 (`400`) and on a gateway without a public certificate or a cluster CA (`409`) |
| `DELETE /v1/forwards/{port}` | closes and forgets it |
| `GET /v1/shards/{id}/tenants/{name}/roles` | the database's roles (login, owner, superuser, limits, what each is granted, what it owns), its tables and views, and the table privileges there are |
| `PUT /v1/shards/{id}/tenants/{name}/roles/{role}` | `{"password"?, "login"?, "grants": [{"table": "t" \| "*", "privileges": ["SELECT", …]}], "connection_limit"?, "valid_until"?}`: a role of that database with exactly those table privileges (made when missing; never a superuser, `CREATEROLE`, the owner or the operator), hosted and routed. `*` is every table and view now and the ones the owner makes later. On each gateway; the password only once |
| `DELETE /v1/shards/{id}/tenants/{name}/roles/{role}` | its route removed, its privileges revoked, what it made given to the owner, the role dropped |

Statistics and admin views, all read as the shards' operator:

| call | does |
|---|---|
| `GET /v1/overview` | every shard's status (reachable, round trip, epochs) and backup status, and the gateway's counters |
| `GET /v1/shards/{id}/status` | reachable, round trip in ms, map and schema epoch |
| `GET /v1/shards/{id}/{view}` | `stats` and `tables` (`?database=`), `tables/{t}`, `storage`, `load`, `backup`, `backups`, `replication`, `queries`, `query-stats`, `config`, `prepared`: the shard's own `SHOW` as rows |
| `POST /v1/shards/{id}/backup` | `{"kind": "database" \| "wal" \| "prune"}` |
| `GET /v1/shards/{id}/tenants/{name}/stats` | one customer: limits, features, database statistics, routes with sessions, clients' latency and errors, latest statements |

**Editing one thing slows nothing else.**
- *A map edit* (adding a shard, changing an address) is installed on
  every shard and then on the gateway, one epoch up. Editors take turns,
  but sessions never wait on them. A tenant's session does not even see
  the epoch change: a database its shard holds whole (`db *`) is outside
  the range map altogether, so its tables are never range-checked, its
  statements are never refused for a map epoch, and they are never fanned
  out.
- *A route edit* touches that route only. While a route is `paused`, its
  new logins wait (`route_pause_wait_secs`, 30) instead of failing, and
  its open sessions end once idle: each first finishes the transaction it
  is in. With `drain_secs` the call waits until the route has no session
  left and says so (`drained`). Every other tenant goes on as before.
- *Features and limits* (`PATCH …/tenants/{name}`) apply at the tenant's
  next statement, with no reconnect.

The order matters. To make a customer: create the tenant, then host it,
then open its route, so no login reaches a shard that does not hold it
yet. To move one: pause its route with `drain_secs`, move the data, then
open the route on the new shard. To remove one: pause and drain, drop the
tenant, unhost it, and delete the route.

The operator reaches a shard directly, as `rasterized` in `postgres`, from
the internal network. The password is in the `state` volume:

```sh
pw=$(docker compose exec -T gateway cat /state/secrets/operator_password)
docker run --rm -it --network rdb-cloud_shards -e PGPASSWORD="$pw" postgres:17 \
  psql -h shard1 -U rasterized -d postgres -c 'SHOW TENANTS'
```

## Backups and restore

`s3` is the backup store (RustFS, S3-compatible), on the shards' network;
`s3-bucket` makes the bucket once. Every shard backs up its whole data
directory, every customer database on it, to its own prefix
(`s3://rdb-backups/shard<N>/`):

- a **snapshot** at start and every `RDB_CLOUD_SNAPSHOT_SECS` (6 h);
- the **log** every `RDB_CLOUD_WAL_FLUSH_SECS` (60 s), so a restore loses
  at most that much;
- the newest `RDB_CLOUD_RETAIN_SNAPSHOTS` (14) snapshots kept, with the
  log they need.

A shard starts even when the store does not answer and holds its log until
it does. The store's keys are made by `init` (`secrets/s3_*`); its console
is on `127.0.0.1:9103`.

**Restoring one customer database** never touches the original: it is
copied into a new database on the same shard, as it was at a point in time
(or now), with the roles and passwords it had then and today's limits and
features.

```sh
./api.sh POST /v1/shards/1/tenants/acme/restore '{"name": "acme_before", "at": "2026-11-28T13:20:00Z"}'
./api.sh PUT  '/v1/shards/1/hosted/acme_before/*'
./api.sh PUT  '/v1/shards/1/routes/acme_before/*' '{"state": "open"}'
```

A time is as fine as the log interval: the restore lands on the last log
shipment at or before it (`RDB_CLOUD_WAL_FLUSH_SECS`, 60 s), since log
records carry no timestamp. `"lsn": N` is exact.

That is `RESTORE TENANT acme AS acme_before AT '…'` on the shard, a
branch of `acme` without a merge base (`CREATE BRANCH … AS OF TIMESTAMP …
WITHOUT BASE`). A past point downloads the shard's snapshot and replays
the log up to it. The customer-management service does the three calls in
one (`restore`), and undoes the first two if the last fails.

`POST /v1/shards/{id}/backup` `{"kind": "database" | "wal" | "prune"}` runs
a snapshot, ships the log, or applies retention now. `GET
/v1/shards/{id}/backup` and `/backups` are the status and the list.

`POST /v1/shards/{id}/tenants/{name}/password` `{"password"}` gives the
owner a new password (sessions already open stay).

## Knobs

| env | default | |
|---|---|---|
| `RDB_CLOUD_BIND` | `127.0.0.1` | where the gateway's client ports are published (`0.0.0.0` to offer them) |
| `RDB_CLOUD_PG_PORT`, `RDB_CLOUD_NATIVE_PORT` | `6432`, `61170` | |
| `RDB_CLOUD_API_PORT`, `RDB_CLOUD_METRICS_PORT` | `9102`, `9101` | always on loopback |
| `RDB_CLOUD_LOG` | `warn` | log level of every service |
| `RDB_CLOUD_S3_BUCKET` | `rdb-backups` | the backup bucket; empty turns backups off |
| `RDB_CLOUD_SNAPSHOT_SECS`, `RDB_CLOUD_WAL_FLUSH_SECS` | `21600`, `60` | snapshot interval; log shipping interval (the most a restore loses) |
| `RDB_CLOUD_RETAIN_SNAPSHOTS` | `14` | snapshots kept |
| `RDB_CLOUD_S3_CONSOLE_PORT`, `RDB_CLOUD_RUSTFS_TAG` | `9103`, `latest` | the store's console (loopback); its image tag |
| `PROFILE`, `JOBS` (build.sh) | `dev_opt3`, `6` | `PROFILE=release` for what ships |

## Not here yet


- **Secrets share one volume.** Every container mounts `state`, so a shard
  could read the gateway's key and the API token. In production each
  service gets only its own files (Docker secrets or a vault).
- **One replica per shard.** There is no standby, so a shard that goes
  down takes its customers offline until it is back or rebuilt from its
  backup (which loses at most the log interval).
- **The backup store is one container** on the same host. In production
  it is a separate S3 service (or region) the shards reach, not a volume
  beside them.
- **Adding a shard** means a new map. `init` makes the map once;
  `rdb-shard split` is the online path (docs/sharding-plan.md).
- **Moving a customer's data.** Pausing a route, draining it and opening
  it on another shard all work, and only that customer waits. The copy of
  a whole database between shards (`MOVE TENANT`) is not built yet, so a
  move today needs a dump and restore while the route is paused.
