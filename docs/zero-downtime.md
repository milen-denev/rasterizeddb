# Zero-downtime upgrades and restarts

How to upgrade a deployment, change its configuration or restart part of it without refusing a connection or failing a statement: the gateway handed over to a new binary, a shard restarted under its clients, and a replicating cluster upgraded a node at a time. New in 1.2.7. For unplanned failures, see [High availability](high-availability.md).

## What is possible in each setup

| Setup | Planned upgrade or restart |
|---|---|
| A gateway | **No connection refused.** The running gateway hands its listening sockets to the new binary; sessions inside a transaction finish on the old process. |
| A shard behind a gateway | **A pause.** Statements for the shard wait while it restarts, then run. With a hold, no open transaction is broken either. Unannounced, a transaction open on the shard is lost, and a request can still cross the close of an idle connection (`08007`). |
| A replicating or certified cluster | **No downtime for the cluster.** One node restarts at a time while the others serve; clients of that node reconnect. |
| One server, clients connected to it directly | **A few seconds offline.** A server process does not hand over to a new one. Put a gateway in front of it, or replicate, to remove the gap. |

## Handing a gateway over to a new binary

On Unix, a running gateway given `SIGUSR2` starts the program it was started as, with its own arguments, and passes it the listening sockets of every `listen` address. They are the same kernel sockets, so a connection that arrives during the handover waits in the queue and is accepted by the new process: none is refused or reset.

```
install -m 0755 rasterizeddb_gateway.new /usr/local/bin/rasterizeddb_gateway   # replace the file (a rename, not a write in place)
kill -USR2 <gateway pid>
# under systemd:
systemctl kill -s SIGUSR2 --kill-whom=main rdb-gateway.service
```

Once the new process serves, the old one stops accepting and drains: each idle session closes with `57P01`, each session inside a transaction closes when its transaction ends, and whatever is still open after `drain_secs` is closed. Then it exits 0.

- **Ask the running binary first.** `rasterizeddb_gateway --supports handover` exits 0 on a build that has it. A gateway older than 1.2.7 is ended by `SIGUSR2`, so the first upgrade to 1.2.7 is the side-by-side one below.
- **Under systemd** the old process names the new one as the unit's main process. The unit needs `NotifyAccess=main`; without it the handover is refused and the old process keeps serving.
- **The configuration store** is closed by the old process and opened by the new one during the handover. The configuration API takes no connections for that moment; SQL sessions are not affected.
- **If the new binary does not come up**, the old process keeps serving and logs why.
- **Fixed in 1.2.8: a handover could fail by timing.** In 1.2.7 a message between the two processes could be read without its line ending, so the handover failed, the gateway exited and its service manager restarted it: connections were refused for a few seconds. The fix is on the receiving side, so the handover from a 1.2.7 gateway to 1.2.8 is safe. A handover between two 1.2.7 processes (a configuration change on 1.2.7) can still fail this way.
- **Not passed:** the admin, API, key/value and native listeners and forwarded ports are bound again by the new process, so those refuse connections for a moment. A relay gateway takes no handover.

### Two gateways side by side

On Linux two gateway processes can listen on the same port at once. Start the new one beside the old one, then send the old one `SIGTERM`: it stops accepting and drains as above. This works on every version, and needs a second configuration store (`config_dir`) and second side listeners for the time both run. See [Upgrading the gateway without downtime](gateway.md#upgrading-without-downtime).

## Restarting a shard under its clients

A shard that gets the stop signal refuses new requests before they take effect (`57P01`), lets the requests already running answer, and only then closes its gateways' connections. Two gateway settings turn that from failed statements into a pause.

**`shard_down_wait_secs`**: a statement whose shard cannot be reached, or that a stopping shard refused, waits and is tried again until the shard answers or the time is up. Nothing of it was sent, so trying again is safe. Sessions stay connected. This alone covers a restart nobody announced; a transaction that was open on the shard is still lost.

**`shard_hold = on`** and a hold, for a planned restart that breaks no transaction:

```
PUT    /v1/shards/{id}/hold   {"secs": 30}    # work that would start on the shard waits (120 s at most)
GET    /v1/shards/{id}/hold                   # {"held", "ms_left", "busy", "waiting"}
DELETE /v1/shards/{id}/hold                   # release
```

1. `PUT` the hold on every gateway. Statements and transactions that would start now wait; those running go on.
2. Poll `GET` until `busy` is 0 on each: nothing of that gateway runs on the shard and nothing will start. If it does not get there in the time you allow (a long transaction), `DELETE` the hold and try later; nothing was interrupted.
3. Restart the shard and wait until it answers.
4. `DELETE` the hold. The waiting statements run.

A hold ends by itself, 120 s at most, so a forgotten one cannot keep a shard's clients waiting.

Both settings cover SQL over the PostgreSQL protocol, the gateway's native front end and `POST /v1/sql`. Since 1.2.8 they also cover the gateway's forwarded ports (the broker, Kafka, AMQP, MQTT, Redis, MySQL and SQL Server ports a shard is reached on): a new connection waits while the shard is held, and while it restarts for up to `shard_down_wait_secs`, where it was refused. A connection already open on such a port still ends when the shard stops, and its client reconnects; open forwarded connections are not counted in `busy`, so a long-lived consumer does not keep a hold from reaching 0. Only the PostgreSQL protocol path is tested end to end across a restart; a native session counts as busy on every shard, and an open native block stays counted until it ends.

Measured on one machine with one shard:

- **Unannounced, `shard_down_wait_secs` alone:** four sessions writing every 10 ms across two `SIGTERM` restarts of the shard saw no error and every acknowledged row was there, in 20 runs of the in-tree test. By hand, with a write every 50 ms and three restarts, the longest statement took 0.75 s.
- **With a hold** and one transaction left open across it: no error and a pause of 1.7 s, 1.1 s of it the wait for that transaction to end.

What is left without a hold: a gateway connection that sent nothing during the whole stop is closed after 0.4 s, and a request that crosses that close comes back as `08007` (outcome unknown) though nothing of it ran.

A stopping shard waits for its gateways to learn of the stop, so its stop takes up to about 0.4 s longer than before.

**Upgrade the gateways before the shards.** A 1.2.6 gateway in front of a 1.2.7 shard passes the shard's `57P01` refusal to the client as an error during a stop, where it reported a lost connection before.

Counters: `shard_down_waits`, `shard_down_waiting` and `shard_down_wait_ms`.

## A replicating or certified cluster

Upgrade one node at a time. Before each restart, take the node out of the load balancer (or let its health check fail: `/readyz` answers not ready once the stop begins), wait for its sessions to end, stop it, start the new binary and wait until it has caught up (`SHOW REPLICATION STATUS`) before moving to the next.

- In a majority cluster, restart nodes one at a time so that a majority always stands.
- In a certified cluster, restart the Raft leader last; the others elect a new leader when it stops.
- **Stop the writes first where members of a Raft group run 1.2.9 or earlier**, in both Raft modes. A member that such a release stops while rows are written can come back without some of them. The steps are in the [release notes of 1.2.10](../RELEASES.md#the-update).
- Nodes of two adjacent releases replicate with each other for the length of an upgrade. Read the release's [upgrade notes](../RELEASES.md) first.

## One server

A server is upgraded by a clean restart. `SIGTERM` lets statements finish, writes the index snapshots and checkpoints the log, so the new process starts without a replay or an index rebuild: usually a few seconds. To make that invisible to an application, put a gateway in front of the server (a one-shard cluster) and use `shard_down_wait_secs`, or let the application's pool reconnect and retry.

## Limits

- A server process does not hand over to a new one: only the gateway does.
- The handover is for Unix. On Windows a gateway is upgraded by a restart.
- The handover passes the SQL listeners only; the gateway's other listeners refuse connections for a moment.
- A connection open on a forwarded port ends when its shard stops; only new connections wait.
- Sessions open on the old gateway process still close at their next idle point, and their clients reconnect to the new one.
- Under systemd the unit needs `NotifyAccess=main`. A host installed before 1.2.7 gets it when its unit file is installed again; until then its gateway update is a restart.
- A hold lasts 120 s at most, and is set on each gateway separately.
- A transaction open on a shard is kept across its restart only with a hold placed before it; `shard_down_wait_secs` alone loses it.
- Tables kept in memory are empty after their server restarts.
