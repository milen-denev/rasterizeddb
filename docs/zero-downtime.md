# Zero-downtime upgrades and restarts

How to upgrade a deployment, change its configuration or restart part of it without refusing a connection or failing a statement: the gateway handed over to a new binary, a shard restarted under its clients, a replicating cluster upgraded a node at a time, and a single server replaced by a new one. New in 1.2.7; the single server since 1.3.0. For unplanned failures, see [High availability](high-availability.md).

## What is possible in each setup

| Setup | Planned upgrade or restart |
|---|---|
| A gateway | **No connection refused.** The running gateway hands its listening sockets to the new binary; sessions inside a transaction finish on the old process. |
| A shard behind a gateway | **A pause.** Statements for the shard wait while it restarts, then run. With a hold, no open transaction is broken either. Unannounced, a transaction open on the shard is lost, and a request can still cross the close of an idle connection (`08007`). |
| A replicating or certified cluster | **No downtime for the cluster.** One node restarts at a time while the others serve; clients of that node reconnect. |
| One server, clients connected to it directly | **No connection refused, on Unix, since 1.3.0.** The running server serves on until its open transactions have ended, then hands its listening sockets to the new binary, ends its sessions and closes the data directory; connections made meanwhile wait until the new one has opened it. |

## Handing a gateway over to a new binary

On Unix, a running gateway given `SIGUSR2` starts the program it was started as, with its own arguments, and passes it every TCP socket it listens on (since 1.3.0; before, those of the `listen` addresses alone). They are the same kernel sockets, so a connection that arrives during the handover waits in the queue and is accepted by the new process: none is refused or reset.

```
install -m 0755 rasterizeddb_gateway.new /usr/local/bin/rasterizeddb_gateway   # replace the file (a rename, not a write in place)
kill -USR2 <gateway pid>
# under systemd:
systemctl kill -s SIGUSR2 --kill-whom=main rdb-gateway.service
```

Once the new process serves, the old one stops accepting and, since 1.3.0, **goes on serving the sessions it has** for `handover_linger_secs` (3600): a client that stays connected notices nothing. What the operator changes on the new process meanwhile holds for those sessions too. After that time, or when `POST /v1/handover/drain` tells it to, the old process closes its idle sessions a few at a time. See [Sessions that stay](gateway.md#sessions-that-stay-handover_linger_secs-since-1210).

With `handover_linger_secs = 0`, or with 1.2.9 or earlier on either side, the old process drains at once: each idle session closes with `57P01`, each session inside a transaction closes when its transaction ends, and whatever is still open after `drain_secs` is closed with `57P01`. Then it exits 0. `SIGTERM` during the drain ends it within 2 seconds.

- **Ask the running binary first.** `rasterizeddb_gateway --supports handover` exits 0 on a build that has it. A gateway older than 1.2.7 is ended by `SIGUSR2`, so the first upgrade to 1.2.7 is the side-by-side one below.
- **Under systemd** the old process names the new one as the unit's main process. The unit needs `NotifyAccess=main`; without it the handover is refused and the old process keeps serving.
- **The configuration store** is closed by the old process and opened by the new one during the handover. Connections to the configuration API wait for that moment; SQL sessions are not affected.
- **Check the configuration first** with the new binary: `rasterizeddb_gateway --check-config <the same arguments>` reads the map, the certificates and the token and salt files and exits 0 or 1. The new process does the same before the running one gives anything up.
- **If the new process fails**, the old one keeps serving and logs why. Since 1.3.0 that holds after the configuration store was closed for it too: the old one opens it again. If the new process dies while the old one drains, the old one closes what is left and exits with an error, for the service manager to start the service.
- **Fixed in 1.2.8: a handover could fail by timing.** In 1.2.7 a message between the two processes could be read without its line ending, so the handover failed, the gateway exited and its service manager restarted it: connections were refused for a few seconds. The fix is on the receiving side, so the handover from a 1.2.7 gateway to 1.2.8 is safe. A handover between two 1.2.7 processes (a configuration change on 1.2.7) can still fail this way.
- **To or from 1.2.9 and earlier** only the SQL listeners are passed: the admin, API, key/value and native listeners and forwarded ports are bound again by the new process, so those refuse connections for a moment. A relay gateway takes no handover.

### Two gateways side by side

On Linux two gateway processes can listen on the same port at once. Start the new one beside the old one, then send the old one `SIGTERM`: it stops accepting and drains as above. This works on every version, and needs a second configuration store (`config_dir`) and second side listeners for the time both run. See [Upgrading the gateway without downtime](gateway.md#upgrading-without-downtime).

## Restarting a shard under its clients

A shard that gets the stop signal refuses new requests before they take effect (`57P01`), lets the requests already running answer, and only then closes its gateways' connections. Two gateway settings turn that from failed statements into a pause.

**`shard_down_wait_secs`**: a statement whose shard cannot be reached, or that a stopping shard refused, waits and is tried again until the shard answers or the time is up. Nothing of it was sent, so trying again is safe. Sessions stay connected. This alone covers a restart nobody announced; a transaction that was open on the shard is still lost.

**`shard_hold = on`** and a hold, for a planned restart that breaks no transaction:

```
PUT    /v1/shards/{id}/hold   {"secs": 30}    # work that would start on the shard waits (120 s at most)
GET    /v1/shards/{id}/hold                   # {"held", "ms_left", "busy", "waiting", "oldest", "forwarded", "pinned"}
DELETE /v1/shards/{id}/hold                   # release
```

1. `PUT` the hold on every gateway. Statements and transactions that would start now wait; those running go on.
2. Poll `GET` until `busy` is 0 on each: nothing of that gateway runs on the shard and nothing will start. If it does not get there in the time you allow (a long transaction), `DELETE` the hold and try later; nothing was interrupted.
3. Restart the shard and wait until it answers.
4. `DELETE` the hold. The waiting statements run.

A hold ends by itself, 120 s at most, so a forgotten one cannot keep a shard's clients waiting.

Since 1.3.0 step 4 is not needed: a hold placed with `{"secs": 60, "until_restarted": true}` ends when the restarted shard answers, and one that takes longer is extended with `{"secs": 60, "renew": true}`. `POST /v1/shards/{id}/prepare-stop` before step 1 does the slow part of the stop while the shard serves. When a transaction does not end, `oldest` in the status says whose it is, and `POST /v1/shards/{id}/end-transactions {"older_than_secs": 60}` ends those as old as that, if you decide so. `pinned` counts the sessions that the restart ends although nothing of theirs runs: they have a temporary table, an advisory lock or a `WITH HOLD` cursor on the shard. See [the gateway's page](gateway.md).

Both settings cover SQL over the PostgreSQL protocol, the gateway's native front end and `POST /v1/sql`. Since 1.2.8 they also cover the gateway's forwarded ports (the broker, Kafka, AMQP, MQTT, Redis, MySQL and SQL Server ports a shard is reached on): a new connection waits while the shard is held, and while it restarts for up to `shard_down_wait_secs`, where it was refused. A connection already open on such a port still ends when the shard stops, and its client reconnects; open forwarded connections are not counted in `busy`, so a long-lived consumer does not keep a hold from reaching 0. Only the PostgreSQL protocol path is tested end to end across a restart; a native session counts as busy on every shard, and an open native block stays counted until it ends.

Measured on one machine with one shard:

- **Unannounced, `shard_down_wait_secs` alone:** four sessions writing every 10 ms across two `SIGTERM` restarts of the shard saw no error and every acknowledged row was there, in 20 runs of the in-tree test. By hand, with a write every 50 ms and three restarts, the longest statement took 0.75 s.
- **With a hold** and one transaction left open across it: no error and a pause of 1.7 s, 1.1 s of it the wait for that transaction to end.

What is left without a hold: a gateway connection that sent nothing during the whole stop is closed after 0.4 s, and a request that crosses that close comes back as `08007` (outcome unknown) though nothing of it ran.

A stopping shard waits for its gateways to learn of the stop, so its stop takes up to about 0.4 s longer than before. Under a hold on every gateway (1.3.0 on both sides) they have said that they are at rest, and it does not wait.

**From 1.2.6, upgrade the gateways before the shards.** From 1.2.7 on either order is safe ([which to choose](gateway.md#gateways-and-shards-of-different-versions)). A 1.2.6 gateway in front of a 1.2.7 shard passes the shard's `57P01` refusal to the client as an error during a stop, where it reported a lost connection before.

Counters: `shard_down_waits`, `shard_down_waiting` and `shard_down_wait_ms`.

## A replicating or certified cluster

Upgrade one node at a time. Before each restart, take the node out of the load balancer (or let its health check fail: `/readyz` answers 503 `stopping: ...` once the stop begins), wait for its sessions to end, stop it, start the new binary and wait until it has caught up (`SHOW REPLICATION STATUS`) before moving to the next.

- In a majority cluster, restart nodes one at a time so that a majority always stands, and wait for `/readyz` on each before the next. With strict replication the other nodes take writes meanwhile, and the node that is back does once its links stand. (Before 1.3.0 such a round could end with every node refusing writes.)
- In a certified cluster, restart the nodes in any order. A Raft leader that is stopped with `SIGTERM` hands leadership to the member furthest along before it goes, and a commit that finds no leader waits up to `--raft-leader-wait-ms` (5000) for one, so clients of the other nodes see a pause and no error. See [certified replication](certified-replication.md).
- `--stop-delay-secs N` (default 0) keeps a node serving for N seconds after `SIGTERM` while `/readyz` already answers 503, so that a load balancer sends its clients elsewhere before anything closes. Set it to a little more than the balancer's interval times its failure count, and the unit's `TimeoutStopSec` to more than that plus the stop itself. A second `SIGTERM` ends the delay.
- **Stop the writes first where members of a Raft group run 1.2.9 or earlier**, in both Raft modes. A member that such a release stops while rows are written can come back without some of them. The steps are in the [release notes of 1.2.10](../RELEASES.md#the-update).
- Nodes of two adjacent releases replicate with each other for the length of an upgrade. Read the release's [upgrade notes](../RELEASES.md) first.

## One server

### Handing a server over to a new binary

New in 1.3.0, on Unix. A running server given `SIGUSR2` starts the program it was started as, with its own arguments, and passes it every socket it listens on: PostgreSQL, native, MySQL, SQL Server, Redis, the broker's ports, replication, a shard's port, `--ops-listen`, TCP and unix sockets alike.

```
install -m 0755 rasterizeddb.new /usr/bin/rasterizeddb     # replace the file (a rename, not a write in place)
rasterizeddb --update-running rasterizeddb.service          # or its process id
```

`--update-running` (Linux) checks that the running server and the new program can do this, sends the signal, waits, prints each step and ends with an exit code. Run it as root or as the server's user, in the same container.

| Exit code | Meaning |
|---|---|
| 0 | The new process serves. |
| 1 | The update was called off. The server serves on; try again. |
| 2 | The outcome is not known, or nothing serves: look at the server and its log. |
| 3 | Only a restart can update this server (it is older than 1.3.0, the new program is, or the setup is one of those below). It serves on. |

Without it, `kill -USR2 <server pid>` (`systemctl kill -s SIGUSR2 --kill-whom=main rasterizeddb.service`) does the same, and the server's log says what happened.

A data directory never has two engines, so unlike two gateways the two servers do not serve side by side:

1. The new process starts, reads its configuration and waits. Nothing has changed yet: if the program cannot do this, or rejects its flags, the old server logs why and serves on.
2. The old server serves on as before, new connections and new transactions included, and prepares its stop meanwhile, for `--handover-prepare-secs` (60) at most; see [Preparing a restart](#preparing-a-restart). 0 leaves this step out.
3. It serves on until the transactions and statements that are open at the end of step 2 have ended, for at most `--handover-wait-secs` (30). This holds for every SQL protocol. One that does not end in time calls the update off: the new process is ended, nothing was closed, and the log names the sessions (`pg_stat_activity`). With `--handover-overrun end` the update goes on instead. `--handover-wait-secs 0` leaves this step out: open transactions then have `--handover-drain-secs`.
4. The old server accepts nothing more. Idle sessions end (`57P01`), a session that has begun a transaction since ends when that does, and what is still open after `--handover-drain-secs` (10) is closed. It then closes its databases as on `SIGTERM`: the index snapshots that are still due, a checkpoint.
5. The new process opens the data directory and serves.

Steps 1 to 3 take up to a minute and a half with the defaults, longer when the new program starts slowly, and clients notice nothing of them. Whatever limits the time from the signal to the new server must allow for that.

From step 4 to the end of step 5 a new connection is accepted by the system and waits in the socket's queue. It is not refused; it is answered late, by the time the old sessions took to end plus the time the directory takes to close and open. **A client's connect timeout must be longer than that.** The queue holds `net.core.somaxconn` connections (4096 on most systems) for each address.

**When the new process fails after the old server has closed**, by ending or by not serving within `--handover-open-secs` (600), it is killed and the old server's binary, which is kept open whatever is at its path by now, starts again on the same sockets. The connections that were waiting are served by it. It says so on standard error: `handover: FAILED, the server before it is starting again`. A new version that has already changed the data directory's format may leave it unreadable to the old one, as after any upgrade; the release's upgrade notes say when that is so.

- **Ask the new binary first.** `rasterizeddb --supports handover` exits 0 on a build that has it. **The running server must be 1.3.0 or later**: `SIGUSR2` ends an older one.
- **Under systemd** the unit needs `NotifyAccess=main` (the packaged ones have it); without it the handover is refused. The main process id changes. Under another supervisor that watches the process it started, use a restart: it would take the old process's end for the service's. As the first process of a container, the old process stays to pass on signals until the server ends.
- **`SIGTERM` during a handover** stops both processes, at any step.
- **What the clients of other protocols see.** A MySQL connection is closed with error 1053 (`Server shutdown in progress`). A SQL Server connection cut in its transaction gets error 6005 (`SHUTDOWN is in progress.`); an idle one is closed without a message, which `SqlClient` and the JDBC driver take as a reason to reconnect and not as an error. Both hold for every stop, not only for a handover.
- **Customer-held keys.** The new process asks for the key of every customer-controlled database in step 1, for 20 s at most. If one that is open now could not be opened by it (a key service down, a key revoked), the update is called off and the log names the database. So is one before whose close another customer-controlled database was created or opened, since its key was not tried; ask for the update again. The keys are asked for again when the databases open.
- **Will the update rebuild indexes?** `rasterizeddb --supports snapshots` prints the versions of the index files a program writes. `NEW --supports snapshots="$(OLD --supports snapshots)"` exits 0 when the new program loads what the old one wrote, and otherwise 1 with the reason: every index of every table would then be built again after the update. 1.2.9 does not answer the first of the two; 1.3.0 loads its snapshots.
- **Refused for** an in-memory server, one started with a restore, and a Raft member (update those one at a time).
- **Redis and broker connections** finish the commands they had sent and are closed; clients reconnect.
- **The configuration is read twice**: once to check it before anything is closed, and again once the data directory is free, so a setting saved while the old server closed counts.

The test in the tree (`rasterizeddb_core/tests/handover.rs`) hands a server under load over to a new process and counts refused connections and lost or repeated writes.

### Preparing a restart

New in 1.3.0. Most of the time a stop takes goes into the index snapshots of the tables written since the last one. A preparation writes them ahead of the stop, while the server serves:

- It waits for index builds under way, for half its time at most.
- It writes the snapshot of every changed table, several at once within a quarter of the free memory. A snapshot steps aside for a writer up to three times; only for one of at most 64 MB are writers then held up, for the time it takes to write. Tables whose snapshot would not leave the disk enough room are left out.
- From then on updates write a new row version instead of overwriting numbers in place, since one overwrite would invalidate its table's snapshot. Updates cost a little more meanwhile, and leave versions for the vacuum.
- It checkpoints the logs and archives them.

The stop that follows writes only what changed too much since: a table keeps its snapshot when at most 10,000 row versions, and at most 1% of the table, came after it (`SET CONFIG index_snapshot.delta_stop = off` turns that off). The next start indexes those.

A handover does this by itself. Before any other restart, a superuser asks for it:

```sql
SELECT rdb_prepare_restart();        -- answers when done: "41 of 42 tables ready, 17 snapshots written in 3.2 s; left to the stop: ..."
SELECT rdb_prepare_restart(false);   -- no restart after all: rows are overwritten in place again
```

It works on every database of the server, within `--handover-prepare-secs` (60 when that is 0). It stands for 15 minutes and then ends by itself; calling it again renews it. A second call while one runs is refused (`55006`), and so is a call in a transaction block (`25001`). A preparation that does not finish changes nothing but the length of the stop: what is left over is written then.

### Restarting

A plain restart takes a few seconds offline. `SIGTERM` lets statements finish, writes the index snapshots and checkpoints the log, so the new process starts without a replay or an index rebuild. `SELECT rdb_prepare_restart()` just before it makes the stop short. To make that invisible to an application, put a gateway in front of the server (a one-shard cluster) and use `shard_down_wait_secs`, or let the application's pool reconnect and retry.

**One deadline for the whole stop** (1.3.0): `--stop-deadline-secs` (50) covers ending the sessions, the index snapshots, the last upload to S3 and the checkpoint, so that a service manager's stop timeout does not cut one of them. Keep it below that timeout (`TimeoutStopSec`, `docker stop -t`). What does not fit is left out and logged as a warning, and nothing is lost by it: an index without a snapshot is built again at the next start, a log not checkpointed is replayed, a log not uploaded is uploaded then. `0` leaves each part only its own limit (10 s for sessions, `index_snapshot.shutdown_deadline_secs`, 30 s for the upload). The sessions of all protocols are ended at the same time. With `--stop-delay-secs` the deadline counts from the end of the delay. In a handover it counts from the end of `--handover-drain-secs`, or from a `SIGTERM` that comes meanwhile, and the upload is not waited for: the new process makes it.

### Opening faster

New in 1.3.0. How long the new process, or a restarted server, takes until it serves:

- `--open-parallel N`: how many databases open at once. 0 (the default) decides from the cores and the memory, 8 at most; 1 opens one after the other, as before. The default database opens first and alone. Databases that share a storage location, and those with key/value stores, open in turn.
- `--warm-ready-wait-ms N` (default 1000): the server reads the types, domains, views, functions, triggers and grants of every database before it serves, for at most this long, so that the first statement of each does not wait for them. What is not read by then is read while it serves. 0 serves at once. It does not wait for indexes that are still loading.
- `/readyz` answers 503 `starting: ...` until every SQL listener accepts connections.

## What the applications need

A session ends when the process that holds it is replaced, unless a gateway stands in front. An application notices nothing if its connection pool looks at a connection before it hands it out, and if the code repeats only what certainly did not run.

RasterizedDB's own clients need no setting: the .NET driver, the JavaScript client and the Rust client replace a connection that was closed meanwhile before they send a statement (`Check Connection=false` turns it off in .NET).

For other clients, these settings were tried while a gateway under load was handed over:

| Client | Setting |
|---|---|
| SQLAlchemy | `create_engine(url, pool_pre_ping=True)` |
| Apache Commons DBCP2 | `testOnBorrow=true` with `validationQuery=SELECT 1` |
| node-postgres | `pool.on('error', ...)`: without a handler, an idle connection that is closed ends the Node process. The pool replaces the connection by itself; a statement sent at that very moment can still fail with `57P01`. |

A connect timeout must be longer than the pause: a new connection may wait in the socket's queue, or for a held shard.

Which errors allow another try is listed under [What clients must do](high-availability.md#what-clients-must-do).

## A server in a container

A container cannot pass its sockets to another one, so replacing it refuses connections until the new server is up. [With a gateway in front](docker.md#with-a-gateway-in-front) the same replacement is a pause.

## The units

The units in `deploy/cloud/systemd` and `packaging/arch` have what a handover needs. In a unit of your own:

- `NotifyAccess=main`: without it the running process may not name its successor, and the handover is refused.
- `Restart=always`, for a gateway above all. With `on-failure`, a successor from 1.2.9 or older that dies while the old process still drains is not started again, because the old process then ends without an error.
- `TimeoutStopSec` above every deadline inside: 60 for a server with `--stop-deadline-secs 50`, 60 for a gateway with `drain_secs = 30`.

`deploy/cloud/install.sh` updates a host this way by itself and falls back to a restart where a handover is not possible ([the kit's page](../deploy/cloud/README.md#upgrades)).

## Going back to an older version

A new version may have written something that an older one cannot read. The older program then refuses to start, and if it has already replaced the new one, nothing serves. So ask before you go back, and ask the **new** program, since the old one does not know what came after it:

```
$ rasterizeddb --data-dir-oldest /var/lib/rasterizeddb
1.2.9
```

It prints the oldest version that can open everything in the directory, on one line, and exits 0. It reads the default database, every other database and the bases of branches, takes no lock and changes nothing, so it can be asked while the server runs.

- **The version you want is that one or newer:** install it and restart. A handover to an older version works too, when that one is 1.3.0 or later.
- **It is older:** do not go back. Keep the new version, or restore a backup made before the update into another directory ([S3 backups](s3-backup.md)).
- **It prints nothing and exits 1:** there is no answer, and the reason is on standard error: the directory is no data directory, a database cannot be read (its customer's key is missing), or a file is damaged. Do not go back without finding out. It is no permission.

What decides is what the databases use, not which version wrote last: a server of 1.3.0 whose tables use nothing new can go back to 1.2.9. Take the settings out as well that the older version does not know: a gateway of 1.2.9 does not start with a key it cannot name ([Gateways and shards of different versions](gateway.md#gateways-and-shards-of-different-versions)).

`install.sh` keeps the program it replaces beside the new one as `<program>.prev`, and refuses to install a version that is older than the directory allows. `--allow-older` overrides that, when you know better.

## Limits

- The handover is for Unix. On Windows a gateway or a server is upgraded by a restart: there is no `SIGUSR2`, and `--supports handover` exits 1.
- A single server's handover is a pause for new connections, not two servers at once: it lasts as long as the old sessions take to end and the data directory to close and open, plus the time transactions begun during the wait (step 3) take to end.
- A session that begins its next transaction in the same message that ends the last (`COMMIT; BEGIN`) counts as one transaction, and holds an update until the wait is over.
- A gateway's handover to or from 1.2.9 and earlier passes its SQL listeners only; its other listeners refuse connections for a moment.
- A connection open on a forwarded port ends when its shard stops; only new connections wait.
- Sessions open on the old gateway process stay there for `handover_linger_secs` and then close at an idle point; with `handover_linger_secs = 0`, or with 1.2.9 or earlier on either side, they close at their next idle point. Their clients reconnect to the new one.
- Under systemd the unit needs `NotifyAccess=main`. A host installed before 1.2.7 (a gateway) or 1.3.0 (a server) gets it when its unit file is installed again; until then its update is a restart.
- A hold lasts 120 s at most, and is set on each gateway separately.
- A transaction open on a shard is kept across its restart only with a hold placed before it; `shard_down_wait_secs` alone loses it.
- Tables kept in memory are empty after their server restarts.
- Sequences go on with the next value after a handover or a clean stop: the old process writes where each is before it closes the data directory. After one that was cut short, or a crash, they skip what was reserved ahead.
