# The sharding gateway

`rasterizeddb_gateway` sits between PostgreSQL clients and the shards of a
cluster. For each statement it finds the route key, works out which shard
owns it, and relays the client's bytes to a session on that shard. It does
not parse or run SQL, and it does not decode rows. The design is
`docs/sharding-plan.md` §4.9; this page is how to run it.

The gateway is never what keeps data correct. Every shard refuses a read or
write outside the ranges it owns (`RDB02`). So a stale map or a wrong
template costs a retry or an error, never wrong rows. The same goes for a
schema that changed: a shard refuses a statement routed by its schema as it
was (`RDB04`), before running it, and the gateway routes it again
([below](#after-a-schema-change)).

## Running it

```
rasterizeddb_gateway --config /etc/rasterizeddb/gateway.conf
rasterizeddb_gateway --map cluster.map --listen 0.0.0.0:6432 --auth scram
```

The configuration file has one `key = value` per line; `#` starts a
comment. A `--key=value` flag (or `--key value`) overrides the same key in
the file. A dash in a key means the same as an underscore.

| Key | Default | Meaning |
|---|---|---|
| `listen` | `0.0.0.0:6432` | Comma-separated addresses. Every worker binds each one with `SO_REUSEPORT`. |
| `workers` | `0` (one per core) | Worker threads. Each is a single-threaded runtime, and a client stays on one for its whole connection. |
| `map` | — | The shard map file, in text or binary form (`rasterizeddb_router::ShardMap`). The highest epoch seen is written to `<map>.epoch`. |
| `map_from` | — | Fetch the map from a shard (`host:port`) at start, instead of reading a file. |
| `home_shard` | lowest shard id | Where global tables, sequences, catalogue reads, session `SET`s, classification and authentication go. |
| `gateway_name` | `rasterizeddb_gateway` | The name the gateway gives shards in Hello and in `OpenSession`. |
| `tls_cert`, `tls_key` | off | Client TLS. The gateway terminates TLS, so SCRAM channel binding (`-PLUS`) works. The PostgreSQL and native front ends serve the same certificate. |
| `tls_reload_secs` | `60` | How often the certificate files are checked for a renewal (`0`: never). A new pair is served to new connections without a restart; sessions already open keep theirs. A pair that does not load, or a key that does not match its certificate, leaves the one in use in place and is logged. A PostgreSQL handshake that straddles the swap is ended, and the client connects again. |
| `shard_trust` | `accept_any` | How shard certificates are checked: `accept_any`, `ca:<file>` or `pinned:<sha256>[,…]`. |
| `shard_cert`, `shard_key` | off | The gateway's mTLS identity towards the shards. |
| `auth` | `scram` | `scram` (SCRAM-SHA-256, checked by the gateway) or `trust` (loopback benches only). |
| `unrouted` | `refuse` | What a statement without a route key does: `refuse` or `fan_out` (B1b, D8). |
| `unrouted_writes` | `refuse` | Only `refuse` is accepted here. `each_shard` can be set per session only. |
| `user_routing` | `off` | Per-user shards (G11): `off`, `prefer` or `require`. Anything but `off` needs a build that has the per-user-shard hook. |
| `fixed_shard` | off | Send every session to this one shard, with no routing: G0's mux floor. |
| `relay` | `off` | `tcp:<host:port>`: a pure byte relay to one address, with no parsing at all (G0's floor). |
| `max_sessions` | `100000` | Above this, a new connection gets `53300`. |
| `max_in_flight` | `4096` | Requests in flight per mux connection. On a gateway with `user_routing` one database has a quarter of them for statements that start, and half for those inside transactions open on the shard, and for the rows of a running `COPY`. A statement past that waits as for `database_max_in_flight`, then gets `53400`; inside a transaction or a running `COPY` that ends the session. Shards before 1.2.10 run at most 256 at once per connection: keep it at 512 or below with those. |
| `max_message_bytes` | 256 MiB | The largest client message, up to 1000 MiB. The statement of a larger one fails with `54000`; the connection lives. Before the login a message may be 64 KiB, and a larger one ends the connection. |
| `max_batch_bytes` | 256 MiB | Pipelined extended messages without a Sync, up to 1000 MiB. A larger batch fails with `54000` and nothing of it runs; the connection lives. Only when a Flush already sent its first part to a shard is the connection closed, so that the shard rolls that part back. |
| `large_message_memory` | `0` (1 GiB, or a quarter of what the process may use when that is less) | What the whole gateway holds of client messages and batches over 1 MiB, of answers its clients have not read, and of what sessions keep. What the process may use is its cgroup's limit (`MemoryMax` of its unit), or the machine's memory. Memory for a message is taken as its bytes arrive. A message counts once, but takes up to three times its size while it is sent to its shard: allow for that when you set a value. A message that does not fit in what is left waits for `large_message_wait_secs`, then fails with `53200`. While several databases use this memory, one gets no more than it leaves free, so that there is always some for a database that holds none. |
| `large_message_wait_secs` | 30 | How long a large message waits for `large_message_memory` before it fails. Its client is not read from meanwhile. 0 refuses at once. |
| `database_large_message_memory` | `0` (half of `large_message_memory`, or what one message of `max_message_bytes` needs when that is more, but never the last eighth) | The most that one database's clients hold of `large_message_memory` together. It is never under 16 MiB. A PostgreSQL message over it waits for `large_message_wait_secs`, then fails with `53200`; a Redis command over it ends its connection. What a connection buffers past 64 KiB counts. With the defaults the share is 512 MiB; lower `max_message_bytes` to give each database less. |
| `database_reply_memory` | `0` (as `database_large_message_memory`) | The same for the answers that one database's clients have not read yet, those of `POST /v1/sql` and of Redis clients included. A session holds one part of an answer at a time, and the next is asked for when the client has taken it; other sessions are not held up. A part is about 256 KiB, or one row when that is larger. When a part over 1 MiB finds no memory, its statement is stopped and the connection ends with `53200`. A Redis reply that finds none is an error (`-ERR`). An answer of the native protocol is one part, whatever its size; one that finds no memory is the error `53200`, and the connection lives. |
| `database_session_memory` | `0` (as `database_large_message_memory`) | The same for what one database's sessions keep between statements: prepared statements, settings, the channels they listen on and notifications they have not taken. What a session keeps past 64 KiB counts. Over it a statement that would keep more fails with `53200`. |
| `session_memory` | 64 MiB | The most one session keeps of prepared statements, settings and channel names (`0`: no limit). Over it, preparing another named statement, or a `SET`, `LISTEN` or `BEGIN` that would pass it, fails with `54000`; the connection lives. See [Prepared statements](#prepared-statements). |
| `listener_queue_memory` | 8 MiB | The most that waits of notifications for one session that takes none, because it is in a transaction or its client does not read. Past it the waiting ones are dropped and the session ends with `54000` once its transaction is over. |
| `message_stall_secs` | `60` | How long a message whose first byte has arrived may go without another byte before its connection is ended (`0`: for ever). A large message must also keep a pace of 32 KiB a second, and each MiB of it has this time and 32 seconds. Between messages a client may be quiet for as long as it likes. Holds for PostgreSQL and Redis clients. |
| `login_timeout_secs` | `30` | How long a PostgreSQL connection may take from its accept to the end of its login (`0`: no limit). A wait of the gateway's own for a shard does not count; that one ends with `08006` after 30 seconds, and `shard_down_wait_secs` for a shard that is away. A native client has 10 seconds for its part. On a gateway with `user_routing` the Redis front end has the same limit. |
| `max_logins` | `10000` | PostgreSQL and native connections that have not logged in yet, in all (`0`: no limit). They are counted apart from `max_sessions`. When all are taken, the connection that has been silent and is oldest ends and makes room, for an address with fewer than 16 unfinished logins. Any other new connection gets `53300`, or at `native_listen` is closed. |
| `max_logins_kept` | `2500` | How many of `max_logins` only addresses with fewer than 16 unfinished logins may use, at most half of them. |
| `max_logins_per_address` | `1000` | The same for one client address, or one IPv6 /64 (`0`: no limit). A port forward counts the connections of its last 10 seconds instead: at most this many of one address and never more than 256, and at most 1024 on one forward. Raise it, or turn it off, where many clients reach the gateway through one proxy or NAT and connect at the same moment. |
| `login_salt_secret_file` | — | A file of at least 16 bytes that keys the salt an unknown role is answered with (Authentication, below). Give every gateway of a cluster the same file (`openssl rand -hex 32`). Without it the salt is keyed by the token in `api_token_file`, when `api_listen` is set and the token has at least 32 characters; that is enough where every gateway has the same token, as the cloud kit gives them. Without either it is keyed by the cluster's id, which is no secret, and a gateway with `user_routing` warns about it at start. Changing what keys the salt changes the salts of unknown roles only, so do it rarely. A file that is named and cannot be read stops the start. |
| `operator_logins` | `off` | `on`: the operator's role (`api_shard_role`) may log in to customers' databases through this gateway. Off, on a gateway with `user_routing = require`, it is answered as a role that does not exist, in every database but `api_shard_database`. The configuration API does not log in this way and is not affected. |
| `shard_compression` | `off` | `zstd` or `zstd:LEVEL` (-7 to 22): after Hello each link to a shard asks it to compress (rshard `Compression`, 0x14), and from then on frames of at least `shard_compression_min_bytes` go compressed both ways, each only when that makes it smaller. A shard too old to know the request leaves that link uncompressed (logged). Worth it on links between machines: fan-out rows, partials and RETURNING rows compress well; on one host it costs CPU for nothing. `SHOW GATEWAY` reports it, with `shard_frames_compressed_in`/`_out` and `shard_compression_saved_bytes`. Built with the default `shard_compression` feature. The enterprise gateway's API sets a shard's own level over this one (`PUT /v1/shards/{id}/compression`, 1 to 19 or off): each link asks its shard again at its next call, on the live connection. |
| `shard_compression_min_bytes` | 1024 | Frames shorter than this are sent as they are. |
| `consistent_fanout_mode` | `barrier` | What `SET rdb.consistent_fanout = on` means: `barrier` or `hlc` (below). |
| `commit_clock` | `on` | A two-phase commit gets one timestamp on all its shards. With a shard older than 1.2.10 in it, the transaction commits without one; while many such commits run, `off` spares that shard the prepare of parts that only read. |
| `gather_max_bytes` | 256 MiB | A fan-out's gathered result. Past it the statement fails with `54000`; it is never truncated. |
| `template_cache_per_core`, `template_cache_shared` | 4096, 65536 | Sizes of the route-template caches. |
| `schema_check` | `on` | Statements are refused by a shard whose schema has changed since they were routed, and routed again ([After a schema change](#after-a-schema-change)). `off`: as before 1.2.10, a template is kept until a shard contradicts it with `RDB02`. |
| `auth_cache_secs` | `60` | How long role keys fetched from a shard are kept. They serve only a login whose shard does not answer within a second: every other login asks the shard. |
| `admin` | off | `host:port` for `GET /metrics` (Prometheus text) and a plain-text dump of `SHOW GATEWAY`. |
| `native_listen`, `native_role`, `native_database` | off | The native front end (below). |
| `drain_secs` | `30` | How long a drain (SIGTERM, or a handover) waits for what is still open: PostgreSQL and native sessions, Redis connections, API requests and, at a handover, forwarded connections. What is left then is closed, sessions with `57P01`. |
| `handover_store_wait_secs` | `120` | At a handover, how long the new process waits for the running one to close the configuration store, from that one's last sign of life (every 5 s since 1.2.10). |
| `handover_linger_secs` | `3600` | After a handover, how long the old process keeps the sessions it has (Unix, 1.2.10 on both sides). `0`: it drains at once. |
| `handover_linger_spread_secs` | `300` | Over how long it closes its idle sessions after that, a few at a time. |
| `shard_timeout_ms` | `0` (none) | A request timeout towards shards. |
| `shard_statement_timeout_secs` | `900` | How long one statement waits for its shard's answer. Past it the gateway cancels the statement on the shard, closes that session there, frees its turn under `database_max_in_flight` and answers `57014` (inside a transaction the session ends: its outcome is unknown). A native session is closed: a query running there ends, and a write is finished within the shard's own limits (its `statement_timeout`; 60 seconds for a tenant's that has none). `0`: no limit. |
| `server_version` | `17.0` | What clients see in `server_version`. |
| `retries` | `3` | How many times a before-effect refusal is retried. |
| `session_pool` | `0` (off) | How many idle shard sessions each core keeps for its next clients (below). |
| `session_pool_idle_secs` | `30` | How long an idle shard session is kept before it is closed. |
| `route_pause_wait_secs` | `30` | Per-user shards: how long a login of a paused route (`PUT /v1/shards/{id}/routes/…` `{"state": "paused"}`) waits for it to open before it gets `57P03`. Only that route's logins wait. |
| `shard_down_wait_secs` | `0` (off) | How long a statement whose shard cannot be reached waits for it to come back before it fails with `08006`. Set it above the time a shard takes to restart, and a restart is a pause for its clients, not an error: sessions stay connected, statements outside a transaction wait and then run. Only a request of which nothing was sent waits; a shard that is stopping refuses new requests before they take effect and answers the ones it was running (`shard_down_waits`, `shard_down_waiting` and `shard_down_wait_ms` on the admin endpoint). A transaction that was open on the shard is lost with it, and its next statement says so. The PostgreSQL and native front ends and `POST /v1/sql` all wait. |
| `shard_hold` | `off` | `on`: a shard can be held for a planned restart (`PUT /v1/shards/{id}/hold`, below). Each session then counts itself while it runs a statement or a transaction; off, nothing is counted and a hold is refused (409). |
| `session_state_lost` | `end` | What becomes of a session whose shard restarted. `end`: the gateway asks shards what each session holds. The next shard session gets the client's settings and `PREPARE`d statements again, and a client whose temporary tables or sequences, session advisory locks or `WITH HOLD` cursors are gone is disconnected with `57P01`. `keep`: nothing is asked, and the session goes on without them, as before 1.2.10. |
| `database_max_sessions` | `0` (unlimited) | Per-database fair use: the client sessions one database may hold on this gateway. Over it, a login is refused with `53300` "too many connections for database". A database's own value (configuration API, `PUT /v1/databases/{db}/limits`) takes precedence. |
| `database_max_in_flight` | `0` (unlimited) | The statements of one database in flight at once on this gateway. One over the cap waits its turn, in arrival order; statements inside an open transaction are not held. |
| `database_in_flight_wait_ms` | `30000` | How long a statement waits for its turn before it is refused with `53400` (it had no effect, and is safe to retry). |
| `api_sql` | `off` | `on`: the configuration API also serves `POST /v1/sql`, one statement as a database role that proves its password (below). Off, the path is 404. |
| `api_shard_role`, `api_shard_database` | `rasterized`, `postgres` | Who the configuration API runs its shard statements as (`SHARD MAP INSTALL` for `/v1/shards` edits): a superuser of the shards' operator database. |

### Upgrading without downtime

A new process binds the same port next to the old one (`SO_REUSEPORT`).
When the old process gets SIGTERM it stops accepting connections. Each
session that is idle then closes with `57P01`, and each session inside a
transaction closes when its transaction ends. Whatever is still open after
`drain_secs` is closed with `57P01`. A second SIGTERM closes everything at
once: the process is gone within 2 seconds.

#### Handing over to a new binary (`SIGUSR2`, Unix)

Two processes next to each other need a second copy of everything the
gateway owns alone: its configuration store (`config_dir`, one process at
a time) and its side listeners. A handover does the same upgrade with one
command and no second configuration:

```
install -m 0755 rasterizeddb_gateway.new /usr/local/bin/rasterizeddb_gateway   # replace the file (a rename, not a write in place)
kill -USR2 <gateway pid>                                                       # or: systemctl kill -s SIGUSR2 --kill-whom=main rdb-gateway.service
```

The running gateway starts the program it was started as, with its own
arguments, and passes it every TCP socket it listens on: SQL, native, admin,
API, KV and the forwarded ports. They are the same kernel sockets, so a
connection that arrives during the handover waits in the queue and is
accepted by the new process: none is refused or reset. Once the new process
serves, the old one stops accepting, lets whoever it accepted finish logging
in, and **keeps the sessions it has** for `handover_linger_secs` (an hour;
see below). Then, or at once with `handover_linger_secs = 0`, it drains as it
does on SIGTERM (`drain_secs`) and exits 0.

- **The configuration store** is closed by the old process and opened by
  the new one during the handover. Connections to the configuration API
  wait for that moment (a request read just then is answered `503`); SQL
  sessions are not affected.
- **What the new process is configured with is read first**: the map, the
  certificates and the token and salt files. If one does not load, the
  running gateway has given nothing up. `rasterizeddb_gateway --check-config
  <the same arguments>` does only that and exits 0 or 1. It does not open
  the store, so it can run beside the gateway; settings kept in the store
  are not checked.
- **The traffic ledger** (enterprise) crosses with its unflushed counts.
- **Under systemd** the old process names the new one as the unit's main
  process. The unit needs `NotifyAccess=main`; with a service manager and
  without it the handover is refused and the old process keeps serving. The
  cloud unit (`deploy/cloud/systemd/rdb-gateway.service`) has it. On Linux
  the new process is systemd's own child, so systemd sees it end and starts
  the service again (`Restart=`).
- **If the new process fails**, at any point before it serves, it is ended,
  the old one opens its store and its API again if it had closed them, keeps
  serving and logs why (`handover refused, still serving`). Only if the store
  does not open again does it drain and exit with an error, for the service
  manager to start the service.
- **If the new process dies while the old one still drains**, the old one
  closes what it has left (`57P01`) and exits with an error within 2 seconds.
- **While an old process lives that cannot be asked** (it only drains, or
  does not answer), the new one says so: `GET /v1/shards/{id}/hold` counts one
  more `busy` and has `"old_process": {"pid", "known": false}`, and a route is
  not `drained` (enterprise). Another handover waits for the old process to
  end.
- **Forwarded connections** are relayed by the old process for as long as it
  lives. A relay gateway takes no handover.
- **From and to 1.2.7 to 1.2.9** the handover passes the SQL listeners only;
  the other listeners refuse connections for a moment.
- `rasterizeddb_gateway --supports handover` exits 0 on a build that has
  this (`handover-link`: as of 1.2.10, `check-config`). Ask the *running*
  binary before signalling: an older one is killed by SIGUSR2. The cloud
  update agent does, and restarts the unit otherwise.

##### Sessions that stay (`handover_linger_secs`, since 1.2.10)

After a handover both processes run: new connections go to the new one, and
the old one serves the sessions it had until their clients close them. A
client that keeps a connection for hours notices nothing of the update.

- **When the time is over** the old process closes its idle sessions a few at
  a time over `handover_linger_spread_secs` (`57P01`), so that a fleet of
  clients does not log in at one moment. A session in a transaction ends with
  it, and has `drain_secs` after that.
- **The new process answers for both.** What is changed through its API holds
  for the old one's sessions too, and is answered once it does: routes, the
  firewall, limits, link compression, holds, ended transactions, a dropped
  database, a closed port forward. `busy`, `waiting`, `pinned` and `oldest` of a hold, a route's sessions and
  `drained`, and a database's sessions are sums over both. A database's
  session cap counts both; statements in flight and `max_sessions` are
  counted by each process for itself. A client's cancel request reaches its
  session wherever it is. `GET /v1/clients` lists the clients of both, one
  with sessions on both twice; `SHOW GATEWAY`, `SHOW CLIENT STATS` and the
  metrics endpoint tell of the process that answers alone.
- **An old process that does not answer** within 5 seconds is killed when the
  change takes something away (a dropped database, a changed or removed
  route, a closed port forward, a firewall rule, a role or a password): its sessions must not go on
  under the old rules. If their connection breaks otherwise, the old process
  drains at once.
- `GET /v1/handover` shows the two: `{"pid", "version", "old_process":
  {"pid", "known", "version", "sessions", "leaving", "ms_left"}}`,
  `old_process` null when there is none. `POST /v1/handover/drain
  {"spread_secs"?: 0}` ends the old one now, idle sessions over that many
  seconds: use it when the update must reach everyone, as a security fix.
- **A stop of the service** (SIGTERM) drains both processes, each within
  `drain_secs`; the new one waits for the old one. If the new process dies,
  the old one closes what it has left and exits, for the service manager to
  start the service.
- **One old process at a time**: another handover ends the one before it
  first, which takes up to `drain_secs`.
- **It costs memory**: a second process, 40 to 60 MB with few connections,
  and each has limits of its own (`large_message_memory`).
- The new process's settings count. A build without the configuration API, and
  1.2.9 and earlier on either side, drain at once.
- `rasterizeddb_gateway --supports handover-linger` exits 0 on a build that
  has this.

#### Restarting a shard under its clients

Two settings turn a shard's restart (an engine upgrade, a configuration
change) from dropped statements into a pause:

- **`shard_down_wait_secs`**: a statement whose shard cannot be reached
  waits for it. This alone covers a restart nobody announced: sessions stay
  connected and statements outside a transaction wait, then run. A
  transaction that was open on the shard is lost.
- **`session_state_lost = end`** (the default) decides what a session is
  afterwards. The gateway gives its next shard session what the client's had:
  - its settings, as they were in force after its last transaction, whether
    `SET`, `set_config` or a function made them, `SET ROLE` included;
  - its SQL `PREPARE`d statements, on the shard they were made on.

  A temporary table or sequence, a session advisory lock and a `WITH HOLD` cursor cannot
  be given again. A session that has one is ended with `57P01`, at once also
  when it is idle, and so is one whose settings or prepared statements the
  shard no longer accepts, or that `session_memory` had no room for. It
  connects again and starts anew, instead of finding that a table it made does
  not exist or that a lock it relies on is another's. A native connection is
  closed likewise; its protocol says nothing between two requests, so only one
  that sends a request first reads the reason. `sessions_with_state` and
  `sessions_state_lost` on the admin endpoint count these sessions of the
  PostgreSQL front end. `currval` before the first `nextval` is an error
  (`55000`), as in a new session. A shard of 1.2.9 or older tells nothing: its
  sessions go on as with `keep`.
- **`shard_hold = on`** and the hold, for a planned restart that breaks no
  transaction:

  ```
  PUT    /v1/shards/{id}/hold   {"secs": 30}    # work that would start on the shard waits (120 s at most)
  GET    /v1/shards/{id}/hold                   # {"held", "ms_left", "busy", "waiting", "oldest", "forwarded", "pinned"}
  DELETE /v1/shards/{id}/hold                   # release
  ```

  1. `PUT` the hold. Statements and transactions that would start now
     wait; those running go on.
  2. Poll `GET` until `busy` is 0: nothing of this gateway runs on the
     shard and nothing will start. If it does not get there in the time you
     allow (a long transaction), `DELETE` the hold and try later: nothing
     was interrupted.
  3. Restart the shard and wait until it answers.
  4. `DELETE` the hold. The waiting statements run.

  A hold ends by itself after its `secs`, so a restart that went wrong does
  not hold clients for ever; with `shard_down_wait_secs` set they then wait
  for the shard itself. With several gateways, hold the shard on each.
  `busy` counts the sessions locked to the shard (per-user shards,
  `fixed_shard`) and every session routed by statement.

  Since 1.2.10:

  - `{"secs": 60, "until_restarted": true}` ends the hold by itself once
    the shard was restarted and answers: it draws a number at each start,
    and a gateway asks for it every 50 ms. A connection that is only lost
    ends no hold. `until_restarted` in the status says whether it is so; a
    shard before 1.2.10 has no such number, and the hold ends at its time or
    when it is deleted.
  - `{"secs": 60, "renew": true}` makes the hold in force last that long
    from now, and answers `409` when there is none. (A plain `PUT` places a
    new one, which would stop the clients of a shard that is back.)
  - `oldest` lists up to ten of the transactions and statements the hold
    waits for, `{"database", "role", "ms"}`, the oldest first; `forwarded`
    counts the forwarded connections that the restart will end.
  - `pinned` counts the sessions that the restart will end though the hold does
    not wait for them: they have a temporary table or sequence, a session advisory lock or
    a `WITH HOLD` cursor on the shard (`session_state_lost`). It is null when
    the gateway does not know: with `session_state_lost = keep`, or while the
    process it took over from does not answer. A shard before 1.2.10 tells
    nothing, and none of its sessions are counted.
  - `POST /v1/shards/{id}/end-transactions {"older_than_secs": 60}` ends the
    sessions whose transaction, or single statement, has run that long. A
    statement that runs is cancelled on the shard, what is open is rolled
    back, and the client is told `57P01`; a statement that was all its
    session ran is only cancelled (`57014`) and the session goes on. The
    gateway never does this by itself.
  - `POST /v1/shards/{id}/prepare-stop` runs `SELECT rdb_prepare_restart()`
    on the shard: the slow part of its stop, done before the hold while it
    still serves. It answers when that is done, `501` from a shard that
    cannot, and `504` when it is not done after `{"timeout_secs": 90}` (1 to
    600, 90 when it is not given). The shard goes on with it then, and its
    stop does what is left.
  - While a shard is held and nothing runs on it, the gateway tells it that
    its connections are at rest. A stop then does not wait for them (up to
    0.4 s before). Notifications (`LISTEN`) are not read from a held shard;
    they are when it is back.
  - A hold does not outlive a handover of the gateway: the new process has
    none. Hold after it, not before.

Port forwards (MySQL, SQL Server, Redis, the broker, Kafka, AMQP, MQTT:
`/v1/forwards`) carry a client's TCP connection to the shard as it is, so
a connection open through one ends when the shard stops, as a direct one
would. New connections do not fail: while the shard is held, a new
forwarded connection waits for the hold to end before the shard is
dialled, and with `shard_down_wait_secs` a dial the restarting shard
refuses is tried again until it answers. `DELETE /v1/forwards/{port}`, and a
`PUT` that gives the port another target or `tls` mode, close the
connections open through it, also those that a process before this one still
has after a handover. Open forwarded connections are
not counted in `busy`: a consumer or a subscriber keeps its connection for
hours, and counting it would keep a hold from ever reaching zero.

Measured on one machine (a debug build, one shard, four sessions writing
every 50 ms and one transaction open across the hold): no error in any
session, every row present, a pause of 1.7 s of which 1.1 s was the wait
for the open transaction. The native front end and `POST /v1/sql` wait and
are held the same way; a native session is counted on every shard, and an
open native block stays counted until it ends.

A shard that stops tells each gateway connection before it closes it
(the refusal above), waits for the connections to fall silent, and only
then closes them. A gateway connection that had sent nothing for the
whole stop is closed after 0.4 s; a request that crosses that close is
reported as `08007`, outcome unknown, though nothing of it ran.

The only state the gateway keeps on disk is the highest map epoch it has
seen. A gateway restarted with an older map refuses to start.

#### Gateways and shards of different versions

Update one at a time, and one kind after the other. Either order is safe:
in the mixed pairs that were tried, one kind of statement failed that works
with 1.2.9 on both sides: a 1.2.10 shard refuses a schema change in a `DO`
block or a function from a 1.2.9 gateway, with a route key too (`RDB02`), if
the map has more than one shard. Run none until both are updated.

What differs is when a fault of 1.2.9 goes away: an `Execute` sent with
`Flush` and not yet `Sync` outside a transaction (a pipeline) is refused with
`0A000` until the *shard* is 1.2.10. So with clients that use pipelines update
the shards first. To go back, take the opposite order.

A gateway from 1.2.10 on tells the shard which credentials a login was checked
against, and the shard checks that they are still the role's:

| Gateway | Shard | What happens |
|---|---|---|
| 1.2.10 | 1.2.9 or older | The shard ignores what it is told and serves the session as before. |
| 1.2.9 or older | 1.2.10 | The gateway sends nothing, and the shard serves the session as before. |
| 1.2.10 | 1.2.10 | The check is made, on a gateway with `user_routing` and `auth = scram`. |

Sessions stay open across the update of a shard as across any restart of
it. One exception: a session whose role was given a new password, or was
otherwise altered, after it logged in has to log in again when the shard is
next asked for a session, which a restart causes. It ends with `57P01`.

An older gateway does not start with a key it does not know. Before you go
back to one, take the keys that are new out of its file and out of
`/v1/settings`. For the same reason, set a new key only when every gateway
that reads the file has been updated.

## How a statement is routed

The gateway tries these in order (B1a.6):

0. **The login's pinned shard** (per-user shards, G11), decided once at
   login. A pinned session is locked to that shard; see "Per-user shards"
   below.
1. **The transaction's shard.** Once a transaction's first statement has
   gone to a shard, every later statement in that transaction goes there
   too.
2. **An explicit route key**, from `SET LOCAL rdb.route_key` (this
   transaction only) or `SET rdb.route_key` (the whole session). The SQL is
   not inspected.
   - A bare integer is an integer key: `SET rdb.route_key = 42`.
   - A quoted value names its family: `'i:42'`, `'u:<uuid>'`, `'t:<text>'`.
   - Any other quoted string is a text key.
   - `RESET rdb.route_key` clears it, and `SHOW rdb.route_key` shows it.
   - It lasts as long as any setting does: `ROLLBACK`, `ROLLBACK TO` a
     savepoint before it, `RESET ALL` and `DISCARD ALL` take it back.
   - Each of these may be sent as a prepared statement. At the front of a
     batch (Parse, Bind, Execute of the `SET`, after a `BEGIN` or not, then the
     others and one Sync) it holds for the statements behind it too. When a
     statement before that Sync fails outside a transaction block, the `SET`
     is taken back, also if a Flush stood between them. Behind another
     statement of its batch it holds for the batches after that one.
   - DDL, `TRUNCATE` and `VACUUM` over a sharded table with rows run under a
     route key on the shard it names, and on that shard's rows alone: send
     them once for every shard. Without one they are refused (`0A000`, and
     `RDB02` inside a `DO` block or a function).
   - The same holds for every other schema change (`CREATE`, `ALTER`, `DROP`,
     `COMMENT`, `GRANT` and the like), with rows or without: made on one shard
     alone, it would leave the shards with different schemas. `rdb-shard ddl`
     sends one to every shard. A procedure's body and the text an `EXECUTE`
     runs count too. Temporary tables and sequences are the session's own and
     are made freely, and what changes nothing runs (`DROP TABLE IF EXISTS` of a table
     that is not there); a `GRANT`, `REVOKE` or role statement sent alone goes to
     every shard (but see the next point). Nothing changes where the map has one
     shard, for a role pinned to a shard, or for a database its shard holds
     whole.
   - A database that only the home shard has needs no route key either. Before
     such a change is refused, the gateway asks the other shards whether they
     have the database, once for a statement or a transaction block (2 s at
     most); when each says that it has not, the change runs, in a `DO` block,
     a function or a request of several statements too. A `GRANT`, `REVOKE` or
     `ALTER DEFAULT PRIVILEGES` goes to the home shard alone then, in a
     transaction block too. A shard that cannot be
     asked may have it, and the change stays refused. After an answer of that
     kind the shards are not asked again for 10 s. Roles and other databases
     are not one database's: changing them that way stays refused. Send a role
     statement (`CREATE ROLE`, `GRANT` of a role) from a database that every
     shard has: from this one the home shard takes it, and the next one answers
     that it has no such database. So it is with a `GRANT` on a table while a
     route key is set, or in the 10 s after a shard did not answer. A trigger's
     function in a transaction block is not foreseen, and is refused; the
     native port needs `route=`. A shard of 1.2.9 or older says of a database
     closed for want of its customer's key that it does not exist: update every
     shard before the gateway.
   - A write to a reference table in a `DO` block, a function, a procedure, a
     trigger or an `EXECUTE` would change one shard's copy, and is refused
     there without a route key (`RDB02`). Sent as a statement of its own it
     goes to every shard.
   - The gateway tells the shard that its client named it (`SET
     rdb.shard_named`, which it takes from no client). One before 1.2.10
     does not, so until it is updated too, a 1.2.10 shard refuses these in a
     `DO` block or a function even with a route key.
3. **A route template** for the statement's shape:
   - For a prepared statement, the shape is its Parse text. Every Bind is
     routed by hashing the bound parameter the template names, in text or
     binary format.
   - For a simple query, the shape is its text with literals replaced by
     `$1`, `$2`, … (`rasterizeddb_router::literals`). The template names the
     slot that holds the key.
   - Templates are cached on each core, with a shared second level behind
     those. On a miss, the gateway sends the shape to the home shard
     (`Classify`). The shard answers using its own parser, views and range
     analysis, so a statement through a view routes when its key is visible
     after the view is expanded.
   - A template that a shard contradicts with `RDB02` is dropped
     (`route_template_refuted`).
4. **No key:**
   - A shape that needs a key is refused with `0A000 "statement needs a
     route key in cluster mode"`.
   - A shape whose results can be combined exactly is decided by
     `unrouted`: refused, or sent to every shard (below).
   - Several statements in one request are judged together. With a write
     among them the request is a write: it fans out only if each statement
     would, alone, as a write. `SELECT 1; TRUNCATE t` is refused, as
     `TRUNCATE t` is.

### After a schema change

DDL can change where a statement belongs: a table dropped and created with
another shard key, a sharded table that becomes a reference table, a
renamed one with another in its place. The DDL may reach the shards through
this gateway, another one, or their own ports.

- Each shard counts its schema changes. The gateway pins each session it has
  on a shard to the count there, once, and marks what it routes by a
  template. The shard compares the two before it runs the statement (one
  memory read) and refuses it when they differ. Nothing is asked per
  statement.
- A refused statement did nothing. The gateway drops what it knew of that
  database's templates, classifies the statement again and sends it where it
  belongs now. The client sees nothing. A Describe is answered from the
  schema as it is now, too.
- Before a template from the home shard first sends a statement to another
  shard, that shard is asked for its own reading of it. DDL sent to the
  shards one after another leaves them different for a while: a statement
  that reads differently on two of them waits up to two seconds for them to
  agree, then fails with `40001`. `rdb-shard ddl` fences the shards for a
  change that must not be seen half done.
- In a transaction that has already written on other shards, a change on a
  shard fails the statement with `40001`: only the client can start the
  transaction over.
- `schema_moves` in `SHOW GATEWAY` counts the statements routed again.

Both ends need 1.2.10. An older shard is sent what it was always sent, and an
older gateway asks for no check.

### Transactions

- **BEGIN.** The gateway records `BEGIN` (and any `SET LOCAL` that follows
  it) and answers it itself. It sends them to the shard together with the
  transaction's first routed statement.
- **`standard_conforming_strings`.** The client is told when it changes, as at
  a shard's own port. While it is `off`, a backslash in a string without `E`
  is refused with `0A000`, by the gateway as by the shards.
- **One shard per transaction.** A statement that would reach another shard
  is refused with `0A000`. This is stricter than the plan's READ COMMITTED
  allowance for read-only statements on other shards.
- **No-op transactions.** A `COMMIT` or `ROLLBACK` of a transaction that
  never routed anything is answered by the gateway.

### Session settings

A session-level `SET` (or `RESET`, `DISCARD ALL`) runs on the home shard
and on every virtual session that is already open. The gateway also records
it and replays it on every virtual session that opens later.

### Reusing shard sessions (`session_pool`)

By default a client's sessions on the shards are closed when it
disconnects, and its next connection opens new ones: one round trip and one
login on each shard it reaches. With `session_pool = N`, each core keeps up
to `N` of them instead. This is for clients that connect per request.

- A session is kept only when the client left it between statements and
  outside a transaction. The shard then puts it back as it was when opened
  (`RESET ROLE`, `DISCARD ALL`: settings, prepared statements, temporary
  tables, sequence values). A session that does not reset cleanly is closed.
- It is given only to a client with the same database, role and startup
  parameters, on the same core.
- An idle session is closed after `session_pool_idle_secs`.
- `SHOW GATEWAY` counts the reuses in `virtual_sessions_reused`.

### Roles and settings of a database

`CREATE`, `ALTER` and `DROP ROLE`, `GRANT`, `REVOKE`, `ALTER DEFAULT
PRIVILEGES` and `ALTER DATABASE name SET` and `RESET` are applied on every
shard: the home shard first, then the others, outside a transaction block
(privileges in a database that only the home shard has: there alone). A
shard that refuses is named with the shards that took the statement; run it
again. A login pinned to one shard changes that shard alone.

### Prepared statements

- Parse, Bind, Describe, Execute and Close are forwarded unchanged.
- Where a prepared statement's key is, is looked up once and kept with the
  statement. It is looked up again after a schema change, or after a shard
  refused a statement the gateway had routed by a template.
- A statement parsed on one shard is parsed again on another shard the
  first time it routes there. The gateway adds that Parse itself and
  removes its reply.
- All Binds in one batch must route to the same shard. A batch that
  reaches two shards is refused with `0A000`; put a Sync between them.
- Describe goes to the shard the session last used, or to the home shard.
- The gateway keeps the text of each statement a session has prepared, until
  the session closes it (Close, `DEALLOCATE`, `DISCARD ALL`) or ends. One
  that failed is not kept. A named statement that would pass
  `session_memory` (`54000`) or `database_session_memory` (`53200`) is
  refused before its batch runs. An unnamed one always runs; when there is
  no room to keep it, a later Bind has to send its Parse again (`26000`).

### COPY

`COPY … FROM STDIN` and `COPY … TO STDOUT` work on the shard the statement
routed to.

## Fan-out (`unrouted = fan_out`)

A read with no key, in autocommit, can be sent to every shard. How the
parts are combined depends on the merge the shard asked for:

| Merge | Combined how |
|---|---|
| Concat | Rows in shard order under one RowDescription; row counts summed. |
| CountSum | One `int8` per shard, summed. |
| Any | The rows of the first shard that has any (`EXISTS`, `LIMIT 1`). |
| TopN | A k-way merge by sort keys the shards computed, then `OFFSET`/`LIMIT` applied. |
| Coordinator | Sent to the home shard, which gathers the parts and merges them with the engine's own aggregation code. |

Each shard reads at its own snapshot by default, so one fan-out does not see a
single consistent cut of the cluster:
- Transactions that commit at the same time on different shards may appear
  in any combination.
- A transaction over several shards (`two_phase = on`) can be seen on one of
  them and not yet on another.

`SET rdb.consistent_fanout` makes a session's fan-outs read the cluster at one
point:

| Value | How |
|---|---|
| `off` (default) | Each shard at its own snapshot. |
| `barrier` | Commit decisions wait on the anchor shard while the snapshots are taken. |
| `hlc` | Every shard reads at one timestamp of the shards' clocks. No commit waits; the read costs one more round to the shards, and waits up to 2 s for a transaction prepared there. Needs 1.2.10 shards with `--commit-timestamps` on (the default for a shard without a Raft group). |
| `on` | The gateway's `consistent_fanout_mode`. |

- A read that cannot get its point fails with `40001` and can be tried again.
- `hlc` also covers a block opened with the simple query
  `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`: all its statements read
  at the same timestamp. A block opened by a prepared `BEGIN`, or made
  read-only by a later `SET TRANSACTION`, is not covered.
- A gathered or broadcast join in autocommit still reads each shard at its own
  snapshot; run it in such a block.
- Two transactions that each touched one shard only are not ordered by either
  mode while the snapshot is being taken (sharding.md §9.7).

Other rules:
- Fan-out is refused inside a transaction block, and for pinned roles.
- Fan-out works for simple queries only. A prepared statement without a key
  is refused.
- A write with no key fans out only if the session sets
  `SET rdb.unrouted_writes = each_shard`:
  - It runs on each shard in turn, each as its own transaction, and the
    row counts are summed.
  - If it fails partway, the error names the shards where it already
    applied.

## Per-user shards

The gateway defines only the hook (`hooks::UserRouting`) and enforces what
it answers. The mapping itself comes from a separately built crate, which
passes its implementation to `rasterizeddb_gateway::run_with`.

What a pinned session gets:
- Every statement goes to the pinned shard. There is no template lookup and
  no hashing.
- `SET rdb.route_key` and `SET rdb.unrouted = fan_out` are refused with
  `42501`.
- Statements are never sent to more than one shard.
- Its virtual sessions open with `pinned = 1`, so the shard checks the role
  against its own placement list.

## Authentication

- **Method.** The gateway checks SCRAM-SHA-256 itself, against the role's
  StoredKey and ServerKey.
- **Keys.** It fetches them from the login's shard (`AuthFetch`) at every
  login, and keeps them for `auth_cache_secs` for when that shard does not
  answer. It never holds a password.
- **TLS.** Over TLS it offers SCRAM-SHA-256-PLUS with
  `tls-server-end-point` channel binding.
- **Unknown roles.** The exchange runs to the end with a made-up salt, so an
  unknown role and a wrong password look the same to the client (`28P01`).
  The salt depends on the database and the role, and is the same on every
  gateway of the cluster and after a restart (`login_salt_secret_file`).
- **The time an answer takes.** The offer of SCRAM goes out before any name is
  looked up. The next answer waits for a shard, and for at least a
  millisecond, whether the names exist or not and whether or not the role
  logged in a moment ago. With `user_routing = require` a login without a
  route is refused like a wrong password (`28P01`), whatever its password:
  one shard is asked, for a role of the operator's database, which costs it
  as much as a login that has a route. Only a login refused by name (a
  `refuse` route) is looked for on every shard, and hears so (`28000`) when
  its password is right.
- **A login belongs to its database.** When a tenant is dropped, or a
  database loses its last route, its open sessions end (`57P01`, on every
  front end of the gateway), its pooled shard sessions are closed, and its
  cached keys are forgotten. Sessions through a port forward end when the
  forward is removed.
- **A changed role.** With `user_routing` and `auth = scram`, a shard
  refuses to open a session for a login whose role has other credentials
  now, and the client's session ends with `57P01`. A session that is open
  on its shard already goes on after a password change; it has to log in
  again when it next needs a new shard session, for instance after the
  shard restarted. A native connection is checked when it opens its session
  on the shard, and a `LISTEN` session when a notification arrives.
- **Shard sessions.** Sessions on shards are opened as the authenticated
  role, and the shards check grants again.

## Per-database IP firewall (feature `firewall`)

The enterprise gateway is built with it. Each database can have a rule:
`off`, `allow` (only the listed client addresses may connect; an empty
list refuses everyone) or `deny` (the listed addresses may not), over at
most 256 IPv4/IPv6 addresses or CIDRs. An IPv4 client reached over an IPv6
socket (`::ffff:a.b.c.d`) is matched as IPv4; IPv6 entries never match an
IPv4 client. Rules live in the configuration store (`gateway_firewall`) and
are managed with `/v1/firewall[/{database}]` (see `src/api.rs`).

- **Where.** A PostgreSQL login as soon as its startup message names the
  database; a native login as soon as its hello names it; the Redis
  front end at accept (the shards' default database) and at each `AUTH
  role@database`; a port forward at accept, by its label; `POST /v1/sql`
  for its `client_ip`.
- **What a refused client is told.** With `auth = scram` the login goes
  through the whole password exchange and fails as a wrong password does,
  whatever the password was: `28P01` for a PostgreSQL or native client,
  `401` from `POST /v1/sql`, a refused `AUTH` for a Redis one. Under `auth =
  trust` it is `28000`, `no access to database "x" from this address`, and a
  session closed by a changed rule is told so too. A forwarded connection is
  closed. When a password that is right is refused, look at `refused` in
  `GET /v1/firewall/{database}`, which counts these since the start, and at
  the gateway's log, which names the address.
- **Changes** apply at once to new connections, and close the open
  sessions and forwarded connections they refuse (a PostgreSQL session
  between messages, an open transaction rolled back; one running a
  statement once its reply is written).
- **Start.** The rules are read before any listener accepts. If they cannot
  be read, every connection is refused except from loopback, and the read
  is retried every five seconds. A stored rule that does not parse refuses
  everyone to its database. Without `config_dir` no rule can be set.
- **The client address** is the TCP peer: a NAT or proxy in front of the
  gateway (Docker's userland proxy included) must keep it.

## Creating a route once (`If-None-Match`)

`PUT /v1/shards/{id}/routes/{database}/{role}` (enterprise gateway) sets a
route, and moves it when the database is routed elsewhere. With the header
`If-None-Match: *` it only creates one:

- When the database has no route, for any role on any shard, the route is
  made and the answer is that of an ordinary PUT.
- When it has one, the answer is `412 Precondition Failed`. The route that
  is there, its state and its sessions are left alone, and the answer does
  not say which shard it goes to.
- Of two creates sent at once, one succeeds and the other gets `412`.

Use it when you create a database, so that a name in use is never routed
away from its owner. Leave the header out to pause, open or move a route. A
gateway older than 1.2.10 ignores the header and sets the route.

## SQL over the API (`api_sql`)

`POST /v1/sql` on the configuration API's listener runs one statement as a
database role, for services that stand in front of the gateway and hold a
role's password (the cloud's MCP service). It is **off** unless
`api_sql = on`; off, the path answers 404.

It is authenticated by the role, not by the API token: the request names
the role and its password, and the gateway checks the password against the
role's SCRAM keys exactly as a PostgreSQL login would. Keep the listener
on a private address all the same.

```json
{"database": "acme", "role": "mcp_1f0c", "password": "…", "sql": "SELECT …",
 "client_ip": "203.0.113.7", "max_rows": 1000, "max_bytes": 1048576,
 "timeout_ms": 30000, "read_only": true}
```

| Key | Default | Meaning |
|---|---|---|
| `database`, `role`, `password`, `sql` | required | One statement (simple query protocol), as that role |
| `client_ip` | the API peer | The address the firewall rule is applied to: the end client's, as the calling service saw it |
| `max_rows` | 1000 (≤ 10000) | Rows kept; past it the statement is cancelled and `truncated` is true |
| `max_bytes` | 1 MiB (≤ 8 MiB) | Bytes of cells kept, likewise. A row that is larger is not read: the answer has the rows before it and `"truncated": true`. An answer of very many cells ends the same way at 32 MiB, or 8 times `max_bytes`, of memory |
| `timeout_ms` | 30000 (≤ 300000) | `statement_timeout` for the statement, and the gateway's own wait |
| `read_only` | false | Runs with `default_transaction_read_only = on` |

Unknown keys are refused. The answer is
`{"columns": […], "types": […], "rows": [[…]], "tags": […], "truncated": false}`,
cells as text or `null`.

| Status | When |
|---|---|
| 400 | The statement failed: `{"error", "sqlstate"}`; or the request did not parse |
| 401 | Unknown role, wrong password, or a `client_ip` the database's firewall rule refuses (`28P01`, indistinguishable) |
| 403 | The role has no route here, or its login no longer stands: the role was changed or the database was removed |
| 429 | The database's session or in-flight limit, or its other answers fill `database_reply_memory` (`53200`) |
| 502 | The shard link failed |
| 503 | The gateway is draining |

A refusal that came before the statement reached a shard carries
`"ran": false`: the caller may send it to another gateway. Without it the
statement may have run.

The session is the role's: routing, the shard's grants, the tenant
deny-list, per-database limits and `database_max_in_flight` apply as for a
PostgreSQL client. These requests are not written to the API's audit trail
(they are data-plane traffic); statement statistics count them under
application name `rdb-sql-api`.

## Refusals and errors

| SQLSTATE | When |
|---|---|
| `0A000` | No route key, or one statement or batch would reach two shards. Also features not available through the gateway: LISTEN/NOTIFY, the function-call protocol, replication connections. With `two_phase = on`, also the `COMMIT` of a block that wrote on several shards and changed the schema: every shard rolls back. |
| `42501` | A pinned role tried to change its routing. |
| `08006` | A shard is down, or the statement could not be classified because the home shard is down. Nothing was sent. Also a COPY whose shard went away before its end: nothing of it was stored. |
| `08007` | The connection to a shard was lost after the statement was sent, so its outcome is unknown. It is not retried. Inside a transaction the client connection is closed too. |
| `57P03` | The statement was refused more than `retries` times, while a range moved or its shard restarted. It did not run: send it again. |
| `54000` | A fan-out result passed `gather_max_bytes`, a message or batch passed `max_message_bytes` or `max_batch_bytes`, or a session would keep more than `session_memory`. With `FATAL`: more notifications waited for the session than `listener_queue_memory`. |
| `53200` | Other sessions' large messages filled `large_message_memory`, or the database's share of it, for `large_message_wait_secs`, or the shard had no memory for the statement, or the database's sessions keep all that `database_session_memory` allows. Nothing was done. Try again. With `FATAL`, the clients of the database have too many large answers unread (`database_reply_memory`): the statement was stopped, and a write in it may have taken effect. Over the native protocol the same is an `ERROR` for a statement that has run: a write in it took effect. |
| `53300` | `max_sessions`, `max_logins`, `max_logins_per_address` or the database's session limit reached, or the shard has no connection left for the database or the role. The login itself is refused: a login with a route opens its session on the shard before it is answered, so an idle client counts among its database's connections there, as at the shard's own port. With the shard away or held for a restart the login goes on, and the first statement opens the session. A native login is refused in the same way, the code before the message. A login whose role may not connect to the database gets `42501`, and one past its `VALID UNTIL` gets `28P01`, also at the login. |
| `57P01` | The gateway is shutting down, the session's database was removed, or its role was changed since the login (reconnect). Also: the shard restarted, and the session's temporary tables or sequences, advisory locks or cursors went with it (`session_state_lost`). |

These shard refusals are retried without the client seeing them, at most
`retries` times, and only in autocommit or on a transaction's first
statement:
- `RDB02` (the range is not owned there): the map is refreshed first.
- `RDB03` (the range moved): the map is refreshed first.
- `57P03` (fenced): the retry waits briefly first.
- A shard that lost the virtual session: a new session is opened.

A session-level `SET`, a `RESET` and `DISCARD ALL` go the same way. A
`DISCARD ALL` whose shard session is gone succeeds without one: there is
nothing left to discard. A COPY's rows and a `COMMIT` are never sent again.

At login, and over the native protocol in its answer to the request for
notices, the gateway reports the parameter `rdb.refusals` as `exact`: its
`57P03` always means that the statement did not run. Gateways before 1.2.10
do not report it, and could answer `57P03` to a `DISCARD ALL` sent ahead of a
statement that was then stored.

## The native front end

`native_listen` accepts native-protocol (rastcp) clients. A request is
routed by the `route=` option among its `\x01SIMPLE:` options:
- `route=i<decimal>` for an integer key;
- `route=u<32 hex>` for a UUID key;
- `route=t<hex of the UTF-8>` for a text key.

A request without the option goes to the home shard. A schema change without
it is refused there (`RDB02`) when the map has more than one shard.

It takes `max_sessions` sessions, and no more than half of the connections
that the gateway's open-file limit allows (two files each). With
`user_routing` on, one database has at most three quarters of them, the last
fifth is for databases with fewer than 5 sessions there, and the last two are
for the operator (`api_shard_role`). A login past that, or past
`database_max_sessions`, is refused with `53300`.

## Observability

`SHOW GATEWAY` (through any client connection) and `GET /metrics` on
`admin` report:
- the map's epoch and digest;
- the cluster schema epoch;
- sessions;
- statements routed and fanned out;
- template hits, misses and refutations, and statements routed again after a
  schema change (`schema_moves`);
- refusals by kind, retries, `08006` and `08007` counts;
- bytes in and out;
- hop latency p50 and p99.

Each core counts with plain integers and publishes about once a second, so
the numbers can be up to a second old.

## The protocol to the shards

The gateway talks to shards with `rshard`, a request/response protocol over
rastcp/2's multiplexed connections. Its messages, byte encodings and
semantics are documented in `rasterizeddb_router/src/rshard.rs`, which is
the reference for the shard side (`core/shard/rshard.rs`, `backend.rs`,
`classify.rs`).

Results come back in chunks, never splitting a pgwire message. The gateway
asks for the next chunk while it writes the previous one to the client, and
for no further one until that write is done. So a client that stops reading
holds up its own session and nothing else, and the gateway holds at most
one chunk it has not taken (R3).
