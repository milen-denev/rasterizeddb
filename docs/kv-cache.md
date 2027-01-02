# Redis-Compatible Key/Value Store

Status: **implemented, in the default build** (`kv_cache` feature). Dormant
until used: nothing is allocated before the first `KV` statement or Redis
connection, and the Redis port is closed unless `--kv-port` is given.
Target: `rasterizeddb_core::core::kv_cache`.

The database can be the application's cache too. Any Redis client connects to
`--kv-port` unchanged, and the same store answers `KV …` statements on the
PostgreSQL port. So an application that already talks SQL to RasterizedDB can
cache, count, rate-limit and queue without a second server.

This is a different thing from [key/value *storage*](kv-storage.md). That
backend keeps a database's tables in an object store. This feature keeps keys:
strings, counters, hashes, lists, sets and sorted sets, with lifetimes.

## Starting it

```sh
RASTERIZEDDB_PG_PASSWORD=secret rasterizeddb_core --location /data/db \
    --protocol pgwire --kv-port 6379
redis-cli -p 6379 -a secret PING
```

| Flag | Default | Meaning |
|---|---|---|
| `--kv-port PORT` | closed | Listen for the Redis protocol |
| `--kv-addr IP` | `127.0.0.1` | Address to bind |
| `--kv-auth password\|trust` | `password` | `password` checks `AUTH` against the database's roles; `trust` asks nothing and is refused on a non-loopback address |
| `--kv-user ROLE` | `--pg-user` | The role `AUTH <password>` (no user name) is checked as |
| `--kv-tls on\|off` | `off` | TLS on `--kv-port`, with the PostgreSQL port's certificate (`--pg-cert`/`--pg-key`, or a self-signed pair made at start); `--kv-socket` stays plain |
| `--kv-max-memory SIZE` | `0` (unbounded) | Redis's `maxmemory`: `512mb`, `4gb` |
| `--kv-eviction POLICY` | `noeviction` | Redis's `maxmemory-policy` |
| `--kv-persist` | off | Save periodically and on clean shutdown |
| `--kv-save-interval-secs N` | `300` | Interval between periodic saves |
| `--kv-warm-restart` | off | Keep the store over a clean stop, for the next start only (since 1.3.0); nothing beside `--kv-persist` |

The Redis port serves every database of the server. Each database has a store
of its own, and a client picks one when it logs in: `AUTH alice@shop <password>`
(or `HELLO 3 AUTH alice@shop <password>`, or the user name `alice@shop` in a
`redis://alice%40shop:<password>@host:6379` URL) checks `alice` against the
roles of database `shop` and works on `shop`'s store from then on. A plain
`AUTH alice <password>` is the default database's (`--pg-default-db`), as
`AUTH <password>` is for `--kv-user`. A name whose part after the last `@` is
not a database is taken whole, as a role of the default database. The numbered
databases (`SELECT 0`–`15`) are the chosen database's, and the store is the same
one SQL reaches with `KV …` on a connection to that database.

Nothing of one database is reachable from a login to another: keys, the
sixteen numbered databases, pub/sub channels and patterns (`PUBLISH` reaches
the subscribers of the same database only, `PUBSUB` counts only them),
`WATCH`, blocked pops, `FLUSHALL`, `SAVE`, `INFO`'s counters and `CLIENT LIST`
(which lists the connection itself). An `AUTH` to another database mid-connection
ends the connection's subscriptions and `WATCH`es and goes back to `SELECT 0`;
`RESET` goes back to the default database until the next `AUTH`. A database
that does not exist is refused with the same `WRONGPASS` as a wrong password, so
a client cannot learn which databases the server holds. The login holds the
database the way a PostgreSQL session does: `DROP DATABASE` waits for it.
Under `--kv-auth trust` there is no login, and every connection is the
default database's.

The settings can be changed at runtime with `CONFIG SET maxmemory 1gb` and
`CONFIG SET maxmemory-policy allkeys-lru`.

**Authentication** uses the database's own roles: the ones `CREATE ROLE` makes
and the PostgreSQL port checks. `AUTH alice <password>` and
`HELLO 3 AUTH alice <password>` both work. Until a client authenticates it may
only send `AUTH`, `HELLO`, `QUIT` and `RESET`, and its frames are capped at
10 arguments of 16 KiB each, as Redis caps unauthenticated clients.

**TLS.** With `--kv-tls on` every TCP client completes a TLS handshake
before its first command, as on Redis's `tls-port`; plain RESP on that port is
dropped unanswered. Clients connect with `redis-cli --tls --cacert ca.pem`,
or `rediss://` URLs in client libraries. Without `--pg-cert`/`--pg-key` the
certificate is self-signed and made at each start, so clients must either
skip verification or be given the files. A handshake has ten seconds. The
unix socket stays plain, since it never leaves the machine.

## From SQL

```sql
KV SET session:42 '{"user":7}' EX 3600;   -- value: OK
KV GET session:42;                          -- one row, or none
KV INCR page:/home:hits;                    -- value: bigint
KV HSET user:7 name 'Ada' plan 'pro';
KV HGETALL user:7;                          -- (field, value) rows
KV ZADD board 1500 ada 1320 bob;
KV ZRANGE board 0 9 REV WITHSCORES;         -- (member, score) rows
KV SCAN 0 MATCH 'session:*' COUNT 100;      -- (cursor, key) rows
KV INFO memory;                             -- (metric, value) rows
```

Arguments are words or single-quoted strings, with `''` for a quote inside one.
A statement runs against database 0. The columns depend only on the command and
its options, so the extended protocol (every ORM) can describe a statement
before it runs:

| Reply | Columns |
|---|---|
| integer (`INCR`, `DEL`, `HSET`, …) | `value bigint` |
| score (`ZSCORE`, `ZINCRBY`) | `value float8` |
| string or list of strings | `value text`, a row per element; a missing key is no row |
| `HGETALL`, `CONFIG GET` | `field text, value text` |
| `… WITHSCORES`, `ZPOPMIN/MAX` | `member text, score float8` |
| `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` | `cursor text` and the item columns |
| `INFO` | `metric text, value text` |

Refused from SQL, with a pointer to the Redis port, are the commands that need
a connection of their own: `MULTI`/`EXEC`, `SUBSCRIBE`, `SELECT`, `AUTH`,
`CLIENT`, `MOVE`. A blocking pop answers at once, as though its timeout had
passed. A value that is not valid UTF-8 is refused rather than sent mangled;
binary values belong on the Redis port.

A `KV` statement is **not part of a SQL transaction**. It takes effect when it
runs, and a later `ROLLBACK` does not undo it, just as a Redis command is not
undone by a database rollback. Use `MULTI`/`EXEC` on the Redis port for an
atomic group of key/value commands.

**Privileges.** The commands that administer the server rather than the data
(`CONFIG SET`/`RESETSTAT`, `SAVE`, `BGSAVE`, `FLUSHALL`) need a superuser role on
both ports, as `SET CONFIG` does in SQL. A Redis client gets `NOPERM`; a SQL
client gets the same refusal as any other privileged statement. `CONFIG GET`
and everything else is open to any role that can log in and has CONNECT on the database.

**What is the process's** needs a *process administrator*: a superuser of the
default database (in strict tenant mode, of the operator's database). A
superuser of any other database administers that database's store only. Per
command, on the Redis port:

| Command | Reaches | Who may |
|---|---|---|
| `CONFIG SET`, `CONFIG RESETSTAT`, `CONFIG REWRITE` | the process (`maxmemory`, the eviction policy and persistence bound and save every database's store) | process administrator; anyone else gets `NOPERM` |
| `CONFIG GET` | the process's settings | anyone; `maxmemory`, `maxmemory-policy` and `save` are left out for all but a process administrator |
| `INFO` | the chosen database's counters | anyone; `process_id`, `os`, `multiplexing_api`, `maxmemory`, the eviction policy and the snapshot's path are left out for all but a process administrator |
| `FLUSHALL` | the chosen database's sixteen numbered databases | a superuser of the chosen database |
| `SAVE`, `BGSAVE` | the chosen database's own snapshot | a superuser of the chosen database |
| `LASTSAVE`, `FLUSHDB`, `MOVE`, `PUBSUB`, `CLIENT` (`LIST`/`INFO` show the connection itself) | the chosen database | any role |
| `SWAPDB` | — | refused for everyone (not supported) |
| `SHUTDOWN`, `DEBUG`, `MONITOR`, `SLAVEOF`/`REPLICAOF`, `MODULE`, `ACL`, `BGREWRITEAOF`, `CLIENT KILL` | — | not implemented: refused for everyone |

Strict tenant mode (sharding-plan.md §4.10) no longer keeps tenants off the
port: a tenant's roles log in as `role@tenantdb` and reach their own database
only, and the operator's lock-out of a customer-controlled database holds here
as on every other port.

The statement log, `SHOW QUERIES` and `pg_stat_statements` record a `KV`
statement as its command alone (`KV SET <redacted>`). A key such as
`session:<token>` is as likely to be a secret as a value is.

## Commands

167 commands across every core type, plus `SWAPDB`, which is recognised and
answered with an error:

- **Strings:** `GET SET (NX XX GET EX PX EXAT PXAT KEEPTTL) SETNX SETEX PSETEX GETSET GETDEL GETEX
  MGET MSET MSETNX INCR DECR INCRBY DECRBY INCRBYFLOAT APPEND STRLEN GETRANGE SUBSTR
  SETRANGE SETBIT GETBIT BITCOUNT`
- **Keys:** `DEL UNLINK EXISTS TOUCH EXPIRE PEXPIRE EXPIREAT PEXPIREAT (NX XX GT LT) TTL PTTL
  EXPIRETIME PEXPIRETIME PERSIST TYPE RENAME RENAMENX COPY KEYS SCAN DBSIZE RANDOMKEY
  OBJECT MEMORY MOVE`
- **Hashes:** `HSET HSETNX HMSET HGET HMGET HGETALL HDEL HEXISTS HLEN HKEYS HVALS HINCRBY
  HINCRBYFLOAT HSTRLEN HRANDFIELD HSCAN HEXPIRE HPEXPIRE HEXPIREAT HPEXPIREAT (NX XX GT LT)
  HTTL HPTTL HEXPIRETIME HPEXPIRETIME HPERSIST`
- **Lists:** `LPUSH RPUSH LPUSHX RPUSHX LPOP RPOP LLEN LRANGE LINDEX LSET LREM LTRIM LINSERT LPOS
  LMOVE RPOPLPUSH BLPOP BRPOP BLMOVE BRPOPLPUSH`
- **Sets:** `SADD SREM SMEMBERS SISMEMBER SMISMEMBER SCARD SPOP SRANDMEMBER SINTER SINTERSTORE
  SINTERCARD SUNION SUNIONSTORE SDIFF SDIFFSTORE SMOVE SSCAN`
- **Sorted sets:** `ZADD (NX XX GT LT CH INCR) ZREM ZSCORE ZMSCORE ZINCRBY ZCARD ZCOUNT ZLEXCOUNT
  ZRANK ZREVRANK (WITHSCORE) ZRANGE (BYSCORE BYLEX REV LIMIT WITHSCORES) ZREVRANGE
  ZRANGEBYSCORE ZREVRANGEBYSCORE ZRANGEBYLEX ZREVRANGEBYLEX ZPOPMIN ZPOPMAX ZREMRANGEBYRANK
  ZREMRANGEBYSCORE ZREMRANGEBYLEX ZSCAN ZUNION ZINTER ZDIFF ZUNIONSTORE ZINTERSTORE
  ZDIFFSTORE (WEIGHTS AGGREGATE)`
- **Pub/Sub:** `PUBLISH SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE PUBSUB`
- **Transactions:** `MULTI EXEC DISCARD WATCH UNWATCH`
- **Connection:** `PING ECHO AUTH HELLO (RESP2 and RESP3) SELECT (16 databases) QUIT RESET
  CLIENT (ID SETNAME GETNAME SETINFO INFO LIST REPLY)`
- **Server:** `INFO CONFIG (GET SET RESETSTAT) COMMAND (COUNT LIST INFO GETKEYS) SAVE BGSAVE
  LASTSAVE FLUSHDB FLUSHALL TIME SLOWLOG (GET LEN RESET)`

No log of slow commands is kept, so `SLOWLOG GET` is always an empty list.
`COMMAND DOCS` is refused, and `redis-cli` then shows the help it brings
itself. `INFO` reports the peak memory (`used_memory_peak`) and
`instantaneous_ops_per_sec` as sampled once a second, and the CPU time of the
process to a process administrator.

Replies and error messages are Redis's own (`WRONGTYPE …`,
`ERR value is not an integer or out of range`, `OOM command not allowed …`), so
client libraries recognise them. `INFO` and `HELLO` report `redis_version:7.4.0`
because clients gate features on it (Sidekiq refuses anything below 6.2).
Every command such a client may then send is in the list above.

**Not implemented:** Lua scripting (`EVAL`, `FUNCTION`), streams (`XADD` …),
HyperLogLog, geo, `BITFIELD`/`BITOP`/`BITPOS`, `OBJECT FREQ` and the LFU
policies, keyspace notifications, `CLIENT TRACKING`, `WAIT`, cluster mode
(`CLUSTER INFO` too), and the append-only file. Also `DUMP`/`RESTORE`, `SORT`,
`LMPOP`, `ZMPOP`, `ROLE`, `LATENCY` and `MEMORY DOCTOR`.
A command outside the list is answered with Redis's `ERR unknown command`.

## How it is built

**Shards.** The keyspace is 1024 shards, each a `parking_lot` read-write lock
over a hashbrown table. Redis runs one thread, so it never pays for a lock,
but it never uses a second core either. Here a read takes one shard's read
lock and a write takes one shard's write lock, and two random keys share a
shard one time in a thousand. Everything a write accounts for (bytes held,
keys with a lifetime, the version `WATCH` compares) is a plain field of the
shard, changed under its lock. No counter is shared across shards on the hot
path. A process-wide atomic touched by every write would be one cache line
every core fights over.

**One allocation per string.** A slot holds its key and a string value in one
boxed slice, so `SET` makes one allocation and `GET` touches one heap line.

**Atomicity.** Every command is atomic on its key. Commands on several keys
(`MSET`, `MGET`, `RENAME`, `LMOVE`, `SINTERSTORE`, `ZUNIONSTORE`, …) and `EXEC`
lock every shard they touch at once, in ascending shard order, so they are
atomic too and two of them cannot deadlock. The command table carries each
command's key positions, as Redis's does. That is how `EXEC` knows what to
lock. A unit test runs every command inside a transaction holding only those
shards, so a wrong key position fails a test instead of a server.

**Lifetimes.** An expiry is an absolute millisecond time on the key. A read
treats an expired key as absent. A write, or the sweeper (ten times a second,
visiting only shards that hold keys with a lifetime, and staying on a shard
while it keeps finding expired keys), removes it.

**Memory.** Each key is charged its bytes plus a fixed per-key and
per-element overhead. Structures keep running byte totals, so an `HSET` on a
million-field hash costs one insertion, not a walk. `maxmemory` is enforced per
shard, at `maxmemory / 1024`, under the shard's own lock. When a shard is full
the policy chooses a victim from a sample of five, as Redis does:
`noeviction` refuses the write with `OOM`, and `allkeys-lru`, `volatile-lru`,
`allkeys-random`, `volatile-random` and `volatile-ttl` evict. A single value
larger than a shard's whole share is still stored, into an otherwise emptied
shard, so the split never refuses what the store as a whole has room for.

**`SCAN`.** The cursor is a shard index, and a call returns whole shards until
it has `COUNT` keys. Each shard is walked under one read lock, so no key that
exists throughout a scan can be missed, whatever the table does between
calls. A call can therefore return more than `COUNT` keys, which Redis's
contract allows. `HSCAN`, `SSCAN` and `ZSCAN` return the whole structure in one
page, as Redis does for compactly encoded ones.

**Pub/Sub.** `PUBLISH` takes a read lock on the channel map and `try_send`s to
each subscriber's bounded queue. It never waits on a slow subscriber. A
subscriber whose queue fills is disconnected, which is what Redis does past
its output-buffer limit, rather than being sent a stream with holes in it.

**Blocking pops.** A push checks one relaxed counter and returns when nobody
waits. Otherwise it wakes as many waiters on the key as elements it pushed,
oldest first. A waiter that loses the race, or times out holding a wake-up,
passes the wake-up on, so an element never sits in a list while a client
sleeps on it.

**Persistence.** Off by default: it is a cache. `SAVE`, `BGSAVE` or `KV SAVE`
writes every database to `db_kv_cache.snap` beside the database's files, and
an open that finds that file loads it. The writer streams one shard at a time
under its read lock, so a save never holds more than one shard's bytes and
writers wait only on that one shard. The file is written as a sibling, fsynced,
renamed into place, and the directory is fsynced. The loader checks the CRC
over the whole file before storing a single key, so a torn snapshot is refused,
never half loaded. With `--kv-persist` the sweeper also saves every
`--kv-save-interval-secs` when anything changed, and a clean shutdown saves.
That is Redis's RDB without the AOF: a crash loses what changed since the last
save.

**Over an update.** With `--kv-warm-restart` (since 1.3.0) a clean stop writes
every database's store to `kv.warm` in that database's directory, once its
connections have ended, and the next start reads it. Nothing is written while
the server runs.

- The file is used once: it is deleted before its content is, so a crash after
  the start finds an empty store, never the one of the last update.
- It is used only by the very next start. If any other start came in between,
  an older version's included, it is deleted unread.
- A key's lifetime goes on while the server is down: one that ran out is gone.
- The new start's `--kv-max-memory` and `--memory-limit` hold for the load;
  keys without room are left out, and the log says how many.
- A write is answered only if it is in the file. A command that runs as the
  store is being written gets no answer, and its connection ends; a `KV`
  statement fails with `57P01`.
- A stop gives the files 20 seconds, all databases together, and leaves
  1 GiB of the disk free (`--write-min-free`, when set). What does not
  fit starts empty.
- `kv.warm` is in no backup, snapshot or branch, and has mode 0600. On an
  encrypted database it is inside the encrypted directory.

**While a file loads.** A snapshot or `kv.warm` above 1 MiB loads behind the
database's open, so SQL is served meanwhile. The Redis port then answers
`LOADING` to everything but connection and server commands, `PING` included, as
Redis does; a `KV` statement and a peer's writes wait. `INFO persistence` shows
`loading:1`.

## Replication

On a node with replication on (`--replication`, see the replication module's
docs), every write to the store, from the Redis port or from `KV` SQL, on
any of the 16 numbered databases, is shipped to the peers over the table
data's own link. It gets what table data gets: the same authentication, one
stream per origin with gap-free sequence numbers, a place in the replication
log, and catch-up for a peer that was away or behind. A peer applies the
writes to the same database's store, in the order they ran, through the
ordinary command code, so memory accounting, `WATCH` and blocked pops see
them as any write. Nothing it applies is shipped again (`relay` passes them
on as it does table data).

**What ships is the effect, not the command**, by Redis's own propagation
rules, so a peer gets the same answer whenever it applies it:

- a relative lifetime (`EX`, `PX`, `SETEX`, `EXPIRE`, `GETEX` …) ships as the
  absolute one the write left: `SET … PXAT`, `PEXPIREAT`;
- `SPOP` ships as `SREM` of what it took, `ZPOPMIN`/`ZPOPMAX` as `ZREM`;
- `INCRBYFLOAT` ships as `SET` of its result, `HINCRBYFLOAT` as `HSET`;
- a blocking pop ships as the `LPOP`, `RPOP` or `LMOVE` that happened;
- a write that wrote nothing (a failed `NX`, `WRONGTYPE`, `DEL` of a missing
  key) ships nothing;
- `MULTI`/`EXEC` ships as one entry, applied atomically; `FLUSHDB` and
  `FLUSHALL` ship.

**What does not ship:** expiry and eviction. Every node removes a key at its
absolute expiry time itself, and evicts under its own `maxmemory`. Clocks that
disagree make lifetimes end at slightly different moments on each node.
`PUBLISH` is not replicated (subscribers hear only their own node), nor
are settings (`CONFIG SET`) or `SAVE`.

**Cost.** With replication off, a write pays one relaxed load and a read
nothing. With it on, a write runs under its keys' shard locks held together
(as `EXEC` does) and appends its effect to the stream before letting them go,
so per-key order on a peer is the order the origin applied. Effects are
coalesced, numbered into records of about 256 KiB a millisecond later, and
released to the peers on the write-ahead log's next durable round, as a
`synchronous_commit = off` commit is: a cache write never waits for a sync or
for a peer, whatever `REPLICATION SET mode` says. A write whose effect
would exceed what one record may carry (about 24 MB) is refused on a
replicating node. A peer applies a record's single-key writes on up to four
threads, each key's in order, and anything touching several keys alone. As
for table data, a peer that applies more slowly than its origin writes, for
longer than the origin's log retention covers (`--replication-retention-mb`;
an in-memory node keeps its log in memory, up to four times that budget),
falls out of the stream and has to be reseeded. `SHOW REPLICATION STATS`
counts `kv_effects`, `kv_records`, `kv_applied` and `kv_apply_errors`.

**It is a multi-primary cache.** Each node takes writes; there is no conflict
resolution beyond arrival order. A command that fails on a peer (a `WRONGTYPE`
after two nodes wrote one key as different types) is counted in
`kv_apply_errors` and skipped, never halting the stream. Two nodes writing the
same key at the same time can be left holding different values; write a key
from one node at a time if that matters. A node restarted without a snapshot
or `--kv-warm-restart`
comes back empty and receives only the writes after the position it had
applied: replication carries what happens, not what is. All nodes
must run a build that understands key/value records before key/value writes
are made on a replicating node; an older peer reads them as unparsable
statements.

## Performance

Measured 2026-10-10 on one 16-core machine, with `memtier_benchmark` against
Redis 7.4 and Valkey 8.1 (the official images, `--network host`, persistence
off), each single-threaded and with `io-threads` equal to its cores. Keyspace
of 1M keys, filled before each run, random access, 50 connections per client
thread, 10 s per run. Every figure is the **median of three rounds**, with the
servers interleaved inside each round. Runs on this machine vary by up to 15%,
so the last column compares RasterizedDB's *slowest* run against the
competitor's *fastest*.

**Server on 8 cores, client on the other 8:**

| Workload | RasterizedDB | Redis | Redis io-threads | Valkey | Valkey io-threads | Ours vs best, median | worst vs their best |
|---|---|---|---|---|---|---|---|
| 32 B, 1 SET : 10 GET, no pipeline | **465k** | 182k | 295k | 174k | 393k | 1.18× | 1.15× |
| same, pipeline 16 | **3.42M** | 1.40M | 1.14M | 1.36M | 876k | 2.44× | 2.30× |
| 1 KiB, 1 : 1, no pipeline | **392k** | 167k | 281k | 167k | 336k | 1.17× | 1.10× |
| same, pipeline 16 | **1.68M** | 828k | 654k | 815k | 626k | 2.03× | 1.72× |

**Server on 4 cores, client on 12** (the client is no longer what limits an
unpipelined run):

| Workload | RasterizedDB | Redis | Redis io-threads | Valkey | Valkey io-threads | Ours vs best, median | worst vs their best |
|---|---|---|---|---|---|---|---|
| 32 B, 1 : 10, no pipeline | **402k** | 172k | 288k | 180k | 299k | 1.34× | 1.29× |
| same, pipeline 16 | **3.37M** | 1.38M | 1.37M | 1.32M | 1.30M | 2.45× | 2.40× |
| 1 KiB, 1 : 1, no pipeline | **403k** | 170k | 281k | 173k | 280k | 1.43× | 1.32× |
| same, pipeline 16 | **1.53M** | 816k | 724k | 821k | 853k | 1.79× | 1.70× |

Median latency is lower too, in every configuration. 8 cores, 32 B, no
pipeline: p50 0.71 ms against Valkey io-threads' 0.77 ms, and p99 2.85 ms
against its 4.08 ms. With pipelining the gap widens: p50 1.53 ms against
Redis's 4.29 ms.

**Where the time goes.** Unpipelined, 83% of the server's samples are in the
kernel's TCP path, and the store itself is about 3%. The win there is doing
that kernel work on every core at once. Each I/O thread runs its own
single-threaded runtime and owns its connections, so a request is read,
answered and written by one thread with no hand-off. That measured 5–13%
faster than one shared work-stealing runtime, with a lower p99. Pipelined,
user space shows: the hash probe and the shard lock, which are cache misses
into a million-key table. Redis's chain of dict entry, object and string
costs at least as many.

**Unpipelined, the client is the limit.** At 465k ops/s RasterizedDB used 5.4
of its 8 cores, and the client used all of its own. That is why the 4-core
configuration, which leaves the client room, shows a wider lead.

The harness is `memtier_benchmark --threads=N --clients=50 --ratio=1:10
--data-size=32 --key-pattern=R:R --key-maximum=1000000 --test-time=10
--pipeline=P`, run against each server in turn.
