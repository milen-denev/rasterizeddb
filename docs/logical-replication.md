# Logical replication (change data capture)

A consumer subscribes to a database's committed row changes over
PostgreSQL's logical replication protocol: publications, replication slots,
and a walsender that streams `pgoutput` (or `test_decoding`) messages.

This is separate from the engine's own replication (`docs/replication.md`,
`docs/certified-replication.md`), which keeps RasterizedDB nodes in step.
This one feeds *other* systems: a search index, a cache, a warehouse.

Cargo feature `logical_replication` (in the default set).

## What there is

| | |
|---|---|
| `CREATE PUBLICATION p [FOR ALL TABLES \| FOR TABLE a, b] [WITH (…)]` | stored in the database |
| `ALTER PUBLICATION p ADD \| DROP \| SET TABLE …`, `RENAME TO`, `SET (…)`, `OWNER TO` | |
| `DROP PUBLICATION [IF EXISTS] p, …` | |
| `pg_publication`, `pg_publication_rel`, `pg_publication_tables` | list them |
| `CREATE_REPLICATION_SLOT s [TEMPORARY] LOGICAL pgoutput` | walsender command; durable unless `TEMPORARY` |
| `DROP_REPLICATION_SLOT s` | |
| `IDENTIFY_SYSTEM` | |
| `START_REPLICATION SLOT s LOGICAL X/X (proto_version '1', publication_names 'p')` | streams until `CopyDone` |
| `SELECT pg_create_logical_replication_slot('s', 'test_decoding' [, temporary])` | durable unless `temporary` is true |
| `SELECT pg_drop_replication_slot('s')` | |
| `pg_logical_slot_get_changes('s', upto_lsn, upto_nchanges [, option, value …])` | in a `FROM`: reads and consumes, as text |
| `pg_logical_slot_peek_changes('s', upto_lsn, upto_nchanges [, option, value …])` | in a `FROM`: reads without consuming |
| `pg_replication_slots` | lists the database's slots (`temporary` says which kind) |

All of it is for a superuser.

The walsender commands, `pg_create_logical_replication_slot` and
`pg_drop_replication_slot` are read from a **simple query** only (`psql`, a
driver's replication API). The two functions are called alone, with constant
arguments: a statement that does more with them (`WHERE`, `LIMIT`, an
expression) is refused (`0A000`) and makes or drops nothing.
`replication=database` in the startup packet is accepted and not required.

## Reading a slot with SQL

`pg_logical_slot_get_changes` and `pg_logical_slot_peek_changes` are table
functions: they stand in the `FROM` of any query, over the simple and the
extended protocol, with `WHERE`, joins, `ORDER BY`, in a `CREATE TABLE … AS`
or an `INSERT … SELECT`, and in a function's body.

```sql
SELECT data FROM pg_logical_slot_peek_changes('s', NULL, NULL) WHERE data LIKE 'table public.orders:%';
INSERT INTO audit SELECT * FROM pg_logical_slot_get_changes('s', NULL, 1000);
```

- The columns are `lsn`, `xid` and `data`, all `text` (there is no `pg_lsn`
  type; compare positions with `pg_wal_lsn_diff`).
- `upto_lsn` is the last position to read, itself included, so the highest
  `lsn` a peek showed takes just what it showed. `upto_nchanges` ends the read
  after the transaction that reaches that many rows. `NULL` and zero are no
  limit.
- **What is read is consumed, not what is shown**, as in PostgreSQL: a
  `WHERE` or `LIMIT` around `get_changes` leaves nothing in the slot of what
  the call read. Limit the call, not the query.
- The changes are consumed once the statement has succeeded. One that fails
  consumes nothing, nor does a statement in a batch that is rolled back, or a
  PL/pgSQL block whose error a handler took. In a `BEGIN` block they are
  consumed with the statement: a later `ROLLBACK` does not bring them back.
  Describing a statement and `EXPLAIN` read nothing; `EXPLAIN ANALYZE` runs it.
- A `COMMIT` in a `DO` block or a procedure consumes what the body has read up
  to there, so an error after it gives only what was read since. That is all of
  what was read, the query of a `FOR` loop that still runs included: in a loop
  that commits, read a part at each turn, not the whole in the `FOR`.
- A statement reads a slot once for equal calls, however often it names them.
  Each statement of a PL/pgSQL body or an SQL procedure reads for itself, a
  loop's body apart from its `FOR` query, so a loop that takes changes until
  there are none ends. (A loop that writes what it took to a table and commits
  adds changes of its own to the slot: bound it.)
- `SELECT *`, or some of the columns, from the call alone in a simple query
  is sent as it is read and holds no more than a part of a transaction in
  memory. Any other statement holds the rows of the call, charged to its
  `statement_memory`: past 1,000,000 rows or 512 MB it is refused (`54000`);
  read in parts with `upto_nchanges`. One transaction is never divided, so a
  larger one is read with the call alone, or streamed.
- Options are those of `test_decoding`: `include-xids` (on unless turned
  off), `include-timestamp` (in UTC) and `skip-empty-xacts` are honoured.
  `include-rewrites`, `only-local`, `force-binary` and `stream-changes` are
  refused when turned on (`0A000`), an unknown option always (`22023`).
- Not supported: the call in a select list
  (`SELECT pg_logical_slot_get_changes(…)`), in `ROWS FROM (…)`, in a view or
  another stored definition, and in a write on a node that replicates by
  statements (`docs/replication.md`), whose peers have no such slot.

## How it works

Every row a transaction stamps is recorded at the storage layer: an insert's
new image, a delete's old one, an update's both (`core::cdc`). At commit the
transaction's rows are decoded into text, each by its table's columns and
name as they were when the row was written, and given a position in commit
order; each slot of the database queues the transaction, and a consumer
reads it from there.

Positions ("LSNs") number committed transactions. They start from the clock
at process start, and past every position a durable slot has kept, so they
grow across restarts.

## Durable and temporary slots

A slot is **durable** unless it is made `TEMPORARY`, as in PostgreSQL.

A durable slot is kept in the database's directory, `rdb_cdc/`:

- `slots`: each durable slot with the position its consumer confirmed;
- `stream-*.log`: the spool. While the database has a durable slot, every
  transaction it streams is written here, with a checksum, and made durable
  **before its commit becomes visible**. If that write fails, the commit
  fails and the transaction rolls back. A commit the log keeps therefore
  always has its record. A record whose transaction did not commit (the
  server stopped between the two) is skipped: the transaction log's verdict
  on it is read with the record. Segments go once every durable slot has
  confirmed past them.
- `open-*.part` and `whole-*.part`: a **large transaction** on its way to the
  spool. What an open transaction (or a savepoint of it) changed waits in
  memory up to 16 MB and past that in a file here; its commit writes the
  record from it a piece at a time, makes it durable, and only then takes its
  position and becomes a segment of its own. It takes the disk twice for that
  moment. Nothing of it is sent before its commit, it holds back no slot's
  position while it is open, and its files go when it ends without a commit
  or, after a crash, at the next start. From 1 GB on the log says how large
  an open transaction's file has become.
- `prepared-*.changes`: what a transaction ended with `PREPARE TRANSACTION`
  changed, durable before `PREPARE TRANSACTION` answers. `COMMIT PREPARED`
  gives it to the slots from there, also after a restart; the file goes once
  the outcome is on disk, that of a `ROLLBACK PREPARED` too.

A consumer is given a transaction once its commit is on disk, also under
`synchronous_commit = off`.

After a restart or a crash, each durable slot is open again at its
confirmed position (`START_REPLICATION` from that position, or later), and
its consumer receives every committed transaction after it. Delivery is at
least once: a confirmation the server had not yet written before a crash
sends its transactions again, so apply changes idempotently (by key).

A durable slot whose consumer falls further behind than
`--replication-slot-memory-mb` stops holding its backlog in memory and reads
it from the spool until the consumer catches up. It is never invalidated;
what it costs is disk, until the consumer confirms (or the slot is
dropped: **an abandoned durable slot keeps its spool growing**, as an
abandoned slot in PostgreSQL keeps WAL).

A **temporary** slot is memory only: gone at a restart, invalidated past
the memory budget, and it adds no disk write and no fsync. Every slot of a
database in memory is temporary.

An `UPDATE` or `DELETE` on a table with a primary key identifies the row by
its key (`REPLICA IDENTITY DEFAULT`): the old key is sent only when an update
changed it. A table without one is sent with the whole old row, and so is one
that `ALTER TABLE … REPLICA IDENTITY FULL` was run on. `USING INDEX` names the
row by that index's columns. After `NOTHING`, or once the index is dropped,
the whole old row is sent, where PostgreSQL refuses to update a published
table.

## Cost

Without a slot: one relaxed atomic load per stamped row and per commit.

With a slot anywhere in the process, every delete reads the row it removes
before stamping it (an update already does). In a database that has a slot:

- a commit decodes its rows to text and takes a mutex for its place in the
  order;
- with a **durable** slot, a commit also writes its record to the spool and
  waits for an fsync of it (concurrent commits share one). On a local NVMe
  disk this took a single-row `INSERT` commit from about 2.5–3 ms to about
  5–6 ms. A `TEMPORARY` slot does not pay it;
- **updates in place are off** (as on a shard that replicates through Raft):
  an `UPDATE` of fixed-width columns writes a new row version instead of
  overwriting. Drop the slot to get them back.

## Limits

- **A temporary slot that falls behind is invalidated**, not allowed to
  grow without bound: past `--replication-slot-memory-mb` (default 256) of
  queued changes it drops its backlog and every read of it fails with 55000.
  Drop it, create it again, copy the tables afresh. (A durable slot spills
  to its spool instead.)
- A slot is not copied to a standby or a promoted replica: after a
  failover the consumer creates its slot again on the new primary.
- **Large transactions.** With a durable slot a transaction of any size is
  captured, committed and sent in bounded memory (before 1.2.10 its changes
  were held whole, several times over, and past 1 GiB as text they could be
  missing from the stream). In a database that has only temporary slots, or
  is in memory, the changes of an open transaction still wait in memory until
  it ends.
- **Going back to 1.2.9.** It reads the spool this version writes, except a
  single transaction whose changes take more than 1 GiB as text: 1.2.9 stops
  at it with "a change stream record … could not be read" and sends that slot
  nothing further. Let every consumer confirm past such a transaction before
  going back, or drop the slot and create it again.
- **No exported snapshot.** `CREATE_REPLICATION_SLOT` returns no snapshot
  name. A consumer that creates the slot first and then copies the tables
  sees every change at least once; a row committed between the two may be
  seen both in the copy and in the stream, so apply changes idempotently
  (by key). `SET TRANSACTION SNAPSHOT '…'` (Debezium's table copy) is
  accepted and takes the transaction's own snapshot, with the same overlap.
- **Creating a slot waits for the transactions that have written**, as
  PostgreSQL does: until each is over, prepared ones included. What they
  wrote is in the tables then, and not in the stream. The wait ends with a
  cancel, `statement_timeout` or `lock_timeout`, and leaves no slot. A
  block that has written cannot create one itself (`25001`).
- `TRUNCATE` and schema changes are not streamed. A table's `Relation`
  message is sent again when its columns or its name change, before the
  first row that is so, also within one transaction.
- Protocol version 1: no streaming of transactions in progress, no
  two-phase messages, no origin or type messages. Values are text, also for a
  consumer that asks for `binary`: each value says which it is. A
  `timestamptz` is in UTC.
- **Names of objects.** A column of `regclass`, `regtype`, `regproc`,
  `regprocedure`, `regrole` or `regnamespace` is sent as the name in the slot's
  database, `-` for 0. PostgreSQL gives the name of the time of the change;
  here it is looked up when the change is **sent**. For an object dropped or
  renamed before that, the number is sent, unless the same connection had read
  the name before. The `RENAME` of a table in a transaction that has not
  committed changes nothing, but an index that such a transaction has renamed
  by itself or dropped is sent as the number. A rename that commits
  also writes the rows that hold the object (`docs/postgres-compatibility.md`),
  and the slot is told of those updates, which PostgreSQL does not make; where
  the old row or key is sent with one, it may have the number.
- No row filters, no column lists, no `FOR TABLES IN SCHEMA` (refused, not
  ignored). Every publication carries inserts, updates and deletes.
- Engine tables (`__…`) and temporary relations are never streamed.
- A table partitioned with `PARTITION BY RANGE`/`LIST` is streamed as its
  partitions, under their own names (publish them, or `FOR ALL TABLES`).
- Tested against a protocol-level client, `test_decoding` output and
  Debezium Server 3.0.7 (snapshot, then streamed inserts, updates and
  deletes, across a server restart); not yet against a PostgreSQL
  subscriber.
