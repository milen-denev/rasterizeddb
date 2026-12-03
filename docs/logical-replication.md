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
| `CREATE_REPLICATION_SLOT s LOGICAL pgoutput` | walsender command |
| `DROP_REPLICATION_SLOT s` | |
| `IDENTIFY_SYSTEM` | |
| `START_REPLICATION SLOT s LOGICAL X/X (proto_version '1', publication_names 'p')` | streams until `CopyDone` |
| `SELECT pg_create_logical_replication_slot('s', 'test_decoding')` | |
| `SELECT pg_drop_replication_slot('s')` | |
| `SELECT * FROM pg_logical_slot_get_changes('s', NULL, NULL)` | reads and consumes, as text |
| `SELECT * FROM pg_logical_slot_peek_changes('s', NULL, NULL)` | reads without consuming |
| `pg_replication_slots` | lists the database's slots |

All of it is for a superuser.

The walsender commands and the slot functions are read from a **simple
query** only (`psql`, a driver's replication API). `replication=database`
in the startup packet is accepted and not required.

## How it works

Every row a transaction stamps is recorded at the storage layer: an insert's
new image, a delete's old one, an update's both (`core::cdc`). At commit the
transaction's rows are decoded against the tables' schemas into text and
given a position in commit order; each slot of the database queues the
transaction, and a consumer reads it from there.

Positions ("LSNs") number committed transactions. They start from the clock
at process start, so they grow across restarts.

An `UPDATE` or `DELETE` on a table with a primary key identifies the row by
its key (`REPLICA IDENTITY DEFAULT`): the old key is sent only when an update
changed it. A table without one is sent with the whole old row
(`REPLICA IDENTITY FULL`).

## Cost

Without a slot: one relaxed atomic load per stamped row and per commit.

With a slot anywhere in the process, every delete reads the row it removes
before stamping it (an update already does). In a database that has a slot:

- a commit decodes its rows to text and takes a mutex for its place in the
  order;
- **updates in place are off** (as on a shard that replicates through Raft):
  an `UPDATE` of fixed-width columns writes a new row version instead of
  overwriting. Drop the slot to get them back.

## Limits of version 1

- **Slots live in memory.** A slot and its backlog do not survive a restart
  of the server; the consumer creates the slot again and takes a fresh copy
  of the tables. Publications are stored and do survive.
- **A slot that falls behind is invalidated**, not allowed to grow without
  bound: past `--replication-slot-memory-mb` (default 256) of queued
  changes it drops its backlog and every read of it fails with 55000. Drop
  it, create it again, copy the tables afresh.
- **No exported snapshot.** `CREATE_REPLICATION_SLOT` returns no snapshot
  name. A consumer that creates the slot first and then copies the tables
  sees every change at least once; a row committed between the two may be
  seen both in the copy and in the stream, so apply changes idempotently
  (by key).
- `TRUNCATE` and schema changes are not streamed. A table's `Relation`
  message is sent again when its columns change.
- Protocol version 1: no streaming of transactions in progress, no
  two-phase messages, no origin or type messages. Values are text.
- No row filters, no column lists, no `FOR TABLES IN SCHEMA` (refused, not
  ignored). Every publication carries inserts, updates and deletes.
- Engine tables (`__…`) and temporary relations are never streamed.
- `pg_replication_slots` reports positions as numbers, not `pg_lsn` text.
- A table partitioned with `PARTITION BY RANGE`/`LIST` is streamed as its
  partitions, under their own names (publish them, or `FOR ALL TABLES`).
- Tested against a protocol-level client and `test_decoding` output, not
  yet against Debezium or a PostgreSQL subscriber.
