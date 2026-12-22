# Columnar tables (preview)

> **Preview.** Columnar, column-only and analytics tables are new in 1.2.9, and their behaviour may
> change between releases. Do not keep the only copy of important data in them yet. Known faults in
> 1.2.9, to be fixed in 1.2.10:
>
> - **Never create a temporary table with the name of an analytics table.** Dropping the temporary
>   table as a superuser drops the permanent table's partitions, with no error.
> - **`EXPORT CRDB … DRAIN` of an analytics table with a primary key** loses updates that commit while
>   it runs. Stop the writers first, or export without `DRAIN`.
> - **A read during a load that creates partitions** can count only part of the load's rows. Have the
>   partitions made before the load.
> - **Upserts of several rows into an analytics table with a primary key** can hang when the rows span
>   two partitions and one is being created. Keep each statement to one partition, and set a
>   `statement_timeout`.
> - **`IMPORT CRDB` into and `EXPORT CRDB` from an analytics table** need a superuser.
> - **`IMPORT CRDB … ONCE` goes by the table's name as written**: `"Bill"` and `bill` count as two
>   tables, and so do a table and its partition. Always write the parent's name the same way.
> - **`LOCK TABLE` on an analytics table** does not stop writers.

A columnar table stores its rows a column at a time, compressed, in groups of up to 122,880
rows. Queries that read a few columns of many rows (sums, counts, `GROUP BY`, time ranges,
joins of large tables) read only those columns and skip the groups that cannot match. The
engine that does this is part of the server; nothing is installed or configured.

There are two kinds, chosen per table:

| Kind | How to make it | What is stored | Use it for |
|---|---|---|---|
| Columnar | `CREATE TABLE t (…) USING columnar` | The normal row files **and** a column copy of them | A table that is updated and looked up by key, and is also reported on |
| Column-only | `CREATE TABLE t (…) USING column_only` | The columns alone | Rows that are written once and never changed: events, logs, measurements, closed orders |

`ALTER TABLE t SET ACCESS METHOD columnar` (or `column_only`, or `heap`) changes an existing
table. Changing a column-only table to `heap` or `columnar` writes every row back into row
files, one row at a time, so it takes as long as inserting them did; it cannot run inside a
`BEGIN … COMMIT` block.

## Columnar (`USING columnar`)

Everything a normal table does still works: keys, indexes, `UPDATE`, `DELETE`, foreign keys.
The column copy is made in the background after rows are written and is kept up to date; a
query reads the copy for the rows it covers and the row files for the rest, so answers are
always current.

The server picks the path per query. A lookup by key or through an index goes to the row
files; a query that scans goes to the columns.

The cost is space: the column copy is added to the row files (about a quarter more in our
TPC-H measurement).

## Column-only (`USING column_only`)

The rows exist only as columns, which is where the space saving comes from: the TPC-H data
we measured took about a ninth of the space it takes in normal tables.

What it takes:

- `INSERT` (single rows and `INSERT … SELECT`), `COPY`, `IMPORT CRDB`.
- `DELETE FROM t` with no `WHERE`, and `TRUNCATE`.
- `ALTER TABLE … ADD COLUMN` of a nullable column: earlier rows read NULL, and nothing is
  rewritten.
- Every `SELECT`.

What it refuses (SQLSTATE `0A000`): `UPDATE`, `DELETE … WHERE`, `ON CONFLICT`, primary keys,
unique constraints, indexes, and JSON columns.

Single rows wait in a small row file and are moved into column groups in the background, a
few thousand at a time; they are readable from the moment they commit. A column that holds
only NULLs in a group costs a few bytes for the group.

A column-only table has no indexes, and for ids that grow with time it does not need one.
Each group of rows records the smallest and largest value of every column, so a lookup such
as `WHERE id = '…'` (a number, a timestamp, a text or a uuid such as UUIDv7) reads only the
groups whose range can hold the value: usually one. Random ids (UUIDv4) fall in every
group's range and every group is read.

Every `SELECT` is answered: the columnar engine runs most queries itself. A query it does
not run (a correlated subquery into the table, a function it does not compute) is run by
the row executor over a copy of the columns the query names, with the row executor's
answers and errors. The copy is made for tables of up to `RDB_COLUMN_ONLY_FALLBACK_ROWS`
rows (default five million). Over that, the query is refused with `0A000`, and the message
says why.

To remove old rows from a column-only table, partition it by time (below) and let whole
partitions be dropped, or export them with `EXPORT CRDB … DRAIN` ([crdb-files.md](crdb-files.md)).

## Analytics tables

`CREATE ANALYTICS TABLE` makes a table partitioned by time whose partitions become columnar
as they age. The first `TIMESTAMPTZ NOT NULL` column is the time.

```sql
CREATE ANALYTICS TABLE events (
    ts        TIMESTAMPTZ NOT NULL,
    tenant_id BIGINT,
    kind      TEXT,
    value     DOUBLE PRECISION
) WITH (
    partition_interval = '1 month',
    column_only_after  = '1 day',
    retention          = '3 years'
);
```

| Option | Meaning |
|---|---|
| `partition_interval` | The time each partition covers (`'1 day'`, `'1 month'`, …). Partitions are made as rows arrive. |
| `columnar_after` | A partition older than this gets a column copy (it stays updatable). |
| `column_only_after` | A partition older than this becomes column-only. `'0'` makes every partition column-only from the moment it is made: loads are written straight into column groups and no row copy is ever kept. The table then takes no `UPDATE`, no partial `DELETE`, and no key, index or JSON column. |
| `retention` | A partition wholly older than this is dropped. |
| `partition_by`, `partitions` | A second level under each time partition: rows are split by the hash of this column into this many parts (2 to 256). Use it for a tenant id. |
| `row_group_size` | Rows per column group, 1,024 to 122,880. Smaller groups use less memory to write and are skipped more precisely; larger ones compress better. |
| `store`, `store_after` | A partition older than `store_after` is moved to the named store (a directory or an S3 bucket, see [kv-storage.md](kv-storage.md)). |

The background job that does this runs every `analytics.job_secs` seconds (60 unless set; 0
turns it off). `ALTER TABLE events SET (retention = '5 years')` changes an option.

For rows that change for a while and then stop, see [settling-tables.md](settling-tables.md).

## Continuous materialized views

A materialized view over an analytics table can keep itself up to date:

```sql
CREATE MATERIALIZED VIEW events_hourly WITH (refresh = 'continuous', refresh_every = '1 hour') AS
  SELECT time_bucket('1 hour', ts) AS hour, tenant_id, class_uid,
         count(*) AS events, sum(event_count) AS total, max(severity) AS worst
  FROM events
  GROUP BY 1, 2, 3;
```

- **How it stays current:** the view stores partial aggregates for each partition.
  - A partition that has not changed since it was aggregated is read from those stored partials.
  - A partition that has changed is aggregated from its rows at read time.
  - So a read is never stale.
- **Refresh:** a background job refreshes changed partitions every `refresh_every`. The job runs every `analytics.job_secs`, 60 seconds by default. `REFRESH MATERIALIZED VIEW events_hourly` refreshes them at once.
- **Retention:** when a partition is dropped, the view keeps its partials, so the view still covers it.
- **Sources:** works on analytics tables partitioned by time alone, and on those that also set `partition_by`.
- **The query:** one table, with optional `WHERE`, `GROUP BY` and `HAVING`.
- **Aggregates it takes:** `count`, `sum`, `avg`, `min`, `max`, `bool_and`, `bool_or`, `count_if`, `arg_min`, `arg_max`, `first`, `last`.
- **Refused:** `DISTINCT`, percentiles, `stddev`, `string_agg`, joins, subqueries and window functions.
- **After a restart:** the view reads its source until the next refresh.

## Moving rows as files

`EXPORT CRDB` writes a table's rows as one compressed column file and `IMPORT CRDB` reads
one into a table, on this server or another. The Rust, C# and TypeScript clients and Studio
have calls for both. See [crdb-files.md](crdb-files.md).

## Replication

| Setup | What happens to a column-only table |
|---|---|
| Replica by statements ([replication.md](replication.md)) | Every statement is replayed on the replica, which keeps its own column groups. A `COPY` or a large `INSERT … SELECT` is loaded directly on the node that runs it and sent to the replica as `INSERT` statements. An `IMPORT CRDB` sends its rows as `INSERT` statements, and a drain as a `DELETE`. |
| Shard with Raft ([high-availability.md](high-availability.md)) | Rows stay in the row files on every node and are not moved into column groups, so the table is correct on every node but takes the space of a normal table. `COPY` and `IMPORT CRDB` go row by row. `DELETE FROM t` and `EXPORT CRDB … DRAIN` are refused (the table has no key a follower could find the rows by): empty it with `TRUNCATE`, or drop a partition. |
| Certified replication ([certified-replication.md](certified-replication.md)) | A column-only table cannot be written: certified replication writes only tables with a primary key or a unique column, and a column-only table has neither. Every `INSERT`, `COPY` and load fails at its commit with `0A000` and stores nothing. Use `USING columnar`, which keeps a key. |
| Change stream ([logical-replication.md](logical-replication.md)) | Every inserted row is reported, including the rows of a `COPY` or an `IMPORT CRDB`. The background move into column groups reports nothing. A `DELETE` of all rows reports every row, read back from the column groups. |

With a Raft shard or a change stream, loads into a column-only table take the row-by-row path
and are several times slower than a direct load. With a replica by statements the load is
direct on the node that runs it, and row by row on the replica.

## Switches

All of these are environment variables read at start. None is needed in normal use.

| Variable | Effect |
|---|---|
| `RDB_COLUMNAR_EXEC=0` | Queries never use the columnar engine (also `SET CONFIG columnar.exec`). |
| `RDB_COLUMNAR_THREADS` | Threads one query may use. |
| `RDB_COLUMNAR_MEMORY` | Memory one query may hold before it spills to disk. |
| `RDB_COLUMNAR_GROUP_ROWS` | Rows per column group for tables that do not set `row_group_size`. |
| `RDB_COLUMNAR_REFREEZE=0` | A query that finds rows not yet in the column copy does not start a background refresh of it (a load still does). |
| `RDB_COLUMN_ONLY_FALLBACK_ROWS` | The most rows of a column-only table that a query the columnar engine does not run is copied with for the row executor (default 5000000; `0` refuses such queries). |
| `RDB_COLUMNAR_CRC=always` | A column's checksum is verified at every read, not only the first time the server reads it. |

## Limits

- A column-only table has no keys, so nothing stops the same row being inserted twice.
  `IMPORT CRDB … ONCE` refuses a file it has already taken.
- `GROUP BY` and joins write to disk when they outgrow their memory. A sort, a window
  function or a `DISTINCT` does not yet: it is held in memory and counts against the
  statement's memory limit.
- JSON columns are not stored in columns. A columnar table keeps them in its row files; a
  column-only table refuses them (`EXPORT CRDB` writes them as text).
