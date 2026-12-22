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
> - **`IMPORT CRDB`, `EXPORT CRDB` and `COPY … (FORMAT crdb)`** need a superuser, also on a role's own
>   tables (`42501`). Only `COPY … TO` of a column-only table works for other roles.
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
`BEGIN … COMMIT` block (`25001`). A table with a primary key, a unique constraint, a foreign key
or an index cannot become column-only (`0A000`).

Other ways to get one:

- `PARTITION BY RANGE (…) USING columnar` (or `column_only`): the partitions made later are of
  that kind. A hash-partitioned table does not take `USING columnar`.
- `SET default_table_access_method = columnar`: tables created after it in the session are columnar.
- `CREATE TABLE copy (LIKE t)` makes a normal row table, also with `INCLUDING ALL`. Add
  `USING columnar` or `USING column_only` after the brackets.
- `CREATE TABLE … USING … AS SELECT` is a syntax error. Create the table, then `INSERT … SELECT`.

## Columnar (`USING columnar`)

Everything a normal table does still works: keys, indexes, `UPDATE`, `DELETE`, `ON CONFLICT`,
foreign keys. The column copy is made in the background after rows are written and is kept up to
date; a query reads the copy for the rows it covers and the row files for the rest, so answers
are always current.

The server picks the path per query. A lookup by a whole primary or unique key, or through an
index that is expected to find few rows, goes to the row files; a query that scans goes to the
columns.

The cost is space: the column copy is added to the row files (about a quarter more in our
TPC-H measurement).

## Column-only (`USING column_only`)

The rows exist only as columns, which is where the space saving comes from: the TPC-H data
we measured took roughly a tenth of the space it takes in normal tables.

What it takes:

- `INSERT` (single rows, `INSERT … SELECT`, `RETURNING`), `COPY`, `IMPORT CRDB`.
- `DELETE`, with or without a `WHERE`, and `TRUNCATE`. Both can be rolled back.
- `CHECK`, `NOT NULL`, `DEFAULT`, sequences, generated columns, and `BEFORE INSERT` triggers.
- `ALTER TABLE … ADD COLUMN` of a nullable column with no default: earlier rows read NULL, and
  nothing is rewritten. `RENAME COLUMN`, `RENAME TO` and `SET ACCESS METHOD`.
- `SELECT`, with the exceptions under [Queries](#queries).

What it refuses (SQLSTATE `0A000` unless given):

- `UPDATE`, and `MERGE` that updates.
- Primary keys, unique constraints, foreign keys and indexes. `ON CONFLICT` with a target
  (`42P10`): there is no key to conflict on.
- `DELETE … RETURNING`, and a `DELETE` whose condition holds a correlated subquery (`XX000`) or
  something the columnar engine does not compute, such as `random()` or a value inside a JSON
  document. `DELETE … WHERE id IN (SELECT …)` works.
- `DELETE … USING` (`XX000`) when the table has a column of a floating-point, JSON or array type.
  With only integers, `NUMERIC`, text, booleans, dates, timestamps and UUIDs it works.
- `ALTER TABLE` with `ADD COLUMN` that has a default, is `NOT NULL` or is of type `JSONB`, with
  `DROP COLUMN`, `ALTER COLUMN` or `ADD CONSTRAINT`. Change the table to `heap` first.
- Row triggers on `UPDATE` or `DELETE`.
- `SELECT … FOR UPDATE` or `FOR SHARE` (`XX000`), the columns `ctid` (`42703`) and `xmin` (`XX000`),
  and any read in a `SERIALIZABLE` transaction.

> **Do not use columns of type `TIME`, `TIMETZ`, `INTERVAL`, `POINT`, `LINE`, `LSEG`, `BOX` or
> `CIRCLE` in a column-only table.** The table can be created and rows can be inserted, but no
> query can read or filter the column (`0A000`, "column … not found"), and `pg_dump` of the
> database stops with an error at the table. The same is true in a column-only partition of an
> analytics table and in the settled side of a settling table. The values are not lost:
> `ALTER TABLE t SET ACCESS METHOD heap` makes them readable again. A columnar table reads these
> types.

`JSON` and `JSONB` columns are stored and read like the others. They are refused only when the
server keeps JSON in shadow tables (`--json-shadow-tables`).

A `NUMERIC` of more than 38 digits is stored whole and read back whole, in both kinds of table.
Arithmetic, sums and comparisons on such values are done by the row executor (see
[Queries](#queries)).

Single rows wait in a small row file; they are readable from the moment they commit. Once about
4,000 wait, the next query of the table starts a move into column groups in the background.
For a column-only partition of an analytics table the background job does it too. A column that
holds only NULLs in a group costs a few bytes for the group.

A column-only table has no indexes, and for ids that grow with time it does not need one.
Each group of rows records the smallest and largest value of every column, so a lookup such
as `WHERE id = '…'` (a number, a timestamp, a text or a uuid such as UUIDv7) reads only the
groups whose range can hold the value: usually one. Random ids (UUIDv4) fall in every
group's range and every group is read.

### Deleting rows and disk space

A `DELETE … WHERE` rewrites every column group that holds a matching row, without that row. A
delete of a few rows spread over the whole table therefore rewrites the whole table. Two
transactions that delete from the same groups at once: one fails with `40001` and can be tried
again.

**The disk space comes back later, not when the statement returns.** The new groups are written
beside the old ones, so the table's file first grows. The old groups are given back in the
background, once no transaction or query can still read them. In a test, a 12.1 MB table of
600,000 rows took 18.0 MB right after half its rows were deleted and 6.1 MB one second later. A
long transaction holds the old groups for as long as it runs. `EXPORT CRDB … DRAIN` frees space
the same way. The file of a table that still has rows may keep some free room for later loads:
up to 4 MB or a quarter of its data, whichever is more.

To remove old rows from a large table, partition it by time (below) and let whole partitions be
dropped, or export them with `EXPORT CRDB … DRAIN` ([crdb-files.md](crdb-files.md)).

### Queries

The columnar engine runs most queries itself. A `SELECT` it does not run, for example one with
`array_agg`, `jsonb_agg` or `string_agg(… ORDER BY …)`, is run by the row executor over a copy
of the columns the query names, with the row executor's answers and errors.

- The copy is made for tables of up to `RDB_COLUMN_ONLY_FALLBACK_ROWS` rows (default five
  million). Over that, the query is refused with `0A000`, and the message says why. The rows of
  the **whole table** count, all partitions together, also when the query's `WHERE` names a few.
- The copy is made only for a plain `SELECT`. `INSERT … SELECT` and `CREATE TABLE … AS` from a
  column-only table are refused when the engine does not run the query, and so is a query that joins
  such a table with a `WITH RECURSIVE` item, inside the item or outside it.
- `array_agg` without an `ORDER BY` inside it gives the values in no fixed order. Write
  `array_agg(x ORDER BY y)`.

## Analytics tables

`CREATE ANALYTICS TABLE` makes a table partitioned by time whose partitions become columnar
as they age. The first `TIMESTAMPTZ`, `TIMESTAMP` or `DATE` column is the time;
`time_column = 'name'` picks another. A row whose time is NULL is refused (`23514`).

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

| Option | Default | Meaning |
|---|---|---|
| `time_column` | the first time column | The column the table is partitioned by. Fixed when the table is made. |
| `partition_interval` | chosen by the server | The time each partition covers (`'1 day'`, `'1 month'`, …), at least one minute, and whole days for a `DATE` column. Unset, the server starts at 7 days and picks a length from one hour to one year by how many rows arrive. Partitions are made as rows arrive, and stay if the statement that needed them is rolled back. |
| `columnar_after` | `'7 days'` | A partition older than this has all its rows in the column copy (it stays updatable). Larger numbers of rows are written there sooner, at any age. |
| `column_only_after` | off | A partition older than this becomes column-only. The age counts from the end of the time the partition covers. `'0'` makes every partition column-only from the moment it is made: loads are written straight into column groups and no row copy is ever kept. The table then takes no `UPDATE`, no key and no index. |
| `retention` | off | A partition wholly older than this is dropped. |
| `partition_by`, `partitions` | off, 8 | A second level under each time partition: rows are split by the hash of this column into this many parts (2 to 256). Use it for a tenant id. Fixed when the table is made. |
| `row_group_size` | 122,880 | Rows per column group, 1,024 to 122,880. Smaller groups use less memory to write and are skipped more precisely; larger ones compress better. |
| `store`, `store_after` | off | A partition older than `store_after` is moved to the named store (a directory or an S3 bucket, see [kv-storage.md](kv-storage.md)). Give both. The store's name is not checked here: a wrong one shows as `last_error` in `pg_rdb_analytics_jobs`. |

The background job that does this runs every `analytics.job_secs` seconds (60 unless set; 0
turns it off). A superuser sets it with `SET CONFIG analytics.job_secs = 60` in the `postgres`
database; it is kept over a restart.

Statements for these tables:

| Statement | What it does |
|---|---|
| `ALTER TABLE events SET (retention = '5 years')` | Changes an option. `RESET (retention)` puts the default back. |
| `ALTER TABLE events DROP PARTITIONS OLDER THAN '1 year'` | Drops whole partitions now. |
| `ALTER TABLE events CONVERT PARTITIONS OLDER THAN '30 days' TO COLUMNAR` | Writes the column copy of older partitions now. |
| `SHOW PARTITIONS FROM events` | Lists the partitions, their storage and their sizes. |
| `SUMMARIZE events` | Gives a summary of every column. |

Once one partition is column-only, the limits of a column-only table hold for the whole table's
`ALTER TABLE` and `CREATE INDEX`, and an `UPDATE` that reaches such a partition is refused.
`DELETE` works.

### A primary key keeps partitions from becoming column-only

An analytics table may have a primary key; the key must include the time column, and the
`partition_by` column if there is one. But a column-only table has no keys. So with a primary
key, a unique constraint or an index:

- `column_only_after = '0'` is refused (`0A000`).
- **Any other `column_only_after` is accepted, and no partition ever becomes column-only.** The
  partitions stay columnar, with their row files. Every pass of the job fails for them, which
  shows as `last_error` of the job `column_only` in `pg_rdb_analytics_jobs`.

Leave the key out if the table is to become column-only.

### The time column cannot be a BIGINT

A table whose time is a `BIGINT` (epoch seconds or milliseconds) and that sets no options is made
**without partitions, and psql shows no message**. It is a plain columnar table: `retention` and
the other options do not apply to it, and it is not listed in `pg_rdb_analytics_tables`. With any
option set, the statement is refused instead (`42P16`).

```sql
-- Makes an unpartitioned table:
CREATE ANALYTICS TABLE hits (ts BIGINT NOT NULL, n INTEGER);

-- Write this instead, and convert the value as it is loaded:
CREATE ANALYTICS TABLE hits (ts TIMESTAMPTZ NOT NULL, n INTEGER);
INSERT INTO hits VALUES (to_timestamp(1767225600), 1);              -- from seconds
INSERT INTO hits VALUES (to_timestamp(1767225600123 / 1000.0), 1);  -- from milliseconds
```

To keep the number too, store it in a second column beside the `TIMESTAMPTZ` and fill both when
loading. A `GENERATED` column does not work as the time column. `CREATE ANALYTICS TABLE x (LIKE t)`
also makes an unpartitioned table: write the columns out. To check a table, run
`SHOW PARTITIONS FROM hits` after the first rows are in: an unpartitioned table shows one line with
the table's own name and no range.

For rows that change for a while and then stop, see [settling-tables.md](settling-tables.md).

## Seeing what is stored

| View | What it shows |
|---|---|
| `pg_rdb_columnar_partitions` | One row for each partition of a partitioned table and for each columnar or column-only table: its time range, `storage`, `row_groups`, `rows_in_columns`, `rows_outside`, `columnar_bytes`, `total_bytes`. |
| `pg_rdb_columnar_columns` | The stored columns. |
| `pg_rdb_analytics_tables` | The analytics tables and their settings. |
| `pg_rdb_analytics_jobs` | The background jobs, with `last_run`, `last_error` and `next_run`. |

Two things to know about `pg_rdb_columnar_partitions`:

- `storage` is `row` or `columnar`, and says `columnar` for a column-only table too. To tell them
  apart: `SELECT c.relname, a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam`.
- `total_bytes` counts the row files and leaves out the column files, as `pg_total_relation_size`
  does. The space on disk is `total_bytes + columnar_bytes`.

`rows_outside` counts places in the row files that are not in a group yet, including those of
deleted rows.

## Continuous materialized views

A materialized view over an analytics table can keep itself up to date:

```sql
CREATE MATERIALIZED VIEW events_hourly WITH (refresh = 'continuous', refresh_every = '1 hour') AS
  SELECT time_bucket('1 hour', ts) AS hour, tenant_id, kind,
         count(*) AS events, sum(value) AS total, max(value) AS highest
  FROM events
  GROUP BY 1, 2, 3;
```

- **How it stays current:** the view stores partial aggregates for each partition.
  - A partition that has not changed since it was aggregated is read from those stored partials.
  - A partition that has changed is aggregated from its rows at read time.
  - So a read is never stale.
- **Refresh:** a background job refreshes changed partitions every `refresh_every`, or at every run of the job if it is not given. The job runs every `analytics.job_secs`, 60 seconds by default. `REFRESH MATERIALIZED VIEW events_hourly` refreshes them at once.
- **Retention:** when `retention` drops a partition, the view keeps its partials, so the view still covers it. `ALTER TABLE … DROP PARTITIONS OLDER THAN` is different: it takes the partition's rows out of the view as well.
- **Sources:** works on analytics tables partitioned by time alone, and on those that also set `partition_by`. The source cannot be dropped while the view exists.
- **The query:** one table, with `GROUP BY` or an aggregate, and optional `WHERE` and `HAVING`.
- **Aggregates it takes:** `count`, `sum`, `avg`, `min`, `max`, `bool_and`, `bool_or`, `every`, `count_if`, `arg_min`, `arg_max`, `min_by`, `max_by`, `first`, `last`, each with an optional `FILTER`.
- **Refused:** `DISTINCT`, percentiles, `stddev`, `string_agg`, `array_agg`, joins, subqueries, `UNION`, `WITH`, `ORDER BY` and window functions.
- **After a restart:** the view reads its source until the next refresh.

## Moving rows as files

`EXPORT CRDB` writes a table's rows as one compressed column file and `IMPORT CRDB` reads
one into a table, on this server or another. The Rust, C# and TypeScript clients and Studio
have calls for both. See [crdb-files.md](crdb-files.md).

## Replication

| Setup | What happens to a column-only table |
|---|---|
| Replica by statements ([replication.md](replication.md)) | Every statement is replayed on the replica, which keeps its own column groups. A `COPY` or a large `INSERT … SELECT` is loaded directly on the node that runs it and sent to the replica as `INSERT` statements. An `IMPORT CRDB` sends its rows as `INSERT` statements, and a drain as a `DELETE`. |
| Shard with Raft ([high-availability.md](high-availability.md)) | Rows stay in the row files on every node and are not moved into column groups, so the table is correct on every node but takes the space of a normal table. `COPY` and `IMPORT CRDB` go row by row. `DELETE`, with or without a `WHERE`, and `EXPORT CRDB … DRAIN` are refused (the table has no key a follower could find the rows by): empty it with `TRUNCATE`, or drop a partition. |
| Certified replication ([certified-replication.md](certified-replication.md)) | A column-only table cannot be written: certified replication writes only tables with a primary key or a unique column, and a column-only table has neither. Every `INSERT`, `COPY` and load fails at its commit with `0A000` and stores nothing. Use `USING columnar`, which keeps a key. |
| Change stream ([logical-replication.md](logical-replication.md)) | Every inserted row is reported, including the rows of a `COPY` or an `IMPORT CRDB`. The background move into column groups reports nothing. A `DELETE` reports every row it deletes, read back from the column groups. |

With a Raft shard or a change stream, loads into a column-only table take the row-by-row path
and are several times slower than a direct load. With a replica by statements the load is
direct on the node that runs it, and row by row on the replica.

## Dump, backup and branches

- **`pg_dump`** keeps the kind of each table, and an analytics table's settings and partitions.
  These do not come back when the dump is restored:
  - An analytics table with `partition_by`: attaching its partitions fails, so the restored table
    is empty and its rows sit in separate tables. Create such a table by hand and load its rows
    with `COPY` or a `.crdb` file.
  - An identity column of a column-only table: the table comes back without the identity.
  - Sometimes a continuous materialized view that uses `count_if` beside another aggregate: its
    `CREATE` failed in our restore, and worked when run again afterwards.
  - The rule of a settling table (see [settling-tables.md](settling-tables.md)).
- **`BACKUP DATABASE`, `BACKUP WAL` and `RESTORE DATABASE`** carry both kinds of table, including
  rows written and deleted between the backup and the `BACKUP WAL`.
- **`CREATE BRANCH`** carries both kinds and analytics tables. A branch's diff, merge, reset and
  promote work on them.

## Switches

None is needed in normal use. The variables are read from the environment at start.

| Variable | Default | Effect |
|---|---|---|
| `RDB_COLUMNAR_EXEC=0` | on | Queries never use the columnar engine. **Column-only tables and partitions then cannot be read at all** (`0A000`). |
| `RDB_COLUMNAR_THREADS` | every core | Threads one query may use. |
| `RDB_COLUMNAR_MEMORY` | half of `--memory-limit`, or half of the machine's memory without one | Memory all columnar queries together may hold before they write to disk, such as `8GiB`, `512MB` or `25%`. |
| `RDB_COLUMNAR_GROUP_ROWS` | 122,880 | Rows per column group for tables that do not set `row_group_size`. |
| `RDB_COLUMNAR_COMPRESS_TEXT=0` | on | New groups do not store long text by a table of its most common byte sequences, and take more space. |
| `RDB_COLUMNAR_KEY_READS=0` | on | A lookup by a whole key on a columnar table does not go to the index. |
| `RDB_COLUMNAR_REFREEZE=0` | on | A query that finds rows not yet in the column copy does not start a background refresh of it (a load still does). |
| `RDB_COLUMNAR_RECLAIM=0` | on | Space freed by a delete is not given back by itself, but at the next load into the table or by the periodic sweep. |
| `RDB_COLUMN_ONLY_FALLBACK_ROWS` | 5,000,000 | The most rows a column-only table may have for a query the columnar engine does not run to be answered from a copy; `0` refuses such queries. |
| `RDB_COLUMNAR_CRC=always` | first read | A column's checksum is verified at every read, not only the first time the server reads it. |

Some have a setting that works without a restart and is kept over one. A superuser sets it in the
`postgres` database with `SET CONFIG name = value`:

| Setting | Same as |
|---|---|
| `analytics.memory_mb` | `RDB_COLUMNAR_MEMORY`, in megabytes; 0 is the default size |
| `analytics.row_group_rows` | `RDB_COLUMNAR_GROUP_ROWS`, 1,024 to 122,880 |
| `analytics.key_reads_by_index` | `RDB_COLUMNAR_KEY_READS` |
| `analytics.compress_text` | `RDB_COLUMNAR_COMPRESS_TEXT` |

## Limits

- A column-only table has no keys, so nothing stops the same row being inserted twice.
  `IMPORT CRDB … ONCE` refuses a file it has already taken.
- `GROUP BY`, `DISTINCT`, joins, `ORDER BY` and window functions write to disk when they outgrow
  their memory. The files are in the database's directory and are gone when the statement ends;
  `temp_files` and `temp_bytes` in `pg_stat_database` count them.
  Three things stay in memory: a window function without `PARTITION BY`, the rows of one single
  window partition, and the answer itself.
