# Columnar tables (preview)

> **Preview.** Columnar, column-only and analytics tables are new in 1.2.9, and their behaviour may
> change between releases. Do not keep the only copy of important data in them yet.

A columnar table stores its rows a column at a time, compressed, in groups of up to 122,880
rows. Queries that read a few columns of many rows (sums, counts, `GROUP BY`, time ranges,
joins of large tables) read only those columns and skip the groups that cannot match. The
engine that does this is part of the server; nothing is installed or configured.

There are two kinds, chosen per table:

| Kind | How to make it | What is stored | Use it for |
|---|---|---|---|
| Columnar | `CREATE TABLE t (…) USING columnar` | The normal row files **and** a column copy of them | A table that is updated and looked up by key, and is also reported on |
| Column-only | `CREATE TABLE t (…) USING column_only` | The columns alone | Rows that are written once and seldom changed: events, logs, measurements, closed orders |

`ALTER TABLE t SET ACCESS METHOD columnar` (or `column_only`, or `heap`) changes an existing
table, also inside a `BEGIN … COMMIT` block. Changing a column-only table to `heap` or `columnar` writes
every row back into row files, one row at a time, so it takes as long as inserting them did. Until the
transaction ends the disk also holds a copy of the column groups, which a `ROLLBACK` puts back. A block that
has changed the columns of a column-only table cannot change its access method afterwards (`0A000`): put
`SET ACCESS METHOD` first. The primary key and the unique constraints of the table go with it. A table
with an index that is not unique cannot become column-only (`0A000`).

Other ways to get one:

- `PARTITION BY RANGE (…) USING columnar` (or `column_only`): the partitions made later are of
  that kind. A table partitioned `BY HASH` has row partitions: `USING columnar` is refused there
  (`0A000`). To spread the values of a column over columnar partitions, use an
  [analytics table](#analytics-tables) with `partition_by`.
- `SET default_table_access_method = columnar`: tables created after it in the session are columnar.
  A table partitioned `BY HASH` stays a row table, and a `NOTICE` says so.
- `CREATE TABLE copy (LIKE t)` makes a normal row table, also with `INCLUDING ALL`. Add
  `USING columnar` or `USING column_only` after the brackets.
- `CREATE TABLE copy USING columnar AS SELECT …` (or `USING column_only`) makes one from a query.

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
- `UPDATE`, `DELETE` and `MERGE` as a row table takes them: any `SET` and `WHERE`, `FROM` and `USING`,
  subqueries, `RETURNING`, `WHERE CURRENT OF`, in every isolation level and under row-level security.
  See [Changing rows](#changing-rows).
- `SELECT … FOR UPDATE` and `FOR SHARE`, with `NOWAIT` and `SKIP LOCKED`. See
  [Locking rows](#locking-rows).
- `TRUNCATE`, which can be rolled back. In a `REPEATABLE READ` transaction it also removes the rows that others
  committed after the snapshot.
- `CHECK`, `NOT NULL`, `DEFAULT`, sequences, generated columns, and triggers of every kind.
- Primary keys and unique constraints, and `INSERT … ON CONFLICT` with one of them. See
  [Keys](#keys).
- Foreign keys, to other tables, from them and of the table to itself, with every `ON DELETE` and
  `ON UPDATE` action. A row that is referenced is held against other sessions as in a row table. A
  change of a referenced key looks through the referencing table's column when that table is
  column-only: there is no index to find the rows by. A new reference to a column-only table is asked
  of each group's [key filter](#keys) first when its columns are whole numbers, dates, `UUID` or text;
  for other types the groups whose range fits are read.
- The `ALTER TABLE` clauses under [Changing the table](#changing-the-table).
- `SELECT`, with the exceptions under [Queries](#queries).

What it refuses (SQLSTATE `0A000` unless given):

- Indexes that are not unique: every group already records the range of each column. Unique indexes
  with a `WHERE` or over an expression.
- `ALTER TABLE` that adds such an index.
- `EXCLUDE` constraints, and `DEFERRABLE` keys.
- The columns `ctid` (`42703`) and `xmin`.
- `UPDATE` of the table that holds the settled rows of a [settling table](settling-tables.md).

`JSON` and `JSONB` columns are stored and read like the others. On a server that keeps JSON in
shadow tables (`--json-shadow-tables`), column-only and analytics tables still store their documents
whole. A table that already keeps a JSON column in a shadow table cannot become column-only until its
documents are back in its rows:

```sql
ALTER TABLE events SET (json_storage = inline);
ALTER TABLE events SET ACCESS METHOD column_only;
```

The first statement rewrites the table once, under `ACCESS EXCLUSIVE`, and drops the shadow tables. Each
document is stored as a query of the column shows it before the statement, as `JSONB`, also when the
column was declared `JSON`. If a document cannot be read back whole, the statement is refused (`55000`)
and changes nothing. On a partitioned or analytics table, name the parent: its partitions follow. The
statement does nothing to a table that has no such column, and there is no way back.

A `NUMERIC` of more than 38 digits is stored whole and read back whole, in both kinds of table.
Arithmetic, sums and comparisons on such values are done by the row executor (see
[Queries](#queries)).

Single rows wait in a small row file; they are readable from the moment they commit. Once about
4,000 wait, the next query of the table starts a move into column groups in the background.
For a column-only partition of an analytics table the background job does it too. A column that
holds only NULLs in a group costs a few bytes for the group.

A column-only table takes no ordinary index, and for ids that grow with time it does not need one.
Each group of rows records the smallest and largest value of every column, so a lookup such
as `WHERE id = '…'` (a number, a timestamp, a text or a uuid such as UUIDv7) reads only the
groups whose range can hold the value: usually one. Random ids (UUIDv4) fall in every
group's range and every group is read, unless the column has a key.

### Keys

`PRIMARY KEY` and `UNIQUE`, over one column or several, are kept as in a row table (since 1.3.0): a
second row with the same key fails with `23505`, whether it comes by `INSERT`, `COPY`, `UPDATE`, `MERGE`
or `IMPORT CRDB`. A session that writes a key another session has written or deleted, and not yet
committed, waits for it to end. `CREATE UNIQUE INDEX` over plain columns and `ALTER TABLE … ADD PRIMARY
KEY`, `ADD UNIQUE` and `DROP CONSTRAINT` work on a table that holds rows.

There is no index in the data directory. The ranges of the groups say which of them may hold a key; for
those, the server keeps a small filter in memory, about two bytes a row, made when it is first needed.

- **Loads.** When the new keys lie above all that are there, as ids that grow do, no old group is read.
  Keys in no order are looked up in the filter of every group whose range has them. While a group of
  about 120,000 rows is checked and written, other writers of the same table wait.
- **Memory.** The filters of all tables take at most `RDB_COLUMNAR_KEY_MEMORY_MB`, 256 by default. Past
  that, the key columns are read from the files again each time: slower, and as right.
- **Reading by the key.** `WHERE id = …` with every column of a key reads only the groups that may hold
  that key, also for random ids. This is done for integer, text and uuid columns.
- **An `UPDATE` that shifts a key**, such as `SET id = id + 1`, may fail with `23505` on a row it has not
  come to yet, as in PostgreSQL.
- `INSERT … ON CONFLICT … DO UPDATE` waits for a session that is changing the row, and goes on from what
  it left, also on a table with triggers or row-level security.
- `UNIQUE NULLS NOT DISTINCT` works as on every table: a `NULL` equals a `NULL`.
- Row locks go by all the values of a row, with a key as without one. See [Locking rows](#locking-rows).

A server older than 1.3.0 does not open a data directory in which a column-only table has had a key.

### Changing rows

An `UPDATE`, and a `DELETE` with `RETURNING`, takes the rows it matches out of their column groups:
they are marked as deleted there and are ordinary waiting rows from then on, until the background move
writes them into new groups. A plain `DELETE` marks the rows and writes nothing else. So the cost of a
change is that of the same change of a row table, plus reading the groups that can hold a match, and a
table whose every row is changed often is better a `columnar` one. The space of the old rows comes back
when their groups are written again, in the background.

An `UPDATE` that matches 4,096 rows or more in column groups writes them from their groups into new
ones, and none of them waits. It goes the way of the few rows above when something is to be done for
each row:

- the table has row triggers, or the statement has `RETURNING`;
- it sets a column of a primary or unique key, of a foreign key or of a partition key;
- it sets a column that a `CHECK` constraint reads, or one with a case-insensitive collation;
- the table's changes are sent to a replication slot or to the other members of a Raft group;
- a query has read `xmin` of the table.

`SET CONFIG analytics.update_groups = off` turns this off. The stored values are the same either way.

An `UPDATE` that goes that way changes about a million rows at a time, and writes what it has changed
into column groups itself before it takes the next, so the rows that wait stay few however large it is.
With `RETURNING` all the changed rows are held in memory, as on a row table.

- A condition the columnar engine does not compute, such as one on a value inside a JSON document or
  on a case-insensitive column, is asked of the rows one by one. That is slower, and only the rows it
  holds for are taken out.
- A condition that answers anew each time it is asked, such as `random() < 0.1`, is asked of each row
  once, one by one too.
- An `UPDATE` of a foreign key's column by an expression is checked once the rows are written; the
  statement fails and changes nothing if a new value has no parent.

### Locking rows

`FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE` lock by writing the rows again as the
transaction's own. It differs from a row table, and from PostgreSQL, in this:

- All four are exclusive: two sessions cannot hold `FOR SHARE` of one row at once.
- Of rows that are equal in every column a query of the table alone locks as many as it read, as
  PostgreSQL does. In a table with a floating-point, JSON, array or address column, or a `NUMERIC`
  without a precision, and in a join, through a view or through a parent, rows that are equal in the
  other columns are locked together.
- A `REPEATABLE READ` transaction that writes a row another has locked since its snapshot gets
  `40001`, also when the other changed nothing.
- With `RDB_COLUMN_ONLY_DELETE_MARKS=0`, or `analytics.delete_marks` off, whole groups are locked.
- In a join, through a view and through a partitioned table, the query is read once to find the rows,
  they are locked by their values, and the query is read again. When more than 500 rows are locked and
  one column has a different value in each of them, that column alone names them.
- `SKIP LOCKED` in a join, through a view or through a parent passes over the rows others hold. A query
  that names the locked table twice, or that a row policy holds, is refused (`0A000`) while another transaction
  holds a row that is equal to one it would take. A query of one table that names it twice is always refused. So is a lock in a join
  inside a subquery that reads the statement around it. Inside a subquery a lock needs a
  `BEGIN … COMMIT` block over the native protocol.

### Changing the table

A column-only table takes these `ALTER TABLE` clauses without rewriting its rows:

- `ADD COLUMN`, also of type `JSON` or `JSONB`. Earlier rows read NULL, or the `DEFAULT` when that is one
  value for all of them (a constant, `now()`), with `NOT NULL` or without. The value is noted once for
  the table.
- `DROP COLUMN`, but not of the last column (`0A000`). The space of its values comes back when their
  row groups are written again, not at once.
- `SET DEFAULT` and `DROP DEFAULT`, `SET NOT NULL` and `DROP NOT NULL`.
- `DROP EXPRESSION`: a generated column becomes a plain one and keeps its values.
- `ADD PRIMARY KEY` and `ADD UNIQUE`, but not `USING INDEX`. They read the key's columns of every row, and
  fail with `23505` if a key is there twice.
- `ADD CHECK`, `ADD FOREIGN KEY`, `VALIDATE CONSTRAINT` and `DROP CONSTRAINT`.
- `ADD GENERATED … AS IDENTITY`, `SET GENERATED` and `DROP IDENTITY`.
- `SET STATISTICS`, `SET STORAGE` and `SET COMPRESSION`.
- `RENAME COLUMN`, `RENAME TO` and `SET ACCESS METHOD`.

`SET NOT NULL`, `ADD CHECK` and `ADD FOREIGN KEY` look at the rows that are there first, and fail with
`23502`, `23514` or `23503` if one does not fit. `ADD CHECK` judges the rows one by one, so its time grows with their number.

These compute a value for every row and write all row groups again, in one transaction:

- `ALTER COLUMN … TYPE`, with `USING` or without.
- `ADD COLUMN … GENERATED ALWAYS AS (…) STORED`, and `ALTER COLUMN … SET EXPRESSION AS (…)` of a generated
  column. The `CHECK` constraints that read the column are asked of the new values (`23514`).
- `ADD COLUMN` with a `DEFAULT` that gives each row another value (`nextval`, `random`,
  `gen_random_uuid`), or with a value of more than about 500 bytes.
- `ADD COLUMN … SERIAL` and `ADD COLUMN … GENERATED … AS IDENTITY`.

The memory such a statement needs is that of a row group or two, whatever the size of the table. The disk
holds the old groups and the new ones until the transaction has ended and no older snapshot needs the old
ones: have as much free space as the table takes. A rollback or a crash leaves the table as it was. Under
statement replication a `DEFAULT` or `USING` that gives each row another value is refused (`0A000`) while the
table has rows, because every node would compute its own. `DEFAULT now()` is one instant, the same on every node. The same holds in a
Raft group. Under statement replication, a transaction that has already changed the table's rows also cannot run
such a statement, or an `ADD COLUMN` with a `DEFAULT` or `SET ACCESS METHOD`, on it (`0A000`): use a transaction
of its own.

A primary key or a unique constraint is checked over the whole table once the rows are written again. A type, a
`USING` or an expression that gives two rows one key fails with `23505` and changes nothing. The check reads the key's columns
once more and keeps up to 256 MB of them in memory.

An index that is not unique is refused with `0A000`, and so is `SET EXPRESSION` of a column that a foreign key, an
index over an expression or a case-insensitive collation uses, or of a settling table's column. An
`ALTER TABLE` that fails changes nothing, also when it has several actions.

A table that was given a column with a `DEFAULT` cannot be read by 1.2.9: that version refuses the one table,
and opens the rest of the directory. Run `VACUUM FULL` on the table before going back; it writes the value
into the row groups.

A `REPEATABLE READ` or `SERIALIZABLE` transaction whose snapshot is older than an `ADD COLUMN`,
`ALTER COLUMN … TYPE`, `SET NOT NULL` or `DROP NOT NULL` gets `40001` when it reads the table afterwards, if
another transaction made the change. Run the transaction again.

Such a transaction can change the table itself, also when another session wrote rows after its snapshot. The
change is made to those rows too. After a clause that computes nothing for each row (`ADD COLUMN`, with a
constant `DEFAULT` or none, `SET NOT NULL`, `DROP NOT NULL`) the transaction goes on reading the rows of its
snapshot. After one that writes every row again (`TYPE`, a generated column, a `DEFAULT` that differs from row
to row) it reads all rows that are committed. Both are as in PostgreSQL. `SET NOT NULL` and `ADD PRIMARY KEY`
get `40001` when a row of the snapshot holds a NULL in the column and another session has deleted or changed
that row since. Run the transaction again.

Do not add a column whose name begins with two underscores to a column-only table that has rows: a
statement that reads it, `SELECT *` among them, is refused (`0A000`). Name such a column in
`CREATE TABLE`, or choose another name. `DROP COLUMN` removes it again.

### Deleting rows and disk space

A `DELETE … WHERE` notes which rows of a column group are gone and leaves the group as it is, so
deleting a few rows spread over a large table writes little. A group that loses all its rows is
dropped. (Before 1.3.0 every group with a matching row was written again.)

Transactions that delete different rows do not wait for each other, also in the same group. Two
that delete the same row do: the second waits for the first, as in a normal table, and then runs its
statement again in `READ COMMITTED`, or fails with `40001` in `REPEATABLE READ` and `SERIALIZABLE`
if the first committed. In `REPEATABLE READ`, a `DELETE` can also fail with `40001` when the server
moved waiting rows into column groups after the transaction began.

**The disk space comes back later, not when the statement returns.** In the background, a group that
has lost a quarter of its rows is written again without them, and small groups, as many small loads
leave them, are put together. The new group is written beside the old ones, so the table's file
first grows. The old groups are given back once no transaction or query can still read them. A long
transaction holds the old groups for as long as it runs. `EXPORT CRDB … DRAIN` frees space the same
way. A group that has lost fewer rows keeps their space; `VACUUM FULL` takes them out of every
group. The file of a table that still has rows may keep some free room for later loads: up to 4 MB
or a quarter of its data, whichever is more.

`pg_rdb_columnar_columns` counts the NULLs of deleted rows too, until their group is written again.

**Going back to a server before 1.3.0.** Such a server cannot read a table that has deleted rows
noted in its groups. Before you go back, run `SET CONFIG analytics.delete_marks = off` in the
`postgres` database and then `VACUUM FULL` of each column-only table rows were deleted from, with no
transaction open. `VACUUM FULL` says so in a notice when a table is still not readable there. This
does not work for a table whose files are on a key/value store: export it with
`EXPORT CRDB` and import it on the older server.

To remove old rows from a large table, partition it by time (below) and let whole partitions be
dropped, or export them with `EXPORT CRDB … DRAIN` ([crdb-files.md](crdb-files.md)).

### Queries

The columnar engine runs most queries itself. A `SELECT` it does not run, for example one with
`array_agg`, `jsonb_agg` or `string_agg(… ORDER BY …)`, is run by the row executor,
with its answers and errors. So are `ORDER BY`,
`GROUP BY`, `DISTINCT` and joins by an array, `JSONB`, range, bit string, `INTERVAL` or `TIMETZ` column.
The engine itself runs a comparison of such a column with a value.

- The row executor reads the table one column group after another. It reads only the columns the
  query names, and skips a group when a condition on a whole number, a date or a timestamp, or an
  `IS NULL`, rules out all of its rows. It holds one group's named columns and about 16 MB of rows
  at a time, besides what the query itself keeps, such as its sorted rows. This is slower than the
  columnar engine.
- A table of up to `RDB_COLUMN_ONLY_FALLBACK_ROWS` rows (default 200,000) is copied into memory first
  for a plain `SELECT`, because such a query may read the table many times. The rows of the whole
  table count, all partitions together. A larger table is read as above. `0` turns off both, and a
  query the columnar engine does not run is then refused with `0A000`.
- `array_agg` without an `ORDER BY` inside it gives the values in no fixed order. Write
  `array_agg(x ORDER BY y)`.

Joins, functions and numbers:

- `LEFT JOIN`, `FULL JOIN`, `EXISTS` and `NOT EXISTS` work without an equality in their condition. Each
  row is then compared with every row of the other side, which is slow for two large tables.
  PostgreSQL refuses a `FULL JOIN` by a comparison; here it is answered.
- An enum column is compared and sorted by the order of its labels.
- A result past the range of its type is an error, as in PostgreSQL: `22003` for the negation or
  `abs()` of the least integer, and for `DOUBLE PRECISION` arithmetic, `exp()`, `sum` and `avg` that
  overflow; `22012` for a division by zero.
- `sum` of a `REAL` column is added up in double precision and shown as `REAL`. Its last digit can
  differ from PostgreSQL's.
- A transaction at `SERIALIZABLE` can read both kinds of table.

## Analytics tables

`CREATE ANALYTICS TABLE` makes a table partitioned by time whose partitions become columnar
as they age. The first `TIMESTAMPTZ`, `TIMESTAMP` or `DATE` column is the time;
`time_column = 'name'` picks another. The time can also be a `BIGINT`, with
[`time_unit`](#a-bigint-time-column). A table with no time column is refused (`42P16`). A row whose
time is NULL is refused (`23514`).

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
| `time_unit` | off | For a `BIGINT` time column: what it counts since 1970-01-01 UTC, `'seconds'`, `'milliseconds'` or `'microseconds'`. Fixed when the table is made. |
| `partition_interval` | chosen by the server | The time each partition covers (`'1 day'`, `'1 month'`, …), at least one minute, whole days for a `DATE` column, and whole units of `time_unit`. Unset, the server starts at 7 days and picks a length from one hour to one year by how many rows arrive. Partitions are made as rows arrive, and stay if the statement that needed them is rolled back. |
| `columnar_after` | `'7 days'` | A partition older than this has all its rows in the column copy (it stays updatable). Larger numbers of rows are written there sooner, at any age. |
| `column_only_after` | off | A partition older than this becomes column-only. The age counts from the end of the time the partition covers. `'0'` makes every partition column-only from the moment it is made: loads are written straight into column groups and no row copy is ever kept. The table may have a primary key and unique constraints, and no other index. |
| `retention` | off | A partition wholly older than this is dropped. |
| `partition_by`, `partitions` | off, 8 | A second level under each time partition: rows are split by the hash of this column into this many parts (2 to 256). Use it for a tenant id. The column is an integer, text or UUID. Fixed when the table is made. |
| `row_group_size` | 122,880 | Rows per column group, 1,024 to 122,880. Smaller groups use less memory to write and are skipped more precisely; larger ones compress better. |
| `store`, `store_after` | off | A partition older than `store_after` is moved to the named store (a directory or an S3 bucket, see [kv-storage.md](kv-storage.md)). Give both. The store's name is not checked here: a wrong one shows as `last_error` in `pg_rdb_analytics_jobs`. |

The background job that does this runs every `analytics.job_secs` seconds (60 unless set; 0
turns it off), and for the first time five seconds after the server starts. A superuser sets it
with `SET CONFIG analytics.job_secs = 60` in the `postgres` database; it is kept over a restart.

Statements for these tables:

| Statement | What it does |
|---|---|
| `ALTER TABLE events SET (retention = '5 years')` | Changes an option. `RESET (retention)` puts the default back. |
| `ALTER TABLE events DROP PARTITIONS OLDER THAN '1 year'` | Drops whole partitions now. |
| `ALTER TABLE events CONVERT PARTITIONS OLDER THAN '30 days' TO COLUMNAR` | Writes the column copy of older partitions now. |
| `SHOW PARTITIONS FROM events` | Lists the partitions, their storage and their sizes. |
| `SUMMARIZE events` | Gives a summary of every column. |

Once one partition is column-only, the limits of a column-only table hold for the whole table's
`ALTER TABLE` and `CREATE INDEX`. `UPDATE` and `DELETE` work in every partition, also an `UPDATE` that
moves a row to another one.

### Keys and column-only partitions

An analytics table may have a primary key; the key must include the time column, and the
`partition_by` column if there is one. It holds in every partition, also in those that
`column_only_after` has made column-only. `column_only_after` is refused (`0A000`) on a table with an index
that is not unique, and adding one to a table that has `column_only_after` set is refused too. It is also refused on a table that keeps a JSON column in a shadow table (`--json-shadow-tables`), until
`ALTER TABLE … SET (json_storage = inline)`. Analytics tables made since 1.3.0 store their documents
whole.
`columnar_after` works with all of them.

### A BIGINT time column

A table whose time is a `BIGINT` needs `time_unit`, which says what the number counts:

```sql
CREATE ANALYTICS TABLE hits (ts BIGINT NOT NULL, n INTEGER) WITH (time_unit = 'milliseconds');
INSERT INTO hits VALUES (1767225600123, 1);
```

- Name the column with `time_column` when the table has more than one `BIGINT` column. Without
  `time_unit`, a table whose only time is a `BIGINT` is refused (`42P16`), and so is a smaller integer.
- `partition_interval`, `retention` and the other ages are written as for any analytics table. The
  bounds of the partitions are numbers of the unit.
- A time outside the years 1 to 9999 is refused (`22008`). This also catches many values that were
  written in another unit.
- Versions before 1.3.0 do not open a data directory that has such a table.

A generated column cannot be the time column or the `partition_by` column (`42P17`).

For rows that change for a while and then stop, see [settling-tables.md](settling-tables.md).

### Several sessions at once

- **Reads.** A query, `EXPORT CRDB`, or the `SELECT` of an `INSERT … SELECT` or `CREATE TABLE … AS`
  has all rows of another statement or none, also when that statement makes partitions as it goes.
- **New partitions.** A partition a row needs is made and committed on its own, beside the statement,
  and stays when the statement fails. Other sessions can write to it at once. When several statements
  need new partitions of one table, they make them in turn. That wait ends by `lock_timeout`,
  `statement_timeout`, a cancel or the deadlock check (`40P01`), as any lock wait does.
- **`LOCK TABLE`.** A lock on the table is a lock on every partition too. In `SHARE` mode and above it
  holds off every write, by `INSERT`, `COPY` or `IMPORT CRDB`, and every new partition. `ACCESS EXCLUSIVE`
  holds off reads as well, and no other mode does. While one is held, the background job drops no partition and turns none into
  a column-only one: it gives up after three seconds and tries again on its next run.

## Seeing what is stored

| View | What it shows |
|---|---|
| `pg_rdb_columnar_partitions` | One row for each partition of a partitioned table and for each columnar or column-only table: its time range, `storage`, `row_groups`, `rows_in_columns`, `rows_outside`, `columnar_bytes`, `total_bytes`. |
| `pg_rdb_columnar_columns` | The stored columns. `encodings` and `nulls` are NULL for a column you may not `SELECT`, and for a table whose row-level security applies to you. |
| `pg_rdb_analytics_tables` | The analytics tables and their settings, among them `column_only_after`, `partition_by`, `buckets` (the number of `partitions`), `row_group_size`, `store`, `store_after` and `time_unit`. |
| `pg_rdb_analytics_jobs` | The background jobs, with `last_run`, `last_error` and `next_run`. |

Two things to know about `pg_rdb_columnar_partitions`:

- `storage` is `row`, `columnar` or `column_only`. Before 1.3.0 it said `columnar` for a
  column-only table too.
- `total_bytes` counts the row files and leaves out the column files, as `pg_total_relation_size`
  does. The space on disk is `total_bytes + columnar_bytes`.

`rows_outside` counts places in the row files that are not in a group yet, including those of
deleted rows.

`reltuples` in `pg_class` and `n_live_tup` in `pg_stat_user_tables` count the rows in row groups
too. Before 1.3.0 both were 0 for a column-only table.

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
- **Beside replication peers:** each node aggregates the partitions it has for itself, and what a view keeps of a dropped partition is sent to the peers. Bring every node to 1.2.10, because a 1.2.9 node sends its aggregates too.
- **Sources:** works on analytics tables partitioned by time alone, and on those that also set `partition_by`. The source cannot be dropped while the view exists. `RENAME COLUMN` on the source rewrites the view, which keeps its own column names. It is refused (`0A000`) when the view already groups by an alias with the new name. `DROP COLUMN` of a column the view reads is refused (`2BP01`); with `CASCADE` the view goes too.
- **With `partition_by`, under row-level security:** where policies hold the view's owner, a
  restart or a replication peer while retention drops the parts of one day can make the view
  count a part twice until all parts of that day are dropped.
- **The query:** one table, with `GROUP BY` or an aggregate, and optional `WHERE` and `HAVING`; or `SELECT DISTINCT` of columns.
- **Aggregates it takes:** `count`, `sum`, `avg`, `min`, `max`, `bool_and`, `bool_or`, `every`, `count_if`, `arg_min`, `arg_max`, `min_by`, `max_by`, `first`, `last`, `any_value`, `bit_and`, `bit_or`, `bit_xor`, `count(DISTINCT x)`, `sum(DISTINCT x)` and `avg(DISTINCT x)`, each with an optional `FILTER`.
- **`DISTINCT` values take space:** for `count`, `sum` and `avg` of `DISTINCT` values the view stores each different value of each group once for each partition. A column with very many different values makes the view large. Versions before 1.3.0 do not open a data directory that has such a view.
- **Refused:** `DISTINCT ON`, percentiles, `median`, `stddev`, `variance`, `approx_count_distinct`, `string_agg`, `array_agg`, joins, subqueries, `UNION`, `WITH`, `ORDER BY`, `LIMIT`, window functions, and functions whose value changes with time, such as `now()`.
- **Time zones:** a view that groups by the days of the session's time zone (`date_trunc('day', ts)` or `ts::date` of a `TIMESTAMPTZ`) answers in the days of the reader's zone. In a session whose `TimeZone` is not UTC it is read from its source, which is slower, and it is refused (`0A000`) once `retention` has dropped partitions. Use `time_bucket` or `ts AT TIME ZONE 'UTC'` in the view to read it the same way from every session.
- **After a restart:** the view reads its source until the background job has brought it up to date. The job's first run is five seconds after the start, whatever `refresh_every` says.

## Moving rows as files

`EXPORT CRDB` writes a table's rows as one compressed column file and `IMPORT CRDB` reads
one into a table, on this server or another. The Rust, C# and TypeScript clients and Studio
have calls for both. See [crdb-files.md](crdb-files.md).

## Replication

| Setup | What happens to a column-only table |
|---|---|
| Replica by statements ([replication.md](replication.md)) | Every statement is replayed on the replica, which keeps its own column groups. A write that takes rows of the table by their place is refused (`0A000`) on a node that replicates, because each node has the rows in another order. That is an `UPDATE`, `DELETE` or `MERGE` of the table, or a write to another table that reads it, with `nextval()`, `ctid`, `row_number()` and the like (`ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`, a `ROWS` frame), with `LIMIT`, `OFFSET`, `FETCH` or `DISTINCT ON` in a query whose `ORDER BY` does not name every selected column, or with `array_agg`, `string_agg` and the like without an `ORDER BY` of what they collect. Not noticed are a table read through a view or a function, several rows of a `FROM` list that match one row, a `SERIAL` column filled by an `INSERT … SELECT` from the table, and a sum of floats: there the nodes may differ, so write such a statement so that one answer is right. Bring every node to 1.3.0 before the first `UPDATE` of a column-only table: a 1.2.9 node refuses it, and its stream stops there. A `COPY` or a large `INSERT … SELECT` is loaded directly on the node that runs it and sent to the replica as `INSERT` statements. An `IMPORT CRDB` sends its rows as `INSERT` statements. `EXPORT CRDB … DRAIN` is refused (`0A000`), because the rows of a column-only table are not named by a key, also when it has one. When several nodes write one analytics table, set `partition_interval`, so that they make the same partitions, and keep `retention` longer than the longest replication lag. |
| Shard with Raft ([high-availability.md](high-availability.md)) | Every node moves its rows into column groups and merges them for itself: the rows are the same on every node, their places are not. `COPY` and `IMPORT CRDB` go row by row. `UPDATE`, `DELETE`, row locks and `EXPORT CRDB … DRAIN` work: the group is told the deleted rows by what they held, 16 bytes for each, and one transaction may name 16 million of them (`54000` past that). Under a key the deleted rows go before the written ones come, so a transaction may give a key up and take it again, or exchange the keys of two rows. This needs 1.3.0 on every member. Until each one has said so, which takes a few seconds after the last upgrade, a column-only table with a key, `UPDATE`, `DELETE`, row locks, and `ADD COLUMN` and `DROP NOT NULL` on a table with rows are refused (`0A000`), and rows stay in the row files. After the first such change a member cannot go back to 1.2.9: it stops at that entry of the log. |
| Certified replication ([certified-replication.md](certified-replication.md)) | As in a Raft group, and every node may write. Two transactions on two nodes that change or delete the same row clash, and the later one fails with `40001`. So do two that each take one of several equal rows, and one that takes more than 4096 rows beside any other that takes rows of the table. Inserts clash only when they write the same key of a `PRIMARY KEY` or `UNIQUE` constraint. |
| Change stream ([logical-replication.md](logical-replication.md)) | Every inserted row is reported, including the rows of a `COPY` or an `IMPORT CRDB`. The background move into column groups reports nothing. A `DELETE` reports every row it deletes and an `UPDATE` every row it changes, old and new, read back from the column groups; a row lock reports nothing. Loads stay direct. A transaction that changes many rows keeps them in a file for the stream until it commits ([logical-replication.md](logical-replication.md)). |

With a Raft shard, loads into a column-only table take the row-by-row path and are several times
slower than a direct load. With a replica by statements the load is direct on the node that runs it,
and row by row on the replica.

## Dump, backup and branches

- **`pg_dump`** keeps the kind of each table, identity columns, continuous materialized views, and an
  analytics table's settings and partitions, also with `partition_by`. The rule of a settling table
  is kept too, and the restored table waits for its owner before it settles rows (see
  [settling-tables.md](settling-tables.md)).
- **`BACKUP DATABASE`, `BACKUP WAL` and `RESTORE DATABASE`** carry both kinds of table, including
  rows written and deleted between the backup and the `BACKUP WAL`. Column groups that the server
  puts together after a backup are in the next `BACKUP WAL` again, as new data.
- **`CREATE BRANCH`** carries both kinds and analytics tables. A branch's diff, merge, reset and
  promote work on them.

## Switches

None is needed in normal use. The variables are read from the environment at start.

| Variable | Default | Effect |
|---|---|---|
| `RDB_COLUMNAR_EXEC=0` | on | Queries never use the columnar engine. **Column-only tables and partitions then cannot be read at all** (`0A000`). |
| `RDB_COLUMNAR_THREADS` | every core | Threads one query may use. |
| `RDB_COLUMNAR_MEMORY` | half of `--memory-limit`, or half of the machine's memory without one | Memory all columnar queries together may hold before they write to disk, such as `8GiB`, `512MB` or `25%`. See [Memory and temporary files](#memory-and-temporary-files). |
| `RDB_COLUMNAR_MEMORY_STOP=0` | on | No columnar query is refused for the memory it holds. `statement_memory` and the server's memory guard still apply. |
| `RDB_COLUMNAR_TEMP_BYTES` | half of the free disk space | The most one statement may write to temporary files, such as `50GiB`; `0` means no limit. |
| `RDB_RESULT_STREAMING=0` | on | A large answer is kept in memory and not sent from a temporary file. This also turns off the streaming of row tables. |
| `RDB_COLUMNAR_GROUP_ROWS` | 122,880 | Rows per column group for tables that do not set `row_group_size`. |
| `RDB_COLUMNAR_COMPRESS_TEXT=0` | on | New groups do not store long text by a table of its most common byte sequences, and take more space. |
| `RDB_COLUMNAR_KEY_READS=0` | on | A lookup by a whole key on a columnar table does not go to the index. |
| `RDB_COLUMNAR_KEY_MEMORY_MB` | 256 | Memory for the filters that find the keys of column-only tables, all tables together. `0` keeps none: the key columns are read again for every check. |
| `RDB_COLUMNAR_REFREEZE=0` | on | A query that finds rows not yet in the column copy does not start a background refresh of it (a load still does). |
| `RDB_COLUMNAR_RECLAIM=0` | on | Space freed by a delete is not given back by itself, but at the next load into the table or by the periodic sweep. This also turns off what `RDB_COLUMNAR_MERGE=0` does. |
| `RDB_COLUMNAR_MERGE=0` | on | Small column groups are not put together, and those that lost many rows are not written again without them. |
| `RDB_COLUMN_ONLY_DELETE_MARKS=0` | on | An `UPDATE` or a `DELETE … WHERE` writes every group that holds a matching row again, as before 1.3.0. |
| `RDB_COLUMN_ONLY_UPDATE_GROUPS=0` | on | An `UPDATE` of many rows takes each through the row files, and does not write them from group to group. |
| `RDB_COLUMN_ONLY_FALLBACK_ROWS` | 200,000 | The most rows a column-only table may have to be copied into memory for a query the columnar engine does not run; the row executor reads a larger one group by group. `0` refuses such queries. |
| `RDB_COLUMNAR_CRC=always` | first read | A column's checksum is verified at every read, not only the first time the server reads it. |

Some have a setting that works without a restart and is kept over one. A superuser sets it in the
`postgres` database with `SET CONFIG name = value`:

| Setting | Same as |
|---|---|
| `analytics.memory_mb` | `RDB_COLUMNAR_MEMORY`, in megabytes; 0 is the default size |
| `analytics.row_group_rows` | `RDB_COLUMNAR_GROUP_ROWS`, 1,024 to 122,880 |
| `analytics.key_reads_by_index` | `RDB_COLUMNAR_KEY_READS` |
| `analytics.compress_text` | `RDB_COLUMNAR_COMPRESS_TEXT` |
| `analytics.merge_groups` | `RDB_COLUMNAR_MERGE` |
| `analytics.delete_marks` | `RDB_COLUMN_ONLY_DELETE_MARKS` |
| `analytics.update_groups` | `RDB_COLUMN_ONLY_UPDATE_GROUPS` |

## Limits

- A column-only table without a [key](#keys) does not stop the same row being inserted twice.
  `IMPORT CRDB … ONCE` refuses a file it has already taken.

### Memory and temporary files

`GROUP BY`, `DISTINCT`, joins, `ORDER BY` and window functions write to disk when they outgrow
their memory. The files are in the database's directory and are gone when the statement ends;
`temp_files` and `temp_bytes` in `pg_stat_database` count them. A statement that needs more than
`RDB_COLUMNAR_TEMP_BYTES` is refused with `53400`.
The files of all statements and cursors together leave a quarter of the disk free
that would be free without them: past that a statement that has to write more is
refused with `53400` too, unless the setting is `0`.

- **What stays in memory:** the values of `string_agg`, `percentile_cont`, `percentile_disc` and `mode`,
  and the rows of one window partition. Without `PARTITION BY` that is the whole input, except for
  `row_number`, `rank`, `dense_rank`, `lag` up to 1,024 rows back, `first_value` and running aggregates
  with an `ORDER BY`: these keep only one group of equal rows.
- **When it is too much:** a query that holds more than twice the memory for columnar queries
  (`RDB_COLUMNAR_MEMORY`) in a step that cannot use a file is refused with `53200`. While the server
  has no memory left, a query that holds a sixteenth of that amount or more is refused too. Smaller
  ones go on.
- **`string_agg`:** a text longer than 1 GB is refused with `54000`.
- **`ORDER BY … LIMIT`** keeps only the first rows while it reads, up to 8,192 with the `OFFSET`. For
  more, the rows are sorted, in files when there is not enough memory.
- **Large answers:** over the PostgreSQL protocol, a large answer goes to a temporary file and is sent
  from it. Over the native protocol the answer is held in memory.
- `statement_timeout` and a cancel request stop a columnar query also in the middle of a join, a sort
  or a window.
