# Declarative partitioning: RANGE and LIST

PostgreSQL's `PARTITION BY RANGE` and `PARTITION BY LIST`, with named
partitions that are tables of their own. The use it is built for is
retention: `DROP TABLE events_2025_01` (or `DETACH`) removes a month at
once.

This is separate from hash partitioning (`docs/partitioning.md`), where a
table's partitions are file sets chosen by a hash and have no names.

```sql
CREATE TABLE events (id BIGINT, at TIMESTAMPTZ NOT NULL, body TEXT)
    PARTITION BY RANGE (at);
CREATE TABLE events_2026_01 PARTITION OF events
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE events_rest PARTITION OF events DEFAULT;

CREATE TABLE orders (id BIGINT, region TEXT) PARTITION BY LIST (region);
CREATE TABLE orders_eu PARTITION OF orders FOR VALUES IN ('de', 'fr');

-- A range key of several columns, compared as a row.
CREATE TABLE sales (y INT NOT NULL, m INT NOT NULL, amount INT) PARTITION BY RANGE (y, m);
CREATE TABLE sales_2026h1 PARTITION OF sales FOR VALUES FROM (2026, 1) TO (2026, 7);
CREATE TABLE sales_2026h2 PARTITION OF sales FOR VALUES FROM (2026, 7) TO (2027, MINVALUE);

-- A partition has the parent's access method unless it names its own.
CREATE TABLE events_2025 PARTITION OF events
    FOR VALUES FROM ('2025-01-01') TO ('2026-01-01') USING column_only;

ALTER TABLE events DETACH PARTITION events_2026_01;
ALTER TABLE events ATTACH PARTITION events_2026_01
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
```

## How it works

Above the engine, as views are (`rql::declared_partitions`,
`pgwire::declared_partition_statements`).

- The parent is a real table that holds no rows; it answers the catalogues
  and privileges. Its definition and every `ALTER TABLE` / `CREATE INDEX`
  run on it since are kept as a recipe.
- A partition is an ordinary table, made by replaying the recipe (or
  attached as it is, after its columns and rows are checked against the
  bound).
- A statement naming the parent is rewritten before it is planned:
  - a read becomes the `UNION ALL` of the partitions its `WHERE` can reach
    (`key = …`, `IN (…)`, `<`, `<=`, `>`, `>=`, `BETWEEN` on the key prune),
    with the `WHERE` pushed into each branch;
  - an `INSERT` is routed row by row (23514 when no partition takes a row
    and there is no `DEFAULT`). `RETURNING` gives the rows in the order they
    were given; where `ON CONFLICT` or a trigger left some out, partition by
    partition;
  - an `UPDATE` or `DELETE` runs on each partition it can reach, in one
    transaction. An `UPDATE` that assigns the key moves a row its new value
    puts outside its partition, as PostgreSQL does: after the updates, each
    partition's rows outside its bound are inserted through the parent
    (routed as any insert, 23514 where no partition takes one) and deleted
    where they were, in the same transaction. The count and `RETURNING` are
    the update's; with a `RETURNING`, moving a row to a partition that has a
    `BEFORE INSERT` row trigger is refused (0A000).
- A partition written to by its own name takes only the rows of its bound.
  See [Writing to a partition by name](#writing-to-a-partition-by-name).
- `ALTER TABLE`, `CREATE INDEX` and `TRUNCATE` on the parent run on every
  partition; `DROP TABLE parent` drops them all. `DROP INDEX` of an index
  made on the parent drops each partition's copy too, and a partition made
  afterwards does not get it.

- A foreign key may reference a partitioned table, its own partitions'
  included: the row is looked for in the partition its key belongs to, and
  what is deleted or moved in one partition is asked, and acted on, in all of
  them. As in PostgreSQL the checks and the actions of a statement on the
  parent come after its last partition, a row that moves to another partition
  is updated, not deleted, and an attached table is given the parent's foreign
  keys, which its rows are checked against. `DETACH PARTITION` is refused
  while a row references one of the partition's (`23503`), and so are
  `DROP TABLE` (`2BP01`) and `TRUNCATE` (`0A000`) of one partition alone while
  a foreign key names the table; `DROP TABLE partition CASCADE` drops that key.
  A partition's foreign keys have names of their own (`e1_up_fkey`), which the
  messages give.

- Every statement on the parent takes its table lock on the parent first
  (`ACCESS SHARE` to read, `ROW EXCLUSIVE` to write or to make, attach or
  detach a partition), then lists the partitions, then locks those it uses.
  `LOCK TABLE parent` locks the parent and all its partitions, as in
  PostgreSQL.
- A read takes its snapshot after those locks and then looks at the list of
  partitions again, so a row it can see is in a partition it reads. An
  `UPDATE` or `DELETE` over several partitions reads each of them as of its
  own turn, unless the statement also reads the table itself, in a subquery
  for example. Then the whole statement reads the table as it was before it.
- `ATTACH PARTITION` matches the columns by name: the table must have the
  parent's columns with the same types, in any order, and no other (`42804`).
  An analytics table asks for the same order too. The table must have the
  parent's `NOT NULL`s and `CHECK`s (`42804`; a `CHECK` is found by what it
  says, not by its name). The parent's primary key and unique keys are made in
  the table when it does not have them, and duplicate rows refuse the statement
  (`23505`). So are the parent's other indexes, except in a column-only table,
  which has none. `RETURNING *` of an `UPDATE … FROM` with an outer join is
  refused (`0A000`) when a partition it writes has another column order; name
  the columns.
- A table with an identity column cannot be attached (`55000`): the parent's
  sequence numbers the rows of every partition. `ALTER TABLE t ALTER COLUMN c
  DROP IDENTITY` first. A partition that `DETACH` left has none, and can be
  attached again; one detached by a release before 1.2.10 may still have its.
- `ATTACH PARTITION` takes `ACCESS EXCLUSIVE` on the table being attached
  while its rows are checked against the bound. Making or attaching a
  partition beside a `DEFAULT` partition takes the same lock on the `DEFAULT`
  partition, whose rows are checked too. Reads and writes of the locked table
  wait until the transaction ends. A row that does not fit fails the statement
  with `23514`.
- An `INSERT` whose row was routed to the `DEFAULT` partition while another
  session makes the partition for its key fails with `23514`, as in
  PostgreSQL. Run it again.
- On a node that replicates, a partitioned table that arrives from a peer is
  known from the moment it is there. An `INSERT` into it on the receiving node
  is routed at once.

A `RANGE` key is one or more (up to 32) integer, `numeric`, `double
precision`, `date`, `time`, `timestamp`, `timestamptz` or `bytea` columns; a
`LIST` key is one column, which may also be `text` or `uuid` (PostgreSQL's
rule: 42P16 for a list of several). `MINVALUE` and `MAXVALUE` are read.

`numeric`, `double precision`, `time` and `bytea` keys are new in 1.2.10. They
compare as in PostgreSQL: `1.0` and `1.00` are one value, `-0` is `0`, and
`NaN` is above `infinity`. A key declared `numeric(p, s)`, `timestamp(p)`,
`timestamptz(p)` or `time(p)` places a row by the rounded value it keeps. A
data directory with a parent that has such a key cannot be opened by an
earlier version. A `real`, `boolean`, `interval`, `timetz` or `jsonb` column
cannot be a key (`0A000`).

A range key of several columns compares as PostgreSQL compares a row: the
first column that differs decides, so `(2026, 6)` is below `(2026, 7)` and
`(2025, 12)` below both. A bound gives one value a key column (42P16
otherwise), and after `MINVALUE` or `MAXVALUE` the rest of that side must
be the same word. A row with a `NULL` in any key column goes to the
`DEFAULT` partition, or is refused. Ranges are checked for overlap, as rows,
when a partition is made or attached.

A read with `=` on every key column reaches the one partition that holds
that row. Otherwise the first key column narrows the read and the others
do not: `WHERE y = 2026` reads every partition whose range can hold a row
with `y` 2026; `WHERE m = 3` reads them all.

A `character(n)` list key is the same value with and without blanks at its
end, in a bound, in a row and in a condition: `FOR VALUES IN ('ab  ')` takes
`'ab'`.

## Writing to a partition by name

`INSERT`, `COPY` and `INSERT … SELECT` into a partition, and an `UPDATE` of it,
are held to the partition's bound, as in PostgreSQL:

```sql
INSERT INTO events_2026_01 VALUES (1, '2026-02-03', 'late');
-- ERROR 23514: new row for relation "events_2026_01" violates partition constraint
```

- The `DEFAULT` partition refuses a row that another partition takes.
- An `UPDATE` of a partition by its own name moves no row. One that gives a row
  a key outside the bound is refused. This also holds for an `UPDATE` that a
  trigger runs while the parent is being updated.
- Write through the parent to have rows placed, and to move a row by an
  `UPDATE` of its key.

The bound holds in row, columnar and column-only partitions. This check is new
in 1.2.10.

## Columnar partitions (preview)

`USING columnar` or `USING column_only` after `PARTITION BY RANGE (…)` or
`PARTITION BY LIST (…)` makes the partitions created later of that kind. A table partitioned `BY HASH` has row
partitions only:

- `PARTITION BY HASH (…) USING columnar` is refused (`0A000`), and the message
  names what to use instead.
- With `default_table_access_method = columnar`, the table is made with row
  partitions and a notice says so.

To spread the values of a column over columnar partitions, use an analytics
table: `CREATE ANALYTICS TABLE … WITH (partition_by = '<column>', partitions =
<n>)`. Its partitions can be detached and attached again. See
[columnar-tables.md](columnar-tables.md).

## Limits

- Key columns only: no expressions, collations or operator classes in the
  key, no sub-partitioning, no `HASH` here (`PARTITION BY HASH` is the
  engine's own, see `docs/partitioning.md`).
- A generated column cannot be a partition key (`42P17`), as in PostgreSQL.
  This holds for `RANGE`, `LIST` and `CREATE ANALYTICS TABLE`. A table that an
  earlier version made with one keeps working, but every query reads all its
  partitions. The server log names such a table when its partitions are first
  used.
- A unique or primary key must include every partition key column, as in
  PostgreSQL; uniqueness is per partition.
- A trigger on the parent is refused; create it on each partition. A
  policy on the parent holds its partitions too, under either name.
- `pg_inherits` does not list the partitions. `pg_dump` alone is shown the
  partitioning: it writes the parent's `PARTITION BY`, each partition as a
  table with its rows, then `ATTACH PARTITION`
  ([postgres-import.md](postgres-import.md#11-the-other-way-pg_dump)).
- Text keys compare by bytes. A column with a case-insensitive collation
  cannot be a key (`0A000`).
- The simple and extended PostgreSQL protocols, the MySQL and SQL Server
  front ends and the native protocol (and so the embedded server) go
  through the rewrite: a native connection runs a statement naming a parent
  on the PostgreSQL protocol's path, in a session of its own.
- A statement naming a parent reads the partition catalogue each time; a
  statement naming none pays a few substring checks.

## Ids across partitions

A `SERIAL` or `GENERATED … AS IDENTITY` column of the parent numbers the rows
of every partition from one sequence, the parent's (`<table>_<column>_seq`),
whether a row is written through the parent or into the partition itself. A
table that is attached takes the parent's identity columns; one that is
detached keeps its values and has an identity column no more. `TRUNCATE parent
RESTART IDENTITY` starts the count again, `TRUNCATE partition RESTART IDENTITY`
does not, as the sequence is not the partition's. So it does for a `SERIAL`
column added by `ALTER TABLE`, and for a sequence `OWNED BY` a column.

Before 1.2.10 each partition counted its identity column by itself, so
`INSERT INTO parent` gave the same id once per partition. Partitions made then
join the parent's count with the next partition that is created, or with any
`ALTER TABLE` of the parent; `ALTER TABLE parent ALTER COLUMN id SET GENERATED
ALWAYS` changes nothing else. The count goes on above the largest id in any
partition. Ids given out twice before that stay as they are:

```sql
SELECT id, count(*) FROM parent GROUP BY id HAVING count(*) > 1;
```
