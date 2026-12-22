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
    and there is no `DEFAULT`);
  - an `UPDATE` or `DELETE` runs on each partition it can reach, in one
    transaction. An `UPDATE` that assigns the key moves a row its new value
    puts outside its partition, as PostgreSQL does: after the updates, each
    partition's rows outside its bound are inserted through the parent
    (routed as any insert, 23514 where no partition takes one) and deleted
    where they were, in the same transaction. The count and `RETURNING` are
    the update's.
- `ALTER TABLE`, `CREATE INDEX` and `TRUNCATE` on the parent run on every
  partition; `DROP TABLE parent` drops them all. `DROP INDEX` of an index
  made on the parent drops each partition's copy too, and a partition made
  afterwards does not get it.

- Every statement on the parent takes its table lock on the parent first
  (`ACCESS SHARE` to read, `ROW EXCLUSIVE` to write or to make, attach or
  detach a partition), then lists the partitions, then locks those it uses.
  `LOCK TABLE parent` locks the parent and all its partitions, as in
  PostgreSQL.
- A read takes its snapshot after those locks and then looks at the list of
  partitions again, so a row it can see is in a partition it reads. An
  `UPDATE` or `DELETE` over several partitions reads each of them as of its
  own turn.

A `RANGE` key is one or more (up to 32) integer, `date`, `timestamp` or
`timestamptz` columns; a `LIST` key is one column, which may also be `text`
or `uuid` (PostgreSQL's rule: 42P16 for a list of several). `MINVALUE` and
`MAXVALUE` are read.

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

## Limits

- Key columns only: no expressions, collations or operator classes in the
  key, no sub-partitioning, no `HASH` here (`PARTITION BY HASH` is the
  engine's own, see `docs/partitioning.md`).
- A unique or primary key must include every partition key column, as in
  PostgreSQL; uniqueness is per partition.
- A trigger on the parent is refused; create it on each partition. A
  policy on the parent holds its partitions too, under either name.
- `pg_inherits` does not list the partitions. `pg_dump` alone is shown the
  partitioning: it writes the parent's `PARTITION BY`, each partition as a
  table with its rows, then `ATTACH PARTITION`
  ([postgres-import.md](postgres-import.md#11-the-other-way-pg_dump)).
- Text keys compare by bytes.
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
does not, as the sequence is not the partition's.

Before 1.2.10 each partition counted its identity column by itself, so
`INSERT INTO parent` gave the same id once per partition. Partitions made then
join the parent's count with the next partition that is created, or with any
`ALTER TABLE` of the parent; `ALTER TABLE parent ALTER COLUMN id SET GENERATED
ALWAYS` changes nothing else. The count goes on above the largest id in any
partition. Ids given out twice before that stay as they are:

```sql
SELECT id, count(*) FROM parent GROUP BY id HAVING count(*) > 1;
```
