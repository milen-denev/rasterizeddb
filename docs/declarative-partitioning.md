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

A `RANGE` key is an integer, `date`, `timestamp` or `timestamptz` column;
a `LIST` key may also be `text` or `uuid`. `MINVALUE` and `MAXVALUE` are
read. Ranges are checked for overlap when a partition is made or attached.

## Limits

- One key column; no expressions, no sub-partitioning, no `HASH` here
  (`PARTITION BY HASH` is the engine's own, see `docs/partitioning.md`).
- A unique or primary key must include the partition key, as in PostgreSQL;
  uniqueness is per partition.
- Triggers, row-level security policies and `COPY … FROM` on the parent are
  refused; use them on the partitions. `COPY parent TO` works.
- The catalogues show the parent and its partitions as plain tables
  (`pg_inherits`, `pg_partitioned_table` do not list them), so `pg_dump`
  writes them as independent tables.
- Text keys compare by bytes.
- The simple and extended PostgreSQL protocols and the MySQL and SQL Server
  front ends go through the rewrite; the native protocol refuses a
  statement naming a parent (0A000).
- A statement naming a parent reads the partition catalogue each time; a
  statement naming none pays a few substring checks.
