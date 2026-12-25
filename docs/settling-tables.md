# Settling tables (preview)

> **Preview**, like the [columnar tables](columnar-tables.md) its settled side is made of. Do not keep
> the only copy of important data in a settling table yet.

A settling table is for rows that change for a while and then never again: a shopping cart
that is created, updated and at last submitted; a case that is analysed and then closed. One
declaration makes two tables. Rows live in a normal row table while they can still change,
and are moved into compressed column storage once a rule you give says they are settled.

```sql
CREATE SETTLING TABLE carts (
    id         BIGINT PRIMARY KEY,
    status     TEXT NOT NULL,
    open       BOOLEAN NOT NULL DEFAULT true,
    total      NUMERIC(12,2),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
) SETTLE WHEN (status = 'submitted' AND NOT open OR created_at < now() - INTERVAL '72 hours');
```

This makes three things:

| Name | What it is |
|---|---|
| `carts` | The row table exactly as declared: keys, indexes, `INSERT`, `UPDATE`, `DELETE`. It holds the rows that have not settled. |
| `carts_settled` | A column-only table with the same column names and types, without the defaults, `NOT NULL`, keys and checks. It holds the settled rows, takes no `UPDATE`, and is a fraction of the size. |
| `carts_all` | A view of both, for queries that want every row. |

The statement is refused if a table or view named `carts_settled` or `carts_all` exists (`42P07`).

## The rule

`SETTLE WHEN (…)` takes any condition over the table's columns, as a `WHERE` would:

```sql
SETTLE WHEN (preliminary_analysis_done AND manual_revision IN ('done', 'exempted'))
```

`now()` in the rule is the time of the move, the same for every row of one move. A rule the
table cannot evaluate is refused when it is given. Only a superuser can give a rule that has a query or
a `CREATE FUNCTION` function in it (`0A000` otherwise).

## When rows move

The server's background job moves them, once every `analytics.job_secs` seconds (60 unless
set; 0 turns the job off). `SETTLE TABLE carts` moves them now and answers `SETTLE n`.

A move is one transaction: the rows for which the rule holds are written to `carts_settled`
and deleted from `carts` together, so a query of `carts_all` sees each row exactly once, before
the move or after it. While it runs the table can be read; writers to `carts`, and to tables that
reference it, wait for it. The move fires the `DELETE` triggers of `carts`.

Inside a `BEGIN … COMMIT` block, `SETTLE TABLE` is part of the block: it moves what the block changed
and is undone by a rollback. The table stays locked against writes until the block ends. Under
`REPEATABLE READ`, a row that another session changed meanwhile fails the statement with `40001`; run
the transaction again. `now()` in the rule is still the time of the move, not of the block's start.

### Rows that other tables reference

A row that a foreign key references does not settle while it is referenced, whatever the key's
`ON DELETE` says. The other rows do. `SETTLE TABLE` says in a notice how many rows stay and which
tables reference them; for the background job the same text is in `last_error` of
`pg_rdb_settling_tables`. Once a row has settled, no new row can reference it (`23503`).

## Seeing the state

```sql
SELECT table_name, rule, rows_settled, held, last_run, last_error FROM pg_rdb_settling_tables;
```

The view has one row per settling table. It also shows the names of the two relations beside it,
`settled_table` and `whole_view`. `held` is true for a table that was restored from a dump and not
released yet (see [Dump and restore](#dump-and-restore)). `last_run` and `last_error` are those of the
background job.

## Changing a settled row

`UNSETTLE TABLE` takes settled rows back into the row table, where they can be changed. Use it in a
block with the `UPDATE`, or the next move settles them again:

```sql
BEGIN;
UNSETTLE TABLE carts WHERE (id = 7);          -- UNSETTLE 1
UPDATE carts SET open = true, status = 'reopened' WHERE id = 7;
COMMIT;
```

- Rows that still meet the rule at the next move settle again. The statement's notice says how many of
  the rows in `carts` meet it.
- The brackets are required. The condition is over the row's own columns: a query, a volatile
  function or a `CREATE FUNCTION` function in it is refused (`0A000`).
- If the key of a settled row was given to a new row meanwhile, the statement fails with `23505` and
  moves nothing.
- It needs `SELECT` and `DELETE` on `carts_settled` and `INSERT` on `carts`, and fires the `INSERT`
  triggers of `carts`.
- It is refused while the database replicates (`0A000`).

## Changing and dropping

```sql
ALTER SETTLING TABLE carts SETTLE WHEN (status IN ('submitted', 'cancelled'));
DROP SETTLING TABLE carts;       -- the table, its settled side and the view
```

`ALTER TABLE carts` with `ADD COLUMN`, `RENAME COLUMN` or `DROP COLUMN` changes `carts`,
`carts_settled` and `carts_all` together, or none of them. Indexes, constraints, defaults and triggers
are on `carts` alone.

- **`ADD COLUMN`**: rows settled before it read what the statement gives every row: the `DEFAULT`, the
  `GENERATED` value, or NULL. A `NOT NULL` column that would be NULL in a settled row is refused
  (`23502`), and so is a column of type `JSON` (`0A000`).
- **`RENAME COLUMN`**: the rule follows the new name. Write the rename as a statement of its own, not
  beside other actions.
- **`DROP COLUMN`**: a column that the rule names cannot be dropped (`2BP01`). Give the table another
  rule first. A column that another view reads is refused too, unless you add `CASCADE`, which drops
  that view.
- **`ALTER COLUMN … TYPE`**, with or without `USING`, converts the settled rows too, or nothing at all.
  A type that the rule cannot be evaluated with is refused, and so is a column that another view reads
  (`0A000`). It writes the settled rows again, so it needs disk for a second copy of them until it ends.

Alter `carts`, not `carts_settled`: adding, renaming, dropping or retyping a column of the settled
table directly is refused (`0A000`).

After an upgrade from 1.2.9, a table whose column has one type in `carts` and another in
`carts_settled` settles nothing until the two are alike. The error (`42804`) names the `ALTER TABLE` to
run, which is accepted in this case.

## Dump and restore

`pg_dump` writes the rule as an option of the row table, `WITH (settle_when='…')`. The options
`settled_table` and `whole_view` are added when those relations do not have their usual names.

A restored settling table is **held**: none of its rows settles until its owner releases it. This
lets the restore add foreign keys while the rows they reference are still in the table. The restore
gives a warning, and `pg_rdb_settling_tables` shows `held` as true. Release the table with one of:

```sql
SETTLE TABLE carts;                                  -- keep the rule, move the rows now
ALTER SETTLING TABLE carts SETTLE WHEN (condition);  -- give it another rule
```

- `carts_settled` and `carts_all` must have been restored too (`55000` otherwise). The role that
  releases the table must own all three, or be a superuser (`42501` otherwise).
- If the rule has a query or a `CREATE FUNCTION` function in it and the table's owner is not a
  superuser, `SETTLE TABLE` is refused (`0A000`). A superuser then gives the rule again with
  `ALTER SETTLING TABLE`.
- PostgreSQL, and RasterizedDB 1.2.9 and before, refuse a `CREATE TABLE` with `settle_when`. To make a
  dump for them, start the server with `RDB_DUMP_SETTLE_RULE=0`. The dump then has two ordinary tables
  and a view, without the rule.

## Replication

When a database replicates to peers, one node settles and the others receive its moves. Choose the
node and run this there as a superuser, in the `postgres` database, and on no other node:

```sql
SET CONFIG analytics.settle_here = on;
```

The setting is for all databases of that server and is kept over a restart. Until it is set, the
background job moves nothing on any node, also after an upgrade from 1.2.9. Run
`SETTLE TABLE` on the same node only. A table without a key is not settled while the database
replicates (`0A000`). Without replication the setting is not needed.

In a Raft group the leader settles, and the setting is not needed there either.

## What to know

- A settled row is final. `UPDATE` on `carts_settled` is refused, and an `UPDATE carts …` or
  `DELETE FROM carts …` does not reach a settled row. `DELETE FROM carts_settled WHERE …` works, and
  `UNSETTLE TABLE` brings a row back. Make the rule name only rows that are done.
- Keys are checked among the rows of `carts`. A new row may be given the id of a settled row;
  use a sequence or a UUID if ids must stay unique for good.
- `JSONB` columns work, also when the server runs with `--json-shadow-tables`. A `JSON` column is refused
  (`0A000`), and so is a column that is already kept in a shadow table, until
  `ALTER TABLE carts SET (json_storage = inline)`.
- `carts_settled` is an ordinary column-only table: it can be exported and drained with
  `EXPORT CRDB` (see [crdb-files.md](crdb-files.md)), moved to a store, or emptied with `TRUNCATE`.
- `DROP TABLE carts` is refused, because the view needs it (`2BP01`). `DROP TABLE carts CASCADE` drops
  the row table and the view and ends the settling; `carts_settled` stays until dropped.
