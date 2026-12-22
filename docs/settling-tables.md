# Settling tables (preview)

> **Preview**, like the [columnar tables](columnar-tables.md) its settled side is made of: read the
> known faults there first, to be fixed in 1.2.10. Do not keep the only copy of important data in a
> settling table yet.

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
table cannot evaluate is refused when it is given.

## When rows move

The server's background job moves them, once every `analytics.job_secs` seconds (60 unless
set; 0 turns the job off). `SETTLE TABLE carts` moves them now and answers `SETTLE n`; it cannot
run inside a `BEGIN … COMMIT` block (`25001`).

A move is one transaction: the rows for which the rule holds are written to `carts_settled`
and deleted from `carts` together, so a query of `carts_all` sees each row exactly once, before
the move or after it. While it runs the table can be read; writers to `carts` wait for it.

## Changing and dropping

```sql
ALTER SETTLING TABLE carts SETTLE WHEN (status IN ('submitted', 'cancelled'));
DROP SETTLING TABLE carts;       -- the table, its settled side and the view
```

`ALTER TABLE carts ADD COLUMN …` works as on any table; the settled side gets the column at
the next move that has rows to move, and `carts_all` shows it from then on. Rows settled before it
read NULL there, also when the column has a default. Indexes, constraints and triggers are on
`carts` alone.

Two changes need care:

- After `ALTER TABLE carts DROP COLUMN …`, queries of `carts_all` fail until the next move that has
  a row to move.
- `ALTER TABLE carts ALTER COLUMN … TYPE …` does not change the settled side. A later move fails if
  a value does not fit the old type (`22003`).

## What to know

- A settled row is final. `UPDATE` on `carts_settled` is refused, and an `UPDATE carts …` or
  `DELETE FROM carts …` does not reach a settled row. `DELETE FROM carts_settled WHERE …` works.
  Make the rule name only rows that are done.
- Keys are checked among the rows of `carts`. A new row may be given the id of a settled row;
  use a sequence or a UUID if ids must stay unique for good.
- JSON columns are not supported: a settling table with one is refused.
- Do not use `TIME`, `TIMETZ`, `INTERVAL`, `POINT`, `LINE`, `LSEG`, `BOX` or `CIRCLE` columns. They are
  accepted, but they cannot be read once a row has settled (see
  [columnar-tables.md](columnar-tables.md#column-only-using-column_only)).
- `carts_settled` is an ordinary column-only table: it can be exported and drained with
  `EXPORT CRDB` (see [crdb-files.md](crdb-files.md)), moved to a store, or emptied with `TRUNCATE`.
- `DROP TABLE carts` is refused, because the view needs it (`2BP01`). `DROP TABLE carts CASCADE` drops
  the row table and the view and ends the settling; `carts_settled` stays until dropped.
- `pg_dump` writes the two tables and the view as ordinary ones. The rows come back, but the rule
  does not, so nothing settles in the restored database.
