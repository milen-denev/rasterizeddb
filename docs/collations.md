# Collations

Text compares by its bytes here, which is PostgreSQL's `C` collation. A
deterministic collation named on a column (`COLLATE "C"`, `"POSIX"`,
`"en_US"`, `"de-DE-x-icu"`) is accepted and changes nothing, as before.

A **nondeterministic** collation makes text that differs only in case (or in
case and accents) compare equal:

| Collation | Ignores | PostgreSQL spelling it stands for |
|---|---|---|
| `rdb_ci` (also `case_insensitive`, `"und-u-ks-level2"`) | case | ICU `und-u-ks-level2`, `deterministic = false` |
| `rdb_ci_ai` (also `ignore_accents`, `"und-u-ks-level1"`) | case and accents | ICU `und-u-ks-level1`, `deterministic = false` |
| type `citext` | case | the `citext` extension |

```sql
CREATE TABLE people (
  id    int PRIMARY KEY,
  name  text COLLATE rdb_ci NOT NULL UNIQUE,
  email citext,
  place text COLLATE rdb_ci_ai
);
SELECT id FROM people WHERE name = 'BOB';      -- finds 'Bob'
SELECT id FROM people WHERE place = 'cafe';    -- finds 'Café'
```

A value is returned as it was written; only comparisons change.

## Collations of your own

`CREATE COLLATION [IF NOT EXISTS] name (provider = …, locale = …,
deterministic = …)`, `CREATE COLLATION name FROM other` and `DROP COLLATION
[IF EXISTS] name` give one of the collations here a name of your own, listed in
`pg_collation`. A deterministic one of any locale is the engine's byte order. A
nondeterministic one is taken when its ICU locale has `ks-level2` (`rdb_ci`) or
`ks-level1` (`rdb_ci_ai`) and no other setting; anything else, and `rules`, is
refused (0A000).

A column compares by `rdb_ci` or `rdb_ci_ai` and keeps the collation's name
beside it, which `pg_attribute`, `information_schema.columns` and `pg_dump`
show. `DROP COLLATION` is refused while a column was given it (2BP01) and drops
that column with `CASCADE`. `ALTER COLLATION` takes `RENAME TO`, `OWNER TO`,
`SET SCHEMA public` and `REFRESH VERSION`.

The name is not known of a column made before 1.2.10, or by an older server on
the same directory: such a column keeps its order when the collation is
dropped. Nor of an index or a view that writes `COLLATE name` itself.

## What follows the collation

- `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN (…)`, `IN (SELECT …)`, `BETWEEN`,
  `LIKE`/`ILIKE`, `IS [NOT] DISTINCT FROM`, `EXISTS` comparisons, in `WHERE`
  of `SELECT`, `UPDATE` and `DELETE` and in a join's `ON`, against a literal,
  a parameter, an expression or another such column;
- `UNIQUE`, `PRIMARY KEY` (`'abc'` and `'ABC'` are one key), `ON CONFLICT
  (column)`, `CREATE [UNIQUE] INDEX`, and a key added by `ALTER TABLE`;
- a `FOREIGN KEY` between two such columns: a child `'abc'` finds its
  parent `'ABC'`, with every `ON DELETE` and `ON UPDATE` action;
- `GROUP BY` (each group shows its least spelling under the collation),
  `SELECT DISTINCT` of columns (beside expressions too, since 1.2.3), `min`/`max`, `count(DISTINCT …)` and
  the other DISTINCT aggregates, over one table or a join, and, since 1.2.10,
  `min`/`max` as a window function;
- `UNION`, `INTERSECT` and `EXCEPT`, whose rows are told apart and
  sorted under each column's collation (a branch may be a join or
  `SELECT *`);
- `ORDER BY`, and a window's `PARTITION BY` and `ORDER BY`: by the
  collation, then by the value, so values that compare equal still come
  back in one order;
- `ALTER TABLE … ADD COLUMN c text COLLATE …` (the rows already there get
  their keys) and `ALTER COLUMN c TYPE` to another text type;
- `CREATE TABLE … (LIKE t)`, since 1.2.10.

The order is by code point of the folded text (lowercased, canonically
decomposed, accents removed for `rdb_ci_ai`), the engine's `C` order of it,
not the Unicode Collation Algorithm's: `'Zoe'` sorts before `'Ännchen'`.
`ß` is not `ss`.

## Refused for now (`0A000`), rather than compared by the bytes

A `UNION`/`INTERSECT`/`EXCEPT` branch of `*` beside a derived table
over such a column (name the columns), a `CHECK` reading one, a table
partitioned `BY HASH` with one, one as the key of `PARTITION BY` or the
`partition_by` column of an analytics table (other columns of a table
partitioned `BY RANGE` or `BY LIST` may have one), a `DEFERRABLE` key over one,
`ALTER COLUMN TYPE` to a type that is not text of a column that a key or an
index holds, or beside other actions of the same `ALTER TABLE`, giving an existing column one by `ALTER TABLE`, and
`= ANY (…)` with text made of one, or of an array made of one, in a join's
`ON` (`a.n || '' = ANY (b.arr)`; the condition in the `WHERE` of a comma join
of the plain column is answered).
A regular expression or `SIMILAR TO` over one is refused as PostgreSQL
refuses it. Comparing columns of two different nondeterministic
collations is `42P22`. A join of such a column with one compared by its bytes
is under the collation, in `ON`, `USING` and `NATURAL`, over tables, derived
tables and `WITH` items.

Text made from such a column and compared in a `WHERE` or a join
condition keeps the column's collation, as PostgreSQL carries it through:
a concatenation (`name || '!' = 'BOB!'`) and `COALESCE`, `NULLIF`,
`upper`, `lower`, `trim`/`ltrim`/`rtrim`/`btrim`, `substring`/`substr`,
`left`, `right` and `replace` over it (`upper(name) = 'bob'`,
`COALESCE(name, '') LIKE '%OB'`). So do a comparison in a select list, a
`CASE`, a `SET`, a `FILTER`, `NULLIF`, `GREATEST` and `LEAST`, and `= ANY`
or `<> ALL` over an array (the array's elements are keyed too), and since 1.2.10
`array_remove`, `array_replace`, `array_position`, a window's `ORDER BY` and
`PARTITION BY`, a
`GROUP BY`, a `DISTINCT`, a `count(DISTINCT …)` of such text and an element
of an `array_agg` of it (`(array_agg(n))[1] = 'b'`); an explicit
`COLLATE "C"` compares by the bytes.

`strpos`, `position`, `replace`, `split_part` and `string_to_array` find
what they look for without case too (`replace(name, 'BOB', 'x')`), as
PostgreSQL 18 does. `starts_with` and the `regexp_…` functions over such a
column are refused, as there (`0A000`). In a MySQL or SQL Server session
these functions compare by the bytes.

## A collation a statement gives

`x COLLATE rdb_ci` gives any text the collation, since 1.2.10: in a
comparison, `ORDER BY`, `GROUP BY`, `PARTITION BY` and the list of a
`SELECT DISTINCT`, in a call
(`strpos(t COLLATE rdb_ci, 'a')`), in `min`, `max`, `count(DISTINCT …)` and
the other aggregates (`min` and `max` as window functions too), and as a column of a derived table, a `WITH` item, a
view, a branch of a `UNION` or a `CREATE TABLE AS`, which then keeps it.

Refused (`0A000`): in the list of a query grouped by
something else, in an item its own query sorts by, and `x COLLATE rdb_ci` beside a comparison this cannot find.

## How it works

Each such column has a hidden companion, `__ci_<column>` (`__cia_<column>`
for `rdb_ci_ai`), a stored generated column holding the column's key. A
comparison reads the companion and folds its other side the same way, so the
indexes, unique keys, zone maps and filters work on plain bytes as they
always do. The companion is the record of the collation: the schema's format
is unchanged. It costs the column's bytes once more, for the columns that ask
for it.
