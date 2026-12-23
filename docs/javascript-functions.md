# JavaScript functions (preview)

> **Preview.** This feature is new and its behaviour may change between
> releases. It is off until `js.enabled` is turned on, and `CREATE FUNCTION`
> answers with a notice saying so.

Scalar functions written in JavaScript: each argument is bound to a
JavaScript value, the body runs, and what it returns is the function's value.

Cargo feature `js_functions` (in the default set). The engine is
[QuickJS-ng](https://github.com/quickjs-ng/quickjs), an interpreter chosen for
its footprint: a few hundred kilobytes for a runtime and no warm-up.

```sql
SET CONFIG js.enabled = on;

CREATE FUNCTION label(name text, qty int) RETURNS text LANGUAGE javascript AS $$
  if (name === null) return null;
  return `${name.toUpperCase()} x${qty}`;
$$;

SELECT id, label(name, qty) FROM items WHERE label(name, qty) LIKE 'W%';
```

The body is a function's body: `return` gives the value. Parameters are
named as declared; one without a name is `$1`, `$2`, … (as is one whose name
is not a JavaScript identifier). The body runs in strict mode. `LANGUAGE js`
is the same language.

## Values

| SQL | JavaScript |
|---|---|
| `NULL` | `null` (a function is called on NULL input; test for it) |
| `boolean` | boolean |
| `smallint`, `integer`, `real`, `double precision` | number |
| `bigint` | number when exact as one (within ±2^53), otherwise a BigInt |
| `numeric` | number when it has 15 significant digits or fewer, otherwise a string |
| `json`, `jsonb` | the parsed value |
| anything else (`date`, `timestamp`, `uuid`, arrays, …) | a string, as the value prints |

The result is read as the declared return type:

| Return type | What the function may return |
|---|---|
| `boolean` | a boolean |
| `smallint`, `integer`, `bigint` | an integral number, a BigInt or a string of digits; a number with a fraction is an error, not rounded |
| `real`, `double precision` | a number |
| `json`, `jsonb` | any value, through `JSON.stringify` |
| anything else | a string the type reads (`'2026-12-13'` for a `date`), a number, or an object as its JSON |

`null`, `undefined` and a body that returns nothing are `NULL`.

## Limits

| Setting | Default | |
|---|---|---|
| `js.enabled` (`--js on`) | off | whether a JavaScript function can be created or called |
| `js.memory_limit_mb` | 16 | what the runtime of one thread may hold |
| `js.timeout_ms` | 5000 | how long one call may run; `statement_timeout` and a cancel request stop it too |

A function computes over its arguments and nothing else: there is no file,
network, timer, module or `console`, and it cannot run SQL. Each function has
its own global scope, so one function cannot change the built-ins another
sees. Globals a function sets may or may not be there on its next call: do
not keep state in them.

## Attributes

| | |
|---|---|
| `STRICT`, `RETURNS NULL ON NULL INPUT` | a NULL argument answers NULL and the body is not run |
| `IMMUTABLE` | a call with the same arguments as the call before it answers as that one did, without running the body |
| `STABLE`, `VOLATILE` | kept; every call runs the body |

## Async

A body that uses `await` is an async function, and a function may return a
promise: its value is what the promise settles to, and a rejection is the
statement's error. There is no timer and no I/O, so a promise settles from
its own microtasks or never; one that never settles is an error.

## Sets and the FROM list

A set-returning function returns an array, an element a row:

```sql
CREATE FUNCTION nums(n int) RETURNS SETOF int LANGUAGE javascript AS
  'return Array.from({length: n}, (_, i) => i + 1)';
SELECT * FROM nums(3);

CREATE FUNCTION pairs(n int) RETURNS TABLE(k int, label text) LANGUAGE javascript AS $$
  return [{k: 1, label: 'a'}, {k: n, label: null}]
$$;
SELECT jt.id, p.label FROM jt JOIN pairs(2) p ON p.k = jt.id;
```

`RETURNS TABLE (…)` and `RETURNS SETOF <table>` read each row from an object
by its columns' names; a member that is missing is NULL. `RETURNS SETOF
<type>` reads each element as the type, in a column named as the alias (or
the function). A function that returns one value can be called in a `FROM`
list too, as one row. A set-returning function is called in a `FROM` list
only.

## Procedures

`CREATE PROCEDURE p(a int) LANGUAGE javascript AS '…'` and `CALL p(1)`: the
body runs once and what it returns is dropped; an exception is the `CALL`'s
error. A procedure cannot run SQL, so it is of use for a check that throws.

## Triggers

A function declared `RETURNS trigger` sees the write as PL/pgSQL's does:

| | |
|---|---|
| `NEW`, `OLD` | the row as an object, a column a member; `null` where there is none |
| `TG_OP` | `'INSERT'`, `'UPDATE'`, `'DELETE'`, `'TRUNCATE'` |
| `TG_WHEN`, `TG_LEVEL` | `'BEFORE'` / `'AFTER'`, `'ROW'` / `'STATEMENT'` |
| `TG_NAME`, `TG_TABLE_NAME`, `TG_ARGV` | the trigger, its table, its arguments (an array of strings) |

```sql
CREATE FUNCTION stamp() RETURNS trigger LANGUAGE javascript AS $$
  if (NEW.qty < 0) return null;          // skip the row
  NEW.name = NEW.name.toUpperCase();
  return NEW;
$$;
CREATE TRIGGER items_stamp BEFORE INSERT OR UPDATE ON items
  FOR EACH ROW EXECUTE FUNCTION stamp();
```

In a `BEFORE … FOR EACH ROW` trigger the object returned is the row written:
a member gives its column's value, and a column it does not name keeps the
value it had. Returning `null` skips the row; a body that returns nothing
writes `NEW` as the body left it. An exception fails the statement. What an
`AFTER` or statement-level trigger returns is not read.

- A member left alone keeps the column's exact value, also one that JavaScript
  reads rounded or as a string: a `numeric`, a `timestamptz`, a `jsonb`
  document.
- A value set into a `json` or `jsonb` column is written as that JSON. Assign
  the object itself, `NEW.doc = { a: 1 }`: a string becomes a JSON string, so
  `NEW.doc = JSON.stringify({ a: 1 })` stores `"{\"a\":1}"`, not an object.
- A number for a `boolean` column is refused (42804): assign `true` or `false`.
- A `BEFORE INSERT` trigger sees the row as it will be stored: columns the
  `INSERT` left out hold their `DEFAULT`, `serial` and identity values.
- What is assigned to a generated column is ignored. It is computed from the
  row the triggers leave.

In a row, integers and floats are numbers (an integer past ±2^53 and a
numeric of more than 15 digits are strings), booleans are booleans,
`json`/`jsonb` columns are parsed, and everything else is a string.

## Only through CREATE FUNCTION

JavaScript runs only as the body of a function in the catalogue. The
server rewrites a call to an internal function, `__rdb_js`; a statement
that runs with that function written by hand is refused with `42883`, so
no client runs JavaScript that `CREATE FUNCTION` did not check. In a
`CREATE` or `ALTER` statement, as a dump of an earlier release holds, it is
read as a call of the function it names.

A `DEFAULT`, a `CHECK`, a generated column and an expression index keep the
call as it was written and use the function as it is now, so
`CREATE OR REPLACE FUNCTION` reaches them. Values already stored, in a
generated column or an index, are not computed again.

## Errors

An exception a function throws, and a value it returns that its return
type cannot hold, reach the client as SQLSTATE `38000` with the function's
name in the message, whether it ran in a query, a procedure or a trigger.

## Not yet

- A function cannot run SQL.
- `Date` objects for date and timestamp arguments (they arrive as strings).
- A set-returning function called outside a `FROM` list.
- `STRICT` on a function written in SQL is still not acted on.
