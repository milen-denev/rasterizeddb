# JavaScript functions (preview)

> **Preview.** This feature is new and its behaviour may change between
> releases. It is off until `js.enabled` is turned on, and `CREATE FUNCTION`
> answers with a notice saying so.

Scalar functions written in JavaScript: each argument is bound to a
JavaScript value, the body runs, and what it returns is the function's value.

Cargo feature `js_functions` (in the default set). The engine is
[QuickJS-ng](https://github.com/quickjs-ng/quickjs), an interpreter chosen for
its footprint: a few hundred kilobytes for a runtime and no warm-up. It runs
in processes of its own ([below](#worker-processes)), never in the server's.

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
is not a JavaScript identifier, `"my arg"`). The body runs in strict mode. `LANGUAGE js`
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
| `timestamptz` | a string with its offset (`'2026-12-13 10:00:00+00'`), which `new Date` reads as that instant |
| anything else (`date`, `time`, `timestamp`, `uuid`, `inet`, arrays, …) | a string, as the value prints |

The result is read as the declared return type:

| Return type | What the function may return |
|---|---|
| `boolean` | a boolean |
| `smallint`, `integer`, `bigint` | an integral number, a BigInt or a string of digits; a number with a fraction is an error, not rounded |
| `real`, `double precision` | a number, a BigInt, or a string that is one; past the type's range is an error |
| `json`, `jsonb` | any value, through `JSON.stringify` |
| an array (`int[]`, `text[]`, …) | an array, nested for more dimensions, `null` for a NULL element; or a string that is an array literal |
| `bytea` | a `Uint8Array`, an `ArrayBuffer`, or a string `bytea` reads; any other object is an error |
| anything else | a string the type reads (`'2026-12-13'` for a `date`), a number, or an object as its JSON |

`null`, `undefined` and a body that returns nothing are `NULL`. Text with a
NUL character is refused, as everywhere in SQL.

A function's clock and time zone are UTC, whatever the host's or the
session's: `new Date(…)` of a string without an offset reads it as UTC.

A parameter, a result or a column of `RETURNS TABLE` may be of an enum type or
a domain: it is bound and read as `text`, or as the type the domain is over. A
value that is no label is refused (22P02), one a domain does not allow as well
(23514, 23502). A function that returns a domain with a `CHECK` has to be
`IMMUTABLE` or `STABLE`, because the check reads the value a second time. The
elements of an array of such a type are not checked.

## Limits

| Setting | Default | |
|---|---|---|
| `js.enabled` (`--js on`) | off | whether a JavaScript function can be created or called |
| `js.memory_limit_mb` | 16 | what the JavaScript runtime of one worker process may hold; the process itself, three times that and 32 MB. 0 is no limit |
| `js.timeout_ms` | 5000 | how long one call may run; past it by 250 ms its process is ended. 0 is no limit of its own. `statement_timeout`, a cancel request and a client that leaves stop a call too |
| `js.workers` | 0 | how many worker processes there may be at once; 0 is twice the cores, from 4 to 64 |

A function computes over its arguments and nothing else: there is no file,
network, timer, module or `console`, and it cannot run SQL. Each function has
its own global scope, so one function cannot change the built-ins another
sees. Globals a function sets may or may not be there on its next call: do
not keep state in them. They are gone with the statement.

## Worker processes

JavaScript runs in worker processes: the server's own executable, started
again when a first call needs one. What goes wrong in the interpreter, a
crash included, ends that process and is an error of the one statement
(SQLSTATE `38000`); the server and every other statement go on.

- A worker belongs to one database and one role, and is never handed to
  another. Between two statements of its owner it gets a new JavaScript
  runtime.
- One database computes in at most half of `js.workers` at a time. A call that
  finds none free waits; after `js.timeout_ms` (10 seconds at least) it fails
  with `53000`. A server with one busy database, or with many that each call
  JavaScript now and then, is served better by a higher `js.workers`. An idle
  worker is ended after a minute.
- On Linux (x86-64 and aarch64) a worker gives up every right before it reads
  a function: it can open no file and no connection, start no process and
  signal none (seccomp). Where the kernel or a container forbids it to do so,
  JavaScript functions are refused. **On macOS and Windows** a worker contains
  a crash, an endless loop and memory, but not an attacker who takes over the
  interpreter: let only trusted roles create functions there.
- A call costs a round trip to the worker, and the first call of a database
  and role the start of a process.

Under systemd the service needs `OOMPolicy=continue`: by default systemd
stops the whole service when the kernel ends any process of it for memory,
and a worker is the first the kernel would choose. The units this project
ships have it; add it to one of your own.

In Kubernetes (cgroup v2, 1.28 and later) the kernel ends every process of a
container when it ends one for memory, unless the kubelet runs with
`singleProcessOOMKill: true`. Give the container memory for the server and
for `js.workers` times what a worker process may hold (80 MB with the
defaults), or set a lower `js.workers`.

With `--memory-limit` the workers count as the server's memory. Past the limit
the idle ones are ended first, before any statement is.

An application that embeds the server (`rasterizeddb_embedded`) is itself the
executable that is started again, so it says so first in its `main`; without
this line JavaScript functions are refused:

```rust
fn main() {
    rasterizeddb_embedded::js_worker();
    // the application
}
```

It goes before an async runtime is made, so not into a `#[tokio::main]`
function: a worker keeps none of the runtime's descriptors.

`/metrics` has `rdb_js_workers` (the processes there are now),
`rdb_js_calls_total` and `rdb_js_workers_ended_total{why="…"}`: `time`
(past `js.timeout_ms`), `statement` (with its statement), `memory`, `crash`.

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
by its columns' names (an unquoted name in any case: `orderId` is `orderid`);
a member that is missing is NULL. A quoted column name is the member's name to
the letter (`"OrderId"` reads `OrderId`). An element that is not an object is
an error there. `RETURNS SETOF <type>` reads each element as the
type, in a column named as the alias (or the function). Each value is read as
the table above says, `NaN`, large integers and BigInts included. A function that returns one value can be called in a `FROM`
list too, as one row. A set-returning function is called in a `FROM` list
only.

## Procedures

`CREATE PROCEDURE p(a int) LANGUAGE javascript AS '…'` and `CALL p(1)`: the
body runs once and what it returns is dropped. Arguments may be named,
`CALL p(a => 1)`; an exception is the `CALL`'s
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
a member the body changed gives its column's value, and every other column
keeps the value it had, with the digits JavaScript has no number for. Returning `null` skips the row; a body that returns nothing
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
`json`/`jsonb` columns are parsed, and everything else is a string, a
`timestamptz` with its offset: `new Date(NEW.at)` is that instant.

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
So does a call stopped at a limit (`ran longer than js.timeout_ms`, `ran out
of memory (js.memory_limit_mb)`) and one whose worker ended by itself (`ended
its worker process (signal 11)`), which the server log notes as an error.

A call stopped with its statement fails as the statement does, with its code:
`57014` for `statement_timeout` and a cancel request, `40P01` for a deadlock,
`53200` for the memory guard. No free worker is `53000`.

## Not yet

- A function cannot run SQL.
- `Date` objects for date and timestamp arguments (they arrive as strings).
- A set-returning function called outside a `FROM` list.
- `STRICT` on a function written in SQL is still not acted on.
