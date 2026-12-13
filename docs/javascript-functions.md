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

## Not yet

- Set-returning functions, procedures and trigger functions in JavaScript.
- A call in a `FROM` list.
- `async` functions and promises.
- `Date` objects for date and timestamp arguments (they arrive as strings).
- `STRICT`, `IMMUTABLE` and the other attributes are read and not acted on.
