# Types

## Writing values

Anything [`ToSql`](crate::ToSql) fills a `$n` placeholder. The
[`params!`](crate::params) macro makes the list:

```rust,no_run
# use rasterizeddb_client::prelude::*;
# async fn demo(client: &Client) -> rasterizeddb_client::Result<()> {
let tags = vec!["a".to_string(), "b".to_string()];
client
    .exec(
        "INSERT INTO posts (id, title, score, tags, published, created) VALUES ($1, $2, $3, $4, $5, $6)",
        params![Uuid::new_v4()?, "It's here", 4.5f64, tags, true, Timestamp::now()],
    )
    .await?;
# Ok(()) }
```

## The mapping

| Rust | written as | column types | read from tag |
|---|---|---|---|
| `bool` | `true` | `BOOLEAN` | `BOOL` |
| `i8`, `i16` | `5` | `SMALLINT` | any integer |
| `i32`, `u16` | `5` | `INTEGER` | any integer |
| `i64`, `u32`, `isize` | `5`, `(-5)` | `BIGINT` | any integer |
| `u64`, `usize` | `5` | `UBIGINT` | any integer |
| `i128` | `5` | `HUGEINT`, `NUMERIC` | any integer |
| `f32` | `0.1::real` | `REAL` | `F32`, `F64` when exact |
| `f64` | `0.1`, `'NaN'` | `DOUBLE PRECISION` | `F64`, `F32`, integers |
| [`Numeric`](crate::Numeric) | `12.50` | `NUMERIC`, `DECIMAL` | see below |
| `&str`, `String` | `'it''s'` | `TEXT`, `VARCHAR`, `CHAR` | `STRING` |
| `&[u8]`, `Vec<u8>` | `'\x00ff'` | `BYTEA` | `STRING`, `BYTEA` |
| [`Uuid`](crate::Uuid) | `'a0ee…'` | `UUID` | `UUID` |
| [`Timestamp`](crate::Timestamp), `SystemTime` | `'2026-11-16 12:00:00+00'` | `TIMESTAMPTZ`, `TIMESTAMP` | `DATETIME` |
| [`Date`](crate::Date) | `'2026-11-16'` | `DATE` | `DATE` |
| [`Time`](crate::Time) | `'13:05:09.25'` | `TIME` | `TIME` |
| [`Interval`](crate::Interval), `Duration` | `'1 mons 2 days 3 microseconds'` | `INTERVAL` | `INTERVAL` |
| [`Json`](crate::Json) | `'{"a":1}'` | `JSON`, `JSONB` | see below |
| `Vec<T>`, `&[T]`, `[T; N]` | `'{1,2,NULL}'` | `T[]` | see below |
| [`Vector`](crate::Vector) | `'[1.0,2.5]'::vector` | `VECTOR`, `VECTOR(n)` | `STRING` (its text), `ARRAY` |
| `Option<T>` | `NULL` when `None` | any nullable column | `NULL` is `None` |
| [`Value`](crate::Value) | its variant | any | any |

Every non-text type also reads from text, so a column selected as
`col::text` reads back as its own type: `"2026-01-02"` as a `Date`,
`"{1,2}"` as a `Vec<i64>`.

## Numbers in expressions

A value is sent as a literal, and a bare `5` is an `INTEGER`. Beside a column
that is what an index lookup reads, and the column says the type. Where no
column does, the client writes the parameter's own type, so that
`Numeric::new("5")?` in `SELECT $1 / 2` gives `2.5`:

* a whole [`Numeric`](crate::Numeric) is `5::numeric` in arithmetic, in a
  call, in a `CASE` branch and as a select item;
* an `i64` (also `u32`, and a `u64` or `i128` that fits) is `5::bigint` in
  arithmetic, beside `<<`, `>>`, `&`, `|`, `#` and `~`, and anywhere in a
  select list, `GROUP BY`, `HAVING` or `ORDER BY`, so `$1 * 100000` does not
  overflow an `INTEGER` and `$1 << 40` is not computed in 32 bits;
* an `f64` that is `NaN` or infinite is `'NaN'::float8` in the same places as
  a `Numeric`.

It stays bare in a comparison, an `IN` list, an `INSERT`'s row, `LIMIT` and
`OFFSET`, as the places of `round` and `trunc`, beside a date or an interval
written out (`'2026-01-01'::date + $1`), and in `SET n = n + $1`. An `i64`
stays bare in a `SUM` too, whose result over a `BIGINT` would be a `NUMERIC`,
and alone in a call of a `WHERE`. A `date` column takes no `Numeric`:
`day + $1` needs an integer. A finite `f64` is always the exact decimal
of its digits. A cast you write (`$1::int`) is left as it is.

## `jsonb`, arrays, `bytea` and `NUMERIC`

The native protocol sends a cell's bytes and a type tag. The server tags
each cell by its column's declared type, not by how it is stored:

* **`jsonb`** arrives as its JSON text, under the `JSON` tag: read it as
  [`Json`](crate::Json) or `String`.
* **Arrays** arrive under the array tag and read as `Vec<T>`.
* **`bytea`** arrives under the bytes tag and reads as `Vec<u8>`.
* **`NUMERIC(p, s)`** arrives with its scale, `12.50` from a
  `NUMERIC(10,2)`; a `sum()` over integers, which PostgreSQL types `NUMERIC`
  too, reads as a [`Numeric`](crate::Numeric) such as `6`.

A server older than this protocol behaviour sends the stored form: a
`jsonb` as engine bytes and a `NUMERIC(p, s)` with no scale. Reading
either is then an error naming the fix (`col::text`), never a plausible
wrong value. The ORM writes its select lists with these casts, so its
models read correctly from either server.

```rust,no_run
# use rasterizeddb_client::prelude::*;
# async fn demo(client: &Client) -> rasterizeddb_client::Result<()> {
let (price, doc, tags): (Numeric, Json, Vec<String>) = client
    .fetch_one("SELECT price, doc, tags FROM items WHERE id = $1", params![7i64])
    .await?;
# let _ = (price, doc, tags); Ok(()) }
```

## Vectors

A [`Vector`](crate::Vector) is pgvector's `vector`: an embedding of up to
16,000 `f32`s. It is written `'[…]'::vector`, so it works as a value for a
`vector` column and as the query side of a distance operator alike:

```rust,no_run
# use rasterizeddb_client::prelude::*;
# async fn demo(client: &Client) -> rasterizeddb_client::Result<()> {
client.run("CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(3))").await?;
client.exec("INSERT INTO items VALUES ($1, $2)", params![1i64, Vector::from(vec![1.0, 2.0, 3.0])]).await?;

let query = Vector::from(vec![3.0, 1.0, 2.0]);
let nearest: Vec<(i64, f64)> = client
    .fetch_all(
        "SELECT id, embedding <-> $1 FROM items ORDER BY embedding <-> $1 LIMIT 5",
        params![query],
    )
    .await?;
let (v,): (Vector,) = client.fetch_one("SELECT embedding FROM items WHERE id = 1", params![]).await?;
# let _ = (nearest, v); Ok(()) }
```

The server sends a `vector` column as the text pgvector prints (`[1,2,3]`).
A server before 1.2.1 sent its stored bytes instead, which no client could
read: select it as `embedding::text` there. An element that is NaN or
infinite, an empty vector, or one past 16,000 elements is refused before
anything is sent. An index for the distances is
[`SearchIndex::Hnsw`](crate::admin::SearchIndex::Hnsw); see the
[Administration](crate::guide::admin) chapter and the server's
`docs/vector-search.md`. In a model, a `Vector` field is a `VECTOR` column;
`#[rdb(sql_type = "VECTOR(1536)")]` fixes its dimensions.

## Floats

An `f32` is written as `0.1::real`. A bare `0.1` is a `NUMERIC` literal,
which never equals the `REAL` 0.1 (that is 0.100000001490116…), so
`WHERE r = 0.1` finds nothing, as in PostgreSQL. `NaN` and the infinities
are written as `'NaN'`, `'Infinity'` and `'-Infinity'`.

## Points in time

A [`Timestamp`](crate::Timestamp) is microseconds since the Unix epoch, and
is written in UTC with an explicit `+00`. A `timestamptz` column stores that
instant whatever the server's time zone; a `timestamp` column stores the UTC
wall-clock time (PostgreSQL drops the zone there).

## Optional crates

| feature | adds |
|---|---|
| `chrono` | `DateTime<Utc>`, `NaiveDateTime`, `NaiveDate`, `NaiveTime` as parameters and results |
| `uuid` | `uuid::Uuid` as a parameter and a result |
| `serde_json` | `serde_json::Value` as a result; [`Json::from_value`](crate::Json::from_value) and [`Json::parse`](crate::Json::parse); `#[rdb(json)]` model fields; [`KvJson`](crate::kv::KvJson) |

## Enums

`#[derive(SqlEnum)]` stores an enum of unit variants as text:

```rust
use rasterizeddb_client::SqlEnum;

#[derive(SqlEnum, Debug, Clone, Copy, PartialEq)]
#[rdb(rename_all = "snake_case")]
enum Status {
    Active,
    #[rdb(rename = "on-hold")]
    OnHold,
}

assert_eq!(Status::OnHold.as_sql_str(), "on-hold");
```
